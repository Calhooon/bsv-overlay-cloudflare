//! The gated arm and a transaction of the unlisted form
//! (`overlay_engine::unlisted_form`, GHSA-hv77-8rpq-h6j9). No native harness
//! drives `/submit` (`worker::Env`), so the arm is held in two halves:
//! [`arm`] calls the functions the route calls, in its order, over a REAL
//! engine under the Worker's budget, with a store and a broadcaster that count
//! what they are handed; and the route's order is read from its source
//! ([`form_w1_e_the_route_asks_before_each_read`]).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::*;
use crate::ef_deferred::{settle_answer, EfWork, Settle};
use crate::submit_gate::{AdmitPolicy, GateMode, ScriptPolicy, SubmitAction};
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{
    Beef, ChainTracker, ChainTrackerError, MerklePath, MerklePathLeaf, Transaction,
    TransactionInput, TransactionOutput,
};
use overlay_engine::storage::{memory::MemoryStorage, Storage};
use overlay_engine::topic_manager::{TopicManager, TopicManagerError};
use overlay_engine::types::{AdmittanceInstructions, ServiceMetadata, TopicAdmittanceContext};
use overlay_engine::unlisted_form::UNLISTED_FORM_PREFIX;
use std::cell::Cell;
use std::rc::Rc;

const TOPIC: &str = "tm_form";
const H: u32 = 800_000;
/// The height no root of which is accepted.
const REFUSED: u32 = 700_000;
const BOTH: [ScriptPolicy; 2] = [ScriptPolicy::Skip, ScriptPolicy::Execute];

struct AdmitAll;
#[async_trait::async_trait(?Send)]
impl TopicManager for AdmitAll {
    async fn identify_admissible_outputs(
        &self,
        tx: &Transaction,
        _: &[u8],
        _: Option<&[u8]>,
        _: SubmitMode,
        _: &TopicAdmittanceContext,
    ) -> Result<AdmittanceInstructions, TopicManagerError> {
        Ok(AdmittanceInstructions {
            outputs_to_admit: (0..tx.outputs.len() as u32).collect(),
            ..Default::default()
        })
    }
    async fn get_documentation(&self) -> String {
        String::new()
    }
    async fn get_metadata(&self) -> ServiceMetadata {
        ServiceMetadata::default()
    }
}

/// The header service: accepts every root but those at [`REFUSED`]; `silent`,
/// it answers nothing.
struct Headers {
    silent: bool,
}
#[async_trait::async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(&self, _: &str, h: u32) -> Result<bool, ChainTrackerError> {
        if self.silent {
            return Err(ChainTrackerError::NetworkError("no answer".into()));
        }
        Ok(h != REFUSED)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(H + 1_000)
    }
}

/// Spends `source:0` with an empty unlocking script.
fn spend(source: &str, locks: &[&[u8]]) -> Transaction {
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(source.to_string(), 0);
    input.unlocking_script = Some(UnlockingScript::from_binary(&[]).unwrap());
    tx.inputs.push(input);
    for lock in locks {
        tx.outputs.push(TransactionOutput::new(
            1,
            LockingScript::from_binary(lock).unwrap(),
        ));
    }
    tx
}

/// Four `OP_1` coins' worth, proven wherever it is used.
fn funding() -> Transaction {
    let mut tx = spend(&"77".repeat(32), &[&[0x51]]);
    tx.outputs[0].satoshis = Some(1_000);
    tx
}

fn path(txid: &str, height: u32) -> MerklePath {
    let leaves = vec![
        MerklePathLeaf::new(0, "ee".repeat(32)),
        MerklePathLeaf::new_txid(1, txid.to_string()),
    ];
    MerklePath::new(height, vec![leaves]).unwrap()
}

fn body(txs: &[(&Transaction, Option<u32>)]) -> TaggedBEEF {
    let mut beef = Beef::new();
    for (tx, height) in txs {
        let at = height.map(|h| beef.merge_bump(path(&tx.id(), h)));
        beef.merge_raw_tx(tx.to_binary(), at);
    }
    TaggedBEEF::new(beef.to_binary(), vec![TOPIC.into()])
}

struct Host {
    engine: Engine,
    store: Rc<MemoryStorage>,
    converted: Cell<usize>,
    at_rest: Cell<usize>,
    broadcast: Cell<usize>,
}

fn host(silent: bool) -> Host {
    let store = Rc::new(MemoryStorage::new());
    let engine = overlay_engine::builder::EngineBuilder::new(Box::new(Rc::clone(&store)))
        .with_topic(TOPIC, Box::new(AdmitAll))
        .with_walk_budget(crate::WORKER_WALK_BUDGET)
        .with_chain_tracker(Box::new(Headers { silent }))
        .build();
    Host {
        engine,
        store,
        converted: Cell::new(0),
        at_rest: Cell::new(0),
        broadcast: Cell::new(0),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Answer {
    Stopped(FormStop),
    Deferred,
    Admitted(String),
    Engine(String),
}

impl Host {
    /// (conversions, bodies put at rest, broadcasts).
    fn seen(&self) -> (usize, usize, usize) {
        (
            self.converted.get(),
            self.at_rest.get(),
            self.broadcast.get(),
        )
    }

    /// The gated arm's own functions, in the route's order.
    async fn arm(&self, mut tagged: TaggedBEEF, scripts: ScriptPolicy) -> Answer {
        let action = crate::submit_gate::action_for(
            Some("broadcast-gated"),
            true,
            false,
            GateMode::Strict,
            scripts,
            AdmitPolicy::Fast,
        );
        assert!(matches!(
            action,
            SubmitAction::ProceedWithNetworkGate { .. }
        ));
        let mode = action.engine_mode();
        assert!(intake_proof_answer(&action, &tagged.beef).is_none());
        assert!(intake_memory_answer(&action, &tagged.beef).is_none());
        let read = match form_first(&self.engine, &tagged.beef, || {
            crate::ef::GatedRead::of(&tagged.beef)
        })
        .await
        {
            Ok(read) => read.unwrap(),
            Err(e) => return Answer::Stopped(FormStop::of(&e, false)),
        };
        let raw = read.proven_subject_raw();
        self.converted.set(self.converted.get() + 1);
        let (efs, subject) = read.ef_batch().unwrap();
        if !EfWork::of(&efs, &subject).fits_request() {
            crate::ef_deferred::at_rest_stream(&tagged).unwrap();
            self.at_rest.set(self.at_rest.get() + 1);
            return Answer::Deferred;
        }
        if scripts == ScriptPolicy::Execute {
            let walk = self
                .engine
                .verify_scripts_only(&tagged.beef, &subject)
                .await;
            assert!(walk.is_ok(), "{walk:?}");
        }
        self.broadcast.set(self.broadcast.get() + 1);
        if efs.is_empty() {
            tagged.beef = mined_claim_body(&tagged.beef, &subject, raw.as_deref()).unwrap();
        }
        match self.engine.submit_with_report(&tagged, mode).await {
            Ok((_, report)) => {
                assert!(report.is_durable(), "{}", report.summary());
                Answer::Admitted(subject)
            }
            Err(e) => Answer::Engine(e.to_string()),
        }
    }

    async fn row(&self, txid: &str) -> Option<Vec<u8>> {
        self.store
            .find_output(txid, 0, Some(TOPIC), None, true)
            .await
            .unwrap()
            .and_then(|row| row.beef)
    }
}

fn refusal(answer: Answer, txid: &str) -> FormStop {
    let Answer::Stopped(stop) = answer else {
        panic!("stopped, got {answer:?}");
    };
    assert_eq!((stop.status, stop.code), (400, Some("ERR_UNLISTED_FORM")));
    assert!(stop.message.contains(txid), "{}", stop.message);
    assert!(stop
        .message
        .ends_with("this request broadcast, admitted and queued nothing"));
    stop
}

/// The bodies the refusal is asked of: the form as the subject, as an unproven
/// ancestor, as an entry the subject does not reach, and with a path whose
/// root is refused.
fn refused_bodies(tail: &[u8]) -> Vec<(TaggedBEEF, String)> {
    let fund = funding();
    let form = spend(&fund.id(), &[&UNLISTED_FORM_PREFIX, tail]);
    let mut parent = spend(&fund.id(), &[&UNLISTED_FORM_PREFIX, &[0x51]]);
    parent.outputs[1].satoshis = Some(900);
    let mut child = spend(&parent.id(), &[&[0x51], tail]);
    child.inputs[0].source_output_index = 1;
    let plain = spend(&fund.id(), &[&[0x51], tail]);
    let stray = spend(&"55".repeat(32), &[&UNLISTED_FORM_PREFIX]);
    let at = |tx: &Transaction| tx.id();
    vec![
        (body(&[(&fund, Some(H)), (&form, None)]), at(&form)),
        (
            body(&[(&fund, Some(H)), (&parent, None), (&child, None)]),
            at(&parent),
        ),
        (
            body(&[(&fund, Some(H)), (&stray, None), (&plain, None)]),
            at(&stray),
        ),
        (body(&[(&form, Some(REFUSED))]), at(&form)),
    ]
}

/// The walk policy off and on: refused with its code, and nothing converted,
/// put at rest or broadcast. The same body with an ordinary first output goes
/// on, so the stand-ins do count.
#[tokio::test]
async fn form_w1_a_the_gated_arm_refuses_before_the_conversion() {
    for scripts in BOTH {
        for (tagged, txid) in refused_bodies(&[0x51]) {
            let h = host(false);
            refusal(h.arm(tagged, scripts).await, &txid);
            assert_eq!(h.seen(), (0, 0, 0), "{scripts:?}");
            assert_eq!(h.row(&txid).await, None);
        }
        let (h, fund) = (host(false), funding());
        let plain = spend(&fund.id(), &[&[0x51], &[0x51]]);
        let tagged = body(&[(&fund, Some(H)), (&plain, None)]);
        assert_eq!(h.arm(tagged, scripts).await, Answer::Admitted(plain.id()));
        assert_eq!(h.seen(), (1, 0, 1), "{scripts:?}");
    }
}

/// Past the in-request budget: the deferral never happens and nothing is put
/// at rest; the ordinary body of that size is.
#[tokio::test]
async fn form_w1_b_a_body_past_the_request_budget_is_never_put_at_rest() {
    let mut tail = vec![0x00, 0x6a, 0x4e];
    tail.extend((300 * 1024u32).to_le_bytes());
    tail.extend(vec![0u8; 300 * 1024]);
    for scripts in BOTH {
        for (tagged, txid) in refused_bodies(&tail) {
            let h = host(false);
            refusal(h.arm(tagged, scripts).await, &txid);
            assert_eq!(h.seen(), (0, 0, 0), "{scripts:?}");
        }
        let (h, fund) = (host(false), funding());
        let plain = spend(&fund.id(), &[&[0x51], &tail]);
        let tagged = body(&[(&fund, Some(H)), (&plain, None)]);
        assert_eq!(h.arm(tagged, scripts).await, Answer::Deferred);
        assert_eq!(h.seen(), (1, 1, 0));
    }
}

/// The header service silent: 503, retryable, no code, and nothing at rest. A
/// deferred job is run again on it and settled by the refusal; each is counted
/// under an existing reason.
#[tokio::test]
async fn form_w1_c_the_not_now_and_how_a_deferred_job_settles() {
    let form = spend(&funding().id(), &[&UNLISTED_FORM_PREFIX]);
    for scripts in BOTH {
        let h = host(true);
        let answer = h.arm(body(&[(&form, Some(H))]), scripts).await;
        let Answer::Stopped(stop) = answer else {
            panic!("stopped, got {answer:?}");
        };
        assert_eq!((stop.status, stop.code), (503, None));
        assert_eq!(h.seen(), (0, 0, 0));
        let text = serde_json::to_string(&RetryableErrorBody {
            status: "error",
            message: &stop.message,
            retryable: true,
        })
        .unwrap();
        assert_eq!(settle_answer(stop.status, &text), Settle::Again);

        let h = host(false);
        let answer = h.arm(body(&[(&form, None)]), scripts).await;
        let stop = refusal(answer, &form.id());
        let text = serde_json::to_string(&CodedErrorBody {
            status: "error",
            code: stop.code.unwrap(),
            description: &stop.message,
            message: &stop.message,
        })
        .unwrap();
        assert_eq!(settle_answer(stop.status, &text), Settle::Done);
    }
    for (silent, at, slug) in [
        (true, Some(H), "walk_could_not_run"),
        (false, None, "invalid_proof"),
    ] {
        let tagged = body(&[(&form, at)]);
        let e = form_first(&host(silent).engine, &tagged.beef, || ())
            .await
            .unwrap_err();
        assert_eq!(SubmitReason::engine(&e).slug(), slug);
        // A resumed run whose earlier run posted the subject says so.
        let resumed = FormStop::of(&e, true).message;
        assert!(resumed.contains(PROOF_LIMB_EARLIER_RUN_WORDS), "{resumed}");
        assert!(!resumed.contains("this request"), "{resumed}");
    }
}

/// A MINED transaction of the form alone: with a root the headers accept it is
/// admitted and its row keeps that path; with a refused root it is the 400 and
/// nothing was broadcast (`form_w1_a`'s last body). Where the entry names
/// another path than the one asked, the row holds the accepted one alone. Any
/// other mined claim is stripped as before, byte for byte.
#[tokio::test]
async fn form_w1_d_a_mined_one_is_admitted_with_its_checked_path() {
    let form = spend(&funding().id(), &[&UNLISTED_FORM_PREFIX, &[0x51]]);
    let id = form.id();
    let mut twice = Beef::new();
    twice.merge_bump(path(&id, H));
    let named = twice.merge_bump(path(&id, REFUSED));
    twice.merge_raw_tx(form.to_binary(), Some(named));
    let twice = TaggedBEEF::new(twice.to_binary(), vec![TOPIC.into()]);
    assert_eq!(
        beef_limits::own_bump(&twice.beef, &id).map(|p| p.block_height),
        Some(REFUSED),
        "the entry names the other path"
    );
    for scripts in BOTH {
        for tagged in [body(&[(&form, Some(H))]), twice.clone()] {
            let h = host(false);
            assert_eq!(h.arm(tagged, scripts).await, Answer::Admitted(id.clone()));
            assert_eq!(h.seen(), (1, 0, 1));
            let row = h.row(&id).await.expect("the row holds its body");
            let kept = beef_limits::own_bump(&row, &id).expect("the row keeps a path");
            assert_eq!(kept.block_height, H);
            assert_eq!(Beef::from_binary(&row).unwrap().bumps.len(), 1);
        }
    }

    let (fund, plain) = (funding(), spend(&funding().id(), &[&[0x51]]));
    for tagged in [
        body(&[(&plain, Some(H))]),
        body(&[(&fund, Some(H)), (&plain, Some(H + 1))]),
        body(&[(&form, Some(H)), (&spend(&id, &[&[0x51]]), Some(H + 1))]),
    ] {
        let read = crate::ef::GatedRead::of(&tagged.beef).unwrap();
        let raw = read.proven_subject_raw();
        let (efs, subject) = read.ef_batch().unwrap();
        assert!(efs.is_empty());
        let stored = mined_claim_body(&tagged.beef, &subject, raw.as_deref());
        assert!(!beef_limits::has_proof(
            stored.as_deref().unwrap(),
            &subject
        ));
        assert_eq!(
            stored,
            crate::ef::strip_subject_bump(&tagged.beef, &subject)
        );
    }
}

/// The route's order: each of its two reads of a body is made through
/// `form_first`, outside any condition on the script policy, after the frame's
/// limbs and before the conversion, the deferral, the door's "not yet" and the
/// broadcaster; each stop returns the one answer; the mined claim's body is
/// `mined_claim_body`'s.
#[test]
fn form_w1_e_the_route_asks_before_each_read() {
    let src = include_str!("routes.rs");
    let parts = &src[src.find("async fn submit_parts(").unwrap()..];
    let parts = &parts[..parts.find("\n}\n").unwrap()];
    let at = |needle: &str| {
        parts
            .find(needle)
            .unwrap_or_else(|| panic!("submit_parts holds {needle}"))
    };
    let first = at(
        "read = match form_first(engine, &tagged_beef.beef, || {\n            \
         crate::ef::GatedRead::of(&tagged_beef.beef)\n        })\n        .await\n",
    );
    let second = at("form_first(engine, &merged, || crate::ef::GatedRead::of(&merged)).await");
    assert_eq!(parts.matches("GatedRead::of(").count(), 2);
    assert!(at("intake_proof_answer(") < first && at("intake_memory_answer(") < first);
    assert!(first < second);
    for later in [
        "ScriptPolicy::Execute",
        "read.ef_batch()",
        "gated_not_yet(",
        "crate::ef_deferred::defer(",
        "crate::broadcaster::ArcadeBroadcaster::new(",
        ".submit_with_report(",
        "enqueue_replay(",
    ] {
        assert!(second < at(later), "{later}");
    }
    let answer = "return form_stop_answer(&e, budget.resumed_mid_walk());";
    assert_eq!(
        parts[first..at("read.ef_batch()")].matches(answer).count(),
        2
    );
    assert!(!parts.contains("strip_subject_bump("));
    assert_eq!(parts.matches("mined_claim_body(").count(), 1);
}
