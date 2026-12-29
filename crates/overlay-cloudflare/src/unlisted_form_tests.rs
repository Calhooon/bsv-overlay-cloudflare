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
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

const TOPIC: &str = "tm_form";
const H: u32 = 800_000;
/// The height no root of which is accepted.
const REFUSED: u32 = 700_000;
const NOT_CARRIED: &str = "is a source this body does not carry";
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
    /// The raws the couriers serve, by txid.
    couriers: Vec<(String, String)>,
    /// What the proof ladder answers, by txid; a txid it does not hold has no
    /// path to be had.
    ladder: Vec<(String, Result<Option<String>, String>)>,
    /// The txids the ladder was asked for.
    asked: RefCell<Vec<String>>,
    /// The completed body as it went on, and the legs converted from it.
    gated: RefCell<Vec<u8>>,
    legs: RefCell<Vec<String>>,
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
        couriers: Vec::new(),
        ladder: Vec::new(),
        asked: RefCell::default(),
        gated: RefCell::default(),
        legs: RefCell::default(),
        store,
        converted: Cell::new(0),
        at_rest: Cell::new(0),
        broadcast: Cell::new(0),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Answer {
    /// The status and the body served.
    Stopped(u16, String),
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

    /// The proof ladder's stand-in.
    fn path_of(&self, txid: &str) -> Result<Option<String>, String> {
        self.asked.borrow_mut().push(txid.to_string());
        let held = self.ladder.iter().find(|(of, _)| of == txid);
        held.map_or(Ok(None), |(_, answer)| answer.clone())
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
            Err(stop) => return stopped(&stop, &[]),
        };
        let missing = read.missing_sources();
        let mut raws = self.couriers.clone();
        raws.retain(|(txid, _)| missing.contains(txid) && missing.len() <= MAX_COMPLETED_SOURCES);
        let paths = form_source_paths(&read, &raws, async |txid| self.path_of(&txid)).await;
        let (gated, read) = if raws.is_empty() {
            (tagged.beef.clone(), read)
        } else {
            match completed_first(&self.engine, &tagged.beef, &raws, &paths).await {
                Ok((merged, read)) => (merged, read.unwrap()),
                Err(stop) => return stopped(&stop, &raws),
            }
        };
        let raw = read.proven_subject_raw();
        self.converted.set(self.converted.get() + 1);
        let (efs, subject) = read.ef_batch().unwrap();
        self.gated.replace(gated.clone());
        self.legs
            .replace(efs.iter().map(|leg| leg.txid.clone()).collect());
        if !EfWork::of(&efs, &subject).fits_request() {
            crate::ef_deferred::at_rest_stream(&tagged).unwrap();
            self.at_rest.set(self.at_rest.get() + 1);
            return Answer::Deferred;
        }
        if scripts == ScriptPolicy::Execute {
            let walk = self.engine.verify_scripts_only(&gated, &subject).await;
            // A courier's parent brings no source of its own: past the subject the network judges.
            let judged = matches!(
                walk,
                Ok(_)
                    | Err(EngineError::ScriptWalkInconclusive {
                        subject_judged: true,
                        ..
                    })
            );
            assert!(judged, "{walk:?}");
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

/// The gated door's answer for a stop (`form_stop_answer`, less the response).
fn stopped(stop: &FormStop, fetched: &[(String, String)]) -> Answer {
    let message = stop.message(false, fetched);
    let answer = engine_error_answer(&stop.error, &message);
    Answer::Stopped(answer.status, serde_json::to_string(&answer.body).unwrap())
}

/// The refusal: a coded 400 naming `txid`. Answers its words and its body.
fn refusal(answer: Answer, txid: &str) -> (String, String) {
    let Answer::Stopped(status, text) = answer else {
        panic!("stopped, got {answer:?}");
    };
    let served: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        (status, &served["code"]),
        (400, &"ERR_UNLISTED_FORM".into())
    );
    let message = served["message"].as_str().unwrap().to_string();
    assert!(message.contains(txid), "{message}");
    assert!(message.ends_with("this request broadcast, admitted and queued nothing"));
    (message, text)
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
            let (words, _) = refusal(h.arm(tagged, scripts).await, &txid);
            assert!(!words.contains(NOT_CARRIED), "{words}");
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
        let Answer::Stopped(status, text) = answer else {
            panic!("stopped, got {answer:?}");
        };
        let served: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!((status, &served["retryable"]), (503, &true.into()));
        assert_eq!(served.get("code"), None);
        assert_eq!(h.seen(), (0, 0, 0));
        assert_eq!(settle_answer(status, &text), Settle::Again);

        let h = host(false);
        let answer = h.arm(body(&[(&form, None)]), scripts).await;
        let (_, text) = refusal(answer, &form.id());
        assert_eq!(settle_answer(400, &text), Settle::Done);
    }
    for (silent, at, slug) in [
        (true, Some(H), "walk_could_not_run"),
        (false, None, "invalid_proof"),
    ] {
        let tagged = body(&[(&form, at)]);
        let stop = form_first(&host(silent).engine, &tagged.beef, || ())
            .await
            .unwrap_err();
        assert_eq!(SubmitReason::engine(&stop.error).slug(), slug);
        // A resumed run whose earlier run posted the subject says so.
        let resumed = stop.message(true, &[]);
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

/// THE COMPLETED BODY is asked too. The submitted body holds none; the parent
/// a courier serves is of the form: refused, naming it as a source the body
/// does not carry, and nothing converted, put at rest or broadcast. With the
/// parent's path in the submitted body, or an ordinary parent, it goes on.
#[tokio::test]
async fn form_w1_f_the_completed_body_is_asked() {
    for scripts in BOTH {
        for (lock, proven, goes_on) in [
            (&UNLISTED_FORM_PREFIX[..], false, false),
            (&UNLISTED_FORM_PREFIX[..], true, true),
            (&[0x51][..], false, true),
        ] {
            let mut parent = spend(&funding().id(), &[lock, &[0x51]]);
            parent.outputs[1].satoshis = Some(900);
            let mut child = spend(&parent.id(), &[&[0x51]]);
            child.inputs[0].source_output_index = 1;
            let mut beef = Beef::new();
            if proven {
                beef.merge_bump(path(&parent.id(), H));
            }
            beef.merge_raw_tx(child.to_binary(), None);
            let tagged = TaggedBEEF::new(beef.to_binary(), vec![TOPIC.into()]);
            let submitted = overlay_engine::unlisted_form::scan(&tagged.beef);
            assert!(submitted.followed && submitted.found.is_empty());

            let mut h = host(false);
            h.couriers = vec![(parent.id(), parent.to_hex())];
            if goes_on {
                let answer = h.arm(tagged, scripts).await;
                assert!(!matches!(answer, Answer::Stopped(..)), "{answer:?}");
                assert_eq!(h.seen(), (1, 0, 1), "{scripts:?}");
                assert!(h.asked.borrow().is_empty(), "the ladder has nothing to add");
                continue;
            }
            let (words, _) = refusal(h.arm(tagged, scripts).await, &parent.id());
            let whose = format!("{} {NOT_CARRIED}", parent.id());
            assert!(words.contains(&whose), "{words}");
            assert_eq!(h.seen(), (0, 0, 0), "{scripts:?}");
        }
    }
}

/// `count` mined parents of the form, and a transaction that spends the second
/// output of each.
fn child_of_the_form(count: usize) -> (Vec<Transaction>, Transaction) {
    let parents: Vec<Transaction> = (0..count)
        .map(|n| {
            let source = format!("{:064x}", 0x7700 + n);
            let mut parent = spend(&source, &[&UNLISTED_FORM_PREFIX, &[0x51]]);
            parent.outputs[1].satoshis = Some(900);
            parent
        })
        .collect();
    let mut child = spend(&parents[0].id(), &[&[0x51]]);
    child.inputs[0].source_output_index = 1;
    for parent in &parents[1..] {
        let mut input = TransactionInput::new(parent.id(), 1);
        input.unlocking_script = Some(UnlockingScript::from_binary(&[]).unwrap());
        child.inputs.push(input);
    }
    (parents, child)
}

/// The couriers serve each parent's raw, and the ladder its path at [`H`].
fn served(h: &mut Host, parents: &[Transaction]) {
    h.couriers = parents.iter().map(|p| (p.id(), p.to_hex())).collect();
    h.ladder = parents
        .iter()
        .map(|p| (p.id(), Ok(Some(path(&p.id(), H).to_hex()))))
        .collect();
}

/// The body holds none; its missing parent is a MINED one of the form, which a
/// courier serves. The ladder has its path: the request goes on, the completed
/// body holding that parent with the path, the parent no leg of the batch, and
/// the stored row holding no transaction of the form. The subject unproven.
#[tokio::test]
async fn form_w1_h_a_mined_missing_parent_goes_on_with_the_path_the_ladder_finds() {
    a_mined_parent_goes_on(None).await;
}

/// The same for a subject itself proven and sent alone: a mined claim, no leg.
#[tokio::test]
async fn form_w1_i_a_proven_subject_sent_alone_goes_on_with_its_parents_path() {
    a_mined_parent_goes_on(Some(H + 1)).await;
}

async fn a_mined_parent_goes_on(subject_height: Option<u32>) {
    for scripts in BOTH {
        let (parents, child) = child_of_the_form(1);
        let mut h = host(false);
        served(&mut h, &parents);
        let answer = h.arm(body(&[(&child, subject_height)]), scripts).await;
        assert_eq!(answer, Answer::Admitted(child.id()), "{scripts:?}");
        assert_eq!(h.seen(), (1, 0, 1), "{scripts:?}");
        assert_eq!(*h.asked.borrow(), [parents[0].id()]);
        let gated = h.gated.take();
        let held = beef_limits::own_bump(&gated, &parents[0].id());
        assert_eq!(held.map(|p| p.block_height), Some(H), "with its path");
        let legs = subject_height.map_or_else(|| vec![child.id()], |_| Vec::new());
        assert_eq!(*h.legs.borrow(), legs);
        let row = h.row(&child.id()).await.expect("the row holds its body");
        assert!(overlay_engine::unlisted_form::scan(&row).found.is_empty());
    }
}

/// No path to be had: the final 400, naming the parent as a source the body
/// does not carry. Not answered, by the ladder or by the header service: the
/// retryable 503, nothing judged, and a deferred job runs again. Nothing is
/// converted, put at rest or broadcast in either.
#[tokio::test]
async fn form_w1_j_with_no_path_it_is_the_refusal_and_with_no_answer_the_not_now() {
    let (parents, child) = child_of_the_form(1);
    let parent = parents[0].id();
    let path_at = |height: u32| Ok(Some(path(&parent, height).to_hex()));
    for scripts in BOTH {
        for subject_height in [None, Some(H + 1)] {
            for (silent, ladder, stops_at) in [
                (false, Ok(None), 400),
                // A path whose root the engine's own tracker refuses.
                (false, path_at(REFUSED), 400),
                (false, Err("no answer".to_string()), 503),
                (true, path_at(H), 503),
            ] {
                let mut h = host(silent);
                served(&mut h, &parents);
                h.ladder = vec![(parent.clone(), ladder)];
                let answer = h.arm(body(&[(&child, subject_height)]), scripts).await;
                assert_eq!(h.seen(), (0, 0, 0), "{scripts:?}");
                assert_eq!(h.row(&child.id()).await, None);
                if stops_at == 400 {
                    let (words, text) = refusal(answer, &parent);
                    let whose = format!("{parent} {NOT_CARRIED}");
                    assert!(words.contains(&whose), "{words}");
                    assert_eq!(settle_answer(400, &text), Settle::Done);
                    continue;
                }
                let Answer::Stopped(status, text) = answer else {
                    panic!("stopped, got {answer:?}");
                };
                let served: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!((status, &served["retryable"]), (503, &true.into()));
                assert_eq!(served.get("code"), None);
                assert!(text.contains(&parent), "{text}");
                assert_eq!(settle_answer(status, &text), Settle::Again);
            }
        }
    }
}

/// The bound: as many as the arm fetches go on, each with its path. One more
/// and the arm fetches none and asks for none; handed one more all the same,
/// the ladder is asked for no more than the bound and the last is refused.
#[tokio::test]
async fn form_w1_k_no_more_paths_are_asked_for_than_the_bound() {
    assert_eq!(MAX_COMPLETED_SOURCES, 4);
    let (parents, child) = child_of_the_form(MAX_COMPLETED_SOURCES);
    let mut h = host(false);
    served(&mut h, &parents);
    let answer = h.arm(body(&[(&child, None)]), ScriptPolicy::Execute).await;
    assert_eq!(answer, Answer::Admitted(child.id()));
    assert_eq!(h.asked.borrow().len(), MAX_COMPLETED_SOURCES);
    for parent in &parents {
        assert!(beef_limits::has_proof(&h.gated.borrow(), &parent.id()));
    }

    let (parents, child) = child_of_the_form(MAX_COMPLETED_SOURCES + 1);
    let mut h = host(false);
    served(&mut h, &parents);
    let tagged = body(&[(&child, Some(H + 1))]);
    let answer = h.arm(tagged.clone(), ScriptPolicy::Execute).await;
    assert_eq!(answer, Answer::Admitted(child.id()), "as submitted");
    assert!(h.asked.borrow().is_empty());

    let read = crate::ef::GatedRead::of(&tagged.beef).unwrap();
    let paths = form_source_paths(&read, &h.couriers, async |txid| h.path_of(&txid)).await;
    assert_eq!(h.asked.borrow().len(), MAX_COMPLETED_SOURCES);
    let completed = completed_first(&h.engine, &tagged.beef, &h.couriers, &paths).await;
    let stop = completed.map(|_| ()).expect_err("one has no path");
    let last = parents[MAX_COMPLETED_SOURCES].id();
    refusal(stopped(&stop, &h.couriers), &last);
}

/// The path the ladder found proves the source it was asked for alone: another
/// transaction of the body that the same path carries keeps the claim it was
/// submitted with, so it is converted and broadcast as before.
#[tokio::test]
async fn form_w1_l_a_sources_path_proves_no_other_transaction_of_the_body() {
    let (parents, child) = child_of_the_form(1);
    let mut h = host(false);
    served(&mut h, &parents);
    let leaves = vec![
        MerklePathLeaf::new_txid(0, parents[0].id()),
        MerklePathLeaf::new_txid(1, child.id()),
    ];
    let both = MerklePath::new(H, vec![leaves]).unwrap();
    h.ladder = vec![(parents[0].id(), Ok(Some(both.to_hex())))];
    let answer = h.arm(body(&[(&child, None)]), ScriptPolicy::Execute).await;
    assert_eq!(answer, Answer::Admitted(child.id()));
    assert_eq!(*h.legs.borrow(), [child.id()]);
}

/// The question comes BEFORE the read, by what happens: a body the read itself
/// would refuse, in other words, is answered by the question and never read;
/// a body that goes on is read after its root was asked.
#[tokio::test]
async fn form_w1_g_the_question_comes_before_the_read() {
    /// Accepts every root, and notes that it was asked.
    struct Noting(Arc<Mutex<Vec<&'static str>>>);
    #[async_trait::async_trait]
    impl ChainTracker for Noting {
        async fn is_valid_root_for_height(
            &self,
            _: &str,
            _: u32,
        ) -> Result<bool, ChainTrackerError> {
            self.0.lock().unwrap().push("asked");
            Ok(true)
        }
        async fn current_height(&self) -> Result<u32, ChainTrackerError> {
            Ok(H + 1_000)
        }
    }
    let form = spend(&"55".repeat(32), &[&UNLISTED_FORM_PREFIX]);
    let noted = Arc::new(Mutex::new(Vec::new()));
    let engine = overlay_engine::builder::EngineBuilder::new(Box::new(MemoryStorage::new()))
        .with_chain_tracker(Box::new(Noting(Arc::clone(&noted))))
        .build();
    let read = |bytes: &[u8]| {
        noted.lock().unwrap().push("read");
        let batch = crate::ef::GatedRead::of(bytes).and_then(crate::ef::GatedRead::ef_batch);
        batch.map(|(efs, _)| efs.len())
    };

    // Its source is absent: read, it is the conversion's refusal.
    let unproven = body(&[(&form, None)]).beef;
    assert!(read(&unproven).is_err());
    noted.lock().unwrap().clear();
    let stop = form_first(&engine, &unproven, || read(&unproven))
        .await
        .expect_err("stopped by the question");
    assert_eq!(stop.txid, form.id());
    assert_eq!(*noted.lock().unwrap(), Vec::<&str>::new(), "never read");

    let proven = body(&[(&form, Some(H))]).beef;
    let goes_on = form_first(&engine, &proven, || read(&proven)).await;
    assert!(goes_on.expect("not stopped").is_ok());
    assert_eq!(*noted.lock().unwrap(), ["asked", "read"]);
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
    let second = at("match completed_first(engine, &tagged_beef.beef, &raws, &paths).await {");
    // The couriers' sources get their paths between the two, from the one ladder read that tells silence apart.
    let paths = at("paths = form_source_paths(&read, &raws, async |txid| {\n                \
         fetcher.fetch_verified_proof_or_silence(&txid).await\n            })\n            .await;\n");
    assert!(first < paths && paths < second);
    assert!(at("if missing.len() > MAX_COMPLETED_SOURCES {") < paths);
    assert_eq!(parts.matches("GatedRead::of(").count(), 1);
    for merge in ["merge_raw_sources(", "merge_raw_sources_with_paths("] {
        assert!(!parts.contains(merge), "{merge}");
    }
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
    let answer = "return form_stop_answer(&stop, budget.resumed_mid_walk(), &";
    assert_eq!(
        parts[first..at("read.ef_batch()")].matches(answer).count(),
        2
    );
    assert!(!parts.contains("strip_subject_bump("));
    assert_eq!(parts.matches("mined_claim_body(").count(), 1);
}

const REFUSED_TOTAL: &str = "submit_unlisted_form_refused_total";
const NOT_NOW_TOTAL: &str = "submit_unlisted_form_not_now_total";

/// What one request (or a deferred job's `run`) that is answered with `error` counts, by the calls the route makes: at
/// the gated arm's stop, or (`engine`) where the engine's own submit ended in it; and its end.
fn counted(
    error: &EngineError,
    engine: bool,
    run: bool,
) -> std::collections::BTreeMap<String, u64> {
    let counters = SubmitCounters::new();
    counters.reason(SubmitReason::engine(error));
    if engine {
        counted_failure(error, &counters);
    } else {
        counters.unlisted_form(error);
    }
    let status = engine_error_answer(error, "words").status;
    if run {
        counters.finish_run(status)
    } else {
        counters.finish_answer(status)
    }
    .take_deltas()
}

/// Each answer of the form moves its own counter by exactly one, at the gated arm's question (the submitted body and
/// the completed one) and at the engine's own submit (the ungated arm), in a request and in a deferred job's run,
/// beside the status and reason rows a request counted before.
#[tokio::test]
async fn form_w5_a_each_answer_moves_its_own_counter_by_one() {
    async fn ungated(h: &Host, tagged: &TaggedBEEF, mode: SubmitMode) -> EngineError {
        let answer = h.engine.submit_with_report(tagged, mode).await;
        answer.expect_err("stopped by the engine")
    }
    let of_each = |errors: &[EngineError], own: &str, status: &str, reason: &str| {
        for e in errors {
            let expected = [own, status, reason].map(|name| (name.to_string(), 1));
            for engine in [false, true] {
                assert_eq!(counted(e, engine, false), expected.clone().into(), "{e}");
                let run = counted(e, engine, true);
                assert_eq!(run, [(own.to_string(), 1)].into(), "{e}");
            }
        }
    };
    const UNGATED: [SubmitMode; 2] = [SubmitMode::CurrentTx, SubmitMode::HistoricalTx];

    let mut refused = Vec::new();
    for (tagged, _) in refused_bodies(&[0x51]) {
        let h = host(false);
        let stop = form_first(&h.engine, &tagged.beef, || ()).await;
        refused.push(stop.expect_err("stopped at the gated arm").error);
        for mode in UNGATED {
            refused.push(ungated(&h, &tagged, mode).await);
        }
    }
    let source = spend(&funding().id(), &[&UNLISTED_FORM_PREFIX, &[0x51]]);
    let fetched = [(source.id(), hex::encode(source.to_binary()))];
    let child = body(&[(&spend(&source.id(), &[&[0x51]]), None)]);
    let h = host(false);
    let none = SourcePaths::default();
    let stop = completed_first(&h.engine, &child.beef, &fetched, &none).await;
    refused.push(stop.err().expect("the completed body").error);
    of_each(
        &refused,
        REFUSED_TOTAL,
        "submit_answer_400_total",
        "submit_answer_reason_invalid_proof_total",
    );

    // The chain tracker does not answer, or the ladder does not for a fetched source.
    let mut not_now = Vec::new();
    let form = spend(&funding().id(), &[&UNLISTED_FORM_PREFIX]);
    let (h, tagged) = (host(true), body(&[(&form, Some(H))]));
    let stop = form_first(&h.engine, &tagged.beef, || ()).await;
    not_now.push(stop.expect_err("stopped at the gated arm").error);
    for mode in UNGATED {
        not_now.push(ungated(&h, &tagged, mode).await);
    }
    let silent = SourcePaths {
        silent: vec![(source.id(), "no answer".into())],
        ..SourcePaths::default()
    };
    let stop = completed_first(&host(false).engine, &child.beef, &fetched, &silent).await;
    not_now.push(stop.err().expect("the completed body").error);
    of_each(
        &not_now,
        NOT_NOW_TOTAL,
        "submit_answer_503_total",
        "submit_answer_reason_walk_could_not_run_total",
    );
}

/// An ordinary body moves neither, whether it goes on, its root is refused or the chain tracker is silent.
#[tokio::test]
async fn form_w5_b_an_ordinary_body_moves_neither() {
    let plain = spend(&funding().id(), &[&[0x51]]);
    let mut stopped = 0;
    for (silent, height) in [(false, H), (false, REFUSED), (true, H)] {
        let (h, tagged) = (host(silent), body(&[(&plain, Some(height))]));
        assert!(form_first(&h.engine, &tagged.beef, || ()).await.is_ok());
        let answer = h
            .engine
            .submit_with_report(&tagged, SubmitMode::HistoricalTx);
        if let Err(e) = answer.await {
            stopped += 1;
            for (engine, run) in [(false, false), (false, true), (true, false), (true, true)] {
                let counts = counted(&e, engine, run);
                assert!(!counts.keys().any(|name| name.contains("unlisted_form")));
            }
            let line = counted_failure(&e, &SubmitCounters::new());
            assert_eq!(line, engine_error_status(&e).to_string());
        }
    }
    assert_eq!(stopped, 2, "the refused root and the silent tracker");
}

/// The "(submit failed)" line carries the engine's words for the form, bounded.
#[tokio::test]
async fn form_w5_c_the_submit_failed_line_says_what_stopped_it() {
    let h = host(false);
    for (tagged, txid) in refused_bodies(&[0x51]) {
        let answer = h
            .engine
            .submit_with_report(&tagged, SubmitMode::HistoricalTx);
        let e = answer.await.expect_err("refused");
        let line = counted_failure(&e, &SubmitCounters::new());
        assert_eq!(line, format!("400: {e}"));
        assert!(line.contains(&txid) && line.contains("not proven here"));
    }
    let why = "x".repeat(2 * FAILED_WORDS_MAX);
    let txid = "ab".repeat(32);
    let long = overlay_engine::unlisted_form::FormAnswer::TrackerFault { txid, why };
    let long = long.into_submit().expect_err("not now");
    let line = counted_failure(&long, &SubmitCounters::new());
    assert_eq!(line.chars().count(), "503: ".len() + FAILED_WORDS_MAX);
}

/// The wiring, from the source: every place that answers one counts it once (the gated arm's stop, the engine's
/// refusal in `submit_parts`, `/admin/readmit`), the engine arm's line carries its words, and both names are served
/// at 0.
#[test]
fn form_w5_d_every_answer_of_the_form_is_counted_where_it_is_made() {
    let src = include_str!("routes.rs");
    let prod = &src[..src.find("#[cfg(test)]").unwrap()];
    let function = |head: &str| {
        let body = &prod[prod.find(head).unwrap()..];
        &body[..body.find("\n}\n").unwrap()]
    };
    let stop = function("fn form_stop_answer(");
    let parts = function("async fn submit_parts(");
    let failed = &parts[..parts.find("return engine_error_answer(&e,").unwrap()];
    let failed = &failed[failed.rfind("Err(e) => {").unwrap()..];
    let readmit = &prod[..prod.find("(resubmit: {e})").unwrap()];
    let readmit = &readmit[readmit.rfind("Err(e) => {").unwrap()..];
    for (arm, count) in [
        (stop, "counters.unlisted_form(&stop.error);"),
        (failed, "let status = counted_failure(&e, counters);"),
        (readmit, "crate::ops::unlisted_form_counter(&e), env.d1("),
        (readmit, "crate::ops::bump_counter(&db, name, 1).await;"),
        (failed, "(submit failed)\", status);"),
    ] {
        assert_eq!(arm.matches(count).count(), 1, "{count}");
    }
    assert_eq!(prod.matches("counters.unlisted_form(").count(), 2);
    assert_eq!(prod.matches("counted_failure(&").count(), 1);
    assert_eq!(
        prod.matches("engine_error_answer(&").count(),
        3,
        "the three places above"
    );

    let ops = include_str!("ops.rs");
    let read = &ops[ops.find("async fn read_counters(").unwrap()..];
    let seeded = &read[..read.find("obj[name] = json!(0);").unwrap()];
    for (name, constant, served) in [
        (
            REFUSED_TOTAL,
            "COUNTER_SUBMIT_UNLISTED_FORM_REFUSED,",
            crate::ops::COUNTER_SUBMIT_UNLISTED_FORM_REFUSED,
        ),
        (
            NOT_NOW_TOTAL,
            "COUNTER_SUBMIT_UNLISTED_FORM_NOT_NOW,",
            crate::ops::COUNTER_SUBMIT_UNLISTED_FORM_NOT_NOW,
        ),
    ] {
        assert!(seeded.contains(constant), "{constant}");
        assert_eq!(served, name);
    }
}
