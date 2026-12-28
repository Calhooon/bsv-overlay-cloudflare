//! An unproven transaction whose first output's script begins with the seven
//! bytes of `unlisted_form::UNLISTED_FORM_PREFIX` is refused by a submit
//! wherever it stands in the body; presented with a merkle path whose root the
//! chain tracker accepts it passes (GHSA-hv77-8rpq-h6j9, the check the key
//! library applies since its 0.12.0).
//!
//! Each pin is red with the call removed.
// bsv-stack-lean #134: test code
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use async_trait::async_trait;
use bsv_overlay_engine::builder::EngineBuilder;
use bsv_overlay_engine::engine::{DoorBudget, Engine, EngineError, WalkBreachPolicy, WalkLimb};
use bsv_overlay_engine::storage::memory::MemoryStorage;
use bsv_overlay_engine::storage::Storage;
use bsv_overlay_engine::topic_manager::{TopicManager, TopicManagerError};
use bsv_overlay_engine::types::*;
use bsv_overlay_engine::unlisted_form::{
    is_unlisted_form, is_unlisted_form_not_now, is_unlisted_form_refusal, FormAnswer,
    UNLISTED_FORM_PREFIX,
};
use bsv_rs::script::{LockingScript, Script, UnlockingScript};
use bsv_rs::transaction::{
    Beef, ChainTracker, ChainTrackerError, MerklePath, MerklePathLeaf, Transaction,
    TransactionInput, TransactionOutput,
};
use std::cell::Cell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

const TOPIC: &str = "tm_form";
const H: u32 = 800_000;
const MODES: [SubmitMode; 3] = [
    SubmitMode::CurrentTx,
    SubmitMode::HistoricalTx,
    SubmitMode::HistoricalTxNoSpv,
];
const POLICIES: [WalkBreachPolicy; 2] =
    [WalkBreachPolicy::NotNow, WalkBreachPolicy::NetworkAccepted];

/// Admits every output of whatever it is asked, and counts what it is asked.
struct AdmitAll(Rc<Cell<usize>>);

#[async_trait(?Send)]
impl TopicManager for AdmitAll {
    async fn identify_admissible_outputs(
        &self,
        tx: &Transaction,
        _: &[u8],
        _: Option<&[u8]>,
        _: SubmitMode,
        _: &TopicAdmittanceContext,
    ) -> Result<AdmittanceInstructions, TopicManagerError> {
        self.0.set(self.0.get() + 1);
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

/// Accepts every root but those of `refused` heights; while `down`, answers
/// nothing.
#[derive(Clone, Default)]
struct Roots {
    refused: Vec<u32>,
    down: bool,
    tip: Option<u32>,
    asked: Arc<Mutex<Vec<u32>>>,
}

#[async_trait]
impl ChainTracker for Roots {
    async fn is_valid_root_for_height(&self, _: &str, h: u32) -> Result<bool, ChainTrackerError> {
        self.asked.lock().unwrap().push(h);
        if self.down {
            return Err(ChainTrackerError::NetworkError("no answer".into()));
        }
        Ok(!self.refused.contains(&h))
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(self.tip.unwrap_or(H + 1_000))
    }
}

/// Spends `spent` (an empty unlocking script) and pays `outputs`.
fn spend(spent: &[(&Transaction, u32)], outputs: &[(&[u8], u64)]) -> Transaction {
    let mut tx = Transaction::new();
    for (source, vout) in spent {
        let mut input = TransactionInput::new(source.id(), *vout);
        input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
        tx.inputs.push(input);
    }
    for (lock, sats) in outputs {
        tx.outputs.push(TransactionOutput::new(
            *sats,
            LockingScript::from_binary(lock).unwrap(),
        ));
    }
    tx
}

/// A funding transaction (proven wherever it is used): two `OP_1` coins.
fn funding() -> Transaction {
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new("77".repeat(32), 0);
    input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
    tx.inputs.push(input);
    for _ in 0..2 {
        tx.outputs.push(TransactionOutput::new(
            1_000,
            LockingScript::from_binary(&[0x51]).unwrap(),
        ));
    }
    tx
}

/// Of the form, over `funding:0`: its marker output, then an `OP_1` coin.
fn of_the_form(funding: &Transaction) -> Transaction {
    let tx = spend(
        &[(funding, 0)],
        &[(&UNLISTED_FORM_PREFIX, 0), (&[0x51], 900)],
    );
    assert!(is_unlisted_form(&tx.to_binary()));
    tx
}

fn path(txid: &str, height: u32, offset: u64) -> MerklePath {
    MerklePath::new(
        height,
        vec![vec![
            MerklePathLeaf::new_txid(offset, txid.to_string()),
            MerklePathLeaf::new(offset ^ 1, "ee".repeat(32)),
        ]],
    )
    .unwrap()
}

/// A BEEF naming `subject`, of `txs` in order, each proven at its height.
fn body(txs: &[(&Transaction, Option<u32>)], subject: &Transaction) -> TaggedBEEF {
    let mut beef = Beef::new();
    for (tx, height) in txs {
        let at = height.map(|h| beef.merge_bump(path(&tx.id(), h, 1)));
        beef.merge_raw_tx(tx.to_binary(), at);
    }
    // The BRC-95 name in front of the whole body: the library's own atomic
    // writer leaves out an entry the subject does not reach.
    let mut bytes = bsv_rs::transaction::ATOMIC_BEEF.to_le_bytes().to_vec();
    let mut name = bsv_rs::primitives::from_hex(&subject.id()).unwrap();
    name.reverse();
    bytes.extend(name);
    bytes.extend(beef.to_binary());
    TaggedBEEF::new(bytes, vec![TOPIC.into()])
}

struct Host {
    engine: Engine,
    store: Rc<MemoryStorage>,
    asked: Rc<Cell<usize>>,
}

fn host(tracker: Option<Roots>, scripts: bool) -> Host {
    host_under(tracker, scripts, DoorBudget::DEFAULT)
}

fn host_under(tracker: Option<Roots>, scripts: bool, budget: DoorBudget) -> Host {
    let store = Rc::new(MemoryStorage::new());
    let asked = Rc::new(Cell::new(0));
    let mut b = EngineBuilder::new(Box::new(Rc::clone(&store)))
        .with_topic(TOPIC, Box::new(AdmitAll(asked.clone())))
        .with_script_verification(scripts)
        .with_walk_budget(budget);
    if let Some(t) = tracker {
        b = b.with_chain_tracker(Box::new(t));
    }
    Host {
        engine: b.build(),
        store,
        asked,
    }
}

impl Host {
    async fn submit(
        &self,
        beef: &TaggedBEEF,
        mode: SubmitMode,
        policy: WalkBreachPolicy,
    ) -> Result<(), EngineError> {
        self.engine
            .submit_with_report_under(beef, mode, policy)
            .await
            .map(|(_, report)| assert!(report.is_durable(), "{}", report.summary()))
    }

    /// No output of `txs` held, none recorded as applied, no manager asked.
    async fn untouched(&self, txs: &[&Transaction]) {
        assert_eq!(self.asked.get(), 0, "no topic manager is asked");
        for tx in txs {
            assert!(!self.holds(tx).await, "nothing is written");
            assert!(
                !self
                    .store
                    .does_applied_transaction_exist(&AppliedTransaction {
                        txid: tx.id(),
                        topic: TOPIC.into(),
                    })
                    .await
                    .unwrap(),
                "nothing is recorded"
            );
        }
        assert!(self
            .store
            .find_utxos_for_topic(TOPIC, None, None, true)
            .await
            .unwrap()
            .is_empty());
    }

    async fn holds(&self, tx: &Transaction) -> bool {
        !self
            .store
            .find_outputs_for_transaction(&tx.id(), true)
            .await
            .unwrap()
            .is_empty()
    }
}

/// The body in its three shapes: the form as the subject, as the subject's
/// unproven ancestor, and as an entry the subject does not reach. `form_at` is
/// the height its own path claims, if it carries one.
fn shapes(form_at: Option<u32>) -> Vec<(&'static str, TaggedBEEF, Transaction, Transaction)> {
    let f = funding();
    let form = of_the_form(&f);
    let child = spend(&[(&form, 1)], &[(&[0x51], 800)]);
    let beside = spend(&[(&f, 1)], &[(&[0x51], 900)]);
    let proven = Some(H);
    vec![
        (
            "subject",
            body(&[(&f, proven), (&form, form_at)], &form),
            form.clone(),
            form.clone(),
        ),
        (
            "ancestor",
            body(&[(&f, proven), (&form, form_at), (&child, None)], &child),
            form.clone(),
            child,
        ),
        (
            "stray",
            body(&[(&f, proven), (&form, form_at), (&beside, None)], &beside),
            form,
            beside,
        ),
    ]
}

/// E1: refused with no path, in every shape, mode and policy, the script
/// switch on and off, with a tracker and without.
#[tokio::test]
async fn form_e1_a_an_unproven_one_is_refused_everywhere_in_the_body() {
    let mut ran = 0;
    for (shape, beef, form, subject) in shapes(None) {
        for mode in MODES {
            for policy in POLICIES {
                for scripts in [true, false] {
                    for tracker in [Some(Roots::default()), None] {
                        let at = format!(
                            "{shape} {mode:?} {policy:?} scripts {scripts} tracker {}",
                            tracker.is_some()
                        );
                        let h = host(tracker, scripts);
                        let e = h
                            .submit(&beef, mode, policy)
                            .await
                            .expect_err(&format!("{at}: refused"));
                        assert!(is_unlisted_form_refusal(&e), "{at}: {e}");
                        assert!(!is_unlisted_form_not_now(&e), "{at}: {e}");
                        assert!(e.to_string().contains(&form.id()), "{at}: {e}");
                        h.untouched(&[&form, &subject]).await;
                        ran += 1;
                    }
                }
            }
        }
    }
    assert_eq!(ran, 72);
}

/// E1: a path is a claim. One whose root the tracker refuses is no proof; one
/// it cannot answer for is "not now"; one it accepts passes, and the subject
/// is admitted as any other. With no tracker no path is taken.
#[tokio::test]
async fn form_e1_b_the_path_is_asked_of_the_tracker() {
    const CLAIMED: u32 = H + 7;
    for (shape, beef, form, subject) in shapes(Some(CLAIMED)) {
        for mode in MODES {
            for policy in POLICIES {
                for scripts in [true, false] {
                    let at = format!("{shape} {mode:?} {policy:?} scripts {scripts}");
                    let invented = host(
                        Some(Roots {
                            refused: vec![CLAIMED],
                            ..Default::default()
                        }),
                        scripts,
                    );
                    let e = invented
                        .submit(&beef, mode, policy)
                        .await
                        .expect_err(&format!("{at}: an invented path is refused"));
                    assert!(is_unlisted_form_refusal(&e), "{at}: {e}");
                    invented.untouched(&[&form, &subject]).await;

                    let down = host(
                        Some(Roots {
                            down: true,
                            ..Default::default()
                        }),
                        scripts,
                    );
                    let e = down
                        .submit(&beef, mode, policy)
                        .await
                        .expect_err(&format!("{at}: a silent tracker is not now"));
                    assert!(is_unlisted_form_not_now(&e), "{at}: {e}");
                    assert!(!is_unlisted_form_refusal(&e), "{at}: {e}");
                    down.untouched(&[&form, &subject]).await;

                    let none = host(None, scripts);
                    let e = none.submit(&beef, mode, policy).await.expect_err(&at);
                    assert!(is_unlisted_form_refusal(&e), "{at}: {e}");
                    // The sender's path is not at fault: it is not asked for.
                    let words = e.to_string();
                    assert!(words.contains("no chain tracker"), "{at}: {e}");
                    assert!(!words.contains("present it again"), "{at}: {e}");

                    let accepted = host(Some(Roots::default()), scripts);
                    let answer = accepted.submit(&beef, mode, policy).await;
                    // The structural check (the switch off, a mode that
                    // checks) refuses an atomic BEEF holding an entry its
                    // subject does not reach, whatever its form.
                    if shape == "stray" && !scripts && mode != SubmitMode::HistoricalTxNoSpv {
                        let e = answer.expect_err(&at).to_string();
                        assert!(e.contains("UnrelatedTransaction"), "{at}: {e}");
                        continue;
                    }
                    answer.unwrap_or_else(|e| panic!("{at}: a proven one passes: {e}"));
                    assert!(accepted.holds(&subject).await, "{at}: admitted");
                }
            }
        }
    }
}

/// E1: past the proof limb a path is not read, so it proves nothing here:
/// `NotNow` stops at the limb as before, `NetworkAccepted` (which goes on past
/// the limb) refuses. The same body under the default limb is admitted.
#[tokio::test]
async fn form_e1_c_past_the_proof_limb_no_path_is_taken() {
    let (_, beef, form, _) = shapes(Some(H)).remove(0);
    let small = DoorBudget::DEFAULT.with_max_proof_nodes(1);
    let h = host_under(Some(Roots::default()), true, small);
    for mode in MODES {
        match h.submit(&beef, mode, WalkBreachPolicy::NotNow).await {
            Err(EngineError::WalkCouldNotRun(stop)) => assert_eq!(stop.limb, WalkLimb::OverProof),
            other => panic!("{mode:?}: the proof limb's stop: {other:?}"),
        }
        let e = h
            .submit(&beef, mode, WalkBreachPolicy::NetworkAccepted)
            .await
            .expect_err("refused");
        assert!(is_unlisted_form_refusal(&e), "{mode:?}: {e}");
    }
    h.untouched(&[&form]).await;
}

/// The question itself: its four answers; one unproven beside a proven one is
/// unproven; a young coinbase is the chain's all the same (the depth is the
/// walk's to ask, and the walk asks it); a body without the form asks the
/// tracker nothing.
#[tokio::test]
async fn form_e1_d_the_four_answers() {
    let ask = |t: Roots, bytes: Vec<u8>| async move {
        let asked = t.asked.clone();
        let answer = host(Some(t), true).engine.unlisted_form(&bytes).await;
        let heights = asked.lock().unwrap().clone();
        (answer, heights)
    };
    let f = funding();
    let form = of_the_form(&f);
    let honest = spend(&[(&f, 0)], &[(&[0x51], 900), (&UNLISTED_FORM_PREFIX, 0)]);
    let clean = body(&[(&f, Some(H)), (&honest, None)], &honest).beef;
    assert_eq!(
        ask(Roots::default(), clean.clone()).await,
        (FormAnswer::Clear, vec![])
    );
    assert_eq!(
        ask(Roots::default(), clean[..clean.len() - 1].to_vec()).await,
        (FormAnswer::NotFollowed, vec![])
    );
    let proven = body(&[(&f, Some(H)), (&form, Some(H + 1))], &form).beef;
    assert_eq!(
        ask(Roots::default(), proven.clone()).await,
        (FormAnswer::Clear, vec![H + 1])
    );
    let down = Roots {
        down: true,
        ..Default::default()
    };
    assert!(matches!(
        ask(down, proven).await.0,
        FormAnswer::TrackerFault { txid, .. } if txid == form.id()
    ));

    let second = spend(&[(&f, 1)], &[(&UNLISTED_FORM_PREFIX, 0), (&[0x51], 1)]);
    let mixed = body(
        &[(&f, Some(H)), (&form, Some(H + 1)), (&second, None)],
        &second,
    );
    assert!(matches!(
        ask(Roots::default(), mixed.beef).await.0,
        FormAnswer::Unproven { txid, why } if txid == second.id() && why.contains(&txid)
    ));

    // At offset 0 of a block one below the tip.
    let mut beef = Beef::new();
    let at = beef.merge_bump(path(&form.id(), H, 0));
    beef.merge_raw_tx(form.to_binary(), Some(at));
    let young = Roots {
        tip: Some(H + 1),
        ..Default::default()
    };
    let tagged = TaggedBEEF::new(beef.to_binary(), vec![TOPIC.into()]);
    let h = host(Some(young), true);
    assert_eq!(
        h.engine.unlisted_form(&tagged.beef).await,
        FormAnswer::Clear
    );
    let e = h
        .submit(&tagged, SubmitMode::HistoricalTx, WalkBreachPolicy::NotNow)
        .await
        .expect_err("too young to spend");
    assert!(e.to_string().contains("Coinbase maturity:"), "{e}");
}

/// A body whose FIRST output is anything else is answered as before, the
/// seven bytes in another output included.
#[tokio::test]
async fn form_e1_e_another_output_is_not_the_form() {
    let f = funding();
    let honest = spend(&[(&f, 0)], &[(&[0x51], 900), (&UNLISTED_FORM_PREFIX, 0)]);
    let beef = body(&[(&f, Some(H)), (&honest, None)], &honest);
    for mode in MODES {
        for scripts in [true, false] {
            let h = host(Some(Roots::default()), scripts);
            h.submit(&beef, mode, WalkBreachPolicy::NotNow)
                .await
                .unwrap();
            assert!(h.holds(&honest).await);
        }
    }
}
