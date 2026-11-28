//! The engine's own walk applies the coinbase's 100-block maturity
//! (GHSA-grrj-gwrr-v7r3; lane COINBASE-100).
//!
//! The reference at its head (ts-stack `57c5f130`, `MerklePath.ts:510-520`)
//! and bsv-rs 0.8.14 (the advisory's patched version): a proof that holds the
//! transaction at level-0 offset 0 is valid only when
//! `block_height + 100 <= current_height`. The engine's submit walks with
//! its own walker (`script_door::walk_trusting`) and checks the reached
//! roots itself (`check_reached_roots`), so the rule is applied there; these
//! pins hold it, the boundary, the one tip read, the fault, no tracker, the
//! breached walk and the structural escape hatch.
// bsv-stack-lean #134: test code
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use async_trait::async_trait;
use bsv_overlay_engine::builder::EngineBuilder;
use bsv_overlay_engine::engine::{DoorBudget, Engine, EngineError, WalkBreachPolicy};
use bsv_overlay_engine::storage::memory::MemoryStorage;
use bsv_overlay_engine::storage::Storage;
use bsv_overlay_engine::topic_manager::{TopicManager, TopicManagerError};
use bsv_overlay_engine::types::*;
use bsv_rs::primitives::PrivateKey;
use bsv_rs::script::templates::P2PKH;
use bsv_rs::script::{Script, ScriptTemplate, SignOutputs, UnlockingScript};
use bsv_rs::transaction::{
    ChainTracker, ChainTrackerError, MerklePath, MerklePathLeaf, Transaction, TransactionInput,
    TransactionOutput,
};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const TOPIC: &str = "tm_test";
/// The block every fabricated proof claims.
const H: u32 = 800_000;

struct AdmitOutputZero;

#[async_trait(?Send)]
impl TopicManager for AdmitOutputZero {
    async fn identify_admissible_outputs(
        &self,
        _: &Transaction,
        _: &[u8],
        _: Option<&[u8]>,
        _: SubmitMode,
        _context: &TopicAdmittanceContext,
    ) -> Result<AdmittanceInstructions, TopicManagerError> {
        Ok(AdmittanceInstructions {
            outputs_to_admit: vec![0],
            coins_to_retain: vec![],
            coins_removed: None,
        })
    }
    async fn get_documentation(&self) -> String {
        "admits output 0".into()
    }
    async fn get_metadata(&self) -> ServiceMetadata {
        ServiceMetadata {
            name: "admit-zero".into(),
            ..Default::default()
        }
    }
}

/// Every root is valid; the tip is `tip` (or a fault); the tip reads are
/// counted.
#[derive(Clone)]
struct Tip {
    tip: Option<u32>,
    height_reads: Arc<AtomicUsize>,
    /// Whether the tracker holds the roots it is asked (false: a forged
    /// path, every root refused).
    roots_valid: bool,
}

impl Tip {
    fn at(tip: u32) -> Self {
        Self {
            tip: Some(tip),
            height_reads: Arc::new(AtomicUsize::new(0)),
            roots_valid: true,
        }
    }
    /// A tracker at `tip` that holds no root: every path it is asked is
    /// forged.
    fn refusing_roots(tip: u32) -> Self {
        Self {
            roots_valid: false,
            ..Self::at(tip)
        }
    }
    fn faulted() -> Self {
        Self {
            tip: None,
            height_reads: Arc::new(AtomicUsize::new(0)),
            roots_valid: true,
        }
    }
    fn reads(&self) -> usize {
        self.height_reads.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ChainTracker for Tip {
    async fn is_valid_root_for_height(&self, _: &str, _: u32) -> Result<bool, ChainTrackerError> {
        Ok(self.roots_valid)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        self.height_reads.fetch_add(1, Ordering::SeqCst);
        self.tip
            .ok_or_else(|| ChainTrackerError::NetworkError("chaintracks unreachable".into()))
    }
}

/// A proven funding transaction paying 10,000 sats to `key`'s P2PKH, its
/// proof holding it at level-0 `offset` of block `H` (a sibling leaf fills
/// the other place of a two-leaf block).
fn funding(key: &PrivateKey, offset: u64, salt: u8) -> Transaction {
    funding_at(key, offset, salt, H)
}

/// [`funding`] with its proof claiming block `height`.
fn funding_at(key: &PrivateKey, offset: u64, salt: u8, height: u32) -> Transaction {
    let mut tx = Transaction::new();
    tx.inputs.push(TransactionInput {
        source_txid: Some(format!("{salt:02x}").repeat(32)),
        source_output_index: 0,
        unlocking_script: Some(UnlockingScript::from_script(Script::new())),
        ..Default::default()
    });
    let lock = P2PKH::new().lock(&key.public_key().hash160()).unwrap();
    tx.outputs.push(TransactionOutput::new(10_000, lock));
    let txid = tx.id();
    let sibling = "ee".repeat(32);
    let leaves = if offset == 0 {
        vec![
            MerklePathLeaf::new_txid(0, txid),
            MerklePathLeaf::new(1, sibling),
        ]
    } else {
        vec![
            MerklePathLeaf::new(0, sibling),
            MerklePathLeaf::new_txid(1, txid),
        ]
    };
    tx.merkle_path = Some(MerklePath::new(height, vec![leaves]).unwrap());
    tx
}

/// An unproven spend of output 0 of each funding (one input each).
async fn spend(fundings: Vec<(Transaction, PrivateKey)>) -> (TaggedBEEF, String) {
    let mut tx = Transaction::new();
    let mut total = 0;
    for (f, key) in fundings {
        total += f.outputs[0].satoshis.unwrap_or(0);
        tx.add_input_from_tx(f, 0, P2PKH::unlock(&key, SignOutputs::All, false))
            .unwrap();
    }
    let pay = PrivateKey::random().public_key().hash160();
    tx.outputs.push(TransactionOutput::new(
        total - 1_000,
        P2PKH::new().lock(&pay).unwrap(),
    ));
    tx.sign().await.unwrap();
    let txid = tx.id();
    (
        TaggedBEEF::new(tx.to_beef(false).unwrap(), vec![TOPIC.into()]),
        txid,
    )
}

async fn one_spend(offset: u64) -> (TaggedBEEF, String) {
    let key = PrivateKey::random();
    spend(vec![(funding(&key, offset, 0xaa), key)]).await
}

fn engine(storage: Rc<MemoryStorage>, tracker: Option<Tip>) -> Engine {
    let mut b = EngineBuilder::new(Box::new(storage)).with_topic(TOPIC, Box::new(AdmitOutputZero));
    if let Some(t) = tracker {
        b = b.with_chain_tracker(Box::new(t));
    }
    b.build()
}

async fn admitted(storage: &MemoryStorage, txid: &str) -> bool {
    storage
        .find_output(txid, 0, Some(TOPIC), None, false)
        .await
        .unwrap()
        .is_some()
}

fn spv_message(e: &EngineError) -> String {
    match e {
        EngineError::SpvError(m) => m.clone(),
        other => panic!("expected an SpvError, got {other:?}"),
    }
}

/// One block short of the boundary (the tip at `H + 99`): refused, an
/// `SpvError` naming the transaction, the proof's height, the tip and the
/// 100, nothing written.
#[tokio::test]
async fn cb100_a_an_offset_0_proof_one_block_short_is_refused() {
    let (tagged, subject) = one_spend(0).await;
    let storage = Rc::new(MemoryStorage::new());
    let e = engine(Rc::clone(&storage), Some(Tip::at(H + 99)))
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect_err("an offset-0 proof 99 blocks deep is not proven");
    let m = spv_message(&e);
    assert!(m.starts_with("Coinbase maturity:"), "{m}");
    assert!(m.contains(&format!("block {H}")), "{m}");
    assert!(m.contains(&format!("tip {}", H + 99)), "{m}");
    assert!(m.contains("100 blocks"), "{m}");
    assert!(m.contains(&format!("once the tip is {}", H + 100)), "{m}");
    assert!(!admitted(&storage, &subject).await);
}

/// At the boundary (the tip at `H + 100`): admitted.
#[tokio::test]
async fn cb100_b_at_the_boundary_it_is_admitted() {
    let (tagged, subject) = one_spend(0).await;
    let storage = Rc::new(MemoryStorage::new());
    engine(Rc::clone(&storage), Some(Tip::at(H + 100)))
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect("an offset-0 proof 100 blocks deep is proven");
    assert!(admitted(&storage, &subject).await);
}

/// A proof at any other offset is not the coinbase's: one block deep is
/// admitted, and the tip is never asked.
#[tokio::test]
async fn cb100_c_another_offset_one_block_deep_is_admitted_and_asks_nothing() {
    let (tagged, subject) = one_spend(1).await;
    let storage = Rc::new(MemoryStorage::new());
    let tip = Tip::at(H + 1);
    engine(Rc::clone(&storage), Some(tip.clone()))
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect("an offset-1 proof is proven at any depth");
    assert!(admitted(&storage, &subject).await);
    assert_eq!(tip.reads(), 0, "no offset-0 proof reached: no tip read");
}

/// Two offset-0 proofs reached in one walk: the tip is read ONCE.
#[tokio::test]
async fn cb100_d_two_offset_0_proofs_ask_the_tip_once() {
    let (k1, k2) = (PrivateKey::random(), PrivateKey::random());
    let (tagged, subject) = spend(vec![
        (funding(&k1, 0, 0xaa), k1),
        (funding(&k2, 0, 0xbb), k2),
    ])
    .await;
    let storage = Rc::new(MemoryStorage::new());
    let tip = Tip::at(H + 100);
    engine(Rc::clone(&storage), Some(tip.clone()))
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect("both mature");
    assert!(admitted(&storage, &subject).await);
    assert_eq!(tip.reads(), 1, "the tip is asked once a walk");
}

/// A fault of the tip read refuses (never a pass), in the root check's
/// words.
#[tokio::test]
async fn cb100_e_a_faulted_tip_read_refuses() {
    let (tagged, subject) = one_spend(0).await;
    let storage = Rc::new(MemoryStorage::new());
    let e = engine(Rc::clone(&storage), Some(Tip::faulted()))
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect_err("a faulted tip read is no pass");
    let m = spv_message(&e);
    assert!(
        m.starts_with("Chain tracker error reading the current height"),
        "{m}"
    );
    assert!(!admitted(&storage, &subject).await);
}

/// No tracker: the roots are accepted unchecked (`'scripts only'`) and the
/// depth is not asked either; admitted as before.
#[tokio::test]
async fn cb100_f_no_tracker_is_admitted_as_before() {
    let (tagged, subject) = one_spend(0).await;
    let storage = Rc::new(MemoryStorage::new());
    engine(Rc::clone(&storage), None)
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect("no tracker: scripts only");
    assert!(admitted(&storage, &subject).await);
}

/// A BREACHED walk (`NetworkAccepted`): the roots of the proven sources it
/// reached are checked, and so is their depth. Under a work budget of one
/// byte the P2PKH input breaches after it read its proven source.
#[tokio::test]
async fn cb100_g_a_breached_walk_still_applies_the_rule() {
    let tight = DoorBudget::DEFAULT.with_max_work_bytes(1);
    for (tip, refused) in [(H + 99, true), (H + 100, false)] {
        let (tagged, subject) = one_spend(0).await;
        let storage = Rc::new(MemoryStorage::new());
        let engine = EngineBuilder::new(Box::new(Rc::clone(&storage)))
            .with_topic(TOPIC, Box::new(AdmitOutputZero))
            .with_chain_tracker(Box::new(Tip::at(tip)))
            .with_walk_budget(tight)
            .build();
        let answer = engine
            .submit_with_report_under(
                &tagged,
                SubmitMode::HistoricalTx,
                WalkBreachPolicy::NetworkAccepted,
            )
            .await;
        if refused {
            let m = spv_message(&answer.expect_err("the breach checks the depth"));
            assert!(m.starts_with("Coinbase maturity:"), "{m}");
            assert!(!admitted(&storage, &subject).await);
        } else {
            let (_, report) = answer.expect("mature: the breach goes on");
            assert!(
                report.walk_could_not_run.is_some(),
                "the walk did breach: {report:?}"
            );
            assert!(admitted(&storage, &subject).await);
        }
    }
}

/// The structural escape hatch (`with_script_verification(false)`) checks
/// every root of the body, so it applies the depth to every proven one.
#[tokio::test]
async fn cb100_h_the_structural_hatch_applies_the_rule() {
    for (tip, refused) in [(H + 99, true), (H + 100, false)] {
        let (tagged, subject) = one_spend(0).await;
        let storage = Rc::new(MemoryStorage::new());
        let engine = EngineBuilder::new(Box::new(Rc::clone(&storage)))
            .with_topic(TOPIC, Box::new(AdmitOutputZero))
            .with_chain_tracker(Box::new(Tip::at(tip)))
            .with_script_verification(false)
            .build();
        let answer = engine.submit(&tagged, SubmitMode::CurrentTx).await;
        if refused {
            let m = spv_message(&answer.expect_err("the hatch checks the depth"));
            assert!(m.starts_with("Coinbase maturity:"), "{m}");
            assert!(!admitted(&storage, &subject).await);
        } else {
            answer.expect("mature");
            assert!(admitted(&storage, &subject).await);
        }
    }
}

/// The gated door asks no tracker, so it applies no depth: the network
/// judges there (unchanged).
#[tokio::test]
async fn cb100_i_the_gated_door_is_unchanged() {
    let (tagged, subject) = one_spend(0).await;
    let tip = Tip::at(H + 1);
    let engine = engine(Rc::new(MemoryStorage::new()), Some(tip.clone()));
    engine
        .verify_scripts_only(&tagged.beef, &subject)
        .await
        .expect("the door trusts a proven source as it stands");
    assert_eq!(tip.reads(), 0);
}

/// A COMPOUND BUMP: one two-leaf block proves two fundings, one at offset 1
/// and one at offset 0 (the coinbase's place), and one spend takes both. The
/// BUMP's root is asked once, for whichever of the two the walk reaches
/// first; the depth is asked of EACH transaction all the same, so the
/// offset-0 one is refused while young whether it is reached first or
/// second (both input orders are driven), and the tip is read once. RED with
/// the depth asked only where a BUMP's root is first accepted: in the order
/// that reaches the offset-1 funding first, the young coinbase's output is
/// admitted.
#[tokio::test]
async fn cb100f_d_a_compound_bump_asks_the_depth_of_each_transaction_on_it() {
    let pair = || {
        let (k0, k1) = (PrivateKey::random(), PrivateKey::random());
        let (mut f0, mut f1) = (funding(&k0, 0, 0xa0), funding(&k1, 1, 0xa1));
        let block = MerklePath::new(
            H,
            vec![vec![
                MerklePathLeaf::new_txid(0, f0.id()),
                MerklePathLeaf::new_txid(1, f1.id()),
            ]],
        )
        .unwrap();
        f0.merkle_path = Some(block.clone());
        f1.merkle_path = Some(block);
        ((f0, k0), (f1, k1))
    };
    for coinbase_first in [true, false] {
        for (tip, refused) in [(H + 50, true), (H + 100, false)] {
            let (zero, one) = pair();
            let coinbase = zero.0.id();
            let inputs = if coinbase_first {
                vec![zero, one]
            } else {
                vec![one, zero]
            };
            let (tagged, subject) = spend(inputs).await;
            assert_eq!(
                bsv_rs::transaction::Beef::from_binary(&tagged.beef)
                    .unwrap()
                    .bumps
                    .len(),
                1,
                "one BUMP proves both fundings"
            );
            let storage = Rc::new(MemoryStorage::new());
            let tracker = Tip::at(tip);
            let answer = engine(Rc::clone(&storage), Some(tracker.clone()))
                .submit(&tagged, SubmitMode::CurrentTx)
                .await;
            let what = format!("coinbase first {coinbase_first}, tip {tip}");
            if refused {
                let m = spv_message(&answer.expect_err(&what));
                assert!(m.starts_with("Coinbase maturity:"), "{what}: {m}");
                assert!(m.contains(&coinbase), "{what}: {m}");
                assert!(!admitted(&storage, &subject).await, "{what}");
            } else {
                answer.unwrap_or_else(|e| panic!("{what}: {e:?}"));
                assert!(admitted(&storage, &subject).await, "{what}");
            }
            assert_eq!(tracker.reads(), 1, "{what}: the tip is read once");
        }
    }
}

/// COINBASE-100-FOLD: an offset-0 path whose root the tracker REFUSES (this
/// mock answers false for every root at every height) is the bad-proof
/// refusal, whatever height it claims (below the tip's coinbase window,
/// inside it, at the tip and past it), never the maturity words, and it
/// reads NO tip: the depth is asked only of a path whose root the tracker
/// accepted. On the walk and on the structural hatch alike. A height the
/// tracker cannot answer for is a fault, not this refusal.
#[tokio::test]
async fn cb100f_a_a_forged_offset_0_path_is_a_bad_proof_at_any_height() {
    let tip_at = H + 50;
    for claimed in [tip_at + 1_000, tip_at, H, H - 200] {
        for hatch in [false, true] {
            let key = PrivateKey::random();
            let (tagged, subject) = spend(vec![(funding_at(&key, 0, 0xaa, claimed), key)]).await;
            let storage = Rc::new(MemoryStorage::new());
            let tip = Tip::refusing_roots(tip_at);
            let engine = EngineBuilder::new(Box::new(Rc::clone(&storage)))
                .with_topic(TOPIC, Box::new(AdmitOutputZero))
                .with_chain_tracker(Box::new(tip.clone()))
                .with_script_verification(!hatch)
                .build();
            let e = engine
                .submit(&tagged, SubmitMode::CurrentTx)
                .await
                .expect_err("a forged path is no proof");
            let m = spv_message(&e);
            assert!(
                !m.contains("Coinbase maturity"),
                "height {claimed} (hatch {hatch}): refused for its root, not its depth: {m}"
            );
            assert!(
                m.contains("invalid for block height")
                    || m.contains("is not valid for block height"),
                "height {claimed} (hatch {hatch}): the bad-root words: {m}"
            );
            assert_eq!(
                tip.reads(),
                0,
                "height {claimed} (hatch {hatch}): a refused root reads no tip"
            );
            assert!(!admitted(&storage, &subject).await);
        }
    }
}

/// The guard beside it: a TRUE young coinbase proof (its root accepted, 3
/// blocks deep) is still the maturity refusal at the submit, the tip read
/// once, after the root.
#[tokio::test]
async fn cb100f_b_a_true_young_coinbase_is_still_the_maturity_refusal() {
    let (tagged, subject) = one_spend(0).await;
    let storage = Rc::new(MemoryStorage::new());
    let tip = Tip::at(H + 3);
    let e = engine(Rc::clone(&storage), Some(tip.clone()))
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect_err("3 deep is young");
    let m = spv_message(&e);
    assert!(m.starts_with("Coinbase maturity:"), "{m}");
    assert_eq!(tip.reads(), 1);
    assert!(!admitted(&storage, &subject).await);
}

/// COINBASE-100-FOLD, the proof-completion roads (a difference from the
/// reference, on purpose): the latch records that a transaction is IN a
/// block, true at depth 1, so a coinbase's proof completed 3 blocks deep
/// LATCHES its stored row (`handle_new_merkle_proof` applies no depth; the
/// reference's `handleNewMerkleProof` would wait 100 blocks). Whether its
/// outputs may be SPENT is judged where a spend is verified: an unproven
/// spend of it at the same tip is the maturity refusal, admitted at the
/// boundary.
#[tokio::test]
async fn cb100f_c_a_completed_coinbase_proof_latches_and_its_spend_still_waits() {
    let key = PrivateKey::random();
    let proven = funding(&key, 0, 0xaa);
    let path = proven.merkle_path.clone().unwrap();
    let mut bare = proven.clone();
    bare.merkle_path = None;
    let txid = bare.id();
    let storage = Rc::new(MemoryStorage::new());
    storage
        .insert_output(&Output {
            txid: txid.clone(),
            output_index: 0,
            output_script: bare.outputs[0].locking_script.to_binary(),
            satoshis: 10_000,
            topic: TOPIC.to_string(),
            spent: false,
            outputs_consumed: vec![],
            consumed_by: vec![],
            beef: Some(bare.to_beef(true).unwrap()),
            block_height: None,
            score: Some(1.0),
        })
        .await
        .unwrap();
    let unproven_rows = || async {
        storage
            .find_transactions_for_proof_check(100, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.txid)
            .collect::<Vec<_>>()
    };
    assert_eq!(unproven_rows().await, vec![txid.clone()], "the premise");

    // The proof completes at depth 3: latched, no depth asked.
    let tip = Tip::at(H + 3);
    engine(Rc::clone(&storage), Some(tip.clone()))
        .handle_new_merkle_proof(&txid, &path.to_hex(), Some(H))
        .await
        .expect("the proof of a coinbase in a block completes at any depth");
    assert!(
        unproven_rows().await.is_empty(),
        "latched proven at depth 3"
    );
    assert_eq!(tip.reads(), 0, "the completion asks no tip");

    // A spend of it at the same tip: the maturity refusal.
    let (tagged, subject) = spend(vec![(proven, key)]).await;
    let e = engine(Rc::clone(&storage), Some(Tip::at(H + 3)))
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect_err("its outputs are not spendable at depth 3");
    let m = spv_message(&e);
    assert!(m.starts_with("Coinbase maturity:"), "{m}");
    assert!(!admitted(&storage, &subject).await);

    // At the boundary: admitted.
    engine(Rc::clone(&storage), Some(Tip::at(H + 100)))
        .submit(&tagged, SubmitMode::CurrentTx)
        .await
        .expect("100 deep: spendable");
    assert!(admitted(&storage, &subject).await);
}
