//! A transaction of exactly 64 bytes is never trusted by a merkle path
//! (CVE-2017-12842; bsv-rs 0.8.15, GHSA-jjhc-7hvh-c3hm; lane COINBASE-100,
//! Part C).
//!
//! A merkle path proves that a 32-byte hash is in a block. A transaction
//! whose serialization is exactly 64 bytes has the size of an inner node of
//! the tree (two child hashes), so a path over a tree of another depth can
//! carry its txid. The advisory's rule (bsv-rs 0.8.15, `Transaction::verify`):
//! the path of such a transaction is not used, and it is judged as an
//! UNPROVEN transaction (its input's source must be
//! present and its spend must verify). The engine's submit walks with its own
//! walker (`script_door::walk_trusting`) and checks the reached roots itself
//! (`check_reached_roots`), so the rule is applied there; these pins hold it
//! at the walk (a proven subject, a proven source, the script switch on and
//! off), its neighbours (63 and 65 bytes), the honest holder, the mode that
//! does not walk, the gated door and the proof latch.
// bsv-stack-lean #134: test code
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use async_trait::async_trait;
use bsv_overlay_engine::beef_limits;
use bsv_overlay_engine::builder::EngineBuilder;
use bsv_overlay_engine::engine::{Engine, EngineError};
use bsv_overlay_engine::storage::memory::MemoryStorage;
use bsv_overlay_engine::storage::Storage;
use bsv_overlay_engine::topic_manager::{TopicManager, TopicManagerError};
use bsv_overlay_engine::types::*;
use bsv_rs::script::{LockingScript, Script, UnlockingScript};
use bsv_rs::transaction::{
    Beef, ChainTracker, ChainTrackerError, MerklePath, MerklePathLeaf, Transaction,
    TransactionInput, TransactionOutput,
};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

const TOPIC: &str = "tm_test";
/// The block every proof here claims.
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

/// Every root is valid (the path of each fixture is a TRUE proof as far as
/// the tracker can say: the rule under test is not the root's); the roots
/// asked are recorded.
#[derive(Clone, Default)]
struct EveryRoot {
    asked: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl ChainTracker for EveryRoot {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        _: u32,
    ) -> Result<bool, ChainTrackerError> {
        self.asked.lock().unwrap().push(root.to_string());
        Ok(true)
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(H + 1_000)
    }
}

/// A lock of `len` bytes any empty unlocking script spends: `OP_NOP`s, then
/// `OP_1`.
fn lock_of(len: usize) -> LockingScript {
    let mut bytes = vec![0x61; len - 1];
    bytes.push(0x51);
    LockingScript::from_binary(&bytes).unwrap()
}

/// One input (an empty unlocking script) spending `source:0`, one output of
/// `sats` under a lock of `lock_len` bytes: `60 + lock_len` bytes.
fn one_in_one_out(source: &str, sats: u64, lock_len: usize) -> Transaction {
    let tx = locked_by(source, sats, lock_of(lock_len));
    assert_eq!(tx.to_binary().len(), 60 + lock_len);
    tx
}

/// [`one_in_one_out`] under a lock of the caller's.
fn locked_by(source: &str, sats: u64, lock: LockingScript) -> Transaction {
    let mut tx = Transaction::new();
    let mut input = TransactionInput::new(source.to_string(), 0);
    input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
    tx.inputs.push(input);
    tx.outputs.push(TransactionOutput::new(sats, lock));
    tx
}

/// A two-leaf block at `H` holding `txid` at offset 1 (never a coinbase's
/// place: the 100-block maturity is not asked).
fn path_of(txid: &str) -> MerklePath {
    MerklePath::new(
        H,
        vec![vec![
            MerklePathLeaf::new(0, "ee".repeat(32)),
            MerklePathLeaf::new_txid(1, txid.to_string()),
        ]],
    )
    .unwrap()
}

/// A BEEF of `txs` in order, each with its path when `proven`.
fn beef_of(txs: &[(&Transaction, bool)]) -> Vec<u8> {
    let mut beef = Beef::new();
    for (tx, proven) in txs {
        let at = proven.then(|| beef.merge_bump(path_of(&tx.id())));
        beef.merge_raw_tx(tx.to_binary(), at);
    }
    beef.to_binary()
}

struct Host {
    engine: Engine,
    storage: Rc<MemoryStorage>,
    tracker: EveryRoot,
}

fn host(tracker: bool, scripts: bool) -> Host {
    let storage = Rc::new(MemoryStorage::new());
    let roots = EveryRoot::default();
    let mut b = EngineBuilder::new(Box::new(Rc::clone(&storage)))
        .with_topic(TOPIC, Box::new(AdmitOutputZero))
        .with_script_verification(scripts);
    if tracker {
        b = b.with_chain_tracker(Box::new(roots.clone()));
    }
    Host {
        engine: b.build(),
        storage,
        tracker: roots,
    }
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

/// The refusal of a submit whose 64-byte transaction came with its path
/// alone. The walk names the transaction and the 64 bytes. The structural
/// hatch (script switch off) answers a structure refusal, held here by its
/// opening words.
fn refused_for_its_length(message: &str, txid: &str, scripts: bool) {
    if scripts {
        names_the_64_bytes(message, txid);
    } else {
        assert!(
            message.starts_with("BEEF structure refused:"),
            "the hatch's structure refusal: {message}"
        );
    }
}

fn names_the_64_bytes(message: &str, txid: &str) {
    assert!(
        message.contains(&format!(
            "transaction {txid} serializes to exactly 64 bytes"
        )) && message.contains("merkle path is not taken as proof")
            && message.contains("CVE-2017-12842"),
        "the refusal names the transaction and the 64 bytes: {message}"
    );
}

/// WHO CAN MEET THE RULE. A transaction of exactly 64 bytes parses here:
/// the smallest transaction that parses is 60 bytes (one input and
/// one output, both scripts empty), so 64 is one input and one output whose
/// two scripts total four bytes (or the like). The rule is therefore NOT held
/// by the parse, and it bounds who meets it: no lock longer than four bytes
/// fits.
#[test]
fn c64_r_a_64_byte_transaction_parses_here() {
    let smallest = {
        let mut tx = Transaction::new();
        let mut input = TransactionInput::new("aa".repeat(32), 0);
        input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
        tx.inputs.push(input);
        tx.outputs.push(TransactionOutput::new(
            1,
            LockingScript::from_binary(&[]).unwrap(),
        ));
        tx.to_binary()
    };
    assert_eq!(smallest.len(), 60);
    assert!(
        Transaction::from_binary(&smallest).is_ok(),
        "60 bytes parse"
    );
    assert!(
        Transaction::from_binary(&smallest[..59]).is_err(),
        "nothing shorter than 60 bytes parses"
    );
    for len in [63usize, 64, 65] {
        let raw = one_in_one_out(&"aa".repeat(32), 1_000, len - 60).to_binary();
        assert_eq!(raw.len(), len);
        let parsed = Transaction::from_binary(&raw).expect("parses");
        assert_eq!(parsed.to_binary(), raw);
        // The streaming reader (the door's and the house's parse) too, with
        // its path.
        let tx = Transaction::from_binary(&raw).unwrap();
        let bytes = beef_of(&[(&tx, true)]);
        assert!(
            beef_limits::parse_beef(&bytes, &beef_limits::ENGINE_BEEF_LIMITS).is_ok(),
            "{len} bytes, proven: the BEEF reads"
        );
    }
}

/// A PROVEN 64-BYTE SOURCE. An unproven subject spends output 0 of a parent
/// that a path carries; the parent is 63, 64 or 65 bytes. At 63 and 65 the
/// parent is trusted by its path as before (admitted, its root asked). At 64
/// its path is not used: the parent is judged as unproven, its own input's
/// source is absent, and the submit is the bad-proof refusal, an `SpvError`
/// naming the transaction and the 64 bytes, nothing written and no root
/// asked for it. With the script switch on and off (the structural hatch).
#[tokio::test]
async fn c64_a_a_proven_64_byte_source_is_not_trusted_by_its_path() {
    for scripts in [true, false] {
        for len in [63usize, 64, 65] {
            let parent = one_in_one_out(&"aa".repeat(32), 1_000, len - 60);
            let subject = one_in_one_out(&parent.id(), 900, 5);
            let tagged = TaggedBEEF::new(
                beef_of(&[(&parent, true), (&subject, false)]),
                vec![TOPIC.into()],
            );
            for mode in [SubmitMode::CurrentTx, SubmitMode::HistoricalTx] {
                let h = host(true, scripts);
                let answer = h.engine.submit(&tagged, mode).await;
                let what = format!("scripts {scripts}, {len} bytes, {mode:?}");
                if len == 64 {
                    let m = spv_message(&answer.expect_err(&what));
                    refused_for_its_length(&m, &parent.id(), scripts);
                    assert!(!admitted(&h.storage, &subject.id()).await, "{what}");
                } else {
                    answer.unwrap_or_else(|e| panic!("{what}: {e:?}"));
                    assert!(admitted(&h.storage, &subject.id()).await, "{what}");
                    assert_eq!(h.tracker.asked.lock().unwrap().len(), 1, "{what}");
                }
            }
        }
    }
}

/// A PROVEN 64-BYTE SUBJECT, alone with its path: refused the same way in a
/// walking mode, with the script switch on and off; at 63 and 65 bytes it is
/// admitted as before.
#[tokio::test]
async fn c64_b_a_proven_64_byte_subject_is_not_trusted_by_its_path() {
    for scripts in [true, false] {
        for len in [63usize, 64, 65] {
            let subject = one_in_one_out(&"aa".repeat(32), 1_000, len - 60);
            let tagged = TaggedBEEF::new(beef_of(&[(&subject, true)]), vec![TOPIC.into()]);
            for mode in [SubmitMode::CurrentTx, SubmitMode::HistoricalTx] {
                let h = host(true, scripts);
                let answer = h.engine.submit(&tagged, mode).await;
                let what = format!("scripts {scripts}, {len} bytes, {mode:?}");
                if len == 64 {
                    let m = spv_message(&answer.expect_err(&what));
                    refused_for_its_length(&m, &subject.id(), scripts);
                    assert!(!admitted(&h.storage, &subject.id()).await, "{what}");
                    // The walk does not use the path, so it asks no root
                    // for it (the hatch asks every BUMP's root first).
                    assert!(
                        !scripts || h.tracker.asked.lock().unwrap().is_empty(),
                        "{what}: the path is not used, so its root is not asked"
                    );
                } else {
                    answer.unwrap_or_else(|e| panic!("{what}: {e:?}"));
                    assert!(admitted(&h.storage, &subject.id()).await, "{what}");
                }
            }
        }
    }
}

/// THE MODE THAT DOES NOT WALK. `historical-tx-no-spv` runs no walk and
/// checks no proof (the topic managers alone judge the subject), so the same
/// two bodies are admitted there as before: nothing is trusted BY a path in
/// that mode, and the rule has nothing to apply to.
#[tokio::test]
async fn c64_c_the_no_spv_mode_is_as_before() {
    let parent = one_in_one_out(&"aa".repeat(32), 1_000, 4);
    let spender = one_in_one_out(&parent.id(), 900, 5);
    let over_a_source = beef_of(&[(&parent, true), (&spender, false)]);
    let alone = beef_of(&[(&parent, true)]);
    for (bytes, subject) in [(over_a_source, spender.id()), (alone, parent.id())] {
        let h = host(true, true);
        h.engine
            .submit(
                &TaggedBEEF::new(bytes, vec![TOPIC.into()]),
                SubmitMode::HistoricalTxNoSpv,
            )
            .await
            .expect("no walk, no proof read");
        assert!(admitted(&h.storage, &subject).await);
        assert!(h.tracker.asked.lock().unwrap().is_empty());
    }
}

/// NOT A REFUSAL OF THE LENGTH (bsv-rs 0.8.15's rule, no stricter): the
/// holder of a real 64-byte transaction supplies its input's source, as for
/// any unproven transaction. The 64-byte parent's own path is carried and
/// not used; its spend of the proven grandparent is executed (script switch
/// on) and the grandparent's root is the one root asked. A grandparent whose
/// lock the parent's empty unlock does not satisfy (`OP_0`) is the
/// interpreter's refusal, which shows the parent really was judged as
/// unproven.
#[tokio::test]
async fn c64_d_a_64_byte_transaction_with_its_source_is_judged_as_unproven() {
    for (scripts, grand_lock, admits) in [
        (true, vec![0x51u8], true),
        (true, vec![0x00], false),
        (false, vec![0x51], true),
    ] {
        let grand = locked_by(
            &"aa".repeat(32),
            2_000,
            LockingScript::from_binary(&grand_lock).unwrap(),
        );
        let parent = one_in_one_out(&grand.id(), 1_000, 4);
        assert_eq!(parent.to_binary().len(), 64);
        let subject = one_in_one_out(&parent.id(), 900, 5);
        let tagged = TaggedBEEF::new(
            beef_of(&[(&grand, true), (&parent, true), (&subject, false)]),
            vec![TOPIC.into()],
        );
        let h = host(true, scripts);
        let answer = h.engine.submit(&tagged, SubmitMode::CurrentTx).await;
        let what = format!("scripts {scripts}, grandparent lock {grand_lock:02x?}");
        if admits {
            answer.unwrap_or_else(|e| panic!("{what}: {e:?}"));
            assert!(admitted(&h.storage, &subject.id()).await, "{what}");
            if scripts {
                let grand_root = path_of(&grand.id())
                    .compute_root(Some(&grand.id()))
                    .unwrap();
                assert_eq!(
                    *h.tracker.asked.lock().unwrap(),
                    vec![grand_root],
                    "{what}: the grandparent's root alone is asked"
                );
            }
        } else {
            match answer.expect_err(&what) {
                EngineError::ScriptVerificationFailed { subject_txid, .. } => {
                    assert_eq!(subject_txid, parent.id(), "{what}");
                }
                other => panic!("{what}: {other:?}"),
            }
            assert!(!admitted(&h.storage, &subject.id()).await, "{what}");
        }
    }
}

/// THE GATED DOOR (`Engine::verify_scripts_only`, the walk before a
/// broadcast) runs the same walker, so there too the 64-byte parent's path
/// is not used: its missing source is the door's "inconclusive" (the request
/// goes on and the network judges), where a 65-byte proven parent is walked
/// `Ok`. Never a refusal at that door.
#[tokio::test]
async fn c64_e_the_gated_door_reads_the_same_rule() {
    for len in [64usize, 65] {
        let parent = one_in_one_out(&"aa".repeat(32), 1_000, len - 60);
        let subject = one_in_one_out(&parent.id(), 900, 5);
        let bytes = beef_of(&[(&parent, true), (&subject, false)]);
        let h = host(false, true);
        let answer = h.engine.verify_scripts_only(&bytes, &subject.id()).await;
        if len == 64 {
            match answer.expect_err("the parent's source is absent") {
                EngineError::ScriptWalkInconclusive { reason, .. } => {
                    names_the_64_bytes(&reason, &parent.id());
                }
                other => panic!("{other:?}"),
            }
        } else {
            answer.expect("a proven 65-byte parent is trusted as it stands");
        }
    }
}

fn stored(txid: &str, beef: Vec<u8>) -> Output {
    Output {
        txid: txid.to_string(),
        output_index: 0,
        output_script: lock_of(4).to_binary(),
        satoshis: 1_000,
        topic: TOPIC.to_string(),
        spent: false,
        outputs_consumed: vec![],
        consumed_by: vec![],
        beef: Some(beef),
        block_height: None,
        score: Some(1.0),
    }
}

/// THE PROOF LATCH. A proof completion (`handle_new_merkle_proof`, the road
/// of a courier's or a pushed proof) for a STORED transaction of exactly 64
/// bytes latches nothing: the row stays proofless and its stored BEEF is
/// left byte for byte. At 65 bytes the same call latches as before.
#[tokio::test]
async fn c64_f_a_proof_completion_for_a_stored_64_byte_transaction_latches_nothing() {
    for len in [64usize, 65] {
        let x = one_in_one_out(&"aa".repeat(32), 1_000, len - 60);
        let before = beef_of(&[(&x, false)]);
        let storage = Rc::new(MemoryStorage::new());
        storage
            .insert_output(&stored(&x.id(), before.clone()))
            .await
            .unwrap();
        let engine = EngineBuilder::new(Box::new(Rc::clone(&storage))).build();
        let mut flagged = path_of(&x.id());
        for leaf in flagged.path[0].iter_mut() {
            leaf.txid = true;
        }
        engine
            .handle_new_merkle_proof(&x.id(), &flagged.to_hex(), Some(H))
            .await
            .unwrap();
        let proofless: Vec<String> = storage
            .find_transactions_for_proof_check(100, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.txid)
            .collect();
        let after = storage
            .find_output(&x.id(), 0, Some(TOPIC), None, true)
            .await
            .unwrap()
            .unwrap()
            .beef
            .unwrap();
        if len == 64 {
            assert_eq!(proofless, vec![x.id()], "nothing latched");
            assert_eq!(after, before, "the stored BEEF is left as it was");
            assert!(
                Engine::stitch_proof_into_stored_beef(&before, &x.id(), &flagged).is_none(),
                "no path is attached to a 64-byte transaction"
            );
        } else {
            assert!(proofless.is_empty(), "65 bytes: latched as before");
            assert!(beef_limits::has_proof(&after, &x.id()));
        }
    }
}

// ============================================================================
// COINBASE-100-C-FOLD: the false proof claim, the hatch's order, the served
// node.
// ============================================================================

/// [`path_of`] at a height of the caller's: two BUMPs of one BEEF stand at
/// two heights (two BUMPs at one height are one block).
fn path_at(txid: &str, height: u32) -> MerklePath {
    MerklePath::new(
        height,
        vec![vec![
            MerklePathLeaf::new(0, "ee".repeat(32)),
            MerklePathLeaf::new_txid(1, txid.to_string()),
        ]],
    )
    .unwrap()
}

/// A BEEF of `bumps` in order and then `txs` in order, each entry naming the
/// BUMP index given (a FALSE claim where that BUMP does not carry it).
fn beef_naming(bumps: &[MerklePath], txs: &[(&Transaction, Option<usize>)]) -> Vec<u8> {
    let mut beef = Beef::new();
    for bump in bumps {
        beef.bumps.push(bump.clone());
    }
    for (tx, named) in txs {
        beef.merge_raw_tx(tx.to_binary(), *named);
    }
    beef.to_binary()
}

/// [`beef_naming`]'s body written by hand in the wire's V1 frame, the entries
/// in exactly the order given (`Beef::to_binary` writes its entries in an
/// order of its own): a body whose 64-byte entry PRECEDES its source is
/// written by hand.
fn wire_naming(bumps: &[MerklePath], txs: &[(&Transaction, Option<usize>)]) -> Vec<u8> {
    let mut out = vec![0x01, 0x00, 0xbe, 0xef];
    out.push(u8::try_from(bumps.len()).unwrap());
    for bump in bumps {
        out.extend(bump.to_binary());
    }
    out.push(u8::try_from(txs.len()).unwrap());
    for (tx, named) in txs {
        out.extend(tx.to_binary());
        match named {
            Some(index) => out.extend([0x01, u8::try_from(*index).unwrap()]),
            None => out.push(0x00),
        }
    }
    out
}

/// THE FALSE PROOF CLAIM, refused before the 64-byte rule and whatever the
/// length: an entry that NAMES a BUMP which does not carry its txid is the
/// bad-proof refusal (an `SpvError` in the claim's words), with its sources
/// ABSENT and with its sources PRESENT and its spend valid (the case the
/// length rule alone would admit as an unproven transaction). Three shapes:
/// the named BUMP is not in the BEEF, no BUMP carries the txid, another BUMP
/// carries it. `beef_limits::parse_beef` reads every one of these bodies:
/// the refusal is the walk's (and the hatch's).
#[tokio::test]
async fn c64f_g_a_false_proof_claim_is_refused_before_the_length_rule() {
    for len in [64usize, 65] {
        let grand = locked_by(&"aa".repeat(32), 2_000, lock_of(1));
        let parent = one_in_one_out(&grand.id(), 1_000, len - 60);
        let subject = one_in_one_out(&parent.id(), 900, 5);
        let other = one_in_one_out(&"bb".repeat(32), 7, 5);
        let shapes: Vec<(&str, Vec<u8>)> = vec![
            (
                "sources absent, no BUMP carries it",
                beef_naming(
                    &[path_at(&other.id(), H)],
                    &[(&parent, Some(0)), (&subject, None)],
                ),
            ),
            (
                "sources absent, the named BUMP is not in the BEEF",
                beef_naming(
                    &[path_at(&other.id(), H)],
                    &[(&parent, Some(3)), (&subject, None)],
                ),
            ),
            (
                "sources present, no BUMP carries it",
                beef_naming(
                    &[path_at(&grand.id(), H)],
                    &[(&grand, Some(0)), (&parent, Some(0)), (&subject, None)],
                ),
            ),
            (
                "sources present, another BUMP carries it",
                beef_naming(
                    &[path_at(&grand.id(), H), path_at(&parent.id(), H + 1)],
                    &[(&grand, Some(0)), (&parent, Some(0)), (&subject, None)],
                ),
            ),
        ];
        for (shape, bytes) in shapes {
            assert!(
                beef_limits::parse_beef(&bytes, &beef_limits::ENGINE_BEEF_LIMITS).is_ok(),
                "{len} bytes, {shape}: the house's parse reads it"
            );
            for scripts in [true, false] {
                let what = format!("{len} bytes, {shape}, scripts {scripts}");
                let h = host(true, scripts);
                let tagged = TaggedBEEF::new(bytes.clone(), vec![TOPIC.into()]);
                let m = spv_message(
                    &h.engine
                        .submit(&tagged, SubmitMode::CurrentTx)
                        .await
                        .expect_err(&what),
                );
                if scripts {
                    assert!(
                        m.contains(&format!(
                            "invalid merkle path for transaction {}: its entry names BUMP",
                            parent.id()
                        )) && m.contains("which does not carry its txid"),
                        "{what}: the false claim's words: {m}"
                    );
                } else {
                    assert!(m.starts_with("BEEF structure refused:"), "{what}: {m}");
                    // A 64-byte entry with its sources present: the hatch's
                    // own check answers, in the claim's words.
                    if len == 64 && shape.starts_with("sources present") {
                        assert!(
                            m.contains(&format!(
                                "invalid merkle path for transaction {}: its entry names BUMP",
                                parent.id()
                            )),
                            "{what}: the hatch's own false-claim check: {m}"
                        );
                    }
                }
                assert!(!admitted(&h.storage, &subject.id()).await, "{what}");
            }
        }
        // The honest claim of the same graph (each entry names the BUMP that
        // carries it) is admitted: what moved is the false claim alone.
        let honest = beef_naming(
            &[path_at(&grand.id(), H), path_at(&parent.id(), H + 1)],
            &[(&grand, Some(0)), (&parent, Some(1)), (&subject, None)],
        );
        let h = host(true, true);
        h.engine
            .submit(
                &TaggedBEEF::new(honest, vec![TOPIC.into()]),
                SubmitMode::CurrentTx,
            )
            .await
            .unwrap_or_else(|e| panic!("{len} bytes, the honest claim: {e:?}"));
        assert!(admitted(&h.storage, &subject.id()).await);
    }
}

/// THE HATCH READS THE WIRE'S ORDER (script switch off, a tracker held): a
/// 64-byte entry a BUMP carries is judged as unproven, so each of its inputs
/// must name an EARLIER element of the BEEF, the stream reader's rule for an
/// unproven transaction. Its source placed AFTER it is the structure
/// refusal; placed before it, the body is admitted.
#[tokio::test]
async fn c64f_h_the_hatch_asks_an_earlier_source() {
    let grand = locked_by(&"aa".repeat(32), 2_000, lock_of(1));
    let parent = one_in_one_out(&grand.id(), 1_000, 4);
    let subject = one_in_one_out(&parent.id(), 900, 5);
    let bumps = [path_at(&grand.id(), H), path_at(&parent.id(), H + 1)];
    let later = wire_naming(
        &bumps,
        &[(&parent, Some(1)), (&grand, Some(0)), (&subject, None)],
    );
    let earlier = beef_naming(
        &bumps,
        &[(&grand, Some(0)), (&parent, Some(1)), (&subject, None)],
    );
    let h = host(true, false);
    let m = spv_message(
        &h.engine
            .submit(
                &TaggedBEEF::new(later, vec![TOPIC.into()]),
                SubmitMode::CurrentTx,
            )
            .await
            .expect_err("its source is a later element"),
    );
    // The hatch's structure read may answer first for this body (`InputNamesNoElement`).
    assert!(
        m.starts_with("BEEF structure refused:")
            && (m.contains("names no earlier transaction") || m.contains("InputNamesNoElement")),
        "the hatch asks an earlier source: {m}"
    );
    assert!(!admitted(&h.storage, &subject.id()).await);
    let h = host(true, false);
    h.engine
        .submit(
            &TaggedBEEF::new(earlier, vec![TOPIC.into()]),
            SubmitMode::CurrentTx,
        )
        .await
        .expect("its source is an earlier element");
    assert!(admitted(&h.storage, &subject.id()).await);
}

/// THE NODE THIS HOST SERVES (`provide_foreign_gasp_node`, the
/// `/requestForeignGASPNode` answer; the batch form, `provide_foreign_gasp_nodes`,
/// calls it per outpoint): a
/// transaction of exactly 64 bytes in the stored tree is served with NO
/// proof, as an unproven node, never with the path the tree links to it. At
/// 65 bytes it is served with its path as before.
#[tokio::test]
async fn c64f_i_a_served_64_byte_node_carries_no_proof() {
    for len in [64usize, 65] {
        let parent = one_in_one_out(&"aa".repeat(32), 1_000, len - 60);
        let subject = one_in_one_out(&parent.id(), 900, 5);
        let storage = Rc::new(MemoryStorage::new());
        storage
            .insert_output(&stored(
                &subject.id(),
                beef_of(&[(&parent, true), (&subject, false)]),
            ))
            .await
            .unwrap();
        let engine = EngineBuilder::new(Box::new(Rc::clone(&storage))).build();
        let graph = format!("{}.0", subject.id());
        let node = engine
            .provide_foreign_gasp_node(&graph, &parent.id(), 0)
            .await
            .unwrap_or_else(|e| panic!("{len} bytes: {e:?}"));
        assert_eq!(node.raw_tx, parent.to_hex(), "{len} bytes");
        if len == 64 {
            assert_eq!(node.proof, None, "a 64-byte node is served unproven");
        } else {
            assert_eq!(
                node.proof,
                Some(path_of(&parent.id()).to_hex()),
                "a 65-byte node is served with its path"
            );
        }
    }
}

// ============================================================================
// COINBASE-100-C-FOLD-2: the latch reads a named BUMP only when it carries the
// txid.
// ============================================================================

/// THE LATCH OF A ROW'S OWN PROOF (`beef_limits::has_proof`, `own_proof`,
/// `own_bump`: every `transactions.has_proof` and `pot_beefs` flag written
/// from stored bytes, and the in-memory store's) takes an entry's BUMP index
/// only when that BUMP carries the entry's txid at level 0: a FALSE PROOF
/// CLAIM is no proof, whatever the length, so nothing is latched from it.
/// Three false shapes (the named BUMP is past the BEEF's BUMPs, no BUMP
/// carries the txid, another BUMP carries it) and the honest claim. The
/// in-memory store's write latches the honest one alone.
#[tokio::test]
async fn c64f2_c_the_latch_never_takes_a_false_proof_claim() {
    let x = one_in_one_out(&"aa".repeat(32), 1_000, 10);
    let other = one_in_one_out(&"bb".repeat(32), 1_000, 10);
    let carrier = path_at(&x.id(), H);
    let elsewhere = path_at(&other.id(), H + 1);
    let shapes: [(&str, Vec<u8>, bool); 4] = [
        (
            "names a BUMP past the BEEF's",
            beef_naming(&[], &[(&x, Some(0))]),
            false,
        ),
        (
            "no BUMP carries it",
            beef_naming(std::slice::from_ref(&elsewhere), &[(&x, Some(0))]),
            false,
        ),
        (
            "another BUMP carries it",
            beef_naming(&[elsewhere.clone(), carrier.clone()], &[(&x, Some(0))]),
            false,
        ),
        (
            "the named BUMP carries it",
            beef_naming(&[elsewhere, carrier], &[(&x, Some(1))]),
            true,
        ),
    ];
    for (what, bytes, proven) in shapes {
        assert_eq!(beef_limits::has_proof(&bytes, &x.id()), proven, "{what}");
        assert_eq!(
            beef_limits::own_bump(&bytes, &x.id()).is_some(),
            proven,
            "{what}"
        );
        let storage = MemoryStorage::new();
        storage
            .update_transaction_beef(&x.id(), &bytes)
            .await
            .unwrap();
        let proofless: Vec<String> = storage
            .find_transactions_for_proof_check(100, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.txid)
            .collect();
        assert_eq!(proofless.is_empty(), proven, "{what}: the store's latch");
    }
}

// ============================================================================
// PREP-051: a claim in a body with no BUMP; the gated door's answer to a
// false claim.
// ============================================================================

/// A BODY WITH NO BUMP whose entry names a BUMP index names a proof that is
/// not there: the submit refuses it at 64 and at 65 bytes, with the script
/// switch on (the walk's read, in the claim's words) and off (the hatch's
/// structure refusal: a body with no BUMP has a first transaction whose
/// input names no earlier element, which the structure read refuses), and
/// admits nothing. The reader of the claim itself for such a body
/// (`first_named_bump`) is pinned in the engine's `--lib prep051`.
#[tokio::test]
async fn prep051_a_proof_claim_in_a_body_with_no_bump_is_refused() {
    for len in [64usize, 65] {
        let grand = locked_by(&"aa".repeat(32), 2_000, lock_of(1));
        let parent = one_in_one_out(&grand.id(), 1_000, len - 60);
        let subject = one_in_one_out(&parent.id(), 900, 5);
        let bytes = wire_naming(&[], &[(&grand, None), (&parent, Some(0)), (&subject, None)]);
        assert!(
            beef_limits::parse_beef(&bytes, &beef_limits::ENGINE_BEEF_LIMITS).is_ok(),
            "{len} bytes: the house's parse reads it"
        );
        for scripts in [true, false] {
            let what = format!("{len} bytes, scripts {scripts}");
            let h = host(true, scripts);
            let m = spv_message(
                &h.engine
                    .submit(
                        &TaggedBEEF::new(bytes.clone(), vec![TOPIC.into()]),
                        SubmitMode::CurrentTx,
                    )
                    .await
                    .expect_err(&what),
            );
            if scripts {
                assert!(
                    m.contains(&format!(
                        "invalid merkle path for transaction {}: its entry names BUMP 0",
                        parent.id()
                    )) && m.contains("which does not carry its txid"),
                    "{what}: the false claim's words: {m}"
                );
            } else {
                assert!(m.starts_with("BEEF structure refused:"), "{what}: {m}");
            }
            assert!(!admitted(&h.storage, &subject.id()).await, "{what}");
            assert!(
                h.tracker.asked.lock().unwrap().is_empty(),
                "{what}: no root asked"
            );
        }
    }
}

/// THE GATED DOOR's answer to a false proof claim (`verify_scripts_only`):
/// "inconclusive" in the claim's words, at 64 and at 65 bytes, with the
/// claimed entry's sources present; never a refusal at that door (the request
/// goes on and the network judges), and never `Ok`. The honest claim of the
/// same graph is walked `Ok`.
#[tokio::test]
async fn prep051_the_gated_door_answers_a_false_proof_claim_inconclusive() {
    for len in [64usize, 65] {
        let grand = locked_by(&"aa".repeat(32), 2_000, lock_of(1));
        let parent = one_in_one_out(&grand.id(), 1_000, len - 60);
        let subject = one_in_one_out(&parent.id(), 900, 5);
        let bumps = [path_at(&grand.id(), H), path_at(&parent.id(), H + 1)];
        let shapes = [
            (
                "no BUMP carries it",
                beef_naming(
                    &bumps[..1],
                    &[(&grand, Some(0)), (&parent, Some(0)), (&subject, None)],
                ),
            ),
            (
                "the named BUMP is not in the BEEF",
                beef_naming(
                    &bumps[..1],
                    &[(&grand, Some(0)), (&parent, Some(5)), (&subject, None)],
                ),
            ),
        ];
        for (shape, bytes) in shapes {
            let h = host(false, true);
            match h
                .engine
                .verify_scripts_only(&bytes, &subject.id())
                .await
                .expect_err("a false claim is never walked Ok")
            {
                EngineError::ScriptWalkInconclusive { reason, .. } => assert!(
                    reason.contains(&format!(
                        "invalid merkle path for transaction {}: its entry names BUMP",
                        parent.id()
                    )),
                    "{len} bytes, {shape}: {reason}"
                ),
                other => panic!("{len} bytes, {shape}: {other:?}"),
            }
        }
        let honest = beef_naming(
            &bumps,
            &[(&grand, Some(0)), (&parent, Some(1)), (&subject, None)],
        );
        let answer = host(false, true)
            .engine
            .verify_scripts_only(&honest, &subject.id())
            .await;
        if len == 64 {
            // The 64-byte parent is walked as unproven over its proven source.
            answer.expect("64 bytes: judged by its spend over its carried source");
        } else {
            answer.expect("65 bytes: the honest claim is trusted");
        }
    }
}
