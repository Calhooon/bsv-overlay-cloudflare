//! The body a lookup service is handed names the subject and holds the WHOLE
//! submitted body (lane BRIDGE-0817).
//!
//! On bsv-rs 0.5.0 `Beef::to_binary_atomic` wrote the BRC-95 prefix over every
//! entry of the BEEF; since bsv-rs 0.8.1 it writes the subject's closure and
//! stops at a transaction a BUMP proves, so a PROVEN subject's input sources
//! were dropped from the body every lookup service receives. The engine now
//! writes the old bytes itself (`beef_limits::subject_named_whole`).
//!
//! (a) the engine hands a lookup service a proven subject's sources;
//! (b) over generated bodies, every entry and BUMP is kept and the subject
//!     named, and 0.8.17's readers accept the bytes;
//! (c) the helper's bytes against bsv-rs 0.5.0's own `to_binary_atomic`
//!     (a dev-dependency of this test crate only, `bsv_rs_050`).

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_overlay_engine::beef_limits;
use bsv_overlay_engine::engine::{Engine, EngineConfig};
use bsv_overlay_engine::lookup_service::{LookupService, LookupServiceError};
use bsv_overlay_engine::storage::memory::MemoryStorage;
use bsv_overlay_engine::topic_manager::{TopicManager, TopicManagerError};
use bsv_overlay_engine::types::*;
use bsv_rs::script::{LockingScript, UnlockingScript};
use bsv_rs::transaction::{
    Beef, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput, BEEF_V1,
    BEEF_V2,
};

const TOPIC: &str = "tm_whole";

// ---------------------------------------------------------------------------
// Building blocks
// ---------------------------------------------------------------------------

/// An outpoint of the all-zero txid at an index of its own (never
/// 0xffffffff: that is a coinbase's input, which only a proof admits).
fn genesis_input(n: u32) -> TransactionInput {
    let mut input = TransactionInput::new("00".repeat(32), u32::MAX - 1 - n);
    input.unlocking_script = Some(UnlockingScript::from_binary(&[0x51]).unwrap());
    input
}

fn spend(txid: &str, vout: u32) -> TransactionInput {
    let mut input = TransactionInput::new(txid.to_string(), vout);
    input.unlocking_script = Some(UnlockingScript::from_binary(&[0x51]).unwrap());
    input
}

fn output(tag: u32) -> TransactionOutput {
    let t = tag.to_le_bytes();
    // OP_1 OP_RETURN-free: a push of the tag then OP_DROP OP_1.
    LockingScript::from_binary(&[0x04, t[0], t[1], t[2], t[3], 0x75, 0x51])
        .map(|s| TransactionOutput::new(1000, s))
        .unwrap()
}

fn tx(inputs: Vec<TransactionInput>, tag: u32) -> Transaction {
    let mut tx = Transaction::new();
    tx.inputs = inputs;
    tx.outputs.push(output(tag * 2));
    tx.outputs.push(output(tag * 2 + 1));
    tx
}

/// A path proving `txids` (one or two) at `height`: a block of those
/// transactions alone, each a flagged leaf at level 0.
fn bump(height: u32, txids: &[String]) -> MerklePath {
    let leaves = txids
        .iter()
        .enumerate()
        .map(|(i, t)| MerklePathLeaf::new_txid(i as u64, t.clone()))
        .collect();
    MerklePath::new(height, vec![leaves]).unwrap()
}

fn entries(beef: &Beef) -> BTreeSet<String> {
    beef.txs.iter().map(|t| t.txid()).collect()
}

fn bumps(beef: &Beef) -> BTreeSet<String> {
    beef.bumps.iter().map(|b| b.to_hex()).collect()
}

fn entries_050(beef: &bsv_rs_050::transaction::Beef) -> BTreeSet<String> {
    beef.txs.iter().map(|t| t.txid()).collect()
}

fn bumps_050(beef: &bsv_rs_050::transaction::Beef) -> BTreeSet<String> {
    beef.bumps.iter().map(|b| b.to_hex()).collect()
}

// ---------------------------------------------------------------------------
// (a) the engine's lookup body
// ---------------------------------------------------------------------------

struct AdmitZero;

#[async_trait(?Send)]
impl TopicManager for AdmitZero {
    async fn identify_admissible_outputs(
        &self,
        _tx: &Transaction,
        _prev: &[u8],
        _ocv: Option<&[u8]>,
        _mode: SubmitMode,
        _context: &TopicAdmittanceContext,
    ) -> Result<AdmittanceInstructions, TopicManagerError> {
        Ok(AdmittanceInstructions {
            outputs_to_admit: vec![0],
            coins_to_retain: vec![],
            coins_removed: None,
        })
    }

    async fn get_documentation(&self) -> String {
        String::new()
    }

    async fn get_metadata(&self) -> ServiceMetadata {
        ServiceMetadata {
            name: TOPIC.into(),
            ..Default::default()
        }
    }
}

struct Captures(Arc<Mutex<Vec<Vec<u8>>>>);

#[async_trait(?Send)]
impl LookupService for Captures {
    fn admission_mode(&self) -> AdmissionMode {
        AdmissionMode::WholeTx
    }

    fn spend_notification_mode(&self) -> SpendNotificationMode {
        SpendNotificationMode::None
    }

    async fn output_admitted_by_topic(
        &self,
        payload: &OutputAdmittedByTopic,
    ) -> Result<(), LookupServiceError> {
        if let OutputAdmittedByTopic::WholeTx { atomic_beef, .. } = payload {
            self.0.lock().unwrap().push(atomic_beef.clone());
        }
        Ok(())
    }

    async fn output_evicted(&self, _txid: &str, _vout: u32) -> Result<(), LookupServiceError> {
        Ok(())
    }

    async fn lookup(&self, _q: &LookupQuestion) -> Result<LookupResult, LookupServiceError> {
        Ok(LookupResult::OutputList(vec![]))
    }

    async fn get_documentation(&self) -> String {
        String::new()
    }

    async fn get_metadata(&self) -> ServiceMetadata {
        ServiceMetadata {
            name: "ls_whole".into(),
            ..Default::default()
        }
    }
}

/// A proven subject spending an unproven parent (over a proven grandparent)
/// and a proven parent, all carried, in a V2 BEEF (no prefix), as a wallet
/// submits a spend whose block has since arrived.
fn proven_subject_with_sources() -> (Vec<u8>, String, Vec<String>, usize) {
    let grandparent = tx(vec![genesis_input(0)], 0);
    let unproven = tx(vec![spend(&grandparent.id(), 0)], 1);
    let proven_parent = tx(vec![genesis_input(1)], 2);
    let subject = tx(
        vec![spend(&unproven.id(), 0), spend(&proven_parent.id(), 0)],
        3,
    );
    let mut beef = Beef::with_version(BEEF_V2);
    let gb = beef.merge_bump(bump(899_999, &[grandparent.id()]));
    beef.merge_raw_tx(grandparent.to_binary(), Some(gb));
    let pb = beef.merge_bump(bump(900_000, &[proven_parent.id()]));
    beef.merge_raw_tx(proven_parent.to_binary(), Some(pb));
    beef.merge_raw_tx(unproven.to_binary(), None);
    let sb = beef.merge_bump(bump(900_001, &[subject.id()]));
    beef.merge_raw_tx(subject.to_binary(), Some(sb));
    let bytes = beef.to_binary();
    (
        bytes,
        subject.id(),
        vec![
            grandparent.id(),
            unproven.id(),
            proven_parent.id(),
            subject.id(),
        ],
        3,
    )
}

#[tokio::test]
async fn bridge0817_a_a_lookup_service_receives_a_proven_subjects_sources() {
    let (bytes, subject, all, bump_count) = proven_subject_with_sources();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let mut managers: HashMap<String, Box<dyn TopicManager>> = HashMap::new();
    managers.insert(TOPIC.into(), Box::new(AdmitZero));
    let mut services: HashMap<String, Box<dyn LookupService>> = HashMap::new();
    services.insert("ls_whole".into(), Box::new(Captures(captured.clone())));
    let engine = Engine::new(
        managers,
        services,
        Box::new(MemoryStorage::new()),
        None,
        EngineConfig::default(),
    );
    let tagged = TaggedBEEF::new(bytes, vec![TOPIC.to_string()]);
    let steak = engine
        .submit(&tagged, SubmitMode::HistoricalTx)
        .await
        .expect("the proven subject is admitted");
    assert_eq!(
        steak.get(TOPIC).map(|a| a.outputs_to_admit.clone()),
        Some(vec![0])
    );

    let handed = captured.lock().unwrap().clone();
    assert_eq!(handed.len(), 1, "the lookup service was told once");
    let body = &handed[0];
    let parsed = Beef::from_binary(body).expect("0.8.17 reads the handed body");
    assert_eq!(
        parsed.atomic_txid.as_deref(),
        Some(subject.as_str()),
        "named"
    );
    assert_eq!(
        entries(&parsed),
        all.iter().cloned().collect::<BTreeSet<_>>(),
        "the handed body holds the subject's sources"
    );
    assert_eq!(parsed.bumps.len(), bump_count, "and every BUMP");
    assert_eq!(Transaction::from_beef(body, None).unwrap().id(), subject);
    assert_eq!(
        Transaction::from_beef(body, Some(&subject)).unwrap().id(),
        subject
    );
    assert_eq!(Transaction::from_atomic_beef(body).unwrap().id(), subject);
    beef_limits::parse_beef(body, &beef_limits::ENGINE_BEEF_LIMITS)
        .expect("the engine's own (streaming) reader accepts it");
    let mut structure = Beef::from_binary(body).unwrap();
    structure
        .verify_structure()
        .expect("the atomic rule holds over the whole body");
}

// ---------------------------------------------------------------------------
// (b) and (c): generated bodies
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// One generated shape: the plain BEEF's bytes, its subject and a label.
struct Shape {
    bytes: Vec<u8>,
    subject: String,
    label: String,
}

/// A body of `n` transactions over geneses, each spending one or two unspent
/// outputs of earlier ones (a shared parent when two spend one transaction),
/// some proven (alone, or two in one block; a genesis always: an unproven
/// entry's inputs are elements of the BEEF), the subject spending every tip
/// so every entry is in its graph; in V2 a proven genesis-only transaction is
/// sometimes carried as txid-only. `subject_proven` gives the subject its own
/// BUMP.
fn generate(rng: &mut Rng, version: u32, subject_proven: bool) -> Shape {
    let n = 2 + rng.below(6) as usize;
    let mut txs: Vec<Transaction> = Vec::new();
    let mut unspent: Vec<(usize, u32)> = Vec::new();
    let mut spent_by: Vec<usize> = Vec::new();
    let mut genesis_only: Vec<bool> = Vec::new();
    let mut g = 0u32;
    for i in 0..n {
        let mut inputs = Vec::new();
        let mut from_genesis = true;
        let take = if unspent.is_empty() {
            0
        } else {
            1 + rng.below(2) as usize
        };
        for _ in 0..take {
            if unspent.is_empty() {
                break;
            }
            let k = rng.below(unspent.len() as u64) as usize;
            let (p, v) = unspent.swap_remove(k);
            inputs.push(spend(&txs[p].id(), v));
            spent_by[p] += 1;
            from_genesis = false;
        }
        if inputs.is_empty() {
            inputs.push(genesis_input(g));
            g += 1;
        }
        txs.push(tx(inputs, 100 + i as u32));
        unspent.push((i, 0));
        unspent.push((i, 1));
        spent_by.push(0);
        genesis_only.push(from_genesis);
    }
    // The subject spends one output of every tip.
    let mut subject_inputs = Vec::new();
    for (i, t) in txs.iter().enumerate() {
        if spent_by[i] == 0 {
            let (_, v) = *unspent.iter().find(|(p, _)| *p == i).unwrap();
            subject_inputs.push(spend(&t.id(), v));
        }
    }
    let subject = tx(subject_inputs, 99);

    let mut beef = Beef::with_version(version);
    let mut label = format!("v{} n={} ", if version == BEEF_V1 { 1 } else { 2 }, n);
    let mut height = 800_000u32;
    let mut i = 0;
    while i < txs.len() {
        let roll = if genesis_only[i] {
            rng.below(2)
        } else {
            rng.below(4)
        };
        if roll == 0 && i + 1 < txs.len() {
            // Two proven in one block: one BUMP proves both.
            let b = beef.merge_bump(bump(height, &[txs[i].id(), txs[i + 1].id()]));
            beef.merge_raw_tx(txs[i].to_binary(), Some(b));
            beef.merge_raw_tx(txs[i + 1].to_binary(), Some(b));
            label.push_str("PP");
            i += 2;
        } else if roll == 1 {
            let b = beef.merge_bump(bump(height, &[txs[i].id()]));
            if version == BEEF_V2 && genesis_only[i] && rng.below(2) == 0 {
                beef.merge_txid_only(txs[i].id());
                label.push('T');
            } else {
                beef.merge_raw_tx(txs[i].to_binary(), Some(b));
                label.push('P');
            }
            i += 1;
        } else {
            beef.merge_raw_tx(txs[i].to_binary(), None);
            label.push('U');
            i += 1;
        }
        height += 1;
    }
    if subject_proven {
        let b = beef.merge_bump(bump(height, &[subject.id()]));
        beef.merge_raw_tx(subject.to_binary(), Some(b));
        label.push_str(" subject=P");
    } else {
        beef.merge_raw_tx(subject.to_binary(), None);
        label.push_str(" subject=U");
    }
    Shape {
        bytes: beef.to_binary(),
        subject: subject.id(),
        label,
    }
}

fn shapes() -> Vec<Shape> {
    let mut rng = Rng(0x0817_0817_5eed_0001);
    let mut out = Vec::new();
    for _ in 0..150 {
        for version in [BEEF_V1, BEEF_V2] {
            for proven in [false, true] {
                out.push(generate(&mut rng, version, proven));
            }
        }
    }
    out
}

#[test]
fn bridge0817_b_every_entry_and_bump_is_kept_and_the_subject_named() {
    let mut proven_lost_under_closure = 0;
    for shape in shapes() {
        let plain = Beef::from_binary(&shape.bytes).unwrap();
        let mut beef = Beef::from_binary(&shape.bytes).unwrap();
        let named = beef_limits::subject_named_whole(&mut beef, &shape.subject)
            .unwrap_or_else(|e| panic!("{}: {e}", shape.label));
        let read = Beef::from_binary(&named).unwrap_or_else(|e| panic!("{}: {e}", shape.label));
        assert_eq!(
            read.atomic_txid.as_deref(),
            Some(shape.subject.as_str()),
            "{}",
            shape.label
        );
        assert_eq!(
            entries(&read),
            entries(&plain),
            "{}: every entry",
            shape.label
        );
        assert_eq!(bumps(&read), bumps(&plain), "{}: every BUMP", shape.label);
        assert_eq!(read.version, plain.version, "{}: the version", shape.label);
        // 0.8.17's readers accept it, the atomic rule included.
        let mut structure = Beef::from_binary(&named).unwrap();
        structure
            .verify_structure()
            .unwrap_or_else(|k| panic!("{}: structure {k:?}", shape.label));
        assert_eq!(
            Transaction::from_beef(&named, None).unwrap().id(),
            shape.subject,
            "{}",
            shape.label
        );
        assert_eq!(
            Transaction::from_beef(&named, Some(&shape.subject))
                .unwrap()
                .id(),
            shape.subject,
            "{}",
            shape.label
        );
        assert_eq!(
            Transaction::from_atomic_beef(&named).unwrap().id(),
            shape.subject,
            "{}",
            shape.label
        );
        beef_limits::parse_beef(&named, &beef_limits::ENGINE_BEEF_LIMITS)
            .unwrap_or_else(|e| panic!("{}: the engine's reader: {e}", shape.label));
        // The closure writer, for the record: what it drops.
        let mut again = Beef::from_binary(&shape.bytes).unwrap();
        let closure = again.to_binary_atomic(&shape.subject).unwrap();
        if entries(&Beef::from_binary(&closure).unwrap()) != entries(&plain) {
            proven_lost_under_closure += 1;
        }
    }
    // Premise: the generator reaches the shapes the closure writer prunes.
    assert!(
        proven_lost_under_closure > 0,
        "no shape the closure writer prunes"
    );
}

#[test]
fn bridge0817_c_the_helper_writes_bsv_rs_0_5_0s_atomic_bytes() {
    let mut equal = 0usize;
    let mut differ: Vec<String> = Vec::new();
    for shape in shapes() {
        let mut ours = Beef::from_binary(&shape.bytes).unwrap();
        let named = beef_limits::subject_named_whole(&mut ours, &shape.subject).unwrap();
        let mut old = bsv_rs_050::transaction::Beef::from_binary(&shape.bytes)
            .unwrap_or_else(|e| panic!("{}: 0.5.0 reads the plain body: {e}", shape.label));
        let old_named = old.to_binary_atomic(&shape.subject).unwrap();
        if named == old_named {
            equal += 1;
            continue;
        }
        // Not byte-equal: hold what does hold.
        let ours_read = Beef::from_binary(&old_named)
            .unwrap_or_else(|e| panic!("{}: 0.8.17 reads 0.5.0's bytes: {e}", shape.label));
        let old_read = bsv_rs_050::transaction::Beef::from_binary(&named)
            .unwrap_or_else(|e| panic!("{}: 0.5.0 reads the helper's bytes: {e}", shape.label));
        let mine = Beef::from_binary(&named).unwrap();
        assert_eq!(entries(&ours_read), entries(&mine), "{}", shape.label);
        assert_eq!(entries_050(&old_read), entries(&mine), "{}", shape.label);
        assert_eq!(bumps(&ours_read), bumps(&mine), "{}", shape.label);
        assert_eq!(bumps_050(&old_read), bumps(&mine), "{}", shape.label);
        assert_eq!(ours_read.atomic_txid, mine.atomic_txid, "{}", shape.label);
        assert_eq!(old_read.atomic_txid, mine.atomic_txid, "{}", shape.label);
        differ.push(shape.label.clone());
    }
    println!("bridge0817_c: {equal} byte-equal, {} differ", differ.len());
    for label in &differ {
        println!("  differs: {label}");
    }
    assert!(
        differ.is_empty(),
        "{} shapes not byte-equal: {differ:?}",
        differ.len()
    );
}

/// Stated, not changed: a submitted body may hold an entry the subject's
/// graph does not reach. 0.5.0's writer wrote it and so does the helper.
/// Prints what 0.8.17's readers answer for such a named body.
#[test]
fn bridge0817_d_an_entry_the_subject_does_not_reach_is_kept_and_read_as_recorded() {
    let stray = tx(vec![genesis_input(7)], 7);
    let parent = tx(vec![genesis_input(8)], 8);
    let subject = tx(vec![spend(&parent.id(), 0)], 9);
    let mut beef = Beef::with_version(BEEF_V2);
    let sb = beef.merge_bump(bump(700_000, &[stray.id()]));
    beef.merge_raw_tx(stray.to_binary(), Some(sb));
    let pb = beef.merge_bump(bump(700_001, &[parent.id()]));
    beef.merge_raw_tx(parent.to_binary(), Some(pb));
    beef.merge_raw_tx(subject.to_binary(), None);
    let plain = beef.to_binary();
    let mut b = Beef::from_binary(&plain).unwrap();
    let named = beef_limits::subject_named_whole(&mut b, &subject.id()).unwrap();
    let mut old = bsv_rs_050::transaction::Beef::from_binary(&plain).unwrap();
    assert_eq!(
        named,
        old.to_binary_atomic(&subject.id()).unwrap(),
        "0.5.0's bytes"
    );
    let read = Beef::from_binary(&named).expect("from_binary does not judge the graph");
    assert!(read.find_txid(&stray.id()).is_some(), "the stray is kept");
    let mut s = Beef::from_binary(&named).unwrap();
    println!("verify_structure: {:?}", s.verify_structure().map(|_| ()));
    println!(
        "from_beef(None): {:?}",
        Transaction::from_beef(&named, None).map(|t| t.id())
    );
    println!(
        "from_atomic_beef: {:?}",
        Transaction::from_atomic_beef(&named).map(|t| t.id())
    );
    println!(
        "engine parse_beef: {:?}",
        beef_limits::parse_beef(&named, &beef_limits::ENGINE_BEEF_LIMITS).map(|_| ())
    );
    println!(
        "engine transaction_from_beef(None): {:?}",
        beef_limits::transaction_from_beef(&named, None, &beef_limits::ENGINE_BEEF_LIMITS)
            .map(|t| t.id())
    );
}
