//! A stored row is marked proven only by the proof that was verified for it
//! (lane COINBASE-100, Part B).
//!
//! `Engine::handle_new_merkle_proof` stitches a transaction X's proof into
//! the stored BEEF of X and of every stored transaction Y that consumes one
//! of X's outputs. The row's proof flag (and its height) is latched only for
//! X, and only when the stitch ATTACHED X's path to X; Y's row keeps its own
//! flag exactly as it was, whatever bump its BEEF already carried for
//! itself. `MemoryStorage` models the D1 backend's flag
//! (`find_transactions_for_proof_check` lists the rows whose flag is down).
// bsv-stack-lean #134: test code
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bsv_overlay_engine::builder::EngineBuilder;
use bsv_overlay_engine::engine::Engine;
use bsv_overlay_engine::storage::memory::MemoryStorage;
use bsv_overlay_engine::storage::Storage;
use bsv_overlay_engine::types::*;
use bsv_rs::script::{LockingScript, Script, UnlockingScript};
use bsv_rs::transaction::{
    Beef, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
};
use std::rc::Rc;

const TOPIC: &str = "tm_test";
const X_HEIGHT: u32 = 850_000;
const Y_OWN_HEIGHT: u32 = 850_001;

fn lock() -> LockingScript {
    LockingScript::from_hex("76a914000000000000000000000000000000000000000088ac").unwrap()
}

/// A transaction with one throwaway input (`salt`) and one output.
fn tx_of(salt: u8) -> Transaction {
    let mut tx = Transaction::new();
    tx.inputs.push(TransactionInput {
        source_txid: Some(format!("{salt:02x}").repeat(32)),
        source_output_index: 0,
        unlocking_script: Some(UnlockingScript::from_script(Script::new())),
        ..Default::default()
    });
    tx.outputs.push(TransactionOutput::new(1_000, lock()));
    tx
}

/// Y spends output 0 of X (both unproven in Y's BEEF).
fn spender_of(x: &Transaction) -> Transaction {
    let mut y = Transaction::new();
    let mut input = TransactionInput::new(x.id(), 0);
    input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
    input.source_transaction = Some(Box::new(x.clone()));
    y.inputs.push(input);
    y.outputs.push(TransactionOutput::new(900, lock()));
    y
}

/// A two-leaf block at `height`: `txid` at offset 0, flagged as a txid or
/// not, and a FLAGGED sibling at offset 1.
fn path_of(txid: &str, height: u32, flagged: bool) -> MerklePath {
    let subject = if flagged {
        MerklePathLeaf::new_txid(0, txid.to_string())
    } else {
        MerklePathLeaf::new(0, txid.to_string())
    };
    MerklePath::new(
        height,
        vec![vec![subject, MerklePathLeaf::new_txid(1, "ee".repeat(32))]],
    )
    .unwrap()
}

fn output(txid: &str, beef: Vec<u8>, consumed_by: Vec<Outpoint>) -> Output {
    Output {
        txid: txid.to_string(),
        output_index: 0,
        output_script: lock().to_binary(),
        satoshis: 1_000,
        topic: TOPIC.to_string(),
        spent: !consumed_by.is_empty(),
        outputs_consumed: vec![],
        consumed_by,
        beef: Some(beef),
        block_height: None,
        score: Some(1.0),
    }
}

fn engine_over(storage: Rc<MemoryStorage>) -> Engine {
    EngineBuilder::new(Box::new(storage)).build()
}

async fn unproven(storage: &MemoryStorage) -> Vec<String> {
    let mut rows: Vec<String> = storage
        .find_transactions_for_proof_check(100, 0)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.txid)
        .collect();
    rows.sort();
    rows
}

async fn stored_beef(storage: &MemoryStorage, txid: &str) -> Vec<u8> {
    storage
        .find_output(txid, 0, Some(TOPIC), None, true)
        .await
        .unwrap()
        .unwrap()
        .beef
        .unwrap()
}

/// The block height of the BUMP `txid`'s own entry names in `beef`.
fn own_bump_height(beef: &[u8], txid: &str) -> Option<u32> {
    let beef = Beef::from_binary(beef).unwrap();
    let at = beef.find_txid(txid)?.bump_index()?;
    beef.bumps.get(at).map(|b| b.block_height)
}

/// X (proofless) and Y (spending X.0, its BEEF carrying an UNVERIFIED own
/// bump), both stored; X's output consumed by Y.
async fn seeded() -> (Rc<MemoryStorage>, Transaction, Transaction, Vec<u8>) {
    let x = tx_of(0xaa);
    let y = spender_of(&x);
    let y_beef = Engine::stitch_proof_into_stored_beef(
        &y.to_beef(true).unwrap(),
        &y.id(),
        &path_of(&y.id(), Y_OWN_HEIGHT, true),
    )
    .expect("Y's own (unverified) bump stitched for the fixture");
    assert_eq!(own_bump_height(&y_beef, &y.id()), Some(Y_OWN_HEIGHT));
    let storage = Rc::new(MemoryStorage::new());
    storage
        .insert_output(&output(
            &x.id(),
            x.to_beef(true).unwrap(),
            vec![Outpoint::new(y.id(), 0)],
        ))
        .await
        .unwrap();
    storage
        .insert_output(&output(&y.id(), y_beef.clone(), vec![]))
        .await
        .unwrap();
    let mut both = vec![x.id(), y.id()];
    both.sort();
    assert_eq!(unproven(&storage).await, both, "both rows start proofless");
    (storage, x, y, y_beef)
}

/// A consuming row whose own stored bump was never verified keeps its flag
/// when its PARENT's proof lands; its BEEF gains the parent's path. The
/// parent is proven.
#[tokio::test]
async fn cb100b_a_an_ancestors_proof_does_not_latch_the_consuming_row() {
    let (storage, x, y, _) = seeded().await;
    engine_over(Rc::clone(&storage))
        .handle_new_merkle_proof(
            &x.id(),
            &path_of(&x.id(), X_HEIGHT, true).to_hex(),
            Some(X_HEIGHT),
        )
        .await
        .unwrap();
    assert_eq!(
        unproven(&storage).await,
        vec![y.id()],
        "X proven; Y's flag unchanged (its own bump was not verified)"
    );
    let y_after = stored_beef(&storage, &y.id()).await;
    assert_eq!(
        own_bump_height(&y_after, &x.id()),
        Some(X_HEIGHT),
        "Y's BEEF carries X's verified path"
    );
    assert_eq!(own_bump_height(&y_after, &y.id()), Some(Y_OWN_HEIGHT));
}

/// The subject's own completion still flips proofless to proven.
#[tokio::test]
async fn cb100b_b_the_subjects_own_completion_latches() {
    let x = tx_of(0xbb);
    let storage = Rc::new(MemoryStorage::new());
    storage
        .insert_output(&output(&x.id(), x.to_beef(true).unwrap(), vec![]))
        .await
        .unwrap();
    engine_over(Rc::clone(&storage))
        .handle_new_merkle_proof(
            &x.id(),
            &path_of(&x.id(), X_HEIGHT, true).to_hex(),
            Some(X_HEIGHT),
        )
        .await
        .unwrap();
    assert!(unproven(&storage).await.is_empty());
    assert_eq!(
        own_bump_height(&stored_beef(&storage, &x.id()).await, &x.id()),
        Some(X_HEIGHT)
    );
}

/// A pushed proof whose leaf for the subject holds its hash WITHOUT the
/// txid flag is attached to the subject and latched (what
/// `compute_root(Some(txid))` accepts).
#[tokio::test]
async fn cb100b_c_an_unflagged_leaf_holding_the_subject_is_attached_and_latched() {
    let x = tx_of(0xcc);
    let storage = Rc::new(MemoryStorage::new());
    storage
        .insert_output(&output(&x.id(), x.to_beef(true).unwrap(), vec![]))
        .await
        .unwrap();
    let proof = path_of(&x.id(), X_HEIGHT, false);
    assert!(proof.compute_root(Some(&x.id())).is_ok());
    engine_over(Rc::clone(&storage))
        .handle_new_merkle_proof(&x.id(), &proof.to_hex(), Some(X_HEIGHT))
        .await
        .unwrap();
    assert!(
        unproven(&storage).await.is_empty(),
        "the unflagged leaf names the subject: attached and latched"
    );
    assert_eq!(
        own_bump_height(&stored_beef(&storage, &x.id()).await, &x.id()),
        Some(X_HEIGHT)
    );
}

/// A pushed proof that does not hold the subject latches nothing, and the
/// row is left as it was, even when the stored BEEF carries an unverified
/// own bump.
#[tokio::test]
async fn cb100b_d_a_proof_not_holding_the_subject_latches_nothing() {
    let (storage, x, y, y_beef) = seeded().await;
    engine_over(Rc::clone(&storage))
        .handle_new_merkle_proof(
            &y.id(),
            &path_of(&x.id(), X_HEIGHT, true).to_hex(),
            Some(X_HEIGHT),
        )
        .await
        .unwrap();
    let mut both = vec![x.id(), y.id()];
    both.sort();
    assert_eq!(unproven(&storage).await, both, "nothing latched");
    assert_eq!(
        stored_beef(&storage, &y.id()).await,
        y_beef,
        "the row is left as it was"
    );
}
