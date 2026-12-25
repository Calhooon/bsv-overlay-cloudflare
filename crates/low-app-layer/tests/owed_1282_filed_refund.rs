//! OWED-1282: a mined refund offers its Collect when the index already holds its bytes as a seat's FILED backup
//! (`potrefund_records`, `refundValid = 1`). A transaction is named by the double SHA-256 of its bytes, so a filed raw
//! that hashes to the pot's recorded spender IS the spender's bytes, whoever filed it. Every pin runs over the
//! overlay's migrations on real SQLite: the overlay's own rows, the dirty triggers, the shipped drain and the shipped
//! read. The spend pointer is written bare, as the overlay's discovery pass writes it.
#[allow(dead_code)]
#[path = "support/owed_db.rs"]
mod owed_db;
use bsv_rs::primitives::hash::hash160;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Transaction as Tx, TransactionInput, TransactionOutput};
use low_app_layer::owed::{StoredSpenderBytes, CHAIN_MARKER_BYTES_PENDING_REASON};
use owed_db::*;
use serde_json::Value;

const X: &str = "02aa00000000000000000000000000000000000000000000000000000000000001";
const OTHER: &str = "03bb00000000000000000000000000000000000000000000000000000000000002";
/// X's seat settle key K and the opponent's.
const K: &str = "021111111111111111111111111111111111111111111111111111111111111111";
const K2: &str = "032222222222222222222222222222222222222222222222222222222222222222";
const GAME: &str = "1282000000000000000000000000000000000000000000000000000000000001";
const RECOVERY: u32 = 899_000;
/// The pot's COMMITTED pay homes (`payPkhA`, `payPkhB`): what the refund pays, neither the hash of a settle key
/// (bsv-low #1289).
const HOME_A: &str = "c76a187c000000000000000000000000000000a1";
const HOME_B: &str = "77585b61000000000000000000000000000000b2";

fn pkh(key: &str) -> String {
    hex::encode(hash160(&hex::decode(key).unwrap()))
}
fn out(sats: u64, key: &str) -> TransactionOutput {
    out_to(sats, &pkh(key))
}
fn out_to(sats: u64, pkh_hex: &str) -> TransactionOutput {
    let pkh: [u8; 20] = hex::decode(pkh_hex).unwrap().try_into().unwrap();
    TransactionOutput {
        satoshis: Some(sats),
        locking_script: LockingScript::from_binary(&overlay_discovery::pot::p2pkh_lock(&pkh))
            .unwrap(),
        change: false,
    }
}

struct Hand {
    pot: String,
    /// The JOIN itself (the pot's funding transaction).
    join: Tx,
    /// The refund the chain holds, 19,800 sats to each seat's home, and its raw bytes.
    refund: String,
    raw: Vec<u8>,
}

/// A refund of `pot` at `RECOVERY` (the input non-final): 19,800 to X's committed home, `other_sats` to the
/// opponent's.
fn refund_of(pot: &str, other_sats: u64) -> Tx {
    let mut tx = Tx::new();
    let mut input = TransactionInput::new(pot.to_string(), 0);
    input.sequence = 0xffff_fffe;
    tx.inputs.push(input);
    tx.outputs.push(out_to(19_800, HOME_A));
    tx.outputs.push(out_to(other_sats, HOME_B));
    tx.lock_time = RECOVERY;
    tx
}

/// The overlay's rows of one hand: X's hop spent by the JOIN, its VERIFIED marker, the pot's covenant row (decoded),
/// and the pot's spend as the discovery and confirmation passes leave it: the pointer to the refund, `confirmed` at a
/// height past the refund's (or not yet), no verdict, and NO stored bytes of the refund anywhere in the index.
fn seed(db: &Db, confirmed: bool) -> Hand {
    let mut hop = Tx::new();
    hop.inputs.push(TransactionInput::new("41".repeat(32), 0));
    hop.outputs.push(out(20_000, K));
    let mut join = Tx::new();
    join.inputs.push(TransactionInput::new(hop.id(), 0));
    join.outputs.push(TransactionOutput {
        satoshis: Some(40_000),
        locking_script: LockingScript::from_binary(&[0x51]).unwrap(),
        change: false,
    });
    let (hop, pot) = (hop.id(), join.id());
    let refund = refund_of(&pot, 19_800);
    let made = (db.now.get() as i64 - 2 * HOUR) / 1000;
    db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES ('{hop}',0,1,'{pot}',1,{made},'p2pkh');"));
    db.exec(&format!("INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('{X}','{OTHER}','{GAME}',0,20000,'{K}','00','00',2,'{hop}',1,{made},1);"));
    db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,createdAt,lockKind,pubA,pubB,payPkhA,payPkhB,paramsDecoded,recoveryHeight,stakeA,stakeB,potSats) VALUES ('{pot}',0,0,{made},'covenant','{K}','{K2}','{a}','{b}',1,{RECOVERY},20000,20000,40000);", a = HOME_A, b = HOME_B));
    db.exec(&format!(
        "UPDATE pot_records SET spent=1,spendingTxid='{}',spentConfirmed={},spentHeight={} WHERE txid='{pot}' AND outputIndex=0;",
        refund.id(),
        i64::from(confirmed),
        if confirmed { "899500" } else { "NULL" },
    ));
    Hand {
        pot,
        join,
        refund: refund.id(),
        raw: refund.to_binary(),
    }
}

/// `who`'s filed refund backup of `pot`, its raw and its verdict as the records door writes them, filed an hour ago.
fn file_backup(db: &Db, who: &str, n: usize, pot: &str, raw: &[u8], valid: u8) {
    file_backup_at(db, who, n, pot, raw, valid, HOUR);
}

/// The same, filed `ago_ms` before now (`createdAt` is the door's stamp, in seconds).
fn file_backup_at(db: &Db, who: &str, n: usize, pot: &str, raw: &[u8], valid: u8, ago_ms: i64) {
    let made = (db.now.get() as i64 - ago_ms) / 1000;
    db.exec(&format!("INSERT INTO potrefund_records(identity,gameId,potTxid,potVout,refundRawHex,sigHex,txid,outputIndex,createdAt,refundValid) VALUES ('{who}','{GAME}','{pot}',0,'{}','3045ab','{n:064x}',0,{made},{valid});", hex::encode(raw)));
}

/// X's verified party row for the pot.
fn file_party(db: &Db, pot: &str) {
    let made = (db.now.get() as i64 - HOUR) / 1000;
    db.exec(&format!("INSERT INTO potparty_records(identity,opponentIdentity,gameId,potTxid,potVout,recoveryHeight,sigHex,txid,outputIndex,createdAt,seatSettlePubkey,seatSigHex,sigValid) VALUES ('{X}','{OTHER}','{GAME}','{pot}',0,{RECOVERY},'3045ab','{}',0,{made},'{K}','00',1);", "d4".repeat(32)));
}

/// An explorer's copy of `raw` in the belt's store (`owed_spender_bytes`), as the belt's find writes it.
fn explorer_copy(db: &Db, h: &Hand) {
    let output = |vout, home: &str| low_app_layer::owed::SpenderOutput {
        vout,
        pkh_hex: Some(home.to_string()),
        sats: 19_800,
        spent: None,
        pot_lock: false,
    };
    let bytes = StoredSpenderBytes::from_parts(
        &[(h.pot.clone(), 0)],
        &[output(0, HOME_A), output(1, HOME_B)],
    );
    db.conn
        .borrow()
        .execute(
            "INSERT INTO owed_spender_bytes(txid,bytesJson,createdAtMs) VALUES (?1,?2,?3)",
            rusqlite::params![
                h.refund,
                bytes.to_json_capped().unwrap(),
                db.now.get() as i64
            ],
        )
        .unwrap();
}

/// The one row of the pot X's list serves after the shipped drain.
async fn pot_row(db: &Db, pot: &str) -> Value {
    drain_all(db).await;
    let body = served(db, X, Some(900_000)).await;
    let op = format!("{pot}:0");
    let rows: Vec<&Value> = body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["outpoint"] == op)
        .collect();
    assert_eq!(rows.len(), 1, "one row for the pot: {body}");
    rows[0].clone()
}

fn assert_waits_for_bytes(r: &Value, refund: &str) {
    assert_eq!(r["family"], "unbound", "{r}");
    assert!(r["facts"]["claim"].is_null(), "{r}");
    assert_eq!(r["facts"]["claimable"], false, "{r}");
    assert_eq!(r["facts"]["settleTxid"], refund, "{r}");
    assert_eq!(r["reason"], CHAIN_MARKER_BYTES_PENDING_REASON, "{r}");
}

/// (a) The spend is recorded bare and confirmed, the index holds no bytes of it, and both seats filed the refund: the
/// row is the refund's claim with its press, its sats the refund's output to X's home. RED on the base: `unbound`,
/// no press, the bytes-pending sentence.
#[tokio::test]
async fn owed1282_a_a_filed_backup_that_is_the_recorded_spender_offers_the_collect() {
    let db = Db::new();
    let h = seed(&db, true);
    file_party(&db, &h.pot);
    file_backup(&db, X, 1, &h.pot, &h.raw, 1);
    file_backup(&db, OTHER, 2, &h.pot, &h.raw, 1);
    let r = pot_row(&db, &h.pot).await;
    assert_eq!(r["family"], "payout", "{r}");
    assert_eq!(r["facts"]["claim"], "internalize", "{r}");
    assert_eq!(r["facts"]["claimable"], true, "{r}");
    assert_eq!(r["sats"], 19_800, "{r}");
    assert_eq!(r["facts"]["payTxid"], h.refund, "{r}");
    assert_eq!(r["facts"]["payPkh"], HOME_A, "{r}");
    assert_eq!(r["facts"]["payVout"], 0, "{r}");
    assert_eq!(r["atHeight"], 899_500, "{r}");
}

/// (a2) Whoever filed it: the opponent's backup alone, with no filing of X's at all, is the same bytes. RED on the
/// base.
#[tokio::test]
async fn owed1282_a2_the_opponents_backup_alone_is_the_same_bytes() {
    let db = Db::new();
    let h = seed(&db, true);
    file_backup(&db, OTHER, 2, &h.pot, &h.raw, 1);
    let r = pot_row(&db, &h.pot).await;
    assert_eq!(r["family"], "payout", "{r}");
    assert_eq!(r["facts"]["claimable"], true, "{r}");
    assert_eq!(r["sats"], 19_800, "{r}");
}

/// (a3) The landing rule stands: a recorded spend the index has not confirmed is the refund's row with NO press, the
/// chain's block awaited, whatever backup is filed. RED on the base for the family alone.
#[tokio::test]
async fn owed1282_a3_an_unconfirmed_spend_is_no_press() {
    let db = Db::new();
    let h = seed(&db, false);
    file_backup(&db, X, 1, &h.pot, &h.raw, 1);
    let r = pot_row(&db, &h.pot).await;
    assert_eq!(r["family"], "payout", "{r}");
    assert_eq!(r["facts"]["claimable"], false, "{r}");
    assert_eq!(r["facts"]["chainWait"], "block", "{r}");
}

/// (b) Another transaction spent the pot: the filed backup does not hash to the recorded spender, so it claims
/// nothing. Green on the base too.
#[tokio::test]
async fn owed1282_b_a_backup_that_is_not_the_recorded_spender_claims_nothing() {
    let db = Db::new();
    let h = seed(&db, true);
    let other = refund_of(&h.pot, 19_799);
    assert_ne!(other.id(), h.refund);
    file_backup(&db, X, 1, &h.pot, &other.to_binary(), 1);
    assert_waits_for_bytes(&pot_row(&db, &h.pot).await, &h.refund);
}

/// (c) A backup the door never verified (`refundValid = 0`) and a raw with a byte after its end are not read. Green on
/// the base too.
#[tokio::test]
async fn owed1282_c_an_unverified_backup_and_a_raw_with_a_trailing_byte_claim_nothing() {
    let db = Db::new();
    let h = seed(&db, true);
    file_backup(&db, X, 1, &h.pot, &h.raw, 0);
    let mut long = h.raw.clone();
    long.push(0);
    file_backup(&db, OTHER, 2, &h.pot, &long, 1);
    assert_waits_for_bytes(&pot_row(&db, &h.pot).await, &h.refund);
}

fn due(db: &Db, pot: &str) -> Option<i64> {
    db.opt(&format!(
        "SELECT beltDueAtMs FROM owed_rows WHERE identity='{X}' AND outpoint='{pot}:0'"
    ))
}

/// (e) THE DATING RULE: a row is dated only when a look can change it. A pot row waiting for the INDEX's bytes of its
/// spender is turned by a filed backup, by the overlay's passes storing the body, or by the pot's own writes; the
/// belt's look can only fetch an explorer's copy, which the claim does not read. So it is never dated: with or without
/// an explorer's copy, for a seat with a verified party row and for one bound by its verified hop marker alone. RED at
/// 75b16890 (dated in all four states, looked at for ever); on beta's head RED for the party seat with no explorer's
/// copy (dated until a look had stored one).
#[tokio::test]
async fn owed1282_e_a_row_no_look_can_change_is_not_dated() {
    for (party, copy) in [(true, true), (true, false), (false, true), (false, false)] {
        let db = Db::new();
        let h = seed(&db, true);
        if party {
            file_party(&db, &h.pot);
        }
        if copy {
            explorer_copy(&db, &h);
        }
        assert_waits_for_bytes(&pot_row(&db, &h.pot).await, &h.refund);
        assert_eq!(
            due(&db, &h.pot),
            None,
            "no dated look (verified party row: {party}, an explorer's copy: {copy})"
        );
    }
}

/// (e2) The rule's other half: a row a look CAN change keeps its date. X's hop the index holds spent by a transaction
/// whose bytes nobody holds is `unbound` until the belt fetches them (the hop arms read an explorer's copy), so it is
/// dated; once the bytes are held it is a judgement, not a question. Green on beta's head and at 75b16890.
#[tokio::test]
async fn owed1282_e2_a_row_a_look_can_change_is_dated() {
    let db = Db::new();
    let made = (db.now.get() as i64 - 2 * HOUR) / 1000;
    let (hop, spender) = ("c7".repeat(32), "c8".repeat(32));
    db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES ('{hop}',0,1,'{spender}',1,{made},'p2pkh');"));
    db.exec(&format!("INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('{X}','{OTHER}','{GAME}',0,20000,'{K}','00','00',2,'{hop}',1,{made},1);"));
    drain_all(&db).await;
    let row = |db: &Db| -> (String, Option<i64>) {
        db.conn
            .borrow()
            .query_row(
                &format!("SELECT family, beltDueAtMs FROM owed_rows WHERE identity='{X}' AND outpoint='{hop}:0'"),
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
    };
    assert_eq!(
        row(&db),
        ("unbound".to_string(), Some(NOW as i64 + 300_000))
    );
}

/// The route's loader over the test store, in `routes::load_stored_beef`'s order (`pot_beefs`, then `transactions`).
/// The production loader's reorg guard and compaction are not run here: the route's rule under test is which SUBJECT
/// the walk starts from, and every byte it merges still comes through the one loader.
fn stored_beef(db: &Db, txid: &str) -> Option<Vec<u8>> {
    for table in ["pot_beefs", "transactions"] {
        let got: Option<Vec<u8>> = db
            .conn
            .borrow()
            .query_row(
                &format!("SELECT beef FROM {table} WHERE txid=?1"),
                [txid],
                |r| r.get(0),
            )
            .ok();
        if let Some(beef) = got.filter(|b| !b.is_empty()) {
            return Some(beef);
        }
    }
    None
}

/// `GET /credit-beef/<txid>` as the route decides it (`credit_beef::answer`), and the statements its SQL port ran.
async fn credit(db: &Db, txid: &str) -> (low_app_layer::credit_beef::Answer<String>, usize) {
    let before = db.steps.borrow().len();
    let answer = low_app_layer::credit_beef::answer(
        db,
        |id: String| async move { Ok::<_, String>(stored_beef(db, &id)) },
        txid,
    )
    .await;
    (answer, db.steps.borrow().len() - before)
}

/// The pot's own stored BEEF as the index holds a mined JOIN: its bytes with its proof.
fn store_proven_pot(db: &Db, h: &Hand) {
    let mut join = h.join.clone();
    join.merkle_path = Some(bsv_rs::transaction::MerklePath::from_coinbase_txid(
        &h.pot, 899_100,
    ));
    db.conn
        .borrow()
        .execute(
            "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof, proof_verified) VALUES (?1, ?2, 1, 1, 1)",
            rusqlite::params![h.pot, join.to_beef(true).unwrap()],
        )
        .unwrap();
}

/// (h) THE PRESS COMPLETES WITH NO COURIER. The list's Collect reads `/credit-beef/<refund>`; the index stores no body
/// of the refund (the drill's state), the refund is the pot's recorded spender, and a seat's filed backup hashes to it:
/// the route serves that raw as the subject over the pot's own stored BEEF, the walk reaches the proven pot, and the
/// answer is complete by the walk's own rule. The bytes are what a wallet is handed: they parse as the SDK's BEEF, the
/// refund is in them under its own hash, and their atomic form links the refund to the proven pot. RED on beta's head
/// and at 75b16890: 404.
#[tokio::test]
async fn owed1282_h_the_credit_route_serves_the_filed_backup_over_the_proven_pot() {
    use bsv_rs::transaction::Beef;
    use low_app_layer::credit_beef::Answer;
    let db = Db::new();
    let h = seed(&db, true);
    store_proven_pot(&db, &h);
    file_backup(&db, OTHER, 2, &h.pot, &h.raw, 1);
    let (answer, statements) = credit(&db, &h.refund).await;
    let Answer::Assembled {
        beef,
        complete,
        fetches,
    } = answer
    else {
        panic!("the filed backup is served: {answer:?}");
    };
    assert!(complete, "the walk reached the proven pot");
    assert_eq!(fetches, 1, "one parent: the pot");
    assert_eq!(
        statements, 2,
        "the miss: the pot it spends, then that pot's backups"
    );
    let mut parsed = Beef::from_binary(&beef).expect("the SDK parses the answer");
    let subject = parsed.find_txid(&h.refund).expect("the refund is in it");
    assert_eq!(subject.raw_tx().expect("with its bytes"), h.raw.as_slice());
    assert!(parsed.is_valid(false), "a BEEF a wallet's verifier walks");
    let atomic = parsed.to_binary_atomic(&h.refund).unwrap();
    let tx = Tx::from_atomic_beef(&atomic).expect("the SDK's atomic BEEF");
    assert_eq!(tx.id(), h.refund, "the refund is its subject");
    let source = tx.inputs[0].source_transaction.as_ref().expect("the pot");
    assert_eq!(source.id(), h.pot);
    assert!(source.merkle_path.is_some(), "the pot proven");
}

/// (h2) Nothing else about the route changes. A backup of another transaction serves nothing; a transaction that is
/// no pot's recorded spender serves nothing though its raw is filed; an unverified backup serves nothing; a stored
/// body is served as before and runs none of the miss's statements. A miss on a transaction that spends no pot costs
/// one statement. Green on beta's head and at 75b16890 but for the statement counts.
#[tokio::test]
async fn owed1282_h2_any_other_miss_and_a_stored_body_answer_as_before() {
    use low_app_layer::credit_beef::Answer;
    let db = Db::new();
    let h = seed(&db, true);
    store_proven_pot(&db, &h);
    let other = refund_of(&h.pot, 19_799);
    file_backup(&db, X, 1, &h.pot, &other.to_binary(), 1);
    file_backup(&db, OTHER, 2, &h.pot, &h.raw, 0);
    // the recorded spender: the valid backup is another transaction, the one that hashes to it is unverified
    let (answer, statements) = credit(&db, &h.refund).await;
    assert!(matches!(answer, Answer::NotFound), "{answer:?}");
    assert_eq!(statements, 2);
    // a filed raw that is no pot's recorded spender
    let (answer, statements) = credit(&db, &other.id()).await;
    assert!(matches!(answer, Answer::NotFound), "{answer:?}");
    assert_eq!(statements, 1, "a miss that spends no pot is one key probe");
    // a stored body: the pot itself
    let (answer, statements) = credit(&db, &h.pot).await;
    let Answer::Assembled {
        complete, fetches, ..
    } = answer
    else {
        panic!("a stored body is served: {answer:?}");
    };
    assert_eq!((complete, fetches, statements), (true, 0, 0));
}

/// (h3) REVIEW-4's LOW-1: bytes that hash to the asked txid and do not PARSE as a transaction are never served. The
/// planted spender is the double SHA-256 of a refund with one byte after its end, so the hash alone binds them; no
/// writer of the index records such a spender. RED at 144116cc: the bytes are served as a complete ancestry.
#[tokio::test]
async fn owed1282_h3_bytes_that_do_not_parse_are_never_served() {
    use low_app_layer::credit_beef::{filed_subject, Answer};
    let db = Db::new();
    let h = seed(&db, true);
    store_proven_pot(&db, &h);
    let mut long = h.raw.clone();
    long.push(0);
    let mut id = bsv_rs::primitives::hash::sha256d(&long);
    id.reverse();
    let named = hex::encode(id);
    db.exec(&format!(
        "UPDATE pot_records SET spendingTxid='{named}' WHERE txid='{}'",
        h.pot
    ));
    file_backup(&db, X, 1, &h.pot, &long, 1);
    assert!(
        low_app_layer::owed::filed_bytes_named(&hex::encode(&long), &named).is_some(),
        "the hash alone binds them"
    );
    assert!(filed_subject(&db, &named).await.unwrap().is_none());
    let (answer, statements) = credit(&db, &named).await;
    assert!(matches!(answer, Answer::NotFound), "{answer:?}");
    assert_eq!(statements, 2);
}

/// (h4) REVIEW-4's NOTE-1: the route reads a pot's spender as the judge's hydration does. A pointer on a row that is
/// not SPENT names no spender (one statement, 404); a txid is matched in lower case, the asked one and the pot row's.
/// RED at 144116cc: the unspent row's backup is served, and a pot row in upper case finds no backup.
#[tokio::test]
async fn owed1282_h4_the_spender_is_a_spent_pots_and_txids_match_in_lower_case() {
    use low_app_layer::credit_beef::Answer;
    for (set, asked_upper, served, reads) in [
        ("spent=0", false, false, 1),
        ("txid=upper(txid)", false, true, 2),
        ("spent=1", true, true, 2),
    ] {
        let db = Db::new();
        let h = seed(&db, true);
        store_proven_pot(&db, &h);
        file_backup(&db, X, 1, &h.pot, &h.raw, 1);
        db.exec(&format!(
            "UPDATE pot_records SET {set} WHERE txid='{}'",
            h.pot
        ));
        let asked = if asked_upper {
            h.refund.to_ascii_uppercase()
        } else {
            h.refund.clone()
        };
        let (answer, statements) = credit(&db, &asked).await;
        let complete = matches!(answer, Answer::Assembled { complete: true, .. });
        assert_eq!((complete, statements), (served, reads), "{set}: {answer:?}");
        if !served {
            assert!(matches!(answer, Answer::NotFound), "{answer:?}");
        }
    }
}

/// (i) REVIEW-1's LOW-1, Phase A (production's render): a belt look that lands AFTER the index stored the spender's
/// bytes serves the payout. The look's find is an explorer's copy of bytes the hydration already read as the index's
/// own, and it must not mark them an explorer's. RED on beta's head and at 75b16890: the look writes the waiting row
/// back over the payout.
#[tokio::test]
async fn owed1282_i_a_belt_look_after_the_bytes_are_stored_serves_the_payout() {
    use low_app_layer::owed_belt as belt;
    struct Serves(String, Vec<u8>);
    impl belt::Courier for Serves {
        async fn get(&self, url: String) -> Option<(u16, Vec<u8>)> {
            if url.ends_with(&format!("/tx/hash/{}", self.0)) {
                return Some((
                    200,
                    // the explorer's mempool body: the transaction, no block
                    serde_json::json!({"txid": self.0, "vin": [], "vout": []})
                        .to_string()
                        .into_bytes(),
                ));
            }
            if url.ends_with(&format!("/tx/{}/hex", self.0)) {
                return Some((200, hex::encode(&self.1).into_bytes()));
            }
            Some((404, b"{}".to_vec()))
        }
    }
    let db = Db::new();
    let h = seed(&db, true);
    file_party(&db, &h.pot);
    assert_waits_for_bytes(&pot_row(&db, &h.pot).await, &h.refund);
    // the row as an older build dated it, its look now due
    db.exec(&format!(
        "UPDATE owed_rows SET beltDueAtMs={} WHERE identity='{X}' AND outpoint='{}:0'",
        NOW as i64 - 1,
        h.pot
    ));
    // the overlay's pass stores the body (its write marks nobody), and the look lands after it
    let mut beef = bsv_rs::transaction::Beef::new();
    beef.merge_raw_tx(h.raw.clone(), None);
    db.conn
        .borrow()
        .execute(
            "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof, proof_verified) VALUES (?1, ?2, 1, 0, 0)",
            rusqlite::params![h.refund, beef.to_binary_atomic(&h.refund).unwrap()],
        )
        .unwrap();
    assert_eq!(db.int("SELECT COUNT(*) FROM owed_dirty"), 0);
    let report = belt::tick(&db, &Serves(h.refund.clone(), h.raw.clone()))
        .await
        .unwrap();
    assert_eq!((report.asked, report.found), (1, 1), "{report:?}");
    let body = served(&db, X, Some(900_000)).await;
    let r = body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["outpoint"] == format!("{}:0", h.pot))
        .unwrap_or_else(|| panic!("the pot's row: {body}"));
    assert_eq!(r["family"], "payout", "{r}");
    assert_eq!(r["facts"]["claimable"], true, "{r}");
    assert_eq!(r["sats"], 19_800, "{r}");
}

/// (j) THE BACKUPS' READ is oldest first and bounded past what one filer can file in a day (the door's
/// `RECORD_FILINGS_PER_IDENTITY_PER_DAY`, 200). Nine valid variants filed AFTER the arm-time backups do not hide the
/// mined one (the read's order, stated: at 75b16890 the unordered read happened to walk the index in filing order);
/// nine valid variants filed BEFORE it do not hide it either (RED at 75b16890: the first 8 were read).
#[tokio::test]
async fn owed1282_j_variants_do_not_hide_the_mined_backup() {
    for variants_first in [false, true] {
        let db = Db::new();
        let h = seed(&db, true);
        let variants = |db: &Db, ago_ms: i64| {
            for k in 0..9u64 {
                let v = refund_of(&h.pot, 19_700 - k);
                file_backup_at(
                    db,
                    OTHER,
                    10 + k as usize,
                    &h.pot,
                    &v.to_binary(),
                    1,
                    ago_ms,
                );
            }
        };
        if variants_first {
            variants(&db, HOUR + 60_000);
            file_backup(&db, X, 1, &h.pot, &h.raw, 1);
        } else {
            file_backup(&db, X, 1, &h.pot, &h.raw, 1);
            variants(&db, HOUR - 60_000);
        }
        let r = pot_row(&db, &h.pot).await;
        assert_eq!(
            r["family"], "payout",
            "variants first: {variants_first}: {r}"
        );
        assert_eq!(r["facts"]["claimable"], true, "{r}");
    }
}

/// (k) C TELLS THE SEATS. The overlay's pass that stores a confirmed spender's bytes and writes no verdict writes the
/// spender's facts under the pointer (`spender_facts_cas_sql`, the statement the door's spend hook runs): a
/// `pot_records` UPDATE, which the shipped `owed_dirty_pot_records_update` trigger marks `("pot", "<pot>:<vout>")` for
/// the pot's seats, a seat bound by its hop marker alone included. The bytes' own write marks nobody. Runs the
/// overlay's statements over its migrations.
#[tokio::test]
async fn owed1282_k_the_spenders_facts_write_marks_the_pots_seats() {
    let db = Db::new();
    let h = seed(&db, true);
    assert_waits_for_bytes(&pot_row(&db, &h.pot).await, &h.refund);
    let mut beef = bsv_rs::transaction::Beef::new();
    beef.merge_raw_tx(h.raw.clone(), None);
    db.conn
        .borrow()
        .execute(
            "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof, proof_verified) VALUES (?1, ?2, 1, 0, 0)",
            rusqlite::params![h.refund, beef.to_binary_atomic(&h.refund).unwrap()],
        )
        .unwrap();
    assert_eq!(
        db.int("SELECT COUNT(*) FROM owed_dirty"),
        0,
        "the bytes' own write tells no seat"
    );
    let size = h.raw.len() as i64;
    let changed = db
        .conn
        .borrow()
        .execute(
            bsv_overlay_cloudflare::d1_discovery::spender_facts_cas_sql(),
            rusqlite::params![
                h.refund,
                size,
                size,
                h.refund,
                None::<i64>,
                None::<i64>,
                h.refund,
                h.pot,
                0,
                h.refund
            ],
        )
        .unwrap();
    assert_eq!(changed, 1, "the pointer is live: the facts are written");
    let mark: (String, String, i64) = db
        .conn
        .borrow()
        .query_row(
            &format!("SELECT source, sourceKey, downgrade FROM owed_dirty WHERE identity='{X}' AND gameId='{GAME}'"),
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .expect("the seat is marked");
    assert_eq!(mark, ("pot".to_string(), format!("{}:0", h.pot), 0));
    let r = pot_row(&db, &h.pot).await;
    assert_eq!(r["family"], "payout", "{r}");
    assert_eq!(r["facts"]["claimable"], true, "{r}");
}

/// The cost: the backups' read is a key search on the pot, and it runs only for a spender whose bytes the index lacks
/// (a pot whose spender is stored is judged by the statements the base ran, no more).
#[tokio::test]
async fn owed1282_g_the_backups_read_is_a_key_search_made_only_without_stored_bytes() {
    use low_app_layer::owed::FILED_REFUNDS_OF_POT_SQL;
    use rusqlite::types::Value as Sql;
    let reads = |db: &Db| {
        db.steps
            .borrow()
            .iter()
            .filter(|(sql, _)| sql == FILED_REFUNDS_OF_POT_SQL)
            .count()
    };
    for stored in [false, true] {
        let db = Db::new();
        let h = seed(&db, true);
        file_backup(&db, X, 1, &h.pot, &h.raw, 1);
        if stored {
            let mut beef = bsv_rs::transaction::Beef::new();
            beef.merge_raw_tx(h.raw.clone(), None);
            db.conn
                .borrow()
                .execute(
                    "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof, proof_verified) VALUES (?1, ?2, 1, 0, 0)",
                    rusqlite::params![h.refund, beef.to_binary_atomic(&h.refund).unwrap()],
                )
                .unwrap();
        }
        let r = pot_row(&db, &h.pot).await;
        assert_eq!(r["facts"]["claimable"], true, "{r}");
        assert_eq!(reads(&db) == 0, stored, "stored bytes: {stored}");
        let plan = db.plan(
            FILED_REFUNDS_OF_POT_SQL,
            &[Sql::Text(h.pot.clone()), Sql::Integer(0)],
        );
        // a key search on the pot, then a sort of that pot's valid rows for the oldest-first order (no index holds
        // the stamp); never a scan of the table
        assert!(
            plan.iter()
                .any(|l| l.contains("idx_potrefund_pot (potTxid=? AND potVout=?)")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|l| l.contains("USE TEMP B-TREE FOR ORDER BY")),
            "{plan:?}"
        );
        assert!(plan.iter().all(|l| !l.starts_with("SCAN")), "{plan:?}");
    }
    // the read's bound: past what one filer can file in a day
    use low_app_layer::owed::FILED_REFUNDS_OF_POT_READ as READ;
    assert!(READ as i64 > low_app_layer::record_post::RECORD_FILINGS_PER_IDENTITY_PER_DAY);
    assert!(FILED_REFUNDS_OF_POT_SQL.ends_with(&format!("ORDER BY createdAt, rowid LIMIT {READ}")));
    // the credit route's probe of the pot a transaction spends is a key search too
    let db = Db::new();
    let plan = db.plan(
        low_app_layer::credit_beef::SPENT_BY_SQL,
        &[Sql::Text("ab".repeat(32))],
    );
    assert!(
        plan.iter()
            .any(|l| l.contains("idx_pot_spending_lower (<expr>=?)")),
        "{plan:?}"
    );
}
