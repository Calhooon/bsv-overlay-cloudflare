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

fn pkh(key: &str) -> String {
    hex::encode(hash160(&hex::decode(key).unwrap()))
}
fn out(sats: u64, key: &str) -> TransactionOutput {
    let pkh: [u8; 20] = hash160(&hex::decode(key).unwrap());
    TransactionOutput {
        satoshis: Some(sats),
        locking_script: LockingScript::from_binary(&overlay_discovery::pot::p2pkh_lock(&pkh))
            .unwrap(),
        change: false,
    }
}

struct Hand {
    pot: String,
    /// The refund the chain holds, 19,800 sats to each seat's home, and its raw bytes.
    refund: String,
    raw: Vec<u8>,
}

/// A refund of `pot` at `RECOVERY` (the input non-final): 19,800 to X's home, `other_sats` to the opponent's.
fn refund_of(pot: &str, other_sats: u64) -> Tx {
    let mut tx = Tx::new();
    let mut input = TransactionInput::new(pot.to_string(), 0);
    input.sequence = 0xffff_fffe;
    tx.inputs.push(input);
    tx.outputs.push(out(19_800, K));
    tx.outputs.push(out(other_sats, K2));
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
    db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,createdAt,lockKind,pubA,pubB,payPkhA,payPkhB,paramsDecoded,recoveryHeight,stakeA,stakeB,potSats) VALUES ('{pot}',0,0,{made},'covenant','{K}','{K2}','{a}','{b}',1,{RECOVERY},20000,20000,40000);", a = pkh(K), b = pkh(K2)));
    db.exec(&format!(
        "UPDATE pot_records SET spent=1,spendingTxid='{}',spentConfirmed={},spentHeight={} WHERE txid='{pot}' AND outputIndex=0;",
        refund.id(),
        i64::from(confirmed),
        if confirmed { "899500" } else { "NULL" },
    ));
    Hand {
        pot,
        refund: refund.id(),
        raw: refund.to_binary(),
    }
}

/// `who`'s filed refund backup of `pot`, its raw and its verdict as the records door writes them.
fn file_backup(db: &Db, who: &str, n: usize, pot: &str, raw: &[u8], valid: u8) {
    let made = (db.now.get() as i64 - HOUR) / 1000;
    db.exec(&format!("INSERT INTO potrefund_records(identity,gameId,potTxid,potVout,refundRawHex,sigHex,txid,outputIndex,createdAt,refundValid) VALUES ('{who}','{GAME}','{pot}',0,'{}','3045ab','{n:064x}',0,{made},{valid});", hex::encode(raw)));
}

/// X's verified party row for the pot.
fn file_party(db: &Db, pot: &str) {
    let made = (db.now.get() as i64 - HOUR) / 1000;
    db.exec(&format!("INSERT INTO potparty_records(identity,opponentIdentity,gameId,potTxid,potVout,recoveryHeight,sigHex,txid,outputIndex,createdAt,seatSettlePubkey,seatSigHex,sigValid) VALUES ('{X}','{OTHER}','{GAME}','{pot}',0,{RECOVERY},'3045ab','{}',0,{made},'{K}','00',1);", "d4".repeat(32)));
}

/// An explorer's copy of `raw` in the belt's store (`owed_spender_bytes`), as the belt's find writes it.
fn explorer_copy(db: &Db, h: &Hand) {
    let output = |vout, key| low_app_layer::owed::SpenderOutput {
        vout,
        pkh_hex: Some(pkh(key)),
        sats: 19_800,
        spent: None,
        pot_lock: false,
    };
    let bytes =
        StoredSpenderBytes::from_parts(&[(h.pot.clone(), 0)], &[output(0, K), output(1, K2)]);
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
    assert_eq!(r["facts"]["payPkh"], pkh(K), "{r}");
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

/// (e) One meaning of "held": the claim cannot use an explorer's copy, so a row still waiting for the index's bytes
/// keeps a dated look beside one, for a seat with a verified party row and for one bound by its verified hop marker
/// alone. RED on the base: no date for either.
#[tokio::test]
async fn owed1282_e_a_row_waiting_for_bytes_has_a_dated_look() {
    for party in [true, false] {
        let db = Db::new();
        let h = seed(&db, true);
        if party {
            file_party(&db, &h.pot);
        }
        explorer_copy(&db, &h);
        assert_waits_for_bytes(&pot_row(&db, &h.pot).await, &h.refund);
        assert_eq!(
            due(&db, &h.pot),
            Some(NOW as i64 + 300_000),
            "a dated look (verified party row: {party})"
        );
    }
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
        assert!(
            plan.iter()
                .any(|l| l.contains("idx_potrefund_pot (potTxid=? AND potVout=?)")),
            "{plan:?}"
        );
    }
}
