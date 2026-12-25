//! SEAT-MARK-1282 (bsv-low #1282): a write of a pot's row tells EVERY seat the judge can bind to it. A seat bound to
//! a pot only by its VERIFIED hop marker and the #837 belt (no filing, no link, its hop no index row) was named by no
//! mark of the pot's row: `pot_subjects` names the filed parties, the linked markers and the markers of hops the index
//! HOLDS spent by the pot. So the bytes step's write of the pot's row (OWED-1282) and the spend pointer's writes left
//! that seat's stored row as it stood. Every pin runs the overlay's own statements over its migrations on real
//! SQLite, then the shipped drain and the shipped read.
#[allow(dead_code)]
#[path = "support/owed_db.rs"]
mod owed_db;
use bsv_overlay_cloudflare::d1_discovery as discovery;
use bsv_rs::primitives::hash::hash160;
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, Transaction as Tx, TransactionInput, TransactionOutput};
use owed_db::*;
use rusqlite::types::Value as Sql;
use serde_json::Value;

const X: &str = "02aa00000000000000000000000000000000000000000000000000000000001282";
const OTHER: &str = "03bb00000000000000000000000000000000000000000000000000000000001282";
/// X's seat settle key K and the opponent's.
const K: &str = "021111111111111111111111111111111111111111111111111111111111111111";
const K2: &str = "032222222222222222222222222222222222222222222222222222222222222222";
/// A pay home that is the hash of no settle key (the client derives the pay home apart from the settle key).
const ELSEWHERE: &str = "0e93518000000000000000000000000000000000";
/// The opponent's committed pay home, likewise the hash of no settle key (bsv-low #1289).
const HOME_B: &str = "77585b61000000000000000000000000000000b2";
const GAME: &str = "1282000000000000000000000000000000000000000000000000000000000001";
const RECOVERY: u64 = 899_000;
const TRIGGER: &str = "owed_dirty_pot_records_update_bound_seats";

fn pkh(key: &str) -> String {
    hex::encode(hash160(&hex::decode(key).unwrap()))
}
fn p2pkh(pkh_hex: &str) -> LockingScript {
    let mut lock = vec![0x76, 0xa9, 0x14];
    lock.extend_from_slice(&hex::decode(pkh_hex).unwrap());
    lock.extend_from_slice(&[0x88, 0xac]);
    LockingScript::from_binary(&lock).unwrap()
}
fn out(sats: u64, lock: LockingScript) -> TransactionOutput {
    TransactionOutput {
        satoshis: Some(sats),
        locking_script: lock,
        change: false,
    }
}

struct Hand {
    hop: String,
    pot: String,
    spend: String,
    /// The spend's bytes as the bytes step stores them: an atomic BEEF of the one raw transaction, no merkle path.
    spend_beef: Vec<u8>,
    size: i64,
}

/// The overlay's rows of one hand whose seat X is bound by the belt alone: X's VERIFIED hop marker (its hop at
/// `hop:0`, a P2PKH to hash160(K)), the pot's covenant row committing K and K2, and the JOIN's stored bytes, which
/// spend the hop. NO index row for X's hop, no potparty, potrefund or result row of X's, no link. The pot's spend
/// pays `my_home` 19,800 and the opponent 19,800.
fn seed(db: &Db, my_home: &str) -> Hand {
    let mut hop = Tx::new();
    hop.add_input(TransactionInput::new("41".repeat(32), 0))
        .unwrap();
    hop.add_output(out(20_000, p2pkh(&pkh(K)))).unwrap();
    let mut join = Tx::new();
    let mut input = TransactionInput::new(hop.id(), 0);
    input.source_transaction = Some(Box::new(hop.clone()));
    join.inputs.push(input);
    join.outputs
        .push(out(40_000, LockingScript::from_binary(&[0x51]).unwrap()));
    let mut spend = Tx::new();
    spend.inputs.push(TransactionInput::new(join.id(), 0));
    spend.outputs.push(out(19_800, p2pkh(my_home)));
    spend.outputs.push(out(19_800, p2pkh(HOME_B)));
    let (hop_txid, pot, sp) = (hop.id(), join.id(), spend.id());
    let made = (db.now.get() as i64 - 2 * HOUR) / 1000;
    db.exec(&format!("INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('{X}','{OTHER}','{GAME}',0,20000,'{K}','00','00',2,'{hop_txid}',1,{made},1);"));
    db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,createdAt,lockKind,pubA,pubB,payPkhA,payPkhB,paramsDecoded,recoveryHeight,stakeA,stakeB,feeSats,potSats) VALUES ('{pot}',0,0,{made},'covenant','{K}','{K2}','{my_home}','{b}',1,{RECOVERY},20000,20000,400,40000);", b = HOME_B));
    let join_beef = Beef::from_binary(&join.to_beef(true).unwrap())
        .unwrap()
        .to_binary_atomic(&pot)
        .unwrap();
    db.conn
        .borrow()
        .execute(
            "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof, proof_verified) VALUES (?1, ?2, ?3, 0, 0)",
            rusqlite::params![pot, join_beef, made],
        )
        .unwrap();
    assert_eq!(
        db.int(&format!(
            "SELECT COUNT(*) FROM pot_hop_seats WHERE potTxid='{pot}'"
        )),
        1,
        "the derivation seats X's marker under the pot"
    );
    assert_eq!(
        db.int(
            "SELECT (SELECT COUNT(*) FROM hop_pot_links) + (SELECT COUNT(*) FROM potparty_records)"
        ),
        0,
        "no link and no filing"
    );
    let raw = spend.to_binary();
    let mut beef = Beef::new();
    beef.merge_raw_tx(raw.clone(), None);
    Hand {
        hop: hop_txid,
        pot,
        spend_beef: beef.to_binary_atomic(&sp).unwrap(),
        size: raw.len() as i64,
        spend: sp,
    }
}

/// One production statement (some answer `RETURNING` rows); the rows it changed.
fn run(db: &Db, sql: &str, binds: Vec<Sql>) -> usize {
    let conn = db.conn.borrow();
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows = stmt.query(rusqlite::params_from_iter(binds)).unwrap();
    while rows.next().unwrap().is_some() {}
    drop(rows);
    drop(stmt);
    conn.changes() as usize
}
fn text(s: &str) -> Sql {
    Sql::Text(s.to_string())
}

/// The index's pointer write, unconfirmed (the production statement).
fn point(db: &Db, h: &Hand) {
    let n = run(
        db,
        discovery::mark_spent_sql(false, false),
        vec![
            text(&h.spend),
            text(&h.spend),
            Sql::Null,
            Sql::Null,
            text(&h.pot),
            Sql::Integer(0),
        ],
    );
    assert_eq!(n, 1, "the pointer is written");
}
/// The confirmation chase's latch (the production statement).
fn confirm(db: &Db, h: &Hand) {
    let n = run(
        db,
        discovery::confirm_spend_cas_sql(),
        vec![
            Sql::Integer(899_500),
            text(&h.pot),
            Sql::Integer(0),
            text(&h.spend),
        ],
    );
    assert_eq!(n, 1, "the pointer is live: confirmed");
}
/// The bytes step's first write: the spender's bytes under the SPENDER's txid.
fn store_bytes(db: &Db, h: &Hand) {
    db.conn
        .borrow()
        .execute(
            "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof, proof_verified) VALUES (?1, ?2, 1, 0, 0)",
            rusqlite::params![h.spend, h.spend_beef],
        )
        .unwrap();
}
/// The bytes step's write of the pot's own row where it writes no verdict: the spender's facts under the pointer.
fn write_facts(db: &Db, h: &Hand) {
    let n = run(
        db,
        discovery::spender_facts_cas_sql(),
        vec![
            text(&h.spend),
            Sql::Integer(h.size),
            Sql::Integer(h.size),
            text(&h.spend),
            Sql::Null,
            Sql::Null,
            text(&h.spend),
            text(&h.pot),
            Sql::Integer(0),
            text(&h.spend),
        ],
    );
    assert_eq!(n, 1, "the pointer is live: the facts are written");
}
/// The bytes step's write of the pot's own row where the bytes classify: the verdict group under the pointer.
fn write_verdict(db: &Db, h: &Hand) {
    let n = run(
        db,
        discovery::verdict_cas_sql(),
        vec![
            text("refund"),
            text(&h.spend),
            text("unresolved"),
            text(&h.pot),
            Sql::Integer(0),
            text(&h.spend),
        ],
    );
    assert_eq!(n, 1, "the pointer is live: the verdict is written");
}

/// X's marks: (source, sourceKey, downgrade).
fn marks_of(db: &Db) -> Vec<(String, String, i64)> {
    let conn = db.conn.borrow();
    let mut q = conn
        .prepare("SELECT source, sourceKey, downgrade FROM owed_dirty WHERE identity=?1 AND gameId=?2 ORDER BY 1, 2")
        .unwrap();
    let rows = q
        .query_map([X, GAME], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    rows.map(Result::unwrap).collect()
}
fn pot_mark(h: &Hand, class: i64) -> Vec<(String, String, i64)> {
    vec![("pot".to_string(), format!("{}:0", h.pot), class)]
}

async fn judged(db: &Db) -> Value {
    drain_all(db).await;
    served(db, X, Some(900_000)).await
}
fn rows_of<'a>(body: &'a Value, outpoint: &str) -> Vec<&'a Value> {
    body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["outpoint"] == outpoint)
        .collect()
}
/// The stored row before the bytes: keyed on the POT, no press, no sats, "the index does not hold its bytes yet".
fn assert_waits_for_bytes(body: &Value, h: &Hand) {
    let rows = rows_of(body, &format!("{}:0", h.pot));
    assert_eq!(rows.len(), 1, "{body}");
    assert_eq!(
        rows[0]["reason"],
        low_app_layer::owed::CHAIN_MARKER_BYTES_PENDING_REASON,
        "{body}"
    );
    assert_eq!(rows[0]["facts"]["claimable"], false, "{body}");
    assert!(rows_of(body, &format!("{}:0", h.hop)).is_empty(), "{body}");
}
/// A fresh judgement of X's game, written by the judge itself (no mark read): what the stored rows must equal.
async fn fresh(db: &Db) -> Vec<(String, String, String)> {
    low_app_layer::owed_judge::judge_subjects(db, X, &[GAME.to_string()], "d1")
        .await
        .unwrap();
    stored(db)
}
/// X's stored rows without their clock: (outpoint, family, the judgement's reason and press).
fn stored(db: &Db) -> Vec<(String, String, String)> {
    let conn = db.conn.borrow();
    let mut q = conn
        .prepare("SELECT outpoint, family, COALESCE(reason,'') || '|' || COALESCE(json_extract(facts,'$.claim'),'') || '|' || COALESCE(json_extract(facts,'$.claimable'),'') || '|' || COALESCE(sats,'') FROM owed_rows WHERE identity=?1 ORDER BY 1")
        .unwrap();
    let rows = q
        .query_map([X], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap();
    rows.map(Result::unwrap).collect()
}

/// (a) THE BYTES STEP, the diagnosis's game (COMPARE-1225 section 2): a confirmed pot spend whose bytes the index
/// lacks; X is bound by the belt alone and its hop is no index row; the spend pays the pot's COMMITTED pay homes,
/// which are the hash of no settle key. Before the bytes X's stored row is the pot-keyed "waiting for bytes" row. The
/// bytes step stores the bytes (which marks nobody) and writes the spender's facts on the pot's row: X's (identity,
/// game) is marked under the pot's pair, plain, and after the drain X's stored rows are the fresh judgement's: the
/// seat's payout at its committed home (bsv-low #1289; before that mend the judge named hash160 of the settle key
/// as the home and this seat was left the hop-keyed "joined, not linked" row).
/// RED at 3755ecf2: no mark ("the seat bound by the belt alone is told"), the stored row stays the waiting row.
#[tokio::test]
async fn seat_mark_1282_a_the_bytes_step_tells_the_seat_bound_by_the_belt_alone() {
    let db = Db::new();
    let h = seed(&db, ELSEWHERE);
    point(&db, &h);
    confirm(&db, &h);
    assert_waits_for_bytes(&judged(&db).await, &h);
    assert_eq!(db.int("SELECT COUNT(*) FROM owed_dirty"), 0);

    store_bytes(&db, &h);
    assert_eq!(
        db.int("SELECT COUNT(*) FROM owed_dirty"),
        0,
        "the bytes' own write tells no seat"
    );
    write_facts(&db, &h);
    assert_eq!(
        marks_of(&db),
        pot_mark(&h, 0),
        "the seat bound by the belt alone is told, under the pot's pair, plain"
    );

    let body = judged(&db).await;
    let rows = rows_of(&body, &format!("{}:0", h.pot));
    assert_eq!(rows.len(), 1, "the waiting row is the payout: {body}");
    assert_eq!(rows[0]["family"], "payout", "{body}");
    assert_eq!(rows[0]["sats"], 19_800, "{body}");
    assert_eq!(rows[0]["facts"]["claimable"], true, "{body}");
    assert_eq!(rows[0]["facts"]["source"], "chain-marker", "{body}");
    assert_eq!(rows[0]["facts"]["payPkh"], ELSEWHERE, "{body}");
    assert_eq!(rows[0]["facts"]["settleTxid"], h.spend, "{body}");
    assert!(
        rows_of(&body, &format!("{}:0", h.hop)).is_empty(),
        "one row for one money: {body}"
    );
    let after = stored(&db);
    assert_eq!(
        after,
        fresh(&db).await,
        "the stored rows are the fresh judgement's"
    );
}

/// (a2) THE BYTES STEP where the bytes classify (the verdict group written) and the spend PAYS the seat's home: the
/// mark is what turns the waiting row into the seat's Collect. RED at 3755ecf2: no mark, the waiting row stands.
#[tokio::test]
async fn seat_mark_1282_a2_the_verdict_write_gives_the_belt_bound_seat_its_payout() {
    let db = Db::new();
    let h = seed(&db, ELSEWHERE);
    point(&db, &h);
    confirm(&db, &h);
    assert_waits_for_bytes(&judged(&db).await, &h);

    store_bytes(&db, &h);
    write_verdict(&db, &h);
    assert_eq!(
        marks_of(&db),
        pot_mark(&h, 0),
        "the seat bound by the belt alone is told, under the pot's pair, plain"
    );

    let body = judged(&db).await;
    let rows = rows_of(&body, &format!("{}:0", h.pot));
    assert_eq!(rows.len(), 1, "{body}");
    assert_eq!(rows[0]["family"], "payout", "{body}");
    assert_eq!(rows[0]["sats"], 19_800, "{body}");
    assert_eq!(rows[0]["facts"]["claimable"], true, "{body}");
    assert_eq!(rows[0]["facts"]["source"], "chain-marker", "{body}");
    assert_eq!(rows[0]["facts"]["settleTxid"], h.spend, "{body}");
    let after = stored(&db);
    assert_eq!(
        after,
        fresh(&db).await,
        "the stored rows are the fresh judgement's"
    );
}

/// (c) THE POINTER FAMILY: the pot's spend pointer recorded, confirmed and demoted tells the same seat, each a
/// DOWNGRADE (the class `owed_dirty_pot_records_update` gives the pot's other subjects for a spend column changed),
/// and the stored rows follow the fresh judgement at each step. RED at 3755ecf2: no mark at any of the three writes.
#[tokio::test]
async fn seat_mark_1282_c_the_spend_pointer_tells_the_seat_bound_by_the_belt_alone() {
    let db = Db::new();
    let h = seed(&db, ELSEWHERE);
    store_bytes(&db, &h);
    let before = judged(&db).await;
    assert!(
        rows_of(&before, &format!("{}:0", h.pot))
            .iter()
            .all(|r| r["family"] != "payout"),
        "an unspent pot pays nobody: {before}"
    );
    assert_eq!(db.int("SELECT COUNT(*) FROM owed_dirty"), 0);

    point(&db, &h);
    assert_eq!(marks_of(&db), pot_mark(&h, 1), "the pointer recorded");
    drain_all(&db).await;
    let after = stored(&db);
    assert_eq!(after, fresh(&db).await, "recorded: the fresh judgement's");

    confirm(&db, &h);
    assert_eq!(marks_of(&db), pot_mark(&h, 1), "the pointer confirmed");
    let body = judged(&db).await;
    let rows = rows_of(&body, &format!("{}:0", h.pot));
    assert_eq!(rows.len(), 1, "{body}");
    assert_eq!(rows[0]["family"], "payout", "{body}");
    assert_eq!(rows[0]["facts"]["claimable"], true, "{body}");
    let after = stored(&db);
    assert_eq!(after, fresh(&db).await, "confirmed: the fresh judgement's");

    let n = run(
        &db,
        discovery::demote_confirmed_cas_sql(),
        vec![text(&h.pot), Sql::Integer(0), text(&h.spend)],
    );
    assert_eq!(n, 1, "the reorg's demotion");
    assert_eq!(marks_of(&db), pot_mark(&h, 1), "the confirmation released");
    let body = judged(&db).await;
    assert!(
        rows_of(&body, &format!("{}:0", h.pot))
            .iter()
            .all(|r| r["facts"]["claimable"] != true),
        "a demoted spend is no press: {body}"
    );
    let after = stored(&db);
    assert_eq!(after, fresh(&db).await, "demoted: the fresh judgement's");
}

/// One production write of the pot's row.
type Step<'a> = Box<dyn Fn(&Db) + 'a>;

/// Every mark in the table, generation included: (generation, identity, gameId, source, sourceKey, downgrade).
fn all_marks(db: &Db) -> Vec<(i64, String, String, String, String, i64)> {
    let conn = db.conn.borrow();
    let mut q = conn
        .prepare("SELECT generation, identity, gameId, source, sourceKey, downgrade FROM owed_dirty ORDER BY 1")
        .unwrap();
    let rows = q
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .unwrap();
    rows.map(Result::unwrap).collect()
}

/// (d) UNCHANGED for every subject `pot_subjects` already names. The ordinary hand (both hops index rows spent by the
/// pot, a filed party, an unverified marker under a committed key) driven through the pot's production writes on two
/// databases, one with the new trigger and one with it dropped: after every statement the whole mark table is equal,
/// generation by generation. A generation is taken by every attempted mark, so equal generations also say the new
/// trigger attempted NO mark: no new downgrade, no lost mark, no second write of a seat already told.
#[tokio::test]
async fn seat_mark_1282_d_the_marks_of_every_subject_already_named_are_unchanged() {
    let with = Db::new();
    let without = Db::new();
    without.exec(&format!("DROP TRIGGER {TRIGGER};"));
    let mut hand = None;
    for db in [&with, &without] {
        let h = seed(db, ELSEWHERE);
        let made = (db.now.get() as i64 - 2 * HOUR) / 1000;
        // X's hop an index row spent by the pot; the opponent's hop, marker and filed party; a planted marker
        db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES ('{}',0,1,'{}',1,{made},'p2pkh');", h.hop, h.pot));
        let hop2 = "b2".repeat(32);
        db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES ('{hop2}',0,1,'{}',1,{made},'p2pkh');", h.pot));
        db.exec(&format!("INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('{OTHER}','{X}','{GAME}',0,20000,'{K2}','00','00',2,'{hop2}',1,{made},1);"));
        db.exec(&format!("INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('stranger','{X}','planted',0,1,'{K}','00','00',2,'{}',1,{made},0);", "c3".repeat(32)));
        db.exec(&format!("INSERT INTO potparty_records(identity,opponentIdentity,gameId,potTxid,potVout,recoveryHeight,sigHex,txid,outputIndex,createdAt,sigValid,seatSettlePubkey) VALUES ('{OTHER}','{X}','{GAME}','{}',0,{RECOVERY},'00','{}',0,{made},1,'{K2}');", h.pot, "d4".repeat(32)));
        db.exec("DELETE FROM owed_dirty;");
        hand = Some(h);
    }
    let h = hand.unwrap();
    let steps: Vec<(&str, Step)> = vec![
        ("the pointer recorded", Box::new(|db| point(db, &h))),
        ("confirmed", Box::new(|db| confirm(db, &h))),
        ("the verdict group", Box::new(|db| write_verdict(db, &h))),
        ("the spender's facts", Box::new(|db| write_facts(db, &h))),
        (
            "the payouts measured",
            Box::new(|db| {
                run(
                    db,
                    discovery::spender_payouts_cas_sql(),
                    vec![
                        Sql::Integer(19_800),
                        Sql::Integer(19_800),
                        text(&h.pot),
                        Sql::Integer(0),
                        text(&h.spend),
                    ],
                );
            }),
        ),
        (
            "demoted",
            Box::new(|db| {
                run(
                    db,
                    discovery::demote_confirmed_cas_sql(),
                    vec![text(&h.pot), Sql::Integer(0), text(&h.spend)],
                );
            }),
        ),
        ("confirmed again", Box::new(|db| confirm(db, &h))),
    ];
    for (label, step) in &steps {
        step(&with);
        step(&without);
        let marks = all_marks(&with);
        assert!(
            marks.iter().any(|m| m.1 == X) && marks.iter().any(|m| m.1 == OTHER),
            "{label}: both seats are told as before: {marks:?}"
        );
        assert!(
            marks.iter().all(|m| m.1 != "stranger"),
            "{label}: an unverified marker under a committed key is never marked: {marks:?}"
        );
        assert_eq!(marks, all_marks(&without), "{label}");
    }
}

/// THE COST: the trigger's subjects are two seeks. The markers by the committed keys (`idx_hopparty_seat`), then each
/// marker's hop by `pot_records`' primary key: no scan of any table, and a hop's row (no committed keys) reads
/// nothing. The fleet's programs are the census's (`owed_triggers_sqlite`: 384 KiB, 4,096 VM steps, 8 scan steps).
#[test]
fn seat_mark_1282_the_trigger_reads_by_key() {
    let db = Db::new();
    let text_of = db
        .text(&format!(
            "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='{TRIGGER}'"
        ))
        .expect("the trigger exists");
    assert_eq!(
        text_of,
        bsv_overlay_cloudflare::derived_owed::write_time::POT_UPDATE_BOUND_SEATS.replacen(
            "IF NOT EXISTS ",
            "",
            1
        )
    );
    println!("{text_of}");
    let from = text_of.find("FROM (").unwrap() + "FROM (".len();
    let to = text_of.find(") s WHERE").unwrap();
    let subjects = text_of[from..to]
        .replace("NEW.pubA", "?1")
        .replace("NEW.pubB", "?2")
        .replace("NEW.txid", "?3")
        .replace("NEW.outputIndex", "?4");
    let plan = db.plan(
        &subjects,
        &[text(K), text(K2), text(&"ab".repeat(32)), Sql::Integer(0)],
    );
    println!("{plan:#?}");
    assert!(
        plan.iter()
            .any(|p| p.contains("SEARCH hp USING INDEX idx_hopparty_seat (seatSettlePubkey=?)")),
        "{plan:?}"
    );
    assert!(
        plan.iter().any(|p| p.contains(
            "SEARCH h USING INDEX sqlite_autoindex_pot_records_1 (txid=? AND outputIndex=?)"
        )),
        "{plan:?}"
    );
    assert!(plan.iter().all(|p| !p.contains("SCAN")), "{plan:?}");
    // a shipped trigger's text is never edited: the new one is appended after the last shipped statement
    let list = bsv_overlay_cloudflare::d1::OVERLAY_MIGRATIONS;
    assert_eq!(
        list.iter().position(|sql| sql.contains(TRIGGER)),
        Some(list.len() - 1)
    );
    assert!(list[list.len() - 1].starts_with(&format!(
        "CREATE TRIGGER IF NOT EXISTS {TRIGGER} AFTER UPDATE OF "
    )));
    // a hop's write (no committed keys) and a column the seat's judgement does not read attempt nothing
    let h = seed(&db, ELSEWHERE);
    db.exec("DELETE FROM owed_dirty;");
    let seq = || db.int("SELECT seq FROM sqlite_sequence WHERE name='owed_dirty'");
    let before = seq();
    db.exec(&format!(
        "UPDATE pot_records SET blockTime=1 WHERE txid='{}';",
        h.pot
    ));
    assert_eq!(seq(), before, "another column: no mark attempted");
}
