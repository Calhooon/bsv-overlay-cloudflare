//! OWED-1289 (bsv-low #1289): the chain marker's rule names a marker-bound seat's home from the POT'S OWN LOCK. Every
//! exit of the covenant (winner A, winner B, tie, refund) pays the pot's committed pay home (`payPkhA`, `payPkhB`),
//! which the client derives apart from the settle key, so the home of the seat whose committed settle key is the
//! marker's is that seat's committed pay hash, never hash160 of the settle key. Every pin runs over the overlay's
//! migrations on real SQLite, through the shipped drain and the shipped read.
#[allow(dead_code)]
#[path = "support/owed_db.rs"]
mod owed_db;
use bsv_rs::primitives::hash::{hash160, sha256d};
use bsv_rs::script::LockingScript;
use bsv_rs::transaction::{Beef, Transaction as Tx, TransactionInput, TransactionOutput};
use owed_db::*;
use serde_json::{json, Value};

const X: &str = "02aa00000000000000000000000000000000000000000000000000000000001289";
const OTHER: &str = "03bb00000000000000000000000000000000000000000000000000000000001289";
/// X's seat settle key K, the opponent's, and a key no pot commits.
const K: &str = "021111111111111111111111111111111111111111111111111111111111111111";
const K2: &str = "032222222222222222222222222222222222222222222222222222222222222222";
const K3: &str = "023333333333333333333333333333333333333333333333333333333333333333";
const GAME: &str = "1289000000000000000000000000000000000000000000000000000000000001";
const RECOVERY: u64 = 899_000;
/// The committed pay homes and the rake's, none the hash of a settle key.
const HOME_A: &str = "c76a187c000000000000000000000000000000a1";
const HOME_B: &str = "77585b61000000000000000000000000000000b2";
const RAKE: &str = "721b33f4000000000000000000000000000000c3";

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

/// What the pot's row commits: the two settle keys and the two pay homes, or nothing decoded.
#[derive(Clone, Copy)]
struct Lock {
    pub_a: &'static str,
    pub_b: &'static str,
    decoded: bool,
}
const X_IS_A: Lock = Lock {
    pub_a: K,
    pub_b: K2,
    decoded: true,
};
const X_IS_B: Lock = Lock {
    pub_a: K2,
    pub_b: K,
    decoded: true,
};

struct Hand {
    hop: String,
    pot: String,
    spend: String,
}

/// The overlay's rows of one hand: X's hop (a P2PKH to hash160(K)) held spent by the JOIN, X's VERIFIED marker naming
/// K, the pot's covenant row as `lock` commits it (pay homes `HOME_A`, `HOME_B`), and the pot's spend paying `outs`
/// (sats, pkh), its bytes stored, the pointer recorded with the index's proof. No filing of X's.
fn seed(db: &Db, lock: Lock, outs: &[(u64, &str)]) -> Hand {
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
    let mut input = TransactionInput::new(join.id(), 0);
    input.source_transaction = Some(Box::new(join.clone()));
    spend.inputs.push(input);
    for (sats, home) in outs {
        spend.outputs.push(out(*sats, p2pkh(home)));
    }
    let beef = Beef::from_binary(&spend.to_beef(true).unwrap())
        .unwrap()
        .to_binary_atomic(&spend.id())
        .unwrap();
    let (hop, pot, sp) = (hop.id(), join.id(), spend.id());
    let made = (db.now.get() as i64 - 2 * HOUR) / 1000;
    db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES ('{hop}',0,1,'{pot}',1,{made},'p2pkh');"));
    db.exec(&format!("INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('{X}','{OTHER}','{GAME}',0,20000,'{K}','00','00',2,'{hop}',1,{made},1);"));
    if lock.decoded {
        db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,createdAt,lockKind,pubA,pubB,payPkhA,payPkhB,paramsDecoded,recoveryHeight,stakeA,stakeB,feeSats,potSats) VALUES ('{pot}',0,0,{made},'covenant','{}','{}','{HOME_A}','{HOME_B}',1,{RECOVERY},20000,20000,400,40000);", lock.pub_a, lock.pub_b));
    } else {
        db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,createdAt,lockKind,paramsDecoded,potSats) VALUES ('{pot}',0,0,{made},'covenant',0,40000);"));
    }
    db.conn
        .borrow()
        .execute(
            "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof, proof_verified) VALUES (?1, ?2, ?3, 0, 0)",
            rusqlite::params![sp, beef, (db.now.get() / 1000) as i64],
        )
        .unwrap();
    db.exec(&format!("UPDATE pot_records SET spent=1,spendingTxid='{sp}',spentConfirmed=1,spentHeight=899500 WHERE txid='{pot}' AND outputIndex=0;"));
    Hand {
        hop,
        pot,
        spend: sp,
    }
}

fn rows_of<'a>(body: &'a Value, outpoint: &str) -> Vec<&'a Value> {
    body["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["outpoint"] == outpoint)
        .collect()
}

async fn judged(db: &Db, who: &str, tip: u64) -> Value {
    drain_all(db).await;
    served(db, who, Some(tip)).await
}

/// The one row of the pot, asserted the rule's payout: `sats` at `home`, the spend's output `vout`.
fn assert_payout(body: &Value, pot: &str, spend: &str, home: &str, sats: u64, vout: u64) {
    let rows = rows_of(body, &format!("{pot}:0"));
    assert_eq!(rows.len(), 1, "one row for the pot: {body}");
    let r = rows[0];
    assert_eq!(r["family"], "payout", "{r}");
    assert_eq!(r["facts"]["claim"], "internalize", "{r}");
    assert_eq!(r["facts"]["claimable"], true, "{r}");
    assert_eq!(r["facts"]["source"], "chain-marker", "{r}");
    assert_eq!(r["facts"]["payPkhSource"], "chain-marker", "{r}");
    assert_eq!(r["facts"]["payPkh"], home, "{r}");
    assert_eq!(r["facts"]["payTxid"], spend, "{r}");
    assert_eq!(r["facts"]["settleTxid"], spend, "{r}");
    assert_eq!(r["facts"]["payVout"], vout, "{r}");
    assert_eq!(r["sats"], sats, "{r}");
}

/// No row anywhere in the body is the rule's payout or a press on the pot.
fn assert_no_claim(body: &Value, pot: &str) {
    for r in rows_of(body, &format!("{pot}:0")) {
        assert_ne!(r["family"], "payout", "{r}");
        assert_ne!(r["facts"]["claimable"], true, "{r}");
        assert_ne!(r["facts"]["claim"], "internalize", "{r}");
    }
    for r in body["rows"].as_array().unwrap() {
        assert_ne!(r["facts"]["payPkhSource"], "chain-marker", "{r}");
    }
}

/// One exit: (its name, the lock, the spend's outputs, X's home, X's sats, X's output).
type Exit = (
    &'static str,
    Lock,
    Vec<(u64, &'static str)>,
    &'static str,
    u64,
    u64,
);
/// What a seat is paid: (sats, the spend's output), or nothing.
type Paid = Option<(u64, u64)>;

/// (a) Each exit of the covenant pays the committed home of the marker's seat: the rule's `payout`, keyed on the pot's
/// outpoint, `payPkh` the committed hash. RED before the mend: the rule looked for hash160(K) and claimed nothing.
#[tokio::test]
async fn owed1289_a_each_exit_paying_the_committed_home_is_the_seats_payout() {
    let cases: [Exit; 5] = [
        (
            "winner A",
            X_IS_A,
            vec![(400, RAKE), (39_200, HOME_A)],
            HOME_A,
            39_200,
            1,
        ),
        (
            "winner B",
            X_IS_B,
            vec![(400, RAKE), (39_200, HOME_B)],
            HOME_B,
            39_200,
            1,
        ),
        (
            "tie, seat A",
            X_IS_A,
            vec![(400, RAKE), (19_600, HOME_A), (19_600, HOME_B)],
            HOME_A,
            19_600,
            1,
        ),
        (
            "tie, seat B",
            X_IS_B,
            vec![(400, RAKE), (19_600, HOME_A), (19_600, HOME_B)],
            HOME_B,
            19_600,
            2,
        ),
        (
            "refund",
            X_IS_A,
            vec![(19_800, HOME_A), (19_800, HOME_B)],
            HOME_A,
            19_800,
            0,
        ),
    ];
    for (exit, lock, outs, home, sats, vout) in cases {
        let db = Db::new();
        let h = seed(&db, lock, &outs);
        let body = judged(&db, X, 900_000).await;
        println!("{exit}");
        assert_payout(&body, &h.pot, &h.spend, home, sats, vout);
        assert!(
            rows_of(&body, &format!("{}:0", h.hop)).is_empty(),
            "{exit}: {body}"
        );
    }
}

/// (b) hash160 of the settle key is no home: a spend paying it ALONE claims nothing (the old rule's claim, gone on
/// purpose: RED before the mend), and a spend paying only the OTHER seat's committed home claims nothing for this
/// seat (a lost hand).
#[tokio::test]
async fn owed1289_b_the_settle_keys_hash_and_the_other_seats_home_claim_nothing() {
    let db = Db::new();
    let own_hash = pkh(K);
    let h = seed(&db, X_IS_A, &[(400, RAKE), (39_200, own_hash.as_str())]);
    assert_no_claim(&judged(&db, X, 900_000).await, &h.pot);

    let db = Db::new();
    let h = seed(&db, X_IS_A, &[(400, RAKE), (39_200, HOME_B)]);
    assert_no_claim(&judged(&db, X, 900_000).await, &h.pot);
}

/// X's served rows of each case of (c), in case order.
async fn no_home_rows() -> Value {
    let cases: [(&str, Lock); 3] = [
        (
            "the key committed on both seats",
            Lock {
                pub_a: K,
                pub_b: K,
                decoded: true,
            },
        ),
        (
            "the key committed on neither seat",
            Lock {
                pub_a: K3,
                pub_b: K2,
                decoded: true,
            },
        ),
        (
            "the params not decoded",
            Lock {
                pub_a: K,
                pub_b: K2,
                decoded: false,
            },
        ),
    ];
    let mut out = serde_json::Map::new();
    for (name, lock) in cases {
        let db = Db::new();
        let h = seed(&db, lock, &[(19_800, HOME_A), (19_800, HOME_B)]);
        let body = judged(&db, X, 900_000).await;
        assert_no_claim(&body, &h.pot);
        out.insert(name.to_string(), body["rows"].clone());
    }
    Value::Object(out)
}

/// (c) No seat to name, no home: the key committed on both seats, on neither, or the params not decoded. No claim,
/// and the rows served are byte for byte the ones served BEFORE the mend: `fixtures/owed_1289_no_home_rows.json` was
/// written by this test at fbf0609e, the head before the mend (`OWED_1289_FREEZE=1`), and is never rewritten.
#[tokio::test]
async fn owed1289_c_no_seat_to_name_is_no_claim_and_the_row_before_the_mend() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/owed_1289_no_home_rows.json"
    );
    let rows = no_home_rows().await;
    if std::env::var("OWED_1289_FREEZE").is_ok() {
        std::fs::write(path, serde_json::to_string_pretty(&rows).unwrap() + "\n").unwrap();
    }
    let frozen: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(
        serde_json::to_string(&rows).unwrap(),
        serde_json::to_string(&frozen).unwrap(),
        "the rows served with no home to name are the ones before the mend"
    );
    assert_eq!(rows.as_object().unwrap().len(), 3);
}

fn txid_of(raw: &[u8]) -> String {
    let mut id = sha256d(raw);
    id.reverse();
    hex::encode(id)
}

/// (d) THE REAL BYTES (the diagnosis's section 1): four mainnet pots and the transaction that spent each, a win, a
/// tie and two refunds. Each raw hashes to its txid here; the pot's lock is decoded by the overlay's own decoder; a
/// seat bound by nothing but its verified marker (seated on the JOIN's input at its seat's position: the hops' own
/// bytes are not in the fixture, and the rule reads none of them) is given exactly what the covenant's lock names:
/// the output at its committed pay home. In every game the committed home is the hash of neither settle key.
/// RED before the mend: no claim in any game.
#[tokio::test]
async fn owed1289_d_the_four_real_spends_pay_the_seat_the_lock_names() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/payhome_1289.json")).unwrap();
    // (the exit, seat A's (sats, vout), seat B's)
    let expect: [(&str, Paid, Paid); 4] = [
        ("winner-b", None, Some((39_200, 1))),
        ("tie", Some((19_600, 1)), Some((19_600, 2))),
        ("refund", Some((19_800, 0)), Some((19_800, 1))),
        ("refund", Some((19_800, 0)), Some((19_800, 1))),
    ];
    let games = fixture["games"].as_array().unwrap();
    assert_eq!(games.len(), 4);
    for (g, (exit, a, b)) in games.iter().zip(expect) {
        assert_eq!(g["exit"], exit);
        let pot_raw = hex::decode(g["potRawHex"].as_str().unwrap()).unwrap();
        let spend_raw = hex::decode(g["spendRawHex"].as_str().unwrap()).unwrap();
        let (pot, sp) = (txid_of(&pot_raw), txid_of(&spend_raw));
        assert_eq!(g["potTxid"], pot, "the pot's raw hashes to its txid");
        assert_eq!(g["spendTxid"], sp, "the spend's raw hashes to its txid");
        let join = Tx::from_binary(&pot_raw).unwrap();
        let spend = Tx::from_binary(&spend_raw).unwrap();
        assert_eq!(spend.inputs.len(), 1);
        assert_eq!(spend.inputs[0].source_txid.as_deref(), Some(pot.as_str()));
        assert_eq!(spend.inputs[0].source_output_index, 0);
        let lock = join.outputs[0].locking_script.to_binary();
        let p = overlay_discovery::pot::covenant::extract_covenant_params(&lock)
            .expect("the frozen covenant template");
        let (pub_a, pub_b) = (hex::encode(p.pub_a), hex::encode(p.pub_b));
        let (home_a, home_b) = (hex::encode(p.pay_pkh_a), hex::encode(p.pay_pkh_b));
        for (key, home) in [(&pub_a, &home_a), (&pub_b, &home_b)] {
            assert_ne!(&pkh(key), home, "the pay home is not the settle key's hash");
            assert_ne!(pkh(&pub_a), *home);
            assert_ne!(pkh(&pub_b), *home);
        }
        assert_eq!(join.inputs.len(), 2, "one hop a seat");
        for (seat, key, home, want) in [(0usize, &pub_a, &home_a, a), (1, &pub_b, &home_b, b)] {
            let db = Db::new();
            let hop = join.inputs[seat].source_txid.clone().unwrap();
            let hop_vout = join.inputs[seat].source_output_index;
            let made = (db.now.get() as i64 - 2 * HOUR) / 1000;
            db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES ('{hop}',{hop_vout},1,'{pot}',1,{made},'p2pkh');"));
            db.exec(&format!("INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('{X}','{OTHER}','{GAME}',{hop_vout},20000,'{key}','00','00',2,'{hop}',1,{made},1);"));
            db.exec(&format!("INSERT INTO pot_records(txid,outputIndex,spent,createdAt,lockKind,pubA,pubB,payPkhA,payPkhB,paramsDecoded,recoveryHeight,stakeA,stakeB,feeSats,potSats) VALUES ('{pot}',0,0,{made},'covenant','{pub_a}','{pub_b}','{home_a}','{home_b}',1,{},{},{},{},{});", p.recovery_height, p.stake_a, p.stake_b, p.fee_sats, join.outputs[0].satoshis.unwrap()));
            let mut beef = Beef::new();
            beef.merge_raw_tx(spend_raw.clone(), None);
            db.conn
                .borrow()
                .execute(
                    "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof, proof_verified) VALUES (?1, ?2, ?3, 0, 0)",
                    rusqlite::params![sp, beef.to_binary_atomic(&sp).unwrap(), made],
                )
                .unwrap();
            db.exec(&format!("UPDATE pot_records SET spent=1,spendingTxid='{sp}',spentConfirmed=1,spentHeight={} WHERE txid='{pot}' AND outputIndex=0;", p.recovery_height + 1));
            let body = judged(&db, X, p.recovery_height + 10).await;
            println!("{exit} {} seat {}", &pot[..8], ["A", "B"][seat]);
            match want {
                Some((sats, vout)) => {
                    assert_payout(&body, &pot, &sp, home, sats, vout);
                    assert_eq!(
                        spend.outputs[vout as usize].satoshis,
                        Some(sats),
                        "the row's sats are the spend's own output"
                    );
                }
                None => assert_no_claim(&body, &pot),
            }
        }
    }
}

/// How many rows X's stored list holds on the pot's outpoint.
fn stored_on(db: &Db, pot: &str) -> i64 {
    db.int(&format!(
        "SELECT COUNT(*) FROM owed_rows WHERE identity='{X}' AND outpoint='{pot}:0'"
    ))
}

/// (f) NO SECOND ROW. A seat WITH a link (its hop an index row spent by the pot) or WITH a filing (its verified party
/// row), at the moment the spend is recorded and no verdict exists: the rule's row is keyed on the pot's outpoint;
/// when the verdict is latched the results road's concluded row is served under the SAME key, one row, and it wins
/// (`payPkhSource: committed-home`, never the rule's), naming the same home, sats and paying transaction.
#[tokio::test]
async fn owed1289_f_the_rules_row_and_the_concluded_row_are_one_row() {
    for filed in [false, true] {
        let db = Db::new();
        let h = seed(&db, X_IS_A, &[(19_800, HOME_A), (19_800, HOME_B)]);
        // the lock's other two params, so the results road reads the whole commitment and names its seat
        db.exec(&format!(
            "UPDATE pot_records SET pubTower='02{}',rakePkh='{RAKE}' WHERE txid='{}' AND outputIndex=0;",
            "44".repeat(32),
            h.pot
        ));
        if filed {
            let made = (db.now.get() as i64 - HOUR) / 1000;
            db.exec(&format!("INSERT INTO potparty_records(identity,opponentIdentity,gameId,potTxid,potVout,recoveryHeight,sigHex,txid,outputIndex,createdAt,seatSettlePubkey,seatSigHex,sigValid) VALUES ('{X}','{OTHER}','{GAME}','{pot}',0,{RECOVERY},'3045ab','{}',0,{made},'{K}','00',1);", "d4".repeat(32), pot = h.pot));
        }
        let before = judged(&db, X, 900_000).await;
        assert_payout(&before, &h.pot, &h.spend, HOME_A, 19_800, 0);
        assert_eq!(stored_on(&db, &h.pot), 1, "filed {filed}");

        // the overlay's latch: the verdict group, the spender's facts and its two payouts
        db.exec(&format!("UPDATE pot_records SET verdict='refund',verdictTxid='{sp}',spenderFactsTxid='{sp}',spenderSizeBytes=119,spenderFeeSats=400,spenderPayASats=19800,spenderPayBSats=19800 WHERE txid='{pot}' AND outputIndex=0;", sp = h.spend, pot = h.pot));
        let after = judged(&db, X, 900_000).await;
        let rows = rows_of(&after, &format!("{}:0", h.pot));
        assert_eq!(
            rows.len(),
            1,
            "filed {filed}: one row for one money: {after}"
        );
        assert_eq!(stored_on(&db, &h.pot), 1, "filed {filed}");
        let r = rows[0];
        assert_eq!(r["family"], "payout", "{r}");
        assert_eq!(r["facts"]["claimable"], true, "{r}");
        assert_ne!(r["facts"]["source"], "chain-marker", "{r}");
        assert_eq!(r["facts"]["payPkhSource"], "committed-home", "{r}");
        assert_eq!(r["facts"]["payPkh"], HOME_A, "{r}");
        assert_eq!(r["facts"]["payTxid"], json!(h.spend), "{r}");
        assert_eq!(r["sats"], 19_800, "{r}");
        assert_eq!(r["outpoint"], before["rows"][0]["outpoint"], "{r}");
    }
}
