//! #893: every dirty mark belongs to the real source statement's transaction.
use async_trait::async_trait;
use bsv_overlay_cloudflare::{
    admit_fast::{self, ColumnInfo, ShadowDb},
    d1::{self, QVal, Query, OVERLAY_MIGRATIONS},
    d1_discovery as discovery,
};
use overlay_discovery::{
    hopparty::storage::HoppartyRecord, potparty::storage::PotpartyRecord,
    result::storage::ResultRecord,
};
use rusqlite::{params_from_iter, types::Value, Connection, OptionalExtension};
use std::cell::RefCell;

#[path = "support/d1_fleet.rs"]
mod d1_fleet;

const DISCOVERY: &str = include_str!("../../overlay-cloudflare/src/d1_discovery.rs");
type Mark = (String, String, String, String);
type Program = (String, String, i32, i32, i32);

fn database_now_ms(db: &Connection) -> i64 {
    db.query_row("SELECT strftime('%s','now') * 1000", [], |row| row.get(0)).unwrap()
}


fn value(v: &QVal) -> Value {
    match v {
        QVal::Null => Value::Null,
        QVal::Int(v) => Value::Integer(*v),
        QVal::Text(v) => Value::Text(v.clone()),
        QVal::Bool(v) => Value::Integer(i64::from(*v)),
        QVal::Blob(v) => Value::Blob(v.clone()),
        QVal::Float(v) => Value::Real(*v),
    }
}

/// Read an inline production literal without making a second copy of its SQL.
/// Rust's escaped newline removes the following indentation as well.
fn literal(source: &str, anchor: &str) -> String {
    let tail = &source[source.find(anchor).expect("production anchor") + anchor.len()..];
    let mut chars = tail[tail.find('"').expect("production literal") + 1..]
        .chars()
        .peekable();
    let mut out = String::new();
    while let Some(c) = chars.next() {
        match c {
            '"' => return out,
            '\\' => match chars.next().expect("escape") {
                '\n' => {
                    while chars.peek().is_some_and(|c| c.is_whitespace()) {
                        chars.next();
                    }
                }
                'n' => out.push('\n'),
                't' => out.push('\t'),
                c => out.push(c),
            },
            c => out.push(c),
        }
    }
    panic!("unterminated production literal")
}

fn sql_literal(source: &str, prefix: &str) -> String {
    let start = source.find(&format!("\"{prefix}")).expect("production SQL");
    literal(&source[start..], "")
}

fn discovery_bound(name: &str) -> usize {
    DISCOVERY
        .split_once(&format!("const {name}: usize = "))
        .unwrap()
        .1
        .split(';')
        .next()
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

fn marks(source: &str, key: &str, identities: &[&str]) -> Vec<Mark> {
    let mut out: Vec<_> = identities
        .iter()
        .map(|id| ((*id).into(), "game".into(), source.into(), key.into()))
        .collect();
    out.sort();
    out
}

struct Fixture {
    db: Connection,
    programs: RefCell<Vec<Program>>,
    seed_pending: bool,
}

impl Fixture {
    fn new(skip: Option<&str>) -> Self {
        let db = Connection::open_in_memory().unwrap();
        for sql in OVERLAY_MIGRATIONS {
            if skip.is_some_and(|name| {
                sql.starts_with(&format!("CREATE TRIGGER IF NOT EXISTS {name} "))
            }) {
                continue;
            }
            if let Err(e) = db.execute_batch(sql) {
                assert!(
                    d1::migration_error_is_benign(sql, &e.to_string()),
                    "{e}: {sql}"
                );
            }
        }
        Self {
            db,
            programs: RefCell::new(Vec::new()),
            seed_pending: false,
        }
    }

    fn execute(&self, sql: &str, binds: Vec<Value>) {
        let mut stmt = self
            .db
            .prepare(sql)
            .unwrap_or_else(|e| panic!("{e}: {sql}"));
        let mut rows = stmt.query(params_from_iter(binds)).unwrap();
        while rows
            .next()
            .unwrap_or_else(|e| panic!("{e}: {sql}"))
            .is_some()
        {}
    }

    fn query(&self, q: &Query) {
        self.execute(q.sql(), q.params().iter().map(value).collect());
    }

    fn got(&self) -> Vec<Mark> {
        self.db
            .prepare(
                "SELECT identity, gameId, source, sourceKey FROM owed_dirty ORDER BY 1, 2, 3, 4",
            )
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    fn clear(&self) {
        self.db.execute("DELETE FROM owed_dirty", []).unwrap();
    }

    fn seed_marks(&self, want: &[Mark]) -> i64 {
        if self.seed_pending {
            for (identity, game, source, key) in want {
                self.db.execute(
                    "INSERT INTO owed_dirty (identity,gameId,source,sourceKey,markedAtMs) VALUES (?1,?2,?3,?4,0)",
                    rusqlite::params![identity, game, source, key],
                ).unwrap();
            }
            self.db
                .query_row(
                    "SELECT COALESCE(MAX(generation),0) FROM owed_dirty",
                    [],
                    |r| r.get::<_, i64>(0),
                )
                .unwrap()
        } else {
            0
        }
    }

    fn check_marks(&self, label: &str, want: &[Mark], seen: i64) -> Result<(), String> {
        let got = self.got();
        if got != want {
            return Err(format!("{label}: dirty marks {got:?}, expected {want:?}"));
        }
        if self.seed_pending {
            let stale: i64 = self
                .db
                .query_row(
                    "SELECT COUNT(*) FROM owed_dirty WHERE generation<=?1",
                    [seen],
                    |r| r.get(0),
                )
                .unwrap();
            if stale != 0 {
                return Err(format!(
                    "{label}: {stale} dirty marks kept generation <= {seen}"
                ));
            }
        }
        Ok(())
    }

    fn check(
        &self,
        label: &str,
        sql: &str,
        binds: Vec<Value>,
        want: Vec<Mark>,
    ) -> Result<(), String> {
        self.clear();
        let seen = self.seed_marks(&want);
        let mut stmt = self
            .db
            .prepare(sql)
            .unwrap_or_else(|e| panic!("{label}: {e}: {sql}"));
        let memory = stmt.get_status(rusqlite::StatementStatus::MemUsed);
        let mut rows = stmt.query(params_from_iter(binds)).unwrap();
        while rows
            .next()
            .unwrap_or_else(|e| panic!("{label}: {e}: {sql}"))
            .is_some()
        {}
        drop(rows);
        self.programs.borrow_mut().push((
            if self.seed_pending {
                format!("{label} (pending marks)")
            } else {
                label.into()
            },
            sql.into(),
            memory,
            stmt.get_status(rusqlite::StatementStatus::VmStep),
            stmt.get_status(rusqlite::StatementStatus::FullscanStep),
        ));
        self.check_marks(label, &want, seen)
    }

    fn check_query(&self, label: &str, q: &Query, want: Vec<Mark>) -> Result<(), String> {
        self.check(label, q.sql(), q.params().iter().map(value).collect(), want)
    }
}

fn seat(id: &str, txid: &str) -> PotpartyRecord {
    PotpartyRecord {
        identity: id.into(),
        // The seats name each other, as a pot's two seats do: the seat trigger reaches the opponent a row names
        // (FIX-1010-BUDGET), never every row on the pot.
        opponent_identity: if id == "alice" { "bob" } else { "alice" }.into(),
        game_id: "game".into(),
        pot_txid: "pot".into(),
        pot_vout: 0,
        recovery_height: 100,
        sig_hex: "00".into(),
        seat_settle_pubkey: Some("03aa".into()),
        seat_sig_hex: Some("00".into()),
        txid: txid.into(),
        output_index: 0,
        created_at: 1,
    }
}

fn hop() -> HoppartyRecord {
    HoppartyRecord {
        identity: "alice".into(),
        opponent_identity: "bob".into(),
        game_id: "game".into(),
        hop_vout: 0,
        hop_sats: 1000,
        seat_settle_pubkey: "03aa".into(),
        seat_sig_hex: "00".into(),
        identity_sig_hex: "00".into(),
        hop_lock_hex: None,
        hop_sats_on_chain: None,
        container_outputs: 2,
        txid: "hop".into(),
        output_index: 1,
        created_at: 1,
        size_bytes: None,
        fee_sats: None,
    }
}

fn pot_binds(txid: &str, kind: &str) -> Vec<Value> {
    vec![
        txid.to_string().into(),
        0.into(),
        0.into(),
        Value::Null,
        0.into(),
        1.into(),
        kind.to_string().into(),
        "03aa".to_string().into(),
        "03bb".to_string().into(),
        "03cc".to_string().into(),
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Null,
        100.into(),
        2000.into(),
        1.into(),
    ]
}

/// The source paths share a fixture, but every checked statement starts with an empty dirty table.
fn paths(f: &Fixture) -> Result<(), String> {
    use low_app_layer::{handfile, hopsweep, owed, record_post as record, tracker_host::stored};
    let a = seat("alice", "party-a");
    let b = seat("bob", "party-b");
    let hp = hop();
    f.check_query(
        "party admission",
        discovery::potparty_write::potparty_insert_query(&a, 1).query(),
        marks("party", "party-a", &["alice"]),
    )?;
    f.check_query(
        "party admission replay",
        discovery::potparty_write::potparty_insert_query(&a, 1).query(),
        vec![],
    )?;
    f.check_query(
        "party relatch",
        discovery::potparty_write::potparty_relatch_query(&a).query(),
        marks("party", "party-a", &["alice"]),
    )?;
    f.query(discovery::potparty_write::potparty_insert_query(&b, 1).query());
    // Alice's seat verified, as a real pot's seats are (the fixture's signatures are not real, so the latch wrote
    // 0): the seat triggers reach only a verified seat under a committed key (FIX-1010-BUDGET), so bob's writes
    // reach alice and alice's reach no one (bob stays unverified, as every other path of the fixture reads him).
    f.execute(
        "UPDATE potparty_records SET sigValid = 1 WHERE txid = 'party-a'",
        vec![],
    );
    f.check_query(
        "hop admission",
        discovery::hopparty_write::hopparty_insert_query(&hp, 1).query(),
        marks("hop", "hop:0", &["alice"]),
    )?;
    f.check_query(
        "hop relatch",
        discovery::hopparty_write::hopparty_relatch_query(&hp).query(),
        marks("hop", "hop:0", &["alice"]),
    )?;
    f.check(
        "hop funding admitted after its marker",
        discovery::store_record_sql(),
        pot_binds("hop", "p2pkh"),
        marks("pot", "hop:0", &["alice"]),
    )?;
    f.check(
        "pot admitted after its parties",
        discovery::store_record_sql(),
        pot_binds("pot", "covenant"),
        marks("pot", "pot:0", &["alice", "bob"]),
    )?;
    f.check(
        "pot admission upsert",
        discovery::store_record_sql(),
        pot_binds("pot", "covenant"),
        marks("pot", "pot:0", &["alice", "bob"]),
    )?;
    f.check(
        "JOIN catch-up records its hop",
        discovery::MARK_SPENT_IF_UNPOINTED_SQL,
        vec![
            "pot".to_string().into(),
            1.into(),
            "hop".to_string().into(),
            0.into(),
        ],
        marks("pot", "hop:0", &["alice"]),
    )?;
    for (confirmed, verdict, params) in [
        (
            false,
            false,
            vec![
                "settle".to_string().into(),
                "settle".to_string().into(),
                2.into(),
                2.into(),
                "pot".to_string().into(),
                0.into(),
            ],
        ),
        (
            false,
            true,
            vec![
                "settle".to_string().into(),
                "winner-a".to_string().into(),
                "settle".to_string().into(),
                "coop".to_string().into(),
                "settle".to_string().into(),
                1.into(),
                1.into(),
                "pot".to_string().into(),
                0.into(),
            ],
        ),
        (
            true,
            false,
            vec![
                "settle".to_string().into(),
                "settle".to_string().into(),
                10.into(),
                10.into(),
                "settle".to_string().into(),
                1.into(),
                1.into(),
                "pot".to_string().into(),
                0.into(),
            ],
        ),
        (
            true,
            true,
            vec![
                "settle".to_string().into(),
                "winner-a".to_string().into(),
                "settle".to_string().into(),
                "coop".to_string().into(),
                "settle".to_string().into(),
                10.into(),
                10.into(),
                "settle".to_string().into(),
                1.into(),
                1.into(),
                "pot".to_string().into(),
                0.into(),
            ],
        ),
    ] {
        f.check(
            "pot spend",
            discovery::mark_spent_sql(confirmed, verdict),
            params,
            marks("pot", "pot:0", &["alice", "bob"]),
        )?;
    }
    f.check(
        "pot verdict",
        discovery::verdict_cas_sql(),
        vec![
            "winner-a".to_string().into(),
            "settle".to_string().into(),
            "coop".to_string().into(),
            "pot".to_string().into(),
            0.into(),
            "settle".to_string().into(),
        ],
        marks("pot", "pot:0", &["alice", "bob"]),
    )?;
    more_pot_writers(f)?;
    f.check(
        "funding seen",
        bsv_overlay_cloudflare::ops::NETWORK_SEEN_INSERT_SQL,
        vec![
            "pot".to_string().into(),
            "arcade".to_string().into(),
            3000.into(),
        ],
        marks("seen", "pot", &["alice", "bob"]),
    )?;
    f.check(
        "spend seen",
        bsv_overlay_cloudflare::ops::NETWORK_SEEN_INSERT_SQL,
        vec![
            "settle".to_string().into(),
            "arcade".to_string().into(),
            3000.into(),
        ],
        marks("seen", "settle", &["alice", "bob"]),
    )?;
    f.check(
        "filed party",
        record::POTPARTY_FILE_SQL,
        vec![
            "alice".to_string().into(),
            "bob".to_string().into(),
            "game".to_string().into(),
            "pot".to_string().into(),
            0.into(),
            100.into(),
            "00".to_string().into(),
            "03aa".to_string().into(),
            "00".to_string().into(),
            "filed:party".to_string().into(),
            0.into(),
            1.into(),
            1.into(),
        ],
        // bsv-low #1010: the pot's other seat re-judges too (`owed_dirty_potparty_records_insert_seats`) only when it
        // is a verified seat (FIX-1010-BUDGET): bob is not, so alice's filing marks alice alone.
        marks("party", "filed:party", &["alice"]),
    )?;
    f.check(
        "filed hop",
        handfile::HOPPARTY_HANDFILE_FILE_SQL,
        vec![
            "alice".to_string().into(),
            "bob".to_string().into(),
            "game".to_string().into(),
            0.into(),
            1000.into(),
            "03aa".to_string().into(),
            "00".to_string().into(),
            "00".to_string().into(),
            Value::Null,
            Value::Null,
            2.into(),
            "hop".to_string().into(),
            2_147_483_648_i64.into(),
            1.into(),
            1.into(),
        ],
        marks("hop", "hop:0", &["alice"]),
    )?;
    let refund_sql = literal(DISCOVERY, "impl PotrefundStorage for D1PotrefundStorage");
    f.check(
        "chain refund admission",
        &refund_sql,
        vec![
            "outsider".to_string().into(),
            "game".to_string().into(),
            "pot".to_string().into(),
            0.into(),
            "00".to_string().into(),
            "00".to_string().into(),
            "refund".to_string().into(),
            0.into(),
            1.into(),
        ],
        marks("refund", "refund", &["alice", "bob", "outsider"]),
    )?;
    f.check(
        "filed refund",
        record::POTREFUND_FILE_SQL,
        vec![
            "alice".to_string().into(),
            "game".to_string().into(),
            "pot".to_string().into(),
            0.into(),
            "00".to_string().into(),
            "00".to_string().into(),
            "filed:refund".to_string().into(),
            0.into(),
            1.into(),
            0.into(),
        ],
        marks("refund", "filed:refund", &["alice", "bob"]),
    )?;
    f.check(
        "filed refund latch",
        record::POTREFUND_LATCH_SQL,
        vec!["filed:refund".to_string().into()],
        marks("refund", "filed:refund", &["alice", "bob"]),
    )?;
    f.check(
        "chain refund latch",
        record::POTREFUND_CHAIN_LATCH_SQL,
        vec!["refund".to_string().into(), 0.into()],
        marks("refund", "refund", &["alice", "bob", "outsider"]),
    )?;
    let result = ResultRecord {
        game_id: "game".into(),
        winner: "alice".into(),
        loser: "bob".into(),
        pot_txid: "pot".into(),
        settle_txid: "settle".into(),
        winner_sig_hex: "00".into(),
        loser_sig_hex: None,
        cards_hex: None,
        txid: "result".into(),
        output_index: 0,
        created_at: 1,
    };
    f.check_query(
        "chain result",
        discovery::result_write::result_insert_query(&result, 1).query(),
        marks("result", "result", &["alice", "bob"]),
    )?;
    f.check(
        "filed result",
        record::RESULT_FILE_SQL,
        vec![
            "game".to_string().into(),
            "alice".to_string().into(),
            "bob".to_string().into(),
            "pot".to_string().into(),
            "settle".to_string().into(),
            "00".to_string().into(),
            Value::Null,
            Value::Null,
            "filed:result".to_string().into(),
            0.into(),
            1.into(),
            0.into(),
        ],
        marks("result", "filed:result", &["alice", "bob"]),
    )?;
    let collected = literal(DISCOVERY, "impl CollectedStorage for D1CollectedStorage");
    f.check(
        "chain collected",
        &collected,
        vec![
            "alice".to_string().into(),
            "game".to_string().into(),
            "collected".to_string().into(),
            0.into(),
            "00".to_string().into(),
            1.into(),
        ],
        marks("collected", "collected", &["alice"]),
    )?;
    f.check(
        "filed collected",
        record::COLLECTED_FILE_SQL,
        vec![
            "alice".to_string().into(),
            "game".to_string().into(),
            "filed:collected".to_string().into(),
            0.into(),
            "00".to_string().into(),
            1.into(),
            Value::Null,
        ],
        marks("collected", "filed:collected", &["alice"]),
    )?;
    f.check(
        "filed held",
        record::COLLECTED_FILE_SQL,
        vec![
            "alice".to_string().into(),
            "game".to_string().into(),
            "filed:held".to_string().into(),
            0.into(),
            "00".to_string().into(),
            1.into(),
            "pay".to_string().into(),
        ],
        marks("collected", "filed:held", &["alice"]),
    )?;
    f.check(
        "filed sweep",
        hopsweep::HOPSWEEP_FILE_SQL,
        vec![
            "alice".to_string().into(),
            "game".to_string().into(),
            "hop".to_string().into(),
            0.into(),
            "sweep".to_string().into(),
            "00".to_string().into(),
            "filed:sweep".to_string().into(),
            0.into(),
            1.into(),
        ],
        marks("sweep", "filed:sweep", &["alice"]),
    )?;
    f.execute(
        "INSERT INTO owed_rows (identity, outpoint, family, gameId, sats, opponentIdentity, atHeight, facts, updatedAtMs, reason) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        vec![
            "alice".to_string().into(),
            "pot:0".to_string().into(),
            "payout".to_string().into(),
            "game".to_string().into(),
            1000.into(),
            "bob".to_string().into(),
            10.into(),
            "{}".to_string().into(),
            1000.into(),
            "paid".to_string().into(),
        ],
    );
    f.execute("INSERT INTO owed_row_words (identity,outpoint,role,txid) VALUES ('alice','pot:0','pay','pay')", vec![]);
    for (word, at) in [("seen", 1), ("mined", 2), ("stale", 3)] {
        f.check(
            word,
            stored::UPSERT,
            vec![
                "pay".to_string().into(),
                word.to_string().into(),
                "chain".to_string().into(),
                10.into(),
                "root".to_string().into(),
                10.into(),
                "00".to_string().into(),
                "header".to_string().into(),
                Value::Null,
                Value::Null,
                at.into(),
                Value::Null,
            ],
            marks("word", "pay", &["alice"]),
        )?;
    }
    f.check(
        "word before a row names it",
        stored::UPSERT,
        vec![
            "settle".to_string().into(),
            "mined".to_string().into(),
            "chain".to_string().into(),
            10.into(),
            "root".to_string().into(),
            10.into(),
            "00".to_string().into(),
            "header".to_string().into(),
            Value::Null,
            Value::Null,
            1.into(),
            Value::Null,
        ],
        marks("word", "settle", &["alice", "bob"]),
    )?;
    f.check(
        "stranger word",
        stored::UPSERT,
        vec![
            "unrelated".to_string().into(),
            "seen".to_string().into(),
            "chain".to_string().into(),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            1.into(),
            Value::Null,
        ],
        vec![],
    )?;
    f.check(
        "spender bytes",
        owed::OWED_SPENDER_BYTES_UPSERT_SQL,
        vec![
            "pay".to_string().into(),
            "{}".to_string().into(),
            1000.into(),
        ],
        marks("word", "pay", &["alice"]),
    )?;
    f.check(
        "same spender bytes",
        owed::OWED_SPENDER_BYTES_UPSERT_SQL,
        vec![
            "pay".to_string().into(),
            "{}".to_string().into(),
            1000.into(),
        ],
        vec![],
    )?;
    let beef_admit = literal(DISCOVERY, "pub(crate) const POT_BEEF_ADMIT_WRITE_SQL:");
    f.check(
        "funding beef",
        &beef_admit,
        vec![
            "pot".to_string().into(),
            Value::Blob(vec![0]),
            "pot".to_string().into(),
            1.into(),
            0.into(),
            "pot".to_string().into(),
        ],
        marks("beef", "pot", &["alice", "bob"]),
    )?;
    let beef_verified = literal(DISCOVERY, "pub(crate) const POT_BEEF_VERIFIED_WRITE_SQL:");
    f.check(
        "verified beef replaces admitted beef",
        &beef_verified,
        vec![
            "pot".to_string().into(),
            Value::Blob(vec![0]),
            1.into(),
            10.into(),
        ],
        marks("beef", "pot", &["alice", "bob"]),
    )?;
    let beef_proven = literal(DISCOVERY, "pub(crate) const POT_BEEF_MARK_PROVEN_SQL:");
    f.check(
        "beef latch",
        &beef_proven,
        vec!["pot".to_string().into()],
        marks("beef", "pot", &["alice", "bob"]),
    )?;
    let batch_source = &DISCOVERY[DISCOVERY
        .find("pub(crate) fn pot_beef_mark_proven_batch_sql(")
        .unwrap()..];
    let bound = discovery_bound("POT_BEEF_MARK_PROVEN_CHUNK");
    let batch = sql_literal(batch_source, "UPDATE pot_beefs SET proof_verified")
        .replace("{placeholders}", &vec!["?"; bound].join(", "));
    f.check(
        "beef batch latch at its production chunk bound",
        &batch,
        vec!["pot".to_string().into(); bound],
        marks("beef", "pot", &["alice", "bob"]),
    )?;
    let anchored = literal(DISCOVERY, "pub const POT_BEEF_MARK_PROVEN_AT_SQL:");
    f.check(
        "beef anchored latch",
        &anchored,
        vec![10.into(), "pot".to_string().into()],
        marks("beef", "pot", &["alice", "bob"]),
    )?;
    let batch_source = &DISCOVERY[DISCOVERY
        .find("pub(crate) fn pot_beef_mark_proven_at_batch_sql(")
        .unwrap()..];
    let arms = literal(batch_source, "let arms = vec![");
    let bound = discovery_bound("POT_BEEF_MARK_PROVEN_AT_CHUNK");
    let batch = sql_literal(batch_source, "UPDATE pot_beefs SET proof_verified")
        .replace("{arms}", &vec![arms; bound].join(" "))
        .replace("{placeholders}", &vec!["?"; bound].join(", "));
    let mut bindings = Vec::new();
    for _ in 0..bound {
        bindings.extend(["pot".to_string().into(), 10.into()]);
    }
    bindings.extend(vec!["pot".to_string().into(); bound]);
    f.check(
        "beef anchored batch latch at its production chunk bound",
        &batch,
        bindings,
        marks("beef", "pot", &["alice", "bob"]),
    )?;
    f.check(
        "beef reorg",
        discovery::unlatch_pot_beef_sql(),
        vec!["pot".to_string().into()],
        marks("beef", "pot", &["alice", "bob"]),
    )?;
    use bsv_overlay_cloudflare::submit_refusals as refusal;
    f.check(
        "door refusal",
        refusal::SUBMIT_REFUSAL_UPSERT_SQL,
        vec![
            "hop".to_string().into(),
            0.into(),
            "refused".to_string().into(),
            "rejected".to_string().into(),
            1.into(),
        ],
        marks("refusal", "hop:0", &["alice"]),
    )?;
    f.check(
        "door refusal replaced",
        refusal::SUBMIT_REFUSAL_UPSERT_SQL,
        vec![
            "hop".to_string().into(),
            0.into(),
            "refused-again".to_string().into(),
            "rejected".to_string().into(),
            2.into(),
        ],
        marks("refusal", "hop:0", &["alice"]),
    )?;
    f.check(
        "refusal aged out",
        refusal::SUBMIT_REFUSALS_GC_SQL,
        vec![3.into()],
        marks("refusal", "hop:0", &["alice"]),
    )?;
    f.execute(
        refusal::SUBMIT_REFUSAL_UPSERT_SQL,
        vec![
            "hop".to_string().into(),
            0.into(),
            "refused".to_string().into(),
            "rejected".to_string().into(),
            4.into(),
        ],
    );
    f.check(
        "refusal retired by admission",
        refusal::SUBMIT_REFUSALS_RETIRE_SQL,
        vec!["pot".to_string().into()],
        marks("refusal", "hop:0", &["alice"]),
    )?;
    eviction_paths(f)?;
    // Lane 3b will bind this new table in the eviction's batch. There is no production writer to call yet.
    f.check("released hop evidence", "INSERT INTO released_hop_evidence (hopTxid,hopVout,identity,gameId,potTxid,seatSettlePubkey,hopSats,evictedAt) VALUES (?,?,?,?,?,?,?,?)",
        vec!["hop".to_string().into(), 0.into(), "alice".to_string().into(), "game".to_string().into(), "pot".to_string().into(), "03aa".to_string().into(), 1000.into(), 4000.into()], marks("hop", "hop:0", &["alice"]))?;
    // No shipped writer deletes a hop marker. The specified DELETE trigger also protects a future owner cleanup.
    f.check(
        "hop marker deleted",
        "DELETE FROM hopparty_records WHERE txid = ?1",
        vec!["hop".to_string().into()],
        marks("hop", "hop:0", &["alice"]),
    )?;
    word_paths(f)?;
    fix1001_paths(f)?;
    fix1010_paths(f, &b, &result)?;
    owed1173_paths(f)?;
    owed1184_paths(f)?;
    seat_mark_1282_paths(f)?;
    Ok(())
}

/// SEAT-MARK-1282 (bsv-low #1282): a seat bound to a pot by its VERIFIED hop marker and the pot's committed key alone
/// (`judy`: no filing, no link, her hop no index row) is marked by the pot row's spend pointer written, confirmed and
/// demoted (a downgrade, `POT_UPDATE`'s class) and by the two statements the bytes step writes the pot's row with (the
/// verdict group, the spender's facts: plain). Each is the production statement. An unverified marker under the same
/// key (`mallory`'s) is never marked; once the index holds the hop spent by the pot, `pot_subjects` names the seat
/// (that it is then written no more often than before is `seat_mark_1282`'s pin (d)).
fn seat_mark_1282_paths(f: &Fixture) -> Result<(), String> {
    let text = |s: &str| Value::Text(s.to_string());
    let want = || marks("pot", "pot1282:0", &["judy"]);
    let class = || -> i64 {
        f.db.query_row(
            "SELECT downgrade FROM owed_dirty WHERE identity='judy' AND source='pot' AND sourceKey='pot1282:0'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    for (who, hop, valid) in [("judy", "hop1282", 1), ("mallory", "hop1282m", 0)] {
        f.execute(
            "INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES (?1,'bob','game',0,1000,'k1282','s','i',2,?2,1,1,?3)",
            vec![text(who), text(hop), valid.into()],
        );
    }
    f.execute(
        "INSERT INTO pot_records(txid,outputIndex,spent,createdAt,lockKind,paramsDecoded,pubA,pubB) VALUES ('pot1282',0,0,1,'covenant',1,'k1282','kb1282')",
        vec![],
    );
    f.check(
        "a belt-bound seat's pot spent (SEAT-MARK-1282)",
        discovery::mark_spent_sql(false, false),
        vec![
            text("sp1282"),
            text("sp1282"),
            Value::Null,
            Value::Null,
            text("pot1282"),
            0.into(),
        ],
        want(),
    )?;
    if class() != 1 {
        return Err("a belt-bound seat's pot spent: dirty marks carry the wrong class".into());
    }
    f.check(
        "a belt-bound seat's pot spend confirmed (SEAT-MARK-1282)",
        discovery::confirm_spend_cas_sql(),
        vec![10.into(), text("pot1282"), 0.into(), text("sp1282")],
        want(),
    )?;
    if class() != 1 {
        return Err(
            "a belt-bound seat's pot spend confirmed: dirty marks carry the wrong class".into(),
        );
    }
    f.check(
        "a belt-bound seat's pot verdict latched by the bytes step (SEAT-MARK-1282)",
        discovery::verdict_cas_sql(),
        vec![
            text("winner-a"),
            text("sp1282"),
            text("unresolved"),
            text("pot1282"),
            0.into(),
            text("sp1282"),
        ],
        want(),
    )?;
    if class() != 0 {
        return Err("a belt-bound seat's pot verdict: dirty marks carry the wrong class".into());
    }
    f.check(
        "a belt-bound seat's pot spender facts written by the bytes step (SEAT-MARK-1282)",
        discovery::spender_facts_cas_sql(),
        vec![
            text("sp1282"),
            200.into(),
            200.into(),
            text("sp1282"),
            10.into(),
            10.into(),
            text("sp1282"),
            text("pot1282"),
            0.into(),
            text("sp1282"),
        ],
        want(),
    )?;
    if class() != 0 {
        return Err(
            "a belt-bound seat's pot spender facts: dirty marks carry the wrong class".into(),
        );
    }
    f.check(
        "a belt-bound seat's pot spend demoted (SEAT-MARK-1282)",
        discovery::demote_confirmed_cas_sql(),
        vec![text("pot1282"), 0.into(), text("sp1282")],
        want(),
    )?;
    if class() != 1 {
        return Err(
            "a belt-bound seat's pot spend demoted: dirty marks carry the wrong class".into(),
        );
    }
    // a column no belt-bound seat's judgement reads: the pot's other subjects' business alone
    f.check(
        "a belt-bound seat's pot payouts measured (SEAT-MARK-1282)",
        discovery::spender_payouts_cas_sql(),
        vec![
            1000.into(),
            0.into(),
            text("pot1282"),
            0.into(),
            text("sp1282"),
        ],
        vec![],
    )?;
    // the index now holds the hop spent by the pot: `pot_subjects` names the seat, the bound-seat arm stands down
    f.execute(
        "INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES ('hop1282',0,1,'pot1282',1,1,'p2pkh')",
        vec![],
    );
    f.check(
        "a seat whose hop the index holds is told once (SEAT-MARK-1282)",
        discovery::confirm_spend_cas_sql(),
        vec![11.into(), text("pot1282"), 0.into(), text("sp1282")],
        want(),
    )?;
    Ok(())
}

fn marks_in(game: &str, source: &str, key: &str, identities: &[&str]) -> Vec<Mark> {
    let mut out: Vec<_> = identities
        .iter()
        .map(|id| ((*id).into(), game.into(), source.into(), key.into()))
        .collect();
    out.sort();
    out
}

/// bsv-low #1010 (FIX-1010): the writers of the actor's families that no trigger marked before, each through its
/// production statement. The seat derivation's markers are a marker in ANOTHER game (carol, `game2`), so the seat
/// triggers' marks never coincide with a party's (each trigger removed alone loses a mark).
fn fix1010_paths(f: &Fixture, b: &PotpartyRecord, result: &ResultRecord) -> Result<(), String> {
    use low_app_layer::{owed, proof_post, tracker_host::stored};
    // The game's live seats by this point: alice and bob's parties and `word_paths`' six word-arm seats (the hop
    // marker was deleted above).
    let seats = [
        "alice",
        "bob",
        "word-arm-hop-funding",
        "word-arm-hop-spender",
        "word-arm-link-funding",
        "word-arm-link-spender",
        "word-arm-party-funding",
        "word-arm-party-spender",
    ];
    let with = |extra: &'static str| {
        let mut ids = seats.to_vec();
        ids.push(extra);
        ids
    };
    // A hand marker admitted, then re-latched: its game's live seats and its own identity.
    let hand = overlay_discovery::hand::storage::HandRecord {
        game_id: "game".into(),
        identity: "dave".into(),
        pot_txid: "pot".into(),
        cards_hex: "0001020304".into(),
        txid: "hand".into(),
        output_index: 0,
        sig_hex: Some("00".into()),
    };
    let want = marks("hand", "hand", &with("dave"));
    f.check_query(
        "hand admission",
        discovery::hand_write::hand_insert_query(&hand, 1).query(),
        want.clone(),
    )?;
    f.execute(
        "UPDATE hand_markers SET rowValid = NULL WHERE txid = ?1",
        vec!["hand".to_string().into()],
    );
    f.check_query(
        "hand relatch",
        discovery::hand_write::hand_relatch_query(&hand).query(),
        want,
    )?;
    // An on-chain proof bundle, then a posted one: the game's seats and the winner.
    f.check(
        "proof admission",
        discovery::PROOF_ADMIT_WRITE_SQL,
        vec![
            "game".to_string().into(),
            "erin".to_string().into(),
            "00".to_string().into(),
            Value::Blob(vec![0]),
            "AA==".to_string().into(),
            "proof".to_string().into(),
            0.into(),
            1.into(),
            1.into(),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
        marks("proof", "proof", &with("erin")),
    )?;
    f.check(
        "proof post",
        proof_post::PROOF_POST_WRITE_SQL,
        vec![
            "game".to_string().into(),
            "erin".to_string().into(),
            "00".to_string().into(),
            Value::Blob(vec![0]),
            1.into(),
            1.into(),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Null,
        ],
        marks("proof", "game", &with("erin")),
    )?;
    // The result re-latch (its tier moved).
    f.execute(
        "UPDATE result_markers_v2 SET claimValid = 9 WHERE txid = ?1",
        vec![result.txid.clone().into()],
    );
    f.check_query(
        "result relatch",
        discovery::result_write::result_relatch_query(result).query(),
        marks("result", &result.txid, &["alice", "bob"]),
    )?;
    // A party re-latched: its own row and the pot's other seat.
    f.execute(
        "UPDATE potparty_records SET sigValid = 9 WHERE txid = ?1",
        vec![b.txid.clone().into()],
    );
    let mut want = marks("party", &b.txid, &["alice", "bob"]);
    want.sort();
    f.check_query(
        "party relatch reaches the other seat",
        discovery::potparty_write::potparty_relatch_query(b).query(),
        want,
    )?;
    // A transaction's row deleted by the engine's deep delete: the pot's parties.
    f.execute(
        "INSERT OR REPLACE INTO transactions (txid, beef, has_proof) VALUES (?1, x'00', 1)",
        vec!["pot".to_string().into()],
    );
    let deep = sql_literal(
        include_str!("../../overlay-cloudflare/src/d1_storage.rs"),
        "DELETE FROM transactions WHERE txid = ?",
    );
    f.check(
        "transaction deleted",
        &deep,
        vec!["pot".to_string().into()],
        marks("beef", "pot", &["alice", "bob"]),
    )?;
    // The seat derivation: carol's marker (game2) is seated by a pot whose committed keys are decoded after its
    // admission, then the pot's bytes, then the pot evicted.
    let carol = HoppartyRecord {
        identity: "carol".into(),
        opponent_identity: "other".into(),
        game_id: "game2".into(),
        seat_settle_pubkey: "03ee".into(),
        txid: "hop2".into(),
        ..hop()
    };
    f.query(discovery::hopparty_write::hopparty_insert_query(&carol, 1).query());
    let mut keyless = pot_binds("pot2", "covenant");
    keyless[7] = Value::Null;
    keyless[8] = Value::Null;
    f.execute(discovery::store_record_sql(), keyless);
    let mut keyed = pot_binds("pot2", "covenant");
    keyed[7] = "03ee".to_string().into();
    keyed[8] = "03ff".to_string().into();
    f.check(
        "pot keys decoded seat a marker",
        discovery::store_record_sql(),
        keyed,
        marks_in("game2", "pot", "pot2:0", &["carol"]),
    )?;
    let beef_admit = literal(DISCOVERY, "pub(crate) const POT_BEEF_ADMIT_WRITE_SQL:");
    f.check(
        "seated pot's bytes",
        &beef_admit,
        vec![
            "pot2".to_string().into(),
            Value::Blob(vec![0]),
            "pot2".to_string().into(),
            1.into(),
            0.into(),
            "pot2".to_string().into(),
        ],
        marks_in("game2", "beef", "pot2", &["carol"]),
    )?;
    f.execute(
        admit_fast::OPEN_EVICTION_MARKER_SQL,
        vec![
            "pot2".to_string().into(),
            "rejected".to_string().into(),
            4000.into(),
            Value::Null,
        ],
    );
    let want = marks_in("game2", "pot", "pot2:0", &["carol"]);
    f.clear();
    let seen = f.seed_marks(&want);
    let moved = run(admit_fast::shadow_move_passes(
        &Shadow(f),
        "pot2",
        "rejected",
        4000,
        false,
    ));
    assert!(moved.incomplete.is_empty(), "{:?}", moved.incomplete);
    f.check_marks("seated pot evicted", &want, seen)?;
    // The age sweeps of the words and the spender bytes the stored rows read.
    // `settle` is a recorded pot spender whose word is still live, so the sweep spares it (bsv-low #757); `pay` and
    // `word_paths`' funding row's word go, each marking the stored rows that read it.
    // OWED-1184 (bsv-low #1184): `word_paths`' spender word of the hop arm (`word-spender-hop-spender`, which the
    // index pointer names as the hop's spender) goes too, and now marks the hop's seat by its marker.
    let mut want = marks("word", "pay", &["alice"]);
    want.extend(marks("word", "word-funding-row", &["word-arm-row"]));
    want.extend(marks(
        "word",
        "word-spender-hop-spender",
        &["word-arm-hop-spender"],
    ));
    want.sort();
    f.check(
        "word sweep",
        stored::SWEEP_FRAMED,
        vec![i64::MAX.into()],
        want,
    )?;
    // OWED-1184-FOLD: the age sweep's cursor first (one D1 batch with the delete), then its window's delete.
    f.execute(
        owed::OWED_SPENDER_BYTES_AGE_CURSOR_SQL,
        vec![
            i64::MAX.into(),
            owed::OWED_SPENDER_BYTES_SWEEP_WINDOW.into(),
            1.into(),
        ],
    );
    f.check(
        "spender bytes sweep",
        owed::OWED_SPENDER_BYTES_SWEEP_SQL,
        vec![i64::MAX.into()],
        marks("bytes", "pay", &["alice"]),
    )?;
    Ok(())
}

/// FIX-1001 (bsv-low #1001, L55's S2): a filed sweep's proof and a hop row's confirmation reach a filer that holds no
/// hop marker (the exclusive subject: no other trigger names `dave`), through each shipped writer.
fn fix1001_paths(f: &Fixture) -> Result<(), String> {
    use bsv_overlay_cloudflare::d1_storage as storage;
    use low_app_layer::hopsweep;
    f.check(
        "markerless filer's sweep",
        hopsweep::HOPSWEEP_FILE_SQL,
        vec![
            "dave".to_string().into(),
            "game".to_string().into(),
            "hop2".to_string().into(),
            0.into(),
            "sweep2".to_string().into(),
            "00".to_string().into(),
            "filed:sweep2".to_string().into(),
            0.into(),
            1.into(),
        ],
        marks("sweep", "filed:sweep2", &["dave"]),
    )?;
    f.execute(
        "INSERT INTO transactions (txid, beef, has_proof, created_at) VALUES ('sweep2', x'00', 0, 1)",
        vec![],
    );
    f.check(
        "the sweep's proof stitched",
        storage::UPDATE_TX_BEEF_SQL,
        vec![
            "sweep2".to_string().into(),
            Value::Blob(vec![0]),
            1.into(),
            Value::Real(10.0),
        ],
        marks("beef", "sweep2", &["dave"]),
    )?;
    f.check(
        "the sweep's proof refuted",
        storage::TRANSACTION_UNPROVE_SQL,
        vec!["sweep2".to_string().into()],
        marks("beef", "sweep2", &["dave"]),
    )?;
    f.check(
        "the sweep's proof latched",
        storage::MARK_TX_PROVEN_AT_SQL,
        vec![Value::Real(10.0), "sweep2".to_string().into()],
        marks("beef", "sweep2", &["dave"]),
    )?;
    f.execute(
        "INSERT INTO pot_records (txid, outputIndex, spent, spendingTxid, spentConfirmed, createdAt, lockKind) VALUES ('hop2', 0, 1, 'sweep2', 0, 1, 'p2pkh')",
        vec![],
    );
    f.check(
        "the chase confirms the hop for its markerless filer",
        discovery::confirm_spend_cas_sql(),
        vec![
            10.into(),
            "hop2".to_string().into(),
            0.into(),
            "sweep2".to_string().into(),
        ],
        marks("pot", "hop2:0", &["dave"]),
    )?;
    Ok(())
}

/// OWED-1173 (bsv-low #1173; the lens's MEDIUM-1): a filed sweep's verified proof in `pot_beefs` reaches its filer
/// (the exclusive subject `erin`: no pot party, no seat, no marker names it), through each shipped `pot_beefs` writer.
/// The admit path forces `proof_verified = 0` and marks no filer.
fn owed1173_paths(f: &Fixture) -> Result<(), String> {
    use low_app_layer::hopsweep;
    f.check(
        "a filer's sweep (OWED-1173)",
        hopsweep::HOPSWEEP_FILE_SQL,
        vec![
            "erin".to_string().into(),
            "game".to_string().into(),
            "hop3".to_string().into(),
            0.into(),
            "sweep3".to_string().into(),
            "00".to_string().into(),
            "filed:sweep3".to_string().into(),
            0.into(),
            1.into(),
        ],
        marks("sweep", "filed:sweep3", &["erin"]),
    )?;
    let beef_admit = literal(DISCOVERY, "pub(crate) const POT_BEEF_ADMIT_WRITE_SQL:");
    f.check(
        "the sweep's unverified bytes admitted mark no filer",
        &beef_admit,
        vec![
            "sweep3".to_string().into(),
            Value::Blob(vec![0]),
            "sweep3".to_string().into(),
            1.into(),
            1.into(),
            "sweep3".to_string().into(),
        ],
        vec![],
    )?;
    let anchored = literal(DISCOVERY, "pub const POT_BEEF_MARK_PROVEN_AT_SQL:");
    f.check(
        "the sweep's pot_beefs proof latched",
        &anchored,
        vec![10.into(), "sweep3".to_string().into()],
        marks("beef", "sweep3", &["erin"]),
    )?;
    f.check(
        "the sweep's pot_beefs proof unlatched by the reorg sweep",
        discovery::unlatch_pot_beef_sql(),
        vec!["sweep3".to_string().into()],
        marks("beef", "sweep3", &["erin"]),
    )?;
    let verified = literal(DISCOVERY, "pub(crate) const POT_BEEF_VERIFIED_WRITE_SQL:");
    f.check(
        "the sweep's verified bytes stored",
        &verified,
        vec![
            "sweep3".to_string().into(),
            Value::Blob(vec![0]),
            1.into(),
            10.into(),
        ],
        marks("beef", "sweep3", &["erin"]),
    )?;
    Ok(())
}

/// OWED-1184 (bsv-low #1184): a word and a spender's bytes deleted reach the seats whose hop the INDEX says the txid
/// spent (the exclusive subject `frank`: no stored owed row names the txid, D1's Phase C record, so only the pointer's
/// arm marks). The shipped age sweep never takes a pointer-named spender's bytes; their delete is forced by hand. The
/// shipped word sweep takes the spender's MINED word (a pointer spares only an unmined one).
fn owed1184_paths(f: &Fixture) -> Result<(), String> {
    use low_app_layer::{owed, tracker_host::stored};
    f.execute(
        "INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES ('hop1184',0,1,'sp1184',1,1,'p2pkh')",
        vec![],
    );
    f.execute(
        "INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('frank','bob','game',0,1000,'k','s','i',2,'hop1184',1,1,1)",
        vec![],
    );
    f.execute(
        "INSERT INTO owed_spender_bytes(txid,bytesJson,createdAtMs) VALUES ('sp1184','{}',1)",
        vec![],
    );
    f.execute(
        "INSERT INTO tx_words(txid,word,tier,updated_at) VALUES ('sp1184','mined','chain',1)",
        vec![],
    );
    f.execute(
        owed::OWED_SPENDER_BYTES_AGE_CURSOR_SQL,
        vec![
            i64::MAX.into(),
            owed::OWED_SPENDER_BYTES_SWEEP_WINDOW.into(),
            1.into(),
        ],
    );
    f.check(
        "a pointer-named spender's bytes outlive the age sweep (OWED-1184)",
        owed::OWED_SPENDER_BYTES_SWEEP_SQL,
        vec![i64::MAX.into()],
        vec![],
    )?;
    f.check(
        "a pointer-named spender's bytes deleted (OWED-1184)",
        "DELETE FROM owed_spender_bytes WHERE txid='sp1184'",
        vec![],
        marks("bytes", "sp1184", &["frank"]),
    )?;
    // OWED-1184-FOLD (the lens's NOTE-4): the CLASS of each pointer arm is pinned here too, not by the actor pin
    // alone: a spender's bytes deleted is a downgrade; a MINED word deleted is one, an unmined word's is not.
    let class = |source: &str, key: &str| -> i64 {
        f.db.query_row(
            "SELECT downgrade FROM owed_dirty WHERE identity='frank' AND source=?1 AND sourceKey=?2",
            [source, key],
            |r| r.get(0),
        )
        .unwrap_or(-1)
    };
    if class("bytes", "sp1184") != 1 {
        return Err("a pointer-named spender's bytes deleted: not a downgrade (OWED-1184)".into());
    }
    f.check(
        "a pointer-named spender's mined word swept (OWED-1184)",
        stored::SWEEP_FRAMED,
        vec![i64::MAX.into()],
        marks("word", "sp1184", &["frank"]),
    )?;
    if class("word", "sp1184") != 1 {
        return Err(
            "a pointer-named spender's MINED word swept: not a downgrade (OWED-1184)".into(),
        );
    }
    f.execute(
        "INSERT INTO pot_records(txid,outputIndex,spent,spendingTxid,createdAt,lockKind) VALUES ('hop1184b',0,1,'sp1184b',1,'p2pkh')",
        vec![],
    );
    f.execute(
        "INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('frank','bob','game',0,1000,'k','s','i',2,'hop1184b',1,1,1)",
        vec![],
    );
    f.execute(
        "INSERT INTO tx_words(txid,word,tier,updated_at) VALUES ('sp1184b','seen','hint',1)",
        vec![],
    );
    f.check(
        "a pointer-named spender's unmined word deleted (OWED-1184)",
        "DELETE FROM tx_words WHERE txid='sp1184b'",
        vec![],
        marks("word", "sp1184b", &["frank"]),
    )?;
    if class("word", "sp1184b") != 0 {
        return Err(
            "a pointer-named spender's UNMINED word deleted: a downgrade (OWED-1184)".into(),
        );
    }
    // OWED-1184 fold 2 (the delta lens's LOW-B): the bytes delete reaches the seats of EVERY reason the sweeps keep a
    // spender (`owed::spender_named!`), each through its own arm with an exclusive subject, so either arm removed alone
    // loses its mark here. The belt's evidence `<hop>:<vout>` names `sp1184e` (no pointer: `grace`'s hop is index
    // unspent); an evicted pointer names `sp1184v` (`heidi`'s hop row moved to `pot_records_evicted`).
    let hop_e = "e".repeat(64);
    f.execute(
        "INSERT INTO pot_records(txid,outputIndex,spent,createdAt,lockKind) VALUES (?1,0,0,1,'p2pkh')",
        vec![hop_e.clone().into()],
    );
    f.execute(
        "INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('grace','bob','game',0,1000,'k','s','i',2,?1,1,1,1)",
        vec![hop_e.clone().into()],
    );
    f.execute(
        low_app_layer::hops_view::PROBE_MEMO_UPSERT_SQL,
        vec![
            format!("{hop_e}:0").into(),
            1.into(),
            1.into(),
            "sp1184e".to_string().into(),
            1.into(),
            899_000.into(),
        ],
    );
    f.execute(
        "INSERT INTO owed_spender_bytes(txid,bytesJson,createdAtMs) VALUES ('sp1184e','{}',1)",
        vec![],
    );
    f.check(
        "a spender the belt's evidence names: its bytes deleted (OWED-1184 fold 2)",
        "DELETE FROM owed_spender_bytes WHERE txid='sp1184e'",
        vec![],
        marks("bytes", "sp1184e", &["grace"]),
    )?;
    f.execute(
        "INSERT INTO pot_records_evicted(af_evictedAt,af_reason,txid,outputIndex,spent,spendingTxid,spentConfirmed,createdAt,lockKind) VALUES (1,'fixture','hop1184v',0,1,'sp1184v',1,1,'p2pkh')",
        vec![],
    );
    f.execute(
        "INSERT INTO hopparty_records(identity,opponentIdentity,gameId,hopVout,hopSats,seatSettlePubkey,seatSigHex,identitySigHex,containerOutputs,txid,outputIndex,createdAt,markerValid) VALUES ('heidi','bob','game',0,1000,'k','s','i',2,'hop1184v',1,1,1)",
        vec![],
    );
    f.execute(
        "INSERT INTO owed_spender_bytes(txid,bytesJson,createdAtMs) VALUES ('sp1184v','{}',1)",
        vec![],
    );
    f.check(
        "a spender an evicted pointer names: its bytes deleted (OWED-1184 fold 2)",
        "DELETE FROM owed_spender_bytes WHERE txid='sp1184v'",
        vec![],
        marks("bytes", "sp1184v", &["heidi"]),
    )?;
    // the marks the last check left: the evicted arm's class (`class` reads `frank`'s)
    let downgrade: i64 = f
        .db
        .query_row(
            "SELECT downgrade FROM owed_dirty WHERE identity='heidi' AND source='bytes' AND sourceKey='sp1184v'",
            [],
            |r| r.get(0),
        )
        .unwrap_or(-1);
    if downgrade != 1 {
        return Err(
            "an evicted-named spender's bytes deleted: not a downgrade (OWED-1184 fold 2)".into(),
        );
    }
    Ok(())
}

/// Each word arm has an exclusive subject, so another arm cannot hide its loss.
/// Both UPSERT verbs run with empty and pending marks through `paths`.
fn word_paths(f: &Fixture) -> Result<(), String> {
    for arm in [
        "row",
        "party-funding",
        "party-spender",
        "hop-funding",
        "hop-spender",
        "link-funding",
        "link-spender",
    ] {
        let identity = format!("word-arm-{arm}");
        let funding = format!("word-funding-{arm}");
        let spender = format!("word-spender-{arm}");
        let txid = if arm.ends_with("spender") {
            &spender
        } else {
            &funding
        };
        if arm == "row" {
            f.db.execute(
                "INSERT INTO owed_rows (identity,outpoint,family,gameId,facts,updatedAtMs) VALUES (?1,?2,'payout','game','{}',1)",
                [&identity, &funding],
            ).unwrap();
            f.db.execute(
                "INSERT INTO owed_row_words (identity,outpoint,role,txid) VALUES (?1,?2,'funding',?2)",
                [&identity, &funding],
            ).unwrap();
        } else {
            f.execute(
                discovery::store_record_sql(),
                pot_binds(&funding, "covenant"),
            );
            f.db.execute(
                "UPDATE pot_records SET spent=1, spendingTxid=?1 WHERE txid=?2",
                [&spender, &funding],
            )
            .unwrap();
            if arm.starts_with("party") {
                let mut party = seat(&identity, &format!("word-party-{arm}"));
                party.pot_txid.clone_from(&funding);
                f.query(discovery::potparty_write::potparty_insert_query(&party, 1).query());
            } else {
                let mut marker = hop();
                marker.identity.clone_from(&identity);
                marker.txid = if arm.starts_with("link") {
                    format!("word-hop-{arm}")
                } else {
                    funding.clone()
                };
                f.query(discovery::hopparty_write::hopparty_insert_query(&marker, 1).query());
                if arm.starts_with("link") {
                    // Seed the link without a hop pot: the direct spender arm would otherwise
                    // reach this subject too and hide removal of the linked funding arm.
                    f.db.execute(
                        "INSERT INTO hop_pot_links (identity,createdAt,potTxid,potVout,markerRowid) SELECT identity,createdAt,?1,0,rowid FROM hopparty_records WHERE txid=?2",
                        [&funding, &marker.txid],
                    )
                    .unwrap();
                }
            }
        }
        for (word, at) in [("seen", 1), ("mined", 2)] {
            f.check(
                &format!("word {arm} {word}"),
                low_app_layer::tracker_host::stored::UPSERT,
                vec![
                    txid.clone().into(),
                    word.to_string().into(),
                    "chain".to_string().into(),
                    10.into(),
                    "root".to_string().into(),
                    10.into(),
                    "00".to_string().into(),
                    "header".to_string().into(),
                    Value::Null,
                    Value::Null,
                    at.into(),
                    Value::Null,
                ],
                marks("word", txid, &[&identity]),
            )?;
        }
    }
    Ok(())
}

#[test]
fn owed893_every_word_arm_marks_and_advances_its_exclusive_subject() {
    word_paths(&Fixture::new(None)).unwrap();
    let mut pending = Fixture::new(None);
    pending.seed_pending = true;
    word_paths(&pending).unwrap();
}

#[test]
fn owed893_word_compound_selects_fit_d1s_five_term_limit() {
    for sql in OVERLAY_MIGRATIONS
        .iter()
        .filter(|s| s.starts_with("CREATE TRIGGER IF NOT EXISTS owed_dirty_tx_words_"))
    {
        let name = sql.split_whitespace().nth(5).unwrap();
        for statement in sql.split(';') {
            let terms = statement.matches("UNION ALL").count() + 1;
            assert!(
                terms <= 5,
                "{name}: {terms} terms exceed D1's five-term limit"
            );
        }
    }
}

#[test]
fn owed893_each_word_arm_removed_alone_turns_its_source_write_red() {
    let schema = Fixture::new(None);
    let triggers: Vec<(String, String)> = schema.db.prepare(
        "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND name LIKE 'owed_dirty_tx_words_%' AND name NOT LIKE 'owed_dirty_tx_words_delete%' ORDER BY name"
    ).unwrap().query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
    assert_eq!(triggers.len(), 4);
    for (name, sql) in triggers {
        let (head, tail) = sql.split_once(" FROM (").unwrap();
        let (subjects, tail) = tail.split_once(") s WHERE").unwrap();
        let arms: Vec<_> = subjects.split(" UNION ALL ").collect();
        for removed in 0..arms.len() {
            let mut mutant: Vec<String> = arms.iter().map(|s| (*s).into()).collect();
            mutant[removed].push_str(" AND 0");
            let f = Fixture::new(None);
            f.db.execute_batch(&format!(
                "DROP TRIGGER {name}; {head} FROM ({}) s WHERE{tail}",
                mutant.join(" UNION ALL ")
            ))
            .unwrap();
            let err = word_paths(&f).expect_err(&format!(
                "{name} arm {removed} removed but every word stayed green"
            ));
            assert!(err.contains("dirty marks"), "{err}");
            println!("RED {name} arm {removed}: {err}");
        }
    }
}

#[test]
fn owed893_split_word_triggers_roll_back_together_with_the_source() {
    use low_app_layer::tracker_host::stored;
    for existing in [false, true] {
        let mut f = Fixture::new(None);
        word_paths(&f).unwrap();
        let txid = "word-funding-link-funding";
        f.db.execute("INSERT INTO owed_rows (identity,outpoint,family,gameId,facts,updatedAtMs) VALUES ('direct-word',?1,'payout','game','{}',1)", [txid]).unwrap();
        f.db.execute("INSERT INTO owed_row_words (identity,outpoint,role,txid) VALUES ('direct-word',?1,'funding',?1)", [txid]).unwrap();
        if !existing {
            f.db.execute("DELETE FROM tx_words WHERE txid=?1", [txid])
                .unwrap();
        }
        f.clear();
        f.seed_pending = true;
        let want = marks("word", txid, &["direct-word", "word-arm-link-funding"]);
        let seen = f.seed_marks(&want);
        let generations = || -> Vec<(String, i64)> {
            f.db.prepare("SELECT identity,generation FROM owed_dirty ORDER BY identity")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        };
        let before = generations();
        let binds: Vec<Value> = vec![
            txid.to_string().into(),
            "stale".to_string().into(),
            "chain".to_string().into(),
            10.into(),
            "root".to_string().into(),
            10.into(),
            "00".to_string().into(),
            "header".to_string().into(),
            Value::Null,
            Value::Null,
            3.into(),
            Value::Null,
        ];
        for fail_identity in ["direct-word", "word-arm-link-funding"] {
            f.db.execute_batch(&format!("CREATE TEMP TRIGGER fail_split_word AFTER UPDATE ON owed_dirty WHEN NEW.identity='{fail_identity}' BEGIN SELECT RAISE(ABORT,'split word fault'); END")).unwrap();
            let err =
                f.db.execute(stored::UPSERT, params_from_iter(&binds))
                    .unwrap_err();
            assert!(err.to_string().contains("split word fault"), "{err}");
            assert_eq!(
                generations(),
                before,
                "both triggers' generations must roll back"
            );
            let word: Option<(String, i64)> =
                f.db.query_row(
                    "SELECT word,updated_at FROM tx_words WHERE txid=?1",
                    [txid],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .unwrap();
            assert_eq!(word, existing.then(|| ("mined".into(), 2)));
            f.db.execute_batch("DROP TRIGGER fail_split_word").unwrap();
        }
        f.execute(stored::UPSERT, binds);
        f.check_marks("both split triggers commit", &want, seen)
            .unwrap();
    }
}

struct Shadow<'a>(&'a Fixture);
#[async_trait(?Send)]
impl ShadowDb for Shadow<'_> {
    async fn columns(&self, table: &str) -> Result<Vec<ColumnInfo>, String> {
        let mut stmt = self
            .0
            .db
            .prepare(&format!("PRAGMA table_info(\"{table}\")"))
            .unwrap();
        Ok(stmt
            .query_map([], |r| {
                Ok(ColumnInfo {
                    name: r.get(1)?,
                    ty: r.get(2)?,
                    notnull: r.get(3)?,
                    dflt_value: r.get(4)?,
                })
            })
            .unwrap()
            .map(Result::unwrap)
            .collect())
    }
    async fn count(&self, table: &str, key: &str, txid: &str) -> Result<u64, String> {
        self.0
            .db
            .query_row(
                &format!("SELECT COUNT(*) FROM \"{table}\" WHERE \"{key}\" = ?1"),
                [txid],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())
    }
    async fn vouts(&self, table: &str, txid: &str) -> Result<Vec<u32>, String> {
        let mut stmt = self
            .0
            .db
            .prepare(&format!(
                "SELECT outputIndex FROM \"{table}\" WHERE txid = ?1"
            ))
            .unwrap();
        Ok(stmt
            .query_map([txid], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect())
    }
    async fn exec(&self, sql: &str, binds: Vec<QVal>) -> Result<(), String> {
        let mut stmt = self.0.db.prepare(sql).map_err(|e| e.to_string())?;
        stmt.execute(params_from_iter(binds.iter().map(value)))
            .map_err(|e| e.to_string())?;
        self.0.programs.borrow_mut().push((
            "shadow move/readmission".into(),
            sql.into(),
            stmt.get_status(rusqlite::StatementStatus::MemUsed),
            stmt.get_status(rusqlite::StatementStatus::VmStep),
            stmt.get_status(rusqlite::StatementStatus::FullscanStep),
        ));
        Ok(())
    }
    async fn query_i64(&self, sql: &str, binds: Vec<QVal>) -> Result<Option<i64>, String> {
        self.0
            .db
            .query_row(sql, params_from_iter(binds.iter().map(value)), |r| r.get(0))
            .optional()
            .map(|v| v.flatten())
            .map_err(|e| e.to_string())
    }
}

fn run<F: std::future::Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match future.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(v) => v,
        _ => panic!("SQLite does not wait"),
    }
}

fn eviction_paths(f: &Fixture) -> Result<(), String> {
    f.check(
        "open eviction",
        admit_fast::OPEN_EVICTION_MARKER_SQL,
        vec![
            "pot".to_string().into(),
            "rejected".to_string().into(),
            4000.into(),
            Value::Null,
        ],
        marks("eviction", "pot", &["alice", "bob"]),
    )?;
    let mut want = marks("pot", "pot:0", &["alice", "bob"]);
    want.extend(marks("party", "party-a", &["alice"]));
    want.extend(marks("party", "party-b", &["bob"]));
    want.extend(marks("party", "filed:party", &["alice"]));
    want.sort();
    f.clear();
    let seen = f.seed_marks(&want);
    let moved = run(admit_fast::shadow_move_passes(
        &Shadow(f),
        "pot",
        "rejected",
        4000,
        false,
    ));
    assert!(moved.incomplete.is_empty(), "{:?}", moved.incomplete);
    f.check_marks("eviction shadow move", &want, seen)?;
    let columns = run(Shadow(f).columns("pot_records")).unwrap();
    f.check(
        "eviction releases hops",
        &admit_fast::release_pot_spends_sql(&columns),
        vec!["pot".to_string().into()],
        marks("pot", "hop:0", &["alice"]),
    )?;
    let released = serde_json::to_string(&vec![admit_fast::ReleasedSpend {
        table: "pot_records".into(),
        txid: "hop".into(),
        vout: 0,
    }])
    .unwrap();
    f.check(
        "close eviction after shadow move",
        admit_fast::CLOSE_EVICTION_MARKER_SQL,
        vec![
            "pot".to_string().into(),
            "rejected".to_string().into(),
            4000.into(),
            5.into(),
            released.into(),
        ],
        marks("eviction", "pot", &["alice", "bob"]),
    )?;
    // D2-OWED-FOLD-8's writer statement (the overlay's eviction writer and the backfill's evidence phase, pinned equal):
    // the closed eviction's JOIN bytes do not read, so its released hop is named for each verified twin seat (alice's;
    // bob's twin is unverified).
    f.check(
        "released hop evidence missing",
        low_app_layer::owed_backfill::MISSING_INSERT_SQL,
        vec![
            "pot".to_string().into(),
            r#"[{"txid":"hop","vout":0}]"#.to_string().into(),
            0.into(),
        ],
        marks("hop", "hop:0", &["alice"]),
    )?;
    // The restored pot precedes its parties, so those INSERTs are independently responsible for their marks.
    let mut restored = marks("party", "party-a", &["alice"]);
    restored.extend(marks("party", "party-b", &["bob"]));
    restored.extend(marks("party", "filed:party", &["alice"]));
    restored.extend(marks("refund", "refund", &["alice", "bob", "outsider"]));
    restored.extend(marks("refund", "filed:refund", &["alice", "bob"]));
    restored.extend(marks("result", "result", &["alice", "bob"]));
    restored.extend(marks("result", "filed:result", &["alice", "bob"]));
    // bsv-low #1010: each restored party marks the pot's other seat already restored when it is a verified seat
    // (`owed_dirty_potparty_records_insert_seats`, FIX-1010-BUDGET: party-b reaches alice, alice's rows reach no one), and the restored pot the hop marker its committed keys seat
    // (`owed_dirty_pot_records_insert_seats`, a downgrade).
    restored.extend(marks("party", "party-b", &["alice"]));
    restored.extend(marks("pot", "pot:0", &["alice"]));
    restored.sort();
    f.clear();
    let seen = f.seed_marks(&restored);
    let (_, faults) = run(admit_fast::restore_twins(&Shadow(f), "pot"));
    assert!(faults.is_empty(), "{faults:?}");
    f.check_marks("readmission restore", &restored, seen)?;
    let (remark, at) = admit_fast::remark_pot_spend_sql(&columns);
    assert!(at);
    f.check(
        "readmission remarks hop",
        &remark,
        vec![
            "pot".to_string().into(),
            5000.into(),
            "hop".to_string().into(),
            0.into(),
        ],
        marks("pot", "hop:0", &["alice"]),
    )?;
    // This exact literal is the readmission's stamp, extracted at its statement rather than copied.
    let stamp = sql_literal(
        include_str!("../../overlay-cloudflare/src/admit_fast.rs"),
        "UPDATE pot_evictions SET readmittedAt = ? WHERE txid = ? AND readmittedAt IS NULL",
    );
    f.check(
        "readmission stamp",
        &stamp,
        vec![5000.into(), "pot".to_string().into()],
        marks("eviction", "pot", &["alice", "bob"]),
    )?;
    let clear = sql_literal(
        include_str!("../../overlay-cloudflare/src/admit_fast.rs"),
        "UPDATE pot_evictions SET readmittedAt = NULL WHERE txid = ?",
    );
    f.check(
        "readmission reversal",
        &clear,
        vec!["pot".to_string().into()],
        marks("eviction", "pot", &["alice", "bob"]),
    )?;
    f.check(
        "readmission stamp restored",
        &stamp,
        vec![6000.into(), "pot".to_string().into()],
        marks("eviction", "pot", &["alice", "bob"]),
    )?;
    Ok(())
}

fn more_pot_writers(f: &Fixture) -> Result<(), String> {
    let want = || marks("pot", "pot:0", &["alice", "bob"]);
    let text = |s: &str| Value::Text(s.to_string());
    f.check(
        "spend proof",
        discovery::confirm_spend_cas_sql(),
        vec![10.into(), text("pot"), 0.into(), text("settle")],
        want(),
    )?;
    f.check(
        "proof reanchor",
        discovery::reanchor_confirmed_cas_sql(),
        vec![11.into(), text("pot"), 0.into(), text("settle")],
        want(),
    )?;
    f.check(
        "height-bound proof demotion",
        discovery::demote_confirmed_at_cas_sql(),
        vec![text("pot"), 0.into(), text("settle"), 11.into()],
        want(),
    )?;
    f.check(
        "confirmed displacement",
        discovery::displace_spend_cas_sql(),
        vec![
            text("settle"),
            12.into(),
            1.into(),
            text("pot"),
            0.into(),
            text("settle"),
        ],
        want(),
    )?;
    f.check(
        "proof demotion",
        discovery::demote_confirmed_cas_sql(),
        vec![text("pot"), 0.into(), text("settle")],
        want(),
    )?;
    f.check(
        "proof relatch",
        discovery::confirm_spend_cas_sql(),
        vec![12.into(), text("pot"), 0.into(), text("settle")],
        want(),
    )?;
    f.check(
        "stale proof CAS",
        discovery::confirm_spend_cas_sql(),
        vec![12.into(), text("pot"), 0.into(), text("wrong-spender")],
        vec![],
    )?;
    f.check(
        "funding facts",
        discovery::pot_funding_facts_fill_sql(),
        vec![200.into(), 10.into(), text("pot"), 0.into()],
        want(),
    )?;
    f.check(
        "spender facts",
        discovery::spender_facts_cas_sql(),
        vec![
            text("settle"),
            200.into(),
            200.into(),
            text("settle"),
            10.into(),
            10.into(),
            text("settle"),
            text("pot"),
            0.into(),
            text("settle"),
        ],
        want(),
    )?;
    f.check(
        "spender payouts",
        discovery::spender_payouts_cas_sql(),
        vec![1000.into(), 0.into(), text("pot"), 0.into(), text("settle")],
        want(),
    )?;
    f.check(
        "block-time stamp",
        discovery::POT_BLOCK_TIME_STAMP_SQL,
        vec![1.into(), 1.into(), text("pot")],
        want(),
    )?;
    Ok(())
}

#[test]
fn owed893_every_production_source_statement_marks_only_its_subjects() {
    paths(&Fixture::new(None)).unwrap();
}

#[test]
fn owed893_every_source_statement_advances_its_pending_marks() {
    let mut f = Fixture::new(None);
    f.seed_pending = true;
    paths(&f).unwrap();
}

#[test]
fn owed893_a_pot_arriving_after_its_hops_marks_the_linked_subject_without_trigger_ordering() {
    let f = Fixture::new(None);
    let mut hp = hop();
    hp.identity = "carol".into();
    let query = discovery::hopparty_write::hopparty_insert_query(&hp, 1);
    let mut binds: Vec<_> = query.query().params().iter().map(value).collect();
    // The admission's actual last bind is its signature verdict. Supply a verified marker to exercise links.
    *binds.last_mut().unwrap() = 1.into();
    f.execute(query.query().sql(), binds);
    f.execute(discovery::store_record_sql(), pot_binds("hop", "p2pkh"));
    f.execute(
        discovery::MARK_SPENT_IF_UNPOINTED_SQL,
        vec![
            Value::Text("pot".into()),
            1.into(),
            Value::Text("hop".into()),
            0.into(),
        ],
    );
    f.check(
        "pot arrives after hop and marker",
        discovery::store_record_sql(),
        pot_binds("pot", "covenant"),
        marks("pot", "pot:0", &["carol"]),
    )
    .unwrap();
    assert_eq!(
        f.db.query_row("SELECT COUNT(*) FROM hop_pot_links", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    f.check(
        "linked subject on pot update",
        discovery::pot_funding_facts_fill_sql(),
        vec![200.into(), 10.into(), Value::Text("pot".into()), 0.into()],
        marks("pot", "pot:0", &["carol"]),
    )
    .unwrap();
}

#[test]
fn owed893_each_source_trigger_removed_or_not_advanced_alone_turns_the_production_writes_red() {
    let f = Fixture::new(None);
    let names: Vec<String> = f.db.prepare("SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'owed_dirty_%' ORDER BY name").unwrap()
        .query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    assert_eq!(
        names.len(),
        51,
        "SEAT-MARK-1282's one (a pot row's spend or bytes-step columns written reach the seats bound by committed key alone); fifteen source tables (released_hop_evidence_missing, D2-OWED-FOLD-8's, the fifteenth), refusal UPSERT's UPDATE and two word triggers per verb; FIX-1001's three (transactions' proof insert and update, a hop row's markerless filers); FIX-1010's fourteen (hand markers insert and update, proof markers, proof posts, the result re-latch, a transaction deleted, a party's other seats on insert and update, the seat derivation's pot insert, update and delete and its bytes, the word and spender-bytes sweeps); OWED-1173's two (a filed sweep's pot_beefs proof stored verified, and latched or withdrawn); OWED-1184's two (a word and a spender's bytes deleted reach the seats the index pointer names; the bytes' trigger, since fold 2, also the belt's evidence and an evicted pointer)"
    );
    for name in names {
        let err = paths(&Fixture::new(Some(&name)))
            .expect_err(&format!("{name} removed but every write stayed green"));
        assert!(
            err.contains("dirty marks"),
            "the missing trigger must lose a mark: {err}"
        );
        println!("RED {name}: {err}");

        let mut f = Fixture::new(None);
        f.seed_pending = true;
        let trigger: String =
            f.db.query_row(
                "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?1",
                [&name],
                |r| r.get(0),
            )
            .unwrap();
        assert!(trigger.contains("generation=excluded.generation"));
        let stuck = trigger.replace(
            "generation=excluded.generation",
            "generation=owed_dirty.generation",
        );
        f.db.execute_batch(&format!("DROP TRIGGER {name}; {stuck}"))
            .unwrap();
        let err = paths(&f).expect_err(&format!(
            "{name} stopped advancing but every write stayed green"
        ));
        assert!(err.contains("dirty marks kept generation"), "{err}");
        println!("RED non-advancing {name}: {err}");
    }
}

#[test]
fn owed893_a_faulted_source_statement_leaves_neither_its_write_nor_a_dirty_mark() {
    let f = Fixture::new(None);
    f.query(discovery::potparty_write::potparty_insert_query(&seat("alice", "party-a"), 1).query());
    f.execute(discovery::store_record_sql(), pot_binds("pot", "covenant"));
    f.clear();
    f.db.execute_batch("CREATE TEMP TRIGGER fail_dirty AFTER INSERT ON owed_dirty BEGIN SELECT RAISE(ABORT,'dirty fault'); END;").unwrap();
    let sql = discovery::mark_spent_sql(false, false);
    let binds = vec![
        "settle".to_string().into(),
        "settle".to_string().into(),
        1.into(),
        1.into(),
        "pot".to_string().into(),
        0.into(),
    ];
    let err = f.db.execute(sql, params_from_iter(&binds)).unwrap_err();
    assert!(err.to_string().contains("dirty fault"), "{err}");
    assert_eq!(
        f.db.query_row("SELECT spent FROM pot_records WHERE txid='pot'", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap(),
        0
    );
    assert!(f.got().is_empty());
    f.db.execute_batch("DROP TRIGGER fail_dirty").unwrap();
    f.check(
        "same source write succeeds",
        sql,
        binds,
        marks("pot", "pot:0", &["alice"]),
    )
    .unwrap();
}

#[test]
fn owed893_a_faulted_remark_rolls_back_the_source_and_generation() {
    let f = Fixture::new(None);
    let party = seat("alice", "party-a");
    f.query(discovery::potparty_write::potparty_insert_query(&party, 1).query());
    let before: (i64, i64) =
        f.db.query_row("SELECT generation,markedAtMs FROM owed_dirty", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    f.db.execute_batch("CREATE TEMP TRIGGER fail_remark AFTER UPDATE ON owed_dirty BEGIN SELECT RAISE(ABORT,'remark fault'); END;").unwrap();
    let err =
        f.db.execute(
            "UPDATE potparty_records SET createdAt=2 WHERE txid='party-a'",
            [],
        )
        .unwrap_err();
    assert!(err.to_string().contains("remark fault"), "{err}");
    assert_eq!(
        f.db.query_row(
            "SELECT createdAt FROM potparty_records WHERE txid='party-a'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    let after: (i64, i64) =
        f.db.query_row("SELECT generation,markedAtMs FROM owed_dirty", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(
        after, before,
        "the failed source write must leave the old mark intact"
    );
    f.db.execute_batch("DROP TRIGGER fail_remark").unwrap();
    let written_at = database_now_ms(&f.db);
    f.db.execute(
        "UPDATE potparty_records SET createdAt=2 WHERE txid='party-a'",
        [],
    )
    .unwrap();
    let after: (i64, i64) =
        f.db.query_row("SELECT generation,markedAtMs FROM owed_dirty", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert!(after.0 > before.0);
    assert!(
        (written_at..=database_now_ms(&f.db)).contains(&after.1),
        "a successful re-mark uses its write time, not createdAt=2"
    );
}

#[test]
fn owed893_a_word_upsert_advances_a_coalesced_generation() {
    let f = Fixture::new(None);
    f.query(discovery::potparty_write::potparty_insert_query(&seat("alice", "party-a"), 1).query());
    f.execute(discovery::store_record_sql(), pot_binds("pot", "covenant"));
    f.clear();
    let mut seen = 0;
    for (word, at) in [("seen", 1), ("mined", 2), ("stale", 3)] {
        let written_at = database_now_ms(&f.db);
        f.execute(
            low_app_layer::tracker_host::stored::UPSERT,
            vec![
                Value::Text("pot".into()),
                Value::Text(word.into()),
                Value::Text("chain".into()),
                10.into(),
                Value::Text("root".into()),
                10.into(),
                Value::Text("00".into()),
                Value::Text("header".into()),
                Value::Null,
                Value::Null,
                at.into(),
                Value::Null,
            ],
        );
        assert_eq!(f.got(), marks("word", "pot", &["alice"]));
        let (generation, marked_at): (i64, i64) =
            f.db.query_row("SELECT generation,markedAtMs FROM owed_dirty", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert!(
            generation > seen,
            "re-mark generation {generation} must be newer than {seen}"
        );
        assert!(
            (written_at..=database_now_ms(&f.db)).contains(&marked_at),
            "the word mark uses its write time, not updated_at={at}"
        );
        seen = generation;
    }
}

#[test]
fn owed893_a_judges_seen_generation_delete_leaves_the_newer_mark() {
    let f = Fixture::new(None);
    let party = seat("alice", "party-a");
    f.query(discovery::potparty_write::potparty_insert_query(&party, 1).query());
    let seen: i64 =
        f.db.query_row(
            "SELECT MAX(generation) FROM owed_dirty WHERE identity='alice' AND gameId='game'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    f.query(discovery::potparty_write::potparty_relatch_query(&party).query());
    f.db.execute(
        "DELETE FROM owed_dirty WHERE identity=?1 AND gameId=?2 AND generation<=?3",
        rusqlite::params!["alice", "game", seen],
    )
    .unwrap();
    assert_eq!(
        f.got(),
        marks("party", "party-a", &["alice"]),
        "the judge must leave the concurrent re-mark pending"
    );
}

#[test]
fn owed893_a_drained_queue_never_reuses_a_generation() {
    let f = Fixture::new(None);
    let party = seat("alice", "party-a");
    f.query(discovery::potparty_write::potparty_insert_query(&party, 1).query());
    let seen: i64 =
        f.db.query_row("SELECT MAX(generation) FROM owed_dirty", [], |r| r.get(0))
            .unwrap();
    f.clear();
    f.query(discovery::potparty_write::potparty_relatch_query(&party).query());
    let generation: i64 =
        f.db.query_row("SELECT MAX(generation) FROM owed_dirty", [], |r| r.get(0))
            .unwrap();
    assert!(
        generation > seen,
        "drained generation {seen} must never be reused: {generation}"
    );
}

#[test]
fn owed893_a_moved_pot_key_marks_both_old_and_new_subjects() {
    let f = Fixture::new(None);
    let a = seat("alice", "party-a");
    let mut b = seat("bob", "party-b");
    b.pot_txid = "pot-new".into();
    for party in [&a, &b] {
        f.query(discovery::potparty_write::potparty_insert_query(party, 1).query());
    }
    f.execute(discovery::store_record_sql(), pot_binds("pot", "covenant"));
    let mut want = marks("pot", "pot:0", &["alice"]);
    want.extend(marks("pot", "pot-new:0", &["bob"]));
    want.sort();
    // Production keeps this key fixed; the design also requires OLD and NEW keys to be covered.
    f.check(
        "pot key moved",
        "UPDATE pot_records SET txid=?1 WHERE txid=?2 AND outputIndex=0",
        vec![Value::Text("pot-new".into()), Value::Text("pot".into())],
        want,
    )
    .unwrap();
}

/// Includes every existing trigger, the production UPSERT's two programs and the shadow move.
/// The fleet has 14,719 pots, 7,549 hop markers and 27,000 network witnesses.
#[test]
fn owed893_five_plus_two_word_triggers_keep_source_programs_below_384_kib() {
    const PREPARED_MAX: i32 = 384 * 1024;
    const VM_MAX: i32 = 4096;
    const SCAN_MAX: i32 = 8; // Small shadow twins; source-table lookups take zero fullscan steps.
    let trigger = bsv_overlay_cloudflare::derived_owed::POT_UPDATE;
    for index in [
        "idx_potparty_pot",
        "idx_hopparty_hop",
        "idx_hop_pot_links_pot",
        "idx_pot_spending_lower",
    ] {
        assert!(
            trigger.contains(&format!("INDEXED BY {index}")),
            "a missing {index} hint is a cost regression"
        );
    }
    let f = Fixture::new(None);
    f.db.execute_batch("BEGIN").unwrap();
    for row in d1_fleet::rows(1_790_000_000) {
        d1_fleet::execute_row(&f.db, &row);
    }
    f.db.execute_batch("COMMIT").unwrap();
    paths(&f).unwrap();
    let mut pending = Fixture::new(None);
    pending.seed_pending = true;
    pending.db.execute_batch("BEGIN").unwrap();
    for row in d1_fleet::rows(1_790_000_000) {
        d1_fleet::execute_row(&pending.db, &row);
    }
    pending.db.execute_batch("COMMIT").unwrap();
    paths(&pending).unwrap();
    let measured: Vec<_> = f
        .programs
        .borrow()
        .iter()
        .chain(pending.programs.borrow().iter())
        .cloned()
        .collect();
    for (label, _, memory, steps, scans) in measured.iter() {
        println!("{label}: {memory} prepared bytes, {steps} VM steps, {scans} fullscan steps");
    }
    let peak = measured.iter().map(|m| m.2).max().unwrap();
    let peak_label = &measured.iter().max_by_key(|m| m.2).unwrap().0;
    let vm_peak = measured.iter().map(|m| m.3).max().unwrap();
    let scan_peak = measured.iter().map(|m| m.4).max().unwrap();
    println!("PEAK: {peak} prepared bytes at {peak_label}, {vm_peak} VM steps, {scan_peak} fullscan steps");
    assert!(
        peak <= PREPARED_MAX,
        "{peak} prepared bytes, ceiling {PREPARED_MAX}"
    );
    assert!(vm_peak <= VM_MAX, "{vm_peak} VM steps, ceiling {VM_MAX}");
    assert!(
        scan_peak <= SCAN_MAX,
        "{scan_peak} fullscan steps, ceiling {SCAN_MAX}"
    );
    drop(measured);

    // Cost RED: force the missing-hint failure mode on the real source statement and populated fleet.
    // The hint assertion above also rejects merely deleting INDEXED BY, even if SQLite happens to choose it.
    let missing = trigger.replace("INDEXED BY idx_potparty_pot", "NOT INDEXED");
    f.db.execute_batch("DROP TRIGGER owed_dirty_pot_records_update")
        .unwrap();
    f.db.execute_batch(&missing).unwrap();
    f.clear();
    let mut stmt =
        f.db.prepare(discovery::pot_funding_facts_fill_sql())
            .unwrap();
    stmt.execute(rusqlite::params![200, 10, "pot", 0]).unwrap();
    let scans = stmt.get_status(rusqlite::StatementStatus::FullscanStep);
    println!("RED forced missing party index: {scans} fullscan steps (ceiling {SCAN_MAX})");
    assert!(
        scans > SCAN_MAX,
        "the cost pin must reject a scan of the fleet"
    );
}
