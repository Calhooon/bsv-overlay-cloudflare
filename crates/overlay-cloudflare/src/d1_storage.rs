//! D1 implementation of the overlay_engine::Storage trait.
//!
//! Maps each Storage method to parameterized SQL queries against Cloudflare D1.
//! Schema defined in d1::OVERLAY_MIGRATIONS.
//!
//! Key D1 considerations:
//! - All numbers returned as f64 (cast to u32/u64/i64 as needed)
//! - BLOBs read via hex() SQL function, decoded with hex::decode()
//! - JSON arrays (outputsConsumed, consumedBy) stored as TEXT, parsed with serde_json

use overlay_engine::beef_limits;
use std::rc::Rc;

use async_trait::async_trait;
use overlay_engine::storage::{Storage, StorageError, TransactionBeef};
use overlay_engine::types::{AppliedTransaction, Outpoint, Output};
use serde::Deserialize;
use worker::D1Database;

use crate::d1::{Query, WhereBuilder};

// =============================================================================
// D1 row types (deserialization from D1 result sets)
// =============================================================================

/// Row from outputs table. D1 returns all numbers as f64.
#[derive(Deserialize)]
struct OutputRow {
    txid: String,
    #[serde(rename = "outputIndex")]
    output_index: f64,
    /// hex-encoded via `hex(outputScript)` in SQL
    #[serde(rename = "outputScript")]
    output_script: Option<String>,
    topic: String,
    satoshis: Option<f64>,
    /// JSON string of Outpoint array
    #[serde(rename = "outputsConsumed")]
    outputs_consumed: Option<String>,
    /// JSON string of Outpoint array
    #[serde(rename = "consumedBy")]
    consumed_by: Option<String>,
    /// 0 or 1 as f64
    spent: Option<f64>,
    #[serde(rename = "blockHeight")]
    block_height: Option<f64>,
    score: Option<f64>,
    /// hex-encoded BEEF from transactions table (only present when JOINed)
    #[serde(default)]
    beef: Option<String>,
}

impl OutputRow {
    fn into_output(self) -> Output {
        Output {
            txid: self.txid,
            output_index: self.output_index as u32,
            output_script: self
                .output_script
                .and_then(|h| hex::decode(h).ok())
                .unwrap_or_default(),
            satoshis: self.satoshis.unwrap_or(0.0) as u64,
            topic: self.topic,
            spent: self.spent.unwrap_or(0.0) != 0.0,
            outputs_consumed: self
                .outputs_consumed
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_default(),
            consumed_by: self
                .consumed_by
                .and_then(|s| serde_json::from_str(&s).ok())
                .unwrap_or_default(),
            // The stored BEEF by the one reader (`d1::beef_of_hex_column`). An
            // EMPTY read-back (`hex(NULL)` is '' under the LEFT JOIN when the
            // output's `transactions` row is gone, or an `X''` BLOB) stays an
            // empty BEEF here, as it always was: the engine's callers judge it
            // (the lookup skips it, the GASP and history reads refuse it in
            // their own words). Only text `hex()` never emits reads differently.
            beef: self
                .beef
                .map(|h| crate::d1::beef_of_hex_column(Some(h)).unwrap_or_default()),
            block_height: self.block_height.map(|h| h as u32),
            score: self.score,
        }
    }
}

/// Row for count queries.
#[derive(Deserialize)]
struct CountRow {
    cnt: f64,
}

/// Row for GASP sync state.
#[derive(Deserialize)]
struct SyncStateRow {
    since: f64,
}

/// Row from `gasp_peer_health` (bsv-low#302): the failure streak plus the
/// AGE of the last attempt (computed in SQL so the engine needs no clock).
#[derive(Deserialize)]
struct PeerHealthRow {
    consecutive_failures: f64,
    /// `unixepoch() - last_attempt`; NULL when `last_attempt` is NULL
    /// (defensive — the upsert always stamps it).
    #[serde(rename = "secsSince")]
    secs_since: Option<f64>,
}

/// Quiet cadence uses the storage clock and leaves failure health unchanged.
pub(crate) const PEER_CADENCE_SELECT_SQL: &str = "SELECT quiet_syncs, MAX(0, quiet_retry_at - unixepoch()) AS retry_after_secs, quiet_advert AS advertisement FROM gasp_peer_health WHERE host = ?1 AND topic = ?2";
pub(crate) const PEER_CADENCE_UPSERT_SQL: &str = "INSERT INTO gasp_peer_health (host, topic, quiet_syncs, quiet_retry_at, quiet_advert) VALUES (?1, ?2, ?3, unixepoch() + ?4, ?5) ON CONFLICT(host, topic) DO UPDATE SET quiet_syncs = ?3, quiet_retry_at = unixepoch() + ?4, quiet_advert = ?5";

/// The SHIPPED upsert behind `record_peer_sync_outcome` (bsv-low#302) —
/// a const so the real-SQLite test executes the production string. Binds:
/// `?1` host, `?2` topic, `?3` success (1/0). Success resets the streak and
/// stamps `last_success`; failure increments the streak. `last_attempt` is
/// stamped either way (the re-probe window ages from here). The backend owns
/// the clock (`unixepoch()`), matching the engine contract.
pub(crate) const PEER_HEALTH_UPSERT_SQL: &str = "INSERT INTO gasp_peer_health \
     (host, topic, consecutive_failures, last_attempt, last_success) \
     VALUES (?1, ?2, CASE WHEN ?3 THEN 0 ELSE 1 END, unixepoch(), \
             CASE WHEN ?3 THEN unixepoch() ELSE NULL END) \
     ON CONFLICT(host, topic) DO UPDATE SET \
       consecutive_failures = CASE WHEN ?3 THEN 0 ELSE consecutive_failures + 1 END, \
       last_attempt = unixepoch(), \
       last_success = CASE WHEN ?3 THEN unixepoch() ELSE last_success END";

/// The SHIPPED upsert behind `record_peer_sync_yield` (bsv-low #555, the
/// delta fold's D-M2 and the delta-2 fold's D2-M1): the YIELDLESS streak of a
/// (host, topic), `host` the peer's normalized origin. Binds: `?1` host, `?2`
/// topic, `?3` yielded (1/0), `?4` `PEER_YIELDLESS_DECAY_SECS`. A sync that
/// yielded ends the streak (count 0, both stamps NULL); one that did not adds
/// one and stamps `last_yieldless_at`, and starts a NEW streak (count 1,
/// `first_yieldless_at` now) when there was none or its last yieldless sync
/// is more than `?4` old (the decay) AND the peer is not failed
/// (`consecutive_failures = 0`; the delta-3 fold's D3-M1: the decay equals
/// the 6 h reprobe, so without that clause every probe of a peer quarantined
/// by this bound started a new streak, succeeded and lifted the quarantine;
/// the yield runs before the outcome, so the probe continues the streak and
/// fails). SQLite reads the OLD row in every `SET` expression. Returns the count and `secsSinceFirst`, the streak's age on
/// D1's clock. A new row's `last_attempt` is left NULL: the engine records
/// the attempt itself next (`PEER_HEALTH_UPSERT_SQL`), which stamps it.
pub(crate) const PEER_YIELD_UPSERT_SQL: &str = "INSERT INTO gasp_peer_health \
     (host, topic, consecutive_failures, yieldless_syncs, first_yieldless_at, last_yieldless_at) \
     VALUES (?1, ?2, 0, CASE WHEN ?3 THEN 0 ELSE 1 END, \
             CASE WHEN ?3 THEN NULL ELSE unixepoch() END, CASE WHEN ?3 THEN NULL ELSE unixepoch() END) \
     ON CONFLICT(host, topic) DO UPDATE SET \
       yieldless_syncs = CASE WHEN ?3 THEN 0 \
         WHEN last_yieldless_at IS NULL OR yieldless_syncs = 0 OR (unixepoch() - last_yieldless_at > ?4 AND consecutive_failures = 0) THEN 1 \
         ELSE yieldless_syncs + 1 END, \
       first_yieldless_at = CASE WHEN ?3 THEN NULL \
         WHEN last_yieldless_at IS NULL OR yieldless_syncs = 0 OR (unixepoch() - last_yieldless_at > ?4 AND consecutive_failures = 0) THEN unixepoch() \
         ELSE first_yieldless_at END, \
       last_yieldless_at = CASE WHEN ?3 THEN NULL ELSE unixepoch() END \
     RETURNING yieldless_syncs, (unixepoch() - first_yieldless_at) AS secsSinceFirst";

/// The SHIPPED health read (bsv-low#302). Age is computed relative in SQL
/// (`unixepoch() - last_attempt`) so wasm and the rusqlite test agree on
/// semantics without any host clock in the engine.
pub(crate) const PEER_HEALTH_SELECT_SQL: &str = "SELECT consecutive_failures, \
            (unixepoch() - last_attempt) AS secsSince \
     FROM gasp_peer_health WHERE host = ?1 AND topic = ?2";

/// Row for proof-completion scanning: a stored transaction's txid + its BEEF
/// read back as hex (`hex(beef) AS beef`, the same idiom as `OutputRow::beef`).
#[derive(Deserialize)]
struct TxBeefRow {
    txid: String,
    beef: Option<String>,
    early_gasp: u32,
}

pub(crate) const PROOF_CANDIDATES_SQL: &str = "SELECT txid, hex(beef) AS beef,
    CASE WHEN admission_origin='gasp' AND created_at>unixepoch()-?1 THEN 1 ELSE 0 END AS early_gasp
    FROM transactions WHERE has_proof=0 AND retired_ms IS NULL
      AND (admission_origin='gasp' OR created_at IS NULL OR created_at<=unixepoch()-?1)
    ORDER BY RANDOM() LIMIT ?2";

/// The two `transactions` upsert statements, factored so the real-SQLite
/// tier executes the SHIPPED strings (a transcribed copy could drift).
///
/// INSERT OR REPLACE deletes-and-reinserts, so every column not listed
/// silently NULLs — `created_at` preserve-or-stamps (#228, the backstop age
/// anchor) and `retired_ms`/`retired_reason` PRESERVE (INCIDENT
/// D1-CALLBACK-FLOOD 2026-09-01: a re-present of a retired tx must not
/// un-retire it and re-open the retry loops; a genuine revival heals via a
/// verified proof, and has_proof=1 outranks the latch at every consumer).
///
/// `INSERT_OUTPUT_TX_SQL` binds: ?1 txid, ?2 beef (admit path — forces
/// has_proof = 0, see the call-site doc). `UPDATE_TX_BEEF_SQL` binds: ?1
/// txid, ?2 beef, ?3 has_proof (the verified-stitch path) — and CONFIRM
/// BEATS THE LATCH: a stitch that lands has_proof = 1 clears the retire
/// columns (the pot_beefs #2b rule, mirrored) so a false retire self-heals.
/// A page's applied state (engine 0.2.2): `?1` topic, `?2` a JSON array of
/// txids.
pub(crate) const APPLIED_OF_TXIDS_SQL: &str = "SELECT txid FROM applied_transactions WHERE topic = ?1 AND txid IN (SELECT value FROM json_each(?2))";
pub(crate) const INSERT_OUTPUT_TX_SQL: &str =
    "INSERT OR REPLACE INTO transactions (txid, beef, has_proof, created_at, retired_ms, retired_reason, proofHeight, admission_origin) \
     VALUES (?1, ?2, 0, COALESCE((SELECT created_at FROM transactions WHERE txid = ?1), unixepoch()), \
             (SELECT retired_ms FROM transactions WHERE txid = ?1), \
             (SELECT retired_reason FROM transactions WHERE txid = ?1), NULL, COALESCE((SELECT admission_origin FROM transactions WHERE txid=?1), 'submit'))";
/// The GASP finalization path records that no broadcaster callback is expected.
pub(crate) const INSERT_OUTPUT_TX_GASP_SQL: &str =
    "INSERT OR REPLACE INTO transactions (txid, beef, has_proof, created_at, retired_ms, retired_reason, proofHeight, admission_origin) \
     VALUES (?1, ?2, 0, COALESCE((SELECT created_at FROM transactions WHERE txid = ?1), unixepoch()), \
             (SELECT retired_ms FROM transactions WHERE txid = ?1), \
             (SELECT retired_reason FROM transactions WHERE txid = ?1), NULL, 'gasp')";
/// bsv-low M19 round 2 (review M4): `?4` = the block height the stitched
/// bump anchors the tx to (the sweep's transactions leg windows by it), NULL
/// when the write carries no proof.
pub const UPDATE_TX_BEEF_SQL: &str =
    "INSERT OR REPLACE INTO transactions (txid, beef, has_proof, created_at, retired_ms, retired_reason, proofHeight, admission_origin) \
     VALUES (?1, ?2, ?3, COALESCE((SELECT created_at FROM transactions WHERE txid = ?1), unixepoch()), \
             CASE WHEN ?3 = 1 THEN NULL ELSE (SELECT retired_ms FROM transactions WHERE txid = ?1) END, \
             CASE WHEN ?3 = 1 THEN NULL ELSE (SELECT retired_reason FROM transactions WHERE txid = ?1) END, ?4, COALESCE((SELECT admission_origin FROM transactions WHERE txid=?1), 'submit'))";

/// The consumed-by write-back of an ANCESTOR's proof (lane COINBASE-100,
/// Part B): the row's bytes alone, its `has_proof`, `proofHeight` and
/// retire columns kept as they were (a bump the row's BEEF already carried
/// for itself was not verified by this write). Binds: ?1 txid, ?2 beef. A row
/// that is gone is not created.
pub const UPDATE_TX_BEEF_KEEPING_PROOF_SQL: &str =
    "UPDATE transactions SET beef = ?2 WHERE txid = ?1";

/// The revalidation sweep's transactions leg (bsv-low M19 round 2, review
/// M4): PROVEN rows anchored in a height window, newest first, keyed by
/// rowid for the cursor; backed by `idx_transactions_proven_height`. Bind
/// order: lo, hi.
pub(crate) fn transactions_proven_head_sql(limit: u64) -> String {
    format!(
        "SELECT rowid AS rowKey, proofHeight, txid, hex(beef) AS beef FROM transactions \
         WHERE has_proof = 1 AND proofHeight BETWEEN ? AND ? \
         ORDER BY proofHeight DESC, rowid DESC LIMIT {limit}"
    )
}

/// The leg's continuation at the cursor's height. Bind order: height, rowid.
pub(crate) fn transactions_proven_same_height_sql(limit: u64) -> String {
    format!(
        "SELECT rowid AS rowKey, proofHeight, txid, hex(beef) AS beef FROM transactions \
         WHERE has_proof = 1 AND proofHeight = ? AND rowid < ? \
         ORDER BY rowid DESC LIMIT {limit}"
    )
}

/// A refuted stitched bump: `has_proof = 0` is the engine's own re-fetch
/// cue (`complete_missing_proofs` re-verifies the stored bump, refetches a
/// canonical one and re-stitches). Bytes and the anchor stay.
pub const TRANSACTION_UNPROVE_SQL: &str = "UPDATE transactions SET has_proof = 0 WHERE txid = ?";

/// The anchored fast-path latch (bsv-low M19 R2 round 3, review MED-2): flip
/// `has_proof = 1` AND record the block height the just-verified bump names
/// (`proofHeight = COALESCE(?1, proofHeight)`, so a height-less caller keeps
/// a held anchor), clearing the retire latch like `mark_transaction_proven`.
/// Bind order: ?1 proofHeight (or NULL), ?2 txid.
pub const MARK_TX_PROVEN_AT_SQL: &str =
    "UPDATE transactions SET has_proof = 1, retired_ms = NULL, retired_reason = NULL, \
         proofHeight = COALESCE(?1, proofHeight) \
     WHERE txid = ?2";

/// Rebroadcast-backstop candidate row: TxBeefRow + the `rebroadcast_state`
/// attempt ledger (LEFT JOIN — NULL = never attempted). D1 returns numeric
/// columns as f64 (codebase convention).
#[derive(Deserialize)]
struct RebroadcastCandidateRow {
    txid: String,
    beef: Option<String>,
    attempts: Option<f64>,
    last_ms: Option<f64>,
}

/// One rebroadcast-backstop candidate with its attempt history (INCIDENT
/// D1-CALLBACK-FLOOD 2026-09-01: candidacy is now attempt-bounded — see
/// `proof_fetcher::rebroadcast_eligible`).
pub struct RebroadcastCandidate {
    /// The transaction and its BEEF.
    pub tx: TransactionBeef,
    /// Prior recorded attempts (0 = never attempted).
    pub attempts: i64,
    /// Wall-clock ms of the last recorded attempt (0 = never).
    pub last_ms: i64,
}

// =============================================================================
// SQL fragments
// =============================================================================

const OUTPUT_COLS: &str = "\
    o.txid, o.outputIndex, hex(o.outputScript) as outputScript, \
    o.topic, o.satoshis, o.outputsConsumed, o.consumedBy, \
    o.spent, o.blockHeight, o.score";

const OUTPUT_COLS_BEEF: &str = "\
    o.txid, o.outputIndex, hex(o.outputScript) as outputScript, \
    o.topic, o.satoshis, o.outputsConsumed, o.consumedBy, \
    o.spent, o.blockHeight, o.score, hex(t.beef) as beef";

const FROM_OUTPUTS: &str = "FROM outputs o";
const FROM_OUTPUTS_BEEF: &str = "FROM outputs o LEFT JOIN transactions t ON o.txid = t.txid";

// =============================================================================
// D1Storage
// =============================================================================

/// Cloudflare D1 implementation of the overlay_engine Storage trait.
pub struct D1Storage {
    db: Rc<D1Database>,
}

impl D1Storage {
    /// An engine storage over the D1 database `db`.
    pub fn new(db: Rc<D1Database>) -> Self {
        Self { db }
    }

    fn select_outputs(include_beef: bool) -> String {
        if include_beef {
            format!("SELECT {OUTPUT_COLS_BEEF} {FROM_OUTPUTS_BEEF}")
        } else {
            format!("SELECT {OUTPUT_COLS} {FROM_OUTPUTS}")
        }
    }

    /// The statements of `insert_output_with_origin`, in order: the output
    /// row, then its transaction's BEEF when one is given (engine 0.2.2: the
    /// same statements whether run one at a time or in a page's batch).
    fn output_queries(output: &Output, gasp: bool) -> Vec<Query> {
        // INSERT OR IGNORE: dedup on (txid, outputIndex, topic) unique index
        let mut queries = Vec::with_capacity(2);
        queries.push(
            Query::new(
                "INSERT OR IGNORE INTO outputs \
             (txid, outputIndex, outputScript, topic, satoshis, \
              outputsConsumed, consumedBy, spent, blockHeight, score) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&*output.txid)
            .bind(output.output_index)
            .bind(output.output_script.as_slice())
            .bind(&*output.topic)
            .bind(output.satoshis)
            .bind(serde_json::to_string(&output.outputs_consumed).unwrap_or_else(|_| "[]".into()))
            .bind(serde_json::to_string(&output.consumed_by).unwrap_or_else(|_| "[]".into()))
            .bind(output.spent)
            .bind(output.block_height.map(|h| h as i64))
            .bind(output.score.unwrap_or(0.0)),
        );

        // Upsert BEEF into transactions table if provided
        // Upsert the BEEF. `INSERT OR IGNORE` silently kept an EMPTY/short
        // pre-existing row, so a later insert of the REAL BEEF was dropped and
        // the tx stayed un-hydrated → the lookup returned an empty-BEEF row →
        // a fresh LOW table was undecodable/invisible to opponents (the
        // "vanishing table", 2026-07-11). Overwrite only when the incoming BEEF
        // is longer (never clobber a good row with a shorter/empty one).
        if let Some(ref beef) = output.beef {
            if !beef.is_empty() {
                // OR REPLACE (matching update_transaction_beef below), NOT
                // OR IGNORE: IGNORE silently kept an empty/short pre-existing
                // row so the real BEEF was dropped and the tx stayed
                // un-hydrated. The `!beef.is_empty()` guard means we only ever
                // write a real BEEF here, so REPLACE can never clobber a good
                // row with an empty one.
                // ADMIT-TIME BEEFs are NEVER trusted-proven (#192/#193 FIX 3).
                // `/submit` skips SPV on historical topics, so a submitted BEEF
                // may carry a merkle bump that is unverified, or outright
                // forged. A STRUCTURAL bump here is NOT a fact, and serve-time
                // BEEF trimming trusts `has_proof`, so latching one at admit
                // would let a forged bump be trimmed on. Force `has_proof = 0`
                // ALWAYS: the VERIFYING cron pass (`complete_missing_proofs` →
                // ChainProofFetcher → chaintracks verify → `mark_transaction_proven`,
                // or a genuine bump re-verified before it flips the flag) is the
                // SOLE thing that ever latches `has_proof = 1`.
                // created_at is preserve-or-stamp (#228 backstop age anchor):
                // a REPLACE keeps the original store time so the
                // push-primary backstop's age gate measures real age.
                // retired_ms/-reason preserve too (INCIDENT D1-CALLBACK-FLOOD
                // 2026-09-01): INSERT OR REPLACE deletes-and-reinserts, so an
                // unlisted column silently NULLs: a RE-PRESENT of a retired
                // tx would un-retire it and re-open the retry loops the latch
                // exists to close. A re-present is not proof of life; a
                // genuine revival heals through the verified proof push
                // (has_proof=1 outranks the latch at every consumer).
                queries.push(
                    Query::new(if gasp {
                        INSERT_OUTPUT_TX_GASP_SQL
                    } else {
                        INSERT_OUTPUT_TX_SQL
                    })
                    .bind(&*output.txid)
                    .bind(beef.as_slice()),
                );
            }
        }

        queries
    }

    fn applied_query(tx: &AppliedTransaction) -> Query {
        Query::new("INSERT OR IGNORE INTO applied_transactions (txid, topic) VALUES (?, ?)")
            .bind(&*tx.txid)
            .bind(&*tx.topic)
    }

    /// A page's held inputs (engine 0.2.2): `?1` topic, `?2` a JSON array of
    /// `[txid, vout]`. One row per outpoint (the unique index on
    /// `(txid, outputIndex, topic)`), no BEEF.
    pub(crate) fn topic_outputs_sql() -> String {
        let base = Self::select_outputs(false);
        format!("{base} JOIN json_each(?2) wanted ON o.txid = json_extract(wanted.value, '$[0]') AND o.outputIndex = json_extract(wanted.value, '$[1]') WHERE o.topic = ?1")
    }

    pub(crate) fn served_outputs_sql() -> String {
        let base = Self::select_outputs(true);
        let served = crate::proof_window::served_predicate("?2");
        let cap = crate::proof_window::LOOKUP_WINDOW_LIMIT;
        format!("{base} LEFT JOIN proofless_watch w ON w.txid = t.txid JOIN json_each(?1) wanted ON o.txid = json_extract(wanted.value, '$[0]') AND o.outputIndex = json_extract(wanted.value, '$[1]') WHERE {served} GROUP BY o.txid, o.outputIndex LIMIT {cap}")
    }

    /// SQL for one batched-outpoint chunk (bsv-low #289): a single row-value
    /// `IN (VALUES …)` query replacing `n` individual `find_output` round
    /// trips. `n` must be ≥ 1. Factored out so the real-SQLite test below can
    /// prove the syntax against the production schema.
    fn outputs_batch_sql(include_beef: bool, n: usize) -> String {
        let base = Self::select_outputs(include_beef);
        let placeholders = vec!["(?, ?)"; n].join(", ");
        format!("{base} WHERE (o.txid, o.outputIndex) IN (VALUES {placeholders})")
    }

    /// bsv-low#273 (gate LOW-1) — the rebroadcast backstop's OWN candidate
    /// window: proofless rows aged INTO candidacy after `min_age_secs`
    /// (younger rows are healthy 0-conf traffic) and OUT of it after
    /// `max_age_secs`. Without the ceiling, permanently-dead rows (a
    /// superseded/conflicting tx that can never land) churn as candidates
    /// forever and dilute the RANDOM sample the genuinely-rescuable rows
    /// share. Aged-out rows are NEVER deleted and remain full candidates of
    /// the proof-completion passes (`find_transactions_for_proof_check`,
    /// which this deliberately does not touch) — only backstop
    /// PRESENCE-PROBE/REBROADCAST candidacy expires. NULL `created_at`
    /// (pre-migration) rows are older than any sane ceiling by construction
    /// → excluded here (same direction).
    pub async fn find_rebroadcast_candidates(
        &self,
        limit: u64,
        min_age_secs: u64,
        max_age_secs: u64,
    ) -> Result<Vec<RebroadcastCandidate>, StorageError> {
        let sql = Self::rebroadcast_candidates_sql(limit, min_age_secs, max_age_secs);
        let rows: Vec<RebroadcastCandidateRow> =
            Query::new(sql).fetch_all(&self.db).await.map_err(d1_err)?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                crate::d1::beef_of_hex_column(r.beef).map(|beef| RebroadcastCandidate {
                    tx: TransactionBeef {
                        txid: r.txid,
                        beef,
                        early_gasp: false,
                    },
                    attempts: r.attempts.unwrap_or(0.0) as i64,
                    last_ms: r.last_ms.unwrap_or(0.0) as i64,
                })
            })
            .collect())
    }

    /// The shipped SQL behind [`Self::find_rebroadcast_candidates`] —
    /// factored out so the real-SQLite test executes the SHIPPED string
    /// against the production schema.
    ///
    /// INCIDENT D1-CALLBACK-FLOOD 2026-09-01: two additions. (1) RETIRED rows
    /// (`retired_ms` latched on corroborated network-death) leave candidacy —
    /// the 11 UTXO_SPENT double-spends were re-presented every 15 min for up
    /// to 14 days because nothing could ever say "dead". (2) The
    /// `rebroadcast_state` attempt ledger rides along so the caller can gate
    /// on attempts + spacing (`rebroadcast_eligible`) — retry-forever was the
    /// incident's architecture smell, and the bound lives with the candidacy.
    fn rebroadcast_candidates_sql(limit: u64, min_age_secs: u64, max_age_secs: u64) -> String {
        format!(
            "SELECT t.txid, hex(t.beef) as beef, rs.attempts AS attempts, rs.last_ms AS last_ms \
             FROM transactions t \
             LEFT JOIN rebroadcast_state rs ON rs.txid = t.txid \
             WHERE t.has_proof = 0 \
               AND t.retired_ms IS NULL \
               AND t.created_at IS NOT NULL \
               AND t.created_at <= unixepoch() - {min_age_secs} \
               AND t.created_at >= unixepoch() - {max_age_secs} \
             ORDER BY t.created_at DESC LIMIT {limit}"
        )
    }

    /// INCIDENT D1-CALLBACK-FLOOD 2026-09-01 — record one rebroadcast attempt
    /// for `txid` (upsert: attempts increments, last_ms/last_outcome move).
    /// Best-effort: a lost write costs one extra future attempt, and the
    /// attempt cap still holds on the next recorded one.
    pub async fn record_rebroadcast_attempt(&self, txid: &str, outcome: &str) {
        let q = Query::new(
            "INSERT INTO rebroadcast_state (txid, attempts, last_ms, last_outcome) \
             VALUES (?, 1, ?, ?) \
             ON CONFLICT(txid) DO UPDATE SET \
                 attempts = rebroadcast_state.attempts + 1, \
                 last_ms = excluded.last_ms, \
                 last_outcome = excluded.last_outcome",
        )
        .bind(txid)
        .bind(js_sys::Date::now())
        .bind(outcome);
        if let Err(e) = q.execute(&self.db).await {
            worker::console_log!("[rebroadcast-backstop] attempt record failed for {txid}: {e}");
        }
    }

    /// The latch `update_transaction_beef` binds (`?3`, `?4` of
    /// `UPDATE_TX_BEEF_SQL`): `txid`'s OWN bump in `beef`, its flag and the
    /// height it anchors (bsv-low M19 round 2, review M4). One function: the
    /// write and its pins read it.
    pub(crate) fn stitch_latch(txid: &str, beef: &[u8]) -> (i64, Option<f64>) {
        let has_proof = i64::from(Self::beef_has_proof(txid, beef));
        let proof_height = if has_proof == 1 {
            overlay_discovery::pot::storage::pot_beef_bump_height(txid, beef).map(|h| h as f64)
        } else {
            None
        };
        (has_proof, proof_height)
    }

    /// Parse a serialized BEEF and report whether it carries a merkle proof for
    /// `txid` (the tx's OWN proof, not an ancestor's). Used to keep the
    /// `transactions.has_proof` flag accurate on every BEEF write so the
    /// proof-completion cron (#192/#193) can enumerate only proofless rows
    /// (`WHERE has_proof = 0`) and thus reach the whole backlog without
    /// re-parsing the entire table each tick. Unparseable BEEF → `false` (treat
    /// as proofless so it stays in the candidate set, where the engine re-parses
    /// + skips defensively).
    pub(crate) fn beef_has_proof(txid: &str, beef: &[u8]) -> bool {
        // A streaming fold over the bytes about to be written: one element
        // in hand, no `Beef` built (NL-6).
        beef_limits::has_proof(beef, txid)
    }
}

fn d1_err(e: String) -> StorageError {
    StorageError::Database(e)
}

#[async_trait(?Send)]
impl Storage for D1Storage {
    // NL-6, bytes at rest: `insert_output` and `update_transaction_beef`
    // write the BEEF into the `transactions` row's blob, and the readers
    // (`find_output*` with `include_beef`) hand it back whole. D1's row bound
    // is the platform's; this crate never compares a BEEF against it, so a
    // BEEF over it surfaces as the write's own D1 error, not as a refusal of
    // ours. The route around it is the charter's: the bytes at rest in R2
    // and a reference in the row, read back through `beef_limits::fold_beef`
    // over the object's body. These two writers and those readers are the
    // sites that take the R2 binding bsv-low #585 door 3 adds (buckets
    // `low-overlay-beefs-beta` and `low-overlay-beefs`); the Worker has no
    // R2 binding at this commit and this lane adds none.
    async fn insert_output(&self, output: &Output) -> Result<(), StorageError> {
        self.insert_output_with_origin(output, false).await
    }

    async fn insert_output_with_origin(
        &self,
        output: &Output,
        gasp: bool,
    ) -> Result<(), StorageError> {
        for query in Self::output_queries(output, gasp) {
            query.execute(&self.db).await.map_err(d1_err)?;
        }
        Ok(())
    }

    /// Engine 0.2.2: a GASP page's writes in ONE `batch()`. D1 runs a batch
    /// as one transaction: a statement that fails rolls the whole batch
    /// back, so the page is admitted whole or not at all. The statements are
    /// those the one-at-a-time writers run, in the page's order; a backend
    /// statement is a lookup index row this Worker deferred (`d1::Query`).
    async fn write_batch(
        &self,
        writes: &[overlay_engine::page_batch::PageWrite],
    ) -> Result<u64, StorageError> {
        use overlay_engine::page_batch::PageWrite;
        let mut queries = Vec::new();
        for write in writes {
            match write {
                PageWrite::Output { output, gasp } => {
                    queries.extend(Self::output_queries(output, *gasp));
                }
                PageWrite::Applied(tx) => queries.push(Self::applied_query(tx)),
                PageWrite::Backend(statement) => {
                    let Some(query) = statement.downcast_ref::<Query>() else {
                        return Err(StorageError::Other(
                            "a page statement this storage did not defer".into(),
                        ));
                    };
                    queries.push(query.clone());
                }
            }
        }
        if queries.is_empty() {
            return Ok(0);
        }
        let statements = queries
            .iter()
            .map(|q| q.prepare(&self.db))
            .collect::<Result<Vec<_>, _>>()
            .map_err(d1_err)?;
        crate::d1_ledger::counted_page_batch(&self.db, statements)
            .await
            .map_err(|e| d1_err(e.to_string()))?;
        Ok(queries.len() as u64)
    }

    /// One read for a page's held inputs (engine 0.2.2): the outpoints as a
    /// JSON array of `[txid, vout]` pairs, one bound parameter however many.
    async fn find_topic_outputs(
        &self,
        topic: &str,
        outpoints: &[(String, u32)],
    ) -> Result<Vec<Output>, StorageError> {
        if outpoints.is_empty() {
            return Ok(Vec::new());
        }
        let wanted =
            serde_json::to_string(outpoints).map_err(|e| StorageError::Database(e.to_string()))?;
        let rows: Vec<OutputRow> = Query::new(Self::topic_outputs_sql())
            .bind(topic)
            .bind(wanted)
            .fetch_all(&self.db)
            .await
            .map_err(d1_err)?;
        Ok(rows.into_iter().map(OutputRow::into_output).collect())
    }

    /// One read for a page's applied state (engine 0.2.2).
    async fn find_applied_transactions(
        &self,
        topic: &str,
        txids: &[String],
    ) -> Result<Vec<String>, StorageError> {
        if txids.is_empty() {
            return Ok(Vec::new());
        }
        #[derive(Deserialize)]
        struct TxidRow {
            txid: String,
        }
        let wanted =
            serde_json::to_string(txids).map_err(|e| StorageError::Database(e.to_string()))?;
        let rows: Vec<TxidRow> = Query::new(APPLIED_OF_TXIDS_SQL)
            .bind(topic)
            .bind(wanted)
            .fetch_all(&self.db)
            .await
            .map_err(d1_err)?;
        Ok(rows.into_iter().map(|r| r.txid).collect())
    }

    async fn delete_output(
        &self,
        txid: &str,
        output_index: u32,
        topic: &str,
    ) -> Result<(), StorageError> {
        Query::new("DELETE FROM outputs WHERE txid = ? AND outputIndex = ? AND topic = ?")
            .bind(txid)
            .bind(output_index)
            .bind(topic)
            .execute(&self.db)
            .await
            .map_err(d1_err)?;

        // Clean up BEEF if no remaining outputs reference this txid
        let remaining: Option<CountRow> =
            Query::new("SELECT COUNT(*) as cnt FROM outputs WHERE txid = ?")
                .bind(txid)
                .fetch_optional(&self.db)
                .await
                .map_err(d1_err)?;

        if remaining.is_none_or(|r| r.cnt == 0.0) {
            Query::new("DELETE FROM transactions WHERE txid = ?")
                .bind(txid)
                .execute(&self.db)
                .await
                .map_err(d1_err)?;
            // FIX-1010 (bsv-low #1010): the row's trigger marked the sweeps it pays and a pot's parties
            crate::owed_events::note("beef", txid);
        }

        Ok(())
    }

    async fn mark_utxo_as_spent(
        &self,
        txid: &str,
        output_index: u32,
        topic: &str,
    ) -> Result<(), StorageError> {
        Query::new(
            "UPDATE outputs SET spent = 1 \
             WHERE txid = ? AND outputIndex = ? AND topic = ?",
        )
        .bind(txid)
        .bind(output_index)
        .bind(topic)
        .execute(&self.db)
        .await
        .map_err(d1_err)
    }

    async fn update_consumed_by(
        &self,
        txid: &str,
        output_index: u32,
        topic: &str,
        consumed_by: &[Outpoint],
    ) -> Result<(), StorageError> {
        let json = serde_json::to_string(consumed_by)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;

        Query::new(
            "UPDATE outputs SET consumedBy = ? \
             WHERE txid = ? AND outputIndex = ? AND topic = ?",
        )
        .bind(json)
        .bind(txid)
        .bind(output_index)
        .bind(topic)
        .execute(&self.db)
        .await
        .map_err(d1_err)
    }

    async fn update_transaction_beef(&self, txid: &str, beef: &[u8]) -> Result<(), StorageError> {
        // This is the proof-completion STITCH write-back of `txid`'s OWN
        // proof: every caller (`handle_new_merkle_proof`'s subject write via
        // the `/arc-ingest` callback, and `land_peer_proof`) has ALREADY
        // verified the bump for `txid` and calls here only when the stitch
        // ATTACHED it to `txid` (lane COINBASE-100, Part B), so `txid`'s own
        // bump in `beef` is the verified one. It is therefore SAFE to latch
        // has_proof from it (this is how a row legitimately flips proofless →
        // proven). A row rewritten for an ANCESTOR's proof goes through
        // `update_transaction_beef_keeping_proof`, which latches nothing.
        // Contrast `insert_output`, the untrusted ADMIT path, which always
        // writes has_proof = 0.
        let (has_proof, proof_height) = Self::stitch_latch(txid, beef);

        // INSERT OR REPLACE — txid is PRIMARY KEY, so this upserts.
        // created_at is preserve-or-stamp (#228): the stitch keeps the row's
        // original first-store time (age stays real for the backstop gate).
        // retired_ms/-reason preserve too (INCIDENT D1-CALLBACK-FLOOD
        // 2026-09-01: REPLACE deletes-and-reinserts — see `insert_output`).
        // A verified stitch that lands has_proof=1 makes the kept latch
        // irrelevant at every consumer (has_proof outranks it), so
        // preserving is safe even on the revival path.
        Query::new(UPDATE_TX_BEEF_SQL)
            .bind(txid)
            .bind(beef)
            .bind(has_proof)
            .bind(proof_height.map_or(crate::d1::QVal::Null, crate::d1::QVal::Float))
            .execute(&self.db)
            .await
            .map_err(d1_err)?;
        // bsv-low #1001 (FIX-1001): a stitch that lands the proof is the owed event of the transaction's proof (the
        // `transactions` trigger's pair: a filed sweep's `index-proof`), published at the invocation's flush point
        if has_proof == 1 {
            crate::owed_events::note("beef", txid);
        }
        Ok(())
    }

    async fn update_transaction_beef_keeping_proof(
        &self,
        txid: &str,
        beef: &[u8],
    ) -> Result<(), StorageError> {
        // An ancestor's proof stitched in: the bytes alone (lane
        // COINBASE-100, Part B). No proof moved for `txid`, so no owed event.
        Query::new(UPDATE_TX_BEEF_KEEPING_PROOF_SQL)
            .bind(txid)
            .bind(beef)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn mark_transaction_proven_at(
        &self,
        txid: &str,
        height: Option<u64>,
    ) -> Result<(), StorageError> {
        // bsv-low M19 R2 round 3 (review MED-2): the fast path (a stored BEEF
        // whose own bump just chaintracks-re-verified) records the anchor
        // height so the revalidation sweep's transactions leg can window the
        // row — the plain `mark_transaction_proven` left every fast-path row
        // anchorless, in no window forever.
        Query::new(MARK_TX_PROVEN_AT_SQL)
            .bind(
                height
                    .map(|h| h as f64)
                    .map_or(crate::d1::QVal::Null, crate::d1::QVal::Float),
            )
            .bind(txid)
            .execute(&self.db)
            .await
            .map_err(d1_err)?;
        // bsv-low #1001 (FIX-1001): the latch is the owed event of the transaction's proof (the `transactions` pair)
        crate::owed_events::note("beef", txid);
        // bsv-low #451 (the second gate's MEDIUM-3b): confirm beats the latch — and the verdict memo
        Query::new(crate::proof_fetcher::TX_ANY_VERDICT_DELETE_SQL)
            .bind(txid)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn mark_transaction_proven(&self, txid: &str) -> Result<(), StorageError> {
        // Lightweight flag-flip — NO BEEF rewrite (#192/#193). The
        // proof-completion cron calls this when a scanned candidate ALREADY
        // carries a valid proof but its has_proof flag is still 0 (e.g. a row
        // written before migration added the column, which defaulted every
        // existing row to 0). Without this the row is returned by
        // find_transactions_for_proof_check every tick and skipped, clogging the
        // LIMIT-n candidate window. Idempotent: re-running on a proven row is a
        // no-op.
        // Confirm beats the retire latch (INCIDENT D1-CALLBACK-FLOOD
        // 2026-09-01 — the pot_beefs #2b rule, mirrored): a verified proof
        // clears `retired_ms` so a false retire self-heals here too.
        Query::new(
            "UPDATE transactions SET has_proof = 1, retired_ms = NULL, retired_reason = NULL \
             WHERE txid = ?",
        )
        .bind(txid)
        .execute(&self.db)
        .await
        .map_err(d1_err)?;
        // bsv-low #1001 (FIX-1001): the latch is the owed event of the transaction's proof (the `transactions` pair)
        crate::owed_events::note("beef", txid);
        // bsv-low #451 (the second gate's MEDIUM-3b): confirm beats the latch — and the verdict memo
        Query::new(crate::proof_fetcher::TX_ANY_VERDICT_DELETE_SQL)
            .bind(txid)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn update_output_block_height(
        &self,
        txid: &str,
        output_index: u32,
        topic: &str,
        block_height: u32,
    ) -> Result<(), StorageError> {
        Query::new(
            "UPDATE outputs SET blockHeight = ? \
             WHERE txid = ? AND outputIndex = ? AND topic = ?",
        )
        .bind(block_height)
        .bind(txid)
        .bind(output_index)
        .bind(topic)
        .execute(&self.db)
        .await
        .map_err(d1_err)
    }

    async fn insert_applied_transaction(
        &self,
        tx: &AppliedTransaction,
    ) -> Result<(), StorageError> {
        Self::applied_query(tx)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn does_applied_transaction_exist(
        &self,
        tx: &AppliedTransaction,
    ) -> Result<bool, StorageError> {
        let row: Option<CountRow> = Query::new(
            "SELECT COUNT(*) as cnt FROM applied_transactions \
             WHERE txid = ? AND topic = ? LIMIT 1",
        )
        .bind(&*tx.txid)
        .bind(&*tx.topic)
        .fetch_optional(&self.db)
        .await
        .map_err(d1_err)?;

        Ok(row.is_some_and(|r| r.cnt > 0.0))
    }

    /// bsv-low §H4: forget a PHANTOM applied row (the engine proved the topic
    /// holds no output of this txid) so a subject-named re-submit is judged.
    async fn delete_applied_transaction(
        &self,
        tx: &AppliedTransaction,
    ) -> Result<(), StorageError> {
        Query::new("DELETE FROM applied_transactions WHERE txid = ? AND topic = ?")
            .bind(&*tx.txid)
            .bind(&*tx.topic)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn find_output(
        &self,
        txid: &str,
        output_index: u32,
        topic: Option<&str>,
        spent: Option<bool>,
        include_beef: bool,
    ) -> Result<Option<Output>, StorageError> {
        let mut wb = WhereBuilder::new()
            .eq("o.txid", txid)
            .eq("o.outputIndex", output_index);

        if let Some(t) = topic {
            wb = wb.eq("o.topic", t);
        }
        if let Some(s) = spent {
            wb = wb.eq("o.spent", s);
        }

        let (where_clause, params) = wb.build();
        let base = Self::select_outputs(include_beef);
        let sql = format!("{base}{where_clause} LIMIT 1");

        let mut query = Query::new(sql);
        for p in params {
            query = query.bind(p);
        }

        let row: Option<OutputRow> = query.fetch_optional(&self.db).await.map_err(d1_err)?;

        Ok(row.map(OutputRow::into_output))
    }

    /// Lookup hydration with one bounded JSON key batch and the serving predicate.
    async fn find_served_outputs(
        &self,
        outpoints: &[Outpoint],
    ) -> Result<Vec<Output>, StorageError> {
        let outpoints = &outpoints[..outpoints
            .len()
            .min(crate::proof_window::LOOKUP_WINDOW_LIMIT)];
        if outpoints.is_empty() {
            return Ok(Vec::new());
        }
        let keys: Vec<_> = outpoints
            .iter()
            .map(|o| (&o.txid, o.output_index))
            .collect();
        let wanted =
            serde_json::to_string(&keys).map_err(|e| StorageError::Database(e.to_string()))?;
        let rows: Vec<OutputRow> = Query::new(Self::served_outputs_sql())
            .bind(wanted)
            .bind(js_sys::Date::now() as i64)
            .fetch_all(&self.db)
            .await
            .map_err(d1_err)?;
        let by_key: std::collections::HashMap<_, _> = rows
            .into_iter()
            .map(|r| {
                let output = r.into_output();
                ((output.txid.clone(), output.output_index), output)
            })
            .collect();
        Ok(outpoints
            .iter()
            .filter_map(|o| by_key.get(&(o.txid.clone(), o.output_index)).cloned())
            .collect())
    }

    /// Batched outpoint hydration (bsv-low #289): the engine's `/lookup`
    /// used to call `find_output` once per result row — one D1 round trip
    /// (plus a JOINed BEEF transfer) per lobby row. This override answers the
    /// whole set in `ceil(n / 40)` queries.
    ///
    /// Contract preserved from the default impl: results come back in INPUT
    /// order, outpoints with no stored row are skipped, and (matching
    /// `find_output`'s `LIMIT 1`) at most one row is returned per outpoint
    /// even when the same outpoint is admitted under several topics.
    async fn find_outputs_by_outpoints(
        &self,
        outpoints: &[Outpoint],
        include_beef: bool,
    ) -> Result<Vec<Output>, StorageError> {
        if outpoints.is_empty() {
            return Ok(Vec::new());
        }

        // D1 caps bound parameters per statement (100); two binds per
        // outpoint → chunks of 40 stay well clear of the limit.
        const CHUNK: usize = 40;

        let mut by_outpoint: std::collections::HashMap<(String, u32), Output> =
            std::collections::HashMap::new();
        for chunk in outpoints.chunks(CHUNK) {
            let sql = Self::outputs_batch_sql(include_beef, chunk.len());
            let mut query = Query::new(sql);
            for op in chunk {
                query = query.bind(&*op.txid).bind(op.output_index);
            }
            let rows: Vec<OutputRow> = query.fetch_all(&self.db).await.map_err(d1_err)?;
            for row in rows {
                let output = row.into_output();
                // First row per outpoint wins — same arbitrary-topic pick as
                // find_output's LIMIT 1.
                by_outpoint
                    .entry((output.txid.clone(), output.output_index))
                    .or_insert(output);
            }
        }

        Ok(outpoints
            .iter()
            .filter_map(|op| {
                by_outpoint
                    .get(&(op.txid.clone(), op.output_index))
                    .cloned()
            })
            .collect())
    }

    async fn find_outputs_for_transaction(
        &self,
        txid: &str,
        include_beef: bool,
    ) -> Result<Vec<Output>, StorageError> {
        let base = Self::select_outputs(include_beef);
        let sql = format!("{base} WHERE o.txid = ?");

        let rows: Vec<OutputRow> = Query::new(sql)
            .bind(txid)
            .fetch_all(&self.db)
            .await
            .map_err(d1_err)?;

        Ok(rows.into_iter().map(OutputRow::into_output).collect())
    }

    /// Known residual (bsv-low #291 gate finding LOW-B — documented, not
    /// fixed): this is the `/requestSyncResponse` responder read, ordered
    /// by `score ASC` with the initiator's cursor being the bare GASP
    /// `since` score. A tie group of IDENTICAL scores at least as large as
    /// the clamped page size would re-serve the same page on every request
    /// — the initiator then terminates on cursor non-advance with the
    /// group's tail unreached (a silent gap, never a spin; see the
    /// termination rule in `gasp.rs`). The durable fix is a compound
    /// `(score, rowid)` cursor, but `since` is a single u64 on the GASP
    /// wire — changing it is out of bounds. Unconstructible in practice:
    /// scores are responder-local millisecond timestamps stamped one
    /// admission round-trip (HTTP submit + D1 write) at a time, so ~1,000
    /// rows sharing one millisecond cannot occur. Deliberately NO rowid
    /// tiebreak in the ORDER BY: under a hypothetical over-page tie group,
    /// SQLite's unspecified within-tie order lets successive runs serve
    /// varying subsets (probabilistic coverage), whereas a deterministic
    /// tiebreak would pin the exact same page forever.
    async fn find_utxos_for_topic(
        &self,
        topic: &str,
        since: Option<f64>,
        limit: Option<u64>,
        include_beef: bool,
    ) -> Result<Vec<Output>, StorageError> {
        let mut wb = WhereBuilder::new()
            .eq("o.topic", topic)
            .eq("o.spent", false);

        if let Some(s) = since {
            wb = wb.gte("o.score", s);
        }

        let (where_clause, params) = wb.build();
        let base = Self::select_outputs(include_beef);
        let mut sql = format!("{base}{where_clause} ORDER BY o.score ASC");

        if let Some(l) = limit {
            sql.push_str(&format!(" LIMIT {l}"));
        }

        let mut query = Query::new(sql);
        for p in params {
            query = query.bind(p);
        }

        let rows: Vec<OutputRow> = query.fetch_all(&self.db).await.map_err(d1_err)?;

        Ok(rows.into_iter().map(OutputRow::into_output).collect())
    }

    async fn update_last_interaction(
        &self,
        host: &str,
        topic: &str,
        since: u64,
    ) -> Result<(), StorageError> {
        // Upsert — PRIMARY KEY (host, topic)
        Query::new("INSERT OR REPLACE INTO host_sync_state (host, topic, since) VALUES (?, ?, ?)")
            .bind(host)
            .bind(topic)
            .bind(since)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn get_last_interaction(&self, host: &str, topic: &str) -> Result<u64, StorageError> {
        let row: Option<SyncStateRow> =
            Query::new("SELECT since FROM host_sync_state WHERE host = ? AND topic = ?")
                .bind(host)
                .bind(topic)
                .fetch_optional(&self.db)
                .await
                .map_err(d1_err)?;

        Ok(row.map_or(0, |r| r.since as u64))
    }

    async fn get_peer_cadence(
        &self,
        host: &str,
        topic: &str,
    ) -> Result<overlay_engine::sync_load::PeerCadence, StorageError> {
        #[derive(Deserialize)]
        struct Row {
            quiet_syncs: u32,
            retry_after_secs: u64,
            advertisement: String,
        }
        let row: Option<Row> = Query::new(PEER_CADENCE_SELECT_SQL)
            .bind(host)
            .bind(topic)
            .fetch_optional(&self.db)
            .await
            .map_err(d1_err)?;
        Ok(row.map_or_else(Default::default, |r| {
            overlay_engine::sync_load::PeerCadence {
                quiet_syncs: r.quiet_syncs,
                retry_after_secs: r.retry_after_secs,
                advertisement: r.advertisement,
            }
        }))
    }

    async fn set_peer_cadence(
        &self,
        host: &str,
        topic: &str,
        state: &overlay_engine::sync_load::PeerCadence,
    ) -> Result<(), StorageError> {
        Query::new(PEER_CADENCE_UPSERT_SQL)
            .bind(host)
            .bind(topic)
            .bind(state.quiet_syncs)
            .bind(state.retry_after_secs)
            .bind(state.advertisement.as_str())
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn record_peer_sync_outcome(
        &self,
        host: &str,
        topic: &str,
        success: bool,
    ) -> Result<(), StorageError> {
        Query::new(PEER_HEALTH_UPSERT_SQL)
            .bind(host)
            .bind(topic)
            .bind(success)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn record_peer_sync_yield(
        &self,
        host: &str,
        topic: &str,
        yielded: bool,
    ) -> Result<overlay_engine::storage::PeerYieldStreak, StorageError> {
        #[derive(Deserialize)]
        struct Streak {
            yieldless_syncs: f64,
            #[serde(rename = "secsSinceFirst")]
            secs_since_first: Option<f64>,
        }
        let row: Option<Streak> = Query::new(PEER_YIELD_UPSERT_SQL)
            .bind(host)
            .bind(topic)
            .bind(yielded)
            .bind(overlay_engine::gasp::PEER_YIELDLESS_DECAY_SECS as f64)
            .fetch_optional(&self.db)
            .await
            .map_err(d1_err)?;
        Ok(row.map_or_else(Default::default, |r| {
            overlay_engine::storage::PeerYieldStreak {
                yieldless_syncs: r.yieldless_syncs.max(0.0) as u64,
                secs_since_first: r.secs_since_first.map(|s| s.max(0.0) as u64),
            }
        }))
    }

    async fn get_peer_sync_health(
        &self,
        host: &str,
        topic: &str,
    ) -> Result<overlay_engine::storage::PeerSyncHealth, StorageError> {
        let row: Option<PeerHealthRow> = Query::new(PEER_HEALTH_SELECT_SQL)
            .bind(host)
            .bind(topic)
            .fetch_optional(&self.db)
            .await
            .map_err(d1_err)?;
        Ok(row
            .map(|r| overlay_engine::storage::PeerSyncHealth {
                consecutive_failures: r.consecutive_failures.max(0.0) as u64,
                secs_since_last_attempt: r.secs_since.map(|s| s.max(0.0) as u64),
            })
            .unwrap_or_default())
    }

    async fn put_deferred_graph(
        &self,
        record: &overlay_engine::gasp::DeferredGraph,
    ) -> Result<overlay_engine::gasp::DeferredGraphSave, StorageError> {
        if let Some(memo) = overlay_engine::fault_memo::FaultMemo::from_record(record, 0) {
            crate::gasp_fault_memo::put(&self.db, &memo)
                .await
                .map_err(d1_err)?;
            return Ok(overlay_engine::gasp::DeferredGraphSave::Saved);
        }
        #[derive(Deserialize)]
        struct Saved {
            #[allow(dead_code)]
            outpoint: String,
        }
        let json = serde_json::to_string(record)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;
        // bsv-low #585: a record of any size. Past one row's room its further
        // parts go first, under a new generation; the head row (the ceiling
        // is read there) then names it, and the generation it replaced goes
        // last. A refusal or a fault leaves the held record whole.
        let plan = crate::gasp_deferred::chunk_plan(
            &json,
            crate::gasp_deferred::DEFERRED_GRAPH_CHUNK_BYTES,
        );
        let key = |sql: &'static str| {
            Query::new(sql)
                .bind(record.peer.as_str())
                .bind(record.topic.as_str())
                .bind(record.outpoint.as_str())
                .bind(plan.gen.as_str())
        };
        let mut head: Result<Option<Saved>, String> = Ok(None);
        for (i, part) in plan.rest.iter().enumerate() {
            if let Err(e) = key(crate::gasp_deferred::DEFERRED_GRAPH_CHUNK_PUT_SQL)
                .bind((i + 1) as f64)
                .bind(*part)
                .execute(&self.db)
                .await
            {
                head = Err(e);
                break;
            }
        }
        if head.is_ok() {
            head = Query::new(crate::gasp_deferred::DEFERRED_GRAPH_UPSERT_SQL)
                .bind(record.peer.as_str())
                .bind(record.topic.as_str())
                .bind(record.outpoint.as_str())
                .bind(record.score as f64)
                .bind(record.nodes.len() as f64)
                .bind(record.pending.len() as f64)
                .bind(record.calls as f64)
                .bind(f64::from(record.passes))
                .bind(crate::gasp_deferred::retained_reason(record))
                .bind(json.len() as f64)
                .bind(plan.head)
                .bind(crate::gasp_deferred::DEFERRED_GRAPHS_MAX_ROWS)
                .bind(crate::gasp_deferred::DEFERRED_GRAPHS_MAX_TOTAL_BYTES as f64)
                .bind(crate::gasp_deferred::DEFERRED_GRAPHS_MAX_ROWS_PER_HOST)
                .bind(crate::gasp_deferred::DEFERRED_GRAPHS_MAX_BYTES_PER_HOST as f64)
                .bind(overlay_engine::gasp::peer_origin(&record.peer).as_str())
                .bind(record.configured)
                .bind(crate::gasp_deferred::DEFERRED_GRAPHS_DISCOVERED_MAX_ROWS)
                .bind(crate::gasp_deferred::DEFERRED_GRAPHS_DISCOVERED_MAX_BYTES as f64)
                .bind(plan.rest.len() as f64)
                .bind(plan.gen.as_str())
                .fetch_optional(&self.db)
                .await;
        }
        // The parts of the generation the head does not name: the replaced
        // one's after a save, this save's own after a refusal or a fault
        // (best effort: a part left behind is the cron's to sweep).
        let tidy = match head {
            Ok(Some(_)) => crate::gasp_deferred::DEFERRED_GRAPH_CHUNKS_KEEP_SQL,
            _ => crate::gasp_deferred::DEFERRED_GRAPH_CHUNKS_UNDO_SQL,
        };
        if matches!(head, Ok(Some(_))) || !plan.rest.is_empty() {
            if let Err(e) = key(tidy).execute(&self.db).await {
                worker::console_log!(
                    "GASP deferred graph {}: parts of another generation not deleted: {e}",
                    record.outpoint
                );
            }
        }
        if matches!(head, Ok(Some(_))) {
            Query::new(crate::gasp_fault_memo::DELETE)
                .bind(record.peer.as_str())
                .bind(record.topic.as_str())
                .bind(record.outpoint.as_str())
                .execute(&self.db)
                .await
                .map_err(d1_err)?;
        }
        Ok(match head.map_err(d1_err)? {
            Some(_) => overlay_engine::gasp::DeferredGraphSave::Saved,
            None => overlay_engine::gasp::DeferredGraphSave::AtCeiling,
        })
    }

    async fn reserve_unanchorable_retry(
        &self,
        record: &overlay_engine::gasp::DeferredGraph,
    ) -> Result<bool, StorageError> {
        let Some(class) = record.fault_class() else {
            return Ok(false);
        };
        let saved: Option<serde_json::Value> = Query::new(crate::gasp_fault_memo::RESERVE)
            .bind(record.peer.as_str())
            .bind(record.topic.as_str())
            .bind(record.outpoint.as_str())
            .bind(record.unanchorable_retries)
            .bind(record.retry_at)
            .bind(record.score)
            .bind(class)
            .bind(overlay_engine::gasp::UNANCHORABLE_RETRIES)
            .fetch_optional(&self.db)
            .await
            .map_err(d1_err)?;
        Ok(saved.is_some())
    }

    async fn read_fault_memos(
        &self,
        host: &str,
        topic: &str,
        outpoints: Option<&[String]>,
    ) -> Result<overlay_engine::fault_memo::FaultMemoBatch, StorageError> {
        crate::gasp_fault_memo::read(&self.db, host, topic, outpoints)
            .await
            .map_err(d1_err)
    }

    async fn find_deferred_graphs(
        &self,
        host: &str,
        topic: &str,
    ) -> Result<Vec<overlay_engine::gasp::DeferredGraphKey>, StorageError> {
        #[derive(Deserialize)]
        struct KeyRow {
            outpoint: String,
            score: f64,
        }
        let rows: Vec<KeyRow> = Query::new(crate::gasp_deferred::DEFERRED_GRAPHS_SELECT_SQL)
            .bind(host)
            .bind(topic)
            .fetch_all(&self.db)
            .await
            .map_err(d1_err)?;
        Ok(rows
            .into_iter()
            .map(|r| overlay_engine::gasp::DeferredGraphKey {
                outpoint: r.outpoint,
                score: r.score.max(0.0) as u64,
            })
            .collect())
    }

    async fn get_deferred_graph(
        &self,
        host: &str,
        topic: &str,
        outpoint: &str,
    ) -> Result<Option<overlay_engine::gasp::DeferredGraph>, StorageError> {
        if let Some(memo) = crate::gasp_fault_memo::get(&self.db, host, topic, outpoint)
            .await
            .map_err(d1_err)?
        {
            return Ok(Some(memo.into_record()));
        }
        use crate::gasp_deferred::{read_deferred_graph, DeferredRead};
        match read_deferred_graph(&D1DeferredRows(&self.db), host, topic, outpoint).await? {
            DeferredRead::Absent => Ok(None),
            DeferredRead::Record(record) => Ok(Some(record)),
            DeferredRead::PartMissing { seq, gen } => {
                // A part is gone (the table is transient): the record cannot
                // be resumed and would fault every pass, so it goes, and the
                // walk starts from its root as after any lost row.
                worker::console_log!(
                    "GASP deferred graph {outpoint} of {host} for {topic}: part {seq} of generation {gen} is missing, the record is dropped (bsv-low #585)"
                );
                self.delete_deferred_graph(host, topic, outpoint).await?;
                Ok(None)
            }
            DeferredRead::Unparsed(e) => Err(StorageError::Serialization(e)),
        }
    }

    async fn delete_deferred_graph(
        &self,
        host: &str,
        topic: &str,
        outpoint: &str,
    ) -> Result<(), StorageError> {
        Query::new(crate::gasp_fault_memo::DELETE)
            .bind(host)
            .bind(topic)
            .bind(outpoint)
            .execute(&self.db)
            .await
            .map_err(d1_err)?;
        Query::new(crate::gasp_deferred::DEFERRED_GRAPH_DELETE_SQL)
            .bind(host)
            .bind(topic)
            .bind(outpoint)
            .execute(&self.db)
            .await
            .map_err(d1_err)?;
        // After the head: a part with no head is the cron's to sweep, a head
        // with no part would be a torn record.
        Query::new(crate::gasp_deferred::DEFERRED_GRAPH_CHUNKS_DELETE_SQL)
            .bind(host)
            .bind(topic)
            .bind(outpoint)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn remember_expired_outpoint(
        &self,
        topic: &str,
        outpoint: &str,
        expiry: u64,
    ) -> Result<(), StorageError> {
        Query::new(crate::gasp_deferred::EXPIRED_OUTPOINT_PUT_SQL)
            .bind(topic)
            .bind(outpoint)
            .bind(expiry as f64)
            .bind(overlay_engine::gasp::EXPIRED_OUTPOINT_MEMO_SECS as f64)
            .execute(&self.db)
            .await
            .map_err(d1_err)
    }

    async fn find_expired_outpoints(
        &self,
        topic: &str,
        outpoints: &[String],
    ) -> Result<Vec<String>, StorageError> {
        #[derive(Deserialize)]
        struct Row {
            outpoint: String,
        }
        if outpoints.is_empty() {
            return Ok(Vec::new());
        }
        let list = serde_json::to_string(outpoints)
            .map_err(|e| StorageError::Serialization(e.to_string()))?;
        let rows: Vec<Row> = Query::new(crate::gasp_deferred::EXPIRED_OUTPOINTS_FIND_SQL)
            .bind(topic)
            .bind(list.as_str())
            .fetch_all(&self.db)
            .await
            .map_err(d1_err)?;
        Ok(rows.into_iter().map(|r| r.outpoint).collect())
    }

    async fn find_transactions_for_proof_check(
        &self,
        limit: u64,
        min_age_secs: u64,
    ) -> Result<Vec<TransactionBeef>, StorageError> {
        // Return ONLY proofless rows (#192/#193). The has_proof flag is written
        // on every BEEF write, so this is a direct, cheap, indexed scan that
        // reaches the historical backlog — not just the newest N rows — and
        // never re-fetches rows that are already proven. Existing rows from
        // before the migration default to has_proof = 0, so the legacy backlog
        // is naturally queued; as the cron completes proofs the matching rows
        // flip to 1 and drop out.
        //
        // ORDER BY RANDOM(): the window is bounded, and a fixed (insertion)
        // order lets never-mineable rows at the head starve the tail forever
        // (zanaadu prod incident). Random sampling guarantees every proofless
        // row is eventually visited regardless of backlog shape.
        //
        // Push-primary backstop age gate (#228): rows younger than
        // min_age_secs are excluded — their proof is expected via /arc-ingest.
        // NULL created_at (pre-migration) is treated as OLD/eligible
        // (fail-safe: poll more, never starve a row of its backstop).
        // INCIDENT D1-CALLBACK-FLOOD 2026-09-01: retired rows (corroborated
        // network-dead) leave the poll pool too — polling a proven double-
        // spend's proof is a courier GET burned every tick, forever.
        let rows: Vec<TxBeefRow> = Query::new(PROOF_CANDIDATES_SQL)
            .bind(min_age_secs)
            .bind(limit)
            .fetch_all(&self.db)
            .await
            .map_err(d1_err)?;

        Ok(rows
            .into_iter()
            .filter_map(|r| {
                crate::d1::beef_of_hex_column(r.beef).map(|beef| TransactionBeef {
                    txid: r.txid,
                    beef,
                    early_gasp: r.early_gasp != 0,
                })
            })
            .collect())
    }
}

/// The worker's [`crate::gasp_deferred::DeferredRows`]: D1, by the shipped
/// statements.
struct D1DeferredRows<'a>(&'a D1Database);

impl crate::gasp_deferred::DeferredRows for D1DeferredRows<'_> {
    type Fault = StorageError;

    async fn head(
        &self,
        host: &str,
        topic: &str,
        outpoint: &str,
    ) -> Result<Option<crate::gasp_deferred::DeferredHead>, StorageError> {
        Query::new(crate::gasp_deferred::DEFERRED_GRAPH_GET_SQL)
            .bind(host)
            .bind(topic)
            .bind(outpoint)
            .fetch_optional(self.0)
            .await
            .map_err(d1_err)
    }

    async fn part(
        &self,
        host: &str,
        topic: &str,
        outpoint: &str,
        gen: &str,
        seq: u64,
    ) -> Result<Option<String>, StorageError> {
        #[derive(Deserialize)]
        struct PartRow {
            part: String,
        }
        let part: Option<PartRow> = Query::new(crate::gasp_deferred::DEFERRED_GRAPH_CHUNK_GET_SQL)
            .bind(host)
            .bind(topic)
            .bind(outpoint)
            .bind(gen)
            .bind(seq as f64)
            .fetch_optional(self.0)
            .await
            .map_err(d1_err)?;
        Ok(part.map(|p| p.part))
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use overlay_engine::types::Outpoint;

    /// bsv-low#273 gate LOW-1: the backstop candidacy bracket, shipped SQL
    /// on the production schema — young rows (healthy 0-conf), aged-out
    /// rows (permanently-dead churn), NULL-stamped rows (pre-migration ⇒
    /// ancient) and proven rows are all excluded; only the in-bracket
    /// proofless row is a candidate. Aged-out ≠ deleted: the row stays in
    /// `transactions` and stays a proof-pass candidate.
    #[test]
    fn load_0112_cadence_sql_preserves_health_and_uses_storage_time() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                assert!(e.to_string().contains("duplicate column"), "{e}: {sql}");
            }
        }
        conn.execute(
            PEER_HEALTH_UPSERT_SQL,
            rusqlite::params!["peer", "topic", false],
        )
        .unwrap();
        conn.execute(
            PEER_CADENCE_UPSERT_SQL,
            rusqlite::params!["peer", "topic", 3, 60, "ad"],
        )
        .unwrap();
        let row: (u32, u64, String) = conn
            .query_row(
                PEER_CADENCE_SELECT_SQL,
                rusqlite::params!["peer", "topic"],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(row.0, 3);
        assert!((59..=60).contains(&row.1));
        assert_eq!(row.2, "ad");
        let failures: u64 = conn
            .query_row(
                PEER_HEALTH_SELECT_SQL,
                rusqlite::params!["peer", "topic"],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(failures, 1);
        conn.execute(
            PEER_CADENCE_UPSERT_SQL,
            rusqlite::params!["peer", "topic", 0, 0, "changed"],
        )
        .unwrap();
        let row: (u32, u64) = conn
            .query_row(
                PEER_CADENCE_SELECT_SQL,
                rusqlite::params!["peer", "topic"],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, (0, 0));
    }

    #[test]
    fn rebroadcast_candidates_bracket_real_sqlite() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                let msg = e.to_string().to_ascii_lowercase();
                assert!(
                    msg.contains("duplicate column"),
                    "production migration failed under real SQLite: {e}\n{sql}"
                );
            }
        }
        let now: i64 = conn
            .query_row("SELECT unixepoch()", [], |r| r.get(0))
            .unwrap();
        let insert = |txid: &str, created_at: Option<i64>, has_proof: i64| {
            conn.execute(
                "INSERT INTO transactions (txid, beef, has_proof, created_at) \
                 VALUES (?1, x'beef', ?2, ?3)",
                rusqlite::params![txid, has_proof, created_at],
            )
            .unwrap();
        };
        insert("young", Some(now - 60), 0); // < min age — healthy 0-conf
        insert("inbracket", Some(now - 3600), 0); // the candidate
        insert("agedout", Some(now - 15 * 24 * 3600), 0); // > max age
        insert("nullstamp", None, 0); // pre-migration ⇒ ancient
        insert("proven", Some(now - 3600), 1); // already proven
                                               // INCIDENT D1-CALLBACK-FLOOD 2026-09-01: an in-bracket row RETIRED on
                                               // corroborated network-death leaves candidacy (it used to be
                                               // re-presented every 15 min for the whole 14-day bracket).
        insert("deadretired", Some(now - 3600), 0);
        conn.execute(
            "UPDATE transactions SET retired_ms = 1, retired_reason = 'test' \
             WHERE txid = 'deadretired'",
            [],
        )
        .unwrap();
        // …and the attempt ledger rides along (LEFT JOIN — the CALLER gates
        // on it via `rebroadcast_eligible`; candidacy itself still lists).
        conn.execute(
            "INSERT INTO rebroadcast_state (txid, attempts, last_ms, last_outcome) \
             VALUES ('inbracket', 2, 5, 'rejected')",
            [],
        )
        .unwrap();

        let sql = D1Storage::rebroadcast_candidates_sql(16, 30 * 60, 14 * 24 * 3600);
        let mut stmt = conn.prepare(&sql).expect("shipped SQL must parse");
        let got: Vec<(String, Option<f64>, Option<f64>)> = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<f64>>(2)?,
                    r.get::<_, Option<f64>>(3)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(got.len(), 1, "retired row must not be a candidate: {got:?}");
        assert_eq!(got[0].0, "inbracket");
        assert_eq!(got[0].1, Some(2.0), "attempt ledger joins onto candidacy");
        assert_eq!(got[0].2, Some(5.0));
        // …and the aged-out / NULL / retired rows remain STORED (nothing is
        // deleted by leaving candidacy; the proof-pass pool excludes only the
        // retired row, via its own `retired_ms IS NULL` arm).
        let all_proofless: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM transactions WHERE has_proof = 0",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            all_proofless, 5,
            "nothing was deleted or proven by aging out or retiring"
        );
    }

    /// INCIDENT D1-CALLBACK-FLOOD 2026-09-01: the SHIPPED transactions
    /// upserts PRESERVE the retire latch across INSERT OR REPLACE — a
    /// re-present (admit path) and a re-stitch both keep `retired_ms` /
    /// `retired_reason` and the original `created_at`; without the listed
    /// columns REPLACE would NULL them and un-retire a dead tx.
    #[test]
    fn transactions_upserts_preserve_retire_latch_real_sqlite() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                let msg = e.to_string().to_ascii_lowercase();
                assert!(
                    msg.contains("duplicate column"),
                    "production migration failed under real SQLite: {e}\n{sql}"
                );
            }
        }
        let admit = |txid: &str| {
            conn.execute(
                INSERT_OUTPUT_TX_SQL,
                rusqlite::params![txid, vec![0xbeu8, 0xef]],
            )
            .unwrap();
        };
        admit("tx1");
        let created0: i64 = conn
            .query_row(
                "SELECT created_at FROM transactions WHERE txid = 'tx1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        conn.execute(
            "UPDATE transactions SET retired_ms = 77, retired_reason = 'dead', \
             created_at = created_at - 500 WHERE txid = 'tx1'",
            [],
        )
        .unwrap();
        // The RE-PRESENT: the latch and the (backdated) first-store time survive.
        admit("tx1");
        let (retired, reason, created): (Option<i64>, Option<String>, i64) = conn
            .query_row(
                "SELECT retired_ms, retired_reason, created_at FROM transactions WHERE txid = 'tx1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(retired, Some(77), "a re-present must not un-retire");
        assert_eq!(reason.as_deref(), Some("dead"));
        assert_eq!(
            created,
            created0 - 500,
            "created_at preserve-or-stamp holds"
        );
        // The verified-stitch upsert preserves the latch while still
        // proofless (a re-stitch of unproven bytes is not proof of life)…
        conn.execute(
            UPDATE_TX_BEEF_SQL,
            rusqlite::params!["tx1", vec![0xbeu8, 0xef, 0x01], 0i64, Option::<i64>::None],
        )
        .unwrap();
        let retired_still: Option<i64> = conn
            .query_row(
                "SELECT retired_ms FROM transactions WHERE txid = 'tx1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            retired_still,
            Some(77),
            "an unproven re-stitch keeps the latch"
        );
        // …and CONFIRM BEATS THE LATCH: a stitch landing has_proof = 1 clears
        // it (the pot_beefs #2b rule mirrored) — as does `mark_transaction_proven`.
        conn.execute(
            UPDATE_TX_BEEF_SQL,
            rusqlite::params!["tx1", vec![0xbeu8, 0xef, 0x02], 1i64, 965771i64],
        )
        .unwrap();
        let (retired2, reason2, proof): (Option<i64>, Option<String>, i64) = conn
            .query_row(
                "SELECT retired_ms, retired_reason, has_proof FROM transactions WHERE txid = 'tx1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(retired2, None, "a verified proof clears the retire latch");
        assert_eq!(reason2, None);
        assert_eq!(proof, 1);
        // bsv-low M19 round 2 (review M4): the anchor rides the verified stitch
        let anchor: Option<i64> = conn
            .query_row(
                "SELECT proofHeight FROM transactions WHERE txid = 'tx1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(anchor, Some(965771));
        // the transactions leg's pages and un-prove, EXPLAIN-pinned without ANALYZE
        let stats: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name = 'sqlite_stat1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(stats, 0);
        let plan = |sql: &str, binds: &[i64]| -> Vec<String> {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(rusqlite::params_from_iter(binds.iter()), |r| {
                    r.get::<_, String>(3)
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        for (name, lines) in [
            (
                "head",
                plan(&transactions_proven_head_sql(10), &[965770, 965773]),
            ),
            (
                "same height",
                plan(&transactions_proven_same_height_sql(10), &[965771, 99]),
            ),
        ] {
            let joined = lines.join("\n");
            assert!(
                lines
                    .iter()
                    .any(|l| l.contains("USING INDEX idx_transactions_proven_height")),
                "{name}: {joined}"
            );
            assert!(
                !lines
                    .iter()
                    .any(|l| l.starts_with("SCAN ") || l.contains("TEMP B-TREE")),
                "{name}: {joined}"
            );
        }
        let rows: Vec<String> = conn
            .prepare(&transactions_proven_head_sql(10))
            .unwrap()
            .query_map([965770i64, 965773], |r| r.get::<_, String>("txid"))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows, vec!["tx1"]);
        conn.execute(TRANSACTION_UNPROVE_SQL, ["tx1"]).unwrap();
        let (proof3, anchor3): (i64, Option<i64>) = conn
            .query_row(
                "SELECT has_proof, proofHeight FROM transactions WHERE txid = 'tx1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            (proof3, anchor3),
            (0, Some(965771)),
            "un-proved for the engine's re-fetch; the anchor stays"
        );

        // bsv-low M19 R2 round 3 (review MED-2): the fast-path anchored latch
        // (`MARK_TX_PROVEN_AT_SQL`) records proofHeight, so a row a stored
        // bump already proved LANDS in the transactions window — where the
        // plain `mark_transaction_proven` left it anchorless, in no window.
        conn.execute(
            INSERT_OUTPUT_TX_SQL,
            rusqlite::params!["tx2", vec![0xbeu8, 0xef]],
        )
        .unwrap();
        // the OLD plain latch shape: has_proof = 1 but no anchor → never windowed
        conn.execute(
            "UPDATE transactions SET has_proof = 1 WHERE txid = 'tx2'",
            [],
        )
        .unwrap();
        let windowed = |lo: i64, hi: i64| -> Vec<String> {
            conn.prepare(&transactions_proven_head_sql(10))
                .unwrap()
                .query_map([lo, hi], |r| r.get::<_, String>("txid"))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert!(
            !windowed(965770, 965773).contains(&"tx2".to_string()),
            "an anchorless proven row is in no window (the MED-2 bug)"
        );
        conn.execute(MARK_TX_PROVEN_AT_SQL, rusqlite::params![965772i64, "tx2"])
            .unwrap();
        let (p2, a2): (i64, Option<i64>) = conn
            .query_row(
                "SELECT has_proof, proofHeight FROM transactions WHERE txid = 'tx2'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((p2, a2), (1, Some(965772)));
        assert!(
            windowed(965770, 965773).contains(&"tx2".to_string()),
            "the anchored fast-path row lands in the window"
        );
        // a height-less flip keeps a held anchor (COALESCE)
        conn.execute(
            MARK_TX_PROVEN_AT_SQL,
            rusqlite::params![Option::<i64>::None, "tx2"],
        )
        .unwrap();
        let a3: Option<i64> = conn
            .query_row(
                "SELECT proofHeight FROM transactions WHERE txid = 'tx2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            a3,
            Some(965772),
            "a height-less latch keeps the held anchor"
        );
    }

    /// bsv-low#302: the SHIPPED peer-health upsert + select on the
    /// production schema — failure streaks accumulate, one success resets
    /// to 0, and the select's relative age answers 0-ish for a fresh
    /// attempt. Executes the exact production strings (a transcribed copy
    /// could drift out from under the engine's quarantine rule).
    #[test]
    fn peer_health_upsert_and_select_real_sqlite() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                let msg = e.to_string().to_ascii_lowercase();
                assert!(
                    msg.contains("duplicate column"),
                    "production migration failed under real SQLite: {e}\n{sql}"
                );
            }
        }
        let record = |host: &str, success: bool| {
            conn.execute(
                PEER_HEALTH_UPSERT_SQL,
                rusqlite::params!["https://".to_owned() + host, "tm_test", success],
            )
            .unwrap();
        };
        let health = |host: &str| -> (i64, Option<i64>) {
            conn.query_row(
                PEER_HEALTH_SELECT_SQL,
                rusqlite::params!["https://".to_owned() + host, "tm_test"],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        };

        // Three consecutive failures accumulate.
        record("dead", false);
        record("dead", false);
        record("dead", false);
        let (fails, age) = health("dead");
        assert_eq!(fails, 3);
        assert!(
            age.is_some_and(|a| (0..5).contains(&a)),
            "fresh attempt age ≈ 0: {age:?}"
        );

        // One success resets the streak to 0 — full re-admission.
        record("dead", true);
        assert_eq!(health("dead").0, 0);

        // …and a later failure starts a NEW streak from 1.
        record("dead", false);
        assert_eq!(health("dead").0, 1);

        // Unknown peer: no row — the trait maps that to the pristine
        // default (never quarantined).
        let missing: Option<i64> = conn
            .query_row(
                PEER_HEALTH_SELECT_SQL,
                rusqlite::params!["https://never-seen.example.com", "tm_test"],
                |r| r.get(0),
            )
            .ok();
        assert_eq!(missing, None);
    }

    /// bsv-low #555, the delta fold's D-M2: the SHIPPED yield upsert on the
    /// production schema (migration 171). A yieldless sync adds one and
    /// returns the count, a yielding one resets it to 0; the first call for
    /// a pair makes its row, and the attempt upsert that follows stamps the
    /// row's `last_attempt` without touching the count. On 0974be5 there is
    /// no `yieldless_syncs` column and nothing counted a yieldless sync.
    #[test]
    fn e555d_m2_peer_yield_upsert_real_sqlite() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                assert!(
                    e.to_string()
                        .to_ascii_lowercase()
                        .contains("duplicate column"),
                    "{e}\n{sql}"
                );
            }
        }
        let yield_ = |yielded: bool| -> i64 {
            conn.query_row(
                PEER_YIELD_UPSERT_SQL,
                rusqlite::params![
                    "https://hostile",
                    "tm_test",
                    yielded,
                    overlay_engine::gasp::PEER_YIELDLESS_DECAY_SECS as i64
                ],
                |r| r.get(0),
            )
            .unwrap()
        };
        assert_eq!(yield_(false), 1, "a new row");
        conn.execute(
            PEER_HEALTH_UPSERT_SQL,
            rusqlite::params!["https://hostile", "tm_test", true],
        )
        .unwrap();
        let (fails, age): (i64, Option<i64>) = conn
            .query_row(
                PEER_HEALTH_SELECT_SQL,
                rusqlite::params!["https://hostile", "tm_test"],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(fails, 0);
        assert!(age.is_some(), "the attempt stamped it");
        assert_eq!(yield_(false), 2, "the attempt left the count");
        assert_eq!(yield_(false), 3);
        assert_eq!(yield_(true), 0, "a yield resets it");
        assert_eq!(yield_(false), 1);
        let storage = include_str!("d1_storage.rs");
        let f = &storage[storage.find("async fn record_peer_sync_yield").unwrap()..];
        assert!(
            f[..f.find("async fn get_peer_sync_health").unwrap()].contains("PEER_YIELD_UPSERT_SQL")
        );
    }

    /// bsv-low #555, the delta-2 fold's D2-M1: the shipped yield upsert
    /// keeps the streak IN TIME. Its first yieldless sync stamps
    /// `first_yieldless_at`, and `secsSinceFirst` is the streak's age on
    /// D1's clock; later yieldless syncs keep the start; a yield clears both
    /// stamps; a yieldless sync more than `PEER_YIELDLESS_DECAY_SECS` after
    /// the LAST one starts a new streak (count 1, age 0). The clock is moved
    /// by shifting the row's stamps back. On ef423da the statement kept a
    /// count only (no age: the bound was in syncs, 12 minutes at one tick a
    /// minute).
    #[test]
    fn e555d2_m1_the_yield_upsert_keeps_the_streak_in_time() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                assert!(
                    e.to_string()
                        .to_ascii_lowercase()
                        .contains("duplicate column"),
                    "{e}\n{sql}"
                );
            }
        }
        let decay = overlay_engine::gasp::PEER_YIELDLESS_DECAY_SECS as i64;
        let yield_ = |yielded: bool| -> (i64, Option<i64>) {
            conn.query_row(
                PEER_YIELD_UPSERT_SQL,
                rusqlite::params!["evil.example", "tm_ship", yielded, decay],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        };
        let back = |secs: i64| {
            conn.execute(
                "UPDATE gasp_peer_health SET first_yieldless_at = first_yieldless_at - ?1, \
                 last_yieldless_at = last_yieldless_at - ?1",
                [secs],
            )
            .unwrap();
        };
        assert_eq!(yield_(false), (1, Some(0)), "a new streak");
        back(3 * 3600);
        assert_eq!(yield_(false), (2, Some(3 * 3600)), "its age from the FIRST");
        back(decay);
        assert_eq!(
            yield_(false),
            (3, Some(3 * 3600 + decay)),
            "6 h exactly: the same streak"
        );
        back(decay + 1);
        assert_eq!(
            yield_(false),
            (1, Some(0)),
            "past 6 h since the last: a new streak"
        );
        assert_eq!(yield_(true), (0, None), "a yield ends it");
        let stamps: (Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT first_yieldless_at, last_yieldless_at FROM gasp_peer_health",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(stamps, (None, None));
        assert_eq!(yield_(false), (1, Some(0)));
        // The worker binds the decay and reads the age.
        let storage = include_str!("d1_storage.rs");
        let f = &storage[storage.find("async fn record_peer_sync_yield").unwrap()..];
        let f = &f[..f.find("async fn get_peer_sync_health").unwrap()];
        assert!(f.contains("PEER_YIELDLESS_DECAY_SECS"));
        assert!(f.contains("secs_since_first"));
    }

    /// bsv-low #555, the delta-3 fold's D3-M1 (the lens's DELTA3-1 over the
    /// SHIPPED statements): a hostile peer that "progresses" and never yields,
    /// 200 ticks at `*/15`, each sync 15 s long, through the yield upsert, the
    /// outcome upsert and the health read on the production schema, the clock
    /// moved by shifting the row's stamps back. On 9280aed the probe of the
    /// quarantined peer landed more than the 6 h decay after its last
    /// yieldless stamp, started a fresh streak, succeeded and lifted the
    /// quarantine: 100 of 200 ticks attended. Now its streak continues and the
    /// probe fails: one probe per 6 h, 27 of 200.
    #[test]
    fn e555d3_m1_the_probe_of_a_quarantined_peer_continues_its_streak() {
        use overlay_engine::gasp::{
            yieldless_sync_failed, PEER_QUARANTINE_REPROBE_SECS, PEER_QUARANTINE_THRESHOLD,
            PEER_YIELDLESS_DECAY_SECS,
        };
        use overlay_engine::storage::PeerYieldStreak;
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                assert!(
                    e.to_string()
                        .to_ascii_lowercase()
                        .contains("duplicate column"),
                    "{e}\n{sql}"
                );
            }
        }
        let (host, topic) = ("evil.example", "tm_ship");
        let back = |secs: i64| {
            conn.execute(
                "UPDATE gasp_peer_health SET last_attempt = last_attempt - ?1, \
                 last_success = last_success - ?1, first_yieldless_at = first_yieldless_at - ?1, \
                 last_yieldless_at = last_yieldless_at - ?1",
                [secs],
            )
            .unwrap();
        };
        let health = || -> (u64, Option<i64>) {
            conn.query_row(PEER_HEALTH_SELECT_SQL, [host, topic], |r| {
                Ok((r.get::<_, i64>(0)? as u64, r.get(1)?))
            })
            .unwrap_or((0, None))
        };
        let (tick, duration) = (900i64, 15i64);
        let mut attended = Vec::new();
        for k in 0..200i64 {
            if k > 0 {
                back(tick - duration);
            }
            let (fails, since) = health();
            if fails >= PEER_QUARANTINE_THRESHOLD
                && since.is_some_and(|s| s < PEER_QUARANTINE_REPROBE_SECS as i64)
            {
                continue;
            }
            attended.push(k);
            back(duration);
            let (count, age): (i64, Option<i64>) = conn
                .query_row(
                    PEER_YIELD_UPSERT_SQL,
                    rusqlite::params![host, topic, false, PEER_YIELDLESS_DECAY_SECS as i64],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            let failed = yieldless_sync_failed(&PeerYieldStreak {
                yieldless_syncs: count as u64,
                secs_since_first: age.map(|a| a as u64),
            });
            if attended.len() > 20 {
                assert!(failed, "tick {k}: a probe continues the streak and fails");
            }
            conn.execute(
                PEER_HEALTH_UPSERT_SQL,
                rusqlite::params![host, topic, !failed],
            )
            .unwrap();
        }
        assert_eq!(attended.len(), 27, "one probe per 6 h: {attended:?}");
        // The clause is in the shipped statement, in both CASEs.
        assert_eq!(
            PEER_YIELD_UPSERT_SQL
                .matches("> ?4 AND consecutive_failures = 0")
                .count(),
            2
        );
    }

    #[test]
    fn output_row_conversion_basic() {
        let row = OutputRow {
            txid: "abc123".into(),
            output_index: 2.0,
            output_script: Some("76a914".into()),
            topic: "tm_test".into(),
            satoshis: Some(1000.0),
            outputs_consumed: Some("[]".into()),
            consumed_by: Some("[]".into()),
            spent: Some(0.0),
            block_height: Some(850000.0),
            score: Some(42.5),
            beef: None,
        };
        let output = row.into_output();
        assert_eq!(output.txid, "abc123");
        assert_eq!(output.output_index, 2);
        assert_eq!(output.output_script, vec![0x76, 0xa9, 0x14]);
        assert_eq!(output.satoshis, 1000);
        assert_eq!(output.topic, "tm_test");
        assert!(!output.spent);
        assert_eq!(output.block_height, Some(850000));
        assert_eq!(output.score, Some(42.5));
        assert!(output.beef.is_none());
    }

    #[test]
    fn output_row_conversion_with_beef() {
        let row = OutputRow {
            txid: "abc".into(),
            output_index: 0.0,
            output_script: None,
            topic: "t".into(),
            satoshis: None,
            outputs_consumed: None,
            consumed_by: None,
            spent: Some(1.0),
            block_height: None,
            score: None,
            beef: Some("BEEF".into()),
        };
        let output = row.into_output();
        assert!(output.spent);
        assert!(output.output_script.is_empty());
        assert_eq!(output.satoshis, 0);
        assert!(output.block_height.is_none());
        assert_eq!(output.beef.unwrap(), vec![0xBE, 0xEF]);
    }

    /// E585-LAND-DELTA-L1: routed through `d1::beef_of_hex_column`, the
    /// read-back answers as before: '' (`hex(NULL)` under the LEFT JOIN, or
    /// an `X''` BLOB) is an EMPTY BEEF, NULL none, hex in either case bytes.
    #[test]
    fn output_row_beef_read_back_keeps_its_answers() {
        let read = |beef: Option<&str>| {
            OutputRow {
                txid: "abc".into(),
                output_index: 0.0,
                output_script: None,
                topic: "t".into(),
                satoshis: None,
                outputs_consumed: None,
                consumed_by: None,
                spent: None,
                block_height: None,
                score: None,
                beef: beef.map(String::from),
            }
            .into_output()
            .beef
        };
        assert_eq!(read(Some("")), Some(vec![]));
        assert_eq!(read(None), None);
        assert_eq!(read(Some("BEEF")), Some(vec![0xBE, 0xEF]));
        assert_eq!(read(Some("beef")), Some(vec![0xBE, 0xEF]));
    }

    #[test]
    fn output_row_json_arrays() {
        let consumed = vec![Outpoint::new("tx1", 0), Outpoint::new("tx2", 1)];
        let json = serde_json::to_string(&consumed).unwrap();

        let row = OutputRow {
            txid: "abc".into(),
            output_index: 0.0,
            output_script: None,
            topic: "t".into(),
            satoshis: None,
            outputs_consumed: Some(json.clone()),
            consumed_by: Some(json),
            spent: None,
            block_height: None,
            score: None,
            beef: None,
        };
        let output = row.into_output();
        assert_eq!(output.outputs_consumed.len(), 2);
        assert_eq!(output.outputs_consumed[0].txid, "tx1");
        assert_eq!(output.consumed_by[1].output_index, 1);
    }

    #[test]
    fn select_outputs_sql_no_beef() {
        let sql = D1Storage::select_outputs(false);
        assert!(sql.contains("FROM outputs o"));
        assert!(!sql.contains("LEFT JOIN"));
        assert!(!sql.contains("beef"));
    }

    #[test]
    fn select_outputs_sql_with_beef() {
        let sql = D1Storage::select_outputs(true);
        assert!(sql.contains("LEFT JOIN transactions t"));
        assert!(sql.contains("hex(t.beef) as beef"));
    }

    /// The batched-outpoint SQL (#289) must actually execute on the
    /// production schema — row-value `IN (VALUES …)` is newer SQLite surface
    /// area, so prove it against a real database built from
    /// `OVERLAY_MIGRATIONS`, and prove the row selection is per-OUTPOINT
    /// (txid alone must not match a different vout).
    #[test]
    fn outputs_batch_sql_selects_exact_outpoints_real_sqlite() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                let msg = e.to_string().to_ascii_lowercase();
                assert!(
                    msg.contains("duplicate column"),
                    "production migration failed under real SQLite: {e}\n{sql}"
                );
            }
        }

        for (txid, vout) in [("aa", 0), ("aa", 1), ("bb", 0), ("cc", 7)] {
            conn.execute(
                "INSERT INTO outputs (txid, outputIndex, topic, spent) VALUES (?1, ?2, 'tm_t', 0)",
                rusqlite::params![txid, vout],
            )
            .unwrap();
            conn.execute(
                "INSERT OR IGNORE INTO transactions (txid, beef) VALUES (?1, x'beef')",
                rusqlite::params![txid],
            )
            .unwrap();
        }

        // Ask for (aa,1), (cc,7) and one absent outpoint (bb,9).
        let sql = D1Storage::outputs_batch_sql(true, 3);
        let mut stmt = conn
            .prepare(&sql)
            .expect("batch SQL must parse on real SQLite");
        let rows: Vec<(String, u32)> = stmt
            .query_map(
                rusqlite::params!["aa", 1u32, "cc", 7u32, "bb", 9u32],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, u32>(1)?)),
            )
            .unwrap()
            .map(Result::unwrap)
            .collect();

        let mut sorted = rows.clone();
        sorted.sort();
        assert_eq!(
            sorted,
            vec![("aa".into(), 1), ("cc".into(), 7)],
            "exactly the requested present outpoints — never txid-only matches \
             (aa,0 / bb,0) nor phantom rows for absent outpoints"
        );
    }

    #[test]
    fn output_row_null_defaults() {
        let row = OutputRow {
            txid: "x".into(),
            output_index: 0.0,
            output_script: None,
            topic: "t".into(),
            satoshis: None,
            outputs_consumed: None,
            consumed_by: None,
            spent: None,
            block_height: None,
            score: None,
            beef: None,
        };
        let output = row.into_output();
        assert_eq!(output.satoshis, 0);
        assert!(!output.spent);
        assert!(output.outputs_consumed.is_empty());
        assert!(output.consumed_by.is_empty());
        assert!(output.output_script.is_empty());
        assert!(output.beef.is_none());
        assert!(output.block_height.is_none());
        assert!(output.score.is_none());
    }

    /// Engine 0.2.2: the page's two reads and the UHRP index row run on the
    /// production schema (`OVERLAY_MIGRATIONS` under real SQLite): the held
    /// inputs of a topic by `[txid, vout]` pairs, exact per outpoint and per
    /// topic; the applied txids of a topic; the index row inserted once,
    /// a second insert of the same key ignored, not an error.
    #[test]
    fn page_022_the_page_reads_and_the_uhrp_row_run_on_the_production_schema() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                assert!(
                    e.to_string()
                        .to_ascii_lowercase()
                        .contains("duplicate column"),
                    "{e}\n{sql}"
                );
            }
        }
        for (txid, vout, topic) in [("aa", 0, "tm_t"), ("aa", 1, "tm_t"), ("bb", 0, "tm_other")] {
            conn.execute(
                "INSERT INTO outputs (txid, outputIndex, topic, spent) VALUES (?1, ?2, ?3, 0)",
                rusqlite::params![txid, vout, topic],
            )
            .unwrap();
        }
        let mut stmt = conn.prepare(&D1Storage::topic_outputs_sql()).unwrap();
        let mut held: Vec<(String, i64)> = stmt
            .query_map(
                rusqlite::params!["tm_t", r#"[["aa",0],["aa",1],["bb",0],["cc",3]]"#],
                |r| Ok((r.get("txid")?, r.get("outputIndex")?)),
            )
            .unwrap()
            .map(Result::unwrap)
            .collect();
        held.sort();
        assert_eq!(held, [("aa".to_string(), 0), ("aa".to_string(), 1)]);

        for (txid, topic) in [("aa", "tm_t"), ("bb", "tm_other")] {
            conn.execute(
                "INSERT INTO applied_transactions (txid, topic) VALUES (?1, ?2)",
                rusqlite::params![txid, topic],
            )
            .unwrap();
        }
        let mut stmt = conn.prepare(APPLIED_OF_TXIDS_SQL).unwrap();
        let applied: Vec<String> = stmt
            .query_map(rusqlite::params!["tm_t", r#"["aa","bb","cc"]"#], |r| {
                r.get(0)
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(applied, ["aa"]);

        for _ in 0..2 {
            conn.execute(
                crate::d1_discovery::UHRP_INSERT_UNLESS_HELD_SQL,
                rusqlite::params!["aa", 0, "url", "key", "https://x.example", 0, 1],
            )
            .unwrap();
        }
        let rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM uhrp_records", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 1);
    }

    /// Engine 0.2.2: an output's statements are the same one at a time and
    /// in a page's batch: the row, then its BEEF (the GASP form when GASP).
    #[test]
    fn page_022_an_output_is_the_same_statements_in_a_batch() {
        let mut output = Output {
            txid: "aa".into(),
            output_index: 0,
            output_script: vec![],
            satoshis: 1,
            topic: "tm_t".into(),
            spent: false,
            outputs_consumed: vec![],
            consumed_by: vec![],
            beef: Some(vec![0xbe, 0xef]),
            block_height: None,
            score: None,
        };
        let sqls = |o: &Output, gasp| {
            D1Storage::output_queries(o, gasp)
                .iter()
                .map(|q| q.sql().to_string())
                .collect::<Vec<_>>()
        };
        let gasp = sqls(&output, true);
        assert_eq!(gasp.len(), 2);
        assert!(gasp[0].starts_with("INSERT OR IGNORE INTO outputs"));
        assert_eq!(gasp[1], INSERT_OUTPUT_TX_GASP_SQL);
        assert_eq!(sqls(&output, false)[1], INSERT_OUTPUT_TX_SQL);
        output.beef = None;
        assert_eq!(sqls(&output, true).len(), 1);
    }
    /// Lane COINBASE-100, Part B: a stored row is marked proven only by the
    /// proof verified for it. Over the SHIPPED statements under real SQLite,
    /// with the engine's own stitch: (a) a consuming row Y whose stored BEEF
    /// carries an UNVERIFIED own bump, its parent X's proof completed: X is
    /// latched by `UPDATE_TX_BEEF_SQL` at its height, Y's write-back
    /// (`UPDATE_TX_BEEF_KEEPING_PROOF_SQL`) keeps Y's `has_proof` and
    /// `proofHeight` and its BEEF carries X's path; (b) a pushed proof whose
    /// leaf for the subject holds its hash without the txid flag is attached
    /// and latched; (c) the premise: the latch `update_transaction_beef`
    /// computes for Y's stitched bytes would have marked Y proven.
    #[test]
    fn cb100b_the_consuming_row_keeps_its_proof_state_real_sqlite() {
        use bsv_rs::script::{LockingScript, Script, UnlockingScript};
        use bsv_rs::transaction::{
            Beef, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
        };
        use overlay_engine::engine::Engine;
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                let msg = e.to_string().to_ascii_lowercase();
                assert!(msg.contains("duplicate column"), "migration: {e}\n{sql}");
            }
        }
        let lock =
            LockingScript::from_hex("76a914000000000000000000000000000000000000000088ac").unwrap();
        let tx_of = |salt: u8| {
            let mut tx = Transaction::new();
            tx.inputs.push(TransactionInput {
                source_txid: Some(format!("{salt:02x}").repeat(32)),
                source_output_index: 0,
                unlocking_script: Some(UnlockingScript::from_script(Script::new())),
                ..Default::default()
            });
            tx.outputs.push(TransactionOutput::new(1_000, lock.clone()));
            tx
        };
        let path_of = |txid: &str, height: u32, flagged: bool| {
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
        };
        let row = |txid: &str| -> (i64, Option<i64>, Vec<u8>) {
            conn.query_row(
                "SELECT has_proof, proofHeight, beef FROM transactions WHERE txid = ?1",
                [txid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
        };
        let own_height = |beef: &[u8], txid: &str| {
            let beef = Beef::from_binary(beef).unwrap();
            let at = beef.find_txid(txid)?.bump_index()?;
            beef.bumps.get(at).map(|b| b.block_height)
        };

        // (a)
        let x = tx_of(0xaa);
        let mut y = Transaction::new();
        let mut input = TransactionInput::new(x.id(), 0);
        input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
        input.source_transaction = Some(Box::new(x.clone()));
        y.inputs.push(input);
        y.outputs.push(TransactionOutput::new(900, lock.clone()));
        let (xid, yid) = (x.id(), y.id());
        let y_beef = Engine::stitch_proof_into_stored_beef(
            &y.to_beef(true).unwrap(),
            &yid,
            &path_of(&yid, 850_001, true),
        )
        .unwrap();
        for (txid, beef) in [(&xid, x.to_beef(true).unwrap()), (&yid, y_beef.clone())] {
            conn.execute(INSERT_OUTPUT_TX_SQL, rusqlite::params![txid, beef])
                .unwrap();
        }
        assert_eq!(row(&yid).0, 0, "the admit path writes has_proof = 0");
        let x_proof = path_of(&xid, 850_000, true);
        let x_stitched =
            Engine::stitch_proof_into_stored_beef(&x.to_beef(true).unwrap(), &xid, &x_proof)
                .unwrap();
        let (latch, height) = D1Storage::stitch_latch(&xid, &x_stitched);
        conn.execute(
            UPDATE_TX_BEEF_SQL,
            rusqlite::params![xid, x_stitched, latch, height],
        )
        .unwrap();
        assert_eq!((row(&xid).0, row(&xid).1), (1, Some(850_000)), "X latched");
        let y_stitched = Engine::stitch_proof_into_stored_beef(&y_beef, &xid, &x_proof).unwrap();
        // (c) the premise: the latch of Y's stitched bytes is Y's own
        // unverified bump, which `update_transaction_beef` would latch.
        assert_eq!(
            D1Storage::stitch_latch(&yid, &y_stitched),
            (1, Some(850_001.0))
        );
        conn.execute(
            UPDATE_TX_BEEF_KEEPING_PROOF_SQL,
            rusqlite::params![yid, y_stitched],
        )
        .unwrap();
        let (y_flag, y_height, y_bytes) = row(&yid);
        assert_eq!((y_flag, y_height), (0, None), "Y keeps its own proof state");
        assert_eq!(
            own_height(&y_bytes, &xid),
            Some(850_000),
            "Y carries X's path"
        );

        // (b)
        let s = tx_of(0xcc);
        let sid = s.id();
        conn.execute(
            INSERT_OUTPUT_TX_SQL,
            rusqlite::params![sid, s.to_beef(true).unwrap()],
        )
        .unwrap();
        let stitched = Engine::stitch_proof_into_stored_beef(
            &s.to_beef(true).unwrap(),
            &sid,
            &path_of(&sid, 850_002, false),
        )
        .unwrap();
        let (latch, height) = D1Storage::stitch_latch(&sid, &stitched);
        conn.execute(
            UPDATE_TX_BEEF_SQL,
            rusqlite::params![sid, stitched, latch, height],
        )
        .unwrap();
        assert_eq!(
            (row(&sid).0, row(&sid).1),
            (1, Some(850_002)),
            "an unflagged leaf holding the subject is attached and latched"
        );
    }

    /// Lane COINBASE-100-C-FOLD-2: the latch `update_transaction_beef` binds
    /// (`stitch_latch`, into `UPDATE_TX_BEEF_SQL`, shipped, under real SQLite)
    /// and the pot store's compaction gate (`pot_beef_has_proof`) take an
    /// entry's BUMP index only when that BUMP carries its txid at level 0: a
    /// row whose bytes make a FALSE PROOF CLAIM (the named BUMP past the
    /// BEEF's, carrying another txid, or another BUMP carrying it) is written
    /// `has_proof = 0` with no `proofHeight`; the honest claim latches.
    #[test]
    fn cb100f2_c_the_latch_never_takes_a_false_proof_claim_real_sqlite() {
        use bsv_rs::script::{LockingScript, Script, UnlockingScript};
        use bsv_rs::transaction::{
            Beef, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
        };
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                let msg = e.to_string().to_ascii_lowercase();
                assert!(msg.contains("duplicate column"), "migration: {e}\n{sql}");
            }
        }
        let lock =
            LockingScript::from_hex("76a914000000000000000000000000000000000000000088ac").unwrap();
        let mut x = Transaction::new();
        x.inputs.push(TransactionInput {
            source_txid: Some("aa".repeat(32)),
            source_output_index: 0,
            unlocking_script: Some(UnlockingScript::from_script(Script::new())),
            ..Default::default()
        });
        x.outputs.push(TransactionOutput::new(1_000, lock));
        let xid = x.id();
        let path = |txid: &str, height: u32| {
            MerklePath::new(
                height,
                vec![vec![
                    MerklePathLeaf::new_txid(0, txid.to_string()),
                    MerklePathLeaf::new(1, "ee".repeat(32)),
                ]],
            )
            .unwrap()
        };
        let naming = |bumps: &[MerklePath], named: Option<usize>| {
            let mut beef = Beef::new();
            beef.bumps.extend(bumps.iter().cloned());
            beef.merge_raw_tx(x.to_binary(), named);
            beef.to_binary()
        };
        let carrier = path(&xid, 850_000);
        let elsewhere = path(&"dd".repeat(32), 850_001);
        let shapes = [
            ("names a BUMP past the BEEF's", naming(&[], Some(0)), None),
            (
                "no BUMP carries it",
                naming(std::slice::from_ref(&elsewhere), Some(0)),
                None,
            ),
            (
                "another BUMP carries it",
                naming(&[elsewhere.clone(), carrier.clone()], Some(0)),
                None,
            ),
            (
                "the named BUMP carries it",
                naming(&[elsewhere, carrier], Some(1)),
                Some(850_000),
            ),
        ];
        for (what, bytes, height) in shapes {
            let (latch, at) = D1Storage::stitch_latch(&xid, &bytes);
            conn.execute(UPDATE_TX_BEEF_SQL, rusqlite::params![xid, bytes, latch, at])
                .unwrap();
            let row: (i64, Option<i64>) = conn
                .query_row(
                    "SELECT has_proof, proofHeight FROM transactions WHERE txid = ?1",
                    [&xid],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(
                row,
                (i64::from(height.is_some()), height),
                "{what}: the stored latch"
            );
            assert_eq!(
                overlay_discovery::pot::storage::pot_beef_has_proof(&xid, &bytes),
                height.is_some(),
                "{what}: the pot store's compaction gate"
            );
        }
    }
}
