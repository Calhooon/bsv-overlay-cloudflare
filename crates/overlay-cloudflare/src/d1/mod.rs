//! D1 database helpers — parameterized queries for Cloudflare D1.
//!
//! Adapted from ~/bsv/rust-wallet-infra/src/d1/mod.rs.
//! Provides Query builder with typed bind values and row deserialization.

use crate::d1_ledger::Counted;
use serde::de::DeserializeOwned;
use worker::wasm_bindgen::JsValue;
use worker::{D1Database, D1PreparedStatement};

// =============================================================================
// Query Value
// =============================================================================

/// A value that can be bound to a D1 prepared statement.
#[derive(Debug, Clone, PartialEq)]
pub enum QVal {
    /// SQL NULL.
    Null,
    /// An integer.
    Int(i64),
    /// Text.
    Text(String),
    /// A boolean, bound as 1 or 0.
    Bool(bool),
    /// A blob.
    Blob(Vec<u8>),
    /// A float.
    Float(f64),
}

impl QVal {
    /// The value as D1's JavaScript binding takes it.
    pub fn to_js(&self) -> JsValue {
        match self {
            Self::Null => JsValue::null(),
            Self::Int(i) => JsValue::from_f64(*i as f64),
            Self::Text(s) => JsValue::from_str(s),
            Self::Bool(b) => JsValue::from_f64(if *b { 1.0 } else { 0.0 }),
            Self::Blob(b) => worker::serde_wasm_bindgen::to_value(b).unwrap_or(JsValue::null()),
            Self::Float(f) => JsValue::from_f64(*f),
        }
    }
}

// Conversion traits
impl From<i64> for QVal {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl From<i32> for QVal {
    fn from(v: i32) -> Self {
        Self::Int(v as i64)
    }
}
impl From<u32> for QVal {
    fn from(v: u32) -> Self {
        Self::Int(v as i64)
    }
}
impl From<u64> for QVal {
    fn from(v: u64) -> Self {
        Self::Int(v as i64)
    }
}
impl From<String> for QVal {
    fn from(v: String) -> Self {
        Self::Text(v)
    }
}
impl From<&str> for QVal {
    fn from(v: &str) -> Self {
        Self::Text(v.to_string())
    }
}
impl From<bool> for QVal {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}
impl From<Vec<u8>> for QVal {
    fn from(v: Vec<u8>) -> Self {
        Self::Blob(v)
    }
}
impl From<&[u8]> for QVal {
    fn from(v: &[u8]) -> Self {
        Self::Blob(v.to_vec())
    }
}
impl From<f64> for QVal {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl<T: Into<QVal>> From<Option<T>> for QVal {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::Null,
        }
    }
}

// =============================================================================
// Query Builder
// =============================================================================

/// Builds a parameterized D1 query with bind values.
#[derive(Clone)]
pub struct Query {
    sql: String,
    params: Vec<QVal>,
}

impl Query {
    /// A query of `sql` with no binds yet.
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: Vec::new(),
        }
    }

    /// Bind the next `?` to `val`.
    pub fn bind(mut self, val: impl Into<QVal>) -> Self {
        self.params.push(val.into());
        self
    }

    /// The SQL text this query will prepare.
    ///
    /// Exists so a WRITE path can be pinned BEHAVIOURALLY without a
    /// `D1Database` (bsv-low #283): `execute` needs a live D1 binding and is
    /// unreachable natively, which is exactly how a writer can be silently
    /// neutered while every test stays green. With these two accessors a test
    /// can take the query the real writer builds and replay it against real
    /// SQLite. Read-only; no way to mutate a built query.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The bound parameters, in bind order. See [`Query::sql`].
    pub fn params(&self) -> &[QVal] {
        &self.params
    }

    /// Prepare the query on `db` with its binds.
    pub fn prepare(&self, db: &D1Database) -> Result<D1PreparedStatement, String> {
        let stmt = db.prepare(&self.sql);
        if self.params.is_empty() {
            return Ok(stmt);
        }
        let js_values: Vec<JsValue> = self.params.iter().map(|v| v.to_js()).collect();
        stmt.bind(&js_values).map_err(|e| e.to_string())
    }

    // bsv-low #499: the three awaits below are the overlay's ONE D1 seam, each counted on the request's rows
    // ledger (`crate::d1_ledger`): every engine and discovery statement goes through them.
    /// Run the query on `db` and read every row, counted on the request's rows ledger.
    pub async fn fetch_all<T: DeserializeOwned>(self, db: &D1Database) -> Result<Vec<T>, String> {
        let stmt = self.prepare(db)?;
        let result = stmt.counted_all().await.map_err(|e| e.to_string())?;
        result.results::<T>().map_err(|e| e.to_string())
    }

    /// Run the query on `db` and read one row, the leading one if any, counted on the request's rows ledger.
    pub async fn fetch_optional<T: DeserializeOwned>(
        self,
        db: &D1Database,
    ) -> Result<Option<T>, String> {
        let stmt = self.prepare(db)?;
        stmt.counted_first::<T>().await.map_err(|e| e.to_string())
    }

    /// Run the query on `db` for its effect, counted on the request's rows ledger.
    pub async fn execute(self, db: &D1Database) -> Result<(), String> {
        let stmt = self.prepare(db)?;
        stmt.counted_run().await.map_err(|e| e.to_string())?;
        Ok(())
    }
}

// =============================================================================
// WHERE clause builder
// =============================================================================

/// Builds a `WHERE` clause from `AND`ed conditions and their binds.
#[derive(Default)]
pub struct WhereBuilder {
    clauses: Vec<String>,
    params: Vec<QVal>,
}

impl WhereBuilder {
    /// An empty builder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add `col = ?` bound to `val`.
    pub fn eq(mut self, col: &str, val: impl Into<QVal>) -> Self {
        self.clauses.push(format!("{col} = ?"));
        self.params.push(val.into());
        self
    }

    /// Append a raw parameterized clause. `clause` must contain exactly the
    /// same number of `?` placeholders as `params.len()`. Useful for OR
    /// groups the builder doesn't express directly.
    pub fn raw(mut self, clause: &str, params: Vec<QVal>) -> Self {
        self.clauses.push(clause.to_string());
        self.params.extend(params);
        self
    }

    /// Add `col >= ?` bound to `val`.
    pub fn gte(mut self, col: &str, val: impl Into<QVal>) -> Self {
        self.clauses.push(format!("{col} >= ?"));
        self.params.push(val.into());
        self
    }

    /// Add an `IN (?, ?, ...)` clause with multiple values.
    pub fn in_vals(mut self, col: &str, vals: Vec<QVal>) -> Self {
        if vals.is_empty() {
            return self;
        }
        let placeholders = vec!["?"; vals.len()].join(", ");
        self.clauses.push(format!("{col} IN ({placeholders})"));
        self.params.extend(vals);
        self
    }

    /// The ` WHERE ...` text (empty with no clause) and its binds, in order.
    pub fn build(self) -> (String, Vec<QVal>) {
        if self.clauses.is_empty() {
            (String::new(), Vec::new())
        } else {
            (
                format!(" WHERE {}", self.clauses.join(" AND ")),
                self.params,
            )
        }
    }
}

// =============================================================================
// Migration helper
// =============================================================================

/// Decode a stored BEEF's `hex(beef) AS beef` read-back (SQLite `hex()` emits
/// UPPERCASE; `hex::decode` accepts either case). Empty or undecodable is
/// `None`: an unusable row is never served as bytes. `hex()` of a TEXT value
/// is the hex of its UTF-8 bytes, so a BEEF stored as hex TEXT reads back as
/// those ASCII bytes and the door refuses it. ONE function for EVERY Worker
/// read-back of a stored BEEF (`transactions`, `pot_beefs`) and for the
/// stored-rows reader (`stored_rows`, the land lens E585-LAND-L3), so the
/// reader types a column exactly as the Worker does. Two callers keep an
/// EMPTY read-back as an empty BEEF, as they always did (the land delta lens
/// E585-LAND-DELTA-L1): `d1_storage` `OutputRow::into_output` (the engine's
/// `Output.beef`) and `reorg_sweep`'s transactions leg; each says why at its
/// call. Pinned by `tests::every_hex_beef_read_back_calls_the_one_reader`.
#[must_use]
pub fn beef_of_hex_column(row_beef: Option<String>) -> Option<Vec<u8>> {
    let bytes = hex::decode(row_beef?).ok()?;
    if bytes.is_empty() {
        None
    } else {
        Some(bytes)
    }
}

/// Run a list of SQL migration statements against D1.
///
/// The runner executes EVERY statement on EVERY cold start and propagates
/// errors — so an additive `ALTER TABLE ... ADD COLUMN` would fail with
/// "duplicate column name" on the second start. Exactly that case (and only
/// that case) is ignored via [`migration_error_is_benign`].
pub async fn run_migrations(db: &D1Database, statements: &[&str]) -> Result<(), String> {
    for sql in statements {
        if let Err(e) = Query::new(*sql).execute(db).await {
            if migration_error_is_benign(sql, &e) {
                continue;
            }
            return Err(e);
        }
    }
    Ok(())
}

/// Whether a migration-statement error is the expected re-run outcome of an
/// additive migration rather than a real fault: true IFF the statement is an
/// `ALTER TABLE` (case-insensitive, leading whitespace ignored) AND the
/// error message reports a duplicate column (case-insensitive). Any other
/// error — or a duplicate-column report from a non-ALTER statement — is NOT
/// benign and must propagate.
pub fn migration_error_is_benign(sql: &str, err: &str) -> bool {
    sql.trim_start()
        .to_ascii_uppercase()
        .starts_with("ALTER TABLE")
        && err.to_ascii_lowercase().contains("duplicate column")
}

/// True IFF `sql` is one of the additive, re-run-safe statement shapes the
/// overlay migration list is permitted to hold: `CREATE` (IF NOT EXISTS),
/// `ALTER TABLE` (additive; a re-run duplicate-column error is benign, see
/// [`migration_error_is_benign`]), `INSERT OR IGNORE` (a PK-deduped data
/// carry), or `DROP INDEX IF EXISTS` / `DROP TRIGGER IF EXISTS` (derived structures, so
/// dropping one loses no row and IF EXISTS makes the whole-list re-run a
/// no-op). Plain `INSERT`, `DROP TABLE`, `DROP COLUMN` and a bare `DROP INDEX`
/// are NOT additive and answer false.
///
/// This is the ONE predicate behind both the pinned `migrations_are_valid_sql`
/// test and the native out-of-band migration emitter
/// ([`crate::migration_emitter`]): one predicate, two callers, so the
/// out-of-band prod `--file` step can never emit a statement the shipped
/// runner would not treat as additive.
pub fn migration_statement_is_additive(sql: &str) -> bool {
    let trimmed = sql.trim().to_uppercase();
    trimmed.starts_with("CREATE")
        || trimmed.starts_with("ALTER TABLE")
        || trimmed.starts_with("INSERT OR IGNORE")
        || trimmed.starts_with("DROP INDEX IF EXISTS")
        || trimmed.starts_with("DROP TRIGGER IF EXISTS")
}

/// The certification state of THIS isolate: the latch, and the back-off of a read it could not make.
///
/// Workers isolates are single-threaded, but the atomics keep the guard sound
/// under any future threading model. A fresh isolate starts unlatched, so every
/// cold start reads the certificate (and replays the list when it is stale).
pub struct CertState {
    applied: std::sync::atomic::AtomicBool,
    not_before_ms: std::sync::atomic::AtomicI64,
    backoff_ms: std::sync::atomic::AtomicI64,
}

impl CertState {
    /// A fresh isolate's state: unlatched, no back-off.
    pub const fn new() -> Self {
        Self {
            applied: std::sync::atomic::AtomicBool::new(false),
            not_before_ms: std::sync::atomic::AtomicI64::new(0),
            backoff_ms: std::sync::atomic::AtomicI64::new(0),
        }
    }
}

impl Default for CertState {
    fn default() -> Self {
        Self::new()
    }
}

static OVERLAY_CERT: CertState = CertState::new();

/// The first wait after a certificate read that could not be made (bsv-low #1098): 15 s.
pub const CERTIFY_RETRY_BACKOFF_MS: i64 = 15_000;
/// The ceiling of the doubling wait: ten minutes.
pub const CERTIFY_RETRY_BACKOFF_MAX_MS: i64 = 600_000;

/// PURE (bsv-low #1098): the wait after one more read that could not be made, 15 s doubling to 10 minutes. The
/// app layer's `schema::next_backoff_ms` is the same ladder (a copy: the two crates link no common module), each
/// pinned at the same rungs.
pub fn next_certify_backoff_ms(previous_ms: i64) -> i64 {
    if previous_ms < CERTIFY_RETRY_BACKOFF_MS {
        CERTIFY_RETRY_BACKOFF_MS
    } else {
        previous_ms
            .saturating_mul(2)
            .min(CERTIFY_RETRY_BACKOFF_MAX_MS)
    }
}

/// The reading of the persisted certificate (bsv-low #1098).
#[derive(Debug, Clone, PartialEq)]
pub enum MigrationState {
    /// Both rows certify this build's list.
    Current,
    /// A row is absent or differs, or the table is not there yet (a first boot, a pre-gate database): replay.
    Stale,
    /// A read FAILED (D1 overloaded, a transport fault): never a replay.
    CouldNotRead(String),
}

/// PURE (bsv-low #1098): the three-way reading of the two certificate reads. `fp` is `None` when the count read was
/// not followed by the fingerprint read. A read error naming a missing table is `Stale` (the first boot: the
/// certificate's table is created by the list itself, so only a replay can make it); every other read error is
/// `CouldNotRead`.
pub fn migration_state_of(
    count: Result<Option<f64>, String>,
    fp: Option<Result<Option<f64>, String>>,
) -> MigrationState {
    fn read(r: Result<Option<f64>, String>, ok: impl Fn(f64) -> bool) -> Option<MigrationState> {
        match r {
            Ok(Some(v)) if ok(v) => None,
            Ok(_) => Some(MigrationState::Stale),
            Err(e) if e.to_ascii_lowercase().contains("no such table") => {
                Some(MigrationState::Stale)
            }
            Err(e) => Some(MigrationState::CouldNotRead(e)),
        }
    }
    if let Some(s) = read(count, migration_count_matches) {
        return s;
    }
    match fp {
        None => MigrationState::Stale,
        Some(fp) => read(fp, |v| v == migration_list_fingerprint() as f64)
            .unwrap_or(MigrationState::Current),
    }
}

/// What the certification needs of D1 and the isolate, so the rule runs natively over a double.
#[allow(async_fn_in_trait)]
pub trait CertPort {
    /// Read one `ops_counters` value by name.
    async fn read(&self, name: &str) -> Result<Option<f64>, String>;
    /// Replay [`OVERLAY_MIGRATIONS`] ([`run_migrations`]).
    async fn replay(&self) -> Result<(), String>;
    /// Write the certificate ([`MIGRATION_CERTIFY_SQL`]).
    async fn certify(&self) -> Result<(), String>;
    /// Bump `overlay_migrations_deferred_total`, best effort (a fault is swallowed).
    async fn note_deferred(&self);
    /// The clock, unix ms.
    fn now_ms(&self) -> i64;
    /// One log line.
    fn log(&self, line: &str);
}

struct D1Cert<'a>(&'a D1Database);

impl CertPort for D1Cert<'_> {
    async fn read(&self, name: &str) -> Result<Option<f64>, String> {
        #[derive(serde::Deserialize)]
        struct CountRow {
            value: f64,
        }
        Query::new("SELECT value FROM ops_counters WHERE name = ?1")
            .bind(name)
            .fetch_optional::<CountRow>(self.0)
            .await
            .map(|r| r.map(|r| r.value))
    }
    async fn replay(&self) -> Result<(), String> {
        run_migrations(self.0, OVERLAY_MIGRATIONS).await
    }
    async fn certify(&self) -> Result<(), String> {
        Query::new(MIGRATION_CERTIFY_SQL)
            .bind(OVERLAY_MIGRATION_COUNT as f64)
            .bind(migration_list_fingerprint() as f64)
            .execute(self.0)
            .await
            .map(|_| ())
    }
    async fn note_deferred(&self) {
        crate::ops::bump_counter(self.0, "overlay_migrations_deferred_total", 1).await;
    }
    fn now_ms(&self) -> i64 {
        worker::Date::now().as_millis() as i64
    }
    fn log(&self, line: &str) {
        worker::console_log!("{line}");
    }
}

/// Apply [`OVERLAY_MIGRATIONS`] at most once per isolate lifetime.
///
/// The migration list is hundreds of sequential D1 round-trips; running it
/// unguarded on EVERY request taxed every route ~2.5-3s under elevated D1 RTT
/// (bsv-low #255). The latch is set ONLY after a fully successful pass or a
/// certificate that matches, so a failed replay propagates its error and the
/// next request retries from the top (`run_migrations` is idempotent).
///
/// # A read it could not make never replays (bsv-low #1098, FIX-D1-LAUNCH)
///
/// L62's launch storm: D1 answered `D1 DB is overloaded` 17,872 times in 19
/// minutes, and every new isolate whose certificate read failed replayed the
/// whole list into the overloaded database (`Migration failed` 138). Now the
/// read is three-way ([`migration_state_of`]): `Stale` replays and certifies
/// as before (the deploy case); `CouldNotRead` NEVER replays: the isolate
/// records a not-before ([`next_certify_backoff_ms`], 15 s doubling to 10
/// minutes), logs one line (`[migrations] certification deferred until <ms>:
/// <error>`), bumps `overlay_migrations_deferred_total` best effort, and
/// answers `Ok(())`, as does every request inside the window (no read). Why
/// `Ok`: the request-path callers turn an `Err` into a failed request, which
/// under a storm is a 500 on a schema the deploy already certified. So a
/// request served on an uncertified isolate during a storm runs on the
/// DEPLOYED schema; a statement that names a column the deploy did not add
/// fails at prepare, as it does today. A replay that faults is still an
/// `Err` (the admin routes answer 500 on it).
pub async fn ensure_overlay_migrations(db: &D1Database) -> Result<(), String> {
    ensure_migrations_with(&D1Cert(db), &OVERLAY_CERT).await
}

/// The rule of [`ensure_overlay_migrations`] over a port and a state.
pub async fn ensure_migrations_with(port: &impl CertPort, st: &CertState) -> Result<(), String> {
    use std::sync::atomic::Ordering;
    if st.applied.load(Ordering::Acquire) {
        return Ok(());
    }
    let now = port.now_ms();
    if now < st.not_before_ms.load(Ordering::Acquire) {
        return Ok(());
    }
    // #411 (2026-08-26): VERSION GATE. A cold start costs one or two reads:
    // a certificate that matches skips the full replay. The counter row is
    // written ONLY after run_migrations returns Ok, so a wrong or missing
    // counter can only cause a replay, never a skipped migration.
    let count = port.read("overlay_migration_count").await;
    let count_ok = matches!(&count, Ok(Some(v)) if migration_count_matches(*v));
    let fp = if count_ok {
        Some(port.read("overlay_migration_fp").await)
    } else {
        None
    };
    match migration_state_of(count, fp) {
        MigrationState::Current => {
            st.backoff_ms.store(0, Ordering::Release);
            st.applied.store(true, Ordering::Release);
            Ok(())
        }
        MigrationState::CouldNotRead(e) => {
            let backoff = next_certify_backoff_ms(st.backoff_ms.load(Ordering::Acquire));
            st.backoff_ms.store(backoff, Ordering::Release);
            let until = now + backoff;
            st.not_before_ms.store(until, Ordering::Release);
            port.log(&format!(
                "[migrations] certification deferred until {until}: {e}"
            ));
            port.note_deferred().await;
            Ok(())
        }
        MigrationState::Stale => {
            port.replay().await?;
            // Review MEDIUM-4: a swallowed certify-write leaves the gate permanently
            // inert (the burst returns on every scale-up, invisibly): log it.
            if let Err(e) = port.certify().await {
                port.log(&format!(
                    "[#411] migration certify-write FAILED (gate inert until it lands): {e}"
                ));
            }
            st.backoff_ms.store(0, Ordering::Release);
            st.applied.store(true, Ordering::Release);
            Ok(())
        }
    }
}

/// PURE: does a persisted counter value certify the CURRENT migration list?
/// Exact equality only — an older count (upgrade pending) and a NEWER count
/// (a rollback to an older worker; its shorter list must still re-run so its
/// own tail statements exist) both answer false.
pub fn migration_count_matches(persisted: f64) -> bool {
    persisted == OVERLAY_MIGRATION_COUNT as f64
}

/// The certify upsert — two rows in one statement (count + content
/// fingerprint). Factored so a pin can assert the SHIPPED string's shape.
pub const MIGRATION_CERTIFY_SQL: &str =
    "INSERT INTO ops_counters (name, value) VALUES ('overlay_migration_count', ?1), \
     ('overlay_migration_fp', ?2) \
     ON CONFLICT(name) DO UPDATE SET value = excluded.value";

/// Review HIGH-2: certify CONTENT, not just count — an in-place edit of a
/// shipped statement keeps the list length unchanged and would otherwise
/// never apply anywhere again (a self-healing failure traded for a permanent
/// one). FNV-1a per statement, order-sensitive wrapping sum, folded to u32
/// (exactly representable in the ops_counters REAL).
pub fn migration_list_fingerprint() -> u32 {
    let mut acc: u32 = 0;
    for sql in OVERLAY_MIGRATIONS {
        let mut h: u32 = 0x811c_9dc5;
        for b in sql.as_bytes() {
            h ^= *b as u32;
            h = h.wrapping_mul(0x0100_0193);
        }
        acc = acc.wrapping_add(h);
    }
    acc
}

/// Number of overlay migration statements.
///
/// A LITERAL, deliberately — `OVERLAY_MIGRATIONS.len()` here would make
/// `migrations_are_valid_sql`'s equality move on both sides at once and assert
/// nothing (Rule 9). Bump it consciously when adding a migration.
/// 97 → 100 for #327 S8: `collected_markers_v2` + its data carry + its index.
/// 100 → 101 on the #283 merge: the `potparty_records.sigValid` ADD COLUMN.
/// 101 → 102 for #362: the `hopparty_records.markerValid` ADD COLUMN — the
/// same latch generalised to hop markers, which is what retires
/// `/hops-view`'s read-time ECDSA and its 150-row verify budget.
/// 102 → 103 for #355 + #367: `relatch_cursors`, the durable scan position of
/// the pass that re-latches BOTH verdict columns. One statement, one table,
/// overlay-only (no other service reads it, so epoch Rule 24 does not bite).
/// 103 → 104 for #217: `pot_records.firstSpentAt`, the WRITE-ONCE durable
/// hand-END anchor (`spentAt` is the #228 MOVING age gate and cannot double as
/// an audit fact). `/refund-view` reads it, so epoch Rule 24 DOES bite — the
/// app-layer issues the same statement itself (`low_app_layer::schema`).
/// 104 → 106 for bsv-low #371: `network_seen` (the overlay's OWN witness that
/// the network accepted a txid — never a caller's claim) +
/// `pot_records.spenderFinal` (the spender's bytes-finality, latched at spend
/// record time). Together they are the third verdict-gate arm: seen AND final
/// publishes at the SEEN finality bar; non-final (parked refunds, #323) and
/// unwitnessed (attacker-planted pointers, Rule 21) keep the merkle bar
/// verbatim. Both read by the app-layer, so epoch Rule 24 bites for both.
/// 106 → 107 for bsv-low handoff #2b: `pot_beefs.structurally_unprovable` —
/// the proof-poll retirement latch for stored txs that can NEVER acquire a
/// merkle proof because a chaintracks-verified spend of the same pot
/// outpoint by a DIFFERENT txid was recorded (the dominant class: a
/// superseded pre-signed refund, ~64% of refunds per bsv-low #369).
/// Overlay-internal — the app-layer reads `pot_beefs` only through explicit
/// `hex(beef)` joins, so epoch Rule 24 does NOT bite (no schema catch-up).
/// 111 → 112 for bsv-low #406: `pot_records.settleSigners` (who signed the
/// recorded spend — the verdict group's third member; display-tier ending
/// narration). See the migration comment.
/// 109 → 111 for brain-cutover M1: `claimValid` (tiered result-claim
/// verdict latch) + `rowValid` (hand-marker verdict latch) — see the
/// migration comments.
/// 107 → 109 for bsv-low #382: `hand_markers` (per-seat showdown-hand marker
/// index, outpoint-keyed from birth per the #327 S8 lesson) + its
/// gameId/createdAt read index. Overlay-internal (clients read via /lookup
/// ls_hand); display-only — no money path and no app-layer join reads it.
/// 117 → 118 for bsv-low #403 board paging (2026-08-29):
/// `idx_pot_records_chain_wins` — the whole-era chain-wins spine's scan
/// index (`low-app-layer logic::chain_wins_cte`). Index only, additive.
/// 136 → 137 (2026-09-04): `pot_records.spendDiscoveryAt` — the discovery
/// pass's examine stamp (its candidate query backs examined rows off an hour).
/// 137 → 140 for bsv-low M19 (2026-09-08): `chain_headers_seen` (the reorg
/// detector's per-height record), `idx_pot_records_confirmed_height` (the
/// revalidation sweep's window), `idx_result_markers_v2_gameId` (#428).
/// 140 → 145 for the M19 round-2 review: `reorg_sweep_state` (the walk
/// cursor), `pot_beefs.proofHeight` + `idx_pot_beefs_verified_height`,
/// `transactions.proofHeight` + `idx_transactions_proven_height`. Every
/// CREATE INDEX on a big table is pre-created out of band before the deploy
/// (see the M19 build log) so the cold-start run is a no-op.
/// 145 → 146 for bsv-low M19B-G1 (2026-09-08): `arcade_reorg_state`, the
/// Arcade reorg-event consumer's ONE persisted row (its cursor over
/// Arcade's orphaned-block feed and the event in progress, as a JSON
/// document). Overlay-internal; a primary-key read and an upsert only.
/// 146 → 147 for bsv-low M18-2 B (2026-09-10, the filing gate's HIGH-1):
/// `potrefund_records.refundValid` — 1 when the app-layer's `POST /record`
/// verified the backup's raw as the pot's PRE-SIGNED spend by BOTH committed
/// settle keys (`settle_signers_for_spend` = `Coop`, height-gated,
/// non-final); NULL on every chain-admitted row (admission is byte-format
/// only and has no pot to read). An ORDERING HINT the two live readers lead
/// on (`/refund-backups`, `ls_potrefund byPot`); never a filter. Unlike
/// `sigValid` it is UNFORGEABLE in a pot-scoped window (it needs a key the
/// attacker does not hold) and IMMUTABLE (written once, never re-latched).
/// 149 → 150 for bsv-low #451 slice C (2026-09-17): `hop_chain_probes`, the durable memo of the hops view's chain
/// probes (an isolate cache cannot carry across isolates).
/// 150 → 151 for bsv-low #451 slice C (iii): `tx_any_verdicts`, the durable memo of `/tx-any`'s unconfirmable verdicts.
/// 151 → 153 for bsv-low #451 slice C (iv): `tx_any_verdicts.kind` + `.evidence` (two additive ALTERs).
/// 153 → 155 for bsv-low #468 (2026-09-19): `pot_records.spenderPayASats` + `.spenderPayBSats` (two additive ALTERs).
/// 155 → 157 for bsv-low #469 (2026-09-19): `owed_rows` + `owed_state` (the owed list, computed on write).
/// 157 → 160 for bsv-low #469 decision 3 (2026-09-19): `hopsweep_records` + its two indexes (the filed hop sweeps).
/// 160 → 162 for bsv-low #486 (2026-10-06): `submit_refusals` + its age index (the door's refusal ledger).
/// 162 → 163 for bsv-low #492 (2026-10-07, the B3 lens fold M1): `collected_markers_v2.payTxid` (one additive ALTER).
/// 163 → 165 for bsv-low #576 (2026-10-08): `mutation_dead_letters` + its status index (the parked dead letters).
/// 165 → 167 for bsv-low #576's lens fold (2026-10-08, L4): the covering health index and the last-re-drive index.
/// 167 → 169 for bsv-low #576's delta-2 fold (2026-10-08, D2-M1): `mutation_dead_letters.class` (one additive ALTER)
/// and the per-class index.
/// 169 → 170 for bsv-low #555 (2026-10-09): `gasp_deferred_graphs`, the deferred GASP graphs' walks.
/// 170 → 171 for bsv-low #555's delta fold (2026-10-09, D-M2): `gasp_peer_health.yieldless_syncs` (one additive ALTER).
/// 171 → 175 for bsv-low #555's delta-2 fold (2026-10-09, D2-M1, D2-M2): `gasp_peer_health.first_yieldless_at` and
/// `.last_yieldless_at` (the streak in time), `gasp_deferred_graphs.origin` and `.configured` (the share by origin and
/// the reserve for configured peers); four additive ALTERs.
/// 175 → 178 for NL-6c (2026-10-09): `ef_deferred_jobs`, its state index and `ef_deferred_chunks` (the broadcast-gated
/// arm's deferred work and its bytes at rest).
/// 178 → 179 for NL-6d (2026-10-10): `ef_deferred_jobs.legs_from`, the corroboration's cursor (one additive ALTER).
/// 179 → 182 for bsv-low #585 (2026-10-09, door 4; 176-178 before the land onto NL-6c and NL-6d):
/// `gasp_deferred_graph_chunks` and `gasp_deferred_graphs.chunks` and `.gen` (a deferred graph's record of any size,
/// chunked across rows); one table, two additive ALTERs.
/// 182 → 185 for bsv-low #585 (2026-10-09, door 3; 179-181 before the land onto NL-6c and NL-6d):
/// `mutation_dead_letters.r2_key` and `.r2_bytes` (a letter whose BEEF is held in R2) and the index the health block
/// sums the bytes at rest from; two additive ALTERs, one index.
/// 185 → 186 for bsv-low #585 (2026-10-09, door 3's fold; 182 before the land onto NL-6c and NL-6d):
/// `beef_blob_sweep`, the one-row state of the orphan sweep over the queue's R2 objects (its cursor, the round in
/// progress, the last complete count); one table.
/// 186 → 188 for bsv-low #585 (2026-10-09, door 3's fold-4; 183-184 before the land onto NL-6c and NL-6d):
/// `beef_blob_sweep.last_unreadable` and `.last_unreadable_key` (the listed objects the last pass could not read,
/// skipped and named); two additive ALTERs.
/// 188 → 189 for N5 (align-engine-050, 2026-10-10, LOW's E585 land2 lens): `ef_deferred_sweep`, the one-row state of
/// the pass over the deferred EF jobs' R2 objects (its cursor, the round, the last complete count); one table.
/// 189 → 196 for L23R2-H1/M3: two empty permanent twins and five indexes for identity-owned reads.
/// 196 → 218 for bsv-low #638: the hop seat lookup index, write-derived links and seats, guarded backfills.
/// 218 → 220 for NS-3: compact tracker word projection.
/// 220 → 221 for NS3D-NOTE-5: scheduled refresh/sweep age index.
/// 221 → 222 for bsv-low #649 M1: `change_parked`, the notes a background flush withheld, parked for the cron.
/// 222 → 223 for bsv-low #649 N1: `change_parked.generation`, so a delivery deletes only the intent it read.
/// 223 → 226 for bsv-low #649 N2: `change_parked`'s retry state (attempts, next eligibility, exhausted).
/// 226 → 227 for bsv-low #649 N3: `change_parked_drain`, the index of the drain's order.
/// 227 → 228 for bsv-low #649 D3-M1: `change_parked_seq`, the one-row counter the park's tokens are taken from.
/// 228 → 230 for E649 L4 H1 (2026-10-13): `pot_announce_parked` (the app layer's park of the pot hook's
/// undelivered wake-ups, which its scheduled pass drains) and its due index; one table, one index.
/// 230 → 231 for E649 L4 N1 (2026-10-13): `pot_announce_seq`, the one-row counter the park's tokens are taken from
/// (ordered and never reused) and the batch's room under the park's ceiling (N3); one table.
/// 231 → 236 for engine 0.1.5 (2026-10-13): the tick lease, the source heartbeat and the one-day activity window
/// (the tick shared by the cron and the `TickAlarm` Durable Object).
/// 236 → 238 for engine 0.1.8 (2026-10-14): `gasp_expired_outpoints`, the GASP roots refused as expired and
/// remembered across runs, and its age index; one table, one index.
/// 238 to 241: durable quiet-peer cadence, independent of failure health.
/// 241 to 243: rolling sync cost readings and their age index.
/// 243 to 245: per-sync speed readings and their age index.
/// 245 to 253: compact fault memo, size accounting and transaction origin.
/// 253 to 254 for bsv-low #669 (2026-10-15): the owed list's `idx_owed_rows_claimable_hop` (leading with the json
/// `claimable` predicate), so the `/internal/tip-changed` hop-stranded stale mark SEEKS a covering index instead of
/// scanning `owed_rows` every block, without displacing the #662 withheld-payout read off its PK (the FIX-669
/// lens's NOTE-5).
/// 254 to 256 for engine 0.2.0 (#57): `gasp_route_faults`, one day of route faults counted apart from the peers'
/// health, and its age index.
/// 256 to 258 for bsv-low #669C (2026-10-15): DROP + re-CREATE `idx_owed_rows_claimable_hop` as a PARTIAL index
/// (`WHERE family = 'hop-stranded'`), so an in-progress owed row no longer pays an index write it never needed (the
/// owed first read's 18 -> 26 budget regression); the stale-mark subquery's COVERING SEARCH plan is unchanged.
/// 258 to 259 for bsv-low #672 (2026-10-15, RC-L30-COULD-NOT-JUDGE): `owed_spender_bytes`, the owed list's durable
/// content-addressed store of a hop spender's immutable outputs + input outpoints, so a courier-budget-cut recompute
/// never regresses a JUDGED "spent outside this game" row to "could not judge the spender". One table.
/// 259 to 260 for bsv-low #566 (2026-10-17, the W1-OBS-APPLAYER lens's M1): `owed_state.recomputeSeq`, the
/// identity's own recompute sequence, bumped by the snapshot's upsert and served on `/owed`. One column.
/// 260 to 262 for bsv-low #644 (W1.6): the two backfill passes' partial candidate indexes on `pot_records`.
/// 262 to 263 for bsv-low #643 (W1.6): the tip mark's (spent, recoveryHeight) index.
/// 263 to 267 for bsv-low #645 (W1.6): `count_network_seen`, its two triggers and its stamped backfill.
/// 267 to 276 for NS-COST-BAR-1: `pot_beefs_unprovable_set`, `count_pot_beefs_unprovable`, five triggers, two backfills.
/// 276 to 285 for NS-COST-BAR-1: `transactions_retired_set`, `count_transactions_retired`, five triggers, two backfills.
/// 285 to 291 for NS-COST-BAR-1: `count_pot_unspent_kind`, three triggers, `idx_pot_unspent_created`, its backfill.
/// 291 to 295 for NS-COST-BAR-1: the four relatch censuses' NULL-tier partial indexes.
/// 295 to 327 for bsv-low #674 (2026-10-17, with its lens fold): the leaderboard derived at the write
/// (`derived_board.rs`): four tables, four indexes, the total's row, twenty-one triggers (the page's cards and their
/// frags included), the guarded backfill and its `board-v1` stamp.
/// 327 to 329 for bsv-low #470 PRE557: `pot_records.blockTime`, the confirming block's header time, and the same
/// column on `pot_records_evicted`. Overlay-internal (no app-layer read, so epoch Rule 24 does not bite).
/// 329 to 330 for the PRE557 lens fold: `idx_pot_records_block_time_null`, the stamp step's partial index.
/// 330 to 334 for bsv-low #674's cutoff (lane W2-LB-674-CUTOFF): `board_era`, the `board_win_era` guard, the
/// `board_era_update` re-derivation, the row.
/// 334 to 336 for bsv-low #621 (L5): `network_seen.seenSource` and `network_seen.sourceAtMs`, the broadcaster that said
/// SEEN and its time. The app layer reads both (`/utxo-status.networkSeenBy`), so epoch Rule 24 bites: its
/// `LATCH_COLUMN_ALTERS` carry the same two statements.
/// 336 to 341 for bsv-low #771 (L1b): the app layer's chain-event intake, `tracker_chain_events` (the feed cursor, one
/// row), `tracker_reasks` (the durable re-ask queue) and its age index, and two partial indexes of `tx_words`' mined
/// rows (by height, by header hash) that select an event's affected set. The app layer's catch-up carries the two
/// CREATE TABLEs byte for byte and issues the three indexes on its scheduled path.
/// 341 to 342 for bsv-low #808 (FIX-808-PROBE-TIP): `hop_chain_probes.tipHeight`, the chain tip the owed walk had
/// read when it took the probe a memo records (NULL: a memo written before it, or by a writer with no tip). The app
/// layer reads it (`hops_view::probe_memo_read_sql`), so epoch Rule 24 bites: its `LATCH_COLUMN_ALTERS` carry the
/// same statement.
/// 342 to 343 for bsv-low #635 (B-COST-1): `worker_cost_daily`, the cost bar's rows. The app layer WRITES it (the
/// shared `d1_ledger` source) and carries no catch-up: a write that finds no table is restored into its isolate's
/// window and written by a later take, once the overlay has migrated.
/// 343 to 345 for bsv-low #825, #781 and #778 (B-FLEET-4): `conflict_fault_memo`, the conflict pass's per-pot fault
/// memo (`admit_fast::CONFLICT_FAULT_MEMO_CREATE`), and `applayer_scheduled_pass`, the app layer's last scheduled
/// pass and its phases' walls (the app layer's catch-up carries the CREATE byte for byte, `pass_meter::CREATE`).
/// 345 to 346 for bsv-low #607: the one-time conflict-spender repair cursor and done stamp.
/// 346 to 348 for bsv-low #848 (FAST-C, #461 design C): `handfile_batches` (one row per filed batch: the four
/// canonical payloads and the two signatures, keyed by the digest) and `handfile_rows` (each exploded row's place in
/// its batch), the app layer's `/record?kind=handfile`; its catch-up carries both CREATEs byte for byte. Two new
/// tables: no row is touched.
/// 348 to 349 for bsv-low #620 (L4): `overlay_chain_events`, the overlay's own cursor row on chaintracks' typed
/// chain-event feed (`chain_feed::CREATE`). Overlay-only: no other service reads it. Follows PR 151's 347 and 348.
/// 349 to 395 for #893: owed query keys, word joins, released-hop evidence, belt cursors, dirty triggers
/// (word subjects split for D1's compound limit) and the two game-bounded hydration indexes.
/// 395 to 396 for #893 (lane D2-OWED-BACKFILL): `idx_owed_rows_judged`, the scheduled drain's daily age re-mark.
/// 396 to 398 for #893 (lane D2-OWED-FOLD, the money lens's HIGH-1): `idx_owed_rows_sweep` (a tip dates the
/// claimable sweeps judged below it whose index status is not `unspent`, the courier-dependent ones; scoped to them
/// in place by D2-OWED-FOLD-3, so the statement reads only the rows it writes) and `idx_owed_rows_untipped` (a tipless judgement re-marked on the next tip).
/// 398 to 399 for #893 (lane D2-OWED-FOLD, HIGH-3): `idx_owed_rows_belt_turn`, the belt's round-robin by identity.
/// 399 to 401 for #893 (lane D2-OWED-FOLD, MEDIUM-1): `owed_dirty` by source key and by (identity, age), so no drain
/// statement scans the fleet's marks.
/// 401 to 402 for #893 (lane D2-OWED-FOLD, MEDIUM-5): `idx_owed_rows_unjudged`, the age repair's keyless rows.
/// 402 to 405 for #893 (lane D2-OWED-FOLD, LOW-2): `idx_owed_rows_identity_game` and the two triggers that keep
/// `owed_state.rows`, so a judge reads one game's rows and one state row.
/// 405 to 407 for #893 (lane D2-OWED-FOLD): `idx_owed_dirty_marked` and `idx_owed_dirty_identity` dropped (no reader
/// since MEDIUM-1; each cost every mark a write).
/// 407 to 409 for #893 (lane D2-OWED-FOLD-8): `released_hop_evidence_missing` and its dirty trigger (an evicted JOIN
/// whose bytes do not read names its released hops per verified seat: the judge's could-not-judge row).
// 410..469: 29 write-time dirty triggers (DROP + CREATE), and the two gauge indexes.
/// 469 to 473 for bsv-low #911 (lane D2-ACTOR-A): `owed_event_seq` (the owed events' database-monotonic `seq`),
/// `owed_event_dead_letters` (the `owed-events` DLQ's parked letters), `idx_released_missing_hop` (the `hop` event's
/// facts read) and `worker_cost_daily.queueOps` (the cost bar's queue family). The app layer reads and writes the
/// first two and the column: deploy the overlay first (its certified count at 473), then the app layer.
/// 473 to 474 for bsv-low #986 (FIX-986-COMPARE-2): `owed_actor_compare`, the app layer's standing fresh compare of
/// each owed actor (its ring writes it, `/health/invariants.owedActor.fleetCompare` reads it): the overlay first.
/// 474 to 475 for bsv-low #986 (FIX-986): `idx_pot_spent_unclassified`, the partial index of the params
/// backfill's second verdict candidate set (`d1_discovery::spent_unclassified_candidates_sql`). Index only.
/// 475 to 479 for bsv-low #1001 (FIX-1001): `idx_hopsweep_sweep` and three appended `owed_dirty` triggers
/// (`owed_dirty_transactions_proof_insert`, `_proof_update`, `owed_dirty_pot_records_update_filers`).
/// 479 to 493 for bsv-low #1010 (FIX-1010): fourteen appended `owed_dirty` triggers (`owed_dirty_hand_markers_insert`,
/// `_update`, `owed_dirty_proof_markers_insert`, `owed_dirty_proof_posts_insert`, `owed_dirty_result_markers_v2_update`,
/// `owed_dirty_transactions_delete`, `owed_dirty_potparty_records_insert_seats`, `_update_seats`,
/// `owed_dirty_pot_records_insert_seats`, `_update_seats`, `_delete_seats`, `owed_dirty_pot_beefs_insert_seats`, `owed_dirty_tx_words_delete`, `owed_dirty_owed_spender_bytes_delete`). Triggers only: the actor's mirror digest
/// does not move (its DDL holds the families' tables and indexes, no trigger).
/// 493 to 494 for bsv-low #1019 (FIX-1019): `pot_evictions.refusalClass`, the refusal's class the eviction's OPEN
/// marker records at the write (`eviction_class`), read by `/utxo-status` and `ls_pot spentStatus` beside the
/// chain word. A COLUMN of a mirrored family: the owed actor's schema digest moves (each actor rebuilds once).
/// 494 to 495 for bsv-low #1056 (FIX-1056-FOLD-3): `owed_actor_compare.lap`, a partial identity's lap in the fleet
/// compare (the keyset cursor over its game ids, the lap's zero and its overflow). Not a mirrored family: no actor
/// digest moves. The app layer reads it: the overlay first.
/// 495 to 496 for bsv-low #1146 (MARKER-BACKFILL): `hop_marker_backfill_state`, the one-row cursor, done flag and
/// totals of the one-time backfill of the hop markers the index holds (`hop_marker_backfill`). Not a mirrored family:
/// no actor digest moves.
/// 496 to 498 for bsv-low #1173 (OWED-1173): two appended `owed_dirty` triggers on `pot_beefs`
/// (`owed_dirty_pot_beefs_sweep_insert`, `_sweep_update`): a filed sweep's verified proof latched or withdrawn marks
/// the filers' seats (`hopsweep_records` by `idx_hopsweep_sweep`). Triggers only: no actor digest moves.
/// 498 to 500 for bsv-low #1184 (OWED-1184): two appended `owed_dirty` triggers (`owed_dirty_tx_words_delete_pointer`,
/// `owed_dirty_owed_spender_bytes_delete_pointer`): a word or spender's bytes deleted marks the seats whose hop the
/// index says that txid spent (`pot_records` by `idx_pot_spending`, the markers by `idx_hopparty_hop`), so the delete
/// reaches a Phase C actor. Triggers only: no actor digest moves.
/// 500 to 507 for bsv-low #1184 (OWED-1184-FOLD): the spender-bytes store bounded again: three indexes
/// (`idx_owed_spender_bytes_age`, `idx_hop_chain_probes_spender`, `idx_evicted_pot_spending`), the row count
/// `count_owed_spender_bytes`, its two triggers and its stamped backfill. Indexes of mirrored families: an INDEX-ONLY
/// actor digest move (`schema_plan_kept`: rows kept, no re-bootstrap, no re-judge). The app layer's sweeps name them:
/// the overlay first.
/// 507 to 508 for bsv-low #1282 (SEAT-MARK-1282): one appended `owed_dirty` trigger on `pot_records`
/// (`owed_dirty_pot_records_update_bound_seats`): a pot row's spend pointer or the bytes step's columns written marks
/// the verified hop markers the pot's committed keys seat whose hop the index does not hold spent by the pot (the
/// seats `pot_subjects` never named). A trigger only: no actor digest moves.
pub const OVERLAY_MIGRATION_COUNT: usize = 508;

/// bsv-low #848 (FAST-C): the filed handfile batches (`low-app-layer` `handfile::HANDFILE_BATCHES_CREATE`).
pub const HANDFILE_BATCHES_CREATE: &str = "CREATE TABLE IF NOT EXISTS handfile_batches (batchKey TEXT PRIMARY KEY, identity TEXT NOT NULL, gameId TEXT NOT NULL, hopTxid TEXT NOT NULL, payloadsHex TEXT NOT NULL, identitySigHex TEXT NOT NULL, settleSigHex TEXT NOT NULL, createdAt INTEGER)";
/// bsv-low #848 (FAST-C): each exploded row's place in its batch (`low-app-layer` `handfile::HANDFILE_ROWS_CREATE`).
pub const HANDFILE_ROWS_CREATE: &str = "CREATE TABLE IF NOT EXISTS handfile_rows (family TEXT NOT NULL, rowTxid TEXT NOT NULL, rowVout INTEGER NOT NULL, batchKey TEXT NOT NULL, idx INTEGER NOT NULL, PRIMARY KEY (family, rowTxid, rowVout))";

/// bsv-low #781, #778 (B-FLEET-4): the app layer's last scheduled pass, one row (`low-app-layer` `pass_meter`).
pub const APPLAYER_SCHEDULED_PASS_CREATE: &str = "CREATE TABLE IF NOT EXISTS applayer_scheduled_pass (id INTEGER PRIMARY KEY CHECK (id = 1), at INTEGER NOT NULL, started_at INTEGER NOT NULL, wall_ms INTEGER NOT NULL, phases TEXT NOT NULL, passes INTEGER NOT NULL DEFAULT 0)";

/// bsv-low #808: the tip a hop's chain-probe memo was taken at (`low-app-layer` `hops_view::ProbeMemo::tip_height`).
pub const HOP_CHAIN_PROBES_TIP_ALTER: &str =
    "ALTER TABLE hop_chain_probes ADD COLUMN tipHeight INTEGER";

/// bsv-low #771 (L1b): the chain-event feed's cursor, one row (`low-app-layer` `tracker_host::chain_events`).
/// FIX-771-L1: `seed` and `started_at` (the cursor the row was first written at, from `CHAIN_EVENTS_START_CURSOR`
/// or the operator's lever, and when) are in the CREATE itself, not an ALTER: the statement had shipped to no
/// deployment when they were added (PR 118 unreleased), so the count stays 341 and the fingerprint moves.
pub const TRACKER_CHAIN_EVENTS_CREATE: &str = "CREATE TABLE IF NOT EXISTS tracker_chain_events (id INTEGER PRIMARY KEY CHECK (id = 1), cursor TEXT NOT NULL, at INTEGER NOT NULL, last_kind TEXT, last_cursor TEXT, held_cursor TEXT, held_height INTEGER, held_txid TEXT, stop_cursor TEXT, stop_fault TEXT, tip_height INTEGER, tip_age_seconds INTEGER, seed TEXT, started_at INTEGER)";

/// bsv-low #771 (L1b): the durable re-ask queue a chain event writes in its cursor's batch.
pub const TRACKER_REASKS_CREATE: &str = "CREATE TABLE IF NOT EXISTS tracker_reasks (txid TEXT PRIMARY KEY, kind TEXT NOT NULL, height INTEGER NOT NULL, event_cursor TEXT NOT NULL, written_at INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0)";

/// bsv-low #771 (L1b): the drain's oldest-first read.
pub const TRACKER_REASKS_AGE_INDEX: &str =
    "CREATE INDEX IF NOT EXISTS tracker_reasks_age ON tracker_reasks(written_at, txid)";

/// bsv-low #771 (L1b): a fork's, reorg's or split's affected set, the mined rows at or above its height.
pub const TX_WORDS_MINED_HEIGHT_INDEX: &str =
    "CREATE INDEX IF NOT EXISTS tx_words_mined_height ON tx_words(height, txid) WHERE word = 'mined'";

/// bsv-low #771 (L1b): an invalidated block's affected set, the mined rows whose proof names its header.
pub const TX_WORDS_MINED_HEADER_INDEX: &str =
    "CREATE INDEX IF NOT EXISTS tx_words_mined_header ON tx_words(header_hash, txid) WHERE word = 'mined'";

/// bsv-low #621 (L5): who said SEEN (`ops::SeenSource::wire`); NULL on a row latched before it shipped.
pub const NETWORK_SEEN_BY_ALTER: &str = "ALTER TABLE network_seen ADD COLUMN seenSource TEXT";

/// bsv-low #621 (L5): when the named broadcaster said SEEN, in ms; NULL on a row latched before it shipped.
pub const NETWORK_SEEN_BY_AT_ALTER: &str = "ALTER TABLE network_seen ADD COLUMN sourceAtMs INTEGER";

/// Named NS-3 production migration (historically migration 190).
pub const TX_WORDS_CREATE: &str = "CREATE TABLE IF NOT EXISTS tx_words (txid TEXT PRIMARY KEY, word TEXT NOT NULL, tier TEXT NOT NULL, height INTEGER, proof_root TEXT, proof_height INTEGER, proof_hex TEXT, header_hash TEXT, hint_source TEXT, hint_at INTEGER, updated_at INTEGER NOT NULL, legacy_body TEXT)";

/// The `tx_words` index by age.
pub const TX_WORDS_AGE_INDEX: &str =
    "CREATE INDEX IF NOT EXISTS tx_words_age ON tx_words(updated_at,txid)";

/// Overlay Engine schema migrations.
pub const OVERLAY_MIGRATIONS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS tracker_backfill (version TEXT PRIMARY KEY, cursor TEXT NOT NULL, complete INTEGER NOT NULL)",
    // NS-3 compact tracker projection; K11 may replace this boundary.
    TX_WORDS_CREATE,
    TX_WORDS_AGE_INDEX,
    // outputs table
    "CREATE TABLE IF NOT EXISTS outputs (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        outputScript BLOB,
        topic TEXT NOT NULL,
        satoshis INTEGER DEFAULT 0,
        outputsConsumed TEXT DEFAULT '[]',
        consumedBy TEXT DEFAULT '[]',
        spent INTEGER DEFAULT 0,
        blockHeight INTEGER,
        score REAL DEFAULT 0
    )",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_outputs ON outputs(txid, outputIndex, topic)",
    // transactions table (BEEF storage)
    "CREATE TABLE IF NOT EXISTS transactions (
        txid TEXT PRIMARY KEY,
        beef BLOB
    )",
    // BEEF proof-completion flag (#192/#193): 1 once a transactions-store row's
    // OWN merkle BUMP is stitched in (a proven, chaintracks-verified fact),
    // else 0. Written on every BEEF write; the proof-completion cron enumerates
    // ONLY proofless rows (`WHERE has_proof = 0 ORDER BY RANDOM()`), so it
    // reaches the whole historical backlog (not just the newest N) and never
    // re-fetches a proven row. Additive ALTER — the runner ignores the re-run
    // "duplicate column" error (`migration_error_is_benign`); existing rows
    // default to 0 (queued for completion).
    "ALTER TABLE transactions ADD COLUMN has_proof INTEGER NOT NULL DEFAULT 0",
    "CREATE INDEX IF NOT EXISTS idx_transactions_has_proof ON transactions(has_proof)",
    // applied transactions (deduplication)
    "CREATE TABLE IF NOT EXISTS applied_transactions (
        txid TEXT NOT NULL,
        topic TEXT NOT NULL
    )",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_applied ON applied_transactions(txid, topic)",
    // GASP sync state
    "CREATE TABLE IF NOT EXISTS host_sync_state (
        host TEXT NOT NULL,
        topic TEXT NOT NULL,
        since INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (host, topic)
    )",
    // SHIP records
    "CREATE TABLE IF NOT EXISTS ship_records (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        identityKey TEXT NOT NULL,
        domain TEXT NOT NULL,
        topic TEXT NOT NULL,
        createdAt TEXT NOT NULL DEFAULT (datetime('now'))
    )",
    "CREATE INDEX IF NOT EXISTS idx_ship ON ship_records(domain, topic)",
    // SLAP records
    "CREATE TABLE IF NOT EXISTS slap_records (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        identityKey TEXT NOT NULL,
        domain TEXT NOT NULL,
        service TEXT NOT NULL,
        createdAt TEXT NOT NULL DEFAULT (datetime('now'))
    )",
    "CREATE INDEX IF NOT EXISTS idx_slap ON slap_records(domain, service)",
    // Agent Registry records
    "CREATE TABLE IF NOT EXISTS agent_records (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        identityKey TEXT NOT NULL,
        certifierKey TEXT NOT NULL,
        endpoint TEXT NOT NULL,
        createdAt TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (txid, outputIndex)
    )",
    "CREATE INDEX IF NOT EXISTS idx_agent_identity ON agent_records(identityKey)",
    "CREATE INDEX IF NOT EXISTS idx_agent_certifier ON agent_records(certifierKey)",
    "CREATE INDEX IF NOT EXISTS idx_agent_endpoint ON agent_records(endpoint)",
    // Agent capabilities (normalized — one row per capability per agent)
    "CREATE TABLE IF NOT EXISTS agent_capabilities (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        capability TEXT NOT NULL
    )",
    "CREATE INDEX IF NOT EXISTS idx_agent_capability ON agent_capabilities(capability)",
    // Dolphin Milk delegation revocation records (tm_dm_delegation / ls_dm_delegation).
    // Tracks 1-sat PushDrop UTXOs that anchor cross-agent delegation cert
    // revocation status. The presence of a row means the cert is unspent
    // (not revoked). When the issuer spends the UTXO, the engine's
    // spent-output handling deletes the row, so absence == revoked.
    "CREATE TABLE IF NOT EXISTS dm_delegation_records (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        serialNumber TEXT NOT NULL,
        certifierKey TEXT NOT NULL,
        subjectKey TEXT NOT NULL,
        expiresAt TEXT NOT NULL,
        createdAt TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (txid, outputIndex)
    )",
    "CREATE INDEX IF NOT EXISTS idx_dm_delegation_serial ON dm_delegation_records(serialNumber)",
    "CREATE INDEX IF NOT EXISTS idx_dm_delegation_certifier ON dm_delegation_records(certifierKey)",
    // UHRP (Universal Hash Resolution Protocol) advertisement records for
    // tm_uhrp / ls_uhrp. One row per admitted advert UTXO; the outputs
    // table holds the canonical on-chain record, this one is the
    // index-side denormalization for query performance. Deleted by
    // `output_spent` / `output_evicted` in UHRPLookupService.
    "CREATE TABLE IF NOT EXISTS uhrp_records (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        uhrpUrl TEXT NOT NULL,
        identityKey TEXT NOT NULL,
        downloadUrl TEXT NOT NULL,
        expiryTime INTEGER NOT NULL,
        contentLength INTEGER NOT NULL,
        createdAt TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (txid, outputIndex)
    )",
    "CREATE INDEX IF NOT EXISTS idx_uhrp_url ON uhrp_records(uhrpUrl)",
    "CREATE INDEX IF NOT EXISTS idx_uhrp_identity ON uhrp_records(identityKey)",
    // Banned hosts / outpoints — mainline overlay-express 2.2.0 BanService
    // equivalent. `type` is "domain" or "outpoint". `value` is the
    // advertised URL (domain type) or `<txid>.<outputIndex>` (outpoint type).
    "CREATE TABLE IF NOT EXISTS banned_hosts (
        type TEXT NOT NULL,
        value TEXT NOT NULL,
        bannedAt TEXT NOT NULL DEFAULT (datetime('now')),
        bannedBy TEXT,
        reason TEXT,
        PRIMARY KEY (type, value)
    )",
    // LOW poker lobby records (tm_low / ls_low) — bsv-low #39/#40.
    // One row per admitted LOW token UTXO. `recordType` is "table"
    // (TABLE_OPEN announcement) or "gameutxo" (live pot-outpoint
    // pointer). Table metadata columns are NULL for pointer rows —
    // the pot outpoint lives in the token's PushDrop fields, which
    // clients read from the BEEF that /lookup returns. Rows are
    // deleted on spend/eviction: spent TABLE_OPEN = table closed,
    // spent GAME_UTXO = superseded.
    "CREATE TABLE IF NOT EXISTS low_records (
        recordType TEXT NOT NULL,
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        hostIdentity TEXT NOT NULL,
        gameId TEXT NOT NULL,
        stakeSats INTEGER,
        rulesHash TEXT,
        relayUrl TEXT,
        expiryHeight INTEGER,
        createdAt TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (txid, outputIndex)
    )",
    "CREATE INDEX IF NOT EXISTS idx_low_game ON low_records(gameId)",
    "CREATE INDEX IF NOT EXISTS idx_low_host ON low_records(hostIdentity)",
    "CREATE INDEX IF NOT EXISTS idx_low_type_stake ON low_records(recordType, stakeSats)",
    // Query-time table-expiry filter (bsv-low #148): findOpenTables adds
    // `AND expiryHeight > ?`. Additive, IF NOT EXISTS — reveal-safe.
    "CREATE INDEX IF NOT EXISTS idx_low_expiry ON low_records(recordType, expiryHeight)",
    // LOW break-glass reveal records (tm_reveal / ls_reveal). One row per
    // admitted LOW/reveal/v2 OP_RETURN artifact UTXO. Keyed by the on-chain
    // outpoint; queried by (gameId, seat) so the watchtower can look up
    // "did the accused seat reveal?" without scanning WoC address history.
    // Rows are NEVER deleted: a reveal is a permanent fact and the admitted
    // output is a provably-unspendable OP_RETURN (the lookup service's
    // spend/eviction hooks are no-ops). The reveal opening (positions +
    // scalars) lives in the token BEEF that /lookup returns, not here.
    "CREATE TABLE IF NOT EXISTS reveal_records (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        gameId TEXT NOT NULL,
        seat INTEGER NOT NULL,
        createdAt TEXT NOT NULL DEFAULT (datetime('now')),
        PRIMARY KEY (txid, outputIndex)
    )",
    "CREATE INDEX IF NOT EXISTS idx_reveal_game ON reveal_records(gameId)",
    "CREATE INDEX IF NOT EXISTS idx_reveal_game_seat ON reveal_records(gameId, seat)",
    // LOW pot-spend landing-proof records (tm_pot / ls_pot). One row per
    // admitted Poc5TemplatePot covenant UTXO. Keyed by the pot funding
    // outpoint (txid, outputIndex); `spent` + `spendingTxid` carry the
    // on-chain landing proof once the settle/refund/sweep is seen. Unlike
    // reveal, this row IS updated (on spend) but is NEVER deleted — a spent
    // pot is the permanent landing proof a client queries before crediting a
    // payout. INSERT OR IGNORE on admission never clobbers a spent row.
    "CREATE TABLE IF NOT EXISTS pot_records (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        spent INTEGER NOT NULL DEFAULT 0,
        spendingTxid TEXT,
        createdAt INTEGER,
        PRIMARY KEY (txid, outputIndex)
    )",
    "CREATE INDEX IF NOT EXISTS idx_pot_spending ON pot_records(spendingTxid)",
    // Durable pot BEEF store (tm_pot / ls_pot). One row per pot FUNDING tx
    // and per pot-SPENDING (settle/refund/sweep) tx, keyed by that tx's OWN
    // txid. Exists because the engine's `transactions` table is
    // lifecycle-managed: a BEEF row is only written by insert_output (a
    // settle admits no outputs, so it never gets one) and is DELETED by the
    // deep-delete when a spent unretained coin is cleaned up. Rows here are
    // NEVER deleted; writes are longer-wins/never-clobber (the "vanishing
    // table" lesson). `low-app-layer /beef/:txid` serves this table first.
    "CREATE TABLE IF NOT EXISTS pot_beefs (
        txid TEXT PRIMARY KEY,
        beef BLOB NOT NULL,
        createdAt INTEGER
    )",
    // Prefer-confirmed / never-clobber-with-unconfirmed spend pointers
    // (bsv-low pot landing proof): 1 when the recorded spendingTxid was
    // SPV-confirmed (merkle path validated against the chain tracker) at
    // record time. An unconfirmed claim never overwrites a row with
    // spentConfirmed = 1 (see `D1PotStorage::mark_spent`). Additive ALTER:
    // the runner ignores the re-run "duplicate column" error
    // (`migration_error_is_benign`).
    "ALTER TABLE pot_records ADD COLUMN spentConfirmed INTEGER NOT NULL DEFAULT 0",
    // LOW cross-device "already collected" markers, ORIGINAL (superseded)
    // shape — kept verbatim because this runner re-executes every statement
    // and shipped migrations are never edited. SUPERSEDED by
    // `collected_markers_v2` below: the (identity, gameId) first-marker-wins
    // primary key is the same squattable-namespace shape that was ripped out
    // of `result_markers` as an adversarial-review HIGH (bsv-low #327 S8,
    // epoch Rule 2). Admission is byte-format-only and the identityKey push is
    // arbitrary attacker-supplied bytes, so a garbage-sig marker naming a
    // VICTIM could permanently occupy the pair slot and censor that victim's
    // genuine marker forever. No code writes or reads this table anymore.
    "CREATE TABLE IF NOT EXISTS collected_markers (
        identity TEXT NOT NULL,
        gameId TEXT NOT NULL,
        txid TEXT,
        sigHex TEXT,
        createdAt INTEGER,
        PRIMARY KEY (identity, gameId)
    )",
    // LOW cross-device "already collected" markers (tm_collected /
    // ls_collected, bsv-low #161), CURRENT shape. One row per marker OUTPOINT
    // (txid, outputIndex) — EVERY admitted marker is kept: the lookup service
    // inserts with INSERT OR IGNORE on the primary key, so a replayed submit of
    // the same output is a no-op, but markers for the same (identity, gameId)
    // from DIFFERENT txs ALL coexist. That is the whole fix (epoch Rule 3:
    // exclusivity IS the bug — an index is a set, not a slot): a squatter can
    // now only ever occupy the worthless outpoint it actually fabricated, and
    // the victim's genuine marker sits alongside it. The CLIENT's signature
    // verify separates them, which is what `app/src/lib/collected.ts`'s
    // groupByKey + selectVerified was already written to do — that hardening
    // was DEAD CODE against the old schema, because the genuine sibling row
    // could never be stored (Rule 18: a fixture built from the same wrong model
    // as the code confirms the model).
    //
    // Rows are NEVER deleted (a collected fact is permanent, like a reveal; the
    // OP_RETURN is provably unspendable). txid + sigHex are handed back verbatim
    // to querying clients, which verify the sig under their OWN wallet — the
    // overlay never does.
    //
    // Why a NEW table instead of an in-place rebuild: the runner re-executes
    // every statement on every cold start, so a copy/DROP/RENAME dance would
    // re-run against the LIVE table on the next start. CREATE-only + a one-time
    // INSERT OR IGNORE carry (below) is re-run-safe.
    "CREATE TABLE IF NOT EXISTS collected_markers_v2 (
        identity TEXT NOT NULL,
        gameId TEXT NOT NULL,
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        sigHex TEXT,
        createdAt INTEGER,
        PRIMARY KEY (txid, outputIndex)
    )",
    // Carry any rows admitted under the superseded shape into v2 with
    // outputIndex 0 (the old schema never stored the vout; 0 is a harmless
    // PK-only placeholder). Idempotent: OR IGNORE on the (txid, outputIndex)
    // key + the source table is write-frozen, so re-runs are no-ops. Old rows
    // with a NULL txid (nullable there, NOT NULL here) cannot be carried and
    // are skipped. NEVER orphans an honest row — an existing genuine marker
    // survives the re-key and keeps answering lookups.
    "INSERT OR IGNORE INTO collected_markers_v2 \
     (identity, gameId, txid, outputIndex, sigHex, createdAt) \
     SELECT identity, gameId, txid, 0, sigHex, createdAt \
     FROM collected_markers WHERE txid IS NOT NULL",
    // The ls_collected batched read filters `identity = ? AND gameId IN (…)`.
    "CREATE INDEX IF NOT EXISTS idx_collected_markers_v2_identity_gameId \
     ON collected_markers_v2(identity, gameId)",
    // LOW hand-result leaderboard markers, ORIGINAL (superseded) shape —
    // kept verbatim because this runner re-executes every statement and
    // shipped migrations are never edited. SUPERSEDED by
    // `result_markers_v2` below: the (gameId, winner) first-marker-wins
    // primary key was an adversarial-review HIGH (2026-07-16) — admission
    // is byte-format-only, so a garbage-sig front-run naming the REAL
    // winner could permanently occupy the pair slot and censor the
    // genuine countersigned marker for one OP_RETURN fee. No code writes
    // or reads this table anymore.
    "CREATE TABLE IF NOT EXISTS result_markers (
        gameId TEXT NOT NULL,
        winner TEXT NOT NULL,
        loser TEXT NOT NULL,
        potTxid TEXT,
        settleTxid TEXT,
        winnerSigHex TEXT,
        loserSigHex TEXT,
        txid TEXT,
        createdAt INTEGER,
        PRIMARY KEY (gameId, winner)
    )",
    "CREATE INDEX IF NOT EXISTS idx_result_markers_winner ON result_markers(winner)",
    "CREATE INDEX IF NOT EXISTS idx_result_markers_createdAt ON result_markers(createdAt)",
    // LOW hand-result leaderboard markers (tm_result / ls_result,
    // bsv-low #38), CURRENT shape. One row per marker OUTPOINT
    // (txid, outputIndex) — EVERY admitted marker is kept: the lookup
    // service inserts with INSERT OR IGNORE on the primary key, so a
    // replayed submit of the same output is a no-op, but markers for the
    // same (gameId, winner) from DIFFERENT txs are ALL kept — the
    // censorship-front-run fix (garbage and genuine rows coexist; the
    // CLIENT's sig verify separates them and the genuine one counts).
    // Rows are NEVER deleted (a settled result is permanent, like a
    // reveal; the OP_RETURN is provably unspendable). All byte fields are
    // handed back verbatim to querying clients, which verify BOTH sigs
    // client-side ('anyone' ProtoWallet round-trip) — the overlay never
    // does and derives no "confirmed" flag. loserSigHex is NULL when the
    // marker's loserSig push was empty (an unconfirmed claim).
    //
    // Why a NEW table instead of an in-place rebuild: the runner
    // re-executes every statement on every cold start, so a
    // copy/DROP/RENAME dance would re-run against the LIVE table on the
    // next start (re-copying rows with outputIndex=0 → corruption, then
    // dropping the real table). CREATE-only + a one-time INSERT OR IGNORE
    // carry (below) is re-run-safe: nothing writes to the old table
    // anymore, and OR IGNORE dedups on the new primary key.
    "CREATE TABLE IF NOT EXISTS result_markers_v2 (
        gameId TEXT NOT NULL,
        winner TEXT NOT NULL,
        loser TEXT NOT NULL,
        potTxid TEXT,
        settleTxid TEXT,
        winnerSigHex TEXT,
        loserSigHex TEXT,
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        createdAt INTEGER,
        PRIMARY KEY (txid, outputIndex)
    )",
    // Carry any rows admitted under the superseded shape into v2 with
    // outputIndex 0 (the old schema never stored the vout; 0 is a
    // harmless PK-only placeholder). Idempotent: OR IGNORE on the
    // (txid, outputIndex) key + the source table is write-frozen, so
    // re-runs are no-ops. Old rows with a NULL txid (nullable there,
    // NOT NULL here) cannot be carried and are skipped.
    "INSERT OR IGNORE INTO result_markers_v2 \
     (gameId, winner, loser, potTxid, settleTxid, winnerSigHex, loserSigHex, \
      txid, outputIndex, createdAt) \
     SELECT gameId, winner, loser, potTxid, settleTxid, winnerSigHex, loserSigHex, \
      txid, 0, createdAt FROM result_markers WHERE txid IS NOT NULL",
    // The two ls_result list queries: resultsFor filters by winner,
    // both order by createdAt DESC.
    "CREATE INDEX IF NOT EXISTS idx_result_markers_v2_winner ON result_markers_v2(winner)",
    "CREATE INDEX IF NOT EXISTS idx_result_markers_v2_createdAt ON result_markers_v2(createdAt)",
    // LOW/result/v2 wire markers add the winner's five revealed cards
    // (the "lowest winning hand" leaderboard): 10 lowercase hex chars —
    // 5 card-index bytes, each 0..=51, distinct, parse-validated. NULL
    // for rows admitted from v1 wire markers (still accepted —
    // back-compat). Additive ALTER: the runner ignores the re-run
    // "duplicate column" error (`migration_error_is_benign`).
    "ALTER TABLE result_markers_v2 ADD COLUMN cardsHex TEXT",
    // LOW rung-3 transcript-proof bundle markers (tm_proof / ls_proof,
    // bsv-low leaderboard ladder rung 3). One row per marker OUTPOINT
    // (txid, outputIndex) — EVERY admitted marker kept via INSERT OR
    // IGNORE on the primary key (the tm_result censorship lesson:
    // admission is byte-format-only, so a (gameId, winner)-keyed
    // first-marker-wins index would let a garbage bundle front-run the
    // real proof for one OP_RETURN fee; with outpoint keying garbage and
    // genuine bundles coexist and the CLIENT verifies each). Rows are
    // NEVER deleted (a published proof is permanent; the OP_RETURN is
    // provably unspendable). `bundle` is the canonical-JSON proof-bundle
    // BYTES as a BLOB (the pot_beefs idiom — read back via hex());
    // ~10–15 KB each, format-capped at 64 KiB. The overlay never parses
    // or verifies it — clients check the transcript cryptography.
    "CREATE TABLE IF NOT EXISTS proof_markers (
        gameId TEXT NOT NULL,
        winner TEXT NOT NULL,
        sigHex TEXT,
        bundle BLOB NOT NULL,
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        createdAt INTEGER,
        PRIMARY KEY (txid, outputIndex)
    )",
    // The ls_proof list query filters by (gameId, winner) and orders by
    // createdAt DESC.
    "CREATE INDEX IF NOT EXISTS idx_proof_markers_game_winner ON proof_markers(gameId, winner)",
    // LOW by-identity pot-participation markers (tm_potparty / ls_potparty,
    // bsv-low #188 — the seed-only recovery index). One row per marker
    // OUTPOINT (txid, outputIndex) — EVERY admitted marker is kept via
    // INSERT OR IGNORE on the primary key (the tm_result censorship lesson:
    // admission is byte-format-only, so an identity-keyed first-marker-wins
    // index would let a garbage marker front-run the real one for one
    // OP_RETURN fee; with outpoint keying garbage and genuine rows coexist).
    // Rows are NEVER deleted (a pot-participation fact is permanent recovery
    // history, like a pot record; the OP_RETURN is provably unspendable).
    // All byte fields are handed back verbatim to querying clients; the
    // overlay never verifies the sig. Each seat publishes its OWN marker, so
    // the (potTxid, potVout) index returns both parties.
    "CREATE TABLE IF NOT EXISTS potparty_records (
        identity TEXT NOT NULL,
        opponentIdentity TEXT NOT NULL,
        gameId TEXT NOT NULL,
        potTxid TEXT NOT NULL,
        potVout INTEGER NOT NULL,
        recoveryHeight INTEGER NOT NULL,
        sigHex TEXT,
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        createdAt INTEGER,
        PRIMARY KEY (txid, outputIndex)
    )",
    // partyFor filters by identity; byPot filters by (potTxid, potVout);
    // both order by createdAt DESC.
    "CREATE INDEX IF NOT EXISTS idx_potparty_identity ON potparty_records(identity)",
    "CREATE INDEX IF NOT EXISTS idx_potparty_pot ON potparty_records(potTxid, potVout)",
    "CREATE INDEX IF NOT EXISTS idx_potparty_createdAt ON potparty_records(createdAt)",
    // LOW pre-signed refund-backup markers (tm_potrefund / ls_potrefund,
    // bsv-low #191 — the keyless recovery re-broadcast index). One row per
    // marker OUTPOINT (txid, outputIndex) — EVERY admitted marker is kept
    // via INSERT OR IGNORE on the primary key (the tm_result censorship
    // lesson: admission is byte-format-only, so an identity-/pot-keyed
    // first-marker-wins index would let a garbage marker front-run the real
    // one for one OP_RETURN fee; with outpoint keying garbage and genuine
    // rows coexist). Rows are NEVER deleted (a pre-signed refund backup is
    // permanent recovery history; the OP_RETURN is provably unspendable).
    // All byte fields (refundRawHex + sigHex) are handed back verbatim; the
    // overlay never parses or verifies them. BOTH seats may publish a backup
    // for a pot, so the (potTxid, potVout) index returns every one.
    "CREATE TABLE IF NOT EXISTS potrefund_records (
        identity TEXT NOT NULL,
        gameId TEXT NOT NULL,
        potTxid TEXT NOT NULL,
        potVout INTEGER NOT NULL,
        refundRawHex TEXT,
        sigHex TEXT,
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        createdAt INTEGER,
        PRIMARY KEY (txid, outputIndex)
    )",
    // byPot filters by (potTxid, potVout); partyFor filters by identity;
    // both order by createdAt DESC.
    "CREATE INDEX IF NOT EXISTS idx_potrefund_pot ON potrefund_records(potTxid, potVout)",
    "CREATE INDEX IF NOT EXISTS idx_potrefund_identity ON potrefund_records(identity)",
    // pot_beefs proof-completion flag (#192/#193): 1 when the stored BEEF
    // STRUCTURALLY carries a BUMP for its OWN txid, else 0. Written on
    // every `store_beef`/`compact_pot_beef`. bsv-low#304: this flag is
    // derived from submitted bytes with NO SPV, so it is NOT a trust
    // signal — the completion-pass candidate set and every money-relevant
    // read moved to the VERIFIED `proof_verified` latch added below; this
    // column stays as the structural record (additive-only list).
    // A `compact_pot_beef` write BYPASSES the longer-wins guard — a bumped BEEF
    // is authoritative even when SHORTER (trimmed ancestry). Additive ALTER —
    // the runner ignores the re-run "duplicate column" error
    // (`migration_error_is_benign`); existing rows default to 0.
    "ALTER TABLE pot_beefs ADD COLUMN has_proof INTEGER NOT NULL DEFAULT 0",
    "CREATE INDEX IF NOT EXISTS idx_pot_beefs_has_proof ON pot_beefs(has_proof)",
    // ── Observability (#192/#193, P4) ─────────────────────────────────────
    // The proof-completion cron's most expensive omission in zanaadu was a
    // dead pass hiding for WEEKS. These three tables make a dead completion
    // pass surface in a DAY (see `crate::ops` + `GET /health/invariants`).
    //
    // ops_heartbeat: a SINGLETON (id = 0) upserted at the end of every cron
    // completion pass — `last_tick_ms` is the wall-clock of the last live
    // pass, `tick_count` the monotonic pass count. `/health/invariants`
    // reads it to 503 when the pass has been dead too long.
    "CREATE TABLE IF NOT EXISTS ops_heartbeat (
        id INTEGER PRIMARY KEY,
        last_tick_ms INTEGER NOT NULL DEFAULT 0,
        tick_count INTEGER NOT NULL DEFAULT 0
    )",
    // ops_counters: persistent monotonic counters
    // (proofs_completed_total / fetch_failed_total / pot_beefs_compacted_total),
    // incremented each tick via an upsert. Name-keyed so new counters are
    // additive without a schema change.
    "CREATE TABLE IF NOT EXISTS ops_counters (
        name TEXT PRIMARY KEY,
        value INTEGER NOT NULL DEFAULT 0
    )",
    // proofless_watch: first-seen ledger for proofless txids. A tx still
    // proofless > 24h is flagged (logged + counted) — the signal that a
    // proof genuinely isn't landing (vs. merely not-yet-mined). Rows are
    // deleted once the tx proves, so the table stays bounded to the live
    // proofless set.
    "CREATE TABLE IF NOT EXISTS proofless_watch (
        txid TEXT PRIMARY KEY,
        first_seen_ms INTEGER NOT NULL
    )",
    // Spend-confirmation chaser (#186): the candidate scan is
    // `WHERE spent = 1 AND spentConfirmed = 0 ORDER BY RANDOM()`. A composite
    // index so the scan doesn't table-scan pot_records as the landing-proof
    // table grows. Additive, IF NOT EXISTS.
    "CREATE INDEX IF NOT EXISTS idx_pot_spent_unconfirmed ON pot_records(spent, spentConfirmed)",
    // ── Push-primary backstop age anchors (bsv-low #228 / arcade#259) ─────
    // /arc-ingest is now the PRIMARY proof source (Arcade pushes a verified
    // merklePath ~150 ms post-MINED); the poll passes are a BACKSTOP that
    // only touches rows old enough that their push evidently isn't coming.
    //
    // transactions.created_at: first-store time (unix seconds), written
    // preserve-or-now on every BEEF write (`COALESCE(existing, unixepoch())`).
    // NULLABLE on purpose: pre-migration rows stay NULL and the candidate
    // query treats NULL as OLD (eligible) — the fail-safe direction (poll
    // more, never starve a row of its backstop). Additive ALTER — the runner
    // ignores the re-run "duplicate column" error.
    "ALTER TABLE transactions ADD COLUMN created_at INTEGER",
    // pot_records.spentAt: when the CURRENT spend pointer was recorded (unix
    // seconds), written by every accepted `mark_spent`. Anchors the #186
    // spend-chaser's age gate on the SPEND, not the pot admission (a pot can
    // be spent long after admission). NULL (pre-migration) = OLD/eligible.
    "ALTER TABLE pot_records ADD COLUMN spentAt INTEGER",
    // potparty v2 SEAT-BINDING fields (bsv-low #230): the seat's committed
    // settle pubkey + the settle key's signature over the seat-binding
    // preimage, carried VERBATIM (admission stays byte-format-only; the
    // app-layer reader verifies). NULLABLE on purpose: v1 rows stay NULL and
    // keep today's behaviour. Additive ALTERs — the runner ignores the
    // re-run "duplicate column" error (`migration_error_is_benign`).
    "ALTER TABLE potparty_records ADD COLUMN seatSettlePubkey TEXT",
    "ALTER TABLE potparty_records ADD COLUMN seatSigHex TEXT",
    // ── #284 decoded pot columns (decode-once at admission) ───────────────
    // The DECODED covenant params + the spend VERDICT, denormalized onto
    // pot_records so /results and /leaderboard become pure column reads
    // instead of re-parsing the pot_beefs BLOBs on every request. Every
    // value is a RE-PRESENTATION of bytes already admitted (the funding
    // lock's committed param pushes, the funding output's value, the exact
    // template-match verdict of the recorded spend) — a pure function of
    // hash-bound chain bytes, decoded by `overlay_discovery::pot::covenant`.
    // Admission stays BYTE-FORMAT-ONLY and the overlay still verifies no
    // signature and chooses no truth: the app-layer remains the verifying
    // reader (seat/claim signatures, marker hints). All NULLABLE additive
    // ALTERs (the runner ignores the re-run "duplicate column" error via
    // `migration_error_is_benign`); pre-#284 rows stay NULL and are decoded
    // lazily by the backfill pass (`proof_fetcher::backfill_decoded_params`)
    // or served via the read-path BEEF fallback.
    //
    // lockKind: 'covenant' | 'bare' | 'p2pkh'; NULL = not yet decoded (or
    // decode attempted on an unrecognized shape — paramsDecoded says which).
    "ALTER TABLE pot_records ADD COLUMN lockKind TEXT",
    // The committed SETTLE keys (66-hex lowercase compressed pubkeys).
    "ALTER TABLE pot_records ADD COLUMN pubA TEXT",
    "ALTER TABLE pot_records ADD COLUMN pubB TEXT",
    "ALTER TABLE pot_records ADD COLUMN pubTower TEXT",
    // The committed payout homes + rake home (40-hex lowercase hash160s).
    "ALTER TABLE pot_records ADD COLUMN payPkhA TEXT",
    "ALTER TABLE pot_records ADD COLUMN payPkhB TEXT",
    "ALTER TABLE pot_records ADD COLUMN rakePkh TEXT",
    // The committed amounts/height (script-number params, as integers).
    "ALTER TABLE pot_records ADD COLUMN stakeA INTEGER",
    "ALTER TABLE pot_records ADD COLUMN stakeB INTEGER",
    "ALTER TABLE pot_records ADD COLUMN feeSats INTEGER",
    "ALTER TABLE pot_records ADD COLUMN recoveryHeight INTEGER",
    // The funding output's value, from the admitted BEEF's parsed tx — what
    // the stake-conservation check compares stakeA+stakeB against.
    "ALTER TABLE pot_records ADD COLUMN potSats INTEGER",
    // 0 = decode not yet attempted (a backfill candidate); 1 = attempted and
    // recorded (lockKind says what the lock turned out to be).
    "ALTER TABLE pot_records ADD COLUMN paramsDecoded INTEGER NOT NULL DEFAULT 0",
    // The template-match verdict of the recorded spend
    // ('winner-a'|'winner-b'|'tie'|'refund'; NULL = unresolved/never
    // classified). Meaningful ONLY when verdictTxid = spendingTxid — a
    // later spend-pointer overwrite leaves a stale verdict behind on
    // purpose (the reader's equality check is the guard; see
    // `mark_spent_sql`). Bare pots NEVER get a stored verdict: their refund
    // rule depends on an unverified marker hint (app-layer-only).
    "ALTER TABLE pot_records ADD COLUMN verdict TEXT",
    "ALTER TABLE pot_records ADD COLUMN verdictTxid TEXT",
    // Block height from the SPV-verified BUMP at spend-confirm time; NULL
    // until proven. Written only alongside a CONFIRMED spend pointer.
    "ALTER TABLE pot_records ADD COLUMN spentHeight INTEGER",
    // The backfill candidate scan (`WHERE paramsDecoded = 0`).
    "CREATE INDEX IF NOT EXISTS idx_pot_params_undecoded ON pot_records(paramsDecoded)",
    // ── #291 hot-sort indexes (all additive CREATE INDEX IF NOT EXISTS) ───
    // Lobby (`ls_low findOpenTables`, every poll): `WHERE recordType = ?
    // [stake/expiry residuals] ORDER BY createdAt DESC LIMIT n` — the
    // composite serves the filter AND the sort in one backward index scan
    // (createdAt was previously unindexed → filesort per poll).
    "CREATE INDEX IF NOT EXISTS idx_low_type_created ON low_records(recordType, createdAt)",
    // potrefund hot queries both `ORDER BY createdAt DESC, rowid DESC`
    // (there was NO createdAt index at all on this table).
    "CREATE INDEX IF NOT EXISTS idx_potrefund_createdAt ON potrefund_records(createdAt)",
    // /leaderboard + /results: `WHERE winner = ? ORDER BY createdAt DESC` —
    // the two existing single-column indexes forced pick-one-then-sort.
    "CREATE INDEX IF NOT EXISTS idx_result_markers_v2_winner_created \
     ON result_markers_v2(winner, createdAt)",
    // potparty partyFor window: `WHERE identity = ? ORDER BY createdAt DESC`.
    "CREATE INDEX IF NOT EXISTS idx_potparty_identity_created \
     ON potparty_records(identity, createdAt)",
    // find_utxos_for_topic (GASP sync + admission): `WHERE topic = ? AND
    // spent = ? ORDER BY score` — the sole outputs index (txid, outputIndex,
    // topic) has no topic-leftmost prefix, so this was a full scan+filesort.
    "CREATE INDEX IF NOT EXISTS idx_outputs_topic_spent_score \
     ON outputs(topic, spent, score)",
    // Proof-completion candidate scan (#228 backstop age gate):
    // `WHERE has_proof = 0 AND (created_at IS NULL OR created_at <= ?)` —
    // the composite covers both predicates (supersedes the single-column
    // has_proof index for this query; that one stays, additive-only list).
    "CREATE INDEX IF NOT EXISTS idx_transactions_proof_created \
     ON transactions(has_proof, created_at)",
    // bsv-low #289: base64 of `bundle`, encoded ONCE at admission so the
    // ls_proof read path stops triple-transcoding the blob (hex() in SQL →
    // hex::decode → base64 per row, 2× bundle bytes on the D1 wire). A pure
    // re-presentation of the same admitted bytes (#284 precedent); the BLOB
    // column stays and NULL here falls back to it at read time. Additive
    // ALTER — the runner ignores the re-run "duplicate column" error.
    "ALTER TABLE proof_markers ADD COLUMN bundleB64 TEXT",
    // ── bsv-low#302: GASP peer health (dead-peer quarantine) ─────────────
    // One row per (host, topic) sync pairing the engine has ever attempted.
    // `consecutive_failures` resets to 0 on any successful sync; a timeout
    // or error increments it. `last_attempt` (unixepoch secs) ages the
    // re-probe window — quarantine-SKIPPED ticks do NOT touch the row (a
    // skip is not an attempt), so the window always re-opens. Rows are
    // NEVER deleted: quarantine is a skip-with-re-probe, not a removal.
    "CREATE TABLE IF NOT EXISTS gasp_peer_health (
        host TEXT NOT NULL,
        topic TEXT NOT NULL,
        consecutive_failures INTEGER NOT NULL DEFAULT 0,
        last_attempt INTEGER,
        last_success INTEGER,
        PRIMARY KEY (host, topic)
    )",
    // ── bsv-low#304: VERIFIED proof latch for pot_beefs ──────────────────
    // `has_proof` above is STRUCTURAL — `store_beef` latches it from the
    // submitted bytes with zero SPV, so a fake-bumped BEEF admitted via the
    // ungated paths (historical-tx / GASP sync / peer crawl) carried
    // has_proof = 1 and (a) escaped the completion pass forever and (b) fed
    // /tx-any's index leg an attacker-chosen confirmed/height. This column
    // is latched ONLY by the VERIFYING writers (`compact_pot_beef` after a
    // chaintracks-verified stitch, `mark_pot_beef_proven` after a
    // chaintracks re-verify of a stored bump); every admit-path write
    // resets it to 0. Money-relevant reads (the /tx-any confirmed/height
    // answer, the /beef serve-time trimming license, the completion-pass
    // candidate set) trust ONLY this latch. Existing rows default to 0 —
    // the completion pass re-verifies the backlog (stored-bump re-verify
    // first, so an honest backlog latches without external fetches).
    "ALTER TABLE pot_beefs ADD COLUMN proof_verified INTEGER NOT NULL DEFAULT 0",
    // The completion-pass candidate scan (`WHERE proof_verified = 0 …`).
    "CREATE INDEX IF NOT EXISTS idx_pot_beefs_proof_verified \
     ON pot_beefs(proof_verified)",
    // ── bsv-low #315: LOW hop-in-flight markers (tm_hopparty / ls_hopparty,
    // #252 stage 2b) ─────────────────────────────────────────────────────
    // One row per marker OUTPOINT (txid, outputIndex) — EVERY admitted
    // marker is kept via INSERT OR IGNORE on the primary key (the
    // tm_result censorship lesson; admission is byte-format-only, so an
    // identity-keyed first-marker-wins index would be front-runnable for
    // one dust OP_RETURN). Rows are NEVER deleted (a hop-in-flight fact is
    // permanent recovery history; the OP_RETURN is provably unspendable).
    //
    // THE MARKER RIDES THE HOP TX, so `txid` is BOTH the marker's
    // containing txid and the HOP txid — there is no `hopTxid` column,
    // because a transaction cannot embed its own txid and the container
    // already has it (the 2026-08-04 wire revision). The hop outpoint is
    // `(txid, hopVout)`.
    //
    // TYPED + INDEXED FROM THE FIRST MIGRATION (#310 decode-at-write):
    // every wire field is its own typed column, never a raw blob re-parsed
    // at read — AND the three `hop*OnChain`/`containerOutputs` columns are
    // the CONTAINER's own facts, decoded once at admission from the very
    // BEEF being admitted (the #284 posture: a pure re-presentation of
    // hash-bound bytes, chosen by nobody). They are what the app-layer
    // reader compares the marker's CLAIMS against, which is why the read
    // path needs no `outputs` join and no BEEF re-parse. hopLockHex /
    // hopSatsOnChain are NULL exactly when the container has no output at
    // hopVout — an absence PROVEN by containerOutputs, not guessed.
    // Signature bytes are carried back verbatim; the overlay never
    // verifies them (the reader labels; clients re-verify).
    "CREATE TABLE IF NOT EXISTS hopparty_records (
        identity TEXT NOT NULL,
        opponentIdentity TEXT NOT NULL,
        gameId TEXT NOT NULL,
        hopVout INTEGER NOT NULL,
        hopSats INTEGER NOT NULL,
        seatSettlePubkey TEXT NOT NULL,
        seatSigHex TEXT NOT NULL,
        identitySigHex TEXT NOT NULL,
        hopLockHex TEXT,
        hopSatsOnChain INTEGER,
        containerOutputs INTEGER NOT NULL,
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        createdAt INTEGER,
        PRIMARY KEY (txid, outputIndex)
    )",
    // hopsFor filters by identity and orders by createdAt; the hop
    // outpoint (txid, hopVout) serves byHop and the /hops-view window; the
    // /live-view identity+gameId join key gets its own index.
    "CREATE INDEX IF NOT EXISTS idx_hopparty_identity ON hopparty_records(identity)",
    "CREATE INDEX IF NOT EXISTS idx_hopparty_identity_created \
     ON hopparty_records(identity, createdAt)",
    "CREATE INDEX IF NOT EXISTS idx_hopparty_hop ON hopparty_records(txid, hopVout)",
    "CREATE INDEX IF NOT EXISTS idx_hopparty_game ON hopparty_records(gameId)",
    // ── #283 potparty marker-validity latch (decode-once at admission) ────
    // Whether every signature the marker carries VERIFIED, computed once by
    // `overlay_discovery::potparty::validity::record_sig_valid` at write
    // time (the #284 decoded-columns pattern applied to a predicate instead
    // of a value). 1 = all verified, 0 = at least one did not, NULL = the
    // row predates this migration and was never evaluated.
    //
    // ORDERING HINT ONLY. Admission stays byte-format-only: this column
    // changes no admission decision, a 0-latched marker is still stored and
    // still served, and every consumer that draws a conclusion from a marker
    // re-verifies unconditionally — so a lying or stale value can mis-order
    // candidates and can never admit one. Its whole job is to let a SQL
    // window ORDER BY "does this verify", which is the only ordering an
    // attacker cannot out-stamp, out-number or (bsv-low#347) get for free.
    //
    // NULLABLE on purpose: a MIGRATION cannot backfill it, because SQL
    // cannot verify a signature.
    //
    // That is a fact about SQL, and an earlier revision of this note
    // presented it as a fact about the SYSTEM ("the legacy tier drains by
    // republish"). Both halves were wrong and the adversarial gate corrected
    // them (Rule 10). (a) The republish does NOT happen: the client's
    // `decidePartyStep` stops as soon as an indexed row exists for the pot,
    // and a legacy row IS an indexed row. (b) The overlay is RUST and every
    // input `record_sig_valid` needs is already in the row, so a bounded lazy
    // re-latch pass — `SELECT … LIMIT N` -> compute -> `UPDATE` — is
    // perfectly possible and small. **That pass now exists**
    // (`crate::relatch`, bsv-low#355 + #367), and it is what retires the
    // legacy tier; it was not in the #283 change itself.
    //
    // WRITE-ONCE AT ADMISSION, and that is the wider hazard (gate round 2,
    // MED-4). A TRANSIENT predicate fault (a `bsv-rs` DER/`to_der` behaviour
    // change, a wallet emitting a non-canonical signature mid-rollout, a
    // partial deploy) demotes every honest row admitted in that window to
    // rank 0 — BELOW the legacy tier. Pre-latch those rows ordered neutrally;
    // post-latch they are last. That is the Rule 6 trade, and its victims are
    // wiped-device users with a silently short enumeration who will never
    // file a bug (Rule 14). Until #355 it was PERMANENT, because this column
    // was set by `INSERT OR IGNORE` and by nothing else.
    //
    // #355 is therefore a RE-LATCH OF EVERY ROW, not a backfill of the NULL
    // ones, and its closure criterion is: **every row's `sigValid` equals
    // `record_sig_valid` recomputed at the pass's own predicate version** —
    // reported as a count of rows changed plus a count still `NULL`. The
    // narrower "zero rows with `sigValid IS NULL`" criterion structurally
    // SKIPS the 0s, which are exactly the rows a fault would have created.
    // The pass's UPDATE is the ONE other statement that writes this column
    // (`potparty_write::potparty_relatch_query`); the cursor it rides on is
    // `relatch_cursors`, at the end of this list.
    //
    // Additive ALTER — the runner ignores the re-run "duplicate column"
    // error (`migration_error_is_benign`). NOTE the app-layer Worker issues
    // this same statement itself (`low_app_layer::schema`) because it never
    // runs this list; the two are pinned byte-identical.
    "ALTER TABLE potparty_records ADD COLUMN sigValid INTEGER",
    // ── #362 hopparty marker-validity latch (decode-once at admission) ────
    // The #283 pattern, generalised to hop markers, and for a sharper
    // reason: `/hops-view` was answering "does this marker verify?" at READ
    // time — two ECDSA verifies plus a BRC-42 derivation plus a container
    // re-check, PER ROW, PER REQUEST — behind a rationing constant
    // (`HOPS_VIEW_VERIFY_BUDGET = 150`). A budget on a correctness check
    // means the check is on the wrong side of the system (epoch Rule 25):
    // reads scale with readers, admissions scale with writers, and under
    // read-time verification a junk row an attacker files ONCE makes every
    // honest reader pay the ECDSA to reject it, forever.
    //
    // `markerValid` is computed once by
    // `overlay_discovery::hopparty::validity::record_marker_valid` at write
    // time, from facts already in hand: 1 = the container's own output at
    // hopVout pays exactly the claimed hopSats to P2PKH(seatSettlePubkey)
    // AND both signatures verified; 0 = at least one bar failed; NULL = the
    // row predates this migration and was never evaluated.
    //
    // ORDERING HINT ONLY, exactly as sigValid: admission stays
    // byte-format-only, a 0-latched marker is still stored and still SERVED
    // (labelled `markerVerified: "unverified"`), and `/hops-view` carries
    // both signatures back so the client re-verifies. It is a LEADING SORT
    // KEY and never a `WHERE` — hiding a row would recreate the
    // invisible-money class (#358).
    //
    // What it buys that the read-time filter could not: verification now
    // happens BEFORE paging, so the top tier requires a container that
    // really pays the VICTIM'S OWN settle key. The previously-documented
    // evictions (a reactive flood at hop value + 1; one coin CHAINED through
    // k transactions at ~1.06x the hop in RECOVERABLE capital) no longer
    // reach it — measured in low-app-layer's hops_view_sqlite cells.
    //
    // NULLABLE on purpose: a MIGRATION cannot backfill it, because SQL
    // cannot verify a signature. And unlike potparty there is not even a
    // republish that could re-latch a legacy row — a hopparty marker must
    // ride the hop transaction, which is already on chain. So the re-latch
    // pass (`crate::relatch`, bsv-low#367) is the ONLY repair path this
    // column can ever have; its closure criterion is EVERY row's markerValid
    // equalling `record_marker_valid` recomputed at the pass's own predicate
    // version — never "zero rows with markerValid IS NULL", which
    // structurally skips the 0s a transient predicate fault would have
    // created (Rule 6/14).
    //
    // Additive ALTER — the runner ignores the re-run "duplicate column"
    // error (`migration_error_is_benign`). NOTE the app-layer Worker issues
    // this same statement itself (`low_app_layer::schema`) because it never
    // runs this list; the two are pinned byte-identical (epoch Rule 24).
    "ALTER TABLE hopparty_records ADD COLUMN markerValid INTEGER",
    // ── #355 + #367 re-latch cursors ──────────────────────────────────────
    // The durable scan position of the lazy RE-LATCH pass (`crate::relatch`),
    // one row per re-latched table, keyed by the table's own name.
    //
    // Both verdict columns above are written ONCE at admission and were, until
    // that pass, re-evaluated by nothing. So a TRANSIENT predicate fault (a
    // `bsv-rs` DER behaviour change, a wallet emitting a non-canonical
    // signature mid-rollout, a partial deploy) permanently demoted every
    // honest row admitted in its window to rank 0 — BELOW even the legacy
    // NULL tier — with no self-healing path (epoch Rule 6). The pass sweeps
    // EVERY row and rewrites any whose stored verdict differs from the
    // predicate recomputed now; this table is what makes that sweep resumable
    // across ticks instead of a repeated head-scan.
    //
    // `cursorRowid` is a rowid high-water mark WITHIN the current sweep and WRAPS
    // to 0 at the tail (`sweeps` then increments), because the criterion is a
    // FIXPOINT — "every row's verdict equals the predicate recomputed at the
    // pass's own version" — not a one-shot backfill. Losing this table costs
    // nothing but a restarted sweep: re-verifying a converged page writes
    // nothing.
    "CREATE TABLE IF NOT EXISTS relatch_cursors (
        tableName TEXT PRIMARY KEY,
        cursorRowid INTEGER NOT NULL DEFAULT 0,
        sweeps INTEGER NOT NULL DEFAULT 0
    )",
    // ── #217 durable hand-END anchor (the presence audit trail, RECORD half) ─
    // `pot_records.firstSpentAt`: the FIRST time this overlay recorded an
    // ACCEPTED spend pointer for this pot outpoint, in unix seconds. Written
    // preserve-or-now (`COALESCE(firstSpentAt, unixepoch())`) by every branch
    // of `d1_discovery::mark_spent_sql`, so it is WRITE-ONCE and MONOTONE.
    //
    // Why the existing `spentAt` could not serve this. `spentAt` is the #228
    // backstop AGE anchor and is deliberately RE-STAMPED by every accepted
    // spend write — an unconfirmed pointer, then its confirm, then a
    // reorg-displacing spender each reset it, on purpose, so the poll chaser
    // measures from the CURRENT pointer. That makes it a correct age gate and
    // a WRONG audit fact: read as "the hand ended at", it silently answers
    // "the last time anything happened to this pot's spend". A field whose
    // meaning depends on which writer touched it last is exactly the shape
    // #217 forbids, so the durable stamp is a SEPARATE column with a separate
    // name and neither is derivable from the other.
    //
    // PROVENANCE, stated because the consumer must not guess (epoch Rule 21's
    // covenant-vs-marker sort): this is a SERVER-OBSERVED time — when THIS
    // overlay saw the spend — not a network fact and not a client claim. The
    // network-anchored complement is `spentHeight` (the height of an
    // SPV-verified BUMP), which is why `/refund-view` serves the two together
    // and never collapses them. Nothing in this schema stores a
    // CLIENT-CLAIMED timestamp; if one is ever added it needs its own column
    // name, never this one.
    //
    // NULL is a first-class answer and is PERMANENT for rows whose spend was
    // recorded before this migration (epoch Rule 6/25: a migration cannot
    // backfill a time nobody observed, and there is no republish that could
    // re-latch it — unlike `sigValid`, no re-latch pass can ever repair this
    // column). NULL means "no accepted spend write since this shipped", never
    // "unspent" — the `spent`/`spentConfirmed` pair answers that.
    //
    // Additive ALTER — the runner ignores the re-run "duplicate column" error
    // (`migration_error_is_benign`). NOTE the app-layer Worker issues this
    // same statement itself (`low_app_layer::schema`) because it never runs
    // this list; the two are pinned byte-identical (epoch Rule 24).
    "ALTER TABLE pot_records ADD COLUMN firstSpentAt INTEGER",
    // ── bsv-low #371: the SEEN-latch pair that lets a verdict publish at the
    // product's real finality bar (owner ruling 3: SEEN_ON_NETWORK is finality;
    // merkle proofs arrive later and gate nothing).
    //
    // `network_seen`: one row per txid THIS OVERLAY ITSELF witnessed accepted
    // by the network — WRITER CENSUS (review 2026-08-26; admit-fast
    // 2026-09-15; keep in lockstep with the routes latch pin: 3 in routes.rs
    // + 2 in admit_fast.rs): (a) the broadcast-gated submit arm on Arcade's
    // SEEN_ON_NETWORK verdict, (b) the ungated arm's backgrounded Arcade
    // corroboration (`GET /tx/{txid}` reaching SEEN-or-better, orphan
    // excluded per #267), (c) the #413 dual-broadcast delivery latch — only
    // on the corroborator's >=SEEN verdict of OUR OWN TAAL/GP broadcast,
    // (d) the pending watch behind a pending / fast admission
    // (`admit_fast::pending_watch_job`, replacing the #397 re-check) — only
    // on a live Arcade look at SEEN-or-better, and (e) the callback's
    // witness job (`admit_fast::witness_job`) — a SEEN+ push is only a
    // trigger; Arcade LIVE must say SEEN+ before it latches (the public
    // bearer). All five are broadcaster verdicts of overlay-performed
    // broadcasts or live reads of Arcade's own word. NEVER written from
    // a caller's claim: a stranger's /submit cannot mint a row for a tx the
    // network has not seen, which is exactly why the app-layer may trust it
    // (epoch Rule 21: an attacker-planted spend pointer carries no seen-latch
    // and stays behind the merkle bar). Write-once (INSERT OR IGNORE), keyed
    // on the txid the network accepted — not a claimable name (Rule 2).
    // Read by the app-layer's /results, /refund-view and /hops-view (epoch
    // Rule 24 bites: `low_app_layer::schema` issues this same statement,
    // pinned byte-identical).
    "CREATE TABLE IF NOT EXISTS network_seen (txid TEXT PRIMARY KEY, seenAt INTEGER)",
    // `pot_records.spenderFinal`: 1 when the recorded spender's OWN BYTES parse
    // as FINAL (`!(lockTime > 0 && any input sequence < 0xffffffff)`), 0 when
    // non-final, NULL = recorded before this shipped (falls back to the merkle
    // bar — honest, self-draining). Computed ONCE at spend-record time from the
    // spending tx the engine already parsed (epoch Rule 25: never re-parse at
    // read). A tower-parked NON-FINAL refund therefore keeps the #323
    // confirmed-only bar VERBATIM; only a final spend the overlay itself saw
    // network-accepted can publish early. NOTE the app-layer issues this same
    // statement (`low_app_layer::schema`, epoch Rule 24, pinned byte-identical).
    "ALTER TABLE pot_records ADD COLUMN spenderFinal INTEGER",
    // ── bsv-low handoff #2b: the proof-poll RETIREMENT latch.
    //
    // `pot_beefs.structurally_unprovable`: 1 = this stored tx can never
    // acquire a merkle proof — its OWN bytes spend a pot outpoint for which
    // a chaintracks-verified spend by a DIFFERENT txid has been recorded
    // (double-spend impossibility; the dominant class is a SUPERSEDED
    // pre-signed refund, which never mines BY DESIGN). NULL = pre-migration /
    // never examined — stays a full poll candidate (fail-safe: poll MORE).
    //
    // Latched ONLY at a confirm moment (epoch Rule 25 — the moment the fact
    // becomes knowable): the D1 confirm writers (`mark_spent(confirmed)`,
    // `mark_confirmed_for_spender` on a CAS hit) derive the superseded
    // sibling txids from `potrefund_records.refundRawHex` VERIFIED against
    // each raw's own bytes (the raw must actually spend the confirmed
    // outpoint — a fabricated marker can never latch an unrelated honest
    // tx). NEVER latched on an unconfirmed displacement (epoch Rule 6: a
    // displaced-unconfirmed pointer can re-win; that latch would be
    // permanent-vs-self-healing). Confirm BEATS the latch: every verified
    // writer (`compact_pot_beef`, `mark_pot_beef_proven`, the batch flip)
    // clears it, so a reorged-in row that really proves is never suppressed.
    // Surfaced on /health/invariants as `retiredUnprovableTotal` (Rule 13).
    // Overlay-internal: the app-layer reads pot_beefs only via explicit
    // hex(beef) joins — no Rule 24 catch-up.
    "ALTER TABLE pot_beefs ADD COLUMN structurally_unprovable INTEGER",
    // ── bsv-low #382: LOW per-seat showdown-hand markers (tm_hand/ls_hand).
    //
    // One row per marker OUTPOINT (the collected_markers_v2 #327 S8 key from
    // birth — (gameId, identity) are both public claimable names and admission
    // is byte-format-only, so any per-pair slot would be a censorship
    // primitive). Every admitted marker kept; rows never deleted (a revealed
    // hand is a permanent fact; the OP_RETURN is provably unspendable). The
    // sig is verified CLIENT-side only, publicly, under the row's own named
    // identity — the overlay derives no verdict and no view suppresses on
    // presence. Display index only: no money path reads it.
    // Overlay-internal for now (the client reads via /lookup ls_hand) — no
    // app-layer schema catch-up (epoch Rule 24 does not bite yet; if /results
    // later joins this table, the app-layer must issue this same statement).
    "CREATE TABLE IF NOT EXISTS hand_markers (
        gameId TEXT NOT NULL,
        identity TEXT NOT NULL,
        potTxid TEXT NOT NULL,
        cardsHex TEXT NOT NULL,
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        sigHex TEXT,
        createdAt INTEGER,
        PRIMARY KEY (txid, outputIndex)
    )",
    // The ls_hand batched read filters `gameId IN (…)` with a newest-first
    // per-game window.
    "CREATE INDEX IF NOT EXISTS idx_hand_markers_gameId_created \
     ON hand_markers(gameId, createdAt)",
    // 109 → 111, brain-cutover M1 (bsv-low docs/PLAN-BRAIN-CUTOVER-2026-08.md):
    // the #283/#362 verdict-latch family grows two members, computed ONCE at
    // admission by the D1 writer and repaired by the relatch fixpoint sweep.
    //
    // `claimValid` is a TIER, not a bool: NULL = admitted before the latch
    // (compute-at-serve until the sweep retires it), 0 = invalid (as if never
    // published), 1 = winner-sig-valid (the client's 'unconfirmed'),
    // 2 = countersigned ('confirmed'). `rowValid` is the boolean hand-marker
    // latch (verifyHandRow's recipe). BOTH are read by the app-layer
    // (/results, /leaderboard, the M2 hands join) — epoch Rule 24 bites:
    // the byte-identical statements live in low_app_layer::schema, and the
    // hand_markers CREATE above is mirrored there too (the migration comment
    // on it said "if /results later joins this table" — it now does).
    "ALTER TABLE result_markers_v2 ADD COLUMN claimValid INTEGER",
    "ALTER TABLE hand_markers ADD COLUMN rowValid INTEGER",
    // 111 → 112, bsv-low #406: `pot_records.settleSigners` — WHO SIGNED the
    // recorded spend ('coop' = the two seats, 'tower-a'/'tower-b' = the tower
    // + that seat, 'unresolved' = re-derived from durable bytes and no pair
    // verified, NULL = not yet established). Derived by verifying the spend's
    // own signatures against the committed key triple over the network's
    // BIP-143 digest (`overlay_discovery::pot::settle_signers_for_spend` —
    // the missing_j discriminator's server-side mirror). Part of the #284
    // VERDICT GROUP: written only alongside verdict/verdictTxid (same
    // statement / same CAS), so it shares the pointer lineage and readers
    // guard `verdictTxid == spendingTxid` exactly as for the verdict.
    // DISPLAY-TIER by contract: feeds the client's ending narration; it must
    // never become a COUNT/rank/WHERE bar without its own gate. Read by the
    // app-layer (/leaderboard, /results) — epoch Rule 24: the byte-identical
    // statement lives in low_app_layer::schema.
    "ALTER TABLE pot_records ADD COLUMN settleSigners TEXT",
    // #411 (2026-08-26): the two hottest app-layer read views measured 7.5s /
    // 3.6s wallTime under 16-pair burst (wrangler tail, attempt 7d live load).
    // /leaderboard's inner subquery aggregates pot_records per REQUEST
    // (GROUP BY txid -> MIN(createdAt)) and its window PARTITIONs
    // result_markers_v2 by potTxid; neither had a covering index, so both
    // were full scans growing with all history. Reference pattern
    // (ts-stack 2025-11-11-001-utxo-lookup-index.ts): one index per query
    // shape. Additive + idempotent (IF NOT EXISTS) per the M9 rerun rule.
    "CREATE INDEX IF NOT EXISTS idx_result_markers_v2_potTxid_createdAt      ON result_markers_v2(potTxid, createdAt)",
    "CREATE INDEX IF NOT EXISTS idx_pot_records_txid_createdAt      ON pot_records(txid, createdAt)",
    // #411 round 2 (2026-08-26): the indexes above lowered constants but the
    // window-fn spine still MATERIALIZES all of result_markers_v2 per request
    // (DENSE_RANK cannot be cut by LIMIT), measured 3-10s per cache miss
    // under 16-pair burst. `lb_marker_rows` is the WRITE-TIME spine: one row
    // per marker (rn ≤ 4 per pot, the stage-1 inner-row shape), stamped at
    // result-marker admission (`lb_row_insert_query`) and flipped
    // unknown→known at pot admission (`lb_pot_flip_sql`). `orderAt` is the
    // era/order anchor (COALESCE(potCreatedAt, potFirstMarkerAt)) stored so a
    // PLAIN index serves the read. The read path keeps the old windowed query
    // as a permanent fallback-and-backfill (an under-full page re-runs it and
    // materializes what it found), so a missed write SELF-HEALS and the board
    // never undercounts — the display window's trust model is unchanged (the
    // counting bars still re-check pot_records/network_seen at read).
    "CREATE TABLE IF NOT EXISTS lb_marker_rows (
        txid TEXT NOT NULL,
        outputIndex INTEGER NOT NULL,
        gameId TEXT NOT NULL,
        winner TEXT NOT NULL,
        loser TEXT NOT NULL,
        potTxid TEXT,
        settleTxid TEXT,
        winnerSigHex TEXT,
        loserSigHex TEXT,
        cardsHex TEXT,
        createdAt INTEGER,
        claimValid INTEGER,
        rn INTEGER NOT NULL,
        potCreatedAt INTEGER,
        potFirstMarkerAt INTEGER,
        orderAt INTEGER,
        unknownPot INTEGER NOT NULL DEFAULT 1,
        PRIMARY KEY (txid, outputIndex)
    )",
    "CREATE INDEX IF NOT EXISTS idx_lb_marker_rows_page ON lb_marker_rows(unknownPot, orderAt DESC, potTxid)",
    "CREATE INDEX IF NOT EXISTS idx_lb_marker_rows_pot ON lb_marker_rows(potTxid)",
    // bsv-low #403 board paging (2026-08-29): the whole-era CHAIN-WINS SPINE
    // (`low-app-layer logic::chain_wins_cte`) aggregates `pot_records` by
    // verdict + landing + era stamp for EVERY page; one composite index
    // serves the scan. The potparty attribution subquery rides the existing
    // `idx_potparty_pot (potTxid, potVout)`. Additive + idempotent.
    "CREATE INDEX IF NOT EXISTS idx_pot_records_chain_wins ON pot_records(outputIndex, verdict, spent, createdAt)",
    // ── INCIDENT D1-CALLBACK-FLOOD 2026-09-01 (docs/INCIDENT-D1-CALLBACK-FLOOD
    // -2026-09-01.md in bsv-low): terminal broadcast verdicts become STATE.
    //
    // `arc_terminal`: one row per txid whose broadcaster reported a TERMINAL
    // status (REJECTED / DOUBLE_SPEND_ATTEMPTED — `broadcaster::is_arcade_fatal`).
    // Written by `/arc-ingest` (the webhook already DELIVERED this verdict
    // ~99M times while the handler counted-and-discarded it) and by the
    // retire classifier's own poll. EVIDENCE, not a verdict: a row here never
    // retires anything by itself — retirement additionally requires the
    // multi-source absence bar (#212/#213/#214: one provider's word is never
    // a negative). Write-once per txid (INSERT OR IGNORE — first verdict
    // wins; `extra` keeps the reason text, e.g. the UTXO_SPENT competitor).
    "CREATE TABLE IF NOT EXISTS arc_terminal (
        txid TEXT PRIMARY KEY,
        status TEXT NOT NULL,
        extra TEXT,
        first_ms INTEGER NOT NULL
    )",
    // `transactions.retired_ms/-reason`: the `transactions`-store twin of
    // pot_beefs.structurally_unprovable (#2b above) — a row PROVEN network-dead
    // (corroborated terminal verdict + both-indexer definitive 404) leaves
    // every retry pool (proof poll, rebroadcast backstop, proofless watch)
    // but is NEVER deleted: bytes stay stored and served. NULL = live (the
    // fail-safe direction: poll more). Additive ALTERs — the runner ignores
    // the re-run "duplicate column" error (`migration_error_is_benign`).
    "ALTER TABLE transactions ADD COLUMN retired_ms INTEGER",
    "ALTER TABLE transactions ADD COLUMN retired_reason TEXT",
    // `rebroadcast_state`: per-txid attempt ledger for the #273 rebroadcast
    // backstop. The incident's smell was RETRY-FOREVER (a definitively
    // REJECTED subject was re-presented every 15 min for 14 days, identical
    // to a transport blip); every attempt now lands here and candidacy is
    // gated on attempts + spacing (`rebroadcast_eligible`). Rows are state,
    // not history — one per txid, upserted per attempt.
    "CREATE TABLE IF NOT EXISTS rebroadcast_state (
        txid TEXT PRIMARY KEY,
        attempts INTEGER NOT NULL DEFAULT 0,
        last_ms INTEGER NOT NULL,
        last_outcome TEXT
    )",
    // P4 slice 2 (bsv-low, 2026-09-02): the hop container's OWN size + exact
    // fee, read once at admission from the admitted BEEF (`tx_facts`) so the
    // money views can list every tx's size/fee — the opponent's included.
    // Additive; NULL on pre-slice-2 rows; display tier.
    "ALTER TABLE hopparty_records ADD COLUMN sizeBytes INTEGER",
    "ALTER TABLE hopparty_records ADD COLUMN feeSats INTEGER",
    // bsv-low P4 slice 2 (2026-09-02): the pot FUNDING tx's own size + exact
    // fee, read at admission from the admitted BEEF (display tier, NULLable,
    // stored-wins). Additive; the runner ignores the re-run duplicate-column
    // error.
    "ALTER TABLE pot_records ADD COLUMN fundingSizeBytes INTEGER",
    "ALTER TABLE pot_records ADD COLUMN fundingFeeSats INTEGER",
    // …and the recorded SPENDER's, keyed by the pointer it describes
    // (`spenderFactsTxid == spendingTxid` is the reader's guard — the
    // `verdictTxid` idiom). Display tier, NULLable, CAS-written.
    "ALTER TABLE pot_records ADD COLUMN spenderFactsTxid TEXT",
    "ALTER TABLE pot_records ADD COLUMN spenderSizeBytes INTEGER",
    "ALTER TABLE pot_records ADD COLUMN spenderFeeSats INTEGER",
    // bsv-low P1.1 part b (2026-09-02): the proof bundle's admission-time
    // REPLAY verdict and both re-derived hands (`low_proof_replay`). Additive,
    // NULLable (NULL = admitted before the replay shipped — a reader decodes
    // the retained bundle bytes instead). Display tier: the receipt's showdown.
    "ALTER TABLE proof_markers ADD COLUMN bundleValid INTEGER",
    "ALTER TABLE proof_markers ADD COLUMN winnerSeat INTEGER",
    "ALTER TABLE proof_markers ADD COLUMN seatA TEXT",
    "ALTER TABLE proof_markers ADD COLUMN seatB TEXT",
    "ALTER TABLE proof_markers ADD COLUMN winnerCardsHex TEXT",
    "ALTER TABLE proof_markers ADD COLUMN loserCardsHex TEXT",
    // bsv-low P1.1 PROOF-IN-DB (owner GO 2026-09-02): the winner's transcript
    // proof bundle POSTED to the app-layer (`POST /proof`) instead of spent on
    // chain — one row per (game, poster), replaced by a later post from the
    // same poster; bytes verbatim (poster-signed), replay verdict + both hands
    // at write. Owned here (the overlay is the schema authority for this D1);
    // the app-layer's catch-up CREATE is byte-identical, pinned there.
    "CREATE TABLE IF NOT EXISTS proof_posts (
        gameId TEXT NOT NULL,
        winner TEXT NOT NULL,
        sigHex TEXT NOT NULL,
        bundle BLOB NOT NULL,
        createdAt INTEGER NOT NULL,
        bundleValid INTEGER NOT NULL,
        winnerSeat INTEGER,
        seatA TEXT,
        seatB TEXT,
        winnerCardsHex TEXT,
        loserCardsHex TEXT,
        PRIMARY KEY (gameId, winner)
    )",
    // 2026-09-04: the discovery pass's examine stamp (unix seconds); NULL = never examined.
    "ALTER TABLE pot_records ADD COLUMN spendDiscoveryAt INTEGER",
    // ── bsv-low M19 R2 (2026-09-08): the reorg reconcile ────────────────────
    // The header the block-event pass acted on, per height: the overlay's
    // own record of which block it confirmed against (`record_header_seen`).
    // A hash change at a held height is the reorg detector
    // (`pot::reorg::classify_tip_announce`), alongside the `reorgFrom` the
    // chaintracks announce carries from its own `handle_reorg`.
    // One row per height, forever (~144/day); overlay-internal.
    "CREATE TABLE IF NOT EXISTS chain_headers_seen (
        height INTEGER PRIMARY KEY,
        hash TEXT NOT NULL,
        seenAt INTEGER
    )",
    // The revalidation sweep's window walk (`confirmed_window_page`) is an
    // equality on spentConfirmed plus a range on spentHeight, ordered by
    // (spentHeight DESC, rowid DESC): this composite serves the search AND
    // the whole ORDER BY (rowid is the index's implicit last key; pinned by
    // EXPLAIN QUERY PLAN under real SQLite without ANALYZE); a bare
    // spentHeight index lost to the older two-column equality index and a
    // temp B-tree, which on a table where most rows are confirmed is the
    // scan shape loop 8's D1 overload was made of.
    "CREATE INDEX IF NOT EXISTS idx_pot_records_confirmed_height \
         ON pot_records(spentConfirmed, spentHeight)",
    // bsv-low M19 D1 (#428): `result_markers_v2 WHERE gameId IN (…)` read
    // ~1.1k rows per call in loop 8 (the app-layer's claims_sql and the
    // per-game marker reads); the table was indexed by createdAt, potTxid
    // and winner only.
    "CREATE INDEX IF NOT EXISTS idx_result_markers_v2_gameId ON result_markers_v2(gameId)",
    // bsv-low M19 R2 round 2 (2026-09-08, review H3b): the revalidation
    // sweep's persisted walk cursor, one row per named walk (spenders,
    // pot_beefs, transactions), so a bounded pass continues where the last
    // one stopped across passes and isolates until its window is exhausted.
    "CREATE TABLE IF NOT EXISTS reorg_sweep_state (
        name TEXT PRIMARY KEY,
        lo INTEGER NOT NULL,
        hi INTEGER NOT NULL,
        cursorHeight INTEGER,
        cursorRowid INTEGER,
        exhausted INTEGER NOT NULL DEFAULT 0,
        updatedAt INTEGER
    )",
    // Review M4: the block height a VERIFIED stored pot BEEF's OWN bump
    // anchors it to, recorded by the verifying writers (the compact write
    // derives it from the bytes; the latch flips carry it). The sweep's
    // second leg pages verified pots (a JOIN mined in the orphan) by it.
    // NULL for rows verified before this column: in no window (they heal
    // on a re-push only, a stated limit).
    "ALTER TABLE pot_beefs ADD COLUMN proofHeight INTEGER",
    "CREATE INDEX IF NOT EXISTS idx_pot_beefs_verified_height \
         ON pot_beefs(proof_verified, proofHeight)",
    // The same for the engine's transactions store (the hops' proofs): the
    // verified-stitch upsert derives it; the sweep's third leg pages
    // has_proof = 1 rows by it and clears has_proof on a refuted bump, which
    // is exactly the engine's re-fetch cue (`complete_missing_proofs`).
    "ALTER TABLE transactions ADD COLUMN proofHeight INTEGER",
    "CREATE INDEX IF NOT EXISTS idx_transactions_proven_height \
         ON transactions(has_proof, proofHeight)",
    // bsv-low M19B-G1 (2026-09-08): the Arcade reorg-event consumer's state
    // (`arcade_reorg.rs`): one row (`name = 'events'`) holding the JSON
    // document `overlay_discovery::pot::arcade_events::ConsumerState` (the
    // cursor over Arcade's orphaned-block feed, the event in progress with
    // each leg's row cursor). Read by primary key, upserted; moved only past
    // a FINISHED event, never on a fault (idempotent replay). `version` is
    // the write's compare-and-set (round 2, review LOW-2): two isolates
    // running a pass at once cannot both write; the loser stops. Overlay-internal.
    "CREATE TABLE IF NOT EXISTS arcade_reorg_state (
        name TEXT PRIMARY KEY,
        state TEXT NOT NULL,
        version INTEGER NOT NULL DEFAULT 0,
        updatedAt INTEGER
    )",
    // bsv-low M18-2 B (2026-09-10), the filing gate's HIGH-1: the refund
    // backup's committed-key verdict, latched by the app-layer's `POST
    // /record` at filing time (see `OVERLAY_MIGRATION_COUNT`'s 146 → 147
    // note). Additive + NULLABLE: every chain-admitted row stays NULL.
    "ALTER TABLE potrefund_records ADD COLUMN refundValid INTEGER",
    // admit-fast (2026-09-15): the eviction ledger. The `<table>_evicted` twins
    // are created by `admit_fast::ensure_shadow` at the first eviction (their
    // columns mirror the source's at run time; a source ALTER heals the twin).
    "CREATE TABLE IF NOT EXISTS pot_evictions (txid TEXT PRIMARY KEY, reason TEXT NOT NULL, evictedAt INTEGER NOT NULL, readmittedAt INTEGER, rowsMoved INTEGER NOT NULL DEFAULT 0)",
    // admit-fast, the joinRefusedVoidsHand cell (2026-09-15): the spend pointers
    // an evicted tx left on the rows it CONSUMED (its hops' `pot_records`
    // `spendingTxid`, the engine's `outputs.consumedBy`), released at eviction
    // and re-marked on readmission (`admit_fast::ReleasedSpend`, JSON). Additive
    // ALTER; the runner ignores the re-run "duplicate column" error.
    "ALTER TABLE pot_evictions ADD COLUMN releasedSpends TEXT",
    // bsv-low #451 slice C (2026-09-17): the hops view's chain-probe MEMO. `/hops-view` re-checks up to eight
    // index-unspent hops against the couriers on EVERY call (a hop swept outside our overlay must never be served
    // as recoverable); the census counted 109–183 such probes per two hands, and a per-isolate memo cut nothing
    // (Workers spread a seat's calls across isolates). One row per outpoint, the last KNOWN answer and when it was
    // read; a fault is never written. Read by the app layer (`low-app-layer/src/hops_view.rs`), never the overlay.
    "CREATE TABLE IF NOT EXISTS hop_chain_probes (outpoint TEXT PRIMARY KEY, probedAtMs INTEGER NOT NULL, spent INTEGER NOT NULL, spendingTxid TEXT, spentConfirmed INTEGER)",
    // bsv-low #451 slice C (iii) (2026-09-18): `/tx-any`'s UNCONFIRMABLE verdicts (an index-held tx whose input a
    // DIFFERENT confirmed tx spent: chain truth short of a reorg) with their evidence. A dead story is asked on every
    // fresh boot and every ask was a WoC read, a Bitails read and up to three courier ladders. Read and written by
    // the app layer (`low-app-layer/src/txany.rs`); a positive is never stored (the index and Arcade answer those).
    "CREATE TABLE IF NOT EXISTS tx_any_verdicts (txid TEXT PRIMARY KEY, verdictAtMs INTEGER NOT NULL, inputOutpoint TEXT NOT NULL, spenderTxid TEXT NOT NULL)",
    // bsv-low #451 slice C (iv) (2026-09-18, the owner's rule: the couriers are break-glass, never routine): the
    // verdict's KIND (`unconfirmable` = an input conflict; `absent` = corroborated network absence; `refused` =
    // Arcade's terminal word corroborated by both indexers' absence) and its EVIDENCE as words. The janitor's
    // dead-letter pass writes `absent` / `refused` when it retires a proofless row; the app layer writes
    // `unconfirmable` and the request-time break-glass `absent`. Additive ALTERs; the runner ignores the re-run
    // "duplicate column" error. A row without a kind is a pre-152 `unconfirmable`.
    "ALTER TABLE tx_any_verdicts ADD COLUMN kind TEXT",
    "ALTER TABLE tx_any_verdicts ADD COLUMN evidence TEXT",
    // bsv-low #468 (2026-09-19): the spender's outputs to the pot's COMMITTED pay homes (A / B), written beside the
    // spender facts under the same pointer guard by the pot lookup service's outputSpent (`spend_payouts`); served by
    // the app layer's `/results` `money.settle` (`payASats` / `payBSats`) so History never fetches a settle raw for
    // an amount. Additive ALTERs; the runner ignores the re-run "duplicate column" error. The app layer READS them,
    // so it issues the byte-identical catch-ups (`low-app-layer/src/schema.rs`).
    "ALTER TABLE pot_records ADD COLUMN spenderPayASats INTEGER",
    "ALTER TABLE pot_records ADD COLUMN spenderPayBSats INTEGER",
    // bsv-low #469 (2026-09-19): THE OWED LIST — the app layer's per-identity owed rows (computed on write, served
    // on read: `GET /owed`) and the per-identity computed marker (a never-computed identity is computed on its first
    // read, never served as "nothing owed"). Both READ by the app layer, so it issues the byte-identical catch-ups
    // (`low-app-layer/src/schema.rs`).
    "CREATE TABLE IF NOT EXISTS owed_rows (identity TEXT NOT NULL, outpoint TEXT NOT NULL, family TEXT NOT NULL, gameId TEXT NOT NULL, sats INTEGER, opponentIdentity TEXT, atHeight INTEGER, facts TEXT NOT NULL, updatedAtMs INTEGER NOT NULL, reason TEXT, PRIMARY KEY (identity, outpoint))",
    "CREATE TABLE IF NOT EXISTS owed_state (identity TEXT PRIMARY KEY, computedAtMs INTEGER NOT NULL, tip INTEGER, rows INTEGER NOT NULL, stale INTEGER NOT NULL DEFAULT 0, truncated INTEGER NOT NULL DEFAULT 0)",
    // bsv-low #469 decision 3 (2026-09-19): THE FILED HOP SWEEPS — the seat's pre-signed sweep of its own funding
    // hop, filed with the app layer (`POST /record?kind=hopsweep`, verified as the seat's spend of the hop's own
    // lock) so a stranded hop is claimable from any device; never on chain. Written by the app layer's door, read
    // by `/owed`; the app layer issues the byte-identical catch-ups (`low-app-layer/src/schema.rs`).
    "CREATE TABLE IF NOT EXISTS hopsweep_records (identity TEXT NOT NULL, gameId TEXT NOT NULL, hopTxid TEXT NOT NULL, hopVout INTEGER NOT NULL, sweepTxid TEXT NOT NULL, sweepRawHex TEXT NOT NULL, txid TEXT NOT NULL, outputIndex INTEGER NOT NULL, createdAt INTEGER, PRIMARY KEY (txid, outputIndex))",
    "CREATE INDEX IF NOT EXISTS idx_hopsweep_identity ON hopsweep_records(identity)",
    "CREATE INDEX IF NOT EXISTS idx_hopsweep_hop ON hopsweep_records(hopTxid, hopVout)",
    // bsv-low #486 (2026-10-06): THE DOOR'S REFUSAL LEDGER, one row per HOP OUTPOINT a synchronously refused
    // subject would have spent (the interpreter's 400, the network's definitive 422) and whose own key signed it
    // (`submit_refusals.rs`; keyed on the UTXO, never on the refused txid: the lens fold, changed in place before
    // any deploy). Written by the door after its answer, retired when a spend of the hop is admitted, read by the
    // app layer's owed walk through the walking identity's own hop markers (fail-soft there: a database without
    // the table names nothing), pruned by age with every write.
    crate::submit_refusals::SUBMIT_REFUSALS_CREATE,
    crate::submit_refusals::SUBMIT_REFUSALS_INDEX,
    // bsv-low #492 (2026-10-07, the B3 lens fold M1): the PAYING TRANSACTION a held filing (`LOW/collected/v2`)
    // names, written by the app layer's door (`POST /record?kind=collected`) in the same INSERT as the row, after
    // the door verified the identity's signature over it. The owed walk retires a payout row by matching this
    // column, so no stored signature is checked again at the read. NULL on every row this worker writes (a chain
    // marker and the v1 filing name a game, never a transaction): a NULL retires nothing by transaction. Additive
    // ALTER; the runner ignores the re-run "duplicate column" error. The app layer READS and WRITES it, so it
    // issues the byte-identical catch-up (`low-app-layer/src/schema.rs`).
    "ALTER TABLE collected_markers_v2 ADD COLUMN payTxid TEXT",
    // bsv-low #576 (2026-10-08): THE PARKED DEAD LETTERS. A mutation the queue dead-lettered after its replays
    // (`low-overlay-mutations-dlq`) is written here by the DLQ consumer and re-driven only by the operator's lever
    // (`POST /internal/redrive-dead-letters`); the failing replays note their fault first (`dead_letters.rs`).
    // Never wiped: once the DLQ message is acked this row is its only copy (an ack of its landed bytes deletes it).
    crate::dead_letters::DEAD_LETTERS_CREATE,
    crate::dead_letters::DEAD_LETTERS_INDEX,
    // bsv-low #576's lens fold (L4): the health block's counts read an index, not the table, and the last re-drive
    // is one index step. The lens fold also lets an ack DELETE a letter whose bytes landed (M2, a scoped delete).
    crate::dead_letters::DEAD_LETTERS_HEALTH_INDEX,
    crate::dead_letters::DEAD_LETTERS_REDRIVEN_INDEX,
    // bsv-low #576's delta-2 fold (D2-M1): each letter's CLASS, so a stranger's "not now" letters hold at most half
    // the ceiling and fault letters keep the rest. Additive ALTER; the runner ignores the re-run "duplicate column".
    crate::dead_letters::DEAD_LETTERS_CLASS_COLUMN,
    crate::dead_letters::DEAD_LETTERS_CLASS_INDEX,
    // bsv-low #555 (2026-10-09): THE DEFERRED GASP GRAPHS. One row per graph whose walk passed its per-graph budget,
    // replaced on every deferral, deleted when it converges or is dropped (`gasp_deferred.rs`). Transient.
    crate::gasp_deferred::DEFERRED_GRAPHS_CREATE,
    // bsv-low #555's delta fold (D-M2): the consecutive YIELDLESS syncs of a (host, topic), syncs the peer served work
    // that finalized no graph and moved no cursor (`PEER_YIELD_UPSERT_SQL`); past 12 each is a failed attempt for the
    // quarantine. Additive ALTER; the runner ignores the re-run "duplicate column" error.
    "ALTER TABLE gasp_peer_health ADD COLUMN yieldless_syncs INTEGER NOT NULL DEFAULT 0",
    // bsv-low #555's delta-2 fold (D2-M1): the yieldless streak in TIME. Its first yieldless sync (the age the bound
    // reads) and its last (the 6 h decay), `unixepoch()`; NULL with no streak (`PEER_YIELD_UPSERT_SQL`).
    "ALTER TABLE gasp_peer_health ADD COLUMN first_yieldless_at INTEGER",
    "ALTER TABLE gasp_peer_health ADD COLUMN last_yieldless_at INTEGER",
    // bsv-low #555's delta-2 fold (D2-M2): a deferred graph's peer by NORMALIZED ORIGIN (the per-host share's key; a
    // row saved before it holds '' until its next save) and whether the peer is CONFIGURED (records of discovered
    // peers hold at most half the ceiling). `DEFERRED_GRAPH_UPSERT_SQL`.
    "ALTER TABLE gasp_deferred_graphs ADD COLUMN origin TEXT NOT NULL DEFAULT ''",
    "ALTER TABLE gasp_deferred_graphs ADD COLUMN configured INTEGER NOT NULL DEFAULT 0",
    // NL-6c (2026-10-09): THE DEFERRED EF WORK. A broadcast-gated submission whose EF work is past one request's
    // budget is answered 202 with a reference; its bytes rest in `ef_deferred_chunks` (a chunk under D1's row bound a
    // row; R2 instead when `BEEF_BLOBS` is bound), its job in `ef_deferred_jobs`, and the queue consumer runs the arm
    // (`ef_deferred.rs`). Transient: a settled job is swept with its bytes after seven days.
    crate::ef_deferred::JOBS_CREATE,
    crate::ef_deferred::JOBS_INDEX,
    crate::ef_deferred::CHUNKS_CREATE,
    // NL-6d (2026-10-10): THE CORROBORATION'S CURSOR. A deferred job's run reads the #267 corroboration's ancestors
    // from the leg the last invocation reached (`legs_from`), never from the first again.
    crate::ef_deferred::JOBS_ADD_LEGS_FROM,
    // bsv-low #585 (door 4): a deferred graph's record has NO byte bound. One past a row's room keeps its first part
    // in its `gasp_deferred_graphs` row and the rest in these rows, under the generation the head names
    // (`gasp_deferred.rs`, `chunk_plan`). Transient, as the head table.
    crate::gasp_deferred::DEFERRED_GRAPH_CHUNKS_CREATE,
    crate::gasp_deferred::DEFERRED_GRAPHS_CHUNKS_COLUMN,
    crate::gasp_deferred::DEFERRED_GRAPHS_GEN_COLUMN,
    // bsv-low #585 (door 3): a dead letter whose BEEF is in R2 (`BEEF_BLOBS`) names its object's key and length
    // beside the message that carries them, so the ack, the park and the discard find the object without reading
    // the message, and the health block sums the bytes at rest from an index. NULL for an inline letter. Additive
    // ALTERs; the runner ignores the re-run "duplicate column".
    crate::dead_letters::DEAD_LETTERS_R2_KEY_COLUMN,
    crate::dead_letters::DEAD_LETTERS_R2_BYTES_COLUMN,
    crate::dead_letters::DEAD_LETTERS_R2_INDEX,
    // bsv-low #585 (door 3's fold): the orphan sweep of the queue's R2 objects keeps its cursor (the last key it
    // handled), the round in progress and the last complete count of the objects at rest in ONE row
    // (`beef_blob_sweep.rs`). Transient: a lost row restarts the round at the first key.
    crate::beef_blob_sweep::SWEEP_STATE_CREATE,
    // bsv-low #585 (door 3's fold-4): the last pass's unreadable entries, skipped and named in the health block.
    crate::beef_blob_sweep::SWEEP_STATE_UNREADABLE_COLUMN,
    crate::beef_blob_sweep::SWEEP_STATE_UNREADABLE_KEY_COLUMN,
    // N5 (align-engine-050, LOW's E585 land2 lens): the one-row state of the pass over the deferred EF jobs' R2
    // objects (`ef-deferred/`), the same shape as `beef_blob_sweep`. Transient.
    crate::beef_blob_sweep::EF_SWEEP_STATE_CREATE,
    // L23R2-H1/M3: the app-layer probes permanent twins even before the first eviction.
    // Mirror the current sources without constraints, exactly the shadow storage contract.
    "CREATE TABLE IF NOT EXISTS potparty_records_evicted AS SELECT CAST(0 AS INTEGER) AS af_evictedAt, CAST('' AS TEXT) AS af_reason, * FROM potparty_records WHERE 0",
    "CREATE TABLE IF NOT EXISTS pot_records_evicted AS SELECT CAST(0 AS INTEGER) AS af_evictedAt, CAST('' AS TEXT) AS af_reason, * FROM pot_records WHERE 0",
    "CREATE INDEX IF NOT EXISTS idx_evicted_party_identity_pot ON potparty_records_evicted(identity, lower(potTxid))",
    "CREATE INDEX IF NOT EXISTS idx_evicted_party_pot ON potparty_records_evicted(potTxid, potVout)",
    "CREATE INDEX IF NOT EXISTS idx_evicted_pot_txid ON pot_records_evicted(txid)",
    // H1/#499: a planted invalid signature must not cost a victim a scan of its claimed identity's rows.
    "CREATE INDEX IF NOT EXISTS idx_evicted_party_verified_identity ON potparty_records_evicted(identity, sigValid, lower(potTxid)) WHERE seatSettlePubkey IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_party_verified_identity ON potparty_records(identity, sigValid, lower(potTxid)) WHERE seatSettlePubkey IS NOT NULL",
    // bsv-low #638: hop seat markers are lookups by the stored settle key.
    "CREATE INDEX IF NOT EXISTS idx_hopparty_seat ON hopparty_records(seatSettlePubkey)",
    // bsv-low #638: write-derived links and seat lookups, then a guarded legacy backfill.
    crate::derived_hops::LINKS_CREATE,
    crate::derived_hops::LINKS_INDEX,
    crate::derived_hops::LINKS_POT_INDEX,
    crate::derived_hops::SEATS_CREATE,
    crate::derived_hops::SEATS_MARKER_INDEX,
    crate::derived_hops::POT_A_INDEX,
    crate::derived_hops::POT_B_INDEX,
    crate::derived_hops::STATE_CREATE,
    crate::derived_hops::SPENDING_INDEX,
    crate::derived_hops::HOP_INSERT,
    crate::derived_hops::POT_INSERT,
    crate::derived_hops::PARTY_INSERT,
    crate::derived_hops::HOP_UPDATE,
    crate::derived_hops::POT_UPDATE,
    crate::derived_hops::PARTY_UPDATE,
    crate::derived_hops::HOP_DELETE,
    crate::derived_hops::POT_DELETE,
    crate::derived_hops::PARTY_DELETE,
    crate::derived_hops::LINKS_BACKFILL,
    crate::derived_hops::SEATS_BACKFILL,
    crate::derived_hops::STATE_DONE,
    // bsv-low #649 M1: the pot and hop notes a background flush withheld, parked for the cron (`change_park.rs`).
    // Transient: a lost row costs one push the felt's own reads recover.
    crate::change_park::CHANGE_PARKED_CREATE,
    // bsv-low #649 N1: the row's generation (a re-park bumps it; a delivery deletes only the one it read).
    crate::change_park::CHANGE_PARKED_ADD_GENERATION,
    // bsv-low #649 N2: the retry state (a refused row backs off and leaves the drain after its last attempt).
    crate::change_park::CHANGE_PARKED_ADD_ATTEMPTS,
    crate::change_park::CHANGE_PARKED_ADD_NEXT_ATTEMPT,
    crate::change_park::CHANGE_PARKED_ADD_EXHAUSTED,
    // bsv-low #649 N3: the drain's order, served by an index (no temp B-tree, no whole-set scan).
    crate::change_park::CHANGE_PARKED_DRAIN_INDEX,
    // bsv-low #649 D3-M1: the park tokens' one-row counter (a token never reused, never derived from a clock).
    crate::change_park::CHANGE_PARKED_SEQ_CREATE,
    // E649 L4 H1 (bsv-low, 2026-10-13): the app layer's park of the pot hook's undelivered wake-ups (its
    // `pot_hook::PARKED_CREATE`, byte-identical, also in its catch-up list) and the drain's index.
    "CREATE TABLE IF NOT EXISTS pot_announce_parked (outpoint TEXT NOT NULL, kind TEXT NOT NULL, recipient TEXT NOT NULL, at INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, next_attempt_at_ms INTEGER NOT NULL, generation INTEGER NOT NULL, exhausted_at_ms INTEGER, PRIMARY KEY (outpoint, kind, recipient))",
    "CREATE INDEX IF NOT EXISTS idx_pot_announce_parked_due ON pot_announce_parked(exhausted_at_ms, next_attempt_at_ms)",
    // E649 L4 N1: the park tokens' counter (`pot_hook::PARK_SEQ_CREATE`, byte-identical, also in the catch-up list).
    "CREATE TABLE IF NOT EXISTS pot_announce_seq (id INTEGER PRIMARY KEY CHECK (id = 1), n INTEGER NOT NULL, room INTEGER NOT NULL)",

    crate::tick_ops::LEASE_CREATE,
    crate::tick_ops::EVENTS_CREATE,
    crate::tick_ops::EVENTS_INDEX,
    crate::tick_ops::SOURCE_COLUMN,
    crate::tick_ops::AT_COLUMN,
    // Engine 0.1.8 (2026-10-14): THE REMEMBERED DEAD. A GASP root the walk refused because its own advert expired,
    // one row per (topic, outpoint), so a later sync skips it with no node fetch; swept by the cron past
    // `max(expiry, refusal) + 7 days` and, hourly, past 20,000 rows a topic (`gasp_deferred.rs`). Transient.
    crate::gasp_deferred::EXPIRED_OUTPOINTS_CREATE,
    crate::gasp_deferred::EXPIRED_OUTPOINTS_KEEP_INDEX,
    "ALTER TABLE gasp_peer_health ADD COLUMN quiet_syncs INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE gasp_peer_health ADD COLUMN quiet_retry_at INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE gasp_peer_health ADD COLUMN quiet_advert TEXT NOT NULL DEFAULT ''",
    crate::gasp_cost::CREATE,
    "CREATE INDEX IF NOT EXISTS gasp_sync_cost_age ON gasp_sync_cost(ended_ms)",
    crate::gasp_speed::CREATE,
    crate::gasp_speed::INDEX,
    // Engine 0.2.0 (#57): one day of route faults, counted apart from the peers' health. Transient.
    crate::gasp_route::CREATE,
    crate::gasp_route::INDEX,
    // Engine 0.1.14: compact fault facts and explicit GASP admission origin.
    crate::gasp_fault_memo::CREATE,
    crate::gasp_fault_memo::DUE_INDEX,
    crate::gasp_fault_memo::AGE_INDEX,
    crate::gasp_fault_memo::EXPIRY_INDEX,
    crate::gasp_fault_memo::SIZE_CREATE,
    crate::gasp_fault_memo::DELETE_TRIGGER,
    crate::gasp_fault_memo::INSERT_TRIGGER,
    "ALTER TABLE transactions ADD COLUMN admission_origin TEXT NOT NULL DEFAULT 'submit'",
    // bsv-low #669 (the FIX-669 lens's NOTE-5, 2026-10-15): the owed list's `/internal/tip-changed` twin
    // `OWED_STALE_ON_TIP_HOPS_SQL` marks stale every identity holding a LIVE claimable hop-stranded row, once per
    // synced block. Its subquery `SELECT DISTINCT identity FROM owed_rows WHERE family = 'hop-stranded' AND
    // json_extract(facts,'$.claimable') = 1` otherwise SCANs `owed_rows` (its PK autoindex) every block, a cost that
    // grows with every owed row the fleet writes. This index LEADS with the json `claimable` predicate, so the
    // subquery becomes a COVERING index SEARCH on `(json_extract(claimable)=1 AND family='hop-stranded')` (no row
    // fetch, no temp b-tree for the DISTINCT identity). It leads with the json expression DELIBERATELY: a
    // `(family, …)`-leading index would be preferred by the #662 withheld-payout read (`family='payout'`) and knock
    // it off its (identity, outpoint) PK; this index has no predicate the withheld read constrains on its leading
    // column, so that read keeps its PK (pinned in `write_derived_reads.rs`). `owed_rows` is the overlay's table
    // (migration 156), so its index is the overlay's alone (the app layer's catch-up list is CREATE TABLE statements
    // by contract); a cold app-layer isolate ahead of the overlay still runs the query (the PK-autoindex scan) until
    // the overlay warms. Pinned in `owed_tip_probe_sqlite.rs`.
    "CREATE INDEX IF NOT EXISTS idx_owed_rows_claimable_hop ON owed_rows(json_extract(facts, '$.claimable'), family, identity)",
    // bsv-low #669C (2026-10-15): the index above is replaced by a PARTIAL one, `WHERE family = 'hop-stranded'`.
    // The full index covered EVERY claimable row, and an in-progress "rejoin" row is `claimable = 1` too, so every
    // owed snapshot paid one index write per in-progress row it inserted: identity A's 8 in-progress pots pushed the
    // D1 budget tier's owed first read from 18 to 26 writes, over the 20 ceiling (the only engine `make ci` red; the
    // #669 design promised no read-path cost). The partial index indexes ONLY the rows the `/internal/tip-changed`
    // stale mark asks for (`family = 'hop-stranded' AND json_extract(claimable) = 1`), so an in-progress INSERT
    // writes NOTHING to it (the write is back to 18) while the stale-mark subquery is UNCHANGED: it keeps the same
    // three key columns, so its plan stays the byte-identical COVERING index SEARCH
    // `(json_extract(claimable)=? AND family=?)` (pin669_n5), and the #662 withheld-payout read (`family='payout'`,
    // no claimable predicate) still cannot use it and keeps its PK (write_derived_reads.rs). The full index shipped
    // to beta (migration 254), so this is a DROP + CREATE pair APPENDED to the list (data-safe for an index,
    // #638's rule), never an edit of the shipped statement. `run_migrations` is a whole-list re-run, so the net is
    // always the partial index: a fresh DB runs CREATE-full then DROP then CREATE-partial; a re-run's CREATE-full
    // IF-NOT-EXISTS is a no-op over the existing partial, then the DROP + CREATE-partial recreate it. Pinned by
    // `pin669c_the_claimable_hop_index_does_not_index_in_progress_rows` in `owed_tip_probe_sqlite.rs`.
    "DROP INDEX IF EXISTS idx_owed_rows_claimable_hop",
    "CREATE INDEX IF NOT EXISTS idx_owed_rows_claimable_hop ON owed_rows(json_extract(facts, '$.claimable'), family, identity) WHERE family = 'hop-stranded'",
    // bsv-low #672 (2026-10-15, RC-L30-COULD-NOT-JUDGE): the owed list's DURABLE spender-bytes store,
    // content-addressed by spender txid. A hop JUDGED "spent outside this game" (a competitor paying none of this
    // identity's homes) was clobbered to "could not judge the spender" by a later recompute whose courier budget
    // was cut before it re-read the competitor's bytes (loop 30's first red): the story is re-derived from scratch
    // every pass and a budget-cut pass knows less than the snapshot it replaced. The outputs (pkh/sats/pot-lock per
    // vout) and input outpoints of a spender are IMMUTABLE facts of its bytes, so the app layer persists them here
    // at the first successful hash-verified fetch and reads them before the budget on every later pass. The app
    // layer catches this table up on a cold isolate (`schema::OWED_SPENDER_BYTES_CREATE`, byte-identical).
    "CREATE TABLE IF NOT EXISTS owed_spender_bytes (txid TEXT PRIMARY KEY, bytesJson TEXT NOT NULL, createdAtMs INTEGER NOT NULL)",
    // 260: bsv-low #566, the identity's own recompute sequence on `owed_state` (the app layer's snapshot upsert bumps
    // it, `/owed` serves it). The app layer catches it up on a cold isolate (`owed::OWED_STATE_SEQ_ALTER`,
    // byte-identical; its duplicate-column outcome is benign on both sides).
    "ALTER TABLE owed_state ADD COLUMN recomputeSeq INTEGER",
    // 261-262: bsv-low #644 (W1.6), the two backfill passes' candidate reads (`settle_signers_candidates_sql`,
    // `spender_payouts_candidates_sql`) scanned `pot_records` on every tick (22,591 rows each on the fleet
    // fixture's local D1). Each partial index holds exactly the rows its pass can still change, under the pass's
    // own predicates (so the planner may use it), and the row leaves it when the pass latches it: the reads are the
    // pending set, never the table. The SQL of both passes is unchanged.
    "CREATE INDEX IF NOT EXISTS idx_pot_signers_pending ON pot_records(verdict) WHERE verdict IS NOT NULL AND settleSigners IS NULL",
    "CREATE INDEX IF NOT EXISTS idx_pot_payouts_pending ON pot_records(spendingTxid) WHERE spendingTxid IS NOT NULL AND spenderPayASats IS NULL AND spenderPayBSats IS NULL AND (payPkhA IS NOT NULL OR payPkhB IS NOT NULL)",
    // 263: bsv-low #643 (W1.6), the app layer's tip mark (`owed::OWED_STALE_ON_TIP_SQL`, once per block) read every
    // unspent pot through `idx_pot_spent_unconfirmed (spent=?)` (6,944 rows on the fleet fixture's local D1) to keep
    // those whose recovery height sits in the block's seven-block window. Keyed on (spent, recoveryHeight), the mark
    // is an index RANGE over the pots the block can change; its SQL is unchanged. Partial on `recoveryHeight IS NOT
    // NULL` (a term of the mark): a hop's P2PKH row and an undecoded pot are never written to it.
    "CREATE INDEX IF NOT EXISTS idx_pot_unspent_recovery ON pot_records(spent, recoveryHeight) WHERE recoveryHeight IS NOT NULL",
    // 264-267: bsv-low #645 (W1.6), `/health/invariants.networkSeenTotal` was a `COUNT(*)` of `network_seen` on
    // every read (27,000 rows on the fixture). The count is now one row maintained INSIDE every write of the table
    // by its two triggers (the latch's `INSERT OR IGNORE` fires the insert trigger only for a row it inserts; any
    // DELETE fires the other), and backfilled once: the triggers are created FIRST, so a latch landing before the
    // backfill is in its COUNT and one after it bumps the row. The row is its own stamp, its guard in the OUTER
    // derived table (#638's rule). No writer may `INSERT OR REPLACE` into `network_seen` (a REPLACE skips the
    // delete trigger). Derived (`rebuild_class: derived`): a lost row is recounted by the next version's run.
    "CREATE TABLE IF NOT EXISTS count_network_seen (id INTEGER PRIMARY KEY CHECK (id = 1), n INTEGER NOT NULL)",
    "CREATE TRIGGER IF NOT EXISTS count_network_seen_insert AFTER INSERT ON network_seen BEGIN UPDATE count_network_seen SET n = n + 1 WHERE id = 1; END",
    "CREATE TRIGGER IF NOT EXISTS count_network_seen_delete AFTER DELETE ON network_seen BEGIN UPDATE count_network_seen SET n = n - 1 WHERE id = 1; END",
    crate::ops::NETWORK_SEEN_COUNT_BACKFILL,
    // 268-276: NS-COST-BAR-1 (the owner's cost word of 2026-10-18), `/health/invariants.retiredUnprovableTotal`
    // was a `COUNT(*)` of `pot_beefs` on every read (10.4 M rows a day on beta). `pot_beefs` is written by
    // `INSERT OR REPLACE`, whose implicit delete fires no delete trigger unless `recursive_triggers` is on, so the
    // source triggers keep a MEMBERSHIP set (delete the key, then insert it while the row is latched: right
    // whether or not the REPLACE fired the delete trigger), and the count is kept by the set's own two triggers
    // (the set is written by nothing else). The update trigger fires only when the key or the latch's truth moves.
    // Backfilled once behind the count's row, the set first, both guards in the OUTER derived table (#638's rule).
    // Derived: a lost count row recounts the set at the next version's run; set and row are wiped together or not
    // at all (`storage-ownership.json`).
    "CREATE TABLE IF NOT EXISTS pot_beefs_unprovable_set (txid TEXT PRIMARY KEY NOT NULL)",
    "CREATE TABLE IF NOT EXISTS count_pot_beefs_unprovable (id INTEGER PRIMARY KEY CHECK (id = 1), n INTEGER NOT NULL)",
    "CREATE TRIGGER IF NOT EXISTS pot_beefs_unprovable_set_insert AFTER INSERT ON pot_beefs_unprovable_set BEGIN UPDATE count_pot_beefs_unprovable SET n = n + 1 WHERE id = 1; END",
    "CREATE TRIGGER IF NOT EXISTS pot_beefs_unprovable_set_delete AFTER DELETE ON pot_beefs_unprovable_set BEGIN UPDATE count_pot_beefs_unprovable SET n = n - 1 WHERE id = 1; END",
    "CREATE TRIGGER IF NOT EXISTS pot_beefs_unprovable_insert AFTER INSERT ON pot_beefs BEGIN DELETE FROM pot_beefs_unprovable_set WHERE txid = NEW.txid; INSERT INTO pot_beefs_unprovable_set (txid) SELECT NEW.txid WHERE NEW.structurally_unprovable = 1 AND NEW.txid IS NOT NULL; END",
    "CREATE TRIGGER IF NOT EXISTS pot_beefs_unprovable_update AFTER UPDATE OF txid, structurally_unprovable ON pot_beefs WHEN OLD.txid IS NOT NEW.txid OR (OLD.structurally_unprovable = 1) IS NOT (NEW.structurally_unprovable = 1) BEGIN DELETE FROM pot_beefs_unprovable_set WHERE txid = OLD.txid; INSERT INTO pot_beefs_unprovable_set (txid) SELECT NEW.txid WHERE NEW.structurally_unprovable = 1 AND NEW.txid IS NOT NULL; END",
    "CREATE TRIGGER IF NOT EXISTS pot_beefs_unprovable_delete AFTER DELETE ON pot_beefs BEGIN DELETE FROM pot_beefs_unprovable_set WHERE txid = OLD.txid; END",
    crate::ops::UNPROVABLE_SET_BACKFILL,
    crate::ops::UNPROVABLE_COUNT_BACKFILL,
    // 277-285: NS-COST-BAR-1, `/health/invariants.txRetiredTotal` and the expired-unproven total were two
    // `COUNT(*)`s of `transactions` on every read (17 M rows a day on beta). `transactions` is written by `INSERT
    // OR REPLACE` (`d1_storage`), so the shape is the unprovable count's above: a membership set of the retired
    // rows (with whether each reason is `expired-unproven`) kept idempotently by the source triggers, one count row
    // (both counts) kept by the set's own triggers. The update trigger fires only when the key, the retirement or
    // the expired reason moves.
    "CREATE TABLE IF NOT EXISTS transactions_retired_set (txid TEXT PRIMARY KEY NOT NULL, expired INTEGER NOT NULL)",
    "CREATE TABLE IF NOT EXISTS count_transactions_retired (id INTEGER PRIMARY KEY CHECK (id = 1), retired INTEGER NOT NULL, expired INTEGER NOT NULL)",
    "CREATE TRIGGER IF NOT EXISTS transactions_retired_set_insert AFTER INSERT ON transactions_retired_set BEGIN UPDATE count_transactions_retired SET retired = retired + 1, expired = expired + NEW.expired WHERE id = 1; END",
    "CREATE TRIGGER IF NOT EXISTS transactions_retired_set_delete AFTER DELETE ON transactions_retired_set BEGIN UPDATE count_transactions_retired SET retired = retired - 1, expired = expired - OLD.expired WHERE id = 1; END",
    "CREATE TRIGGER IF NOT EXISTS transactions_retired_insert AFTER INSERT ON transactions BEGIN DELETE FROM transactions_retired_set WHERE txid = NEW.txid; INSERT INTO transactions_retired_set (txid, expired) SELECT NEW.txid, NEW.retired_reason IS 'expired-unproven' WHERE NEW.retired_ms IS NOT NULL AND NEW.txid IS NOT NULL; END",
    "CREATE TRIGGER IF NOT EXISTS transactions_retired_update AFTER UPDATE OF txid, retired_ms, retired_reason ON transactions WHEN OLD.txid IS NOT NEW.txid OR (OLD.retired_ms IS NULL) IS NOT (NEW.retired_ms IS NULL) OR (OLD.retired_reason IS 'expired-unproven') IS NOT (NEW.retired_reason IS 'expired-unproven') BEGIN DELETE FROM transactions_retired_set WHERE txid = OLD.txid; INSERT INTO transactions_retired_set (txid, expired) SELECT NEW.txid, NEW.retired_reason IS 'expired-unproven' WHERE NEW.retired_ms IS NOT NULL AND NEW.txid IS NOT NULL; END",
    "CREATE TRIGGER IF NOT EXISTS transactions_retired_delete AFTER DELETE ON transactions BEGIN DELETE FROM transactions_retired_set WHERE txid = OLD.txid; END",
    crate::ops::RETIRED_SET_BACKFILL,
    crate::ops::RETIRED_COUNT_BACKFILL,
    // 286-291: NS-COST-BAR-1, the index janitor's backlog (`ops::index_janitor_backlog`) grouped every unspent
    // `pot_records` row on every `/health/invariants` read (5.2 M rows a day on beta). The unspent rows per lock
    // class are one row each, kept by the three triggers (no `pot_records` writer may `INSERT OR REPLACE`, #638),
    // and the hour's young rows an index range (`idx_pot_unspent_created`); the read is their difference.
    // Backfilled once behind the table's rows, the guard in the OUTER derived table.
    "CREATE TABLE IF NOT EXISTS count_pot_unspent_kind (kind TEXT PRIMARY KEY NOT NULL, n INTEGER NOT NULL)",
    concat!(
        "CREATE TRIGGER IF NOT EXISTS count_pot_unspent_insert AFTER INSERT ON pot_records WHEN NEW.spent = 0 BEGIN UPDATE count_pot_unspent_kind SET n = n + 1 WHERE kind = ",
        crate::ops::lock_class!("NEW.lockKind"),
        "; END"
    ),
    concat!(
        "CREATE TRIGGER IF NOT EXISTS count_pot_unspent_delete AFTER DELETE ON pot_records WHEN OLD.spent = 0 BEGIN UPDATE count_pot_unspent_kind SET n = n - 1 WHERE kind = ",
        crate::ops::lock_class!("OLD.lockKind"),
        "; END"
    ),
    concat!(
        "CREATE TRIGGER IF NOT EXISTS count_pot_unspent_update AFTER UPDATE OF spent, lockKind ON pot_records WHEN (OLD.spent = 0) IS NOT (NEW.spent = 0) OR ",
        crate::ops::lock_class!("OLD.lockKind"),
        " IS NOT ",
        crate::ops::lock_class!("NEW.lockKind"),
        " BEGIN UPDATE count_pot_unspent_kind SET n = n - 1 WHERE OLD.spent = 0 AND kind = ",
        crate::ops::lock_class!("OLD.lockKind"),
        "; UPDATE count_pot_unspent_kind SET n = n + 1 WHERE NEW.spent = 0 AND kind = ",
        crate::ops::lock_class!("NEW.lockKind"),
        "; END"
    ),
    "CREATE INDEX IF NOT EXISTS idx_pot_unspent_created ON pot_records(createdAt, lockKind) WHERE spent = 0",
    crate::ops::UNSPENT_KIND_BACKFILL,
    // 292-295: NS-COST-BAR-1, the four relatch passes' census read its whole table on every tick (one
    // `SUM(CASE WHEN rowid > ?)` aggregate; 2.9 M rows a day on beta). Each census is now a rowid range and a count
    // of the legacy NULL tier through its own partial index (named by the census's `INDEXED BY`), which holds only
    // the rows the relatch has not yet latched.
    "CREATE INDEX IF NOT EXISTS idx_potparty_sig_null ON potparty_records(sigValid) WHERE sigValid IS NULL",
    "CREATE INDEX IF NOT EXISTS idx_hopparty_marker_null ON hopparty_records(markerValid) WHERE markerValid IS NULL",
    "CREATE INDEX IF NOT EXISTS idx_result_claim_null ON result_markers_v2(claimValid) WHERE claimValid IS NULL",
    "CREATE INDEX IF NOT EXISTS idx_hand_row_null ON hand_markers(rowValid) WHERE rowValid IS NULL",
    // 296-327: bsv-low #674, the leaderboard derived at the write (#638's doctrine, `derived_board.rs`). The tables
    // and the total's row; the `board_wins` and marker triggers (owners, cards, total, hands, frags); the source
    // triggers (pot, witness, seat, proof pointer, posted bundle); then the backfill behind the `board-v1` stamp and the stamp. Every statement is benign on a
    // re-run: `IF NOT EXISTS`, `INSERT OR IGNORE`, and the backfill guarded in its outer derived table.
    crate::derived_board::WINS_CREATE,
    crate::derived_board::WINS_OWNER_INDEX,
    crate::derived_board::OWNERS_CREATE,
    crate::derived_board::OWNERS_RANK_INDEX,
    crate::derived_board::HANDS_CREATE,
    crate::derived_board::HANDS_RANK_INDEX,
    crate::derived_board::TOTAL_CREATE,
    crate::derived_board::TOTAL_SEED,
    crate::derived_board::MARKERS_LOWER_GAME_INDEX,
    crate::derived_board::WIN_INSERT,
    crate::derived_board::WIN_DELETE,
    crate::derived_board::WIN_FRAG,
    crate::derived_board::MARKER_INSERT,
    crate::derived_board::MARKER_UPDATE,
    crate::derived_board::MARKER_DELETE,
    crate::derived_board::POT_INSERT,
    crate::derived_board::POT_UPDATE,
    crate::derived_board::POT_FRAG,
    crate::derived_board::POT_DELETE,
    crate::derived_board::SEEN_INSERT,
    crate::derived_board::SEEN_DELETE,
    crate::derived_board::PARTY_INSERT,
    crate::derived_board::PARTY_UPDATE,
    crate::derived_board::PARTY_DELETE,
    crate::derived_board::PROOF_INSERT,
    crate::derived_board::PROOF_UPDATE,
    crate::derived_board::PROOF_DELETE,
    crate::derived_board::POST_INSERT,
    crate::derived_board::POST_UPDATE,
    crate::derived_board::POST_DELETE,
    crate::derived_board::WINS_BACKFILL,
    crate::derived_board::STATE_DONE,
    // 328: bsv-low #470 PRE557, the time of the block that confirms the pot's funding tx (the header time, unix
    // seconds, of the chaintracks header its verified bump binds to), written once by the pot-beef completion
    // pass's stamp step (`POT_BLOCK_TIME_STAMP_SQL`). NULL = no confirming block's time recorded yet: `createdAt` is
    // the overlay's own clock (an unmined pot, a pot with no latched BEEF, or a latched row the step has not
    // reached or could not stamp yet). The same step moves a re-indexed row's `createdAt`
    // (stamped NOW at its re-admission) to this time, so the #375 era filter keeps its row set.
    "ALTER TABLE pot_records ADD COLUMN blockTime INTEGER",
    // 329: the same column on the eviction twin (created at its own migration with the source's columns of that
    // day; the shadow move copies the source's columns by name, and the run-time heal adds a missing one, but the
    // shipped schema carries it, so a move or a byte-for-byte readmission never depends on the heal).
    "ALTER TABLE pot_records_evicted ADD COLUMN blockTime INTEGER",
    // 330: the PRE557 lens fold (HIGH-1): the stamp step's own read of the unstamped pots
    // (`VERIFIED_POTS_WITHOUT_BLOCK_TIME_SQL`, every scheduled pass) walks this partial index in two windows
    // of 100, never `pot_records` whole. Its rows are the pots with no confirming block's time: the unmined,
    // those with no latched BEEF, and those the step has not reached yet.
    "CREATE INDEX IF NOT EXISTS idx_pot_records_block_time_null ON pot_records(txid) WHERE blockTime IS NULL",
    // 331-334: bsv-low #674, the cutoff inside the derivation (lane W2-LB-674-CUTOFF, `derived_board.rs`): the
    // stamped cutoff's table, the guard that refuses a win before it, the re-derivation a moved cutoff runs, then the
    // row (no cutoff: the tables as they stand). No shipped trigger is dropped or rewritten.
    crate::derived_board::ERA_CREATE,
    crate::derived_board::WIN_ERA,
    crate::derived_board::ERA_UPDATE,
    crate::derived_board::ERA_SEED,
    // 335, 336: bsv-low #621 (L5), the `network_seen` latch names its broadcaster and that broadcaster's time
    // (`ops::NETWORK_SEEN_INSERT_SQL`, `ops::SeenSource`). Additive: a row latched before carries NULL in both and is
    // served with `source: null` and its `seenAt` time; `networkSeen` itself is unchanged.
    NETWORK_SEEN_BY_ALTER,
    NETWORK_SEEN_BY_AT_ALTER,
    // 337-341: bsv-low #771 (L1b), the app layer's chain-event intake: the feed cursor, the re-ask queue and its age
    // index, and the two partial indexes that select a chain event's affected mined rows without a scan of `tx_words`.
    TRACKER_CHAIN_EVENTS_CREATE,
    TRACKER_REASKS_CREATE,
    TRACKER_REASKS_AGE_INDEX,
    TX_WORDS_MINED_HEIGHT_INDEX,
    TX_WORDS_MINED_HEADER_INDEX,
    // 342: bsv-low #808, the tip a hop's chain-probe memo was taken at. Additive: a memo written before carries NULL,
    // which the owed walk reads as "taken before the tip" for an unspent word (asked again, never offered on).
    HOP_CHAIN_PROBES_TIP_ALTER,
    // 343: bsv-low #635 (B-COST-1), the cost bar's daily rows (one per UTC day and Worker), written by both Workers
    // through `d1_ledger`'s cost window and served on `/health/invariants.costBar`. A new table: no row is touched.
    crate::d1_ledger::COST_DAILY_CREATE,
    // 344: bsv-low #825 (B-FLEET-4), the conflict pass's per-pot fault memo: a pot past three consecutive faulted
    // re-checks is held out of the draw for 24 h (never one the index holds SEEN or funded).
    crate::admit_fast::CONFLICT_FAULT_MEMO_CREATE,
    // 345: bsv-low #781, #778 (B-FLEET-4), the app layer's last scheduled pass and its phases' walls, one row.
    APPLAYER_SCHEDULED_PASS_CREATE,
    // 346: bsv-low #607, a fixed historical window and its durable completion stamp.
    crate::conflict_repair::REPAIR_CREATE,
    // 347, 348: bsv-low #848 (FAST-C), the handfile batches and each exploded row's place in its batch. New tables:
    // no row is touched.
    HANDFILE_BATCHES_CREATE,
    HANDFILE_ROWS_CREATE,
    // 349: bsv-low #620 (L4), the overlay's own cursor on chaintracks' typed chain-event feed (its reorg word), one
    // versioned row. A new table: no row is touched.
    crate::chain_feed::CREATE,
    // #893: additive owed write-time keys and tables. The app-layer judge owns their contents;
    // the backfill alone writes its owed-v2 stamp, never this migration list.
    // This unshipped block is corrected in place for the generation rule (design section 3.7).
    // A shipped trigger is immutable: change it by appending DROP TRIGGER IF EXISTS + CREATE (#638).
    crate::derived_owed::JUDGED_AT_ALTER,
    crate::derived_owed::CLAIMABLE_ALTER,
    crate::derived_owed::GATE_HEIGHT_ALTER,
    crate::derived_owed::BELT_DUE_AT_ALTER,
    crate::derived_owed::PROBE_TIP_ALTER,
    crate::derived_owed::ROW_WORDS_CREATE,
    crate::derived_owed::DIRTY_CREATE,
    crate::derived_owed::RELEASED_HOP_EVIDENCE_CREATE,
    crate::derived_owed::BELT_STATE_CREATE,
    crate::derived_owed::ROW_WORDS_TXID_INDEX,
    crate::derived_owed::DIRTY_IDENTITY_INDEX,
    crate::derived_owed::DIRTY_MARKED_INDEX,
    crate::derived_owed::RELEASED_HOP_IDENTITY_INDEX,
    crate::derived_owed::GATE_INDEX,
    crate::derived_owed::BELT_INDEX,
    crate::derived_owed::ROW_DELETE,
    // Fourteen source tables, including both branches of the refusal UPSERT.
    // Local D1 (wrangler 4.148.0, Node 22.18.0) allows at most FIVE terms per compound SELECT;
    // six and seven fail at CREATE TRIGGER. Treat production D1 as having the same SQLite limit
    // until proven otherwise. tx_words uses five direct arms and two linked arms per verb,
    // in separate triggers inside the source statement's transaction, each advancing generation.
    // #638: future trigger changes are DROP TRIGGER IF EXISTS + CREATE appended, never edits here.
    crate::derived_owed::POT_INSERT,
    crate::derived_owed::POT_UPDATE,
    crate::derived_owed::POT_DELETE,
    crate::derived_owed::PARTY_INSERT,
    crate::derived_owed::PARTY_UPDATE,
    crate::derived_owed::PARTY_DELETE,
    crate::derived_owed::HOP_INSERT,
    crate::derived_owed::HOP_UPDATE,
    crate::derived_owed::HOP_DELETE,
    crate::derived_owed::REFUND_INSERT,
    crate::derived_owed::REFUND_UPDATE,
    crate::derived_owed::RESULT_INSERT,
    crate::derived_owed::COLLECTED_INSERT,
    crate::derived_owed::SWEEP_INSERT,
    crate::derived_owed::EVICTION_INSERT,
    crate::derived_owed::EVICTION_UPDATE,
    crate::derived_owed::SEEN_INSERT,
    crate::derived_owed::WORD_INSERT,
    crate::derived_owed::WORD_UPDATE,
    crate::derived_owed::BEEF_INSERT,
    crate::derived_owed::BEEF_UPDATE,
    crate::derived_owed::REFUSAL_INSERT,
    crate::derived_owed::REFUSAL_UPDATE,
    crate::derived_owed::REFUSAL_DELETE,
    crate::derived_owed::RELEASED_HOP_INSERT,
    crate::derived_owed::SPENDER_BYTES_INSERT,
    crate::derived_owed::WORD_LINK_INSERT,
    crate::derived_owed::WORD_LINK_UPDATE,
    // #893: game-bounded hydration, appended as independent migrations to the unshipped block.
    "CREATE INDEX IF NOT EXISTS idx_potparty_game_identity ON potparty_records(gameId,identity)",
    "CREATE INDEX IF NOT EXISTS idx_evicted_party_identity_game ON potparty_records_evicted(identity,gameId,potTxid)",
    // #893 (lane D2-OWED-BACKFILL): the daily age re-mark's range over judged rows.
    crate::derived_owed::JUDGED_INDEX,
    // #893 (lane D2-OWED-FOLD): the money lens's folds, appended.
    crate::derived_owed::SWEEP_INDEX,
    crate::derived_owed::UNTIPPED_INDEX,
    crate::derived_owed::BELT_TURN_INDEX,
    crate::derived_owed::DIRTY_SOURCE_KEY_INDEX,
    crate::derived_owed::DIRTY_IDENTITY_MARKED_INDEX,
    crate::derived_owed::UNJUDGED_INDEX,
    crate::derived_owed::ROWS_GAME_INDEX,
    crate::derived_owed::ROWS_COUNT_INSERT,
    crate::derived_owed::ROWS_COUNT_DELETE,
    crate::derived_owed::DIRTY_MARKED_DROP,
    crate::derived_owed::DIRTY_IDENTITY_DROP,
    // #893 (lane D2-OWED-FOLD-8): an eviction whose JOIN's bytes the writer (or the owed-v2 backfill over an eviction
    // made before it) cannot read names its released outpoints per verified seat, and marks each seat's game.
    crate::derived_owed::RELEASED_HOP_EVIDENCE_MISSING_CREATE,
    crate::derived_owed::RELEASED_HOP_MISSING_INSERT,
    // FIX-CADENCE-GAUGES: shipped triggers are replaced only by appended DROP + CREATE pairs.
    "DROP TRIGGER IF EXISTS owed_dirty_pot_records_insert",
    crate::derived_owed::write_time::POT_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_pot_records_update",
    crate::derived_owed::write_time::POT_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_pot_records_delete",
    crate::derived_owed::write_time::POT_DELETE,
    "DROP TRIGGER IF EXISTS owed_dirty_potparty_records_insert",
    crate::derived_owed::write_time::PARTY_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_potparty_records_update",
    crate::derived_owed::write_time::PARTY_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_potparty_records_delete",
    crate::derived_owed::write_time::PARTY_DELETE,
    "DROP TRIGGER IF EXISTS owed_dirty_hopparty_records_insert",
    crate::derived_owed::write_time::HOP_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_hopparty_records_update",
    crate::derived_owed::write_time::HOP_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_hopparty_records_delete",
    crate::derived_owed::write_time::HOP_DELETE,
    "DROP TRIGGER IF EXISTS owed_dirty_potrefund_records_insert",
    crate::derived_owed::write_time::REFUND_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_potrefund_records_update",
    crate::derived_owed::write_time::REFUND_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_result_markers_v2_insert",
    crate::derived_owed::write_time::RESULT_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_collected_markers_v2_insert",
    crate::derived_owed::write_time::COLLECTED_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_hopsweep_records_insert",
    crate::derived_owed::write_time::SWEEP_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_pot_evictions_insert",
    crate::derived_owed::write_time::EVICTION_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_pot_evictions_update",
    crate::derived_owed::write_time::EVICTION_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_network_seen_insert",
    crate::derived_owed::write_time::SEEN_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_tx_words_insert",
    crate::derived_owed::write_time::WORD_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_tx_words_update",
    crate::derived_owed::write_time::WORD_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_tx_words_insert_links",
    crate::derived_owed::write_time::WORD_LINK_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_tx_words_update_links",
    crate::derived_owed::write_time::WORD_LINK_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_pot_beefs_insert",
    crate::derived_owed::write_time::BEEF_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_pot_beefs_update",
    crate::derived_owed::write_time::BEEF_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_submit_refusals_insert",
    crate::derived_owed::write_time::REFUSAL_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_submit_refusals_update",
    crate::derived_owed::write_time::REFUSAL_UPDATE,
    "DROP TRIGGER IF EXISTS owed_dirty_submit_refusals_delete",
    crate::derived_owed::write_time::REFUSAL_DELETE,
    "DROP TRIGGER IF EXISTS owed_dirty_released_hop_evidence_insert",
    crate::derived_owed::write_time::RELEASED_HOP_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_released_hop_evidence_missing_insert",
    crate::derived_owed::write_time::RELEASED_HOP_MISSING_INSERT,
    "DROP TRIGGER IF EXISTS owed_dirty_owed_spender_bytes_insert",
    crate::derived_owed::write_time::SPENDER_BYTES_INSERT,
    crate::change_park::CHANGE_PARKED_AGE_INDEX,
    // The drain's bounded backlog count and oldest mark share this covering index.
    crate::derived_owed::DIRTY_BACKLOG_INDEX,
    // 470..473: bsv-low #911 (D2-ACTOR-A): the owed events' counter, their dead letters, the hop facts' index and
    // the cost bar's queue column.
    crate::owed_events::SEQ_CREATE,
    crate::owed_events::DEAD_LETTERS_CREATE,
    crate::owed_events::RELEASED_MISSING_HOP_INDEX,
    crate::d1_ledger::COST_DAILY_QUEUE_ALTER,
    // 474: bsv-low #986 (FIX-986-COMPARE-2, READ-986 item 4): the app layer's standing compare of each owed actor
    // against a fresh D1 judgement, one row per identity.
    crate::owed_events::ACTOR_COMPARE_CREATE,
    // 475: bsv-low #986 (READ-986 item 2(b), FIX-986): the janitor's second verdict
    // candidate scan (`spent_unclassified_candidates_sql`) reads the spent
    // covenant pots carrying no CURRENT verdict through this partial index
    // (its WHERE is `SPENT_UNCLASSIFIED_INDEX_PREDICATE`, repeated verbatim by
    // the scan), never the table: the set is the unclassified backlog (123
    // rows on beta at the fold) and drains as the scan latches each row's
    // verdict group from its spender's held BEEF. Additive; `IF NOT EXISTS`.
    "CREATE INDEX IF NOT EXISTS idx_pot_spent_unclassified ON pot_records(spentConfirmed) WHERE spent = 1 AND lockKind = 'covenant' AND (verdict IS NULL OR verdictTxid IS NOT spendingTxid)",
    // 476..479: bsv-low #1001 (FIX-1001, L55's S2): every writer of a hop's spend confirmation marks the seats the
    // judge reads it for. The filed sweeps by their sweep (the index the transactions triggers read), the sweep's
    // proof in `transactions` (no trigger marked it: the actor never heard the `index-proof`), and a hop row's update
    // naming its markerless seats (a filing, the eviction's released evidence). New triggers, none edited.
    crate::derived_owed::HOPSWEEP_SWEEP_INDEX,
    crate::derived_owed::write_time::TX_PROOF_INSERT,
    crate::derived_owed::write_time::TX_PROOF_UPDATE,
    crate::derived_owed::write_time::POT_UPDATE_FILERS,
    // 480..487: bsv-low #1010 (FIX-1010, the D2-ACTOR-F lens's LOW-1): the actor's families written by statements no
    // trigger marked mark the subjects that read them, so each write's own event reaches the actor: a hand marker
    // (admitted, re-latched), an on-chain proof bundle, a posted one, the result re-latch (which noted and found no
    // mark), a transaction's row deleted, and a party's OTHER seats (the seat markers both seats read). New triggers,
    // none edited. (`hop_chain_probes` is marked by its writers' own batches: `hop_probe_memos`.)
    crate::derived_owed::write_time::HAND_INSERT,
    crate::derived_owed::write_time::HAND_UPDATE,
    crate::derived_owed::write_time::PROOF_INSERT,
    crate::derived_owed::write_time::PROOF_POST_INSERT,
    crate::derived_owed::write_time::RESULT_UPDATE,
    crate::derived_owed::write_time::TX_DELETE,
    crate::derived_owed::write_time::PARTY_INSERT_SEATS,
    crate::derived_owed::write_time::PARTY_UPDATE_SEATS,
    // 488..491: the seat derivation's markers (`pot_hop_seats` by settle key), from the pot's own write and its bytes'.
    crate::derived_owed::write_time::POT_SEATS_INSERT,
    crate::derived_owed::write_time::POT_SEATS_UPDATE,
    crate::derived_owed::write_time::POT_SEATS_DELETE,
    crate::derived_owed::write_time::BEEF_SEATS_INSERT,
    // 492..493: the app layer's age sweeps of the words and the spender bytes the rows read.
    crate::derived_owed::write_time::WORD_DELETE,
    crate::derived_owed::write_time::SPENDER_BYTES_DELETE,
    // 494: bsv-low #1019, the eviction's refusal class, recorded by the OPEN marker (`OPEN_EVICTION_MARKER_SQL`).
    "ALTER TABLE pot_evictions ADD COLUMN refusalClass TEXT",
    // 495: bsv-low #1056 (FIX-1056-FOLD-3), the fleet compare's lap of a partial identity (its keyset cursor).
    "ALTER TABLE owed_actor_compare ADD COLUMN lap TEXT",
    // 496: bsv-low #1146 (MARKER-BACKFILL), the one-time hop marker backfill's state (`hop_marker_backfill`).
    "CREATE TABLE IF NOT EXISTS hop_marker_backfill_state (id INTEGER PRIMARY KEY CHECK (id = 1), cursorRowid INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0, scanned INTEGER NOT NULL DEFAULT 0, bodies INTEGER NOT NULL DEFAULT 0, stored INTEGER NOT NULL DEFAULT 0, invalid INTEGER NOT NULL DEFAULT 0, noMarker INTEGER NOT NULL DEFAULT 0, missingBeef INTEGER NOT NULL DEFAULT 0, unparseable INTEGER NOT NULL DEFAULT 0, faults INTEGER NOT NULL DEFAULT 0)",
    // 497..498: bsv-low #1173 (OWED-1173), a filed sweep's verified proof in `pot_beefs` flipped marks the filers'
    // seats (`owed_dirty_pot_beefs_sweep_insert`, `_sweep_update`). New triggers, none edited.
    crate::derived_owed::write_time::BEEF_SWEEP_INSERT,
    crate::derived_owed::write_time::BEEF_SWEEP_UPDATE,
    // 499..500: bsv-low #1184 (OWED-1184), a word or spender's bytes deleted marks the seats whose hop the index says
    // that txid spent (`owed_dirty_tx_words_delete_pointer`, `owed_dirty_owed_spender_bytes_delete_pointer`). New
    // triggers, none edited. OWED-1184 fold 2 edited 500 IN PLACE (the bytes delete's seats gained the belt's evidence
    // and the evicted pointer, the keep rule's other two reasons): 499..507 have shipped on no D1 (`main`'s list ends
    // at 498, beta's and prod's certified count), and that alone is what allowed the edit in place: from the first
    // deploy of 507, any change to 499..507 is a `DROP TRIGGER IF EXISTS` and `CREATE` pair appended to the list (the
    // second delta lens's NOTE-4). Its body names 501's and 502's indexes; a trigger body is resolved when a DELETE
    // fires it, after the whole list ran.
    crate::derived_owed::write_time::WORD_DELETE_POINTER,
    crate::derived_owed::write_time::SPENDER_BYTES_DELETE_POINTER,
    // 501..507: bsv-low #1184 (OWED-1184-FOLD), the spender-bytes store bounded again. The age sweep walks a window of
    // `owed_spender_bytes` by age past its cursor (`idx_owed_spender_bytes_age`); a spender the belt's evidence or an
    // evicted pointer names is kept (`idx_hop_chain_probes_spender`, `idx_evicted_pot_spending`, each partial on a
    // named spender); the store's ceiling reads its row count (`count_owed_spender_bytes`, kept by two triggers and
    // a stamped backfill, #645's shape). Indexes of three mirrored families: an index-only actor digest move.
    "CREATE INDEX IF NOT EXISTS idx_owed_spender_bytes_age ON owed_spender_bytes(createdAtMs, txid)",
    "CREATE INDEX IF NOT EXISTS idx_hop_chain_probes_spender ON hop_chain_probes(spendingTxid) WHERE spendingTxid IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_evicted_pot_spending ON pot_records_evicted(spendingTxid) WHERE spendingTxid IS NOT NULL",
    "CREATE TABLE IF NOT EXISTS count_owed_spender_bytes (id INTEGER PRIMARY KEY CHECK (id = 1), n INTEGER NOT NULL)",
    "CREATE TRIGGER IF NOT EXISTS count_owed_spender_bytes_insert AFTER INSERT ON owed_spender_bytes BEGIN UPDATE count_owed_spender_bytes SET n = n + 1 WHERE id = 1; END",
    "CREATE TRIGGER IF NOT EXISTS count_owed_spender_bytes_delete AFTER DELETE ON owed_spender_bytes BEGIN UPDATE count_owed_spender_bytes SET n = n - 1 WHERE id = 1; END",
    SPENDER_BYTES_COUNT_BACKFILL,
    // 508: bsv-low #1282 (SEAT-MARK-1282), a pot row's spend columns or the bytes step's columns written marks the
    // seats bound to the pot by committed key alone (`owed_dirty_pot_records_update_bound_seats`). A new trigger, none
    // edited.
    crate::derived_owed::write_time::POT_UPDATE_BOUND_SEATS,
];

/// bsv-low #1184 (OWED-1184-FOLD): the spender-bytes row count, filled once (#645's stamped shape): the guard makes a
/// re-run of the list one primary-key probe; the triggers keep it after.
pub const SPENDER_BYTES_COUNT_BACKFILL: &str = "INSERT OR IGNORE INTO count_owed_spender_bytes (id, n) SELECT 1, c.n FROM (SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM count_owed_spender_bytes WHERE id = 1)) g CROSS JOIN (SELECT COUNT(*) AS n FROM owed_spender_bytes) c";

// =============================================================================
// Tests (these test the builder logic without D1 — SQL string generation)
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    /// bsv-low #1098 (FIX-D1-LAUNCH): the three-way reading of the two certificate reads.
    #[test]
    fn fix_d1_launch_the_certificate_reads_three_ways() {
        let n = OVERLAY_MIGRATION_COUNT as f64;
        let fp = migration_list_fingerprint() as f64;
        assert_eq!(
            migration_state_of(Ok(Some(n)), Some(Ok(Some(fp)))),
            MigrationState::Current
        );
        assert_eq!(
            migration_state_of(Ok(Some(n - 1.0)), None),
            MigrationState::Stale
        );
        assert_eq!(migration_state_of(Ok(None), None), MigrationState::Stale);
        assert_eq!(
            migration_state_of(Ok(Some(n)), Some(Ok(Some(fp + 1.0)))),
            MigrationState::Stale
        );
        assert_eq!(
            migration_state_of(Err("D1_ERROR: no such table: ops_counters".into()), None),
            MigrationState::Stale,
            "a first boot replays"
        );
        assert_eq!(
            migration_state_of(Err("D1 DB is overloaded".into()), None),
            MigrationState::CouldNotRead("D1 DB is overloaded".into())
        );
        assert_eq!(
            migration_state_of(Ok(Some(n)), Some(Err("D1 DB is overloaded".into()))),
            MigrationState::CouldNotRead("D1 DB is overloaded".into())
        );
    }

    /// bsv-low #1098: 15 s doubling to the 10-minute cap.
    #[test]
    fn fix_d1_launch_the_certify_backoff_doubles_to_ten_minutes() {
        let mut b = 0;
        let ladder: Vec<i64> = (0..8)
            .map(|_| {
                b = next_certify_backoff_ms(b);
                b
            })
            .collect();
        assert_eq!(
            ladder,
            [15_000, 30_000, 60_000, 120_000, 240_000, 480_000, 600_000, 600_000]
        );
    }

    struct FakeCert {
        count: std::cell::RefCell<Result<Option<f64>, String>>,
        now: std::cell::Cell<i64>,
        reads: std::cell::Cell<u32>,
        replays: std::cell::Cell<u32>,
        deferred: std::cell::Cell<u32>,
        lines: std::cell::RefCell<Vec<String>>,
    }

    impl CertPort for FakeCert {
        async fn read(&self, name: &str) -> Result<Option<f64>, String> {
            self.reads.set(self.reads.get() + 1);
            if name == "overlay_migration_fp" {
                return Ok(Some(migration_list_fingerprint() as f64));
            }
            self.count.borrow().clone()
        }
        async fn replay(&self) -> Result<(), String> {
            self.replays.set(self.replays.get() + 1);
            Ok(())
        }
        async fn certify(&self) -> Result<(), String> {
            Ok(())
        }
        async fn note_deferred(&self) {
            self.deferred.set(self.deferred.get() + 1);
        }
        fn now_ms(&self) -> i64 {
            self.now.get()
        }
        fn log(&self, line: &str) {
            self.lines.borrow_mut().push(line.to_string());
        }
    }

    fn run_cert(port: &FakeCert, st: &CertState) -> Result<(), String> {
        futures_util::FutureExt::now_or_never(ensure_migrations_with(port, st))
            .expect("the double answers at once")
    }

    /// bsv-low #1098: a certificate read that could not be made NEVER replays the list; the request is `Ok`, the
    /// window holds the next reads off (15 s, then 30 s), and a read that answers `Stale` afterwards replays once.
    #[test]
    fn fix_d1_launch_a_read_it_could_not_make_never_replays() {
        let port = FakeCert {
            count: std::cell::RefCell::new(Err("D1_ERROR: D1 DB is overloaded.".into())),
            now: std::cell::Cell::new(1_000),
            reads: Default::default(),
            replays: Default::default(),
            deferred: Default::default(),
            lines: Default::default(),
        };
        let st = CertState::new();
        assert_eq!(run_cert(&port, &st), Ok(()));
        assert_eq!(
            (port.reads.get(), port.replays.get(), port.deferred.get()),
            (1, 0, 1)
        );
        assert_eq!(
            port.lines.borrow().as_slice(),
            ["[migrations] certification deferred until 16000: D1_ERROR: D1 DB is overloaded."]
        );
        // inside the window: no read, no replay, no line
        port.now.set(15_999);
        assert_eq!(run_cert(&port, &st), Ok(()));
        assert_eq!((port.reads.get(), port.replays.get()), (1, 0));
        // past it, still overloaded: the window doubles
        port.now.set(16_000);
        assert_eq!(run_cert(&port, &st), Ok(()));
        assert_eq!(
            (port.reads.get(), port.replays.get(), port.deferred.get()),
            (2, 0, 2)
        );
        assert!(port.lines.borrow()[1].contains("deferred until 46000"));
        // the database answers: a stale certificate replays once and latches
        *port.count.borrow_mut() = Ok(Some(OVERLAY_MIGRATION_COUNT as f64 - 1.0));
        port.now.set(46_000);
        assert_eq!(run_cert(&port, &st), Ok(()));
        assert_eq!((port.reads.get(), port.replays.get()), (3, 1));
        port.now.set(46_001);
        assert_eq!(run_cert(&port, &st), Ok(()));
        assert_eq!((port.reads.get(), port.replays.get()), (3, 1), "latched");
    }

    /// bsv-low #585, the land delta lens E585-LAND-DELTA-L1 (Rule 10, one
    /// spelling): no production source of the Worker decodes a stored BEEF's
    /// hex read-back on its own; each read-back of `hex(beef)` calls
    /// [`beef_of_hex_column`]. RED on `6c7f527`: `d1_storage.rs:73` and
    /// `reorg_sweep.rs:1008` (`hex::decode(h)` of the row's `beef`).
    ///
    /// The land fold-8 (E585-LAND-DELTA2-L1): the pin scans STATEMENTS, not
    /// lines. A line holding both was the only stray it saw, so the old decode
    /// put back over three lines (`beef: self` / `.beef` / `.and_then(|h|
    /// hex::decode(h).ok()),`) stayed green. Each production file is cut into
    /// statements (a `;`, a `,`, a `{` or a `}` outside any `(` or `[`;
    /// strings and comments blanked), and a statement that holds
    /// `hex::decode` and names a read-back column is a stray. The names: `beef`,
    /// and every name a `hex(..beef)` of that file's SQL is read back AS (the
    /// column's own name when it has no `AS`). The one-line match is kept.
    ///
    /// The limit, stated: a stray is found only by a NAME in its statement. A
    /// decode of a value whose binding is named otherwise and that a `hex(`
    /// column of its own file does not name (a row read in one statement, its
    /// field moved into `let h = ...;`, and `hex::decode(h)` in the next, or
    /// SQL written in another file under another alias) is not seen; nor is one
    /// inside a macro body the scanner cannot cut. The behaviour pin
    /// (`output_row_beef_read_back_keeps_its_answers`) cannot see it either:
    /// both decoders agree on every hex input.
    #[test]
    fn every_hex_beef_read_back_calls_the_one_reader() {
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for e in std::fs::read_dir(dir).expect("read src") {
                let p = e.expect("entry").path();
                if p.is_dir() {
                    walk(&p, out);
                } else if p.extension().is_some_and(|x| x == "rs") {
                    out.push(p);
                }
            }
        }
        // `beef` as a whole identifier (a row's field or a binding), not
        // `beef_hex` or `row_beef`.
        fn names_beef(code: &str) -> bool {
            code.match_indices("beef").any(|(i, _)| {
                let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
                !code[..i].chars().next_back().is_some_and(word)
                    && !code[i + 4..].chars().next().is_some_and(word)
            })
        }
        fn names_word(code: &str, w: &str) -> bool {
            code.match_indices(w).any(|(i, _)| {
                let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
                !code[..i].chars().next_back().is_some_and(word)
                    && !code[i + w.len()..].chars().next().is_some_and(word)
            })
        }
        // The names a file's SQL reads a stored BEEF back AS: `hex(beef)`,
        // `hex(t.beef)` and the like, then the `AS` alias when there is one.
        fn hex_beef_names(text: &str) -> std::collections::BTreeSet<String> {
            let mut names = std::collections::BTreeSet::from(["beef".to_string()]);
            let lower = text.to_ascii_lowercase();
            for (i, _) in lower.match_indices("hex(") {
                if lower[..i]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
                {
                    continue;
                }
                let rest = &lower[i + 4..];
                let Some(close) = rest.find(')') else {
                    continue;
                };
                let col = rest[..close].trim();
                let col = col.rsplit('.').next().unwrap_or(col);
                if col != "beef" {
                    continue;
                }
                let after = text[i + 4 + close + 1..].trim_start();
                let alias = after
                    .strip_prefix("AS ")
                    .or_else(|| after.strip_prefix("as "))
                    .map(|a| {
                        a.trim_start()
                            .chars()
                            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                            .collect::<String>()
                    });
                if let Some(a) = alias.filter(|a| !a.is_empty()) {
                    names.insert(a);
                }
            }
            names
        }
        // The file cut into statements: (first line, code). A statement ends
        // at a `;`, a `,`, a `{` or a `}` outside every `(` and `[` (a call's
        // arguments and a closure's block inside them stay one statement);
        // comments are dropped, string and char literals blanked to `""`.
        fn statements(text: &str) -> Vec<(usize, String)> {
            let b: Vec<char> = text.chars().collect();
            let ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
            let mut out = Vec::new();
            let (mut cur, mut start, mut line, mut i) = (String::new(), 0usize, 1usize, 0usize);
            let mut stack: Vec<char> = Vec::new();
            let flush = |cur: &mut String, start: usize, out: &mut Vec<(usize, String)>| {
                let code = cur.split_whitespace().collect::<Vec<_>>().join(" ");
                if !code.is_empty() {
                    out.push((start, code));
                }
                cur.clear();
            };
            while i < b.len() {
                let c = b[i];
                let next = b.get(i + 1).copied();
                if c == '\n' {
                    line += 1;
                }
                if c == '/' && next == Some('/') {
                    while i < b.len() && b[i] != '\n' {
                        i += 1;
                    }
                    continue;
                }
                if c == '/' && next == Some('*') {
                    i += 2;
                    while i + 1 < b.len() && !(b[i] == '*' && b[i + 1] == '/') {
                        line += usize::from(b[i] == '\n');
                        i += 1;
                    }
                    i += 2;
                    continue;
                }
                // a raw string: r"..", r#".."#, br#".."#
                let prev_ident =
                    i > 0 && ident(b[i - 1]) && !(b[i - 1] == 'b' && (i < 2 || !ident(b[i - 2])));
                if c == 'r' && !prev_ident && matches!(next, Some('#') | Some('"')) {
                    let mut j = i + 1;
                    while b.get(j) == Some(&'#') {
                        j += 1;
                    }
                    if b.get(j) == Some(&'"') {
                        let hashes = j - i - 1;
                        j += 1;
                        while j < b.len()
                            && !(b[j] == '"' && (0..hashes).all(|k| b.get(j + 1 + k) == Some(&'#')))
                        {
                            line += usize::from(b[j] == '\n');
                            j += 1;
                        }
                        if cur.trim().is_empty() {
                            start = line;
                        }
                        cur.push_str("\"\"");
                        i = j + 1 + hashes;
                        continue;
                    }
                }
                if c == '"' {
                    let mut j = i + 1;
                    while j < b.len() && b[j] != '"' {
                        line += usize::from(b[j] == '\n');
                        j += if b[j] == '\\' { 2 } else { 1 };
                    }
                    if cur.trim().is_empty() {
                        start = line;
                    }
                    cur.push_str("\"\"");
                    i = j + 1;
                    continue;
                }
                // a char literal ('x', '\n', '{'); a lifetime is kept
                if c == '\'' && (next == Some('\\') || b.get(i + 2) == Some(&'\'')) {
                    let mut j = i + 1;
                    if next == Some('\\') {
                        j += 2;
                    }
                    while j < b.len() && b[j] != '\'' {
                        j += 1;
                    }
                    cur.push_str("' '");
                    i = j + 1;
                    continue;
                }
                let nested = stack.iter().any(|d| *d != '{');
                match c {
                    '(' | '[' => stack.push(c),
                    ')' | ']' => {
                        stack.pop();
                    }
                    '{' | '}' if !nested => {
                        if c == '{' {
                            stack.push(c);
                        } else {
                            stack.pop();
                        }
                        flush(&mut cur, start, &mut out);
                        i += 1;
                        continue;
                    }
                    '{' => stack.push(c),
                    '}' => {
                        stack.pop();
                    }
                    ';' | ',' if !nested => {
                        flush(&mut cur, start, &mut out);
                        i += 1;
                        continue;
                    }
                    _ => {}
                }
                if cur.trim().is_empty() && !c.is_whitespace() {
                    start = line;
                }
                cur.push(c);
                i += 1;
            }
            flush(&mut cur, start, &mut out);
            out
        }
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        walk(&src, &mut files);
        assert!(files.len() > 5, "the crate's sources are walked");
        let mut strays = Vec::new();
        let mut callers = std::collections::BTreeSet::new();
        for f in &files {
            let name = f
                .strip_prefix(&src)
                .expect("under src")
                .display()
                .to_string();
            let text = std::fs::read_to_string(f).expect("read source");
            // production code only: a test module is the last item of a file
            let prod = &text[..text.find("#[cfg(test)]").unwrap_or(text.len())];
            for (i, line) in prod.lines().enumerate() {
                let code = line.split("//").next().unwrap_or("");
                if code.contains("beef_of_hex_column(") && name != "d1/mod.rs" {
                    callers.insert(name.clone());
                }
                if name != "d1/mod.rs" && code.contains("hex::decode") && names_beef(code) {
                    strays.push(format!("{name}:{}: {}", i + 1, line.trim()));
                }
            }
            if name == "d1/mod.rs" {
                continue;
            }
            let read_back = hex_beef_names(prod);
            for (line, code) in statements(prod) {
                let at = format!("{name}:{line}: ");
                if code.contains("hex::decode")
                    && read_back.iter().any(|n| names_word(&code, n))
                    && !strays.iter().any(|s| s.starts_with(&at))
                {
                    strays.push(format!("{at}{code}"));
                }
            }
        }
        assert!(
            strays.is_empty(),
            "a stored BEEF's hex read-back decoded outside d1::beef_of_hex_column:\n{}",
            strays.join("\n")
        );
        for site in ["d1_storage.rs", "d1_discovery.rs", "reorg_sweep.rs"] {
            assert!(
                callers.contains(site),
                "{site} reads `hex(beef)` through the one reader"
            );
        }
        // the pin bites on the form it was written for, and not on a hex
        // argument that is not a stored row's
        assert!(names_beef(
            "beef: self.beef.and_then(|h| hex::decode(h).ok()),"
        ));
        assert!(names_beef(
            "let Some(beef) = r.beef.and_then(|h| hex::decode(h).ok()) else {"
        ));
        assert!(!names_beef("let beef_bytes = hex::decode(beef_hex.trim())"));
        // the statement cut: the lens's three-line stray is ONE statement, and
        // its neighbour field (`output_script`, decoded on its own) is another
        let lens = "Output {\n    output_script: self\n        .output_script\n        \
                    .and_then(|h| hex::decode(h).ok())\n        .unwrap_or_default(),\n    \
                    beef: self\n        .beef\n        .and_then(|h| hex::decode(h).ok()),\n    \
                    score: self.score, // beef\n}";
        let cut = statements(lens);
        assert_eq!(
            cut.iter().map(|(l, c)| (*l, c.as_str())).collect::<Vec<_>>(),
            [
                (1, "Output"),
                (2, "output_script: self .output_script .and_then(|h| hex::decode(h).ok()) .unwrap_or_default()"),
                (6, "beef: self .beef .and_then(|h| hex::decode(h).ok())"),
                (9, "score: self.score"),
            ]
        );
        // a closure's block inside a call stays in its statement; strings,
        // chars and comments do not cut it
        let cut = statements("let x = r.tx_beef.map(|h| {\n let s = \"a;b,{\"; // ;\n hex::decode(h) /* , */ });\nlet c = ';';");
        assert_eq!(cut.len(), 2, "{cut:?}");
        assert!(cut[0].1.contains("tx_beef") && cut[0].1.contains("hex::decode"));
        // the SQL's alias widens the names, and only for a `hex(..beef)`
        let names = hex_beef_names(
            "\"SELECT hex(t.beef) AS tx_beef, hex(bundle) AS bundle, HEX(p.beef) raw\"",
        );
        assert_eq!(names.into_iter().collect::<Vec<_>>(), ["beef", "tx_beef"]);
        assert!(names_word(&cut[0].1, "tx_beef"));
    }

    #[test]
    fn qval_conversions() {
        let _ = QVal::from(42i64);
        let _ = QVal::from(42i32);
        let _ = QVal::from(42u32);
        let _ = QVal::from(42u64);
        let _ = QVal::from("hello");
        let _ = QVal::from("hello".to_string());
        let _ = QVal::from(true);
        let _ = QVal::from(vec![0u8, 1, 2]);
        let _ = QVal::from(2.5f64);
        let _ = QVal::from(None::<i64>);
        let _ = QVal::from(Some(42i64));
    }

    #[test]
    fn where_builder_empty() {
        let (clause, params) = WhereBuilder::new().build();
        assert_eq!(clause, "");
        assert!(params.is_empty());
    }

    #[test]
    fn where_builder_single_eq() {
        let (clause, params) = WhereBuilder::new().eq("txid", "abc123").build();
        assert_eq!(clause, " WHERE txid = ?");
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn where_builder_multiple() {
        let (clause, params) = WhereBuilder::new()
            .eq("txid", "abc")
            .eq("outputIndex", 0u32)
            .eq("topic", "Hello")
            .build();
        assert_eq!(clause, " WHERE txid = ? AND outputIndex = ? AND topic = ?");
        assert_eq!(params.len(), 3);
    }

    #[test]
    fn where_builder_gte() {
        let (clause, params) = WhereBuilder::new()
            .eq("topic", "tm_test")
            .eq("spent", false)
            .gte("score", 100.0f64)
            .build();
        assert_eq!(clause, " WHERE topic = ? AND spent = ? AND score >= ?");
        assert_eq!(params.len(), 3);
    }

    #[test]
    fn migration_fingerprint_moves_on_content_and_certify_sql_is_two_row() {
        let fp = super::migration_list_fingerprint();
        assert_eq!(fp, super::migration_list_fingerprint(), "deterministic");
        assert_ne!(fp, 0, "a zero fingerprint would look like a missing row");
        assert!(super::MIGRATION_CERTIFY_SQL.contains("overlay_migration_count"));
        assert!(super::MIGRATION_CERTIFY_SQL.contains("overlay_migration_fp"));
        assert!(super::MIGRATION_CERTIFY_SQL.contains("ON CONFLICT(name)"));
    }

    #[test]
    fn migration_count_gate_is_exact_equality() {
        // #411 version gate: equal certifies; older (upgrade pending) and
        // NEWER (a rolled-back worker whose shorter list must still re-run)
        // both fall through to the full idempotent replay.
        assert!(super::migration_count_matches(
            super::OVERLAY_MIGRATION_COUNT as f64
        ));
        assert!(!super::migration_count_matches(
            (super::OVERLAY_MIGRATION_COUNT - 1) as f64
        ));
        assert!(!super::migration_count_matches(
            (super::OVERLAY_MIGRATION_COUNT + 1) as f64
        ));
        assert!(!super::migration_count_matches(0.0));
    }

    #[test]
    fn migrations_are_valid_sql() {
        // Every migration should be non-empty and end reasonably
        assert_eq!(OVERLAY_MIGRATIONS.len(), OVERLAY_MIGRATION_COUNT);
        for (i, sql) in OVERLAY_MIGRATIONS.iter().enumerate() {
            assert!(!sql.is_empty(), "Migration {i} is empty");
            // Should start with CREATE (idempotent IF NOT EXISTS), ALTER
            // (additive; the runner ignores the re-run duplicate-column
            // error via migration_error_is_benign), INSERT OR IGNORE
            // (a re-run-safe data carry: the PK dedups replays — used by
            // the result_markers → result_markers_v2 carry, whose source
            // table is write-frozen), or DROP INDEX IF EXISTS (re-run-safe
            // and DATA-safe: an index is a derived structure, so dropping
            // one loses no row, and IF EXISTS makes the whole-list re-run a
            // no-op — the index-equivalent of #638's DROP TRIGGER IF EXISTS
            // + CREATE pair; used by bsv-low #669C to re-CREATE
            // idx_owed_rows_claimable_hop as a partial index). Plain INSERT,
            // DROP TABLE / DROP COLUMN and RENAME are still banned (data
            // loss), as is a bare DROP INDEX without IF EXISTS (it errors on
            // the re-run): the runner re-executes every statement on every
            // cold start.
            let trimmed = sql.trim().to_uppercase();
            assert!(
                // The shared predicate (one predicate, two callers): the same
                // `migration_statement_is_additive` the native migration
                // emitter guards its `--file` output with.
                super::migration_statement_is_additive(sql),
                "Migration {i} should start with CREATE, ALTER TABLE, INSERT OR IGNORE, or DROP INDEX/TRIGGER IF EXISTS, got: {}",
                &trimmed[..30.min(trimmed.len())]
            );
        }
    }

    #[test]
    fn migration_benign_error_is_duplicate_column_on_alter_only() {
        let alter = "ALTER TABLE pot_records ADD COLUMN spentConfirmed INTEGER NOT NULL DEFAULT 0";
        // The expected re-run outcome of an additive ALTER → benign.
        assert!(migration_error_is_benign(
            alter,
            "duplicate column name: spentConfirmed"
        ));
        // Case-insensitive on both sides, leading whitespace tolerated.
        assert!(migration_error_is_benign(
            "  alter table pot_records ADD COLUMN x INTEGER",
            "D1_ERROR: Duplicate Column name: x"
        ));
        // Any OTHER error on an ALTER is NOT benign.
        assert!(!migration_error_is_benign(
            alter,
            "no such table: pot_records"
        ));
        assert!(!migration_error_is_benign(alter, "syntax error near ADD"));
        // A duplicate-column report from a non-ALTER statement is NOT benign.
        assert!(!migration_error_is_benign(
            "CREATE TABLE t (a INTEGER, a INTEGER)",
            "duplicate column name: a"
        ));
        // Empty inputs are never benign.
        assert!(!migration_error_is_benign("", "duplicate column"));
        assert!(!migration_error_is_benign(alter, ""));
    }

    #[test]
    fn pot_records_spent_confirmed_migration_present() {
        // The additive column migration exists and targets pot_records.
        assert!(OVERLAY_MIGRATIONS.iter().any(|sql| {
            sql.trim_start().starts_with("ALTER TABLE pot_records")
                && sql.contains("spentConfirmed INTEGER NOT NULL DEFAULT 0")
        }));
    }

    /// bsv-low #315: `hopparty_records` is TYPED + INDEXED from its FIRST
    /// migration (#310 decode-at-write) — every wire field its own NOT NULL
    /// typed column, PK on the marker outpoint, and all four query indexes
    /// present as CREATE (idempotent), never a later ALTER.
    #[test]
    fn hopparty_records_migration_present_typed_and_indexed() {
        let create = OVERLAY_MIGRATIONS
            .iter()
            .find(|sql| sql.contains("CREATE TABLE IF NOT EXISTS hopparty_records"))
            .expect("hopparty_records CREATE TABLE migration exists");
        for col in [
            "identity TEXT NOT NULL",
            "opponentIdentity TEXT NOT NULL",
            "gameId TEXT NOT NULL",
            "hopVout INTEGER NOT NULL",
            "hopSats INTEGER NOT NULL",
            "seatSettlePubkey TEXT NOT NULL",
            "seatSigHex TEXT NOT NULL",
            "identitySigHex TEXT NOT NULL",
            "hopLockHex TEXT",
            "hopSatsOnChain INTEGER",
            "containerOutputs INTEGER NOT NULL",
            "txid TEXT NOT NULL",
            "outputIndex INTEGER NOT NULL",
            "createdAt INTEGER",
            "PRIMARY KEY (txid, outputIndex)",
        ] {
            assert!(create.contains(col), "hopparty_records must declare: {col}");
        }
        // The 2026-08-04 revision DELETED the hopTxid column: the marker
        // rides the hop tx, so `txid` is the hop txid. Asserted positively
        // (the needle is built split so it cannot match itself in source).
        let deleted = ["hop", "Txid"].concat();
        assert!(
            !create.contains(&deleted),
            "hopparty_records must NOT carry a {deleted} column — the container supplies it"
        );
        for idx in [
            "idx_hopparty_identity ON hopparty_records(identity)",
            "idx_hopparty_identity_created",
            "idx_hopparty_hop ON hopparty_records(txid, hopVout)",
            "idx_hopparty_game ON hopparty_records(gameId)",
        ] {
            assert!(
                OVERLAY_MIGRATIONS
                    .iter()
                    .any(|sql| sql.starts_with("CREATE INDEX IF NOT EXISTS") && sql.contains(idx)),
                "hopparty index missing: {idx}"
            );
        }
        // Every WIRE field is typed from the first migration; the only ALTER
        // this table ever takes is the #362 validity LATCH, which is a
        // DERIVED verdict rather than a wire field and therefore could not
        // have existed before the predicate did. Asserted as an exhaustive
        // list, so a future ALTER that quietly re-types or re-shapes a wire
        // column has to come here and say so.
        let alters: Vec<&&str> = OVERLAY_MIGRATIONS
            .iter()
            .filter(|sql| sql.trim_start().starts_with("ALTER TABLE hopparty_records"))
            .collect();
        // P4 slice 2 (bsv-low, 2026-09-02): two more additive, NULLABLE
        // columns — the container's own size and exact fee, read at admission
        // (`tx_facts`), display tier. Still no wire field is re-typed.
        assert_eq!(
            alters,
            vec![
                &"ALTER TABLE hopparty_records ADD COLUMN markerValid INTEGER",
                &"ALTER TABLE hopparty_records ADD COLUMN sizeBytes INTEGER",
                &"ALTER TABLE hopparty_records ADD COLUMN feeSats INTEGER",
            ],
            "hopparty_records takes exactly ONE ALTER — the #362 markerValid \
             latch, additive and NULLABLE (a pre-migration NULL must stay \
             observable: it means 'never evaluated', not 'refuted')"
        );
    }

    #[test]
    fn push_backstop_age_anchor_migrations_present() {
        // #228 push-primary backstop: the two additive age-anchor columns
        // exist and are NULLABLE (no NOT NULL / DEFAULT) — a pre-migration
        // NULL must remain observable so the candidate queries can treat
        // unknown age as OLD/eligible (fail-safe).
        for (table, column) in [("transactions", "created_at"), ("pot_records", "spentAt")] {
            let m = OVERLAY_MIGRATIONS
                .iter()
                .find(|sql| {
                    sql.trim_start()
                        .starts_with(&format!("ALTER TABLE {table}"))
                        && sql.contains(&format!("ADD COLUMN {column} INTEGER"))
                })
                .unwrap_or_else(|| panic!("missing {table}.{column} migration"));
            assert!(
                !m.to_uppercase().contains("NOT NULL"),
                "{table}.{column} must stay nullable (NULL = unknown age = eligible)"
            );
        }
    }

    #[test]
    fn result_markers_v2_cards_hex_migration_present() {
        // The additive v2-cards column migration exists and targets
        // result_markers_v2 (mirrors the pot_records spentConfirmed pin).
        assert!(OVERLAY_MIGRATIONS.iter().any(|sql| {
            sql.trim_start()
                .starts_with("ALTER TABLE result_markers_v2")
                && sql.contains("ADD COLUMN cardsHex TEXT")
        }));
    }

    #[test]
    fn decoded_pot_column_migrations_present_nullable_and_benign_class() {
        // #284: the decoded-param / verdict columns on pot_records. Every
        // one must be an additive ALTER (the ONLY statement class the
        // re-run-everything runner treats as benign on a duplicate-column
        // error) and NULLABLE (pre-#284 rows must stay observably
        // undecoded), except paramsDecoded which carries NOT NULL DEFAULT 0
        // (0 = backfill candidate).
        let nullable = [
            ("lockKind", "TEXT"),
            ("pubA", "TEXT"),
            ("pubB", "TEXT"),
            ("pubTower", "TEXT"),
            ("payPkhA", "TEXT"),
            ("payPkhB", "TEXT"),
            ("rakePkh", "TEXT"),
            ("stakeA", "INTEGER"),
            ("stakeB", "INTEGER"),
            ("feeSats", "INTEGER"),
            ("recoveryHeight", "INTEGER"),
            ("potSats", "INTEGER"),
            ("verdict", "TEXT"),
            ("verdictTxid", "TEXT"),
            ("spentHeight", "INTEGER"),
        ];
        for (column, ty) in nullable {
            let m = OVERLAY_MIGRATIONS
                .iter()
                .find(|sql| {
                    sql.trim_start().starts_with("ALTER TABLE pot_records")
                        && sql.contains(&format!("ADD COLUMN {column} {ty}"))
                })
                .unwrap_or_else(|| panic!("missing pot_records.{column} migration"));
            assert!(
                !m.to_uppercase().contains("NOT NULL"),
                "pot_records.{column} must stay nullable (NULL = not decoded)"
            );
            assert!(
                migration_error_is_benign(m, &format!("duplicate column name: {column}")),
                "pot_records.{column} re-run must be the benign class"
            );
        }
        // paramsDecoded is the one defaulted flag column.
        assert!(OVERLAY_MIGRATIONS.iter().any(|sql| {
            sql.trim_start().starts_with("ALTER TABLE pot_records")
                && sql.contains("ADD COLUMN paramsDecoded INTEGER NOT NULL DEFAULT 0")
        }));
        // The backfill candidate index is idempotent (IF NOT EXISTS).
        assert!(OVERLAY_MIGRATIONS.iter().any(|sql| sql
            .trim_start()
            .starts_with("CREATE INDEX IF NOT EXISTS idx_pot_params_undecoded")));
    }

    #[test]
    fn proof_bundle_b64_migration_present_nullable_and_benign_class() {
        // bsv-low #289: the admission-time base64 column on proof_markers.
        // Additive ALTER, NULLABLE (pre-#289 rows fall back to the BLOB at
        // read time — never erased), benign on re-run.
        let m = OVERLAY_MIGRATIONS
            .iter()
            .find(|sql| {
                sql.trim_start().starts_with("ALTER TABLE proof_markers")
                    && sql.contains("ADD COLUMN bundleB64 TEXT")
            })
            .expect("missing proof_markers.bundleB64 migration");
        assert!(
            !m.to_uppercase().contains("NOT NULL"),
            "proof_markers.bundleB64 must stay nullable (NULL = pre-#289 row)"
        );
        assert!(
            migration_error_is_benign(m, "duplicate column name: bundleB64"),
            "bundleB64 re-run must be the benign class"
        );
    }

    #[test]
    fn result_markers_carry_migration_is_rerun_safe() {
        // The non-CREATE/ALTER migrations: the `*_markers` → `*_markers_v2`
        // data carries. Pin the two properties that make each safe under the
        // re-run-everything runner: OR IGNORE (PK dedups replays) and the
        // NULL-txid filter (v2's txid is NOT NULL).
        //
        // #327 S8 added the SECOND carry (collected_markers → _v2). The count
        // is asserted POSITIVELY and each carry is matched by name, so adding
        // a third without pinning it fails here loudly rather than slipping
        // through an over-broad filter (Rule 9).
        let carries: Vec<&&str> = OVERLAY_MIGRATIONS
            .iter()
            // #638's and #674's named backfills/stamps/seed are pinned separately; every other INSERT remains a carry.
            .filter(|sql| {
                sql.trim_start().to_uppercase().starts_with("INSERT")
                    && ![
                        crate::derived_hops::LINKS_BACKFILL,
                        crate::derived_hops::SEATS_BACKFILL,
                        crate::derived_hops::STATE_DONE,
                        // bsv-low #645: the count's stamped backfill, pinned in `d1_hot_bounds.rs`.
                        crate::ops::NETWORK_SEEN_COUNT_BACKFILL,
                        crate::derived_board::TOTAL_SEED,
                        crate::derived_board::WINS_BACKFILL,
                        crate::derived_board::STATE_DONE,
                        crate::derived_board::ERA_SEED,
                        // NS-COST-BAR-1: the counts' stamped backfills, pinned in `d1_hot_bounds.rs`.
                        crate::ops::UNPROVABLE_SET_BACKFILL,
                        crate::ops::UNPROVABLE_COUNT_BACKFILL,
                        crate::ops::RETIRED_SET_BACKFILL,
                        crate::ops::RETIRED_COUNT_BACKFILL,
                        crate::ops::UNSPENT_KIND_BACKFILL,
                        // bsv-low #1184 (OWED-1184-FOLD): the spender-bytes count's stamped backfill, pinned by
                        // `low-app-layer --test owed_1184_spender_bytes` (the count follows the store).
                        super::SPENDER_BYTES_COUNT_BACKFILL,
                    ]
                    .contains(sql)
            })
            .collect();
        assert_eq!(carries.len(), 2, "exactly two data-carry migrations");
        for (target, source) in [
            (
                "result_markers_v2",
                "FROM result_markers WHERE txid IS NOT NULL",
            ),
            (
                "collected_markers_v2",
                "FROM collected_markers WHERE txid IS NOT NULL",
            ),
        ] {
            let carry = carries
                .iter()
                .find(|sql| {
                    sql.trim_start()
                        .starts_with(&format!("INSERT OR IGNORE INTO {target}"))
                })
                .unwrap_or_else(|| panic!("no OR IGNORE carry into {target}"));
            assert!(carry.contains(source), "{target} carry source");
            assert!(carry.contains("outputIndex"), "{target} carry outputIndex");
        }
    }

    #[test]
    fn migrations_cover_all_tables() {
        let joined = OVERLAY_MIGRATIONS.join(" ");
        for table in &[
            "outputs",
            "transactions",
            "applied_transactions",
            "host_sync_state",
            "ship_records",
            "slap_records",
            "agent_records",
            "agent_capabilities",
            "dm_delegation_records",
            "uhrp_records",
            "low_records",
            "reveal_records",
            "pot_records",
            "pot_beefs",
            "collected_markers",
            "collected_markers_v2",
            "result_markers",
            "result_markers_v2",
            "proof_markers",
            "potparty_records",
            "potrefund_records",
            "handfile_batches",
            "handfile_rows",
        ] {
            assert!(
                joined.contains(table),
                "Missing migration for table: {table}"
            );
        }
    }

    #[test]
    fn migrations_cover_all_indexes() {
        let joined = OVERLAY_MIGRATIONS.join(" ");
        for index in &[
            "idx_outputs",
            "idx_applied",
            "idx_ship",
            "idx_slap",
            "idx_agent_identity",
            "idx_agent_certifier",
            "idx_agent_endpoint",
            "idx_agent_capability",
            "idx_dm_delegation_serial",
            "idx_dm_delegation_certifier",
            "idx_uhrp_url",
            "idx_uhrp_identity",
            "idx_reveal_game",
            "idx_reveal_game_seat",
            "idx_pot_spending",
            "idx_pot_spent_unconfirmed",
            "idx_pot_params_undecoded",
            "idx_result_markers_winner",
            "idx_result_markers_createdAt",
            "idx_result_markers_v2_winner",
            "idx_result_markers_v2_createdAt",
            "idx_proof_markers_game_winner",
            "idx_potparty_identity",
            "idx_potparty_pot",
            "idx_potparty_createdAt",
            "idx_potrefund_pot",
            "idx_potrefund_identity",
            // #291 hot-sort indexes
            "idx_low_type_created",
            "idx_potrefund_createdAt",
            "idx_result_markers_v2_winner_created",
            "idx_potparty_identity_created",
            "idx_outputs_topic_spent_score",
            "idx_transactions_proof_created",
        ] {
            assert!(joined.contains(index), "Missing index: {index}");
        }
    }

    #[test]
    fn query_builder_no_params() {
        let q = Query::new("SELECT * FROM outputs");
        assert!(q.params.is_empty());
    }

    #[test]
    fn query_builder_with_params() {
        let q = Query::new("SELECT * FROM outputs WHERE txid = ? AND outputIndex = ?")
            .bind("abc123")
            .bind(0u32);
        assert_eq!(q.params.len(), 2);
    }
}
