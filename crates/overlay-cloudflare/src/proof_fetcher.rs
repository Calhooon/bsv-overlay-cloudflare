//! `ChainProofFetcher` — the god-tier courier-ladder [`AncestorFetcher`] for
//! BEEF proof completion (#192/#193).
//!
//! Per-txid, first VERIFIED wins, FAIL-CLOSED. This is the proof source the
//! engine's `complete_missing_proofs` cron (P2) and the pot-store compaction
//! tick (P3) call to turn a proofless stored BEEF into a proven one.
//!
//! ## the invariant
//!
//! > A merkle BUMP is a FACT only once its computed root is verified against our
//! > PoW-anchored header source (chaintracks). No proof is ever accepted on a
//! > courier's word — ARC/Arcade/WoC/Bitails are all re-verified. Any hiccup
//! > (no tracker / compute error / tracker error / tracker `false`) is treated
//! > as UNMINED (`proof: None`, retry next tick), never a positive.
//!
//! ## courier ladder (per docs/BEEF-COMPACTION-DESIGN.md §"the god-tier fetcher")
//!
//! Order matters: WhatsOnChain 429s on the free tier, so it is BREAK-GLASS ONLY
//! (last resort) — it must never sit on the hot path.
//!
//! 1. **Arcade** (PRIMARY — LOW broadcasts via Arcade, so Arcade has our own
//!    txs' status + free BUMP): `GET /tx/{txid}` → if `txStatus == MINED` and a
//!    `merklePath` (a ready BRC-74 BUMP) is present.
//! 2. **Bitails** (SECONDARY): `GET /tx/{txid}/proof/tsc` (TSC JSON) + height
//!    from `GET /tx/{txid}` → [`tsc_json_to_bump_hex`].
//! 3. **WhatsOnChain** (BREAK-GLASS, LAST RESORT ONLY): `GET /tx/{txid}/proof/tsc`
//!    (TSC JSON) + height from `GET /tx/hash/{txid}`.
//!
//! ## wasm safety
//!
//! Every network call goes through `worker::Fetch` — no `reqwest` / `std::time`
//! / `tokio` — so this stays `wasm32-unknown-unknown`-clean. bsv-rs is used only
//! for the wasm-clean `transaction` surface.

mod diagnostics;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod fix834;
// bsv-low #868 (the COURIER-RUNG lens's M2): the PR's own pins, declared so they compile and run (they were not).
#[cfg(all(test, not(target_arch = "wasm32")))]
mod c868;
// The COURIER-RUNG lens's cases (lane COURIER-RUNG-LENS, taken as written; (d) re-aimed by the fold's L1 statement).
#[cfg(all(test, not(target_arch = "wasm32")))]
mod lens868;
// The lens fold's own pins (lane COURIER-RUNG-FOLD).
#[cfg(all(test, not(target_arch = "wasm32")))]
mod c868f;
use crate::courier_counters::{Counters as CourierCounters, Outcome as CourierOutcome, Attempt as CourierAttempt};
pub(crate) use diagnostics::{ProofProbe, PROOF_RUNGS};

use overlay_engine::beef_limits;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use async_trait::async_trait;
use bsv_rs::transaction::{Beef, ChainTracker, MerklePath, MerklePathLeaf, Transaction};
use overlay_engine::gasp::{AncestorFetcher, FetchedAncestor, GASPError};

/// WoC mainnet base URL (mainnet only).
pub const DEFAULT_WOC_BASE: &str = "https://api.whatsonchain.com/v1/bsv/main";

/// Bitails mainnet base URL.
pub const DEFAULT_BITAILS_BASE: &str = "https://api.bitails.io";

/// Default live Arcade V2 mainnet endpoint.
pub const DEFAULT_ARCADE_URL: &str = "https://arcade-v2-us-1.bsvblockchain.tech";
/// BananaBlocks (GorillaPool's independent explorer, JungleBus-backed with a
/// complete UTXO/spend index) — the spender-hint ladder's FIRST rung.
pub const DEFAULT_BANANABLOCKS_BASE: &str = "https://bananablocks.com/api/v1";

/// Per-tick fetch budget — bounds a single Worker invocation under the CF
/// subrequest cap. Each proofless candidate costs a handful of subrequests
/// (raw + ≤3 courier probes + a height lookup), so ~40 keeps a tick well under
/// the cap. The candidate query is `RANDOM()`-ordered upstream so a stuck head
/// never starves the queue.
pub const DEFAULT_FETCH_BUDGET: u32 = 40;

/// Candidate page for ONE pot-beef proof-completion pass (bsv-low#304 gate
/// M-2, re-derived per gate M-4). The page must be big enough that the
/// post-#304 re-verify BACKLOG (every pre-existing mined pot row re-entered
/// the candidate set when candidacy moved to the verified latch) drains in
/// HOURS, not weeks — while the backlog lasts, /tx-any's index leg defers
/// those rows to the external WoC-first leg, which must never become a warm
/// path (the 429 doctrine).
///
/// DRAIN MATH: the fast path costs ONE chaintracks service-binding read per
/// structurally-bumped candidate — no courier fetch, no byte rewrite, and
/// (M-4) the verified-latch writes are BATCHED (`mark_pot_beefs_proven`,
/// one D1 statement per 100 rows, not one per row). At 100 rows/tick × 96
/// ticks/day, a ~3,000-row backlog clears in ~30 ticks ≈ 7.5 h (vs the old
/// 20/tick: ≥150 ticks ≈ 1.6 days FLOOR, stretched to 1-2 weeks by RANDOM
/// sampling against still-unmined rows sharing the pool).
///
/// OP BUDGET (reads + writes + overhead, the conservative counting — gate
/// M-4 corrected the earlier ≈170 claim which omitted writes/migrations):
/// warm-isolate worst case ≈ 1 candidate scan + ≤100 chaintracks reads +
/// ≤1 batched latch write + ≤DEFAULT_FETCH_BUDGET(40) budgeted courier
/// candidates (each a fetch + verify) + ≤40 compact writes ≈ 182 ops; a
/// COLD isolate adds the one-time 92-statement migration pass ≈ 274. Both
/// sit under the paid 1,000-subrequest cap with the tick's other steps
/// (GASP 240 s bounded, crawl, janitor, #273 backstop ≤48 probes) sharing
/// the rest; unbatched, the same page would have cost ~100 extra writes.
/// One-shot post-deploy drains go faster via /admin/reverifyPotBeefs.
pub const POT_PROOF_PASS_LIMIT: u64 = 100;

/// Default / max candidate page for the operator-driven one-shot backlog
/// drain (`POST /admin/reverifyPotBeefs`). Its fetcher runs with budget 0
/// (chaintracks-only — never a courier fetch), so per gate M-4's
/// reads+writes+migration accounting: default 250 ≈ 1 scan + ≤250
/// chaintracks reads + ≤3 batched latch writes ≈ 254 ops warm (+92
/// migration statements on a cold isolate ≈ 346); cap 450 ≈ 456 warm /
/// ≈ 548 cold — both comfortably under the paid 1,000-subrequest wall
/// (the earlier 500/900 figures sat ~2× over it under this conservative
/// counting and were lowered).
pub const ADMIN_REVERIFY_DEFAULT_LIMIT: u64 = 250;
/// Hard cap for `/admin/reverifyPotBeefs?limit=` (see above).
pub const ADMIN_REVERIFY_MAX_LIMIT: u64 = 450;

/// Push-primary BACKSTOP age gate (bsv-low #228 / arcade#259): the poll
/// passes only touch rows OLDER than this — younger rows are expected to get
/// their proof via the Arcade MINED webhook (`/arc-ingest`), the PRIMARY
/// proof source.
///
/// ## why 30 minutes
///
/// The webhook's demonstrated push latency is ~150 ms post-MINED (#259 live
/// evidence, 2026-07-22), which is negligible — the governing timescale for
/// "the push has had its chance" is the BLOCK interval: BSV blocks are
/// Poisson with a 10-minute mean. N = 30 min = 3× the mean interval, so:
/// - P(tx still unmined at age N) = e⁻³ ≈ 5% → ≥95% of healthy txs mine AND
///   receive their pushed proof before ever becoming poll-eligible (polling
///   them earlier is pure wasted budget: unmined ⇒ no proof exists yet;
///   mined ⇒ the push already latched it and the candidate query skips it);
/// - as a safety multiple over the push latency itself it is ~12,000×, so a
///   merely-slow webhook can never lose its window to the poller;
/// - a LOST webhook (Arcade outage, dropped callback) is still recovered by
///   the backstop within N + one completion tick (~15 min) ≈ 45 min — the
///   same order as the pre-#228 all-polling latency for a typical mine.
///
/// The poll path is NEVER removed: an old-enough proofless row is always
/// polled, so total webhook loss degrades to today's behaviour (polling),
/// never to nothing — the fail-safe direction. Rows with unknown age
/// (pre-migration NULL stamps) are always eligible, same direction.
pub const PUSH_BACKSTOP_MIN_AGE_SECS: u64 = 30 * 60;

/// Explorer access is explicitly named by the deployment. Unknown names
/// enable nothing; credentials and an endpoint override do not enable a rung.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ProofSources(u8);

impl ProofSources {
    /// Parse a comma-separated `PROOF_SOURCES` list; an unknown name enables nothing.
    pub fn parse(value: &str) -> Self {
        let mut sources = Self::default();
        for name in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            sources.0 |= match name {
                "arcade" => 1,
                "bananablocks" => 2,
                "woc" => 4,
                "bitails" => 8,
                _ => {
                    tracing::warn!(source = name, "[proof] unknown PROOF_SOURCES entry skipped");
                    0
                }
            };
        }
        sources
    }
    /// The sources the Worker's `PROOF_SOURCES` names.
    pub fn from_env(env: &worker::Env) -> Self {
        Self::parse(
            &env.var("PROOF_SOURCES")
                .map(|v| v.to_string())
                .unwrap_or_default(),
        )
    }
    /// Whether `source` is enabled.
    pub fn enabled(self, source: &str) -> bool {
        self.0
            & match source {
                "arcade" => 1,
                "bananablocks" => 2,
                "woc" => 4,
                "bitails" => 8,
                _ => 0,
            }
            != 0
    }
    pub(crate) fn permits(self, source: &str) -> bool {
        let enabled = self.enabled(source);
        if !enabled {
            push_log(&format!("[proof] {source}: disabled source skipped"));
        }
        enabled
    }
    pub(crate) async fn bitails_presence_counted(
        self,
        txid: &str,
        counters: Option<&CourierCounters>,
    ) -> Option<NetworkPresence> {
        if !self.permits("bitails") {
            return None;
        }
        // bsv-low #834 (FIX-834-MERGE): its own rung, so the proof ladder's pruned-Bitails cap (keyed by rung) never
        // blinds a presence question the retire and rebroadcast verdicts read; the provider's budget, back-off and
        // cool-down are still the pass's one pacer.
        presence_counted(
            &format!("{DEFAULT_BITAILS_BASE}/tx/{txid}"),
            None,
            "bitails_presence",
            counters,
            bitails_presence_response,
        )
        .await
    }
    /// bsv-low #868: BananaBlocks' NATIVE `GET /api/v1/tx/{txid}`, a capable mempool source
    /// ([`bananablocks_presence_response`]), on its own rung (`bananablocks_presence`, the provider's pacer). Never
    /// its WoC-style mirror (`/bsv/main/tx/hash/{txid}`): that mined body carries no `confirmations`.
    pub(crate) async fn bananablocks_presence_counted(
        self,
        txid: &str,
        counters: Option<&CourierCounters>,
    ) -> Option<NetworkPresence> {
        if !self.permits("bananablocks") {
            return None;
        }
        presence_counted(
            &format!("{DEFAULT_BANANABLOCKS_BASE}/tx/{txid}"),
            None,
            "bananablocks_presence",
            counters,
            |status, body| bananablocks_presence_response(status, body, txid),
        )
        .await
    }
    /// bsv-low #868: THE MEMPOOL SOURCE BESIDE WoC's NODE in the host's two-source fold (`door_words::courier_presence`,
    /// whose first slot this answers; the fold itself is unchanged): Bitails first (a positive-only witness: its 200
    /// is presence, its 404 "could not look"), then, when Bitails holds no positive, BananaBlocks' native view, whose
    /// clean not-found is the slot's only ABSENCE. So an absence still needs two capable sources, WoC's node and
    /// BananaBlocks, each a clean 404; Bitails' 404 can no longer be one of them (probed 2026-10-24: it dropped a
    /// below-floor transaction WoC's node and BananaBlocks still held). Answers the source whose word it is.
    pub(crate) async fn mempool_witness_presence_counted(
        self,
        txid: &str,
        counters: Option<&CourierCounters>,
    ) -> (&'static str, Option<NetworkPresence>) {
        let bitails = self.bitails_presence_counted(txid, counters).await;
        if matches!(bitails, Some(NetworkPresence::Present { .. })) {
            return (crate::door_words::BITAILS_SOURCE, bitails);
        }
        (
            crate::door_words::BANANABLOCKS_SOURCE,
            self.bananablocks_presence_counted(txid, counters).await,
        )
    }
    pub(crate) async fn woc_presence(
        self,
        key: Option<&str>,
        txid: &str,
    ) -> Option<NetworkPresence> {
        self.woc_presence_counted(key, txid, None).await
    }
    pub(crate) async fn woc_presence_counted(
        self,
        key: Option<&str>,
        txid: &str,
        counters: Option<&CourierCounters>,
    ) -> Option<NetworkPresence> {
        if !self.permits("woc") {
            return None;
        }
        presence_counted(
            &format!("{DEFAULT_WOC_BASE}/tx/hash/{txid}"),
            key.map(|k| ("woc-api-key", k)),
            "woc_presence",
            counters,
            presence_response,
        )
        .await
    }
    pub(crate) async fn arcade_look(
        self,
        base: &str,
        txid: &str,
        evidence: Option<(String, String)>,
    ) -> ArcadeLook {
        self.arcade_look_counted(base, txid, evidence, None).await
    }
    /// bsv-low #834 (FIX-834-MERGE): Arcade's live look through the pass's pacer when one is given (a paced skip is a
    /// `Fault`: no word, the both-indexer bar decides, the fail-safe direction).
    pub(crate) async fn arcade_look_counted(
        self,
        base: &str,
        txid: &str,
        evidence: Option<(String, String)>,
        counters: Option<&CourierCounters>,
    ) -> ArcadeLook {
        if !self.permits("arcade") {
            return ArcadeLook::Fault;
        }
        arcade_look_counted(base, txid, evidence, counters).await
    }
}

#[derive(Clone)]
struct ProofMemo {
    outcome: Result<Option<String>, String>,
    exhaustive: bool,
}

/// `AncestorFetcher` backed by the configured courier ladder, with a
/// mandatory header verification before any BUMP is returned.
pub struct ChainProofFetcher {
    courier_counters: Option<CourierCounters>,
    proof_tallies: RefCell<BTreeMap<&'static str, RungTally>>,
    proof_fault_logged: RefCell<std::collections::HashSet<&'static str>>,
    proof_fault_store: Option<Rc<worker::D1Database>>,
    proof_memo: RefCell<HashMap<String, ProofMemo>>,
    ancestor_memo: RefCell<HashMap<String, Result<FetchedAncestor, GASPError>>>,
    /// The txids a rung of the proof ladder gave no word on this run (`ProofProbe::gave_no_word`).
    proof_no_word: RefCell<std::collections::HashSet<String>>,
    arcade_url: String,
    bananablocks_base: String,
    woc_base: String,
    bitails_base: String,
    woc_api_key: Option<String>,
    /// PoW-anchored header source. Without it, NO bump can ever be verified →
    /// every proof is `None` (fail-closed). Never accept a proof on a courier's
    /// word.
    tracker: Option<Rc<dyn ChainTracker>>,
    /// Per-tick fetch budget (remaining).
    budget: Cell<u32>,
    sync_budget: Cell<u32>,
    /// 2026-09-04: per-rung tallies this tick (`rung_stats`) — the lifetime
    /// `courier_<rung>_*_total` counters and the health surface's `couriers`
    /// view are built from these.
    rung_stats: RefCell<BTreeMap<&'static str, RungTally>>,
    /// Consecutive transport/5xx/429 faults per rung this tick; at
    /// [`RUNG_CIRCUIT_TRIP`] the rung is SKIPPED for the rest of the tick
    /// (counted, never silent) so a dead provider stops burning the budget
    /// and the healthy rungs' rate limits.
    rung_consecutive_faults: RefCell<BTreeMap<&'static str, u32>>,
    /// Owner ruling 2026-09-04 ("use all three, fallbacks being each other —
    /// they all rate-limit"): the per-outpoint ladder STARTS at a different
    /// rung each call and wraps, so no single provider carries every first
    /// call (BananaBlocks allows 60/min); the other two are its fallbacks.
    rung_rotation: Cell<usize>,
}

/// One courier rung's tally for the current tick.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RungTally {
    /// answered (2xx / a clean 404)
    pub ok: u32,
    /// transport / 5xx / 429 / a malformed body
    pub fault: u32,
    /// not called: the rung's circuit was open (or, bsv-low #834, the pass's pacer did not let the ask go)
    pub skipped: u32,
    /// bsv-low #834: answered "could not look" (pruned Bitails): neither ok nor a fault
    pub couldnotlook: u32,
}

/// Consecutive faults that open a rung's circuit for the rest of the tick.
pub const RUNG_CIRCUIT_TRIP: u32 = 3;

/// PURE: is a rung's circuit open after `consecutive` faults?
pub fn circuit_open(consecutive: u32) -> bool {
    consecutive >= RUNG_CIRCUIT_TRIP
}

/// The courier rungs, in the order the health surface lists them.
pub const COURIER_RUNGS: [&str; 8] = [
    "arcade",
    "bitails",
    "bananablocks",
    "woc",
    "bitails_tx",
    "woc_history",
    "bitails_history",
    "bananablocks_txo",
];

/// bsv-low #451 slice B (2026-09-17): the spend ladder's rung ORDER. The two providers that still serve per-output
/// spend data (BananaBlocks, WoC) rotate as each other's fallback (the 2026-09-04 ruling); Bitails' tx body is the
/// TERMINAL rung, asked only after both — pruned Bitails answers an unspent output with a fault (measured on beta:
/// 3,793 faults to 570 answers, 20,734 circuit skips), so as a START rung it burned a call on every unspent outpoint
/// in a third of the ticks, and as a third rung it was asked after two clean negatives had already decided. Indices
/// into `spender_hint_ladder`'s rung array: 0 = bananablocks, 1 = woc, 2 = bitails_tx.
pub fn spend_rung_order(start: usize) -> Vec<usize> {
    let mut order = rotate_order(2, start);
    order.push(2);
    order
}

/// PURE: the call order for `n` rungs when this call's rotation index is
/// `start` — every rung once, wrapping. `rotate_order(3, 4)` = `[1, 2, 0]`.
pub fn rotate_order(n: usize, start: usize) -> Vec<usize> {
    if n == 0 {
        return Vec::new();
    }
    (0..n).map(|i| (start + i) % n).collect()
}

impl ChainProofFetcher {
    /// Build a fetcher with every explorer disabled. `tracker` is the
    /// chaintracks header source used to verify every bump; `None` makes the
    /// fetcher a pure retry (no proof can ever be verified).
    pub fn new(tracker: Option<Rc<dyn ChainTracker>>) -> Self {
        Self {
            arcade_url: String::new(),
            bananablocks_base: String::new(),
            woc_base: String::new(),
            bitails_base: String::new(),
            woc_api_key: None,
            tracker,
            budget: Cell::new(DEFAULT_FETCH_BUDGET),
            sync_budget: Cell::new(DEFAULT_FETCH_BUDGET),
            proof_tallies: RefCell::default(),
            proof_fault_logged: RefCell::default(),
            proof_fault_store: None,
            courier_counters: None,
            proof_memo: RefCell::new(HashMap::new()),
            ancestor_memo: RefCell::new(HashMap::new()),
            proof_no_word: RefCell::default(),
            rung_stats: RefCell::new(BTreeMap::new()),
            rung_consecutive_faults: RefCell::new(BTreeMap::new()),
            rung_rotation: Cell::new(0),
        }
    }

    /// Enable the explorers `sources` names, each at its default endpoint.
    #[must_use]
    pub fn with_sources(mut self, sources: ProofSources) -> Self {
        self.arcade_url = if sources.enabled("arcade") {
            DEFAULT_ARCADE_URL.into()
        } else {
            String::new()
        };
        self.bananablocks_base = if sources.enabled("bananablocks") {
            DEFAULT_BANANABLOCKS_BASE.into()
        } else {
            String::new()
        };
        self.woc_base = if sources.enabled("woc") {
            DEFAULT_WOC_BASE.into()
        } else {
            String::new()
        };
        self.bitails_base = if sources.enabled("bitails") {
            DEFAULT_BITAILS_BASE.into()
        } else {
            String::new()
        };
        self
    }

    pub(crate) fn with_courier_counters(mut self, counters: CourierCounters) -> Self {
        self.courier_counters = Some(counters);
        self
    }

    pub(crate) fn with_proof_fault_store(mut self, db: Option<Rc<worker::D1Database>>) -> Self {
        self.proof_fault_store = db;
        self
    }

    fn source_enabled(&self, name: &'static str) -> bool {
        let base: &str = match name {
            "arcade" => &self.arcade_url,
            "woc" | "woc_history" => &self.woc_base,
            "bitails" | "bitails_tx" | "bitails_history" => &self.bitails_base,
            "bananablocks" | "bananablocks_txo" => &self.bananablocks_base,
            _ => "",
        };
        if base.is_empty() {
            self.rung_skipped(name);
            push_log(&format!("[proof] {name}: disabled source skipped"));
            false
        } else {
            true
        }
    }

    /// This tick's per-rung tallies (name → ok/fault/skipped).
    pub fn rung_stats(&self) -> BTreeMap<&'static str, RungTally> {
        self.rung_stats.borrow().clone()
    }

    fn rung_is_open(&self, name: &'static str) -> bool {
        circuit_open(
            *self
                .rung_consecutive_faults
                .borrow()
                .get(name)
                .unwrap_or(&0),
        )
    }

    fn rung_ok(&self, name: &'static str) {
        self.rung_stats.borrow_mut().entry(name).or_default().ok += 1;
        self.rung_consecutive_faults.borrow_mut().insert(name, 0);
    }

    fn rung_fault(&self, name: &'static str) {
        self.rung_stats.borrow_mut().entry(name).or_default().fault += 1;
        *self
            .rung_consecutive_faults
            .borrow_mut()
            .entry(name)
            .or_insert(0) += 1;
    }

    /// bsv-low #834: the rung answered a question it cannot answer (pruned Bitails): neither ok nor a fault, and the
    /// circuit's consecutive count is left where it was.
    fn rung_could_not_look(&self, name: &'static str) {
        self.rung_stats
            .borrow_mut()
            .entry(name)
            .or_default()
            .couldnotlook += 1;
    }

    fn rung_skipped(&self, name: &'static str) {
        self.rung_stats
            .borrow_mut()
            .entry(name)
            .or_default()
            .skipped += 1;
    }

    /// Override the Arcade endpoint (default `arcade-v2-us-1.bsvblockchain.tech`).
    #[must_use]
    pub fn with_arcade_url(mut self, url: impl Into<String>) -> Self {
        let url = url.into();
        if !self.arcade_url.is_empty() && !url.trim().is_empty() {
            self.arcade_url = url.trim_end_matches('/').to_string();
        }
        self
    }

    /// Attach a WoC api key (lifts the free-tier rate limit).
    #[must_use]
    pub fn with_woc_api_key(mut self, key: Option<String>) -> Self {
        self.woc_api_key = key.filter(|k| !k.is_empty());
        self
    }

    /// Override the per-tick fetch budget.
    #[must_use]
    pub fn with_budget(self, budget: u32) -> Self {
        self.budget.set(budget);
        self.sync_budget.set(budget);
        self
    }

    /// Run the courier ladder for `txid` and return the FIRST verified BUMP hex,
    /// or `None` if no courier yields a bump that verifies against chaintracks
    /// (unmined, or an unverifiable/forged proof — both fail-closed to `None`).
    /// The courier ladder. `Err` = a chaintracks READ FAULT while verifying a
    /// candidate bump (bsv-low#304 gate M-5 — one failing header read will
    /// fail for every rung, so it propagates immediately as retryable);
    /// courier fetch failures stay `Ok(None)`-shaped (honest unknown).
    pub(crate) async fn fetch_verified_proof(&self, txid: &str) -> Result<Option<String>, String> {
        self.memoized_proof(txid, true, true).await
    }

    /// bsv-low #451 slice B: the ladder with NO per-pass stop on Arcade's unmined word — every rung is asked. For
    /// the callers that ACT on this pass's `Ok(None)` (the reorg re-anchor demotes a refuted row it could not
    /// re-prove; the unmined-ancestry walk keeps walking an unproven ancestor): the delta-verify's LOW-A.
    pub(crate) async fn fetch_verified_proof_exhaustive(
        &self,
        txid: &str,
    ) -> Result<Option<String>, String> {
        self.memoized_proof(txid, false, true).await
    }

    /// [`Self::fetch_verified_proof_exhaustive`] for a caller whose answer on `Ok(None)` is FINAL: where no rung
    /// had a path and one of them gave no word (not reached, 429 or 5xx, an unreadable answer, a height our header
    /// source does not serve), that is an `Err`, to be asked again.
    pub(crate) async fn fetch_verified_proof_or_silence(
        &self,
        txid: &str,
    ) -> Result<Option<String>, String> {
        let path = self.fetch_verified_proof_exhaustive(txid).await?;
        let key = txid.to_ascii_lowercase();
        if path.is_none() && self.proof_no_word.borrow().contains(&key) {
            return Err("a provider of merkle paths did not answer for it".into());
        }
        Ok(path)
    }

    /// The memo belongs to this courier instance, shared by every path in
    /// one run. Mark an attempt before awaiting so cancellation cannot cause
    /// another request. A partial negative cannot become an exhaustive verdict.
    async fn memoized_proof(
        &self,
        txid: &str,
        arcade_stop: bool,
        charge: bool,
    ) -> Result<Option<String>, String> {
        let key = txid.to_ascii_lowercase();
        if let Some(memo) = self.proof_memo.borrow().get(&key) {
            if !arcade_stop && !memo.exhaustive && matches!(memo.outcome, Ok(None)) {
                return Err("prior proof search stopped on an unmined hint; exhaustive retry needs another run".into());
            }
            return memo.outcome.clone();
        }
        if charge {
            if let Some(Err(error)) = self.ancestor_memo.borrow().get(&key) {
                return Err(error.to_string());
            }
        }
        self.proof_memo.borrow_mut().insert(
            key.clone(),
            ProofMemo {
                outcome: Err("proof attempt pending or interrupted; retry next run".into()),
                exhaustive: true,
            },
        );
        let exhaustive = Cell::new(true);
        let outcome = if charge && self.budget.get() == 0 {
            push_log(&format!(
                "[proof] per-tick budget exhausted (skipping proof for {key}; retried next tick)"
            ));
            Ok(None)
        } else {
            if charge {
                self.budget.set(self.budget.get() - 1);
            }
            self.fetch_verified_proof_with(&key, arcade_stop, &exhaustive)
                .await
        };
        self.proof_memo.borrow_mut().insert(
            key,
            ProofMemo {
                outcome: outcome.clone(),
                exhaustive: exhaustive.get(),
            },
        );
        outcome
    }

    /// The ladder. `arcade_stop`: may a fresh "held unmined" word from Arcade end this pass without asking the
    /// couriers (the completion passes: yes; the acting callers above: no).
    async fn fetch_verified_proof_with(
        &self,
        txid: &str,
        arcade_stop: bool,
        exhaustive: &Cell<bool>,
    ) -> Result<Option<String>, String> {
        let mut unmined_word = false;
        for rung in PROOF_RUNGS {
            let mut probe = ProofProbe::new(rung);
            probe.counters = self.courier_counters.clone();
            // bsv-low #834: once Arcade has said the subject is held unmined, pruned Bitails cannot look at it (it
            // does not see the mempool): skipped BY CONSTRUCTION, counted `skipped`; WoC's node still asks.
            if rung == "bitails" && unmined_word && !self.bitails_base.is_empty() {
                probe.parse_result = diagnostics::SKIPPED_UNMINED_RESULT;
                if let Some(c) = &self.courier_counters {
                    c.note_skip(rung);
                }
                self.note_proof_probe(&probe).await;
                continue;
            }
            self.diagnose_rung_into(&mut probe, txid).await;
            unmined_word |= probe.unmined;
            if probe.gave_no_word() {
                self.proof_no_word.borrow_mut().insert(txid.to_string());
            }
            self.note_proof_probe(&probe).await;
            if let Some(RungStep::Abort(error)) = &probe.step {
                return Err(error.clone());
            }
            if let Some(bump) = probe.bump {
                return Ok(Some(bump));
            }
            if arcade_stop && probe.unmined {
                exhaustive.set(false);
                return Ok(None);
            }
        }
        Ok(None)
    }

    /// Content-addressed raw bytes. Absence is definitive only when all three
    /// enabled providers answer 404 or a recognized not-found body. It counts
    /// one run of absence beside the advertising peer's word and never
    /// strikes a root by itself (engine 0.1.15, #56): a rung fetches, it
    /// never decides. With no rung configured every source is skipped and
    /// the answer is `NodeNotFound`, after which the walk asks the peer.
    pub(crate) async fn fetch_raw_hex(&self, txid: &str) -> Result<String, GASPError> {
        let bitails = format!("{}/download/tx/{}/hex", self.bitails_base, txid);
        let woc = format!("{}/tx/{}/hex", self.woc_base, txid);
        let banana = bananablocks_tx_hex_url(&self.bananablocks_base, txid);
        let hdr = self.woc_api_key.as_deref().map(|k| ("woc-api-key", k));
        let mut all_absent = true;
        for (source, url, header) in [
            ("bitails", bitails, None),
            ("woc", woc, hdr),
            ("bananablocks", banana, None),
        ] {
            match self
                .raw_hex_content_addressed(source, txid, &url, header)
                .await
            {
                Ok(Some(raw)) => return Ok(raw),
                Ok(None) => {}
                Err(()) => all_absent = false,
            }
            if overlay_engine::meter::root_exhausted() {
                return Err(GASPError::CourierBudget);
            }
        }
        if all_absent {
            Err(GASPError::DefinitiveNotFound(txid.into()))
        } else {
            Err(GASPError::NodeNotFound(format!(
                "no raw tx for {txid} (bitails + woc + bananablocks exhausted)"
            )))
        }
    }

    async fn raw_hex_content_addressed(
        &self,
        source: &'static str,
        txid: &str,
        url: &str,
        header: Option<(&str, &str)>,
    ) -> Result<Option<String>, ()> {
        if !self.source_enabled(source) {
            return Err(());
        }
        let (response, mut observation) =
            http_get_counted(url, header, self.courier_counters.as_ref(), source).await;
        let (status, body) = match response {
            Ok(response) => response,
            Err(_) => {
                CourierAttempt::set(&mut observation, CourierOutcome::Fault);
                return Err(());
            }
        };
        if raw_not_found(status, &body) {
            CourierAttempt::set(&mut observation, CourierOutcome::NotFound);
            return Ok(None);
        }
        if !(200..300).contains(&status) {
            CourierAttempt::set(&mut observation, CourierOutcome::Fault);
            return Err(());
        }
        let raw = body.trim().to_string();
        let valid = Transaction::from_hex(&raw).is_ok_and(|tx| tx.id().eq_ignore_ascii_case(txid));
        CourierAttempt::set(
            &mut observation,
            if valid {
                CourierOutcome::Ok
            } else {
                CourierOutcome::Shape
            },
        );
        if valid {
            Ok(Some(raw))
        } else {
            Err(())
        }
    }
}

/// Recognize explicit absence, never provider faults or arbitrary error text.
fn raw_not_found(status: u16, body: &str) -> bool {
    if status == 404 {
        return true;
    }
    if !(200..300).contains(&status) && status != 400 {
        return false;
    }
    let normalized = body.trim().to_ascii_lowercase();
    let value = serde_json::from_str::<serde_json::Value>(&normalized).ok();
    let message = value
        .as_ref()
        .and_then(|v| {
            v.as_str()
                .or_else(|| v.get("error").and_then(serde_json::Value::as_str))
                .or_else(|| v.get("message").and_then(serde_json::Value::as_str))
        })
        .unwrap_or(&normalized);
    matches!(
        message,
        "not found"
            | "transaction not found"
            | "tx not found"
            | "no such mempool or blockchain transaction"
    )
}

impl ChainProofFetcher {
    /// The spender HINT for an outpoint — a three-rung provider LADDER in the
    /// house order (owner, 2026-08-18: "should include bitails and
    /// bananablocks"; WoC demoted to break-glass LAST):
    ///
    ///   1. BananaBlocks `GET {base}/txo/{txid}/{vout}/spend` — GorillaPool's
    ///      explorer (same family as the proof ladder's Arcade rung), a
    ///      complete UTXO/spend index. Live-verified 2026-08-18 on the
    ///      fixture: `{"spent":true,"spentTxid":"3ddda993…"}`.
    ///   2. Bitails `GET {base}/tx/{txid}/output/{vout}/spent` — the house's
    ///      second provider. Its outpoint endpoint 500s today (probed
    ///      2026-08-18; matches low-app-layer's standing comment) — a 5xx is
    ///      a FAULT that falls through, so the rung self-heals into service
    ///      the day Bitails fixes it, and schema drift on a healthy answer
    ///      self-announces as a fault (never a silent "no hint").
    ///   3. WhatsOnChain `GET {base}/tx/{txid}/{vout}/spent` — break-glass,
    ///      the same route the app-layer's proven `/spent-any` uses.
    ///
    /// Precedence mirrors the #93/#94 reveal-scan doctrine: a FOUND spender
    /// short-circuits (it is proof-gated downstream, so one provider's word
    /// is enough to TRY); "no hint" requires walking every healthy rung; a
    /// rung's fault falls through, and if NO rung yields a hint while ANY
    /// rung faulted the whole resolve is a FAULT (the caller counts it —
    /// "couldn't ask" must never read as "nobody spent it"). SERVER-side per
    /// the no-client-indexer rule. Each rung draws one unit from the per-tick
    /// budget BEFORE its HTTP; an exhausted budget is a fault, and with the
    /// ladder running in phase 2 it can only spend what the primary chase
    /// left. Steady-state volume is ~zero (hints fire only for rows stuck
    /// unconfirmed, ≤ DISPLACE_CAP_PER_TICK per tick).
    async fn spender_hint_ladder(&self, txid: &str, vout: u32) -> Result<Option<String>, String> {
        let hdr_none: Option<(&str, &str)> = None;
        let woc_hdr = self.woc_api_key.as_deref().map(|k| ("woc-api-key", k));
        // Owner ruling 2026-09-04: ALL THREE providers, each the others'
        // fallback, because every one of them rate-limits — so the ladder
        // starts at a different rung each call (`rotate_order`) and wraps.
        //   bananablocks  `GET /txo/{txid}/{vout}/spend`   {spent, spentTxid}     60 req/min
        //   woc           `GET /tx/{txid}/{vout}/spent`    {txid, status}         3 req/s free (api key lifts it)
        //   bitails_tx    `GET /tx/{txid}`                 outputs[vout].{spent, spentIn}
        //                 — Bitails runs in PRUNED mode and retired its
        //                 per-output endpoint (`/output/{vout}/spent` answers
        //                 500 on every outpoint); the tx body still names a
        //                 spender for a SPENT output, and reports an unspent
        //                 output as `spent: ""` — which parses as "could not
        //                 look" (a fault), never as "unspent".
        #[allow(clippy::type_complexity)]
        // a local courier-rung tuple; an alias would only relocate the shape
        let rungs: [(
            &'static str,
            String,
            Option<(&str, &str)>,
            Box<dyn Fn(u16, &str) -> Result<Option<String>, String>>,
        ); 3] = [
            (
                "bananablocks",
                bananablocks_spend_url(&self.bananablocks_base, txid, vout),
                hdr_none,
                Box::new(move |st, body| parse_bananablocks_spend_body(st, body, txid)),
            ),
            (
                "woc",
                woc_spent_url(&self.woc_base, txid, vout),
                woc_hdr,
                Box::new(move |st, body| parse_woc_spend_body(st, body, txid)),
            ),
            (
                "bitails_tx",
                bitails_tx_url(&self.bitails_base, txid),
                hdr_none,
                Box::new(move |st, body| parse_bitails_tx_spend_body(st, body, txid, vout)),
            ),
        ];
        let start = self.rung_rotation.get();
        self.rung_rotation.set(start.wrapping_add(1));
        let mut faults: Vec<String> = Vec::new();
        let mut clean_negatives = 0usize;
        for i in spend_rung_order(start) {
            // bsv-low #451 slice B: MIN_CLEAN_NEGATIVES clean negatives ARE the verdict (`ladder_verdict`) — a further
            // rung can only add a correlated negative, and on this ladder the further rung is pruned Bitails.
            if clean_negatives >= MIN_CLEAN_NEGATIVES {
                break;
            }
            let (name, url, hdr, parse) = &rungs[i];
            match self
                .call_rung(name, url, *hdr, |st, body| parse(st, body))
                .await
            {
                RungCall::Answer(Some(spender)) => return Ok(Some(spender)),
                RungCall::Answer(None) => clean_negatives += 1,
                RungCall::Fault(e) => faults.push(e),
                RungCall::BudgetExhausted(e) => {
                    faults.push(e);
                    break;
                }
            }
        }
        ladder_verdict(clean_negatives, faults)
    }

    /// 2026-09-04: an OUTPUT'S LOCKING SCRIPT by outpoint from BananaBlocks
    /// (`GET /txo/{txid}/{vout}` → `script_pubkey` hex) — the scripthash
    /// rung's script source when the pot store holds no BEEF for the row.
    async fn output_script_from_courier(
        &self,
        txid: &str,
        vout: u32,
    ) -> Result<Option<Vec<u8>>, String> {
        let url = format!("{}/txo/{txid}/{vout}", self.bananablocks_base);
        match self
            .call_rung("bananablocks_txo", &url, None, |st, body| {
                parse_bananablocks_txo_script(st, body)
            })
            .await
        {
            RungCall::Answer(script) => Ok(script),
            RungCall::Fault(e) | RungCall::BudgetExhausted(e) => Err(e),
        }
    }

    /// 2026-09-04 — the SCRIPTHASH-HISTORY ladder (`resolve_spender_by_script`):
    /// WoC `/script/{h}/history` first, Bitails `/scripthash/{h}/history`
    /// second (both proven live on a mined pot the day Bitails retired its
    /// per-output endpoint). The first rung that ANSWERS decides: its
    /// history minus the funding txid, newest first, at most
    /// [`SCRIPT_HISTORY_MAX_CANDIDATES`]; an empty answer is a real "no other
    /// tx" (no fall-through — a second index would only add a correlated
    /// negative). Every rung faulting is `Err`.
    async fn scripthash_history_ladder(
        &self,
        scripthash_le_hex: &str,
        funding_txid: &str,
    ) -> Result<Vec<String>, String> {
        let hdr_none: Option<(&str, &str)> = None;
        let woc_hdr = self.woc_api_key.as_deref().map(|k| ("woc-api-key", k));
        let mut faults: Vec<String> = Vec::new();
        for (name, url, hdr, parse) in [
            (
                "woc_history",
                woc_script_history_url(&self.woc_base, scripthash_le_hex),
                woc_hdr,
                parse_woc_script_history
                    as fn(u16, &str, &str) -> Result<Option<Vec<String>>, String>,
            ),
            (
                "bitails_history",
                bitails_script_history_url(&self.bitails_base, scripthash_le_hex),
                hdr_none,
                parse_bitails_script_history
                    as fn(u16, &str, &str) -> Result<Option<Vec<String>>, String>,
            ),
        ] {
            match self
                .call_rung(name, &url, hdr, |status, body| {
                    parse(status, body, funding_txid)
                })
                .await
            {
                RungCall::Answer(Some(candidates)) => return Ok(candidates),
                RungCall::Answer(None) => return Ok(Vec::new()),
                RungCall::Fault(e) => faults.push(e),
                RungCall::BudgetExhausted(e) => {
                    faults.push(e);
                    break;
                }
            }
        }
        Err(format!(
            "no history rung answered and {} faulted ({})",
            faults.len(),
            faults.join("; ")
        ))
    }

    /// One courier call with the per-tick budget, the circuit breaker and
    /// the tallies applied. `parse` turns (status, body) into the rung's
    /// answer (`Ok(None)` = a clean negative).
    async fn call_rung<T>(
        &self,
        name: &'static str,
        url: &str,
        hdr: Option<(&str, &str)>,
        parse: impl Fn(u16, &str) -> Result<Option<T>, String>,
    ) -> RungCall<T> {
        if self.rung_is_open(name) {
            self.rung_skipped(name);
            if let Some(c) = &self.courier_counters {
                c.note_skip(name);
            }
            return RungCall::Fault(format!(
                "{name}: circuit open ({RUNG_CIRCUIT_TRIP} consecutive faults this tick)"
            ));
        }
        let remaining = self.budget.get();
        if remaining == 0 {
            return RungCall::BudgetExhausted(format!("{name}: per-tick fetch budget exhausted"));
        }
        if !self.source_enabled(name) {
            return RungCall::Fault(format!("{name}: disabled source skipped"));
        }
        self.budget.set(remaining - 1);
        let (response, mut observation) =
            http_get_counted(url, hdr, self.courier_counters.as_ref(), name).await;
        match response {
            // bsv-low #834: the pass's pacer did not let the ask go: no subrequest, so no fault, no circuit step and
            // no unit of this fetcher's budget; the ladder's next rung takes the ask.
            Err(e) if is_paced_skip(&e) => {
                self.budget.set(self.budget.get() + 1);
                self.rung_skipped(name);
                RungCall::Fault(format!("{name}: {e}"))
            }
            Err(e) => {
                CourierAttempt::set(&mut observation, CourierOutcome::Fault);
                self.rung_fault(name);
                RungCall::Fault(format!("{name}: {e}"))
            }
            Ok((status, body)) => {
                let answer = parse(status, &body);
                // bsv-low #834: pruned Bitails cannot answer a per-output spend question it keeps no data for (its
                // `spent: ""`) nor any question about a tx it 404s (an unmined one: it does not see the mempool).
                // That is "could not look": not a fault, not a clean negative, no circuit step, counted apart.
                if bitails_could_not_look(name, status, &answer) {
                    CourierAttempt::set(&mut observation, CourierOutcome::CouldNotLook);
                    self.rung_could_not_look(name);
                    if let Some(c) = &self.courier_counters {
                        c.could_not_look(name);
                    }
                    return RungCall::Fault(format!("{name}: could not look ({})", match &answer {
                        Err(e) => e.as_str(),
                        Ok(_) => "HTTP 404: pruned Bitails does not hold the tx",
                    }));
                }
                let outcome = CourierOutcome::response(
                    status,
                    answer.is_ok(),
                    answer.as_ref().is_ok_and(Option::is_some),
                );
                CourierAttempt::set(&mut observation, outcome);
                match answer {
                    Ok(answer) => {
                        self.rung_ok(name);
                        RungCall::Answer(answer)
                    }
                    Err(e) => {
                        self.rung_fault(name);
                        RungCall::Fault(format!("{name}: {e}"))
                    }
                }
            }
        }
    }
}

/// PURE (bsv-low #834): is this Bitails spend answer "could not look"? The pruned node's `spent: ""` for an output
/// it keeps no spend data for, and its 404 for a tx it does not hold (an unmined one). Only the per-output spend
/// rung (`bitails_tx`); the history rung's answers are its own.
pub(crate) fn bitails_could_not_look<T>(rung: &str, status: u16, answer: &Result<Option<T>, String>) -> bool {
    rung == "bitails_tx"
        && match answer {
            Err(e) => e == BITAILS_PRUNED_NO_SPEND,
            Ok(None) => matches!(status, 404 | 410),
            Ok(Some(_)) => false,
        }
}

/// A clean "no spender" needs this many INDEPENDENT indexes to say so — the
/// same bar as the app-layer's `/spent-any` negative (one provider's "unspent"
/// can be a stale index). With the bar met, a further rung's fault (or an
/// open circuit) no longer downgrades the answer: the providers are each
/// other's fallbacks, not a unanimity vote (owner ruling 2026-09-04; the
/// first tick on the new ladder counted 16 candidates two providers had
/// cleanly called unspent as faults because a third rung was skipped).
pub const MIN_CLEAN_NEGATIVES: usize = 2;

/// PURE: the per-outpoint ladder's verdict when no rung named a spender.
pub fn ladder_verdict(
    clean_negatives: usize,
    faults: Vec<String>,
) -> Result<Option<String>, String> {
    if faults.is_empty() || clean_negatives >= MIN_CLEAN_NEGATIVES {
        Ok(None)
    } else {
        Err(format!(
            "no rung yielded a hint, {clean_negatives} clean negative(s) (need {MIN_CLEAN_NEGATIVES}) and {} faulted ({})",
            faults.len(),
            faults.join("; ")
        ))
    }
}

/// The outcome of one courier rung call.
enum RungCall<T> {
    /// The rung answered (`None` = a clean negative).
    Answer(Option<T>),
    /// Transport / 5xx / 429 / malformed body / circuit open — counted, and
    /// the ladder moves on.
    Fault(String),
    /// The per-tick budget is gone — the ladder stops.
    BudgetExhausted(String),
}

#[async_trait(?Send)]
impl AncestorFetcher for ChainProofFetcher {
    fn begin_sync(&self) {
        self.proof_memo.borrow_mut().clear();
        self.ancestor_memo.borrow_mut().clear();
        self.proof_no_word.borrow_mut().clear();
        self.proof_fault_logged.borrow_mut().clear();
        self.budget.set(self.sync_budget.get());
    }

    async fn resolve_spender(&self, txid: &str, vout: u32) -> Result<Option<String>, String> {
        self.spender_hint_ladder(txid, vout).await
    }

    async fn resolve_spender_by_script(
        &self,
        scripthash_le_hex: &str,
        funding_txid: &str,
    ) -> Result<Vec<String>, String> {
        self.scripthash_history_ladder(scripthash_le_hex, funding_txid)
            .await
    }

    async fn output_script_hint(&self, txid: &str, vout: u32) -> Result<Option<Vec<u8>>, String> {
        self.output_script_from_courier(txid, vout).await
    }

    async fn spender_binding_raw(
        &self,
        spender: &str,
        txid: &str,
        vout: u32,
    ) -> Result<Option<String>, String> {
        // BUDGETED (one unit covers the ladder's up-to-two provider hits, the
        // same coarse accounting as `fetch_ancestor`); exhausted ⇒ `Err`, a
        // counted local refusal — this preserves the pinned budget-0 ⇒
        // no-courier-traffic property for every caller of this fetcher.
        let remaining = self.budget.get();
        if remaining == 0 {
            return Err("per-tick fetch budget exhausted (binding raw skipped)".into());
        }
        self.budget.set(remaining - 1);
        // CONTENT-ADDRESSED raw (fetch_raw_hex accepts bytes only if they hash
        // to `spender`), then the pure input walk: the hint becomes a fact
        // only if one of the spender's inputs consumes exactly `txid:vout`.
        let raw = self
            .fetch_raw_hex(spender)
            .await
            .map_err(|e| format!("spender raw: {e}"))?;
        let raw = raw.trim().to_string();
        Ok(tx_consumes_outpoint(&raw, txid, vout)?.then_some(raw))
    }

    async fn fetch_ancestor(&self, txid: &str) -> Result<FetchedAncestor, GASPError> {
        let key = txid.to_ascii_lowercase();
        if let Some(answer) = self.ancestor_memo.borrow().get(&key) {
            return answer.clone();
        }
        if self
            .proof_memo
            .borrow()
            .get(&key)
            .is_some_and(|m| !matches!(m.outcome, Ok(Some(_))))
        {
            return Err(GASPError::RemoteError(
                "transaction already attempted without a proof; retry next run".into(),
            ));
        }
        self.ancestor_memo.borrow_mut().insert(
            key.clone(),
            Err(GASPError::RemoteError(
                "ancestor attempt pending or interrupted; retry next run".into(),
            )),
        );
        let result = async {
            if self.budget.get() == 0 {
                if !self.proof_memo.borrow().contains_key(&key) {
                    push_log(&format!("[proof] per-tick budget exhausted (skipping proof for {key}; retried next tick)"));
                    self.proof_memo.borrow_mut().insert(
                        key.clone(),
                        ProofMemo {
                            outcome: Ok(None),
                            exhaustive: true,
                        },
                    );
                }
                return Err(GASPError::RemoteError(
                    "proof-fetch per-tick budget exhausted".into(),
                ));
            }
            self.budget.set(self.budget.get() - 1);
            let raw_tx = self.fetch_raw_hex(&key).await?;
            let recomputed = Transaction::from_hex(raw_tx.trim())
                .map_err(|e| GASPError::Other(format!("parse raw {key}: {e}")))?
                .id();
            if !recomputed.eq_ignore_ascii_case(&key) {
                return Err(GASPError::Other(format!(
                    "content-address mismatch: raw hashes to {recomputed}, requested {key}"
                )));
            }
            let proof = self.memoized_proof(&key, true, false).await.unwrap_or(None);
            Ok(FetchedAncestor { raw_tx, proof })
        }
        .await;
        if let Err(error) = &result {
            self.proof_memo
                .borrow_mut()
                .entry(key.clone())
                .or_insert_with(|| ProofMemo {
                    outcome: Err(error.to_string()),
                    exhaustive: true,
                });
        }
        self.ancestor_memo.borrow_mut().insert(key, result.clone());
        result
    }

    /// PROOF-ONLY completion path (#192/#193 FIX 2): run the courier ladder +
    /// chaintracks verify with NO raw-tx fetch — the completion passes already
    /// hold the raw in the stored BEEF, so a raw fetch there is a redundant
    /// round-trip (and a free-tier WoC raw fetch 429s). Budget-bounded exactly
    /// like [`Self::fetch_ancestor`]. Fail-closed: budget-exhausted / unmined /
    /// unverifiable → `None`.
    async fn verified_proof_for(&self, txid: &str) -> Option<String> {
        self.verified_proof_for_detailed(txid).await.unwrap_or(None)
    }

    fn budget_remaining(&self) -> Option<u32> {
        Some(self.budget.get())
    }

    async fn verified_proof_for_detailed(&self, txid: &str) -> Result<Option<String>, String> {
        self.fetch_verified_proof(txid).await
    }

    async fn verified_proof_for_exhaustive(&self, txid: &str) -> Result<Option<String>, String> {
        self.fetch_verified_proof_exhaustive(txid).await
    }

    /// Re-verify a STORED bump against chaintracks (the header source is the
    /// only arbiter of a merkle root). Used by proof completion to refuse
    /// trusting an admit-time structural bump that was never SPV-verified or is
    /// forged. Fail-closed via `verify_bump`.
    async fn verify_proof(&self, txid: &str, bump_hex: &str) -> bool {
        verify_bump(self.tracker.as_deref(), bump_hex, txid).await
    }
}

// ============================================================================
// Pure helpers (unit-tested)
// ============================================================================

/// Verify a BUMP hex against the chaintracks header source: compute the merkle
/// root from `txid`'s leaf and ask the tracker whether it is the root at the
/// bump's height. FAIL-CLOSED — any of {no tracker, malformed bump, compute
/// error, tracker error, tracker `false`} → `false`. Mirrors the proven
/// `overlay-discovery::pot::lookup_service::bump_verifies` pattern.
pub(crate) async fn verify_bump(
    tracker: Option<&dyn ChainTracker>,
    bump_hex: &str,
    txid: &str,
) -> bool {
    verify_bump_detailed(tracker, bump_hex, txid)
        .await
        .unwrap_or(false)
}

/// [`verify_bump`] with the chaintracks READ FAULT kept distinguishable
/// (bsv-low#304 gate M-5): `Err` = the header-source read itself failed
/// (transport / a starved subrequest at the tick's wall) — retryable and NOT
/// a chain verdict; `Ok(false)` = a definitive local/chain "no" (no tracker
/// configured, malformed bump, root mismatch). Collapsing the two made a
/// subrequest-wall starvation of the money-relevant spend-confirmation
/// chaser silent. Same fail-closed net: every non-`Ok(true)` refuses.
pub(crate) async fn verify_bump_detailed(
    tracker: Option<&dyn ChainTracker>,
    bump_hex: &str,
    txid: &str,
) -> Result<bool, String> {
    match verify_bump_outcome(tracker, bump_hex, txid).await {
        BumpVerdict::Valid => {
            crate::tracker_events::note(
                txid,
                "proof",
                Some(serde_json::json!({"merklePath":bump_hex})),
            );
            Ok(true)
        }
        BumpVerdict::Invalid => Ok(false),
        // unchanged: to every existing caller an absent header is a READ
        // FAULT (retried, never a refutation); only the ladder's rung fold
        // (`rung_step`) treats it as that rung's miss
        BumpVerdict::NoHeader { message, .. } => Err(message),
        BumpVerdict::Fault(e) => Err(e),
    }
}

/// bsv-low M19B-G1 round 2 (review MED-3): what the header source said about
/// ONE candidate bump, with the absent header kept apart from a transport
/// fault. The ladder's rung fold ([`rung_step`]) is the one reader that
/// treats `NoHeader` as a miss rather than a fault.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BumpVerdict {
    /// The bump's root is the header's root at its height.
    Valid,
    /// A definitive local/chain "no": no header source, a malformed bump, a
    /// root that is not the one at that height.
    Invalid,
    /// Chaintracks answered 404 for the bump's height (`BlockNotFound`): it
    /// holds no block there (a lag, or a courier anchored to a block off our
    /// chain). Nothing is proven, nothing is refuted.
    NoHeader { height: u32, message: String },
    /// The header source could not be READ (transport, a starved subrequest,
    /// a malformed frame): retryable, not a verdict.
    Fault(String),
}

pub(crate) async fn verify_bump_outcome(
    tracker: Option<&dyn ChainTracker>,
    bump_hex: &str,
    txid: &str,
) -> BumpVerdict {
    let Some(tracker) = tracker else {
        return BumpVerdict::Invalid; // No header source → nothing is a proven fact.
    };
    let bump =
        match beef_limits::merkle_path_from_hex(bump_hex, beef_limits::COURIER_PROOF_MAX_BYTES) {
            Ok(b) => b,
            Err(_) => return BumpVerdict::Invalid,
        };
    let root = match bump.compute_root(Some(txid)) {
        Ok(r) => r,
        Err(_) => return BumpVerdict::Invalid,
    };
    let height = bump.block_height;
    match tracker.is_valid_root_for_height(&root, height).await {
        Ok(true) => BumpVerdict::Valid,
        Ok(false) => BumpVerdict::Invalid,
        Err(e) => {
            let message = format!("chaintracks read failed for {txid}@{height}: {e}");
            match e {
                bsv_rs::transaction::ChainTrackerError::BlockNotFound(h) => {
                    BumpVerdict::NoHeader { height: h, message }
                }
                _ => BumpVerdict::Fault(message),
            }
        }
    }
}

/// PURE: one ladder rung's step from its candidate's verdict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RungStep {
    /// The candidate verifies: the ladder answers it.
    Accept,
    /// This rung's candidate does not verify here (refuted, or anchored at a
    /// height our header source does not serve): the next rung is asked.
    NextRung(String),
    /// The header source could not be read: the ladder aborts with the
    /// fault (every rung would fail the same read).
    Abort(String),
}

pub(crate) fn rung_step(verdict: &BumpVerdict) -> RungStep {
    match verdict {
        BumpVerdict::Valid => RungStep::Accept,
        BumpVerdict::Invalid => RungStep::NextRung("failed chaintracks verify".to_string()),
        BumpVerdict::NoHeader { height, .. } => {
            RungStep::NextRung(format!("no header at {height} on our header source"))
        }
        BumpVerdict::Fault(e) => RungStep::Abort(e.clone()),
    }
}

/// Extract a ready BUMP hex from an Arcade `GET /tx/{txid}` status body: present
/// only when `txStatus` is MINED/IMMUTABLE **and** a non-empty `merklePath`
/// (a BRC-74 BUMP hex) is carried. Anything else (SEEN, no merklePath, parse
/// failure) → `None` (treated as unmined by the ladder).
///
/// #214 — **Arcade REJECTED is never authoritative uncorroborated**: its stale
/// validator view has reported REJECTED for txs already MINED (sticky ≥28 min,
/// still REJECTED at 3 confs). Load-bearing consequences here:
/// 1. a REJECTED status maps to `None` = "no proof from THIS courier", never a
///    terminal verdict — the ladder falls through to Bitails/WoC, which is the
///    ONLY way a false-REJECTED tx's proof completes, because
/// 2. Arcade's MINED callback (/arc-ingest) will never fire for a txid its
///    view holds at REJECTED. Do not add any rule that skips/abandons proof
///    completion on an Arcade REJECTED status.
fn parse_arcade_merklepath(body: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(body).ok()?;
    let status = v.get("txStatus").and_then(|s| s.as_str()).unwrap_or("");
    // P0-2d (bsv-stack-lean #52): the one verdict function, any letter case;
    // bsv-low #619 (L3): read as the tracker's hint, classed by the host
    if crate::door_words::proof_class(crate::door_words::arcade_hint(status, "", 0).as_ref())
        != crate::door_words::ProofClass::Mined
    {
        return None;
    }
    let mp = v.get("merklePath").and_then(|m| m.as_str())?;
    let mp = mp.trim();
    if mp.is_empty() {
        return None;
    }
    Some(mp.to_string())
}

/// bsv-low #451 slice B: what Arcade's `GET /tx/{txid}` says about a tx's PROOF.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArcadeProofLook {
    /// MINED / IMMUTABLE with a `merklePath`: the BUMP hex (the caller judges it against chaintracks).
    Mined(String),
    /// Arcade holds the tx on the network unmined (`SEEN_ON_NETWORK` / `SEEN_MULTIPLE_NODES`, the tracker's `Seen`
    /// hint, `door_words::arcade_hint`) and said so within [`ARCADE_WORD_FRESH_MS`]: no proof exists anywhere yet. Carries the
    /// status for the log line.
    KnownUnmined(String),
    /// Everything else — the ladder goes on to the couriers (the gate's HIGH-1 / HIGH-2, 2026-09-17): Arcade does
    /// not know it (404), faulted, a TERMINAL status (REJECTED / DOUBLE_SPEND_ATTEMPTED: one broadcaster's refusal is
    /// never the network's verdict), the ORPHAN view (`SEEN_IN_ORPHAN_MEMPOOL` — Arcade orphans and forgets; the tx
    /// may have mined through another broadcaster), `MINED_IN_STALE_BLOCK`, a PRE-NETWORK rank (RECEIVED / STORED /
    /// ANNOUNCED / REQUESTED / SENT — a STORED tx can have mined through the client's direct-ARC fallback), a SEEN
    /// word older than the freshness window (a wedged or lagging Arcade must not hold the ladder for ever), or MINED
    /// without a path yet.
    Unknown,
}

/// How old Arcade's status stamp may be for its unmined word to stop the ladder (the push-backstop reasoning:
/// [`PUSH_BACKSTOP_MIN_AGE_SECS`] — after this long the push has had its chance and the couriers are asked).
pub const ARCADE_WORD_FRESH_MS: i64 = 30 * 60 * 1_000;

/// PURE: the three-way read of an Arcade `GET /tx/{txid}` answer (`arcade_proof_look`) at `now_ms`. An ALLOW-LIST:
/// only a fresh `SEEN_ON_NETWORK` / `SEEN_MULTIPLE_NODES` stops the ladder; a non-2xx, an unparseable body, an
/// empty status, a fatal status and every other status are `Unknown` — the ladder's fail-safe direction is "ask on".
pub fn parse_arcade_proof_look(status: u16, body: &str, now_ms: i64) -> ArcadeProofLook {
    if !(200..300).contains(&status) {
        return ArcadeProofLook::Unknown;
    }
    let Ok(v) = serde_json::from_str::<serde_json::Value>(body) else {
        return ArcadeProofLook::Unknown;
    };
    let tx_status = v
        .get("txStatus")
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .trim()
        .to_ascii_uppercase();
    match crate::door_words::proof_class(crate::door_words::arcade_hint(&tx_status, "", 0).as_ref()) {
        crate::door_words::ProofClass::Mined => {
            return match parse_arcade_merklepath(body) {
                Some(bump_hex) => ArcadeProofLook::Mined(bump_hex),
                None => ArcadeProofLook::Unknown,
            };
        }
        crate::door_words::ProofClass::Seen => {}
        // STUMP_PROCESSING is in a block with no path yet: the couriers may
        // hold one, so the ladder asks on
        _ => return ArcadeProofLook::Unknown,
    }
    let fresh = v
        .get("timestamp")
        .and_then(|t| t.as_str())
        .and_then(rfc3339_utc_ms)
        .map(|ts| now_ms - ts < ARCADE_WORD_FRESH_MS && ts <= now_ms + 60_000)
        .unwrap_or(false);
    if fresh {
        ArcadeProofLook::KnownUnmined(tx_status)
    } else {
        ArcadeProofLook::Unknown
    }
}

/// PURE: an RFC 3339 UTC instant (`YYYY-MM-DDTHH:MM:SS[.frac](Z|+00:00)`, the shape Arcade stamps) as ms since the
/// epoch; anything else `None`. No calendar crate in this crate — the civil-days arithmetic is Howard Hinnant's.
pub fn rfc3339_utc_ms(s: &str) -> Option<i64> {
    let s = s.trim();
    let (date, rest) = s.split_once('T')?;
    let mut d = date.split('-');
    let y = i64::from(digits(d.next()?)?);
    let m = digits(d.next()?)?;
    let day = digits(d.next()?)?;
    if d.next().is_some() || !(1..=12).contains(&m) || day == 0 || day > days_in_month(y, m) {
        return None;
    }
    let time = rest
        .strip_suffix('Z')
        .or_else(|| rest.strip_suffix("+00:00"))
        .or_else(|| rest.strip_suffix("+0000"))?;
    let (hms, frac) = match time.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (time, None),
    };
    let mut t = hms.split(':');
    // digit-only fields: a `-1` or `+5` never parses (the delta-verify's LOW-C; `u32::from_str` accepts a `+`)
    let hh = i64::from(digits(t.next()?)?);
    let mm = i64::from(digits(t.next()?)?);
    let ss = i64::from(digits(t.next()?)?);
    if t.next().is_some() || hh > 23 || mm > 59 || ss > 60 {
        return None;
    }
    let millis: i64 = match frac {
        Some(f) if !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()) => {
            let digits: String = f.chars().take(3).collect();
            let v: i64 = digits.parse().ok()?;
            v * 10_i64.pow(3 - digits.len() as u32)
        }
        Some(_) => return None,
        None => 0,
    };
    // days from civil (proleptic Gregorian), 1970-01-01 = 0
    let (y2, m2) = if m <= 2 { (y - 1, m + 9) } else { (y, m - 3) };
    let era = if y2 >= 0 { y2 } else { y2 - 399 } / 400;
    let yoe = y2 - era * 400;
    let doy = (153 * i64::from(m2) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 86_400 + hh * 3_600 + mm * 60 + ss) * 1_000) + millis)
}

/// PURE: a non-empty all-ASCII-digit field, as a number (no sign, no whitespace).
fn digits(s: &str) -> Option<u32> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// PURE: the days of `month` in `year` (proleptic Gregorian; a leap year every 4, not every 100, but every 400).
pub fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Parse a TSC-proof response body (WoC / Bitails share the shape) into a
/// BRC-74 BUMP hex at `block_height`. The body may be the bare TSC object or a
/// wrapper carrying it; we accept the object directly.
fn tsc_body_to_bump_hex(body: &str, block_height: u32) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    let proof = match &value {
        serde_json::Value::Array(items) => match items.as_slice() {
            [proof] => proof,
            _ => return None,
        },
        serde_json::Value::Object(_) => &value,
        _ => return None,
    };
    tsc_json_to_bump_hex(&proof.to_string(), block_height)
}

/// Convert a TSC proof JSON string to a BRC-74 BUMP hex string.
///
/// Ported/adapted from `~/bsv/rust-wallet-toolbox/src/tsc_proof.rs`
/// (`tsc_json_to_bump_hex`) against this workspace's bsv-rs `MerklePath` API.
/// Returns `None` on any malformed input.
pub fn tsc_json_to_bump_hex(json_str: &str, block_height: u32) -> Option<String> {
    let json: serde_json::Value = serde_json::from_str(json_str).ok()?;

    let index = json.get("index")?.as_u64()?;
    let txid = json.get("txOrId").and_then(|v| v.as_str())?;
    let nodes: Vec<String> = json
        .get("nodes")?
        .as_array()?
        .iter()
        .map(|n| n.as_str().map(str::to_string))
        .collect::<Option<Vec<_>>>()?;

    let mp = tsc_proof_to_merkle_path(txid, index, &nodes, block_height).ok()?;
    Some(mp.to_hex())
}

/// LOCK-0814: a TSC proof's `index` lies outside the tree its `levels` nodes
/// span (`index >> levels != 0`; a shift of 64 or more leaves every `u64`
/// inside). The one rule the three TSC converters read (`txany::courier_tsc_bump`
/// and `tracker_host::tsc_proof` in the app layer spell the same test).
pub(crate) fn tsc_index_outside_tree(index: u64, levels: usize) -> bool {
    u32::try_from(levels)
        .ok()
        .and_then(|levels| index.checked_shr(levels))
        .is_some_and(|rest| rest != 0)
}

/// Build a `MerklePath` from TSC components (same algorithm as the JS reference
/// `convertProofToMerklePath()`).
fn tsc_proof_to_merkle_path(
    txid: &str,
    index: u64,
    nodes: &[String],
    block_height: u32,
) -> Result<MerklePath, String> {
    if nodes.is_empty() {
        return Err("empty nodes list".to_string());
    }
    if txid.len() != 64 || hex::decode(txid).is_err() {
        return Err("invalid txid".to_string());
    }
    // LOCK-0814: a TSC proof's `index` is the txid's place among the leaves
    // of a tree as tall as its `nodes`; one past that tree's width is no
    // proof of this txid. bsv-rs 0.8.14's BUMP reader refuses the path such
    // an index builds ("a leaf outside its level"), where 0.8.13 read it and
    // computed a meaningless root: refused here, before any path is built,
    // on either bsv-rs.
    if tsc_index_outside_tree(index, nodes.len()) {
        return Err(format!(
            "index {index} lies outside the tree its {} nodes span",
            nodes.len()
        ));
    }

    let mut path: Vec<Vec<MerklePathLeaf>> = Vec::new();
    let mut current_offset = index;

    for (level, node) in nodes.iter().enumerate() {
        let mut leaves = Vec::new();

        if level == 0 {
            leaves.push(MerklePathLeaf::new_txid(current_offset, txid.to_string()));
        }

        let sibling_offset = if current_offset.is_multiple_of(2) {
            current_offset + 1
        } else {
            current_offset - 1
        };

        if node == "*" {
            leaves.push(MerklePathLeaf::new_duplicate(sibling_offset));
        } else {
            if node.len() != 64 || hex::decode(node).is_err() {
                return Err(format!("invalid node hash at level {level}"));
            }
            leaves.push(MerklePathLeaf::new(sibling_offset, node.clone()));
        }

        leaves.sort_by_key(|l| l.offset);
        path.push(leaves);
        current_offset /= 2;
    }

    MerklePath::new(block_height, path).map_err(|e| format!("{e}"))
}

/// The transport seam counts actual attempts and applies the active root's
/// rung limit. Other passes retain their own budgets and timeout policy.
pub(crate) async fn http_get(
    url: &str,
    header: Option<(&str, &str)>,
) -> Result<(u16, String), String> {
    http_get_counted(url, header, None, "other").await.0
}

async fn http_get_counted(
    url: &str,
    header: Option<(&str, &str)>,
    counters: Option<&CourierCounters>,
    rung: &str,
) -> (Result<(u16, String), String>, Option<CourierAttempt>) {
    // bsv-low #834: a paced pass (the janitor's) asks its pacer first; a skip is no subrequest and no attempt.
    if let Some(Err(skip)) = counters.map(|c| c.pace(rung)) {
        return (Err(format!("{PACED_SKIP} ({} {})", crate::courier_counters::provider(rung), skip.name())), None);
    }
    if let Err(error) = overlay_engine::meter::courier_request() {
        return (Err(error.to_string()), None);
    }
    let observation = counters.map(|c| c.attempt(rung));
    let response = if overlay_engine::meter::root_scoped() {
        overlay_engine::gasp::race_or_deadline(
            http_get_inner(url, header),
            crate::broadcaster::sleep_ms(overlay_engine::meter::COURIER_RUNG_TIMEOUT_MS),
        )
        .await
        .unwrap_or_else(|| Err("courier rung timeout".into()))
    } else {
        http_get_inner(url, header).await
    };
    if let Some(c) = counters {
        c.pace_result(rung, response.as_ref().ok().map(|(status, _)| *status));
    }
    (response, observation)
}

/// bsv-low #834: the error a paced pass's skipped ask answers with (no subrequest was made).
pub(crate) const PACED_SKIP: &str = "paced: not asked";

/// PURE (bsv-low #834): is this courier error a paced skip (not a fault)?
pub(crate) fn is_paced_skip(error: &str) -> bool {
    error.starts_with(PACED_SKIP)
}

thread_local! {
    /// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): the COURIER SINK (`COURIER_SINK`), set per isolate at every
    /// entry (the fetch, the scheduled tick, the queue), the app layer's #731 rule on this worker's courier seam.
    static COURIER_SINK: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// PURE (bsv-low #831, the app layer's #731 rule): the sink a `COURIER_SINK` value names, accepted ONLY as a
/// plain-http LOOPBACK origin (`http://127.0.0.1:<port>` or `http://localhost:<port>`, no path). Anything else is no
/// sink: the var can blind this worker's couriers (every read a transport fault, "could not look", the fail-safe
/// direction) or hand them to a local stand-in, never send them to another host. No deployed config sets it.
pub fn courier_sink_of(value: Option<&str>) -> Option<String> {
    let v = value?.trim().trim_end_matches('/');
    let rest = v.strip_prefix("http://")?;
    let (host, port) = rest.split_once(':')?;
    if !matches!(host, "127.0.0.1" | "localhost")
        || port.is_empty()
        || !port.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    Some(v.to_string())
}

/// Install the courier sink for this isolate (idempotent; an unset or refused value clears it).
pub fn set_courier_sink(value: Option<String>) {
    COURIER_SINK.with(|s| *s.borrow_mut() = courier_sink_of(value.as_deref()));
}

/// PURE (bsv-low #831, the app layer's #731 rule): where a courier GET goes. With no sink, the URL itself; with one,
/// the sink's origin and the URL's own path and query, so the D1 budget tier's retire pass (`tools/lane-831`) asks
/// a loopback stand-in and never mainnet.
pub fn courier_target(url: &str, sink: Option<&str>) -> String {
    let Some(sink) = sink else {
        return url.to_string();
    };
    let after_scheme = url.split_once("://").map_or(url, |(_, r)| r);
    let path = after_scheme.find('/').map_or("/", |i| &after_scheme[i..]);
    format!("{sink}{path}")
}

#[cfg(all(test, not(target_arch = "wasm32")))]
thread_local! {
    static TEST_HTTP_RESPONSES: RefCell<HashMap<String, (u16, String)>> = RefCell::new(HashMap::new());
    static TEST_HTTP_CALLS: Cell<u32> = const { Cell::new(0) };
    static TEST_PROOF_LOGS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}
#[cfg(all(test, not(target_arch = "wasm32")))]
async fn http_get_inner(url: &str, _: Option<(&str, &str)>) -> Result<(u16, String), String> {
    TEST_HTTP_CALLS.with(|calls| calls.set(calls.get() + 1));
    Ok(TEST_HTTP_RESPONSES
        .with(|r| r.borrow().get(url).cloned())
        .unwrap_or((404, String::new())))
}

/// Fetch a URL via `worker::Fetch`, returning `(status, body)`. `header` is an
/// optional single `(name, value)` pair (e.g. the WoC api key). `pub(crate)`
/// since bsv-low#309: the advert-lifecycle pass probes the same courier hosts.
#[cfg(not(all(test, not(target_arch = "wasm32"))))]
async fn http_get_inner(url: &str, header: Option<(&str, &str)>) -> Result<(u16, String), String> {
    let mut init = worker::RequestInit::new();
    init.with_method(worker::Method::Get);
    init.with_redirect(worker::RequestRedirect::Manual);
    {
        // INCIDENT D1-CALLBACK-FLOOD 2026-09-01: identify ourselves on every
        // courier GET — Arcade's edge began 403-ing bare/default agents on
        // incident day, and a blinded courier degrades silently (every rung
        // reads "no proof here" and retries forever).
        let headers = worker::Headers::new();
        let _ = headers.set("User-Agent", crate::broadcaster::OVERLAY_USER_AGENT);
        if let Some((name, value)) = header {
            let _ = headers.set(name, value);
        }
        init.with_headers(headers);
    }
    let target = COURIER_SINK.with(|s| courier_target(url, s.borrow().as_deref()));
    let request =
        worker::Request::new_with_init(&target, &init).map_err(|e| format!("req {url}: {e}"))?;
    let mut response = worker::Fetch::Request(request)
        .send()
        .await
        .map_err(|e| format!("fetch {url}: {e}"))?;
    let status = response.status_code();
    let body = response.text().await.unwrap_or_default();
    Ok((status, body))
}

// ============================================================================
// pot_beefs proof-completion tick (P3)
// ============================================================================

/// Tally of one pot-store proof-completion pass (logged by the cron).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PotProofSummary {
    /// Not-yet-verified pot BEEFs scanned this tick.
    pub scanned: usize,
    /// BEEFs upgraded with a verified BUMP, trimmed, and compacted back.
    pub completed: usize,
    /// Candidates whose STORED structural bump chaintracks-re-verified —
    /// latched via `mark_pot_beef_proven`, no fetch, no byte rewrite
    /// (bsv-low#304: the honest-backlog fast path).
    pub already_proven: usize,
    /// Candidates still unmined (fetcher returned no verified proof) — retried.
    pub still_unconfirmed: usize,
    /// Candidates the fetcher errored on (budget / transport) — retried.
    pub fetch_failed: usize,
    /// Candidates whose stitch/trim/compact failed — retried.
    pub stitch_failed: usize,
    /// bsv-low #470 PRE557: pot rows given their confirming block's time (`pot_records.blockTime`).
    pub block_time_stamped: usize,
    /// bsv-low #470 PRE557: latched pots the stamp step could not stamp this pass (asked again on a
    /// later one): no own bump in the stored BEEF, the header source faulted, held no header there or
    /// held another root, or the write faulted. A held stamp holds nothing else (never the latch).
    pub block_time_held: usize,
}

/// bsv-low #470 PRE557: where the completion pass reads the time of the block a verified bump binds to.
#[async_trait(?Send)]
pub trait BlockTimeSource {
    /// `Ok(Some(secs))`: the header our header source holds at `height` carries `merkle_root`, and its
    /// time is `secs`. `Ok(None)`: no such header there (none yet, or another root). `Err`: could not read.
    async fn block_time(&self, height: u32, merkle_root: &str) -> Result<Option<u64>, String>;
}

/// bsv-low #470 PRE557: the pot rows one stamp step stamps at most (each at most one header read,
/// memoised per block, and one D1 write: at most 96 operations on the pass's budget, beside the one
/// candidate read). The rest wait for a later pass (a re-index's 1,100 pots: about 23 scheduled passes,
/// or the operator's `/admin/reverifyPotBeefs`). It bounds the stamp step alone: the latch is never held
/// for a stamp (the lens fold, MEDIUM-3).
pub const POT_BLOCK_TIME_STAMPS_PER_PASS: usize = 48;

/// The (height, root) and the time-read outcome of one pass, memoised so a block's pots cost one read.
type BlockTimeMemo = HashMap<(u32, String), Result<Option<u64>, String>>;

/// The start key of the stamp step's random window (64 hex digits): `Math.random` on the Worker, a
/// per-thread xorshift natively. Its distribution is not a correctness matter: the first window of the
/// statement reaches the start of the key space whatever it is.
fn stamp_scan_start() -> String {
    #[cfg(target_arch = "wasm32")]
    let words = [
        js_sys::Math::random().to_bits(),
        js_sys::Math::random().to_bits(),
    ];
    #[cfg(not(target_arch = "wasm32"))]
    let words = {
        thread_local!(static STATE: Cell<u64> = const { Cell::new(0x9e37_79b9_7f4a_7c15) });
        STATE.with(|st| {
            let next = || {
                let mut x = st.get();
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                st.set(x);
                x
            };
            [next(), next()]
        })
    };
    format!("{:016x}{:016x}{:032x}", words[0], words[1], 0u128)
}

/// bsv-low #470 PRE557 (the lens fold, HIGH-1 and MEDIUM-3): the STAMP STEP, its own read, independent
/// of the latch. Every pot whose proof is LATCHED, by whichever path latched it (the completion pass,
/// the `/arc-ingest` MINED push, a reorg re-anchor), and whose pot row has no `blockTime`, is stamped
/// from the header its STORED verified bump binds to (chaintracks' header at the bump's height, taken
/// only when that header's merkle root is the root the bump computes; never a courier's word). A
/// re-indexed pot's `createdAt` (NOW at its re-admission) becomes its block's time, so the #375 era
/// filter keeps the written-off era written off. A stamp that cannot be made (no own bump, a header
/// fault, no header with that root, a write fault) is counted held and asked again on a later pass; it
/// holds nothing else. An unmined pot has no latched proof and is never a candidate: it keeps NOW.
///
/// Stated (the lens's LOW-1): `blockTime` is written once (`blockTime IS NULL`); a reorg's re-anchor does
/// not re-stamp it, so it can be off by the minutes between two competing blocks at the tip. The #375
/// cutoff sits months below any reorg, so the era judgement cannot flip.
pub async fn stamp_pot_block_times(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    block_times: &dyn BlockTimeSource,
    summary: &mut PotProofSummary,
) {
    let candidates = match pot_storage
        .verified_pots_without_block_time(&stamp_scan_start(), POT_BLOCK_TIME_STAMPS_PER_PASS)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            push_log(&format!(
                "[pot-proof] block-time candidate read failed (retry): {e}"
            ));
            return;
        }
    };
    let mut memo = BlockTimeMemo::new();
    for (txid, stored_beef) in candidates.into_iter().take(POT_BLOCK_TIME_STAMPS_PER_PASS) {
        let Some((height, root)) = own_bump_hex(&stored_beef, &txid).and_then(|bump_hex| {
            MerklePath::from_hex(&bump_hex).ok().and_then(|mp| {
                mp.compute_root(Some(&txid))
                    .ok()
                    .map(|r| (mp.block_height, r))
            })
        }) else {
            push_log(&format!(
                "[pot-proof] {txid} latched BEEF carries no own bump to stamp from (retry)"
            ));
            summary.block_time_held += 1;
            continue;
        };
        let key = (height, root.to_ascii_lowercase());
        if !memo.contains_key(&key) {
            let read = block_times.block_time(height, &key.1).await;
            memo.insert(key.clone(), read);
        }
        match memo.get(&key) {
            Some(Ok(Some(secs))) => match pot_storage.stamp_pot_block_time(&txid, *secs).await {
                Ok(()) => summary.block_time_stamped += 1,
                Err(e) => {
                    push_log(&format!(
                        "[pot-proof] {txid} block-time stamp write failed (retry): {e}"
                    ));
                    summary.block_time_held += 1;
                }
            },
            Some(Ok(None)) => {
                push_log(&format!(
                    "[pot-proof] {txid} no header with the bump's root at {height} for its block time (retry)"
                ));
                summary.block_time_held += 1;
            }
            Some(Err(e)) => {
                push_log(&format!(
                    "[pot-proof] {txid} block-time header read failed at {height} (retry): {e}"
                ));
                summary.block_time_held += 1;
            }
            None => summary.block_time_held += 1,
        }
    }
}

/// Complete missing proofs in the LOW `pot_beefs` recovery store (#192/#193).
///
/// The engine's `complete_missing_proofs` only touches its OWN `transactions`
/// table; `pot_beefs` (the `/beef` / `/recovery-view` recovery surface) is
/// LOW-specific and needs this parallel pass. Per proofless candidate:
/// PROOF-ONLY fetch → chaintracks-verify (both inside
/// [`ChainProofFetcher::verified_proof_for`], reusing the raw already in the
/// stored BEEF — no redundant raw fetch, #192/#193 FIX 2) → stitch the BUMP →
/// `trim_known_proven` → [`PotStorage::compact_pot_beef`](overlay_discovery::pot::storage::PotStorage::compact_pot_beef) (which BYPASSES the
/// longer-wins guard AND re-checks the proof, fail-closed).
///
/// FAIL-CLOSED throughout: a candidate the fetcher can't verify is skipped
/// (retried next tick), never written proofless. Bounded by `limit`.
///
/// bsv-low #470 PRE557: with `block_times`, the pass then runs the STAMP STEP
/// ([`stamp_pot_block_times`]) over every latched, unstamped pot, whatever latched it and whether or not
/// this pass's candidate scan answered. The latch never waits for a stamp. `None` stamps nothing (the
/// pre-PRE557 pass).
pub async fn complete_pot_beef_proofs(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    fetcher: &dyn overlay_engine::gasp::AncestorFetcher,
    block_times: Option<&dyn BlockTimeSource>,
    limit: u64,
    min_age_secs: u64,
) -> PotProofSummary {
    let mut summary = complete_pot_beef_latches(pot_storage, fetcher, limit, min_age_secs).await;
    if let Some(source) = block_times {
        stamp_pot_block_times(pot_storage, source, &mut summary).await;
    }
    summary
}

/// The completion pass's latch and compaction, exactly as before bsv-low #470 PRE557.
async fn complete_pot_beef_latches(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    fetcher: &dyn overlay_engine::gasp::AncestorFetcher,
    limit: u64,
    min_age_secs: u64,
) -> PotProofSummary {
    let mut summary = PotProofSummary::default();

    let candidates = match pot_storage
        .find_pot_beefs_for_proof_check(limit, min_age_secs)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            push_log(&format!("[pot-proof] candidate scan failed: {e}"));
            return summary;
        }
    };
    summary.scanned = candidates.len();

    // bsv-low#304 gate M-4: fast-path latches are COLLECTED and written in
    // one batched statement per chunk after the loop — one D1 write per row
    // was the wide page's dominant op cost (the subrequest math at
    // POT_PROOF_PASS_LIMIT counts on this).
    let mut latched: Vec<(String, Option<u64>)> = Vec::new();

    for (txid, stored_beef) in candidates {
        // bsv-low#304 fast path (mirrors the engine's transactions pass): a
        // candidate whose STORED bytes already carry a bump for its own txid
        // gets that bump chaintracks-RE-VERIFIED first. Genuine → latch the
        // verified flag (no fetch, no byte rewrite — the honest backlog
        // clears without courier traffic). A bump that FAILS the re-verify
        // is a fake/stale claim: fall through to the fetch path, which
        // replaces it with a chaintracks-verified one (or honestly retries).
        // review LOW-1: the tx's OWN bump (its `bump_index`), never
        // `find_bump` (the FIRST bump CONTAINING the txid — a stale orphan
        // bump, or one where the txid is only a sibling hash). Matches
        // engine.rs and reorg_sweep.rs.
        let stored_bump = own_bump_hex(&stored_beef, &txid);
        if let Some(bump_hex) = stored_bump {
            if fetcher.verify_proof(&txid, &bump_hex).await {
                // round-2 review M4: the anchor rides the latch, so the
                // revalidation sweep can window this row later
                let anchor = bsv_rs::transaction::MerklePath::from_hex(&bump_hex)
                    .ok()
                    .map(|mp| u64::from(mp.block_height));
                latched.push((txid, anchor));
                continue;
            }
            push_log(&format!(
                "[pot-proof] {txid} stored structural bump FAILED chaintracks re-verify — not trusting it, refetching (bsv-low#304)"
            ));
        }

        // PROOF-ONLY fetch + chaintracks-verify (#192/#193 FIX 2): the raw is
        // ALREADY in `stored_beef` (which `stitch_and_trim_pot_beef` reuses), so
        // we never re-fetch it. The fetcher returns a bump ONLY once its root is
        // verified against our PoW-anchored header source; unmined/unverifiable
        // → `None` (retry next tick), fail-closed.
        let Some(bump_hex) = fetcher.verified_proof_for(&txid).await else {
            summary.still_unconfirmed += 1;
            continue;
        };

        match stitch_and_trim_pot_beef(&txid, &stored_beef, &bump_hex) {
            Some(compacted) => {
                // compact_pot_beef re-checks the proof (fail-closed) and
                // bypasses the longer-wins guard.
                if let Err(e) = pot_storage.compact_pot_beef(&txid, &compacted).await {
                    push_log(&format!("[pot-proof] {txid} compact write failed: {e}"));
                    summary.stitch_failed += 1;
                } else {
                    summary.completed += 1;
                }
            }
            None => {
                push_log(&format!("[pot-proof] {txid} stitch/trim failed (retry)"));
                summary.stitch_failed += 1;
            }
        }
    }

    // The batched verified-latch write (chunked at the backend). A failure
    // latches NOTHING from the failed chunk-set — those rows simply remain
    // candidates and re-verify next tick (fail-safe; counted so the tick is
    // not silently short).
    if !latched.is_empty() {
        match pot_storage.mark_pot_beefs_proven_at(&latched).await {
            Ok(()) => summary.already_proven = latched.len(),
            Err(e) => {
                push_log(&format!(
                    "[pot-proof] batched verified-latch write failed for {} row(s) (retry next tick): {e}",
                    latched.len()
                ));
                summary.stitch_failed += latched.len();
            }
        }
    }

    summary
}

/// Run the two LOW pot-store maintenance passes in their LOAD-BEARING ORDER
/// (bsv-low#304 gate M-5): the #186 spend-confirmation chaser FIRST, the
/// pot-beef proof/bulk-drain pass SECOND.
///
/// The chaser is the independent CREDIT ANCHOR — small (≤ ~20 budgeted
/// candidates) and money-relevant — while the pot-beef pass is a bulk drain
/// (≤ [`POT_PROOF_PASS_LIMIT`] chaintracks reads). If the drain ran first
/// and the invocation hit its subrequest wall, the chaser's chaintracks
/// reads would starve — and a starved read fail-closes shaped like "not
/// mined yet" (now surfaced via `tracker_faults`, but still a credit
/// delay). BOTH entry points (the scheduled tick and
/// `/admin/complete-proofs`) call THIS function, so the order cannot drift
/// apart. Each pass keeps its own fetcher (own budget cell).
/// Host-test-safe logging for the discovery pass: `console_log!` reaches
/// wasm-bindgen and panics off-wasm, so the line is compiled away there.
macro_rules! dlog {
    ($($t:tt)*) => {{
        #[cfg(target_arch = "wasm32")]
        {
            worker::console_log!($($t)*);
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = format_args!($($t)*);
        }
    }};
}

/// bsv-low W4 (2026-09-04) — DISCOVER spends the index never saw.
///
/// `complete_spend_confirmations` proves pointers that exist; nothing looked
/// for a spend on a pot the index still marks UNSPENT, so a pot whose spend
/// nobody submitted (a tower-broadcast refund from the pre-heal era) sat
/// `spent = 0` forever — beta carried eight, all spent on chain with known
/// spenders. This pass asks the courier ladder (`resolve_spender`:
/// BananaBlocks → Bitails → WoC break-glass) WHO spent each stale unspent
/// pot, BINDS the answer by fetching the spender's raw and checking it really
/// consumes the outpoint (`spender_binding_raw`, content-addressed), and
/// records it as an UNCONFIRMED pointer through the prefer-confirmed,
/// never-clobber `mark_spent` — the confirmation pass then proves it against
/// chaintracks on a later tick. Steady state: the candidate set is empty and
/// no courier is called.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MissingSpendSummary {
    /// Stale unspent pots read.
    pub scanned: usize,
    /// Spends discovered and recorded.
    pub discovered: usize,
    /// Pots no rung named a spender for.
    pub no_hint: usize,
    /// Hints whose spender did not bind (its raw does not consume the outpoint).
    pub unbound: usize,
    /// Courier faults.
    pub faults: usize,
    /// Spends found whose write failed.
    pub write_errors: usize,
    /// Of `scanned`, how many were hop/change rows (`lockKind = p2pkh`, the
    /// `tm_lowfund` index) — the pass takes pots first, so a non-zero here
    /// means the pot backlog is empty and the hop backlog is draining.
    pub hop_rows: usize,
    /// Of `discovered`, how many the SCRIPTHASH-HISTORY rung resolved after
    /// the per-outpoint rungs could not (2026-09-04).
    pub by_script: usize,
    /// Discoveries on rows admitted AFTER `MISSING_SPEND_NEW_ERA_CUTOFF_SECS`
    /// — a NEW-era pot whose spend nobody submitted is the pointer-heal
    /// regression signal (the legacy backlog never counts here). The monitor
    /// pages when its lifetime counter grows.
    pub discovered_new_era: usize,
    /// bsv-low #837: hop rows a POT candidate's own stored bytes marked spent by its JOIN
    /// (`record_join_hop_spends`): a hop that landed or was readmitted after its JOIN.
    pub join_hops_marked: usize,
    /// bsv-low #837 (the FIX-837 lens's MEDIUM-1): JOIN input rows the pass read for that write, at most
    /// `JOIN_HOP_READS_PER_PASS` over the pass.
    pub join_hop_reads: usize,
    /// JOIN inputs past a JOIN's own bound (`JOIN_HOP_INPUTS_MAX`), left to the next window (counted, never dropped).
    pub join_hop_inputs_deferred: usize,
    /// Pot candidates whose JOIN the pass's read budget left unread this pass (a candidate again after its backoff).
    pub join_hop_pots_deferred: usize,
    /// bsv-low #986 (FIX-986): of `discovered`, the covenant spends whose VERDICT GROUP rode the pointer's write,
    /// classified from the spender's held BEEF (`stored_spend_verdict`); the rest carry none until their bytes
    /// arrive (the confirmation pass or the janitor's backfill latches it then).
    pub verdicts: usize,
    /// OWED-1282: discovered pot spends whose spender's bytes this pass stored (the raw it read to bind them).
    pub spender_bytes: usize,
}

/// Per tick: at most this many stale unspent pots, none younger than an hour
/// (a live pot's spend arrives by submission; the couriers are for the forgotten).
pub const MISSING_SPEND_PASS_LIMIT: u64 = 20;
/// The youngest a pot may be for the discovery pass to ask about it, in seconds.
pub const MISSING_SPEND_MIN_AGE_SECS: u64 = 3600;
/// The discovery pass's own per-tick courier budget: 20 candidates × up to 4
/// calls (three hint rungs + the binding raw).
pub const MISSING_SPEND_FETCH_BUDGET: u32 = 80;
/// 2026-09-04T00:00:00Z (unix seconds) — the day the pointer-heal + discovery
/// shipped. A pot admitted after this whose spend the pass had to DISCOVER is
/// a pot whose seat/tower re-present never reached the overlay: page-worthy.
/// Rows before it are the legacy backlog (the 08-12…08-29 eras), never paged.
pub const MISSING_SPEND_NEW_ERA_CUTOFF_SECS: u64 = 1_788_480_000;

/// The discovery pass: ask the couriers who spent each stale unspent pot, bind the answer and record it as an unconfirmed pointer.
pub async fn discover_missing_spends(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    fetcher: &dyn overlay_engine::gasp::AncestorFetcher,
    limit: u64,
    min_age_secs: u64,
) -> MissingSpendSummary {
    let mut summary = MissingSpendSummary::default();
    let candidates = match pot_storage
        .find_unspent_stale_with_age(limit, min_age_secs)
        .await
    {
        Ok(rows) => rows,
        Err(e) => {
            dlog!("discover_missing_spends: candidate query failed: {e}");
            return summary;
        }
    };
    let mut join_reads = JoinReads::for_candidates(candidates.iter().map(|(rec, _)| rec));
    for (rec, created_at_secs) in candidates {
        discover_spend_for_row(
            pot_storage,
            fetcher,
            rec,
            created_at_secs,
            &mut summary,
            &mut join_reads,
        )
        .await;
    }
    summary
}

/// bsv-low #837 (the FIX-837 lens's MEDIUM-1): one pass's JOIN input reads: what is left of
/// `JOIN_HOP_READS_PER_PASS`, and the pot candidates still to come (each holds its reserve).
struct JoinReads {
    left: usize,
    pots_after: usize,
}

impl JoinReads {
    fn for_candidates<'a>(
        candidates: impl Iterator<Item = &'a overlay_discovery::pot::storage::PotRecord>,
    ) -> Self {
        JoinReads {
            left: overlay_discovery::pot::lowfund_topic_manager::JOIN_HOP_READS_PER_PASS,
            pots_after: candidates
                .filter(|r| !overlay_discovery::pot::storage::is_hop_row(r))
                .count(),
        }
    }
}

/// bsv-low #837 (the FIX-837 lens's MEDIUM-1): the window rotation of a wide JOIN's inputs, the hour of the pass. A
/// candidate is examined at most once per `SPEND_DISCOVERY_BACKOFF_SECS` (an hour), so its successive examinations
/// read successive windows of [`overlay_discovery::pot::lowfund_topic_manager::JOIN_HOP_INPUTS_MAX`] inputs.
fn join_hop_rotation() -> u64 {
    #[cfg(target_arch = "wasm32")]
    let now_secs = (js_sys::Date::now() / 1000.0) as u64;
    #[cfg(not(target_arch = "wasm32"))]
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    now_secs / 3600
}

/// bsv-low PLAN-PRE-LOOP4 §H4 (2026-09-06): the discovery pass for NAMED
/// outpoints — the rows `/admin/readmit` just admitted. A re-admitted row's
/// `createdAt` is NOW, a full hour under the pass's age floor, so the index
/// would answer `known:true, spent:false` for that hour and the app layer's
/// served History row would say "Recover this game" for a pot that settled
/// (p36 on beta, 17:26Z). Same rungs, same binding proof, same write; the
/// era stamp is not read (an operator action is never page-worthy).
pub async fn discover_spends_for_outpoints(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    fetcher: &dyn overlay_engine::gasp::AncestorFetcher,
    outpoints: &[(String, u32)],
) -> MissingSpendSummary {
    let mut summary = MissingSpendSummary::default();
    let candidates = match pot_storage.find_unspent_by_outpoints(outpoints).await {
        Ok(rows) => rows,
        Err(e) => {
            dlog!("discover_spends_for_outpoints: candidate query failed: {e}");
            return summary;
        }
    };
    let mut join_reads = JoinReads::for_candidates(candidates.iter().map(|(rec, _)| rec));
    for (rec, _created) in candidates {
        discover_spend_for_row(
            pot_storage,
            fetcher,
            rec,
            None,
            &mut summary,
            &mut join_reads,
        )
        .await;
    }
    summary
}

/// bsv-low #986 (READ-986 item 2(b), FIX-986): the #284 VERDICT GROUP of `rec`'s spend by `spender`, classified
/// from the spender's DURABLE bytes by the ONE classifier every verdict writer calls
/// (`overlay_discovery::pot::classify_record_spend`: the row's decoded params and funded value, the spend's own
/// input for the outpoint, the four mandated exits, #406's WHO SIGNED). The evidence, in order: the row is a
/// decoded covenant with its funded value (else no read is made: a bare pot never carries a stored verdict); the
/// store HOLDS a BEEF for `spender` (`get_beef`); it parses HASH-BOUND to `spender` (`transaction_from_beef`
/// selects by the txid computed from the raw bytes, so the bytes are that transaction and no other); and the
/// outputs match one exit. `None` on any miss: the caller writes no verdict, and the row stays what it was (the
/// janitor's second candidate set, `find_spent_unclassified`, takes it once its bytes are held and its spend
/// confirmed). The passes that call it (the discovery pass's spend write, the confirmation pass's chase and
/// displacement, the backfill) hold the durable bytes by construction, so a pair not verified is CONCLUDED
/// (`SpendVerdict::write_concluded`, `'unresolved'`), as the signers backfill concludes it.
async fn stored_spend_verdict(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    rec: &overlay_discovery::pot::storage::PotRecord,
    spender: &str,
) -> Option<overlay_discovery::pot::SpendVerdict> {
    rec.decoded_covenant_params()?;
    rec.pot_sats?;
    let beef = pot_storage.get_beef(spender).await.ok().flatten()?;
    classify_stored_spend(rec, spender, &beef)
}

/// bsv-low #986: `stored_spend_verdict`'s pure half, over the spender's stored BEEF `beef` already read: the
/// parse HASH-BOUND to `spender` (`transaction_from_beef` selects the subject by the txid computed from its raw
/// bytes, under the stored-bytes limits), then the ONE classifier (`overlay_discovery::pot::classify_record_spend`).
/// `pub` so the app layer's differential pin (bsv-low #986 item 3) replays the janitor's latch over its own record
/// with the shipped parse and classifier, never a second spelling.
pub fn classify_stored_spend(
    rec: &overlay_discovery::pot::storage::PotRecord,
    spender: &str,
    beef: &[u8],
) -> Option<overlay_discovery::pot::SpendVerdict> {
    let spending_tx =
        beef_limits::subject_from_beef(beef, Some(spender), &beef_limits::STORED_BEEF_LIMITS)
            .ok()?;
    overlay_discovery::pot::classify_record_spend(rec, &spending_tx)
}

/// bsv-low #986: does `rec` carry a verdict group keyed to its LIVE pointer (the reader's `verdictTxid ==
/// spendingTxid` guard)? A stale group (another pointer's) reads as none, as every reader reads it.
fn has_current_verdict(rec: &overlay_discovery::pot::storage::PotRecord) -> bool {
    rec.verdict.is_some()
        && rec
            .verdict_txid
            .as_deref()
            .zip(rec.spending_txid.as_deref())
            .is_some_and(|(v, s)| v.eq_ignore_ascii_case(s))
}

/// ONE candidate of the discovery pass (shared by the scheduled pass and the
/// §H4 by-outpoints pass): examine-stamp, the hint ladder, the script rung
/// for a pot row, the binding raw, then `mark_spent` as an UNCONFIRMED
/// pointer the confirmation pass proves (bsv-low #986: with its VERDICT
/// GROUP when the spender's BEEF is already held).
async fn discover_spend_for_row(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    fetcher: &dyn overlay_engine::gasp::AncestorFetcher,
    rec: overlay_discovery::pot::storage::PotRecord,
    created_at_secs: Option<u64>,
    summary: &mut MissingSpendSummary,
    join_reads: &mut JoinReads,
) {
    summary.scanned += 1;
    // Examined — whatever happens next (the backoff that keeps a dead
    // rung from pinning the pass on these same rows next tick).
    if let Err(e) = pot_storage
        .note_spend_discovery_attempt(&rec.txid, rec.output_index)
        .await
    {
        dlog!(
            "discover_missing_spends: {}:{} stamp failed: {e}",
            rec.txid,
            rec.output_index
        );
    }
    let is_hop = overlay_discovery::pot::storage::is_hop_row(&rec);
    if is_hop {
        summary.hop_rows += 1;
    } else {
        // bsv-low #837: a held JOIN whose hops read unspent (a hop admitted or readmitted after it, a road with no
        // `tm_lowfund` judgement): its own stored bytes name them; no courier is asked for this. Bounded per JOIN and
        // per pass (the FIX-837 lens's MEDIUM-1): what the bound leaves is counted and read by a later pass.
        join_reads.pots_after = join_reads.pots_after.saturating_sub(1);
        let allowance = overlay_discovery::pot::lowfund_topic_manager::join_hop_allowance(
            join_reads.left,
            join_reads.pots_after,
        );
        if allowance == 0 {
            summary.join_hop_pots_deferred += 1;
        } else {
            let healed =
                overlay_discovery::pot::lowfund_topic_manager::record_join_hop_spends_bounded(
                    pot_storage,
                    &rec.txid,
                    allowance,
                    join_hop_rotation(),
                )
                .await;
            join_reads.left = join_reads.left.saturating_sub(healed.examined);
            summary.join_hop_reads += healed.examined;
            summary.join_hop_inputs_deferred += healed.deferred;
            summary.join_hops_marked += healed.marked.len();
            if !healed.marked.is_empty() || healed.deferred > 0 {
                dlog!(
                    "discover_missing_spends: {}: {} hop spend(s) recorded from the JOIN's stored bytes, {} input(s) read, {} deferred to a later pass",
                    rec.txid,
                    healed.marked.len(),
                    healed.examined,
                    healed.deferred
                );
            }
        }
    }
    let new_era = created_at_secs.is_some_and(|t| t >= MISSING_SPEND_NEW_ERA_CUTOFF_SECS);
    // The script rung binds its candidate itself (its raw is read there); an outpoint rung's hint is bound below.
    let mut via_script = false;
    let mut bound_raw: Option<String> = None;
    let spender = match fetcher.resolve_spender(&rec.txid, rec.output_index).await {
        Ok(Some(s)) => s,
        outpoint_answer => {
            // The per-outpoint rungs did not name a spender (a clean "no
            // hint" or a fault). A POT's covenant script is unique to it,
            // so a script-history index answers where an outpoint index
            // cannot — the rung that survives a provider retiring its
            // per-output data. Never for a hop row: an address script's
            // history is long and shared.
            let script_candidates = if is_hop {
                None
            } else {
                let from_store = match pot_storage.get_beef(&rec.txid).await {
                    Ok(Some(bytes)) => funding_output_script(&bytes, &rec.txid, rec.output_index),
                    _ => None,
                };
                let script = match from_store {
                    Some(s) => Some(s),
                    // No stored BEEF (a pre-store-era row): the courier's
                    // own output index serves the script (BananaBlocks).
                    None => fetcher
                        .output_script_hint(&rec.txid, rec.output_index)
                        .await
                        .ok()
                        .flatten(),
                };
                script
                    .filter(|s| !is_p2pkh_script(s))
                    .map(|s| scripthash_le_hex(&s))
            };
            let mut found: Option<(String, String)> = None;
            let mut script_fault: Option<String> = None;
            if let Some(sh) = script_candidates {
                match fetcher.resolve_spender_by_script(&sh, &rec.txid).await {
                    Ok(cands) => {
                        for cand in cands {
                            match fetcher
                                .spender_binding_raw(&cand, &rec.txid, rec.output_index)
                                .await
                            {
                                Ok(Some(raw)) => {
                                    found = Some((cand, raw));
                                    break;
                                }
                                Ok(None) => {}
                                Err(e) => {
                                    script_fault = Some(format!("candidate {cand} raw fault: {e}"));
                                    break;
                                }
                            }
                        }
                    }
                    Err(e) => script_fault = Some(e),
                }
            }
            match (found, outpoint_answer, script_fault) {
                (Some((s, raw)), _, _) => {
                    via_script = true;
                    bound_raw = Some(raw);
                    s
                }
                (None, Ok(None), None) => {
                    summary.no_hint += 1;
                    return;
                }
                (None, Ok(None), Some(e)) => {
                    summary.faults += 1;
                    dlog!(
                        "discover_missing_spends: {}:{} script rung faulted: {e}",
                        rec.txid,
                        rec.output_index
                    );
                    return;
                }
                (None, Err(e), script) => {
                    summary.faults += 1;
                    dlog!(
                        "discover_missing_spends: {}:{} hint ladder faulted: {e}{}",
                        rec.txid,
                        rec.output_index,
                        script
                            .map(|s| format!("; script rung: {s}"))
                            .unwrap_or_default()
                    );
                    return;
                }
                (None, Ok(Some(_)), _) => unreachable!("a named spender is handled above"),
            }
        }
    };
    // A script-rung candidate is already bound (its raw fetched, its input
    // checked): no second binding fetch, the budget is the scarce thing.
    if !via_script {
        match fetcher
            .spender_binding_raw(&spender, &rec.txid, rec.output_index)
            .await
        {
            Ok(Some(raw)) => bound_raw = Some(raw),
            Ok(None) => {
                summary.unbound += 1;
                return;
            }
            Err(e) => {
                summary.faults += 1;
                dlog!(
                    "discover_missing_spends: {}:{} spender {spender} raw fault: {e}",
                    rec.txid,
                    rec.output_index
                );
                return;
            }
        }
    }
    // OWED-1282: a POT's spender's raw, read above to bind it, is kept BEFORE the pointer is written, so the row never
    // names a spender whose bytes were in hand and dropped. A hop's spender (a stranger's transaction, often) is not.
    if let Some(raw) = bound_raw.filter(|_| !is_hop) {
        if store_spender_raw(pot_storage, &spender, &raw, None)
            .await
            .is_some()
        {
            summary.spender_bytes += 1;
        }
    }
    // bsv-low #986 (READ-986 item 2(b)): a spend found by the couriers is classified like one presented at the
    // door, from its held bytes: the verdict group rides the SAME statement as the pointer (the door's atomicity;
    // a group can never name another spender than the pointer it rode in with). With no bytes held (the store above
    // faulted) the pointer is written bare, and the confirmation pass or the janitor's second candidate set latches
    // the group once they are.
    let verdict = stored_spend_verdict(pot_storage, &rec, &spender).await;
    match pot_storage
        .mark_spent(
            &rec.txid,
            rec.output_index,
            &spender,
            false,
            verdict.as_ref().map(|g| g.write_concluded()),
            None,
            None,
        )
        .await
    {
        Ok(()) => {
            summary.discovered += 1;
            if verdict.is_some() {
                summary.verdicts += 1;
            }
            // bsv-low #523 (M26): a spend this pass DISCOVERED is a pot change in this pass (the spender came
            // from outside our own broadcast); the caller's flush ships it (`pot_changes`). `D1PotStorage` notes
            // the same write (the set dedupes): the pass's own note makes the rule hold over any storage.
            crate::pot_changes::note(&rec.txid, rec.output_index);
            if via_script {
                summary.by_script += 1;
            }
            if new_era {
                summary.discovered_new_era += 1;
            }
            dlog!(
                "discover_missing_spends: {}:{} ← {spender} (unconfirmed pointer; the confirmation pass proves it{})",
                rec.txid,
                rec.output_index,
                if new_era { "; NEW-ERA row — its re-present never reached us" } else { "" }
            );
        }
        Err(e) => {
            summary.write_errors += 1;
            dlog!(
                "discover_missing_spends: {}:{} mark_spent failed: {e}",
                rec.txid,
                rec.output_index
            );
        }
    }
}

/// The pot maintenance passes: confirm recorded spends, then complete pot proofs; their two summaries.
pub async fn run_pot_maintenance(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    spend_fetcher: &dyn overlay_engine::gasp::AncestorFetcher,
    spend_limit: u64,
    pot_fetcher: &dyn overlay_engine::gasp::AncestorFetcher,
    block_times: Option<&dyn BlockTimeSource>,
    pot_limit: u64,
    min_age_secs: u64,
) -> (SpendConfirmSummary, PotProofSummary) {
    let spend =
        complete_spend_confirmations(pot_storage, spend_fetcher, spend_limit, min_age_secs).await;
    let pot = complete_pot_beef_proofs(
        pot_storage,
        pot_fetcher,
        block_times,
        pot_limit,
        min_age_secs,
    )
    .await;
    (spend, pot)
}

/// Stitch a VERIFIED `bump_hex` into a stored pot BEEF for `txid`, trim the now
/// proven ancestry, and return the compacted BEEF bytes — or `None` on any
/// parse/serialize failure (fail-closed; the caller retries). The result is
/// re-checked at the storage layer before it overwrites anything.
/// The hex of a tx's OWN bump (its `bump_index`), never `find_bump` (review
/// LOW-1): `Beef::find_bump` returns the first bump whose path CONTAINS the
/// txid as any leaf hash — which can be a stale orphan bump, or a bump where
/// the txid is only a sibling. The tx's `bump_index` is the proof that
/// actually anchors it.
///
/// Read by streaming folds over the stored bytes (one element in hand, no
/// `Beef` built: NL-6); bytes that do not parse carry no bump.
pub(crate) fn own_bump_hex(stored_beef: &[u8], txid: &str) -> Option<String> {
    beef_limits::own_bump(stored_beef, txid).map(|bump| bump.to_hex())
}

pub(crate) fn stitch_and_trim_pot_beef(
    txid: &str,
    stored_beef: &[u8],
    bump_hex: &str,
) -> Option<Vec<u8>> {
    use bsv_rs::transaction::Beef;

    // The subject ALONE (`subject_from_beef`, nothing linked): a proven
    // subject needs no ancestry, and `to_beef` below writes the subject with
    // its new BUMP and nothing under it (what the trim would leave of a linked
    // read). A stored row that reads at all stitches; one whose bytes do not
    // read is `None`, logged by the caller (the stored-rows reader names such
    // a row before a deploy).
    let mut tx =
        beef_limits::subject_from_beef(stored_beef, Some(txid), &beef_limits::STORED_BEEF_LIMITS)
            .ok()?;
    tx.merkle_path = Some(
        beef_limits::merkle_path_from_hex(bump_hex, beef_limits::COURIER_PROOF_MAX_BYTES).ok()?,
    );
    let proven_beef = tx.to_beef(true).ok()?;

    // Trim: BFS from tips, drop ancestry now reachable only through a proven tx.
    let mut beef = Beef::from_binary(&proven_beef).ok()?;
    beef.trim_known_proven();
    let compacted = beef.to_binary();

    // Guard: the compacted BEEF must still prove txid's own tx — otherwise the
    // trim went wrong; return None so nothing is written.
    let proves = Beef::from_binary(&compacted)
        .ok()
        .and_then(|b| {
            b.find_txid(txid)
                .map(bsv_rs::transaction::BeefTx::has_proof)
        })
        .unwrap_or(false);
    if proves {
        Some(compacted)
    } else {
        None
    }
}

// ============================================================================
// pot_records spend-confirmation chaser (#186)
// ============================================================================

/// The WoC spent-endpoint URL for an outpoint. PINNED BY TEST: the correct
/// route is `/tx/{txid}/{vout}/spent` — the same shape the app-layer's proven
/// reader uses (`low-app-layer routes.rs spent_any_resolve`). The plausible
/// `/tx/{txid}/out/{vout}/spent` variant DOES NOT EXIST on WoC (router 404,
/// live-probed 2026-08-18): shipping it made every hint read as the semantic
/// "not spent" and the reconcile leg died silently — the reason this is a
/// pure, unit-pinned function and not an inline format!.
fn woc_spent_url(woc_base: &str, txid: &str, vout: u32) -> String {
    format!("{woc_base}/tx/{txid}/{vout}/spent")
}

/// A well-formed 64-hex spender txid, lowercased — refusing the OUTPOINT's
/// own txid (an indexer echoing the queried txid back must never become a
/// self-hint; a tx cannot spend its own output in the same tx anyway, so a
/// same-txid answer is provider noise by construction).
fn well_formed_spender(candidate: Option<&str>, outpoint_txid: &str) -> Option<String> {
    candidate
        .map(str::to_lowercase)
        .filter(|t| t.len() == 64 && t.bytes().all(|b| b.is_ascii_hexdigit()))
        .filter(|t| !t.eq_ignore_ascii_case(outpoint_txid))
}

/// BananaBlocks `…/txo/{txid}/{vout}/spend` (live-verified 2026-08-18):
/// 200 `{"spent":true,"spentTxid":"…"}` = hint; 200 `{"spent":false,…}` =
/// no spender this indexer can see; 404 `Transaction not found` = it does not
/// know the tx at all ⇒ no hint. A 2xx claiming spent WITHOUT a well-formed
/// `spentTxid` is schema drift ⇒ FAULT (never "no hint"); any other status is
/// a fault.
fn parse_bananablocks_spend_body(
    status: u16,
    body: &str,
    outpoint_txid: &str,
) -> Result<Option<String>, String> {
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}"));
    }
    let v: serde_json::Value = serde_json::from_str(body).map_err(|e| format!("bad json: {e}"))?;
    match v.get("spent").and_then(serde_json::Value::as_bool) {
        Some(false) => Ok(None),
        Some(true) => {
            well_formed_spender(v.get("spentTxid").and_then(|t| t.as_str()), outpoint_txid)
                .map(Some)
                .ok_or_else(|| excerpt("2xx spent:true without a well-formed spentTxid", body))
        }
        None => Err(excerpt(
            "2xx without a boolean `spent` (schema drift?)",
            body,
        )),
    }
}

/// Bitails `…/tx/{txid}/output/{vout}/spent`. The endpoint 500s at the time
/// of writing (2026-08-18) — a 5xx is a plain FAULT so the rung self-heals
/// when Bitails fixes it. Healthy-shape expectations follow the app-layer's
/// `parse_bitails_unspent` (`{"spent": bool, …}`); the spender is accepted
/// from `spentTxid` or `spentIn.txid`, and a spent:true answer carrying
/// neither is drift ⇒ FAULT (self-announcing, per the finding-7 rule).
#[allow(dead_code)] // RETIRED rung (2026-09-04, Bitails pruned mode) — kept for its pins
fn parse_bitails_spend_body(
    status: u16,
    body: &str,
    outpoint_txid: &str,
) -> Result<Option<String>, String> {
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}"));
    }
    let v: serde_json::Value = serde_json::from_str(body).map_err(|e| format!("bad json: {e}"))?;
    match v.get("spent").and_then(serde_json::Value::as_bool) {
        Some(false) => Ok(None),
        Some(true) => {
            let candidate = v.get("spentTxid").and_then(|t| t.as_str()).or_else(|| {
                v.get("spentIn")
                    .and_then(|s| s.get("txid"))
                    .and_then(|t| t.as_str())
            });
            well_formed_spender(candidate, outpoint_txid)
                .map(Some)
                .ok_or_else(|| excerpt("2xx spent:true without a well-formed spender", body))
        }
        None => Err(excerpt(
            "2xx without a boolean `spent` (schema drift?)",
            body,
        )),
    }
}

/// WhatsOnChain `…/tx/{txid}/{vout}/spent`: 404 is the endpoint's SEMANTIC
/// "no spend this indexer can see" ⇒ no hint. A 2xx MUST carry a well-formed
/// spender `txid` — a 2xx with a missing/garbled/non-hex value is a FAULT,
/// never "no hint" (the unknown-must-not-read-as-fine rule). Any other
/// status is a fault.
fn parse_woc_spend_body(
    status: u16,
    body: &str,
    outpoint_txid: &str,
) -> Result<Option<String>, String> {
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}"));
    }
    let v: serde_json::Value = serde_json::from_str(body).map_err(|e| format!("bad json: {e}"))?;
    well_formed_spender(v.get("txid").and_then(|t| t.as_str()), outpoint_txid)
        .map(Some)
        .ok_or_else(|| {
            excerpt(
                "2xx without a well-formed spender txid (schema drift?)",
                body,
            )
        })
}

/// Char-boundary-safe body excerpt for fault messages: a multibyte char
/// straddling the cut must shorten the excerpt, never panic the tick.
fn excerpt(prefix: &str, body: &str) -> String {
    let mut cut = body.len().min(120);
    while !body.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{prefix}: {}", &body[..cut])
}

/// BananaBlocks spend-lookup URL. PINNED BY TEST: `/txo/{txid}/{vout}/spend`
/// (live-probed 2026-08-18; the `_`/`:`-joined outpoint forms 400).
fn bananablocks_spend_url(base: &str, txid: &str, vout: u32) -> String {
    format!("{base}/txo/{txid}/{vout}/spend")
}

/// Bitails outpoint-spend URL, the shape the app-layer already queries.
/// RETIRED rung (2026-09-04): Bitails removed per-output spend data (pruned
/// mode); this endpoint answers 500 on every outpoint. Kept for its pin only.
#[allow(dead_code)]
fn bitails_spent_url(base: &str, txid: &str, vout: u32) -> String {
    format!("{base}/tx/{txid}/output/{vout}/spent")
}

/// BananaBlocks' WoC-compatible raw endpoint (`/tx/{txid}/hex`) — the third
/// content-addressed raw source (`fetch_raw_hex`).
fn bananablocks_tx_hex_url(base: &str, txid: &str) -> String {
    format!("{base}/tx/{txid}/hex")
}

fn bitails_tx_url(base: &str, txid: &str) -> String {
    format!("{base}/tx/{txid}")
}

/// Bitails `GET /tx/{txid}` → `outputs[vout]`: `spent: true` + a well-formed
/// `spentIn.txid` names the spender; `spent: false` is a clean negative;
/// anything else (`spent: ""` — pruned/unknown — a missing output, no
/// `outputs`) is "could not look" (a fault). Never "unspent" by absence.
/// Pruned Bitails' known answer for an output it keeps no spend data for: the
/// ladder still reads it as "could not look", the courier counters as `notfound`.
const BITAILS_PRUNED_NO_SPEND: &str = "no spend data for the output (Bitails pruned mode)";

fn parse_bitails_tx_spend_body(
    status: u16,
    body: &str,
    outpoint_txid: &str,
    vout: u32,
) -> Result<Option<String>, String> {
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}"));
    }
    let v: serde_json::Value = serde_json::from_str(body).map_err(|e| format!("bad json: {e}"))?;
    let out = v
        .get("outputs")
        .and_then(|o| o.as_array())
        .and_then(|arr| {
            arr.iter()
                .find(|o| o.get("index").and_then(|i| i.as_u64()) == Some(u64::from(vout)))
        })
        .ok_or_else(|| format!("tx body without output {vout}"))?;
    match out.get("spent").and_then(serde_json::Value::as_bool) {
        Some(false) => Ok(None),
        Some(true) => well_formed_spender(
            out.get("spentIn")
                .and_then(|s| s.get("txid"))
                .and_then(|t| t.as_str()),
            outpoint_txid,
        )
        .map(Some)
        .ok_or_else(|| {
            excerpt(
                "spent:true without a well-formed spentIn.txid (pruned?)",
                body,
            )
        }),
        None => Err(BITAILS_PRUNED_NO_SPEND.to_string()),
    }
}

/// BananaBlocks `GET /txo/{txid}/{vout}` → `script_pubkey` hex (the output's
/// locking script). A 404 = the index never saw the outpoint.
fn parse_bananablocks_txo_script(status: u16, body: &str) -> Result<Option<Vec<u8>>, String> {
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}"));
    }
    let v: serde_json::Value = serde_json::from_str(body).map_err(|e| format!("bad json: {e}"))?;
    let hex_script = v
        .get("script_pubkey")
        .and_then(|x| x.as_str())
        .ok_or_else(|| excerpt("2xx without script_pubkey (schema drift?)", body))?;
    let bytes = hex::decode(hex_script).map_err(|e| format!("script_pubkey hex: {e}"))?;
    if bytes.is_empty() {
        return Err("empty script_pubkey".to_string());
    }
    Ok(Some(bytes))
}

fn woc_script_history_url(woc_base: &str, scripthash_le_hex: &str) -> String {
    format!("{woc_base}/script/{scripthash_le_hex}/history")
}

fn bitails_script_history_url(base: &str, scripthash_le_hex: &str) -> String {
    format!("{base}/scripthash/{scripthash_le_hex}/history")
}

/// At most this many spender candidates from a script history (a pot's
/// history is `[funding, spender]`; more than a few means a reused script,
/// which this rung is not for).
pub const SCRIPT_HISTORY_MAX_CANDIDATES: usize = 3;

/// The scripthash a courier's script-history index is keyed by: sha256 of
/// the locking script, byte-reversed, lowercase hex (the Electrum
/// convention WoC and Bitails share).
pub fn scripthash_le_hex(locking_script: &[u8]) -> String {
    let mut h = bsv_rs::primitives::hash::sha256(locking_script);
    h.reverse();
    hex::encode(h)
}

/// A standard P2PKH locking script (`OP_DUP OP_HASH160 <20> OP_EQUALVERIFY
/// OP_CHECKSIG`) — a reused ADDRESS script whose history is long and shared;
/// the scripthash rung is for unique pot scripts, never for these.
pub fn is_p2pkh_script(script: &[u8]) -> bool {
    script.len() == 25
        && script[0] == 0x76
        && script[1] == 0xa9
        && script[2] == 0x14
        && script[23] == 0x88
        && script[24] == 0xac
}

/// The locking script of `txid`'s output `vout` from stored bytes — a BEEF
/// (the pot-beef store's shape) or a raw transaction — verified to be that
/// txid's; `None` when the bytes do not parse, name another tx, or lack the
/// output.
pub fn funding_output_script(bytes: &[u8], txid: &str, vout: u32) -> Option<Vec<u8>> {
    let tx = beef_limits::subject_from_beef(bytes, Some(txid), &beef_limits::STORED_BEEF_LIMITS)
        .or_else(|_| Transaction::from_binary(bytes))
        .ok()?;
    if !tx.id().eq_ignore_ascii_case(txid) {
        return None;
    }
    Some(tx.outputs.get(vout as usize)?.locking_script.to_binary())
}

/// PURE: the spender candidates a script history names — every txid other
/// than the funding tx, newest first, deduped, capped — from a list of
/// (txid, height-or-0) rows. `None` when the history is exactly the funding
/// tx (a clean "no other tx").
pub fn script_history_candidates(
    rows: &[(String, u64)],
    funding_txid: &str,
) -> Option<Vec<String>> {
    let mut out: Vec<(u64, String)> = Vec::new();
    for (txid, height) in rows {
        let t = txid.to_lowercase();
        if t.len() != 64
            || !t.bytes().all(|b| b.is_ascii_hexdigit())
            || t.eq_ignore_ascii_case(funding_txid)
        {
            continue;
        }
        if !out.iter().any(|(_, x)| *x == t) {
            out.push((*height, t));
        }
    }
    if out.is_empty() {
        return None;
    }
    out.sort_by_key(|x| std::cmp::Reverse(x.0));
    Some(
        out.into_iter()
            .map(|(_, t)| t)
            .take(SCRIPT_HISTORY_MAX_CANDIDATES)
            .collect(),
    )
}

/// WoC `GET /script/{h}/history` → `[{"tx_hash","height"},…]` (an empty list
/// is a script the index never saw = no other tx).
fn parse_woc_script_history(
    status: u16,
    body: &str,
    funding_txid: &str,
) -> Result<Option<Vec<String>>, String> {
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}"));
    }
    let v: serde_json::Value = serde_json::from_str(body).map_err(|e| format!("bad json: {e}"))?;
    let arr = v
        .as_array()
        .or_else(|| v.get("result").and_then(|r| r.as_array()))
        .ok_or_else(|| excerpt("2xx without a history list (schema drift?)", body))?;
    let rows: Vec<(String, u64)> = arr
        .iter()
        .filter_map(|e| {
            let t = e.get("tx_hash").or_else(|| e.get("txid"))?.as_str()?;
            let h = e
                .get("height")
                .and_then(|h| h.as_i64())
                .map_or(0, |h| h.max(0) as u64);
            Some((t.to_string(), h))
        })
        .collect();
    Ok(script_history_candidates(&rows, funding_txid))
}

/// Bitails `GET /scripthash/{h}/history` → `{"scripthash","history":[{"txid",
/// "blockheight"?,…}]}`.
fn parse_bitails_script_history(
    status: u16,
    body: &str,
    funding_txid: &str,
) -> Result<Option<Vec<String>>, String> {
    if status == 404 {
        return Ok(None);
    }
    if !(200..300).contains(&status) {
        return Err(format!("HTTP {status}"));
    }
    let v: serde_json::Value = serde_json::from_str(body).map_err(|e| format!("bad json: {e}"))?;
    let arr = v
        .get("history")
        .and_then(|h| h.as_array())
        .ok_or_else(|| excerpt("2xx without a history list (schema drift?)", body))?;
    let rows: Vec<(String, u64)> = arr
        .iter()
        .filter_map(|e| {
            let t = e.get("txid")?.as_str()?;
            let h = e
                .get("blockheight")
                .or_else(|| e.get("height"))
                .and_then(|h| h.as_i64())
                .map_or(0, |h| h.max(0) as u64);
            Some((t.to_string(), h))
        })
        .collect();
    Ok(script_history_candidates(&rows, funding_txid))
}

/// TRUE iff `raw_hex` parses to a tx with an input consuming exactly
/// `txid:vout`. Pure so the conjunction (txid match AND vout match, txid
/// case-insensitive, coinbase `source_txid: None` never matches) is
/// unit-pinned against real bytes — the caller's content-addressing already
/// guarantees WHOSE bytes these are; this decides only what they spend.
pub(crate) fn tx_consumes_outpoint(raw_hex: &str, txid: &str, vout: u32) -> Result<bool, String> {
    let tx = Transaction::from_hex(raw_hex).map_err(|e| format!("spender parse: {e}"))?;
    let want = txid.to_lowercase();
    Ok(tx.inputs.iter().any(|i| {
        i.source_output_index == vout
            && i.source_txid
                .as_deref()
                .is_some_and(|t| t.eq_ignore_ascii_case(&want))
    }))
}

/// Assemble the ATOMIC BEEF for a displaced-in spender from the bytes the
/// reconcile just proved (content-addressed raw + chaintracks-verified bump),
/// so the store holds the same durable copy `output_spent` would have written
/// had the true spender been submitted — without it the displaced spend is
/// visible but its WIN stays unattributable (`/results`/leaderboard need
/// `spender_beef_hex`). Pure; any failure is the caller's cue to log and
/// proceed (the POINTER write is the money fix — this is enrichment).
pub(crate) fn assemble_spender_beef(
    raw_hex: &str,
    bump_hex: &str,
    txid: &str,
) -> Result<Vec<u8>, String> {
    let bump = beef_limits::merkle_path_from_hex(bump_hex, beef_limits::COURIER_PROOF_MAX_BYTES)
        .map_err(|e| format!("bump parse: {e}"))?;
    let raw = hex::decode(raw_hex).map_err(|e| format!("raw decode: {e}"))?;
    let mut beef = Beef::new();
    let bump_index = beef.merge_bump(bump);
    beef.merge_raw_tx(raw, Some(bump_index));
    beef.to_binary_atomic(txid)
        .map_err(|e| format!("beef serialize: {e}"))
}

/// PURE: the source txids of a raw transaction (hex) — the next frontier of a
/// service-backed ancestry walk. Malformed raw → Err.
pub(crate) fn raw_input_txids(raw_hex: &str) -> Result<Vec<String>, String> {
    let tx = Transaction::from_hex(raw_hex).map_err(|e| format!("raw parse: {e}"))?;
    let mut out = Vec::new();
    for input in &tx.inputs {
        if let Some(src) = input.source_txid.as_deref() {
            let src = src.to_ascii_lowercase();
            if !out.contains(&src) {
                out.push(src);
            }
        }
    }
    Ok(out)
}

/// One resolved ancestry entry: the tx's raw hex and, when it is MINED, its
/// chaintracks-verified bump (hex). An unmined entry carries `None` and every
/// one of its inputs must appear as another entry (BRC-62).
pub(crate) type AncestryEntry = (String, String, Option<String>);

/// PURE: assemble an atomic BEEF for `subject` from resolved ancestry entries
/// — the server-side twin of the reference toolbox's `getBeefForTransaction`
/// (wallet-toolbox: proven → raw + bump, else raw + recurse into inputs, else
/// services). Refuses (Err) any set that is not BRC-62 VALID: an unmined entry
/// whose input is absent, a bump that does not cover its tx — a partial BEEF
/// is never served (the client's fallback rung would trust it as complete).
pub(crate) fn assemble_ancestry_beef(
    subject: &str,
    entries: &[AncestryEntry],
) -> Result<Vec<u8>, String> {
    let mut beef = Beef::new();
    for (txid, raw_hex, bump_hex) in entries {
        let raw = hex::decode(raw_hex).map_err(|e| format!("{txid}: raw decode: {e}"))?;
        let bump_index = match bump_hex {
            Some(b) => {
                let bump =
                    beef_limits::merkle_path_from_hex(b, beef_limits::COURIER_PROOF_MAX_BYTES)
                        .map_err(|e| format!("{txid}: bump parse: {e}"))?;
                Some(beef.merge_bump(bump))
            }
            None => None,
        };
        beef.merge_raw_tx(raw, bump_index);
    }
    if beef.find_txid(subject).is_none() {
        return Err(format!("subject {subject} not among the resolved entries"));
    }
    if !beef.is_valid(false) {
        return Err("resolved ancestry is not a valid BEEF (an unmined entry lacks a source, or a bump does not cover its tx)".to_string());
    }
    beef.to_binary_atomic(subject)
        .map_err(|e| format!("beef serialize: {e}"))
}

/// Bounds for the unmined-ancestry walk: a JOIN under a deep no-block stretch
/// carried 17 unproven legs in the loop-2 fleet; a walk past this is a
/// courier-cost problem, not a serving problem — refuse, never serve partial.
pub(crate) const ANCESTRY_MAX_TXS: usize = 24;
pub(crate) const ANCESTRY_MAX_DEPTH: usize = 8;

impl ChainProofFetcher {
    /// `/beef-any` for an UNMINED txid (loop-3 hardening, 2026-09-06): the raw
    /// through the couriers, then its inputs — each mined source closes its
    /// branch with a chaintracks-verified bump, each unmined source is walked
    /// in turn — bounded by [`ANCESTRY_MAX_TXS`] / [`ANCESTRY_MAX_DEPTH`],
    /// assembled and VALIDATED by [`assemble_ancestry_beef`]. Err names the
    /// first thing the couriers could not serve; nothing partial is returned.
    /// An ancestry holding a transaction of the unlisted form
    /// (`overlay_engine::unlisted_form`) with no verified path is an Err too:
    /// the route answers it as any ancestry it cannot serve.
    pub(crate) async fn assemble_unmined_beef(&self, txid: &str) -> Result<Vec<u8>, String> {
        let subject = txid.to_ascii_lowercase();
        let mut entries: Vec<AncestryEntry> = Vec::new();
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut frontier: std::collections::VecDeque<(String, usize)> =
            std::collections::VecDeque::new();
        frontier.push_back((subject.clone(), 0));
        while let Some((id, depth)) = frontier.pop_front() {
            if !seen.insert(id.clone()) {
                continue;
            }
            if entries.len() >= ANCESTRY_MAX_TXS {
                return Err(format!(
                    "ancestry budget exceeded ({ANCESTRY_MAX_TXS} txs) at {id}"
                ));
            }
            if depth > ANCESTRY_MAX_DEPTH {
                return Err(format!(
                    "ancestry depth exceeded ({ANCESTRY_MAX_DEPTH}) at {id}"
                ));
            }
            let raw_hex = self
                .fetch_raw_hex(&id)
                .await
                .map_err(|e| format!("{id}: raw unavailable via the couriers ({e:?})"))?;
            let of_the_form = hex::decode(&raw_hex)
                .is_ok_and(|raw| overlay_engine::unlisted_form::is_unlisted_form(&raw));
            // An ancestor of exactly 64 bytes is never closed by a proof (the
            // size of a merkle inner node, CVE-2017-12842; bsv-rs 0.8.15,
            // GHSA-jjhc-7hvh-c3hm): its path is not asked for, it is carried
            // as an unproven transaction and its own sources are walked.
            let ambiguous = overlay_engine::beef_limits::hex_is_ambiguous_merkle_leaf(&raw_hex);
            let bump = if id == subject || ambiguous {
                None // the caller established the subject is unmined
            } else {
                // #451 slice B: an ancestor Arcade still shows SEEN may be mined (the couriers know): ask them all,
                // else this walk treats a proven ancestor as a branch to keep walking (the delta-verify's LOW-A)
                self.fetch_verified_proof_exhaustive(&id)
                    .await
                    .map_err(|e| format!("{id}: proof read fault ({e})"))?
            };
            let closes_branch = bump.is_some();
            if of_the_form && !closes_branch {
                return Err(format!(
                    "{id}: a transaction of this form is served only with its merkle path (GHSA-hv77-8rpq-h6j9)"
                ));
            }
            entries.push((id.clone(), raw_hex.clone(), bump));
            if !closes_branch {
                for src in raw_input_txids(&raw_hex)? {
                    if !seen.contains(&src) {
                        frontier.push_back((src, depth + 1));
                    }
                }
            }
        }
        assemble_ancestry_beef(&subject, &entries)
    }
}

/// Tally of one pot-spend confirmation pass (logged by the cron / returned by
/// the admin route).
// NOTE: not `Copy` — `sample` is a Vec (observability only).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SpendConfirmSummary {
    /// Spent-but-unconfirmed pot rows scanned this tick.
    pub scanned: usize,
    /// Rows UPGRADED to `spentConfirmed = 1` this tick (the spending tx's bump
    /// verified against chaintracks).
    pub confirmed: usize,
    /// Rows whose spending tx is not yet verifiably mined — left unconfirmed,
    /// retried next tick (fail-closed).
    pub still_unconfirmed: usize,
    /// Rows skipped because the per-tick fetch budget was exhausted — retried
    /// next tick. NOTE: [`AncestorFetcher::verified_proof_for`] folds
    /// budget-exhausted and unmined into a single `None`, so this counter is
    /// structurally 0 here (matching [`PotProofSummary::fetch_failed`], which
    /// is likewise not separately observable); such candidates are counted
    /// under `still_unconfirmed`. Kept for shape parity + future use.
    pub fetch_failed: usize,
    /// bsv-low#304 gate M-5: proof/header READ FAULTS
    /// (`verified_proof_for_detailed` → `Err`, e.g. a chaintracks call
    /// starved at the invocation's subrequest wall) — retried next tick,
    /// counted SEPARATELY from `still_unconfirmed` so a starved tick is
    /// visible instead of masquerading as "not mined yet".
    pub tracker_faults: usize,
    /// bsv-low#301: rows whose confirmed CAS write MISSED — the spend
    /// pointer moved between the candidate read and the write (a racing
    /// displacement, reorg class included), so the guarded write was a
    /// NO-OP. Never confirmed on the stale read; the row is either still
    /// unconfirmed (→ re-surfaced by the next tick's candidate scan) or
    /// was confirmed by the competing writer (terminal, correct).
    pub cas_missed: usize,
    /// bsv-low#301 gate M2: CAS writes that ERRORED (storage/driver fault —
    /// distinct from a guard miss). Load-bearing observability:
    /// `confirm_spend_cas_sql` is the codebase's first `RETURNING` through
    /// the worker-rs D1 driver, so a driver that rejected the statement
    /// would fail EVERY row — without this counter that failure mode would
    /// be silent (confirmed=0, cas_missed=0, only per-row logs). A total-
    /// RETURNING failure now self-announces as `scanned > 0 && confirmed
    /// == 0 && cas_errors > 0`. Rows are retried next tick (still
    /// unconfirmed candidates), fail-safe.
    pub cas_errors: usize,
    /// THE 64-BYTE RULE (lane COINBASE-100, Part C): rows whose spender's
    /// bytes, held by this pass (the stored BEEF read for the verdict group,
    /// or the displacement's binding raw), are a transaction of exactly 64
    /// bytes: nothing confirmed or displaced on a path's word.
    pub ambiguous_refused: usize,
    /// Rows DISPLACED this tick (the 2026-08-18 index reconcile): the recorded
    /// spend pointer was a CLAIM that never verifiably mined (e.g. a parked
    /// non-final refund a client re-submitted), while the chain's ACTUAL
    /// spender — input-bound to the outpoint and chaintracks-verified mined —
    /// was a different tx. The pointer now names the true spender with
    /// `spentConfirmed = 1` (the existing last-confirmed-wins arm).
    pub displaced: usize,
    /// Reconcile pipelines ENTERED this tick — an `Ok(None)` row the chaser
    /// asked the chain about, whatever the outcome. Bounded by
    /// `DISPLACE_CAP_PER_TICK`.
    pub displace_attempts: usize,
    /// Reconcile pipeline REFUSALS + READ FAULTS: hint/raw/proof transport
    /// faults, plus hints that FAILED the content-addressed input binding (a
    /// lying or garbled indexer answer — refused, logged, never written).
    pub displace_faults: usize,
    /// bsv-low #986 (FIX-986): VERDICT GROUPS latched this tick onto rows this pass confirmed or displaced that
    /// carried none for their live pointer, classified from the spender's held BEEF (the chase) or the proven
    /// bytes in hand (the displacement), under the pointer CAS (`mark_verdict_for_spender`).
    pub verdicts: usize,
    /// OWED-1282: confirmed pot spends whose spender's bytes this pass fetched, hash-checked and stored.
    pub spender_bytes: usize,
    /// OBSERVABILITY ONLY (bounded to 5): the spending txids actually sampled
    /// this tick. Lets an operator check the candidates against a block explorer
    /// to tell "the chaser is broken" from "this backlog is genuinely
    /// unconfirmable" (e.g. a 0-conf spend that was later superseded and never
    /// mined, so no proof will ever exist). Never used for control flow.
    pub sample: Vec<String>,
}

/// Per-tick cap on reconcile pipelines entered from the chaser's `Ok(None)`
/// arm. Honest worst-case subrequest accounting PER ENTRY: 1 hint + up to 2
/// raw-provider hits + the proof leg's own budgeted ladder — every HTTP leg
/// draws from the fetcher's shared per-tick budget (hint and raw each charge
/// one unit; the proof leg charges as it always did), so a large
/// unconfirmable backlog cannot turn the reconcile into a courier hammer and
/// the pinned budget-0 ⇒ chaintracks-only property still holds. Candidates
/// are RANDOM-sampled upstream, so a capped tick still converges across
/// ticks.
const DISPLACE_CAP_PER_TICK: usize = 4;

/// OWED-1282: the confirmed spenders' raws one pass may ask the couriers for (each one budget unit), the spends this
/// pass confirmed first, then the rows confirmed earlier that still lack them.
const SPENDER_BYTES_CAP_PER_TICK: usize = 4;

/// OWED-1282: store `spender`'s raw as the index stores a spender's bytes (its atomic BEEF under its own txid, with
/// `bump_hex` when its proof is in hand), only when the bytes hash to `spender`. `Some` when the write was made: the
/// spender's facts as those bytes give them (its size; its fee is not in a lone raw). A refusal or a fault is logged
/// and never blocks the caller's pointer. A spender of the unlisted form (`overlay_engine::unlisted_form`) is stored
/// only with its path: with none in hand nothing is written and the answer is `None`.
async fn store_spender_raw(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    spender: &str,
    raw_hex: &str,
    bump_hex: Option<&str>,
) -> Option<overlay_discovery::tx_facts::TxFacts> {
    let Some(tx) = Transaction::from_hex(raw_hex)
        .ok()
        .filter(|tx| tx.id().eq_ignore_ascii_case(spender))
    else {
        push_log(&format!(
            "[spender-bytes] {spender}: the served raw is not that transaction, not stored"
        ));
        return None;
    };
    let raw = tx.to_binary();
    let of_the_form = overlay_engine::unlisted_form::is_unlisted_form(&raw);
    let facts = overlay_discovery::tx_facts::TxFacts {
        size_bytes: raw.len() as u64,
        fee_sats: None,
    };
    let unproven = || {
        let mut beef = Beef::new();
        beef.merge_raw_tx(raw, None);
        beef.to_binary_atomic(spender).map_err(|e| e.to_string())
    };
    // THE 64-BYTE RULE: a path is no proof of a transaction of exactly 64 bytes, so none is stored with it.
    let beef = bump_hex
        .filter(|_| !beef_limits::hex_is_ambiguous_merkle_leaf(raw_hex))
        .and_then(|bump| assemble_spender_beef(raw_hex, bump, spender).ok())
        .map_or_else(unproven, Ok);
    if of_the_form
        && !beef
            .as_ref()
            .is_ok_and(|beef| beef_limits::has_proof(beef, spender))
    {
        push_log(&format!(
            "[spender-bytes] {spender}: a transaction of this form is stored only with its merkle path (GHSA-hv77-8rpq-h6j9), not stored"
        ));
        return None;
    }
    let stored = match beef {
        Ok(beef) => pot_storage
            .store_beef(spender, &beef)
            .await
            .map_err(|e| e.to_string()),
        Err(e) => Err(e),
    };
    match &stored {
        Ok(()) => push_log(&format!("[spender-bytes] {spender} stored")),
        Err(e) => push_log(&format!("[spender-bytes] {spender} not stored: {e}")),
    }
    stored.ok().map(|()| facts)
}

/// OWED-1282: the bytes of the CONFIRMED pot spends the index holds none of: the spends this pass just confirmed
/// (`confirmed_now`, each with its verified bump), then rows confirmed by any road earlier, which no chase ever looks
/// at again (the unmeasured-payouts set, `find_spender_payouts_unlatched`: a spent pot leaves it once its spender's
/// bytes are read). At most [`SPENDER_BYTES_CAP_PER_TICK`] raws a pass, after the chase and the reconcile, so only
/// budget they left is spent; a row is read only while a place is left.
///
/// A spend this pass confirmed is read whole first: the chase's candidate carries the pointer alone on D1 (no lock
/// kind, no params: `pot_spent_unconfirmed_sql`), so a hop is told from a pot only by that read.
async fn store_confirmed_spender_bytes(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    fetcher: &dyn AncestorFetcher,
    limit: u64,
    confirmed_now: Vec<(String, u32, String)>,
    summary: &mut SpendConfirmSummary,
) {
    let mut asked = std::collections::HashSet::new();
    for (txid, vout, bump) in confirmed_now {
        if asked.len() >= SPENDER_BYTES_CAP_PER_TICK {
            return;
        }
        if let Ok(Some(rec)) = pot_storage.get_spent_status(&txid, vout).await {
            store_one_spenders_bytes(pot_storage, fetcher, &rec, Some(&bump), &mut asked, summary)
                .await;
        }
    }
    if asked.len() >= SPENDER_BYTES_CAP_PER_TICK {
        return;
    }
    let earlier = match pot_storage.find_spender_payouts_unlatched(limit).await {
        Ok(earlier) => earlier,
        Err(e) => {
            push_log(&format!("[spender-bytes] candidate scan failed: {e}"));
            return;
        }
    };
    for rec in earlier {
        if asked.len() >= SPENDER_BYTES_CAP_PER_TICK {
            return;
        }
        store_one_spenders_bytes(pot_storage, fetcher, &rec, None, &mut asked, summary).await;
    }
}

/// One row of [`store_confirmed_spender_bytes`]: a confirmed covenant pot whose spender's bytes the index lacks has
/// the raw fetched from the couriers' ladder bound to the outpoint (`spender_binding_raw`, one place of the pass
/// whatever it answers, the ask for a path the bytes are stored only with included) and stored hash-checked. Then THE POT'S OWN ROW IS WRITTEN, so its seats are told: the bytes'
/// write marks nobody (a `pot_beefs` row under the spender's txid names no party of a pot), and a seat's judgement
/// reads those bytes. Where the row carries no current verdict and the bytes classify, that write is the verdict
/// group under the pointer CAS; where no verdict is written (already current, the row not decoded, no exit matched,
/// the latch faulted) it is the spender's facts under the same CAS (`store_spender_facts`, the write the door's spend
/// hook makes). Either is an UPDATE of `pot_records`, which the shipped `owed_dirty_pot_records_update` trigger marks
/// `("pot", "<pot>:<vout>")` for the pot's parties and the markers of the hops it spent, and whose storage method
/// notes that pair for the publish. A seat bound to the pot by its verified hop marker and the pot's committed key
/// alone (no filing, its hop no index row) is marked under the same pair by
/// `owed_dirty_pot_records_update_bound_seats` (SEAT-MARK-1282, bsv-low #1282).
async fn store_one_spenders_bytes(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    fetcher: &dyn AncestorFetcher,
    rec: &overlay_discovery::pot::storage::PotRecord,
    bump: Option<&str>,
    asked: &mut std::collections::HashSet<String>,
    summary: &mut SpendConfirmSummary,
) {
    let Some(spender) = rec
        .spending_txid
        .as_deref()
        .filter(|_| rec.spent_confirmed && rec.lock_kind.as_deref() == Some("covenant"))
    else {
        return;
    };
    if asked.contains(spender) || !matches!(pot_storage.has_beef(spender).await, Ok(false)) {
        return;
    }
    asked.insert(spender.to_string());
    let raw = match fetcher
        .spender_binding_raw(spender, &rec.txid, rec.output_index)
        .await
    {
        Ok(Some(raw)) => raw,
        Ok(None) => return,
        Err(e) => {
            push_log(&format!(
                "[spender-bytes] {spender} raw unavailable (retried next pass): {e}"
            ));
            return;
        }
    };
    // A spender of the unlisted form is stored only with its path (`store_spender_raw`). One confirmed in an earlier
    // pass has none in hand: the ladder is asked for it in this same place, on the pass's own budget. Every rung is
    // asked: the spend is confirmed, so a broadcaster's "held unmined" word is behind the chain.
    let mut proven = None;
    if bump.is_none()
        && hex::decode(&raw).is_ok_and(|raw| overlay_engine::unlisted_form::is_unlisted_form(&raw))
    {
        proven = match fetcher.verified_proof_for_exhaustive(spender).await {
            Ok(proven) => proven,
            Err(e) => {
                push_log(&format!(
                    "[spender-bytes] {spender} path unavailable (retried next pass): {e}"
                ));
                return;
            }
        };
    }
    let bump = bump.or(proven.as_deref());
    let Some(facts) = store_spender_raw(pot_storage, spender, &raw, bump).await else {
        return;
    };
    summary.spender_bytes += 1;
    let group = if has_current_verdict(rec) {
        None
    } else {
        stored_spend_verdict(pot_storage, rec, spender).await
    };
    if let Some(group) = group {
        match pot_storage
            .mark_verdict_for_spender(
                &rec.txid,
                rec.output_index,
                spender,
                group.write_concluded(),
            )
            .await
        {
            Ok(()) => {
                summary.verdicts += 1;
                return;
            }
            Err(e) => push_log(&format!(
                "[spender-bytes] {}:{} verdict write failed (the backfill retries): {e}",
                rec.txid, rec.output_index
            )),
        }
    }
    if let Err(e) = pot_storage
        .store_spender_facts(&rec.txid, rec.output_index, spender, facts)
        .await
    {
        push_log(&format!(
            "[spender-bytes] {}:{} facts write failed, its seats are told by the pot's next write: {e}",
            rec.txid, rec.output_index
        ));
    }
}

/// Confirm 0-conf pot spends in the LOW `pot_records` landing-proof store
/// (#186).
///
/// LOW settles submit 0-conf (no merkle bump at submit time), so `mark_spent`
/// records `spent = 1, spentConfirmed = 0` and nothing ever upgrades it — the
/// overlay's SPV-confirmed wallet-credit tier goes unrealized. This pass, run
/// in the SAME completion tick as the BEEF proof passes, chases each such row:
/// fetch + chaintracks-verify the SPENDING tx's bump
/// ([`AncestorFetcher::verified_proof_for`] — the raw-free, budget-bounded
/// path), and on a verified `Some` latch `spentConfirmed = 1` via
/// [`PotStorage::mark_spent`](overlay_discovery::pot::storage::PotStorage::mark_spent) with `confirmed = true` (an UPGRADE that never
/// downgrades a confirmed row).
///
/// FAIL-CLOSED: a spend the fetcher can't verify against chaintracks is left
/// unconfirmed (retried next tick), NEVER latched on a courier's word. Bounded
/// by `limit`.
///
/// # #301: the confirmed write is a GUARDED CAS (the #284 MEDIUM-2 sibling)
///
/// The candidate read and the confirmed write are separated by awaits (the
/// proof fetch), so the write goes through
/// [`PotStorage::mark_confirmed_for_spender`](overlay_discovery::pot::storage::PotStorage::mark_confirmed_for_spender) — conditional on the row's
/// spend pointer STILL being the spender the proof was verified FOR
/// (`WHERE … AND spendingTxid = ?`, the `verdict_cas_sql` idiom). Pre-#301
/// the unguarded `mark_spent(confirmed = true)` re-wrote the pointer from
/// the STALE read: a reorg-confirmed S2 landing in the window was RESET
/// back to S1, and nothing ever re-chased it (this pass's candidate query
/// only surfaces `spentConfirmed = 0` rows).
///
/// A CAS MISS (counted `cas_missed`) leaves the row untouched, and NO
/// explicit re-chase hook is needed — the normal candidate selection
/// covers both miss shapes:
/// - pointer moved to an UNCONFIRMED S2 (an `output_spent` last-writer
///   displacement): the row still matches `spent = 1 AND spentConfirmed =
///   0`, so [`PotStorage::find_spent_unconfirmed`](overlay_discovery::pot::storage::PotStorage::find_spent_unconfirmed) re-surfaces it and the
///   next tick chases the CURRENT pointer (the displacement restamped
///   `spentAt`, so the #228 push-first age gate re-applies to S2 —
///   correct: it is S2's push window now);
/// - pointer moved to a CONFIRMED S2 (the reorg class): the row left the
///   candidate set BECAUSE a competing chaintracks-verified confirm
///   landed — a terminal, correct state with nothing to re-chase.
///
/// Accepted residual (deliberate): the pre-#301 behaviour re-asserted a
/// fresh-SPV-verified S1 over a racing unconfirmed displacement in the
/// same tick; under the CAS that defers to the NEXT tick, which chases
/// the CURRENT pointer instead. If the displacing claim never proves, the
/// row is simply re-chased forever (bounded, RANDOM-sampled) — the
/// fail-safe direction, and the pointer is last-writer-wins among
/// unconfirmed claims by design (`mark_spent` trait doc). The reorg-reset
/// harm this closes (a silently reverted confirmed pointer that nothing
/// re-visits) outweighs the one-tick confirm delay.
pub async fn complete_spend_confirmations(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    fetcher: &dyn AncestorFetcher,
    limit: u64,
    min_age_secs: u64,
) -> SpendConfirmSummary {
    let mut summary = SpendConfirmSummary::default();

    let candidates = match pot_storage
        .find_spent_unconfirmed(limit, min_age_secs)
        .await
    {
        Ok(c) => c,
        Err(e) => {
            push_log(&format!("[spend-confirm] candidate scan failed: {e}"));
            return summary;
        }
    };
    summary.scanned = candidates.len();

    // ── PHASE 1: the primary pointer chase (unchanged semantics). Rows whose
    // recorded pointer is not verifiably mined are ALSO collected (up to the
    // cap) for phase 2's reconcile — which runs strictly AFTER this loop so
    // the reconcile can only spend budget the primary credit-anchor chase
    // left over (the M-5 starvation ordering).
    let mut displace_candidates: Vec<overlay_discovery::pot::storage::PotRecord> = Vec::new();
    // OWED-1282: the spends this pass confirms, with their verified bumps: their bytes are looked at after phase 2.
    let mut confirmed_now: Vec<(String, u32, String)> = Vec::new();
    for rec in candidates {
        // A spent row always carries a spending txid; skip defensively if not.
        let Some(spending_txid) = rec.spending_txid.as_deref() else {
            continue;
        };
        if summary.sample.len() < 5 {
            summary.sample.push(spending_txid.to_string());
        }

        // PROOF-ONLY fetch + chaintracks-verify: the fetcher returns a bump
        // ONLY once its root is verified against our PoW-anchored header source;
        // unmined / unverifiable / budget-exhausted → `Ok(None)` (retry),
        // never a positive. A READ FAULT (`Err` — chaintracks/transport,
        // incl. a starved subrequest at the tick's wall) is surfaced +
        // counted separately (bsv-low#304 gate M-5): this pass is the
        // independent CREDIT ANCHOR, and a silent starvation here would be
        // indistinguishable from "chain says not yet".
        match fetcher.verified_proof_for_detailed(spending_txid).await {
            Err(e) => {
                summary.tracker_faults += 1;
                push_log(&format!(
                    "[spend-confirm] {spending_txid} proof/header READ FAULT (subrequest wall?) — retrying, NOT a chain verdict: {e}"
                ));
            }
            Ok(Some(bump_hex)) => {
                // THE 64-BYTE RULE at the chase (lane COINBASE-100, Part C).
                // The spender's stored bytes are read HERE, before the latch,
                // exactly when this pass reads them for the verdict group
                // below (a decoded covenant row carrying no current verdict):
                // no read is added. Bytes of exactly 64 bytes are never
                // confirmed on a path's word: the row stays the unconfirmed
                // pointer it is, counted. Where they are not read (a bare
                // pot, a row whose verdict stands) only the txid and the
                // path are in hand, and the bound is the transaction format,
                // stated at `apply_pushed_proof_to_pot_stores`'s step 2.
                let held = if !has_current_verdict(&rec)
                    && rec.decoded_covenant_params().is_some()
                    && rec.pot_sats.is_some()
                {
                    pot_storage.get_beef(spending_txid).await.ok().flatten()
                } else {
                    None
                };
                if held.as_deref().is_some_and(|bytes| {
                    beef_limits::held_entry_is_ambiguous_merkle_leaf(bytes, spending_txid)
                }) {
                    summary.ambiguous_refused += 1;
                    push_log(&format!(
                        "[spend-confirm] {}:{} spender {spending_txid} is exactly 64 bytes: its path \
                         is not its proof, left unconfirmed",
                        rec.txid, rec.output_index
                    ));
                    continue;
                }
                // UPGRADE: latch spentConfirmed = 1 — via the #301 GUARDED
                // CAS (`mark_confirmed_for_spender`), conditional on the
                // pointer still being the spender THIS proof was verified
                // for; a moved pointer ⇒ no-op, counted, left for the next
                // tick's candidate scan (see the fn doc's case analysis).
                //
                // #284: this caller only CONFIRMS an existing pointer and
                // has no spender raw in hand → the CAS never touches the
                // stored verdict/verdictTxid. The spentHeight DOES ride
                // along: the block height is a fact of the just-verified
                // BUMP (None keeps the stored value — same-pointer
                // COALESCE semantics).
                let spent_height = beef_limits::merkle_path_from_hex(
                    &bump_hex,
                    beef_limits::COURIER_PROOF_MAX_BYTES,
                )
                .ok()
                .map(|mp| u64::from(mp.block_height));
                match pot_storage
                    .mark_confirmed_for_spender(
                        &rec.txid,
                        rec.output_index,
                        spending_txid,
                        spent_height,
                    )
                    .await
                {
                    Ok(true) => {
                        summary.confirmed += 1;
                        // bsv-low #523 (M26): the confirmation this pass latched is a pot change in this pass
                        // (a tower-broadcast refund confirmed here and its seat's owed list heard nothing for
                        // 26 minutes); the caller's flush ships it (`pot_changes`)
                        crate::pot_changes::note(&rec.txid, rec.output_index);
                        // bsv-low #986 (READ-986 item 2(b)): a confirmed spend that carries no verdict for its
                        // live pointer (the discovery pass wrote it bare: no bytes were held then) is classified
                        // now from the spender's held BEEF, under the same pointer CAS the backfill uses (a
                        // moved pointer makes it a no-op; nothing else is touched). Still no bytes: the janitor's
                        // second candidate set takes the row once they arrive.
                        if !has_current_verdict(&rec) {
                            if let Some(group) = held
                                .as_deref()
                                .and_then(|bytes| classify_stored_spend(&rec, spending_txid, bytes))
                            {
                                match pot_storage
                                    .mark_verdict_for_spender(
                                        &rec.txid,
                                        rec.output_index,
                                        spending_txid,
                                        group.write_concluded(),
                                    )
                                    .await
                                {
                                    Ok(()) => summary.verdicts += 1,
                                    Err(e) => push_log(&format!(
                                        "[spend-confirm] {}:{} verdict write failed (the backfill retries): {e}",
                                        rec.txid, rec.output_index
                                    )),
                                }
                            }
                        }
                        if held.is_none() {
                            confirmed_now.push((rec.txid.clone(), rec.output_index, bump_hex));
                        }
                    }
                    Ok(false) => {
                        summary.cas_missed += 1;
                        push_log(&format!(
                            "[spend-confirm] {}:{} pointer moved off {spending_txid} between \
                             read and write (reorg/displacement race, bsv-low#301) — confirmed \
                             NOTHING; the next pass re-chases the current pointer",
                            rec.txid, rec.output_index
                        ));
                    }
                    Err(e) => {
                        // Gate M2: counted, not just logged — a driver that
                        // rejects the RETURNING statement fails EVERY row,
                        // and that must self-announce in the summary.
                        summary.cas_errors += 1;
                        push_log(&format!(
                            "[spend-confirm] {} confirm CAS failed: {e}",
                            rec.txid
                        ));
                    }
                }
            }
            Ok(None) => {
                summary.still_unconfirmed += 1;
                if displace_candidates.len() < DISPLACE_CAP_PER_TICK {
                    displace_candidates.push(rec);
                }
            }
        }
    }

    // ── PHASE 2: THE RECONCILE (2026-08-18 index regression). Each collected
    // row's recorded pointer is a CLAIM that is not verifiably mined (any
    // submitter's — including a parked NON-FINAL refund a client re-submitted
    // under Rule 4b), and chasing only the claim forever is exactly how a
    // MINED true spend stayed invisible behind it (pot e450f668…:0 — recorded
    // 41f70310… refund intent, actual mined settle 3ddda993…). Ask the chain
    // who ACTUALLY spent the outpoint; displace ONLY on the full ladder:
    //   1. `resolve_spender` — an indexer HINT, never a verdict;
    //   2. `spender_binding_raw` — the hinted tx's content-addressed raw
    //      bytes must consume exactly this outpoint (a lying indexer is
    //      refused HERE), and the proven bytes come back for fact
    //      derivation;
    //   3. `verified_proof_for_detailed` — the hinted spender must be MINED
    //      under a PoW-verified root. An unmined hint NEVER displaces: that
    //      would let one mempool claim overwrite another; only chain truth
    //      displaces.
    // The write is the GUARDED `displace_spend_for` CAS — conditional on the
    // pointer still being the claim this pipeline started from, so a
    // competing confirmed write inside the verify window makes this a no-op
    // re-evaluated next tick (the #301 discipline; never trade self-healing
    // for permanent). Verdict columns are NOT touched (the stale verdict
    // stays keyed to the OLD txid and every reader guards
    // `verdictTxid == spendingTxid`); `spenderFinal` is parsed from the
    // PROVEN bytes with the same rule as `output_spent` (the #371 witness
    // keeps one meaning); the proven raw + bump are persisted as the
    // spender's atomic BEEF so the displaced-in win stays classifiable
    // (enrichment — its failure never blocks the pointer fix).
    for rec in displace_candidates {
        let Some(recorded) = rec.spending_txid.as_deref() else {
            continue;
        };
        summary.displace_attempts += 1;
        let hinted = match fetcher.resolve_spender(&rec.txid, rec.output_index).await {
            Err(e) => {
                summary.displace_faults += 1;
                push_log(&format!(
                    "[spend-confirm] {}:{} spender-hint UNAVAILABLE (fault or budget) — \
                     reconcile skipped this tick, NOT a chain verdict: {e}",
                    rec.txid, rec.output_index
                ));
                continue;
            }
            Ok(h) => h,
        };
        let Some(actual) = hinted else {
            // No hint — nothing to reconcile against; the ordinary pointer
            // chase keeps retrying next tick.
            continue;
        };
        if actual.eq_ignore_ascii_case(recorded) {
            // The chain names the recorded pointer itself — the spend is
            // genuinely just not mined yet. Ordinary chase.
            continue;
        }
        let raw = match fetcher
            .spender_binding_raw(&actual, &rec.txid, rec.output_index)
            .await
        {
            Err(e) => {
                summary.displace_faults += 1;
                push_log(&format!(
                    "[spend-confirm] {}:{} binding read UNAVAILABLE for hint {actual} \
                     (fault or budget) — reconcile skipped this tick: {e}",
                    rec.txid, rec.output_index
                ));
                continue;
            }
            Ok(None) => {
                summary.displace_faults += 1;
                push_log(&format!(
                    "[spend-confirm] {}:{} hint {actual} does NOT consume the outpoint — \
                     indexer hint REFUSED (content-addressed input binding failed); \
                     nothing written",
                    rec.txid, rec.output_index
                ));
                continue;
            }
            Ok(Some(raw)) => raw,
        };
        // THE 64-BYTE RULE at the displacement (lane COINBASE-100, Part C):
        // the hinted spender's raw is in hand, so a transaction of exactly 64
        // bytes is never displaced in as a CONFIRMED spender on a path's
        // word (no proof is asked for it); nothing written, counted.
        if beef_limits::hex_is_ambiguous_merkle_leaf(&raw) {
            summary.ambiguous_refused += 1;
            push_log(&format!(
                "[spend-confirm] {}:{} hint {actual} is exactly 64 bytes: its path is not its \
                 proof, no displacement",
                rec.txid, rec.output_index
            ));
            continue;
        }
        let bump_hex = match fetcher.verified_proof_for_detailed(&actual).await {
            Err(e) => {
                summary.displace_faults += 1;
                push_log(&format!(
                    "[spend-confirm] {}:{} proof/header READ FAULT for true-spender \
                     candidate {actual} — reconcile skipped this tick: {e}",
                    rec.txid, rec.output_index
                ));
                continue;
            }
            Ok(None) => {
                push_log(&format!(
                    "[spend-confirm] {}:{} candidate {actual} binds the outpoint but has \
                     no verifiable proof THIS TICK (unmined, or the tick's proof budget \
                     ran dry — see any preceding budget log) — no displacement (only \
                     chain truth displaces a claim)",
                    rec.txid, rec.output_index
                ));
                continue;
            }
            Ok(Some(b)) => b,
        };
        // Facts derived from the PROVEN bytes:
        // — height from the verified bump;
        // — bytes-finality with the EXACT `output_spent` rule (#371: the
        //   column means one thing regardless of writer; parse failure ⇒
        //   None = not parsed, never a guess).
        let spent_height =
            beef_limits::merkle_path_from_hex(&bump_hex, beef_limits::COURIER_PROOF_MAX_BYTES)
                .ok()
                .map(|mp| u64::from(mp.block_height));
        let spender_final = Transaction::from_hex(&raw)
            .ok()
            .map(|tx| !(tx.lock_time > 0 && tx.inputs.iter().any(|i| i.sequence < 0xffff_ffff)));
        // Durably persist the spender's atomic BEEF BEFORE the pointer flips,
        // so the classifier finds bytes the moment the row names this
        // spender. Failure logs and proceeds — the pointer is the money fix.
        match assemble_spender_beef(&raw, &bump_hex, &actual) {
            Ok(beef) => {
                if let Err(e) = pot_storage.store_beef(&actual, &beef).await {
                    push_log(&format!(
                        "[spend-confirm] {actual} displaced-spender beef store failed \
                         (win may stay unattributed until a re-submit): {e}"
                    ));
                }
            }
            Err(e) => {
                push_log(&format!(
                    "[spend-confirm] {actual} displaced-spender beef assembly failed \
                     (win may stay unattributed until a re-submit): {e}"
                ));
            }
        }
        match pot_storage
            .displace_spend_for(
                &rec.txid,
                rec.output_index,
                recorded,
                &actual,
                spent_height,
                spender_final,
            )
            .await
        {
            Ok(true) => {
                summary.displaced += 1;
                // bsv-low #523: a displacement latches a confirmed spend under another spender, a pot change
                crate::pot_changes::note(&rec.txid, rec.output_index);
                // bsv-low #986 (READ-986 item 2(b)): the displaced-in spender's verdict group, from the PROVEN
                // bytes in hand (content-addressed to `actual` by the binding read; the id is checked again
                // here), under the new pointer's CAS. The stale group keyed to the old pointer stays behind,
                // neutralized by every reader's guard, exactly as before.
                if let Some(group) = Transaction::from_hex(&raw)
                    .ok()
                    .filter(|tx| tx.id().eq_ignore_ascii_case(&actual))
                    .and_then(|tx| overlay_discovery::pot::classify_record_spend(&rec, &tx))
                {
                    match pot_storage
                        .mark_verdict_for_spender(
                            &rec.txid,
                            rec.output_index,
                            &actual,
                            group.write_concluded(),
                        )
                        .await
                    {
                        Ok(()) => summary.verdicts += 1,
                        Err(e) => push_log(&format!(
                            "[spend-confirm] {}:{} displaced-spender verdict write failed (the backfill retries): {e}",
                            rec.txid, rec.output_index
                        )),
                    }
                }
                // The row ENDED this tick confirmed — it is not still
                // unconfirmed, and ops reads must not double-count it.
                summary.still_unconfirmed = summary.still_unconfirmed.saturating_sub(1);
                push_log(&format!(
                    "[spend-confirm] {}:{} DISPLACED {recorded} → {actual} (input-bound + \
                     chaintracks-verified mined; the recorded claim was never verifiably \
                     mined)",
                    rec.txid, rec.output_index
                ));
            }
            Ok(false) => {
                summary.cas_missed += 1;
                push_log(&format!(
                    "[spend-confirm] {}:{} displacement CAS missed — the pointer moved off \
                     {recorded} (or was competing-confirmed) inside the verify window; \
                     wrote NOTHING, next tick re-evaluates",
                    rec.txid, rec.output_index
                ));
            }
            Err(e) => {
                summary.cas_errors += 1;
                push_log(&format!(
                    "[spend-confirm] {}:{} displacement CAS failed: {e}",
                    rec.txid, rec.output_index
                ));
            }
        }
    }

    // ── PHASE 3 (OWED-1282): the confirmed pot spends whose spender's bytes the index lacks.
    store_confirmed_spender_bytes(pot_storage, fetcher, limit, confirmed_now, &mut summary).await;

    summary
}

// ============================================================================
// pot_records decoded-params lazy backfill (bsv-low #284)
// ============================================================================

/// Per-tick candidate bound for [`backfill_decoded_params`] (~16 rows; each
/// costs one `pot_beefs` read + a parse, plus a second pair for a spent
/// covenant row's verdict).
pub const PARAMS_BACKFILL_LIMIT: u64 = 16;

/// Tally of one decoded-params backfill pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ParamsBackfillSummary {
    /// Undecoded rows scanned this tick.
    pub scanned: usize,
    /// Rows whose decode was recorded (`paramsDecoded` latched) this tick —
    /// covenant, bare, p2pkh, or unrecognized.
    pub decoded: usize,
    /// Verdicts computed + stored for already-spent covenant rows.
    pub verdicts: usize,
    /// Rows skipped because their funding BEEF is missing/unparseable —
    /// they STAY candidates (retried forever, bounded per tick).
    pub missing_beef: usize,
    /// bsv-low #986 (READ-986 item 2(b)): the SECOND candidate set looked at this tick: spent, confirmed, decoded
    /// covenant rows carrying no CURRENT verdict whose spender's BEEF is held (`find_spent_unclassified`).
    pub spent_unclassified: usize,
    /// Of `spent_unclassified`, the rows whose verdict group this tick latched (counted in `verdicts` too); the
    /// rest matched no mandated exit and stay candidates (logged by outpoint, at most `limit` a tick).
    pub spent_classified: usize,
}

/// Lazily decode the #284 columns for pre-migration `pot_records` rows
/// (`paramsDecoded = 0`), from the DURABLE `pot_beefs` store — modeled on
/// [`complete_spend_confirmations`] (bounded, RANDOM-sampled candidates,
/// fail-safe skips) but needing NO courier: everything decoded is already in
/// our own admitted bytes.
///
/// Per candidate row:
/// 1. read the funding BEEF (`get_beef`); missing → leave `paramsDecoded = 0`
///    (a permanent candidate, retried next tick — RANDOM order stops it
///    starving the tail);
/// 2. parse the tx out of the BEEF **hash-bound** (`Transaction::from_beef`
///    selects by the row's own txid over parse-computed ids — a garbled
///    stored row cannot masquerade as the funding tx) and take the lock at
///    the row's `outputIndex`;
/// 3. classify the lock shape: covenant (params extracted; an extraction
///    failure still records `lockKind='covenant'` with NULL params), bare
///    2-of-3, plain P2PKH, or unrecognized (`lockKind` NULL) — in EVERY
///    case `paramsDecoded` latches 1 (decode attempted + recorded), written
///    through [`PotStorage::store_record`](overlay_discovery::pot::storage::PotStorage::store_record)'s decoded-column upsert (which
///    never touches spend state);
/// 4. if the row is SPENT, its spender's BEEF is stored, and the lock
///    decoded to a covenant: compute the verdict for the CURRENT
///    `spendingTxid` (input match + stake conservation + template match)
///    and store it via `mark_spent` under the row's own confirmed flag —
///    which respects the confirmed-guard semantics (a racing confirmed
///    writer can never be displaced by this pass).
///
/// Bare rows NEVER get a verdict (their refund rule needs an unverified
/// marker hint — app-layer-only, money-neutral).
pub async fn backfill_decoded_params(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    limit: u64,
) -> ParamsBackfillSummary {
    use overlay_discovery::pot::storage::PotRecord;
    use overlay_discovery::pot::{extract_covenant_params, is_bare_2of3_lock, is_p2pkh_script};

    let mut summary = ParamsBackfillSummary::default();
    let candidates = match pot_storage.find_params_undecoded(limit).await {
        Ok(c) => c,
        Err(e) => {
            push_log(&format!("[params-backfill] candidate scan failed: {e}"));
            return summary;
        }
    };
    summary.scanned = candidates.len();

    for row in candidates {
        // 1. The funding BEEF — the only byte source this pass trusts.
        let beef = match pot_storage.get_beef(&row.txid).await {
            Ok(Some(b)) => b,
            Ok(None) => {
                summary.missing_beef += 1;
                continue; // stays a candidate — retried next tick
            }
            Err(e) => {
                push_log(&format!(
                    "[params-backfill] {} beef read failed: {e}",
                    row.txid
                ));
                summary.missing_beef += 1;
                continue;
            }
        };
        // 2. Hash-bound parse: select the subject by the row's own txid
        //    (BEEF txids are computed from the raw bytes at parse time).
        let Ok(tx) = beef_limits::subject_from_beef(
            &beef,
            Some(&row.txid),
            &beef_limits::STORED_BEEF_LIMITS,
        ) else {
            push_log(&format!(
                "[params-backfill] {} stored beef unparseable — left a candidate",
                row.txid
            ));
            summary.missing_beef += 1;
            continue;
        };
        let output = tx.outputs.get(row.output_index as usize);

        // 3. Decode the lock shape into an upsert record.
        let mut decoded = PotRecord {
            txid: row.txid.clone(),
            output_index: row.output_index,
            pot_sats: output.and_then(|o| o.satoshis),
            params_decoded: true,
            ..Default::default()
        };
        let mut covenant_params = None;
        if let Some(o) = output {
            let lock = o.locking_script.to_binary();
            if let Some(p) = extract_covenant_params(&lock) {
                decoded.lock_kind = Some("covenant".into());
                decoded.pub_a = Some(hex::encode(p.pub_a));
                decoded.pub_b = Some(hex::encode(p.pub_b));
                decoded.pub_tower = Some(hex::encode(p.pub_tower));
                decoded.pay_pkh_a = Some(hex::encode(p.pay_pkh_a));
                decoded.pay_pkh_b = Some(hex::encode(p.pay_pkh_b));
                decoded.rake_pkh = Some(hex::encode(p.rake_pkh));
                decoded.stake_a = Some(p.stake_a);
                decoded.stake_b = Some(p.stake_b);
                decoded.fee_sats = Some(p.fee_sats);
                decoded.recovery_height = Some(p.recovery_height);
                covenant_params = Some(p);
            } else if overlay_discovery::pot::is_pot_covenant_script(&lock) {
                // Recognizer-matched but unextractable params ("impossible"
                // — mirrors the admission path): covenant kind, NULL params.
                decoded.lock_kind = Some("covenant".into());
            } else if is_bare_2of3_lock(&lock) {
                decoded.lock_kind = Some("bare".into());
            } else if is_p2pkh_script(&lock) {
                decoded.lock_kind = Some("p2pkh".into());
            }
            // else: unrecognized shape — lockKind stays NULL, decode
            // attempted (paramsDecoded = 1).
        }
        if let Err(e) = pot_storage.store_record(&decoded).await {
            push_log(&format!(
                "[params-backfill] {} decoded upsert failed: {e}",
                row.txid
            ));
            continue;
        }
        summary.decoded += 1;

        // 4. Verdict backfill for an already-spent covenant row whose
        //    spender BEEF we hold: the ONE classifier every verdict writer
        //    calls (bsv-low #986, `stored_spend_verdict`: conservation, the
        //    spend's own input, the mandated exits, #406's WHO SIGNED from
        //    the durable bytes, so a no-pair answer latches 'unresolved' —
        //    re-derived and concluded, never re-scanned).
        if !(row.spent && covenant_params.is_some()) {
            continue;
        }
        let Some(spending_txid) = row.spending_txid.as_deref() else {
            continue;
        };
        let Some(group) = stored_spend_verdict(pot_storage, &decoded, spending_txid).await else {
            continue; // no spender bytes (the second set takes it when they arrive), or no mandated exit
        };
        let group = group.write_concluded();
        // GUARDED CAS write (gate MEDIUM-2, 2026-07-28): the candidate read
        // and this write are separated by several awaits, so the pointer may
        // have MOVED (e.g. a reorg-confirmed S2 landed). A plain mark_spent
        // echoing the stale read (`row.spent_confirmed` + the read-time
        // spender) would — on the confirmed always-write branch — reset the
        // row back to the stale S1, and nothing would re-chase it (the #186
        // chaser only surfaces spentConfirmed = 0 rows).
        // `mark_verdict_for_spender` writes verdict + verdictTxid ONLY while
        // the row's CURRENT pointer still equals the spender this verdict
        // was computed for, and touches nothing else (not the pointer, not
        // spentConfirmed, not the #228 spentAt anchor, not spentHeight) —
        // a moved pointer makes it a no-op and the read-path fallback (or a
        // later tick, if this row re-enters via its spender) covers it.
        if let Err(e) = pot_storage
            .mark_verdict_for_spender(&row.txid, row.output_index, spending_txid, group)
            .await
        {
            push_log(&format!(
                "[params-backfill] {} verdict write failed: {e}",
                row.txid
            ));
        } else {
            summary.verdicts += 1;
        }
    }

    // bsv-low #986 (READ-986 item 2(b), FIX-986): the SECOND candidate set.
    // A spend the discovery pass found and the confirmation pass proved
    // carried no verdict (neither wrote one before this fold, and this pass
    // skipped a decoded row), so a pre-signed refund broadcast at its
    // recovery height outside the door stayed unclassified for good: D1's
    // results view classified it per request from the spender's BEEF, the
    // owed actor (no bytes held) served it `unresolved`. The candidates are
    // the rows both judges must agree on: spent, CONFIRMED, a decoded
    // covenant lock, no CURRENT verdict, the spender's BEEF HELD (the
    // store's predicate, `find_spent_unclassified`; a row whose bytes are
    // absent is not read, an unconfirmed pointer is not one either: a spend
    // D1 serves through its verified-proof or seen-and-final arm while the
    // flag is down is the confirmation pass's candidate, which latches it on
    // the tick it confirms; the FIX-986 lens's LOW-1, stated at
    // `spent_unclassified_candidates_sql`). Each
    // is classified by the same function as the door's hook and latched
    // under the pointer CAS; one that matches no mandated exit is honestly
    // unresolved, logged, and stays a candidate (RANDOM-sampled, bounded).
    let unclassified = match pot_storage.find_spent_unclassified(limit).await {
        Ok(c) => c,
        Err(e) => {
            push_log(&format!(
                "[params-backfill] unclassified-spend candidate scan failed: {e}"
            ));
            return summary;
        }
    };
    summary.spent_unclassified = unclassified.len();
    for row in unclassified {
        let Some(spending_txid) = row.spending_txid.as_deref() else {
            continue;
        };
        let Some(group) = stored_spend_verdict(pot_storage, &row, spending_txid).await else {
            push_log(&format!(
                "[params-backfill] {}:{} spent by {spending_txid}: its held bytes match no mandated exit (left unclassified)",
                row.txid, row.output_index
            ));
            continue;
        };
        match pot_storage
            .mark_verdict_for_spender(
                &row.txid,
                row.output_index,
                spending_txid,
                group.write_concluded(),
            )
            .await
        {
            Ok(()) => {
                summary.verdicts += 1;
                summary.spent_classified += 1;
            }
            Err(e) => push_log(&format!(
                "[params-backfill] {}:{} verdict write failed: {e}",
                row.txid, row.output_index
            )),
        }
    }

    summary
}

// ============================================================================
// settleSigners historic backfill (bsv-low #406)
// ============================================================================

/// Per-tick candidate bound for [`backfill_settle_signers`] — same figure as
/// the #284 pass (each candidate costs one spender-BEEF read + at most a few
/// ECDSA verifies, all local).
pub const SETTLE_SIGNERS_BACKFILL_LIMIT: u64 = 16;

/// bsv-low #468 (2026-09-19): per-tick candidate bound for
/// [`backfill_spender_payouts`] — one `pot_beefs` read + one parse per row,
/// no ECDSA, so wider than the signers pass (2,632 candidates on beta at the
/// deploy: 10,012 spent rows, 7,380 of them hop rows / bare pots with no
/// decoded home).
pub const SPENDER_PAYOUTS_BACKFILL_LIMIT: u64 = 64;

/// Tally of one spender-payouts backfill pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SpenderPayoutsBackfillSummary {
    /// Candidate rows scanned this tick.
    pub scanned: usize,
    /// Rows whose payouts were MEASURED from the stored spender bytes and written.
    pub measured: usize,
    /// Rows skipped because the spender BEEF is missing/unparseable — they
    /// STAY candidates (the bytes can still arrive via a later submit).
    pub missing_beef: usize,
}

/// bsv-low #468: measure, for every SPENT row with decoded pay homes and no
/// payouts yet (the rows spent before #468 shipped), what the spend paid to
/// each committed home — from the durable spender BEEF (`pot_beefs`, first
/// party only: never a courier), through the same `spend_payouts` the live
/// `outputSpent` hook runs — and write it through the live-pointer CAS. Pure
/// local re-reads; bounded; RANDOM-sampled; converges to zero candidates and
/// stays there (a measured side is `Some(0)` when the spend pays that home
/// nothing, so every measured row leaves the set).
pub async fn backfill_spender_payouts(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    limit: u64,
) -> SpenderPayoutsBackfillSummary {
    use overlay_discovery::pot::spend_payouts;
    let mut summary = SpenderPayoutsBackfillSummary::default();
    let candidates = match pot_storage.find_spender_payouts_unlatched(limit).await {
        Ok(c) => c,
        Err(e) => {
            push_log(&format!("[payouts-backfill] candidate scan failed: {e}"));
            return summary;
        }
    };
    summary.scanned = candidates.len();
    for row in candidates {
        let Some(spending_txid) = row.spending_txid.as_deref() else {
            continue; // cannot happen per the query; leave it alone
        };
        let Ok(Some(spender_beef)) = pot_storage.get_beef(spending_txid).await else {
            summary.missing_beef += 1;
            continue; // stays a candidate — the bytes can still arrive
        };
        let Ok(spending_tx) = beef_limits::subject_from_beef(
            &spender_beef,
            Some(spending_txid),
            &beef_limits::STORED_BEEF_LIMITS,
        ) else {
            summary.missing_beef += 1;
            continue; // unparseable stored bytes — longer-wins may repair
        };
        let (pay_a, pay_b) = spend_payouts(
            &spending_tx,
            row.pay_pkh_a.as_deref(),
            row.pay_pkh_b.as_deref(),
        );
        if pay_a.is_none() && pay_b.is_none() {
            continue; // cannot happen per the query (a home is decoded); leave it alone
        }
        match pot_storage
            .store_spender_payouts(&row.txid, row.output_index, spending_txid, pay_a, pay_b)
            .await
        {
            Ok(()) => summary.measured += 1,
            Err(e) => push_log(&format!(
                "[payouts-backfill] {} write failed: {e}",
                row.txid
            )),
        }
    }
    summary
}

/// Tally of one settle-signers backfill pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SettleSignersBackfillSummary {
    /// Candidate rows scanned this tick.
    pub scanned: usize,
    /// Rows latched with a REAL signer value ('coop'/'tower-a'/'tower-b').
    pub latched: usize,
    /// Rows latched 'unresolved' — re-derived from the durable bytes and no
    /// pair verified (or a data anomaly made the row unclassifiable forever).
    /// Latching removes them from the candidate set; readers show "not
    /// established".
    pub unresolved: usize,
    /// Rows skipped because the spender BEEF is missing/unparseable — they
    /// STAY candidates (the bytes can still arrive via a later submit).
    pub missing_beef: usize,
}

/// Backfill `pot_records.settleSigners` for rows classified BEFORE #406
/// shipped (verdict present + current, signers NULL) from the durable
/// spender BEEF — the historic sibling of the live classify in
/// `pot::lookup_service::output_spent`.
///
/// Per candidate row:
/// 1. rebuild the committed params + pot value from the row's own decoded
///    columns (a verdict-holding covenant row has them by construction; a
///    row that doesn\'t is a data anomaly and latches 'unresolved' rather
///    than re-entering forever);
/// 2. read the SPENDER\'s durable BEEF (`get_beef(spendingTxid)`); missing →
///    stays a candidate (bounded per tick, RANDOM-sampled);
/// 3. hash-bound parse, locate the pot input, and classify WHO SIGNED
///    ([`overlay_discovery::pot::settle_signers_for_spend`] — signatures
///    verified against the committed triple over the network\'s own BIP-143
///    digest). No pair verifying latches 'unresolved';
/// 4. re-derive the verdict from the same bytes and CAS the whole group via
///    [`PotStorage::mark_verdict_for_spender`](overlay_discovery::pot::storage::PotStorage::mark_verdict_for_spender) (pointer-guarded — a moved
///    pointer makes it a no-op). The re-derived verdict equals the stored
///    one for any row the same classifier wrote (deterministic function of
///    bytes); if the re-derivation comes up empty the STORED verdict string
///    is echoed unchanged so the write stays a pure signers-attach.
///
/// (2026-08-26, OWNER RULING: NO WoC anywhere.) A briefly-shipped WoC
/// chain-fetch fallback here was reverted the same evening. A spend whose
/// bytes never reached our store stays a `missing_beef` candidate; the
/// DURABLE fix is FIRST-PARTY delivery — the tower already submits its pot
/// spends with ancestry (`broadcast_via_overlay` #193, `submit_tm_pot` #36
/// with per-tick retries), so this set converges without any indexer read.
pub async fn backfill_settle_signers(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    limit: u64,
) -> SettleSignersBackfillSummary {
    use overlay_discovery::pot::storage::VerdictWrite;
    use overlay_discovery::pot::{
        classify_covenant, settle_signers_for_spend, RawTx, SettleSigners,
    };

    let mut summary = SettleSignersBackfillSummary::default();
    let candidates = match pot_storage.find_settle_signers_unlatched(limit).await {
        Ok(c) => c,
        Err(e) => {
            push_log(&format!("[signers-backfill] candidate scan failed: {e}"));
            return summary;
        }
    };
    summary.scanned = candidates.len();

    for row in candidates {
        // The candidate query guarantees a current verdict group.
        let (Some(stored_verdict), Some(spending_txid)) =
            (row.verdict.as_deref(), row.spending_txid.as_deref())
        else {
            continue; // cannot happen per the query; leave it alone
        };
        // A latch that concludes "unclassifiable forever" — used for every
        // durable-bytes conclusion AND for data anomalies (a candidate that
        // cannot ever classify must not re-enter every tick).
        fn latch_unresolved(verdict: &str) -> VerdictWrite<'_> {
            VerdictWrite {
                verdict,
                settle_signers: Some("unresolved"),
            }
        }

        // 1. Params + value from the row\'s own decoded columns.
        let (Some(params), Some(pot_sats)) = (row.decoded_covenant_params(), row.pot_sats) else {
            if let Err(e) = pot_storage
                .mark_verdict_for_spender(
                    &row.txid,
                    row.output_index,
                    spending_txid,
                    latch_unresolved(stored_verdict),
                )
                .await
            {
                push_log(&format!(
                    "[signers-backfill] {} anomaly latch failed: {e}",
                    row.txid
                ));
            } else {
                summary.unresolved += 1;
            }
            continue;
        };
        if params.stake_a.checked_add(params.stake_b) != Some(pot_sats) {
            // Conservation broken on a verdict-holding row: an anomaly (the
            // classifier refuses this before writing a verdict) — latch out.
            if pot_storage
                .mark_verdict_for_spender(
                    &row.txid,
                    row.output_index,
                    spending_txid,
                    latch_unresolved(stored_verdict),
                )
                .await
                .is_ok()
            {
                summary.unresolved += 1;
            }
            continue;
        }

        // 2. The spender's durable bytes (first-party only — see the note
        // above `backfill_settle_signers`).
        let Ok(Some(spender_beef)) = pot_storage.get_beef(spending_txid).await else {
            summary.missing_beef += 1;
            continue; // stays a candidate — the bytes can still arrive
        };
        let Ok(spending_tx) = beef_limits::subject_from_beef(
            &spender_beef,
            Some(spending_txid),
            &beef_limits::STORED_BEEF_LIMITS,
        ) else {
            summary.missing_beef += 1;
            continue; // unparseable stored bytes — longer-wins may repair
        };
        let Some((pot_input_index, pot_input_sequence)) =
            spending_tx.inputs.iter().enumerate().find_map(|(n, i)| {
                (i.source_txid
                    .as_deref()
                    .is_some_and(|t| t.eq_ignore_ascii_case(&row.txid))
                    && i.source_output_index == row.output_index)
                    .then_some((n, i.sequence))
            })
        else {
            // The recorded spender does not spend this outpoint: an anomaly
            // for a verdict-holding row — latch out.
            if pot_storage
                .mark_verdict_for_spender(
                    &row.txid,
                    row.output_index,
                    spending_txid,
                    latch_unresolved(stored_verdict),
                )
                .await
                .is_ok()
            {
                summary.unresolved += 1;
            }
            continue;
        };

        // 3+4. Classify signers; re-derive the verdict; CAS the group.
        let signers =
            settle_signers_for_spend(&params, pot_sats, &spending_tx.to_binary(), pot_input_index);
        let rederived = RawTx::from_transaction(&spending_tx)
            .and_then(|spender| classify_covenant(&params, &spender, pot_input_sequence));
        let verdict_str = rederived.map(|v| v.as_str()).unwrap_or(stored_verdict);
        let group = VerdictWrite {
            verdict: verdict_str,
            settle_signers: Some(signers.map(SettleSigners::as_str).unwrap_or("unresolved")),
        };
        match pot_storage
            .mark_verdict_for_spender(&row.txid, row.output_index, spending_txid, group)
            .await
        {
            Err(e) => push_log(&format!(
                "[signers-backfill] {} write failed: {e}",
                row.txid
            )),
            Ok(()) if signers.is_some() => summary.latched += 1,
            Ok(()) => summary.unresolved += 1,
        }
    }

    summary
}

// ============================================================================
// admitted-but-network-absent rebroadcast backstop (bsv-low #273, #267 item c)
// ============================================================================

/// Per-tick candidate bound for `rebroadcast_absent_admitted` — the same
/// figure as the #284 backfill (each candidate costs ≤2 presence GETs and,
/// only when provably absent, the rebroadcast POSTs).
pub const REBROADCAST_BACKSTOP_LIMIT: u64 = 16;

/// Minimum age before an admitted proofless row is presence-probed. The
/// */15 proof passes only ever HELP a tx that mined; an admitted tx the
/// network never held (the #267 incident class) is invisible to them — but a
/// healthy 0-conf tx is also proofless for ~1 block interval, so probing
/// younger rows is wasted budget. 30 min = the [`PUSH_BACKSTOP_MIN_AGE_SECS`]
/// rationale: ≥95% of healthy txs have mined (and left the proofless set)
/// by then, so what remains is either slow-mine (probe answers "present",
/// one GET wasted) or the incident class this backstop exists for.
pub const REBROADCAST_MIN_AGE_SECS: u64 = 5 * 60;
// ^ #413 (2026-08-26): was PUSH_BACKSTOP_MIN_AGE_SECS (30 min) — but the
// phantom class (admitted, never delivered) is rescuable the moment the
// indexers' mempool-ingestion lag has passed. 5 min beats both that lag and
// the reconcile's displacement clock; a false "absent" on a young healthy
// row costs one idempotent rebroadcast. Candidacy now orders newest-first
// (rescued rows leave the set next tick, so the aged tail still drains)
// instead of RANDOM — under a 14-day junk backlog the RANDOM 16 almost
// never drew the fresh rescuable rows (measured live: phantoms sat hours
// while the pass ran every 15 min).

/// Maximum age for backstop CANDIDACY (bsv-low#273, gate LOW-1): a proofless
/// admitted row older than this stops being presence-probed/rebroadcast —
/// permanently-dead rows (superseded/conflicting, can never land) would
/// otherwise churn in the 16-random sample forever and dilute the
/// genuinely-rescuable ones. 14 days ≫ any honest rescue window (the #267
/// incident class was rescued within a day; a healthy tx mines in ~10 min).
/// NEVER a deletion: aged-out rows stay stored, stay served, and stay
/// candidates of the ordinary proof-completion passes; the #247
/// `unconfirmable` verdict is the terminal client-facing signal for the
/// truly dead.
pub const REBROADCAST_MAX_CANDIDATE_AGE_SECS: u64 = 14 * 24 * 3600;

/// Per-candidate EF-leg cap for the ancestry-first rebroadcast, sized as the
/// #267 corroboration's leg cap was (bound serial POST work; real LOW
/// ancestry runs ~8 unproven legs). That cap is a routing window since NL-6d
/// (the rest of the walk deferred, never refused); this one is left as found,
/// a count bound of its own under the posture. Over the cap the candidate is SKIPPED
/// (counted, retried on a later tick when its ancestry may have compacted),
/// never partially rebroadcast out of order.
pub const REBROADCAST_MAX_LEGS: usize = 32;

/// Total broadcast POSTs allowed per tick across ALL candidates — the belt
/// that keeps a pathological backlog (many absent candidates × deep
/// ancestry) from eating the invocation's subrequest budget and starving
/// the passes that ran before it (this pass runs LAST; the belt just keeps
/// its own worst case bounded too).
pub const REBROADCAST_POST_BUDGET: usize = 48;

/// The classified network presence of an admitted tx (PURE — unit-tested).
///
/// Fail direction: a REBROADCAST is idempotent (the network dedupes /
/// answers already-known), so the harmful error is a MISSED rescue, not a
/// redundant one — but doctrine still requires that a NEGATIVE never rest
/// on one provider's word (#212/#213/#214), so `Absent` (the only verdict
/// that triggers action) needs BOTH indexers' definitive 404. Anything
/// uncertain is `Inconclusive` → skip, retried next tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkPresence {
    /// At least one indexer holds the tx. A positive height is mined;
    /// None is mempool presence, never a terminal admission verdict.
    Present {
        /// The block height when mined; `None` in the mempool.
        height: Option<u32>,
    },
    /// BOTH indexers answered a definitive 404 — the admitted tx is absent
    /// from the network (the #267 incident class): rebroadcast.
    Absent,
    /// Faults / mixed answers — no action this tick.
    Inconclusive,
}

/// Fold courier observations, retaining a mined height from either indexer.
/// Absence requires two definitive 404s; faults cannot establish absence.
pub fn classify_presence(
    bitails: Option<NetworkPresence>,
    woc: Option<NetworkPresence>,
) -> NetworkPresence {
    // bsv-low #619 (L3): the couriers' answers as the tracker's hints (`door_words::courier_hint`), folded by the
    // host's two-source bar (`door_words::courier_presence`, pinned equal to the fold this function held before)
    use crate::door_words::{courier_hint, BITAILS_SOURCE, WOC_SOURCE};
    crate::door_words::courier_presence(
        &courier_hint(BITAILS_SOURCE, bitails, 0),
        &courier_hint(WOC_SOURCE, woc, 0),
    )
}

/// Courier HTTP evidence. A height of zero is mempool, never confirmation.
/// Malformed successful bodies are faults, not admission evidence.
pub fn presence_response(status: u16, body: &str) -> Option<NetworkPresence> {
    if status == 404 {
        return Some(NetworkPresence::Absent);
    }
    if !(200..300).contains(&status) {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    if !value.is_object() {
        return None;
    }
    let height = value
        .get("blockheight")
        .or_else(|| value.get("blockHeight"))
        .and_then(|h| h.as_u64())
        .and_then(|h| u32::try_from(h).ok())
        .filter(|h| *h > 0);
    Some(NetworkPresence::Present { height })
}

/// bsv-low #868: Bitails' `GET /tx/{txid}` as presence evidence: a POSITIVE-only witness. Its 200 (`confirmations: 0`
/// unmined on five of five subjects, `blockheight` mined; probed 2026-10-24) is read as [`presence_response`] reads
/// it; its 404 is "could not look" (`None`), never an absence: it dropped `e3340463...`, a below-floor transaction it
/// had served, while WoC's node and BananaBlocks still held it.
pub fn bitails_presence_response(status: u16, body: &str) -> Option<NetworkPresence> {
    if status == 404 {
        return None;
    }
    presence_response(status, body)
}

/// bsv-low #868: BananaBlocks' NATIVE `GET /api/v1/tx/{txid}` as presence evidence for the asked `txid` (probed
/// 2026-10-24, bsv-low `docs/audit/COURIER-CAPABILITY-2026-10-24.md`): its `confirmed: false` (`block_height: 0`) is
/// mempool presence, `confirmed: true` with a positive `block_height` presence at that height (`confirmations` is
/// omitted at one confirmation and never read), its recorded not-found (`404 {"error":"Transaction not found"}`)
/// the clean absence; `confirmation_unknown: true` (documented: the block read failed), another txid's body, any
/// other 404 and any other answer are "could not look" (`None`).
pub fn bananablocks_presence_response(
    status: u16,
    body: &str,
    txid: &str,
) -> Option<NetworkPresence> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    if status == 404 {
        return (value.get("error").and_then(|e| e.as_str()) == Some("Transaction not found"))
            .then_some(NetworkPresence::Absent);
    }
    if !(200..300).contains(&status)
        || !value
            .get("txid")
            .and_then(|t| t.as_str())
            .is_some_and(|t| t.eq_ignore_ascii_case(txid))
        || value
            .get("confirmation_unknown")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    {
        return None;
    }
    let height = value
        .get("block_height")
        .and_then(serde_json::Value::as_u64)
        .and_then(|h| u32::try_from(h).ok())
        .filter(|h| *h > 0);
    match value
        .get("confirmed")
        .and_then(serde_json::Value::as_bool)?
    {
        false => Some(NetworkPresence::Present { height: None }),
        true => height.map(|h| NetworkPresence::Present { height: Some(h) }),
    }
}

/// Presence-only consumers retain their existing absence bar.
pub fn presence_bool(presence: NetworkPresence) -> bool {
    matches!(presence, NetworkPresence::Present { .. })
}

/// A bare yes or no as a presence (present at no known height, or absent).
pub fn bool_presence(present: bool) -> NetworkPresence {
    if present {
        NetworkPresence::Present { height: None }
    } else {
        NetworkPresence::Absent
    }
}

/// Tally of one rebroadcast-backstop pass (logged by the cron / returned by
/// the admin route).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RebroadcastSummary {
    /// INCIDENT D1-CALLBACK-FLOOD 2026-09-01 — every candidate whose legs
    /// were actually POSTed this pass, with the subject outcome kind
    /// (`rescued` / `accepted-unwitnessed` / `rejected` / `transport` /
    /// `no-subject-leg`). The caller records each into `rebroadcast_state`
    /// so the attempt cap binds; probe-only candidates (present /
    /// inconclusive / budget-skipped / no-bytes) are NOT attempts. One entry
    /// is recorded with nothing posted: `unlisted-form`, a row holding an
    /// unproven transaction of the unlisted form.
    pub attempted: Vec<(String, &'static str)>,
    /// Proofless admitted rows old enough to probe this tick.
    pub scanned: usize,
    /// Rows an indexer still holds (healthy — no action).
    pub present: usize,
    /// Rows probed inconclusively (provider fault / one-sided 404) — no
    /// action, retried next tick.
    pub inconclusive: usize,
    /// Provably-absent rows whose stored BEEF was rebroadcast ancestry-first
    /// and whose SUBJECT the network then accepted.
    pub rebroadcast: usize,
    /// Absent rows whose rebroadcast did not land (definitive rejection,
    /// transport on both hosts, unparseable stored BEEF, an unproven
    /// transaction of the unlisted form, or the leg cap) —
    /// logged, retried next tick.
    pub rebroadcast_failed: usize,
    /// Candidates skipped because the per-tick POST budget ran out.
    pub budget_skipped: usize,
}

/// PURE (bsv-low#273, gate NEW-LOW): the broadcastable legs for one stored
/// BEEF — `(subject_txid, [(leg_txid, bytes)])`, dependency-ordered,
/// subject last.
///
/// Primary: the EF batch (ancestry-first — ARC validates each EF
/// standalone). Fallback to the SUBJECT RAW alone when NO EF is
/// constructible, in EITHER dress:
/// - EMPTY batch — every tx claims a bump (the #268 mined-claim class);
/// - CONVERSION ERROR — the subject's inputs cannot be sourced, e.g. a
///   #268-M1 STRIPPED mined-claim row: the strip drops bump-only parents
///   (no raws existed to keep), so the stored single-tx BEEF has
///   unsourceable inputs and `beef_to_ef_batch` errors. Pre-fix that row
///   hit the Err path and counted `rebroadcast_failed` forever instead of
///   rescuing.
///
/// For both populations the parents are on-chain by (corroborated) claim,
/// so a raw broadcast is the right rescue; a network that cannot source
/// the parents simply fails the subject verdict (retried) — never a false
/// rescue. The subject txid is CONTENT-ADDRESSED from the raw itself.
///
/// `None` = nothing broadcastable (unparseable BEEF / txid-only subject) —
/// the caller counts `rebroadcast_failed` and retries later.
///
/// One broadcastable leg: `(leg_txid, bytes)` — EF bytes on the primary
/// path, the subject raw on the fallback.
type RebroadcastLeg = (String, Vec<u8>);
fn rebroadcast_legs(beef: &[u8]) -> Option<(String, Vec<RebroadcastLeg>)> {
    match crate::ef::beef_to_ef_batch(beef) {
        Ok((efs, subject_txid)) if !efs.is_empty() => Some((
            subject_txid,
            efs.into_iter().map(|e| (e.txid, e.ef)).collect(),
        )),
        Ok(_) | Err(_) => {
            let raw = crate::ef::proven_subject_raw(beef)?;
            let subject_txid = bsv_rs::transaction::Transaction::from_binary(&raw)
                .ok()?
                .id();
            Some((subject_txid.clone(), vec![(subject_txid, raw)]))
        }
    }
}

/// The first transaction of the unlisted form (`overlay_engine::unlisted_form`) that a stored `beef` holds unproven:
/// one the pass would post (a leg goes out with no path), or one whose entry carries no merkle path.
fn unproven_unlisted_form(beef: &[u8], legs: &[RebroadcastLeg]) -> Option<String> {
    let found = overlay_engine::unlisted_form::scan(beef).found;
    let mut txids = found.into_iter().map(|raw| {
        bsv_rs::transaction::beef_stream::display_hex(&bsv_rs::primitives::sha256d(raw))
    });
    txids.find(|txid| {
        legs.iter().any(|(leg, _)| leg.eq_ignore_ascii_case(txid))
            || beef_limits::own_bump(beef, txid).is_none()
    })
}

async fn presence_counted(
    url: &str,
    header: Option<(&str, &str)>,
    provider: &str,
    counters: Option<&CourierCounters>,
    read: impl Fn(u16, &str) -> Option<NetworkPresence>,
) -> Option<NetworkPresence> {
    let (response, mut observation) = http_get_counted(url, header, counters, provider).await;
    let (presence, outcome) = match response {
        Ok((status, body)) => {
            let presence = read(status, &body);
            // the COURIER-RUNG lens fold (M1): BananaBlocks' 404 is a look only as its recorded not-found (its reader
            // answers `Absent`); any other 404 is a fault, never the `notfound` row a clean look is counted under
            let outcome =
                if provider == "bananablocks_presence" && status == 404 && presence.is_none() {
                    CourierOutcome::Fault
                } else {
                    CourierOutcome::response(
                        status,
                        presence.is_some(),
                        matches!(presence, Some(NetworkPresence::Present { .. })),
                    )
                };
            (presence, outcome)
        }
        Err(_) => (None, CourierOutcome::Fault),
    };
    CourierAttempt::set(&mut observation, outcome);
    presence
}

/// The #273 backstop: admitted (broadcast-gated) rows that are STILL
/// proofless after [`REBROADCAST_MIN_AGE_SECS`] get an external presence
/// probe (Bitails + WoC — the existing courier hosts); a row BOTH indexers
/// definitively 404 is the #267 incident class (admitted, network-absent,
/// invisible to every proof pass) and its stored BEEF is rebroadcast
/// ANCESTRY-FIRST (each unproven EF leg in dependency order, subject last,
/// via the TAAL→GorillaPool gated transport). This automates the manual
/// rescue of 2026-07-28 ~01:39Z.
///
/// Bounds: the caller supplies `candidates` from the backstop's OWN
/// age-bracketed window ([`REBROADCAST_MIN_AGE_SECS`] ..
/// [`REBROADCAST_MAX_CANDIDATE_AGE_SECS`], RANDOM-sampled —
/// `D1Storage::find_rebroadcast_candidates`; gate LOW-1: permanently-dead
/// rows age OUT of candidacy instead of diluting the sample forever, and
/// are never deleted), [`REBROADCAST_MAX_LEGS`] EF legs per candidate,
/// [`REBROADCAST_POST_BUDGET`] broadcast POSTs per tick. Runs LAST in the
/// completion tick with its OWN bounds — it can never starve the proof
/// passes that precede it.
///
/// Fail-safe: probe faults and one-sided 404s act on nothing; a rebroadcast
/// failure writes nothing and is retried on a later tick; a rebroadcast of
/// a present tx (should the probes both lie) is idempotent.
///
/// bsv-low #834 (FIX-834-MERGE): its presence probes go through the janitor pass's pacer (`counters`, the tick's
/// and `/admin/complete-proofs`'): a skipped probe is no answer, so the candidate is inconclusive, never rebroadcast.
pub(crate) async fn rebroadcast_absent_admitted(
    candidates: Vec<overlay_engine::storage::TransactionBeef>,
    taal_api_key: Option<&str>,
    woc_api_key: Option<&str>,
    sources: ProofSources,
    counters: Option<&CourierCounters>,
) -> RebroadcastSummary {
    let mut summary = RebroadcastSummary {
        scanned: candidates.len(),
        ..Default::default()
    };

    let mut post_budget = REBROADCAST_POST_BUDGET;

    for candidate in candidates {
        let txid = &candidate.txid;

        // Presence probe: Bitails first (WoC is the free-tier-429 host — it
        // is only consulted when Bitails did not already prove presence).
        // bsv-low #619 (L3): each answer as the tracker's hint from its source, folded by the host's bar
        // bsv-low #868: the slot beside WoC's node is Bitails' positive, else BananaBlocks' native view
        use crate::door_words::{courier_hint, CourierWord, WOC_SOURCE};
        let (source, witness) = sources
            .mempool_witness_presence_counted(txid, counters)
            .await;
        let bitails = courier_hint(source, witness, 0);
        if matches!(bitails, CourierWord::Holds(_)) {
            summary.present += 1;
            continue;
        }
        let woc = courier_hint(
            WOC_SOURCE,
            sources
                .woc_presence_counted(woc_api_key, txid, counters)
                .await,
            0,
        );
        match crate::door_words::courier_presence(&bitails, &woc) {
            NetworkPresence::Present { .. } => {
                summary.present += 1;
                continue;
            }
            NetworkPresence::Inconclusive => {
                summary.inconclusive += 1;
                continue;
            }
            NetworkPresence::Absent => {}
        }

        // Provably absent from both indexers: rebroadcast the stored BEEF
        // ancestry-first ([`rebroadcast_legs`] — falls back to the SUBJECT
        // RAW when no EF is constructible, e.g. a #268-M1 STRIPPED
        // mined-claim row).
        let Some((subject_txid, legs)) = rebroadcast_legs(&candidate.beef) else {
            push_log(&format!(
                "[rebroadcast-backstop] {txid} absent but no broadcastable bytes — retry later"
            ));
            summary.rebroadcast_failed += 1;
            continue;
        };
        if let Some(form) = unproven_unlisted_form(&candidate.beef, &legs) {
            push_log(&format!(
                "[rebroadcast-backstop] {txid} not posted: it holds {form}, a transaction of a form taken only with its merkle path (GHSA-hv77-8rpq-h6j9) — attempt recorded"
            ));
            summary.rebroadcast_failed += 1;
            summary.attempted.push((txid.clone(), "unlisted-form"));
            continue;
        }
        if legs.len() > REBROADCAST_MAX_LEGS {
            push_log(&format!(
                "[rebroadcast-backstop] {txid} has {} EF legs > cap {REBROADCAST_MAX_LEGS} — skipped",
                legs.len()
            ));
            summary.rebroadcast_failed += 1;
            continue;
        }
        if post_budget < legs.len() {
            summary.budget_skipped += 1;
            continue;
        }
        post_budget -= legs.len();

        // Ancestor verdicts are logged but IGNORED (they prime/dedupe); the
        // SUBJECT's verdict decides the counter. No admission state changes
        // here — landing is verified by the ordinary proof passes later.
        let mut subject_outcome: Option<Result<crate::broadcaster::ArcOutcome, String>> = None;
        for (leg_txid, bytes) in &legs {
            let out =
                crate::broadcaster::broadcast_tx_hex_gated(taal_api_key, &hex::encode(bytes)).await;
            if leg_txid == &subject_txid {
                subject_outcome = Some(out);
            } else if let Err(e) = out {
                push_log(&format!(
                    "[rebroadcast-backstop] {txid} ancestor {leg_txid} transport: {e}"
                ));
            }
        }
        match subject_outcome {
            Some(Ok(crate::broadcaster::ArcOutcome::Accepted(_))) => {
                push_log(&format!(
                    "[rebroadcast-backstop] {txid} RESCUED — absent from both indexers, rebroadcast accepted ({} leg(s))",
                    legs.len()
                ));
                summary.rebroadcast += 1;
                summary.attempted.push((txid.clone(), "rescued"));
            }
            Some(Ok(crate::broadcaster::ArcOutcome::AcceptedPending(_))) => {
                // #397: queued but UNWITNESSED — not a rescue yet. The next
                // backstop pass either finds it on an indexer (done) or
                // retries; never count RESCUED without a witness.
                push_log(&format!(
                    "[rebroadcast-backstop] {txid} rebroadcast sync-accepted but unwitnessed (#397) — retry later"
                ));
                summary.rebroadcast_failed += 1;
                summary
                    .attempted
                    .push((txid.clone(), "accepted-unwitnessed"));
            }
            Some(Ok(crate::broadcaster::ArcOutcome::Rejected(r))) => {
                // INCIDENT D1-CALLBACK-FLOOD 2026-09-01: no longer "retry
                // later" as if it were a transport blip — the attempt is
                // RECORDED (cap 3) and the retire classifier owns the
                // terminal question with corroborated evidence.
                push_log(&format!(
                    "[rebroadcast-backstop] {txid} rebroadcast REJECTED ({r}) — attempt recorded; retire classifier owns terminal"
                ));
                summary.rebroadcast_failed += 1;
                summary.attempted.push((txid.clone(), "rejected"));
            }
            Some(Err(e)) => {
                push_log(&format!(
                    "[rebroadcast-backstop] {txid} rebroadcast transport failed ({e}) — attempt recorded"
                ));
                summary.rebroadcast_failed += 1;
                summary.attempted.push((txid.clone(), "transport"));
            }
            None => {
                // Subject leg absent from the batch — beef_to_ef_batch
                // guarantees it, so this is defensive only.
                summary.rebroadcast_failed += 1;
                summary.attempted.push((txid.clone(), "no-subject-leg"));
            }
        }
    }

    summary
}

// ============================================================================
// INCIDENT D1-CALLBACK-FLOOD 2026-09-01 — bounded attempts + terminal retire
// ============================================================================
//
// The incident's architecture smell, named by the owner: RETRY-FOREVER. A
// definitively network-dead tx (a fleet double-spend, UTXO_SPENT) was
// indistinguishable from a transport blip at every layer — the REJECTED
// webhook was counted-and-discarded, the presence probe read "absent" as
// "rescue harder", and the only exit was a 14-day age-out. The two pieces
// here close that: every rebroadcast attempt is RECORDED and CAPPED
// (`rebroadcast_eligible`), and a corroborated-dead row is RETIRED
// (`run_retire_pass`) — out of every retry pool, never deleted, still served.

/// Lifetime rebroadcast attempts per txid (owner ruling, incident doc §6:
/// "if the broadcast fails or is invalid we should NEVER try again… at max
/// 2-3 attempts"). After the cap the row is dead-lettered from the backstop
/// (logged once); the retire classifier and the 14-day bracket own the rest.
pub const REBROADCAST_MAX_ATTEMPTS: i64 = 3;

/// Spacing before attempt 2 (1 h) and attempt 3 (6 h). Failure never speeds
/// retries (the incident's 20 s pull-forward anti-pattern, inverted).
pub const REBROADCAST_SPACING_MS: [i64; 2] = [3_600_000, 21_600_000];

/// PURE: may this candidate be rebroadcast now, given its attempt ledger?
/// `attempts == 0` → yes (first attempt). Past the cap → never. Otherwise
/// the per-attempt spacing must have elapsed since `last_ms`.
pub fn rebroadcast_eligible(attempts: i64, last_ms: i64, now_ms: i64) -> bool {
    if attempts <= 0 {
        return true;
    }
    if attempts >= REBROADCAST_MAX_ATTEMPTS {
        return false;
    }
    let idx = usize::try_from(attempts - 1).unwrap_or(usize::MAX);
    let spacing = REBROADCAST_SPACING_MS.get(idx).copied().unwrap_or(i64::MAX);
    now_ms.saturating_sub(last_ms) >= spacing
}

/// The #273 backstop, attempt-bounded (INCIDENT D1-CALLBACK-FLOOD
/// 2026-09-01): fetch an over-full candidate page (the SQL lists candidacy;
/// THIS gate decides eligibility), filter by the attempt ledger, run the
/// presence-probe/rebroadcast pass, then record every actual attempt. Both
/// cron twins (the scheduled tick and `/admin/complete-proofs`) call this
/// one wrapper so the bound cannot be bypassed by one of them drifting.
pub(crate) async fn run_rebroadcast_backstop(
    storage: &crate::d1_storage::D1Storage,
    taal_api_key: Option<&str>,
    woc_api_key: Option<&str>,
    sources: ProofSources,
    counters: Option<&CourierCounters>,
) -> RebroadcastSummary {
    let now = js_sys::Date::now() as i64;
    let page = match storage
        .find_rebroadcast_candidates(
            REBROADCAST_BACKSTOP_LIMIT * 4,
            REBROADCAST_MIN_AGE_SECS,
            REBROADCAST_MAX_CANDIDATE_AGE_SECS,
        )
        .await
    {
        Ok(p) => p,
        Err(e) => {
            worker::console_log!("[rebroadcast-backstop] candidate scan failed: {e}");
            return RebroadcastSummary::default();
        }
    };
    let mut capped = 0usize;
    let mut cooling = 0usize;
    let mut eligible = Vec::new();
    for c in page {
        if !rebroadcast_eligible(c.attempts, c.last_ms, now) {
            if c.attempts >= REBROADCAST_MAX_ATTEMPTS {
                capped += 1;
            } else {
                cooling += 1;
            }
            continue;
        }
        eligible.push(c);
        if eligible.len() as u64 >= REBROADCAST_BACKSTOP_LIMIT {
            break;
        }
    }
    if capped > 0 || cooling > 0 {
        worker::console_log!(
            "[rebroadcast-backstop] {capped} candidate(s) at the attempt cap (dead-lettered), {cooling} cooling down"
        );
    }
    let attempts_by_txid: std::collections::HashMap<String, i64> = eligible
        .iter()
        .map(|c| (c.tx.txid.clone(), c.attempts))
        .collect();
    let summary = rebroadcast_absent_admitted(
        eligible.into_iter().map(|c| c.tx).collect(),
        taal_api_key,
        woc_api_key,
        sources,
        counters,
    )
    .await;
    for (txid, outcome) in &summary.attempted {
        storage.record_rebroadcast_attempt(txid, outcome).await;
        let prior = attempts_by_txid.get(txid).copied().unwrap_or(0);
        if prior + 1 >= REBROADCAST_MAX_ATTEMPTS {
            worker::console_log!(
                "[rebroadcast-backstop] dead-letter: {txid} reached the lifetime attempt cap ({REBROADCAST_MAX_ATTEMPTS}) — no further rebroadcasts; retire classifier / proof passes own it"
            );
        }
    }
    summary
}

/// What Arcade's `GET /tx/{txid}` said about a retire candidate (PURE input
/// to [`retire_verdict`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArcadeLook {
    /// A terminal status (`broadcaster::is_arcade_fatal`), with the reason text.
    Fatal(String, String),
    /// Arcade does not know the txid (definitive 404).
    Missing,
    /// Any live/mined status — the ordinary proof machinery owns it.
    Present,
    /// Transport/HTTP fault — no verdict.
    Fault,
    /// bsv-low #621 (the W2-WORDS-L5 lens, MEDIUM-1): Arcade could not be asked (a [`ArcadeLook::Fault`]) and the
    /// RECORDED terminal word fills it ([`fold_arcade_look`]): an `arc_terminal` row or a callback's pushed status,
    /// whose bearer (`/arc-ingest`) is the public txid. Its ledger reason never reads as Arcade's own live word, and
    /// (bsv-low #740) the evidence check reads it as a refusal on ABSENCE, never as [`ArcadeLook::Fatal`]: a young
    /// or never-admitted txid is uncertain under it (`admit_fast::refusal_rests_on_absence`). The retire pass's
    /// verdict reads it as its absence arm (bsv-low #765: 48 h, the absence reason, the `retired` memo).
    Recorded(String, String),
    /// bsv-low #836: Arcade's LIVE REJECTED that names TX_LOCK_TIME (35) (`door_words::lock_time_not_final`), with
    /// its word and reason text: not final against Arcade's peer's chain view, a time, never a verdict. The evidence
    /// check never refuses on it; the retire pass reads it as its absence arm (48 h), never its 1 h terminal arm.
    NotFinal(String, String),
    /// bsv-low #845: Arcade holds it below SEEN (RECEIVED, SENT_TO_NETWORK, ACCEPTED_BY_NETWORK; the word): a hint
    /// that promotes nothing. Never presence (the indexers are asked), never a refusal (the evidence check answers
    /// `Uncertain` without an indexer); the retire pass takes its absence arm (48 h).
    Holding(String),
}

/// bsv-low #451 slice C (iv): the verdict memo the dead-letter pass leaves for `/tx-any` (the app layer's
/// `tx_any_verdicts`, the same upsert by value) — the request path serves it with zero courier calls; the couriers
/// are asked HERE, in the background, bounded per tick. `kind`: `refused` for Arcade's corroborated terminal word,
/// `absent` for corroborated network absence.
pub const TX_ANY_VERDICT_UPSERT_SQL: &str = "INSERT INTO tx_any_verdicts (txid, verdictAtMs, inputOutpoint, spenderTxid, kind, evidence) VALUES (?, ?, '', '', ?, ?) \
     ON CONFLICT(txid) DO UPDATE SET verdictAtMs = excluded.verdictAtMs, inputOutpoint = excluded.inputOutpoint, spenderTxid = excluded.spenderTxid, kind = excluded.kind, evidence = excluded.evidence \
     WHERE tx_any_verdicts.kind IS NOT 'unconfirmable'";

/// bsv-low #920, the FIX-920 lens's LOW-1: a refusal's `refused` memo, written only while the eviction ledger holds
/// no readmission newer than the eviction's stamp (`?5`), read INSIDE the statement: a readmission deletes the memo
/// first and stamps last, so one landing between an eviction and its settle is never overwritten by the memo.
/// Otherwise [`TX_ANY_VERDICT_UPSERT_SQL`]. Binds: ?1 txid, ?2 verdictAtMs, ?3 kind, ?4 evidence, ?5 the eviction's
/// stamp.
pub const TX_ANY_VERDICT_REFUSED_UNLESS_READMITTED_SQL: &str = "INSERT INTO tx_any_verdicts (txid, verdictAtMs, inputOutpoint, spenderTxid, kind, evidence) \
     SELECT ?1, ?2, '', '', ?3, ?4 WHERE NOT EXISTS (SELECT 1 FROM pot_evictions WHERE txid = ?1 AND readmittedAt IS NOT NULL AND readmittedAt > ?5) \
     ON CONFLICT(txid) DO UPDATE SET verdictAtMs = excluded.verdictAtMs, inputOutpoint = excluded.inputOutpoint, spenderTxid = excluded.spenderTxid, kind = excluded.kind, evidence = excluded.evidence \
     WHERE tx_any_verdicts.kind IS NOT 'unconfirmable'";

/// The memo's reversal (the second gate's MEDIUM-3b, "confirm beats the latch"): a proof landing, a readmission —
/// the same moments that clear the retire latch — delete the memo, so a retired row that the chain later proves
/// never answers `present: false` from a stale word.
pub const TX_ANY_VERDICT_DELETE_SQL: &str = "DELETE FROM tx_any_verdicts WHERE txid = ?";
/// The GC of request-time absences past their window (the second gate's LOW-1), one statement per retire tick.
pub const TX_ANY_VERDICT_GC_SQL: &str =
    "DELETE FROM tx_any_verdicts WHERE kind = 'absent' AND verdictAtMs < ?";
/// A request-time absence's window (mirrors the app layer's `VERDICT_MEMO_MAX_AGE_MS`).
pub const TX_ANY_ABSENT_WINDOW_MS: i64 = 5 * 60_000;

/// PURE: the memo kind a retire reason names (`retire_verdict`'s two arms): Arcade's corroborated terminal word
/// is `refused`; the 48-hour corroborated absence is `retired` — TERMINAL while the row stays retired (the second
/// gate's HIGH-2: an expiring absence turned into a `null` nothing could re-derive).
pub fn verdict_kind_of_retire_reason(reason: &str) -> &'static str {
    if reason.starts_with("arcade ") {
        "refused"
    } else {
        "retired"
    }
}

/// Minimum proofless age before a row is even CONSIDERED for retirement.
pub const RETIRE_MIN_AGE_SECS: i64 = 3_600;
/// A row retired purely on ABSENCE (Arcade 404 + both indexers 404) needs
/// this much age — a fresh registration gap must never read as death.
pub const RETIRE_ABSENT_MIN_AGE_SECS: i64 = 48 * 3_600;
/// Candidates examined per store per tick (each costs ≤3 courier GETs).
pub const RETIRE_SCAN_LIMIT: u64 = 8;

/// PURE — the retirement decision for one proofless row. `Some(reason)` =
/// retire; `None` = keep (fail-safe: every uncertainty keeps).
///
/// The bar is the #212/#213/#214 doctrine made mechanical: a NEGATIVE never
/// rests on one provider. Arcade's terminal word alone retires nothing — it
/// must be corroborated by BOTH indexers' definitive 404 (`classify_presence`
/// == Absent). Absence alone retires only past
/// [`RETIRE_ABSENT_MIN_AGE_SECS`], and an Arcade fault never retires. A
/// RECORDED word filling a fault ([`ArcadeLook::Recorded`]) is absence, not
/// Arcade's own word (bsv-low #765, the rule of #740): only a LIVE `Fatal`
/// takes the 1 h terminal arm.
pub fn retire_verdict(
    arcade: &ArcadeLook,
    bitails: Option<bool>,
    woc: Option<bool>,
    age_secs: i64,
) -> Option<String> {
    use crate::door_words::{courier_of_bool, BITAILS_SOURCE, WOC_SOURCE};
    retire_verdict_of(
        arcade,
        &courier_of_bool(BITAILS_SOURCE, bitails),
        &courier_of_bool(WOC_SOURCE, woc),
        age_secs,
    )
}

/// PURE (bsv-low #619, L3): [`retire_verdict`] over the two indexers' words as the tracker's hints
/// (`door_words::courier_hint`), folded by the host's two-source bar (`door_words::courier_presence`); the arms are
/// the host's policy, unchanged.
pub fn retire_verdict_of(
    arcade: &ArcadeLook,
    bitails: &crate::door_words::CourierWord,
    woc: &crate::door_words::CourierWord,
    age_secs: i64,
) -> Option<String> {
    if age_secs < RETIRE_MIN_AGE_SECS {
        return None;
    }
    if matches!(arcade, ArcadeLook::Present) {
        return None;
    }
    if crate::door_words::courier_presence(bitails, woc) != NetworkPresence::Absent {
        return None;
    }
    match arcade {
        ArcadeLook::Fatal(status, extra) => {
            let head: String = extra.chars().take(120).collect();
            Some(format!("arcade {status}: {head}"))
        }
        // bsv-low #765: a recorded word is never Arcade's own (#740), so it takes the absence arm, 48 h and the
        // absence reason (memo kind `retired`), exactly as a live 404.
        ArcadeLook::Missing | ArcadeLook::Recorded(..)
            if age_secs >= RETIRE_ABSENT_MIN_AGE_SECS =>
        {
            Some(format!(
                "network-absent {age_secs}s: arcade 404 + both indexers 404"
            ))
        }
        // bsv-low #845: Arcade's rank below SEEN is a hint, never presence: the absence arm, its own words
        ArcadeLook::Holding(word) if age_secs >= RETIRE_ABSENT_MIN_AGE_SECS => Some(format!(
            "network-absent {age_secs}s: arcade holds it below SEEN ({word}, a hint) + both indexers 404"
        )),
        // bsv-low #836: a non-final word is a time, never Arcade's terminal word: the absence arm, never the 1 h arm
        ArcadeLook::NotFinal(word, _) if age_secs >= RETIRE_ABSENT_MIN_AGE_SECS => Some(format!(
            "network-absent {age_secs}s: arcade {word} not final (TX_LOCK_TIME, a time, never a verdict) + both indexers 404"
        )),
        _ => None,
    }
}

/// Ask Arcade about a retire candidate — the LIVE answer is authoritative.
///
/// Webhook-recorded evidence (an `arc_terminal` row) is only a FALLBACK for
/// when Arcade is unreachable. It can never override a live answer: the
/// `/arc-ingest` bearer token is the subject txid itself (public), so a
/// stranger can plant a REJECTED row for any txid; letting that plant skip
/// the live GET would let it suppress Arcade's own Present and trip the 1 h
/// fatal arm for a tx that is merely absent from the indexers (review
/// finding MEDIUM, 2026-09-01). With the live GET first, a plant changes
/// nothing while Arcade answers, and behind an Arcade outage the
/// both-indexer absence bar still stands between it and a retire.
///
/// bsv-low #834 (FIX-834-MERGE): through the pass's courier counters when given (the retire pass's Arcade look is
/// paced and counted with the janitor's other asks); `None` is the unpaced, uncounted look.
pub(crate) async fn arcade_look_counted(
    arcade_base: &str,
    txid: &str,
    webhook_evidence: Option<(String, String)>,
    counters: Option<&CourierCounters>,
) -> ArcadeLook {
    let url = format!("{}/tx/{}", arcade_base.trim_end_matches('/'), txid);
    let (response, mut observation) = http_get_counted(&url, None, counters, "arcade").await;
    let (live, outcome) = match response {
        Ok((status, body)) if (200..300).contains(&status) => {
            #[derive(serde::Deserialize)]
            struct Look {
                #[serde(rename = "txStatus", default)]
                tx_status: String,
                #[serde(rename = "extraInfo", default)]
                extra_info: String,
            }
            match serde_json::from_str::<Look>(&body) {
                Ok(l) => (live_arcade_look(&l.tx_status, l.extra_info), CourierOutcome::Ok),
                _ => (ArcadeLook::Fault, CourierOutcome::Shape),
            }
        }
        Ok((404, _)) => (ArcadeLook::Missing, CourierOutcome::NotFound),
        Ok((status, _)) => (ArcadeLook::Fault, CourierOutcome::response(status, false, false)),
        Err(_) => (ArcadeLook::Fault, CourierOutcome::Fault),
    };
    CourierAttempt::set(&mut observation, outcome);
    fold_arcade_look(live, webhook_evidence)
}

/// PURE: one live Arcade word (a 2xx `GET /tx/{txid}`) through the one verdict
/// function (P0-2d, bsv-stack-lean #52): a refusal is `Fatal` (any letter
/// case); a word Arcade does not define, empty included, is no answer, a
/// `Fault` (the webhook evidence and the both-indexer bar decide, as behind an
/// outage); every other defined word, an ORPHAN view among them, is `Present`.
///
/// bsv-low #619 (L3): the word as the tracker's hint, the look the host's
/// policy over it (`door_words::live_look`).
pub fn live_arcade_look(tx_status: &str, extra_info: String) -> ArcadeLook {
    crate::door_words::live_look(crate::door_words::arcade_hint(tx_status, "", 0).as_ref(), extra_info)
}

/// PURE: the live Arcade answer wins; webhook evidence only fills a FAULT, as [`ArcadeLook::Recorded`] (its own
/// provenance, bsv-low #621 and #740: a recorded word is never Arcade's own live word, so the decisions give it
/// loop 18's absence age floor exactly as `Missing` and `Fault` (a young or never-admitted subject is uncorroborated
/// and evicts nothing), an aged subject takes the absence-based refusal with the absence shape, and the eviction's
/// reason does not name it Arcade's live word; only a LIVE `Fatal` has no floor).
pub fn fold_arcade_look(
    live: ArcadeLook,
    webhook_evidence: Option<(String, String)>,
) -> ArcadeLook {
    match (live, webhook_evidence) {
        (ArcadeLook::Fault, Some((status, extra))) => ArcadeLook::Recorded(status, extra),
        (live, _) => live,
    }
}

/// Tally of one retire pass (logged by the cron twins).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RetireSummary {
    /// Rows the pass read.
    pub scanned: usize,
    /// Rows it retired.
    pub retired: usize,
    /// Rows kept because an indexer holds the transaction.
    pub kept_present: usize,
    /// Rows kept because a courier could not say.
    pub kept_uncertain: usize,
    /// #602 fold (MEDIUM-1): the conflict pass that runs first.
    pub conflict: crate::admit_fast::ConflictPassSummary,
    /// bsv-low #831 half 2: retired rows (either store's arm) whose LIVE pot the pass then evicted
    /// (`end_retired_pot`).
    pub evicted_on_retire: usize,
    /// bsv-low #831 half 2: end steps of a retirement that faulted (the end-state read, the eviction, or an
    /// eviction that left work undone); such a pot is latched and live, the backlog pass's candidate.
    pub evict_faults: usize,
    /// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): endings the pass's statement budget did not cover
    /// ([`RETIRE_PASS_STATEMENT_BUDGET`]); each pot is latched and live, so the backlog takes it on a later pass.
    pub end_deferred: usize,
    /// bsv-low #831 half 2: the bounded backlog pass over pots latched or engine-retired before the pass evicted
    /// (`run_retire_backlog`).
    pub backlog: RetireBacklogSummary,
    /// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): the D1 statements the whole pass issued (the conflict pass,
    /// both arms, the backlog), as the statement budget counted them.
    pub statements: u64,
}

/// bsv-low #831 half 2: what one backlog pass did (`run_retire_backlog`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RetireBacklogSummary {
    /// Latched or engine-retired pots with a live `pot_records` row the pass looked at again (at most
    /// [`RETIRE_BACKLOG_LIMIT`]).
    pub scanned: usize,
    /// Evicted on the fresh look's verdict.
    pub evicted: usize,
    /// Left alone: the fresh look found the pot held or mined (Arcade's live non-terminal word, or an indexer holds
    /// it); its latches and verdict memo cleared, so the proof machinery takes it back.
    pub left: usize,
    /// Kept: the fresh look gave no verdict (a courier could not say, or the absence arm is not yet 48 h old), or
    /// the eviction yielded to a readmission, or the pot was no longer live or had proven; looked at again later.
    pub kept: usize,
    /// Faults: the candidate read, an end-state read, an eviction (or one left incomplete), a latch clear.
    pub faults: usize,
    /// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): candidates of the page left unlooked because the pass's
    /// statement budget could not cover one more ending; a later pass reads them again.
    pub deferred: usize,
}

impl RetireSummary {
    /// bsv-low #831 half 2: the retire pass's own words on its summary line (both callers print them after the
    /// conflict pass's): `evicted_on_retire= evict_faults= end_deferred= statements= backlog: scanned= evicted=
    /// left= kept= faults= deferred=`.
    pub fn end_line(&self) -> String {
        format!(
            "evicted_on_retire={} evict_faults={} end_deferred={} statements={} backlog: scanned={} evicted={} left={} kept={} faults={} deferred={}",
            self.evicted_on_retire,
            self.evict_faults,
            self.end_deferred,
            self.statements,
            self.backlog.scanned,
            self.backlog.evicted,
            self.backlog.left,
            self.backlog.kept,
            self.backlog.faults,
            self.backlog.deferred,
        )
    }
}

/// Shipped candidate SQL for the retire pass — the proofless_watch ledger IS
/// the canonical "how long has this been proofless" clock (ms first-seen),
/// so both stores ride it. `?1` = now_ms. Factored consts so the
/// real-SQLite tier executes the production strings.
pub(crate) const RETIRE_CANDIDATES_TRANSACTIONS_SQL: &str = "SELECT w.txid AS txid, \
        (?1 - w.first_seen_ms) / 1000 AS age_secs, \
        a.status AS term_status, a.extra AS term_extra \
     FROM proofless_watch w \
     JOIN transactions t ON t.txid = w.txid \
     LEFT JOIN arc_terminal a ON a.txid = w.txid \
     WHERE t.has_proof = 0 AND t.retired_ms IS NULL \
       AND w.first_seen_ms <= ?1 - 3600000 \
     ORDER BY w.first_seen_ms ASC LIMIT 8";
/// The `pot_beefs` arm's candidates. bsv-low #831 (the FIX-831-B lens's LOW-4): the arm ROTATES. It was oldest
/// first, so eight rows the verdict keeps every pass (a JOIN Arcade holds at a pre-SEEN rank, one a mempool holds
/// and never mines, one the backlog unlatched with a fresh stamp) pinned its head and starved every younger
/// candidate. Now the eight are the next txids from a start key that moves every pass (`?2`,
/// [`retire_rotation_key`]), wrapping past the top, so every candidate is reached in turn. The read is the base's:
/// the eligible rows are sorted either way (no index serves `first_seen_ms`), so the rotation costs no row more.
pub(crate) const RETIRE_CANDIDATES_POT_BEEFS_SQL: &str = "SELECT w.txid AS txid, \
        (?1 - w.first_seen_ms) / 1000 AS age_secs, \
        a.status AS term_status, a.extra AS term_extra \
     FROM proofless_watch w \
     JOIN pot_beefs p ON p.txid = w.txid \
     LEFT JOIN arc_terminal a ON a.txid = w.txid \
     WHERE p.has_proof = 0 AND p.structurally_unprovable IS NOT 1 \
       AND w.first_seen_ms <= ?1 - 3600000 \
     ORDER BY (w.txid < ?2), w.txid LIMIT 8";
/// The retire writers. `has_proof = 0` guard: a proof that landed mid-pass
/// WINS (confirm beats the latch — the #2b doctrine, kept).
pub(crate) const RETIRE_TRANSACTIONS_SQL: &str =
    "UPDATE transactions SET retired_ms = ?1, retired_reason = ?2 \
     WHERE txid = ?3 AND has_proof = 0 AND retired_ms IS NULL";
pub(crate) const RETIRE_POT_BEEFS_SQL: &str = "UPDATE pot_beefs SET structurally_unprovable = 1 \
     WHERE txid = ?1 AND has_proof = 0";

/// One retire candidate: a proofless row of a store, or (the backlog pass) a latched or engine-retired pot.
#[derive(serde::Deserialize, Debug, Clone)]
pub(crate) struct RetireCandidateRow {
    pub(crate) txid: String,
    pub(crate) age_secs: f64,
    pub(crate) term_status: Option<String>,
    pub(crate) term_extra: Option<String>,
}

/// The two proofless stores the retire pass latches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetireStore {
    /// The engine's `transactions` (latch: `retired_ms`, `retired_reason`).
    Transactions,
    /// LOW's `pot_beefs` (latch: `structurally_unprovable`). A pot is ended only with this latch held.
    PotBeefs,
}

impl RetireStore {
    fn name(self) -> &'static str {
        match self {
            RetireStore::Transactions => "transactions",
            RetireStore::PotBeefs => "pot_beefs",
        }
    }
}

/// bsv-low #831 (the FIX-831-B lens's LOW-1): what the end step reads of a txid just before it would evict, in ONE
/// statement ([`RETIRE_END_STATE_SQL`]).
/// (D1 answers its numbers as JSON numbers, read as `f64`, the shape of the worker's other count rows.)
#[derive(serde::Deserialize, Debug, Clone, Copy, PartialEq, Default)]
pub(crate) struct RetireEndState {
    /// LIVE `pot_records` rows the txid keys (a shadow-moved pot has none: the move deletes them).
    pub(crate) live: f64,
    /// A verified proof landed in either store (`has_proof = 1`): confirm beats the latch, nothing is evicted.
    pub(crate) proven: f64,
    /// The `pot_beefs` latch holds (`structurally_unprovable = 1`, unproven): the only state a pot is ended from.
    pub(crate) latched: f64,
}

/// bsv-low #831 (the FIX-831-B lens's LOW-1): the end step's read, made after the latch and before the eviction
/// (both arms and the backlog), so a proof landing between the look and the eviction wins: the base read
/// `has_proof` only at the candidate read and evicted on a latch that had become a no-op. `?1` the txid.
pub(crate) const RETIRE_END_STATE_SQL: &str = "SELECT \
        (SELECT COUNT(*) FROM pot_records WHERE txid = ?1) AS live, \
        (EXISTS (SELECT 1 FROM pot_beefs WHERE txid = ?1 AND has_proof = 1) \
         OR EXISTS (SELECT 1 FROM transactions WHERE txid = ?1 AND has_proof = 1)) AS proven, \
        EXISTS (SELECT 1 FROM pot_beefs WHERE txid = ?1 AND structurally_unprovable = 1 AND has_proof = 0) \
          AS latched";

/// bsv-low #831 (the FIX-831-B lens's LOW-2): what the existing eviction answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetireEviction {
    /// It stands, whole.
    Stands,
    /// It stands but left work undone (`EvictionOutcome::incomplete`: a row not moved, or the release faulted).
    Incomplete,
    /// It yielded to a readmission (the chain's word overtook it).
    Yielded,
}

/// bsv-low #831 half 2: the retire pass's world, a port so the pins run the SHIPPED steps ([`retire_candidate`],
/// [`end_retired_pot`], [`run_retire_backlog`]) under real SQLite, the shape of the conflict pass's
/// `ConflictPassPort`. The worker's is [`WorkerRetire`]: D1, Arcade and the two couriers.
pub(crate) trait RetirePort {
    /// Arcade's live word on the txid, the recorded `arc_terminal` word filling a fault ([`arcade_look`]).
    async fn arcade(&self, txid: &str, evidence: Option<(String, String)>) -> ArcadeLook;
    /// bsv-low #836 fold (the lens's M1): what bounds a non-final word's hold, the subject's own lock from its stored
    /// bytes and the chaintracks tip ([`crate::admit_fast::stored_lock_bound`]). Asked only of a `NotFinal` look.
    async fn lock_bound(&self, txid: &str) -> crate::door_words::LockBound;
    /// Bitails' presence (`None`: could not say).
    async fn bitails(&self, txid: &str) -> Option<NetworkPresence>;
    /// WhatsOnChain's presence (`None`: could not say).
    async fn woc(&self, txid: &str) -> Option<NetworkPresence>;
    /// The store latch: [`RETIRE_TRANSACTIONS_SQL`] or [`RETIRE_POT_BEEFS_SQL`].
    async fn latch(
        &self,
        store: RetireStore,
        txid: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<(), String>;
    /// What a latch that landed leaves beside it, fail-soft: the `/tx-any` verdict memo
    /// ([`TX_ANY_VERDICT_UPSERT_SQL`]), a LIVE fatal word on `arc_terminal`, the dead-letter line.
    async fn latched(
        &self,
        store: RetireStore,
        txid: &str,
        reason: &str,
        look: &ArcadeLook,
        now_ms: i64,
    );
    /// The end step's read ([`RETIRE_END_STATE_SQL`]).
    async fn end_state(&self, txid: &str) -> Result<RetireEndState, String>;
    /// The existing reversible eviction (`admit_fast::evict_txid_everywhere`).
    async fn evict(
        &self,
        txid: &str,
        reason: &str,
        asked_ms: u64,
    ) -> Result<RetireEviction, String>;
    /// The backlog pass's candidates ([`RETIRE_BACKLOG_CANDIDATES_SQL`]).
    async fn backlog_candidates(
        &self,
        now_ms: i64,
        start: &str,
    ) -> Result<Vec<RetireCandidateRow>, String>;
    /// Clear the latches of a pot the fresh look found HELD ([`RETIRE_LATCH_CLEAR_SQL`],
    /// [`RETIRE_ENGINE_LATCH_CLEAR_SQL`]) and its verdict memo.
    async fn clear_latch(&self, txid: &str) -> Result<(), String>;
    /// Persist one step's counter deltas (the durable `ops_counters` rows), each step's before the next step's
    /// courier calls (the conflict pass's #649 H1 rule: a cancelled task never loses a count already earned).
    async fn persist(&self, deltas: &[(&'static str, u64)]);
    /// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): the D1 statements issued so far, monotonic (the worker's:
    /// `d1_ledger::statements_noted`), read by the pass's statement budget ([`RetireBudget`]).
    fn statements(&self) -> u64;
    /// The clock, read where a candidate's evidence begins (the eviction's stamp policy).
    fn now_ms(&self) -> i64;
}

/// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): the D1 statements one retire pass may issue, the conflict pass
/// that opens it, both arms and the backlog together. The lens measured one ending at about 75 statements (64 in
/// `evict_core` on #831's shape, the wrapper's and the arm's writes beside it); the base could end 16 a tick, about
/// 1,200 statements, above the per-invocation query ceiling (1,000 on the paid plan as last documented, unverified
/// in either tree) before the rest of the scheduled tick ran. 480 holds the pass under half of that ceiling with the
/// tick's other steps beside it; the budget tier measures the pass's worst tick against its own ceiling
/// (`tools/lane-831`, `make ci-d1-budget`).
pub const RETIRE_PASS_STATEMENT_BUDGET: u64 = 480;
/// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): the statements one candidate's whole step is reserved before it
/// starts (its latch and memo, the end-state read, the eviction whole, the counters). A candidate is looked at, and
/// an ending started, only while the pass's spent statements plus this stay within [`RETIRE_PASS_STATEMENT_BUDGET`],
/// so no candidate passes the budget; past it the pass issues at most its two remaining candidate reads and the one
/// deferred count. The pins measure the largest step against it, the tier the pass.
pub const RETIRE_END_RESERVE_STATEMENTS: u64 = 96;

/// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): one retire pass's statement budget, read off the port's monotonic
/// statement count from the pass's start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetireBudget {
    start: u64,
    limit: u64,
}

impl RetireBudget {
    /// The shipped budget from now.
    pub(crate) fn begin<P: RetirePort>(port: &P) -> Self {
        Self::with_limit(port, RETIRE_PASS_STATEMENT_BUDGET)
    }
    /// A budget of `limit` statements from now.
    pub(crate) fn with_limit<P: RetirePort>(port: &P, limit: u64) -> Self {
        Self {
            start: port.statements(),
            limit,
        }
    }
    /// The statements spent since the budget began.
    pub(crate) fn spent<P: RetirePort>(&self, port: &P) -> u64 {
        port.statements().saturating_sub(self.start)
    }
    /// Whether one more ending fits ([`RETIRE_END_RESERVE_STATEMENTS`]).
    pub(crate) fn room_for_an_ending<P: RetirePort>(&self, port: &P) -> bool {
        self.spent(port)
            .saturating_add(RETIRE_END_RESERVE_STATEMENTS)
            <= self.limit
    }
}

/// bsv-low #831 half 2: the ledger reason of an eviction the retire pass makes. It OPENS with
/// [`RETIRE_REASON_MARK`], one of `eviction_chain_word`'s absence marks, so it serves NO chain word (`null`) on both
/// arms of [`retire_verdict`]: the 48 h absence arm exactly as the pending watch's absence refusal, and the 1 h
/// arm too, although it carries Arcade's live terminal word (the lens's check on `eviction_chain_word`, settled this
/// way): a retire eviction ENDS a ghost pot in the index, it is never served as a void, and absence is read before
/// rejection, so no text the verdict's reason carries (Arcade's `extraInfo` is a stranger's text) can make it one.
pub fn retire_eviction_reason(verdict_reason: &str) -> String {
    format!("{RETIRE_REASON_MARK}{verdict_reason}")
}

pub use overlay_discovery::pot::storage::RETIRE_REASON_MARK;

/// What the network said of one retire candidate: Arcade's look and the two indexers' yes or no.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RetireEvidence {
    pub(crate) look: ArcadeLook,
    /// bsv-low #619 (L3): Bitails' word as the tracker's hint (`door_words::courier_hint`).
    pub(crate) bitails: crate::door_words::CourierWord,
    /// WoC's word likewise; not asked (a `Fault`, no input) when Bitails already holds it.
    pub(crate) woc: crate::door_words::CourierWord,
}

impl RetireEvidence {
    /// Somebody on the network holds the transaction (mined or in a mempool): Arcade's live non-terminal word, or
    /// either indexer. The backlog pass leaves such a pot alone.
    pub(crate) fn held(&self) -> bool {
        use crate::door_words::CourierWord;
        matches!(self.look, ArcadeLook::Present)
            || matches!(self.bitails, CourierWord::Holds(_))
            || matches!(self.woc, CourierWord::Holds(_))
    }
}

/// The retire pass's look, unchanged in what it asks (the courier hosts of the backstop): Arcade first; when Arcade
/// holds it no indexer is asked; else Bitails, then WoC unless Bitails already holds it.
pub(crate) async fn retire_evidence<P: RetirePort>(
    port: &P,
    txid: &str,
    evidence: Option<(String, String)>,
) -> RetireEvidence {
    let mut look = port.arcade(txid, evidence).await;
    // bsv-low #836 fold (the lens's M1): a non-final word past the chain's bound is Arcade's refusal again, judged
    // as any other (the 1 h terminal arm)
    if matches!(look, ArcadeLook::NotFinal(..)) {
        look = crate::door_words::bound_look(look, &port.lock_bound(txid).await);
    }
    use crate::door_words::{courier_hint, CourierWord, BITAILS_SOURCE, WOC_SOURCE};
    if matches!(look, ArcadeLook::Present) {
        return RetireEvidence {
            look,
            bitails: CourierWord::Fault,
            woc: CourierWord::Fault,
        };
    }
    // bsv-low #619 (L3): each answer as the tracker's hint from its source; WoC is not asked when Bitails holds it
    let bitails = courier_hint(BITAILS_SOURCE, port.bitails(txid).await, 0);
    let woc = if matches!(bitails, CourierWord::Holds(_)) {
        CourierWord::Fault
    } else {
        courier_hint(WOC_SOURCE, port.woc(txid).await, 0)
    };
    RetireEvidence { look, bitails, woc }
}

/// bsv-low #831 half 2: what the end of one retired pot did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RetireEnd {
    /// No live `pot_records` row keys the txid (not a pot, or already shadow-moved): nothing to end.
    NoLivePot,
    /// The FIX-831-B lens's LOW-1: a verified proof landed after the look (either store's `has_proof = 1`):
    /// confirm beats the latch, nothing is evicted.
    Proven,
    /// The `pot_beefs` latch does not hold (no stored BEEF, or it did not land): a pot is ended only from it.
    NotLatched,
    /// The FIX-831-B lens's MEDIUM-2: the pass's statement budget could not cover the ending; the pot stays latched
    /// and live, the backlog's candidate on a later pass.
    Deferred,
    /// Evicted: the shadow move, the released spends, the ledger row.
    Evicted,
    /// The FIX-831-B lens's LOW-2: the eviction stands but left work undone (a row not moved, or the release of the
    /// spend pointers faulted); counted as a fault, never an ending. The ledger row is OPEN (the existing wrapper's
    /// rule: the next accept, proof or eviction converges).
    Incomplete,
    /// The eviction yielded to a readmission (the chain's word overtook it): the pot stands.
    Yielded,
    /// The end-state read or the eviction faulted.
    Fault(String),
}

/// bsv-low #831 half 2: END a retired pot. A JOIN admitted pending under admit-fast that no courier ever held and
/// that recorded no refusal was latched `structurally_unprovable` by this pass and then dropped by the watch GC, the
/// enrolment and the completion pass, while its `pot_records` row and its hops' spend pointers stayed LIVE: the lobby
/// and the owed list kept serving a pot the network does not hold (#831's `2e6bcb0d…`). The three originating
/// evictions (the pending watch's `Fatal`, the refusal webhook's settle, the conflict pass) cannot catch it: no
/// fatal word within the watch's looks, no refusal pushed, no mined competitor on a direct input (its parent is a
/// void double-spend loser's descendant). So where [`retire_verdict`] retires a txid whose `pot_beefs` latch holds
/// and that has a LIVE `pot_records` row, the pass runs the EXISTING eviction (`admit_fast::evict_txid_everywhere`):
/// the OPEN marker first, the shadow move of every row keyed by the txid, `release_spends_of` into the ledger's
/// `releasedSpends`, the ledger row under [`retire_eviction_reason`] (no chain word). A MINED push reverses it exactly
/// as every other eviction (`readmit_if_evicted`: the twins restored, the released spends re-marked where nothing
/// newer took them). The verdict's two arms are #765's, unchanged: a LIVE fatal word at 1 h, absence (a recorded
/// word shares it) at 48 h, each with both indexers' definitive absence.
///
/// The FIX-831-B lens's LOW-1: the step reads the txid's state ([`RETIRE_END_STATE_SQL`]) AFTER the latch and just
/// before the eviction: a verified proof that landed since the look wins ([`RetireEnd::Proven`]), and a latch that
/// did not hold ends nothing ([`RetireEnd::NotLatched`]). The FIX-831-B lens's MEDIUM-2: the eviction starts only
/// while `budget` has room for one more ending ([`RetireEnd::Deferred`] otherwise).
///
/// Its scope, stated (the FIX-831-B lens's LOW-3): "a live `pot_records` row" is ANY row the txid keys, so a HOP is
/// ended too. `tm_lowfund` writes a `p2pkh` `pot_records` row for the hop and stores the hop's BEEF in `pot_beefs`
/// under the hop's own txid (`overlay-discovery` `pot/lookup_service.rs`), so a never-held hop is latched and evicted
/// by the same arm at its own 48 h, the scope of every existing eviction (the hop's outputs leave the index).
///
/// What the owed list then serves for each of the pot's hops (the lens's L-H2-2: the outcome per hop, no promise of
/// a sweep): (1) a released hop whose outpoint the index HOLDS (its `pot_records` row live, its spend pointer now
/// NULL) is served `sweep-hop` by the existing owed machinery (`owed.rs` keys an evicted game's home on the ledger's
/// `releasedSpends`); its claimability still rests on the app layer's chain probe (#669) and the marker or
/// markerless rebuild; (2) a hop NOT in the index (its funding never reached it) stays `unbound`: nothing here gives
/// the index a row it never had; (3) a hop whose own lineage is void (built on a double-spend loser, #818) is a
/// retire candidate ITSELF (LOW-3 above): when no courier holds it, the same pass evicts it at its own 48 h and it
/// serves `unbound`, no press; it is served `sweep-hop` only while it is younger than its floor or a courier holds
/// it, and that sweep would orphan at the network (`SEEN_IN_ORPHAN_MEMPOOL`) exactly as the ghost pot's refund did:
/// the toolbox's half, Calhooon/bsv-wallet-toolbox-rs #42. Nothing more is promised.
///
/// Cost: an eviction is the existing one's D1 statements (the open marker, two passes over `MOVED_TABLES`, the
/// release, the close, the notes), reserved [`RETIRE_END_RESERVE_STATEMENTS`] under the pass's statement budget.
pub(crate) async fn end_retired_pot<P: RetirePort>(
    port: &P,
    budget: &RetireBudget,
    txid: &str,
    verdict_reason: &str,
    asked_ms: i64,
) -> RetireEnd {
    let state = match port.end_state(txid).await {
        Ok(s) => s,
        Err(e) => return RetireEnd::Fault(format!("the end-state read faulted: {e}")),
    };
    if state.live <= 0.0 {
        return RetireEnd::NoLivePot;
    }
    if state.proven > 0.0 {
        return RetireEnd::Proven;
    }
    if state.latched <= 0.0 {
        return RetireEnd::NotLatched;
    }
    if !budget.room_for_an_ending(port) {
        return RetireEnd::Deferred;
    }
    match port
        .evict(
            txid,
            &retire_eviction_reason(verdict_reason),
            asked_ms.max(0) as u64,
        )
        .await
    {
        Ok(RetireEviction::Stands) => RetireEnd::Evicted,
        Ok(RetireEviction::Incomplete) => RetireEnd::Incomplete,
        Ok(RetireEviction::Yielded) => RetireEnd::Yielded,
        Err(e) => RetireEnd::Fault(e),
    }
}

/// One candidate through the retire pass: the look, the verdict, the store latch and its memo, and (bsv-low #831
/// half 2) for a txid whose pot is live, its END ([`end_retired_pot`]). Every decision funnels through the pure
/// [`retire_verdict`].
///
/// The FIX-831-B lens's MEDIUM-1: the `transactions` arm ends a pot too. A JOIN keys BOTH stores and has ONE watch
/// row; when the engine arm retired it first and the `pot_beefs` arm did not reach it in the same pass (its eight
/// were other rows, or the second look met one courier fault), the watch GC dropped the shared row
/// (`t.retired_ms IS NOT NULL`), the `pot_beefs` row was never latched, and the pot stayed live for good, #831's own
/// symptom. So when the engine arm retires a txid that keys a LIVE pot (one end-state read, only for a retired row),
/// it latches that pot's `pot_beefs` row on the same evidence and ends it in the same step. A pot already escaped
/// this way (on prod before the fold) is the backlog's ([`run_retire_backlog`]: its window reads the engine's
/// retired set too).
pub(crate) async fn retire_candidate<P: RetirePort>(
    port: &P,
    budget: &RetireBudget,
    store: RetireStore,
    row: &RetireCandidateRow,
    summary: &mut RetireSummary,
) {
    // the lens's MEDIUM-2: no look (three courier GETs) and no latch for a candidate whose whole step the budget
    // could not cover; it stays where it is (on the watch, unlatched) and a later pass reads it again
    if !budget.room_for_an_ending(port) {
        summary.end_deferred += 1;
        return;
    }
    summary.scanned += 1;
    // the evidence's start: the latch's and the memo's stamp, and the eviction's (a readmission stamped after it
    // overtook the evidence, and the eviction yields to it: `evict_txid_everywhere`'s stamp policy)
    let asked_ms = port.now_ms();
    let webhook_evidence = row
        .term_status
        .clone()
        .map(|s| (s, row.term_extra.clone().unwrap_or_default()));
    let evidence = retire_evidence(port, &row.txid, webhook_evidence).await;
    // No retire hook: the bounded owed clock ages relevant subjects.
    if matches!(evidence.look, ArcadeLook::Present) {
        summary.kept_present += 1;
        return;
    }
    let Some(reason) = retire_verdict_of(
        &evidence.look,
        &evidence.bitails,
        &evidence.woc,
        row.age_secs as i64,
    ) else {
        // Present already returned above; everything else that keeps is uncertainty, kept fail-safe.
        summary.kept_uncertain += 1;
        return;
    };
    if let Err(e) = port.latch(store, &row.txid, &reason, asked_ms).await {
        push_log(&format!(
            "[retire] latch failed for {} ({}): {e}",
            row.txid,
            store.name()
        ));
        return;
    }
    summary.retired += 1;
    port.latched(store, &row.txid, &reason, &evidence.look, asked_ms)
        .await;
    if store == RetireStore::Transactions {
        // the lens's MEDIUM-1: an engine row of a live pot latches the pot's stored BEEF on the same evidence
        match port.end_state(&row.txid).await {
            Ok(s) if s.live <= 0.0 => return,
            Ok(_) => {
                if let Err(e) = port
                    .latch(RetireStore::PotBeefs, &row.txid, &reason, asked_ms)
                    .await
                {
                    push_log(&format!(
                        "[retire] {} (transactions) retired; its pot's pot_beefs latch failed ({e}): the backlog pass looks again",
                        row.txid
                    ));
                    summary.evict_faults += 1;
                    port.persist(&[(crate::ops::COUNTER_RETIRE_EVICT_FAULTS, 1)])
                        .await;
                    return;
                }
            }
            Err(e) => {
                push_log(&format!(
                    "[retire] {} (transactions) retired; its end-state read faulted ({e}): the backlog pass looks again",
                    row.txid
                ));
                summary.evict_faults += 1;
                port.persist(&[(crate::ops::COUNTER_RETIRE_EVICT_FAULTS, 1)])
                    .await;
                return;
            }
        }
    }
    // bsv-low #831 half 2: the latch alone left a ghost pot live for good; end it
    let end = end_retired_pot(port, budget, &row.txid, &reason, asked_ms).await;
    let deltas: &[(&'static str, u64)] = match &end {
        RetireEnd::Evicted => {
            summary.evicted_on_retire += 1;
            push_log(&format!(
                "[retire] {} ({}) retired and its live pot EVICTED: {}",
                row.txid,
                store.name(),
                retire_eviction_reason(&reason)
            ));
            &[(crate::ops::COUNTER_RETIRE_EVICTED, 1)]
        }
        RetireEnd::Fault(e) => {
            summary.evict_faults += 1;
            push_log(&format!(
                "[retire] {} ({}) retired, its live pot NOT evicted ({e}): the backlog pass looks again",
                row.txid,
                store.name()
            ));
            &[(crate::ops::COUNTER_RETIRE_EVICT_FAULTS, 1)]
        }
        RetireEnd::Incomplete => {
            summary.evict_faults += 1;
            push_log(&format!(
                "[retire] {} ({}) retired, its eviction INCOMPLETE (the ledger row is open): counted a fault, not an ending",
                row.txid,
                store.name()
            ));
            &[(crate::ops::COUNTER_RETIRE_EVICT_FAULTS, 1)]
        }
        RetireEnd::Deferred => {
            // counted once at the pass's end (`run_retire_pass`), with every candidate the budget left
            summary.end_deferred += 1;
            push_log(&format!(
                "[retire] {} ({}) retired; its ending DEFERRED (the pass's statement budget is spent): the backlog pass ends it later",
                row.txid,
                store.name()
            ));
            &[]
        }
        RetireEnd::Yielded => {
            push_log(&format!(
                "[retire] {} ({}) retired; the eviction YIELDED to a readmission (the pot stands)",
                row.txid,
                store.name()
            ));
            &[]
        }
        RetireEnd::Proven => {
            push_log(&format!(
                "[retire] {} ({}) retired; a proof landed meanwhile: nothing evicted",
                row.txid,
                store.name()
            ));
            &[]
        }
        RetireEnd::NoLivePot | RetireEnd::NotLatched => &[],
    };
    if !deltas.is_empty() {
        port.persist(deltas).await;
    }
}

/// bsv-low #831 half 2: latched pots the backlog pass looks at again per pass (the conflict pass's eight).
pub const RETIRE_BACKLOG_LIMIT: u64 = 8;
/// bsv-low #831 half 2, its page bounded by the FIX-831-B lens's MEDIUM-2: the page of each set one backlog pass
/// reads from its start key. The read is at most this many rows of each set, and the probes run for the merged page
/// only (at most this many `pot_beefs`, `arc_terminal`, `transactions` and `pot_records` probes a pass), never the
/// size of the sets (20,839 latched rows on the fleet's fixture: an `ORDER BY RANDOM()` over them would read every
/// row on every tick, the NS-COST-BAR's shape). It was 256.
pub const RETIRE_BACKLOG_WINDOW: u64 = 32;

/// bsv-low #831 half 2, the backlog pass's candidates: pots ALREADY latched `structurally_unprovable`, or (the
/// FIX-831-B lens's MEDIUM-1) whose ENGINE row the `transactions` arm retired, whose stored BEEF is unproven and
/// whose `pot_records` row is still LIVE. `?1` now (ms), `?2` the start key. The page is the next
/// [`RETIRE_BACKLOG_WINDOW`] txids of the union of the latched set (`pot_beefs_unprovable_set`) and the engine's
/// retired set (`transactions_retired_set`), each read on its primary key from a start key that moves every pass
/// ([`retire_backlog_start`]) and WRAPPING past the top (the FIX-831-B lens's NOTE-3: a start above a low txid read
/// past it, so the budget tier's 48 pots left two of them live through 80 passes; each set is read at most twice the
/// page, from the start and from the bottom), so every such row is reached in turn and the read stays flat; of the
/// page, at most [`RETIRE_BACKLOG_LIMIT`] pots. The age is the pot's admission (`createdAt`, seconds; a row with none is 0, kept
/// by the verdict's floor), the recorded word the retire pass's own `arc_terminal` join.
pub(crate) const RETIRE_BACKLOG_CANDIDATES_SQL: &str = "SELECT b.txid AS txid, \
        COALESCE(?1 / 1000 - b.createdAt, 0) AS age_secs, \
        a.status AS term_status, a.extra AS term_extra \
     FROM (SELECT txid FROM ( \
             SELECT txid FROM (SELECT txid FROM pot_beefs_unprovable_set WHERE txid >= ?2 ORDER BY txid LIMIT 32) \
             UNION \
             SELECT txid FROM (SELECT txid FROM pot_beefs_unprovable_set WHERE txid < ?2 ORDER BY txid LIMIT 32) \
             UNION \
             SELECT txid FROM (SELECT txid FROM transactions_retired_set WHERE txid >= ?2 ORDER BY txid LIMIT 32) \
             UNION \
             SELECT txid FROM (SELECT txid FROM transactions_retired_set WHERE txid < ?2 ORDER BY txid LIMIT 32)) \
           ORDER BY (txid < ?2), txid LIMIT 32) s \
     JOIN pot_beefs b ON b.txid = s.txid \
     LEFT JOIN arc_terminal a ON a.txid = b.txid \
     LEFT JOIN transactions t ON t.txid = b.txid \
     WHERE b.has_proof = 0 AND t.has_proof IS NOT 1 \
       AND (b.structurally_unprovable = 1 OR t.retired_ms IS NOT NULL) \
       AND EXISTS (SELECT 1 FROM pot_records p WHERE p.txid = b.txid) \
     ORDER BY (b.txid < ?2), b.txid LIMIT 8";

/// bsv-low #831 half 2: the latch of a pot the backlog's fresh look found HELD is cleared (confirm beats the latch,
/// the #2b doctrine: the push's verified writes clear it the same way, `POT_BEEF_MARK_PROVEN_SQL`), so the watch's
/// enrolment, the completion pass and this pass's own retire arm take it back; a proof landed meanwhile is untouched.
pub(crate) const RETIRE_LATCH_CLEAR_SQL: &str =
    "UPDATE pot_beefs SET structurally_unprovable = NULL \
     WHERE txid = ?1 AND structurally_unprovable = 1 AND has_proof = 0";
/// bsv-low #831 (the FIX-831-B lens's MEDIUM-1): the ENGINE latch of a held pot is cleared beside it, so the
/// enrolment watches it again (the GC dropped its watch row on `retired_ms`) and a held pot is not read by the
/// backlog on every pass that reaches it. Only a row that keys a live pot and is unproven (a proof's own write
/// clears it the same way, `d1_storage.rs`); a later death is the arms' again.
pub(crate) const RETIRE_ENGINE_LATCH_CLEAR_SQL: &str =
    "UPDATE transactions SET retired_ms = NULL, retired_reason = NULL \
     WHERE txid = ?1 AND has_proof = 0 AND retired_ms IS NOT NULL \
       AND EXISTS (SELECT 1 FROM pot_records p WHERE p.txid = ?1)";

/// PURE: a rotating start key for a pass at `now_ms`: 16 hex digits spread over the key space by splitmix64 (seeded
/// with `salt`, so two readers of one pass start apart), so successive passes start anywhere and every lowercase hex
/// txid is in some window. Nothing is persisted: no cursor row, no migration.
pub fn retire_rotation_key(now_ms: i64, salt: u64) -> String {
    let mut z = (now_ms as u64)
        .wrapping_add(salt)
        .wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    format!("{:016x}", z ^ (z >> 31))
}

/// PURE: the backlog page's start key for a pass at `now_ms` ([`retire_rotation_key`], salt 0).
pub fn retire_backlog_start(now_ms: i64) -> String {
    retire_rotation_key(now_ms, 0)
}

/// The salt of the `pot_beefs` arm's rotation (the FIX-831-B lens's LOW-4), so it does not start where the backlog
/// starts.
pub const RETIRE_ARM_ROTATION_SALT: u64 = 0x0831_b10c;

/// bsv-low #831 half 2: the bounded backlog pass over pots latched `structurally_unprovable` (or, the FIX-831-B
/// lens's MEDIUM-1, whose engine row was retired) BEFORE the retire pass evicted (#831's live `2e6bcb0d…` among
/// them), on the retire pass's cadence. The lens's L-H2-1: it LOOKS AGAIN and never trusts the memo. A latched row
/// has left the watch, the enrolment and the completion pass, so a JOIN mined after its memo is cleared only by a
/// push; evicting on the stale memo would shadow-move a mined pot, reversible only by a MINED push nobody is now
/// asking for. So each candidate gets the retire pass's own fresh look ([`retire_evidence`]: Arcade, then both
/// indexers) and then [`retire_verdict`] over its admission age:
/// - HELD (Arcade's live non-terminal word, or either indexer holds it, mined or in a mempool): left alone, both
///   latches and its verdict memo cleared ([`RETIRE_LATCH_CLEAR_SQL`], [`RETIRE_ENGINE_LATCH_CLEAR_SQL`]), so the
///   proof machinery takes it back;
/// - a verdict: its `pot_beefs` row latched (a no-op for a latched one; the engine-retired one's first latch), then
///   ended by [`end_retired_pot`], the same eviction and reason as the retire arm;
/// - no verdict (a courier could not say, or absence under 48 h): kept, looked at again on a later pass.
///
/// Bounded: at most [`RETIRE_BACKLOG_LIMIT`] candidates a pass (three courier GETs each), from a page of
/// [`RETIRE_BACKLOG_WINDOW`] txids that rotates every pass, and (the lens's MEDIUM-2) only while `budget` has room
/// for one more ending: the rest of the page is left unlooked, counted `deferred`, read again later. Counted per
/// candidate.
///
/// Stated: a latched pot the #2b supersession wrote (a refund a confirmed spend superseded) that still keys a live
/// `pot_records` row is a candidate too; the fresh look and the verdict decide it exactly as any other (a loser the
/// network does not hold is evicted; its confirmed pointers are never released, `release_spends_of`).
pub(crate) async fn run_retire_backlog<P: RetirePort>(
    port: &P,
    budget: &RetireBudget,
) -> RetireBacklogSummary {
    let mut summary = RetireBacklogSummary::default();
    let now_ms = port.now_ms();
    let rows = match port
        .backlog_candidates(now_ms, &retire_backlog_start(now_ms))
        .await
    {
        Ok(rows) => rows,
        Err(e) => {
            push_log(&format!("[retire] backlog candidate read failed: {e}"));
            summary.faults += 1;
            port.persist(&[(crate::ops::COUNTER_RETIRE_EVICT_FAULTS, 1)])
                .await;
            return summary;
        }
    };
    // the SQL's LIMIT is the bound; this is the belt (a port that answered more is cut, never walked)
    let page: Vec<&RetireCandidateRow> = rows.iter().take(RETIRE_BACKLOG_LIMIT as usize).collect();
    for (i, row) in page.iter().enumerate() {
        // the lens's MEDIUM-2: no look (three courier GETs) for an ending the budget could not run
        if !budget.room_for_an_ending(port) {
            summary.deferred += page.len() - i;
            push_log(&format!(
                "[retire] backlog: the pass's statement budget is spent ({} of {}): {} candidate(s) DEFERRED to a later pass",
                budget.spent(port),
                RETIRE_PASS_STATEMENT_BUDGET,
                page.len() - i
            ));
            break;
        }
        summary.scanned += 1;
        let asked_ms = port.now_ms();
        let webhook_evidence = row
            .term_status
            .clone()
            .map(|s| (s, row.term_extra.clone().unwrap_or_default()));
        let evidence = retire_evidence(port, &row.txid, webhook_evidence).await;
        let (counter, line) = if evidence.held() {
            match port.clear_latch(&row.txid).await {
                Ok(()) => {
                    summary.left += 1;
                    (
                        crate::ops::COUNTER_RETIRE_BACKLOG_LEFT,
                        format!(
                            "HELD on the fresh look ({evidence:?}): left alone, its latches cleared"
                        ),
                    )
                }
                Err(e) => {
                    summary.faults += 1;
                    (
                        crate::ops::COUNTER_RETIRE_EVICT_FAULTS,
                        format!("HELD on the fresh look, its latch clear faulted ({e}): asked again later"),
                    )
                }
            }
        } else {
            match retire_verdict_of(
                &evidence.look,
                &evidence.bitails,
                &evidence.woc,
                row.age_secs as i64,
            ) {
                None => {
                    summary.kept += 1;
                    (
                        "",
                        format!("no verdict on the fresh look ({evidence:?}): kept"),
                    )
                }
                Some(reason) => {
                    // the engine-retired pot's first latch (the lens's MEDIUM-1); a latched one's is a no-op
                    let latch = port
                        .latch(RetireStore::PotBeefs, &row.txid, &reason, asked_ms)
                        .await;
                    let end = match latch {
                        Ok(()) => end_retired_pot(port, budget, &row.txid, &reason, asked_ms).await,
                        Err(e) => RetireEnd::Fault(format!("the pot_beefs latch faulted: {e}")),
                    };
                    match end {
                        RetireEnd::Evicted => {
                            summary.evicted += 1;
                            (
                                crate::ops::COUNTER_RETIRE_BACKLOG_EVICTED,
                                format!(
                                    "EVICTED on the fresh look: {}",
                                    retire_eviction_reason(&reason)
                                ),
                            )
                        }
                        RetireEnd::Fault(e) => {
                            summary.faults += 1;
                            (
                                crate::ops::COUNTER_RETIRE_EVICT_FAULTS,
                                format!("the eviction faulted ({e}): asked again later"),
                            )
                        }
                        RetireEnd::Incomplete => {
                            summary.faults += 1;
                            (
                                crate::ops::COUNTER_RETIRE_EVICT_FAULTS,
                                "the eviction was INCOMPLETE (the ledger row is open): counted a fault"
                                    .to_string(),
                            )
                        }
                        RetireEnd::Deferred => {
                            summary.deferred += 1;
                            (
                                "",
                                "its ending DEFERRED (the pass's statement budget is spent)"
                                    .to_string(),
                            )
                        }
                        RetireEnd::Yielded => {
                            summary.kept += 1;
                            (
                                "",
                                "the eviction YIELDED to a readmission: the pot stands".to_string(),
                            )
                        }
                        RetireEnd::Proven => {
                            summary.kept += 1;
                            ("", "a proof landed meanwhile: nothing evicted".to_string())
                        }
                        RetireEnd::NoLivePot | RetireEnd::NotLatched => {
                            summary.kept += 1;
                            (
                                "",
                                "no live latched pot left (ended or proven meanwhile): nothing to do"
                                    .to_string(),
                            )
                        }
                    }
                }
            }
        };
        push_log(&format!("[retire] backlog {}: {line}", row.txid));
        let mut deltas = vec![(crate::ops::COUNTER_RETIRE_BACKLOG_SCANNED, 1)];
        if !counter.is_empty() {
            deltas.push((counter, 1));
        }
        port.persist(&deltas).await;
    }
    summary
}

/// The worker's [`RetirePort`]: D1, Arcade and the two couriers.
struct WorkerRetire<'a> {
    db: &'a worker::D1Database,
    arcade_base: &'a str,
    woc_api_key: Option<&'a str>,
    sources: ProofSources,
    /// bsv-low #836 fold: the chaintracks tip a non-final word's hold is bounded by.
    tracker: Option<Rc<dyn ChainTracker>>,
    /// bsv-low #834 (FIX-834-MERGE): the janitor pass's paced courier counters (`None` for the operator's lever):
    /// every courier look of the retire pass goes through the pass's one pacer.
    counters: Option<CourierCounters>,
}

impl RetirePort for WorkerRetire<'_> {
    async fn arcade(&self, txid: &str, evidence: Option<(String, String)>) -> ArcadeLook {
        self.sources
            .arcade_look_counted(self.arcade_base, txid, evidence, self.counters.as_ref())
            .await
    }
    async fn lock_bound(&self, txid: &str) -> crate::door_words::LockBound {
        crate::admit_fast::stored_lock_bound(self.tracker.as_deref(), self.db, txid).await
    }
    /// bsv-low #868: the mempool witness beside WoC's node (Bitails' positive, else BananaBlocks' native view).
    async fn bitails(&self, txid: &str) -> Option<NetworkPresence> {
        self.sources
            .mempool_witness_presence_counted(txid, self.counters.as_ref())
            .await
            .1
    }
    async fn woc(&self, txid: &str) -> Option<NetworkPresence> {
        self.sources
            .woc_presence_counted(self.woc_api_key, txid, self.counters.as_ref())
            .await
    }
    async fn latch(
        &self,
        store: RetireStore,
        txid: &str,
        reason: &str,
        now_ms: i64,
    ) -> Result<(), String> {
        use crate::d1::Query;
        match store {
            RetireStore::Transactions => {
                Query::new(RETIRE_TRANSACTIONS_SQL)
                    .bind(now_ms)
                    .bind(reason)
                    .bind(txid)
                    .execute(self.db)
                    .await
            }
            RetireStore::PotBeefs => {
                Query::new(RETIRE_POT_BEEFS_SQL)
                    .bind(txid)
                    .execute(self.db)
                    .await
            }
        }
    }
    async fn latched(
        &self,
        store: RetireStore,
        txid: &str,
        reason: &str,
        look: &ArcadeLook,
        now_ms: i64,
    ) {
        use crate::d1::Query;
        let db = self.db;
        // bsv-low #451 slice C (iv): the verdict memo for `/tx-any` (the request path never asks a courier for an
        // index-held row; this pass did, once, here). Fail-soft.
        let kind = verdict_kind_of_retire_reason(reason);
        match Query::new(TX_ANY_VERDICT_UPSERT_SQL)
            .bind(txid)
            .bind(now_ms)
            .bind(kind)
            .bind(reason)
            .execute(db)
            .await
        {
            // bsv-low #626: the memo write counted by its kind (the retire pass is bounded per tick).
            Ok(()) => {
                crate::ops::bump_counter(db, crate::applayer_counters::memo_write_counter(kind), 1)
                    .await
            }
            Err(e) => {
                worker::console_log!("[retire] verdict memo write failed for {txid}: {e}")
            }
        }
        // Evidence on record (write-once: a webhook row already present makes this a no-op). Only the live poll's
        // word: a Recorded look came from that row.
        if let ArcadeLook::Fatal(status, extra) = look {
            crate::ops::record_arc_terminal(db, txid, status, Some(&format!("polled: {extra}")))
                .await;
        }
        worker::console_log!(
            "[retire] dead-letter: {txid} ({}) retired: {reason}",
            store.name()
        );
    }
    async fn end_state(&self, txid: &str) -> Result<RetireEndState, String> {
        Ok(crate::d1::Query::new(RETIRE_END_STATE_SQL)
            .bind(txid)
            .fetch_optional::<RetireEndState>(self.db)
            .await?
            .unwrap_or_default())
    }
    async fn evict(
        &self,
        txid: &str,
        reason: &str,
        asked_ms: u64,
    ) -> Result<RetireEviction, String> {
        // the existing eviction, whole: fail-loud inside (an incomplete pass is counted and logged there and the
        // row stays OPEN for the next accept, proof or eviction to converge); the lens's LOW-2: its incompleteness
        // is answered, so the arm counts it a fault and never an ending
        let outcome =
            crate::admit_fast::evict_txid_everywhere(self.db, txid, reason, asked_ms).await;
        Ok(if outcome.yielded {
            RetireEviction::Yielded
        } else if outcome.incomplete {
            RetireEviction::Incomplete
        } else {
            RetireEviction::Stands
        })
    }
    async fn backlog_candidates(
        &self,
        now_ms: i64,
        start: &str,
    ) -> Result<Vec<RetireCandidateRow>, String> {
        crate::d1::Query::new(RETIRE_BACKLOG_CANDIDATES_SQL)
            .bind(now_ms)
            .bind(start)
            .fetch_all(self.db)
            .await
    }
    async fn clear_latch(&self, txid: &str) -> Result<(), String> {
        use crate::d1::Query;
        Query::new(RETIRE_LATCH_CLEAR_SQL)
            .bind(txid)
            .execute(self.db)
            .await?;
        Query::new(RETIRE_ENGINE_LATCH_CLEAR_SQL)
            .bind(txid)
            .execute(self.db)
            .await?;
        // the memo goes with the latch (the readmission's and the push's rule, the second gate's MEDIUM-3b): a held
        // pot never answers `present: false` from this pass's old word. Fail-soft: the latch is what moves the pot.
        if let Err(e) = Query::new(TX_ANY_VERDICT_DELETE_SQL)
            .bind(txid)
            .execute(self.db)
            .await
        {
            worker::console_log!("[retire] backlog {txid}: verdict memo delete failed ({e})");
        }
        Ok(())
    }
    async fn persist(&self, deltas: &[(&'static str, u64)]) {
        for (name, delta) in deltas {
            if *delta > 0 {
                crate::ops::bump_counter(self.db, name, *delta).await;
            }
        }
    }
    fn statements(&self) -> u64 {
        crate::d1_ledger::statements_noted()
    }
    fn now_ms(&self) -> i64 {
        js_sys::Date::now() as i64
    }
}

/// One retire pass over both proofless stores. Every decision funnels through the pure [`retire_verdict`]
/// ([`retire_candidate`]); a retirement writes the store latch, records the evidence into `arc_terminal` (when it
/// came from the live poll), logs a dead-letter line and (bsv-low #831 half 2) ENDS a retired pot that is still
/// live ([`end_retired_pot`]). The watch GC then drops the row from `proofless_watch` on its next tick. Last, the
/// bounded backlog pass ([`run_retire_backlog`]) looks again at pots latched or engine-retired before the pass
/// evicted. The FIX-831-B lens's MEDIUM-2: the whole pass, the conflict pass that opens it included, runs under ONE
/// statement budget ([`RETIRE_PASS_STATEMENT_BUDGET`]): an ending starts only while it fits, the rest deferred to a
/// later pass and counted (`retire_end_deferred_total`). Stated: the conflict pass's own cost (its eight evictions
/// at most) is spent first and is not deferred by this budget; the arms come before the backlog, so a tick whose
/// arms spend the budget leaves the backlog's page for a later one.
pub(crate) async fn run_retire_pass(
    db: &worker::D1Database,
    arcade_base: &str,
    woc_api_key: Option<&str>,
    sources: ProofSources,
    tracker: Option<Rc<dyn ChainTracker>>,
    counters: Option<CourierCounters>,
) -> RetireSummary {
    use crate::d1::Query;
    let port = WorkerRetire {
        db,
        arcade_base,
        woc_api_key,
        sources,
        tracker,
        counters: counters.clone(),
    };
    let budget = RetireBudget::begin(&port);
    let conflict = crate::admit_fast::confirmed_conflict_pass(db, woc_api_key, sources, counters).await;
    let mut summary = RetireSummary {
        conflict,
        ..RetireSummary::default()
    };
    let now = js_sys::Date::now() as i64;
    // the second gate's LOW-1: request-time absences past their window are dropped here (one statement per tick),
    // so a stranger's random-txid asks never grow the table without bound
    if let Err(e) = Query::new(TX_ANY_VERDICT_GC_SQL)
        .bind(now - TX_ANY_ABSENT_WINDOW_MS)
        .execute(db)
        .await
    {
        worker::console_log!("[retire] verdict memo GC failed: {e}");
    }
    let arm_start = retire_rotation_key(now, RETIRE_ARM_ROTATION_SALT);
    for (candidates_sql, store) in [
        (
            RETIRE_CANDIDATES_TRANSACTIONS_SQL,
            RetireStore::Transactions,
        ),
        (RETIRE_CANDIDATES_POT_BEEFS_SQL, RetireStore::PotBeefs),
    ] {
        let mut q = Query::new(candidates_sql).bind(now);
        if store == RetireStore::PotBeefs {
            q = q.bind(arm_start.as_str());
        }
        let rows: Vec<RetireCandidateRow> = match q.fetch_all(db).await {
            Ok(r) => r,
            Err(e) => {
                worker::console_log!("[retire] candidate scan ({}) failed: {e}", store.name());
                continue;
            }
        };
        for row in rows {
            retire_candidate(&port, &budget, store, &row, &mut summary).await;
        }
    }
    summary.backlog = run_retire_backlog(&port, &budget).await;
    persist_retire_deferred(&port, &summary).await;
    summary.statements = budget.spent(&port);
    summary
}

/// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): the pass's deferred work counted ONCE at its end
/// (`retire_end_deferred_total`: both arms' candidates and endings the budget left, and the backlog's), one statement.
pub(crate) async fn persist_retire_deferred<P: RetirePort>(port: &P, summary: &RetireSummary) {
    let deferred = (summary.end_deferred + summary.backlog.deferred) as u64;
    if deferred > 0 {
        port.persist(&[(crate::ops::COUNTER_RETIRE_END_DEFERRED, deferred)])
            .await;
    }
}

/// PURE: the retire lever's JSON answer (`POST /internal/retire-pass`): the pass's summary and what it cost D1 by
/// its own ledger (`d1_ledger::passes`).
pub fn retire_pass_json(s: &RetireSummary, d1: crate::d1_ledger::Tally) -> serde_json::Value {
    serde_json::json!({
        "scanned": s.scanned,
        "retired": s.retired,
        "keptPresent": s.kept_present,
        "keptUncertain": s.kept_uncertain,
        "conflict": {
            "scanned": s.conflict.scanned,
            "evicted": s.conflict.evicted,
            "faults": s.conflict.faults,
        },
        "evictedOnRetire": s.evicted_on_retire,
        "evictFaults": s.evict_faults,
        "endDeferred": s.end_deferred,
        "statements": s.statements,
        "backlog": {
            "scanned": s.backlog.scanned,
            "evicted": s.backlog.evicted,
            "left": s.backlog.left,
            "kept": s.backlog.kept,
            "faults": s.backlog.faults,
            "deferred": s.backlog.deferred,
        },
        "budget": {
            "statements": RETIRE_PASS_STATEMENT_BUDGET,
            "endReserve": RETIRE_END_RESERVE_STATEMENTS,
            "backlogPage": RETIRE_BACKLOG_WINDOW,
            "backlogLimit": RETIRE_BACKLOG_LIMIT,
        },
        "d1": { "reads": d1.reads, "writes": d1.writes, "stmts": d1.stmts, "maxReads": d1.max_reads },
    })
}

/// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): `POST /internal/retire-pass` (bearer `INTERNAL_TOKEN` in fixed
/// time, as the #576 levers; body empty or `{}`, else 400): ONE retire pass through `run_retire_pass`, the
/// function the scheduled tick calls, with the tick's own Arcade base and WoC key, answered with its summary and its
/// own D1 figures. For the budget tier (`tools/lane-831`, `make ci-d1-budget`), which no longer fires the
/// production tick, and for an operator draining a backlog.
pub async fn internal_retire_pass(
    mut req: worker::Request,
    env: &worker::Env,
) -> worker::Result<worker::Response> {
    let authorization = req.headers().get("authorization").ok().flatten();
    let secret = env.secret("INTERNAL_TOKEN").ok().map(|s| s.to_string());
    if !crate::tip_pass::bearer_ok(authorization.as_deref(), secret.as_deref()) {
        worker::console_log!("POST /internal/retire-pass -> 401");
        return worker::Response::error("unauthorized", 401);
    }
    let raw = req.bytes().await?;
    let body = std::str::from_utf8(&raw).unwrap_or("x").trim();
    if !(body.is_empty() || body == "{}") {
        return worker::Response::error("body must be empty or {}: a pass takes no argument", 400);
    }
    let db = env.d1("OVERLAY_DB")?;
    crate::d1::ensure_overlay_migrations(&db)
        .await
        .map_err(worker::Error::from)?;
    let arcade_base = env
        .var("ARCADE_URL")
        .ok()
        .map(|v| v.to_string())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| crate::broadcaster::ARCADE_DEFAULT_URL.to_string());
    let woc_key = env.secret("WOC_API_KEY").ok().map(|k| k.to_string());
    // bsv-low #834 (FIX-834-MERGE): the operator's lever is no janitor pass and runs unpaced (`None`), as the door
    // does: its courier looks never touch the isolate's janitor cool-down.
    let (summary, by_pass) = crate::d1_ledger::passes(
        "retire",
        run_retire_pass(
            &db,
            &arcade_base,
            woc_key.as_deref(),
            ProofSources::from_env(env),
            crate::lookup_service_chain_tracker(env),
            None,
        ),
    )
    .await;
    let d1 = by_pass.get("retire").copied().unwrap_or_default();
    worker::console_log!(
        "POST /internal/retire-pass -> 200: retire-pass ; scanned={} retired={} kept_present={} kept_uncertain={} conflict: scanned={} evicted={} faults={} {} d1: reads={} writes={} stmts={}",
        summary.scanned,
        summary.retired,
        summary.kept_present,
        summary.kept_uncertain,
        summary.conflict.scanned,
        summary.conflict.evicted,
        summary.conflict.faults,
        summary.end_line(),
        d1.reads,
        d1.writes,
        d1.stmts,
    );
    worker::Response::from_json(&retire_pass_json(&summary, d1))
}

/// PURE: the discovery lever's JSON answer (`POST /internal/missing-spend-pass`): the pass's summary, its JOIN
/// hop-spend bounds and what it cost D1 by its own ledger.
pub fn missing_spend_pass_json(
    s: &MissingSpendSummary,
    d1: crate::d1_ledger::Tally,
) -> serde_json::Value {
    serde_json::json!({
        "scanned": s.scanned,
        "discovered": s.discovered,
        "noHint": s.no_hint,
        "faults": s.faults,
        "hopRows": s.hop_rows,
        "joinHopsMarked": s.join_hops_marked,
        "joinHopReads": s.join_hop_reads,
        "joinHopInputsDeferred": s.join_hop_inputs_deferred,
        "joinHopPotsDeferred": s.join_hop_pots_deferred,
        "budget": {
            "candidates": MISSING_SPEND_PASS_LIMIT,
            "joinInputsPerJoin": overlay_discovery::pot::lowfund_topic_manager::JOIN_HOP_INPUTS_MAX,
            "joinReadsPerPass": overlay_discovery::pot::lowfund_topic_manager::JOIN_HOP_READS_PER_PASS,
        },
        "d1": { "reads": d1.reads, "writes": d1.writes, "stmts": d1.stmts, "maxReads": d1.max_reads },
    })
}

/// bsv-low #837 (the FIX-837 lens's MEDIUM-1): `POST /internal/missing-spend-pass` (bearer `INTERNAL_TOKEN` in fixed
/// time, as the retire lever; body empty or `{}`, else 400): ONE discovery pass through [`discover_missing_spends`]
/// under the tick's own limit, age floor and courier budget, answered with its summary and its own D1 figures, so the
/// budget tier (`tools/lane-837`, `make ci-d1-budget`) measures the JOIN hop-spend write's bound on a populated D1.
pub async fn internal_missing_spend_pass(
    mut req: worker::Request,
    env: &worker::Env,
) -> worker::Result<worker::Response> {
    let authorization = req.headers().get("authorization").ok().flatten();
    let secret = env.secret("INTERNAL_TOKEN").ok().map(|s| s.to_string());
    if !crate::tip_pass::bearer_ok(authorization.as_deref(), secret.as_deref()) {
        worker::console_log!("POST /internal/missing-spend-pass -> 401");
        return worker::Response::error("unauthorized", 401);
    }
    let raw = req.bytes().await?;
    let body = std::str::from_utf8(&raw).unwrap_or("x").trim();
    if !(body.is_empty() || body == "{}") {
        return worker::Response::error("body must be empty or {}: a pass takes no argument", 400);
    }
    let db = env.d1("OVERLAY_DB")?;
    crate::d1::ensure_overlay_migrations(&db)
        .await
        .map_err(worker::Error::from)?;
    let pot_storage = crate::d1_discovery::D1PotStorage::new(std::rc::Rc::new(db));
    let fetcher = crate::courier_fetcher(env, crate::lookup_service_chain_tracker(env))
        .with_budget(MISSING_SPEND_FETCH_BUDGET);
    let (summary, by_pass) = crate::d1_ledger::passes(
        "missing_spends",
        discover_missing_spends(
            &pot_storage,
            &fetcher,
            MISSING_SPEND_PASS_LIMIT,
            MISSING_SPEND_MIN_AGE_SECS,
        ),
    )
    .await;
    let d1 = by_pass.get("missing_spends").copied().unwrap_or_default();
    worker::console_log!(
        "POST /internal/missing-spend-pass -> 200: scanned={} discovered={} join_hops_marked={} join_hop_reads={} join_hop_inputs_deferred={} join_hop_pots_deferred={} d1: reads={} writes={} stmts={}",
        summary.scanned,
        summary.discovered,
        summary.join_hops_marked,
        summary.join_hop_reads,
        summary.join_hop_inputs_deferred,
        summary.join_hop_pots_deferred,
        d1.reads,
        d1.writes,
        d1.stmts,
    );
    worker::Response::from_json(&missing_spend_pass_json(&summary, d1))
}

// ============================================================================
// /arc-ingest push consumer (bsv-low #228 — push is the PRIMARY proof source)
// ============================================================================

/// What one pushed proof landed in the LOW pot stores.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PushedPotSummary {
    /// The `pot_beefs` row for this txid was stitched + compacted (it drops
    /// out of the pot-beef poll pass's candidate set).
    pub pot_beef_compacted: bool,
    /// `pot_records` rows upgraded to `spentConfirmed = 1` because this txid
    /// is their recorded spender (they drop out of the #186 spend chaser).
    pub spends_confirmed: usize,
    /// bsv-low#301 gate M1: rows selected by `spendingTxid = <this txid>`
    /// whose guarded confirm then MISSED — the pointer moved off this txid
    /// in the row-loop window (the #301 race, narrower window). Nothing
    /// written; the row re-chases or was competing-confirmed (the
    /// `complete_spend_confirmations` case analysis applies verbatim).
    pub spends_cas_missed: usize,
    /// bsv-low#301 gate M2: CAS confirm writes that ERRORED (storage/driver
    /// fault) — counted so a total-RETURNING driver failure self-announces
    /// here too, not only in the poll chaser.
    pub spends_cas_errors: usize,
    /// bsv-low M19 R2: CONFIRMED rows whose `spentHeight` MOVED because this
    /// pushed, verified proof names a different block than the stored
    /// confirmation (Arcade's `reorg_reanchor`, or any later MINED for the
    /// same spender): a re-anchor is a REPLACEMENT, never a `cas_missed`.
    pub spends_reanchored: usize,
    /// bsv-low M19 R2: the stored pot BEEF's bump was REPLACED by this push
    /// because it named a different block (the old anchor was an orphan's).
    pub pot_beef_reanchored: bool,
    /// THE 64-BYTE RULE (lane COINBASE-100, Part C): the spender's stored
    /// bytes are a transaction of exactly 64 bytes, so no row was confirmed
    /// or re-anchored on this path's word (the rows it spends stay as they
    /// were). The push lands nothing, as for a proof that does not read.
    pub spender_ambiguous: bool,
}

impl PushedPotSummary {
    /// Whether the push landed in ANY pot store.
    pub fn landed_anything(&self) -> bool {
        self.pot_beef_compacted
            || self.spends_confirmed > 0
            || self.spends_reanchored > 0
            || self.pot_beef_reanchored
    }
}

/// wasm-safe log: `worker::console_log!` panics off-wasm ("function not
/// implemented on non-wasm32 targets"). Used by every path native unit tests
/// exercise — the push consumer, the params backfill, and (since the
/// bsv-low#304 gate round) the pot-beef poll pass incl. its
/// stored-bump-failed-reverify branch. `pub(crate)` since bsv-low#309: the
/// natively-tested advert-lifecycle passes log through it too.
pub(crate) fn push_log(msg: &str) {
    #[cfg(all(test, not(target_arch = "wasm32")))]
    TEST_PROOF_LOGS.with(|logs| logs.borrow_mut().push(msg.to_string()));
    #[cfg(target_arch = "wasm32")]
    worker::console_log!("{}", msg);
    #[cfg(not(target_arch = "wasm32"))]
    eprintln!("{msg}");
}

/// Fold an `/arc-ingest`-pushed, ALREADY-chaintracks-VERIFIED bump for `txid`
/// into the LOW pot stores, so the poll passes skip the tx entirely:
///
/// 1. `pot_beefs`: if a stored BEEF for `txid` exists and is not yet
///    VERIFIED-proven (the `proof_verified` latch, bsv-low#304 — NOT byte
///    structure: a structurally-bumped admit row carries an untrusted bump
///    this free verified push should REPLACE and latch), stitch the bump,
///    trim, and [`PotStorage::compact_pot_beef`](overlay_discovery::pot::storage::PotStorage::compact_pot_beef) (which re-checks the
///    proof, fail-closed) — same shape as one [`complete_pot_beef_proofs`]
///    candidate, minus the courier fetch.
/// 2. `pot_records`: every outpoint whose recorded spender is `txid` and is
///    still unconfirmed is upgraded via the #301 GUARDED CAS
///    ([`PotStorage::mark_confirmed_for_spender`](overlay_discovery::pot::storage::PotStorage::mark_confirmed_for_spender)) — the spending tx
///    verifiably mined, which is exactly the #186 chaser's latch condition.
///    The rows were SELECTED by `spendingTxid = txid`, but the selection and
///    the per-row writes straddle awaits (gate M1 — the same race class the
///    chaser closed, narrower window): an unguarded confirmed `mark_spent`
///    would re-write the pointer from the stale selection, silently
///    resetting a reorg-confirmed S2 that landed mid-loop — invisible to
///    every re-chase. A CAS miss writes nothing and is counted
///    (`spends_cas_missed`); the chaser's re-visit case analysis applies
///    verbatim (still-unconfirmed rows re-surface, competing-confirmed rows
///    are terminal).
///
/// SECURITY PRECONDITION / LOAD-BEARING GUARD: the caller MUST have verified
/// `bump_hex` against chaintracks for `txid` first. This function has NO
/// chaintracks bar of its own — its ONLY chaintracks guard is the
/// `verify_bump` → 422 refusal in the `/arc-ingest` route
/// (`routes.rs::arc_ingest`, "Callback merklePath failed chaintracks
/// verification") sitting in front of its single production caller. Because
/// what it writes latches the bsv-low#304 `proof_verified` trust flag
/// (via `compact_pot_beef`), ADDING A NEW CALLER WITHOUT AN EQUIVALENT
/// CHAINTRACKS VERIFY WOULD REOPEN THE FAKE-BUMP HOLE #304 CLOSED. The
/// function still fails closed on its own STRUCTURAL account: a bump that
/// doesn't parse/stitch/prove writes nothing, and `compact_pot_beef`
/// re-checks the (structural) proof at the storage layer — but structure is
/// not chain truth; the route's 422 is the chain bar.
///
/// Best-effort per store: a failure in one store is logged and does not block
/// the other (the poll backstop still covers whatever didn't land).
pub async fn apply_pushed_proof_to_pot_stores(
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    txid: &str,
    bump_hex: &str,
) -> PushedPotSummary {
    let mut summary = PushedPotSummary::default();

    // Defense-in-depth: the route has already chaintracks-verified this bump,
    // but a structurally malformed one (unparseable, or not containing this
    // txid's leaf) must latch NOTHING here either — fail-closed, the poll
    // backstop keeps covering the rows.
    let structurally_ok =
        beef_limits::merkle_path_from_hex(bump_hex, beef_limits::PUSH_PROOF_MAX_BYTES)
            .ok()
            .and_then(|mp| mp.compute_root(Some(txid)).ok())
            .is_some();
    if !structurally_ok {
        push_log(&format!(
            "[arc-ingest] {txid} pushed bump is malformed — nothing latched"
        ));
        return summary;
    }

    // 1. pot_beefs stitch + compact. Gate on the VERIFIED latch, not byte
    // structure (bsv-low#304 gate LOW-2): a structurally-bumped row whose
    // latch is still 0 carries an UNTRUSTED admit-path bump — this push's
    // route-verified bump replaces it and latches for free (no courier, no
    // poll-pass wait). A latch-read fault degrades to "unverified" — worst
    // case a redundant VERIFYING write, never a trust strengthening.
    let already_verified = pot_storage
        .pot_beef_proof_verified(txid)
        .await
        .unwrap_or(false);
    // bsv-low M19 R2: the block this (route-verified) push names, as an
    // ANCHOR (height + the root the bump computes; round-2 review M2). A
    // stored VERIFIED bump that names a DIFFERENT block, by height OR by
    // root (a tx in both competing blocks keeps its height), is an orphan's
    // anchor (the 2026-09-07 class: Arcade pushed the 34 MB block's proofs
    // within 5 s, then re-anchored to the canonical block 36 min later):
    // the push REPLACES it — the verified latch is no longer a reason to skip.
    let pushed_anchor =
        beef_limits::merkle_path_from_hex(bump_hex, beef_limits::PUSH_PROOF_MAX_BYTES)
            .ok()
            .and_then(|mp| {
                mp.compute_root(Some(txid)).ok().map(|root| {
                    overlay_discovery::pot::reorg::BumpAnchor {
                        height: u64::from(mp.block_height),
                        root: root.to_ascii_lowercase(),
                    }
                })
            });
    let pushed_height = pushed_anchor.as_ref().map(|a| a.height);
    match pot_storage.get_beef(txid).await {
        Ok(Some(stored_beef))
            if beef_limits::held_entry_is_ambiguous_merkle_leaf(&stored_beef, txid) =>
        {
            // THE 64-BYTE RULE at the spend latches (CVE-2017-12842; bsv-rs
            // 0.8.15, GHSA-jjhc-7hvh-c3hm): the spender's own bytes, held,
            // are exactly 64 bytes, so this path is never its proof. Nothing
            // is stitched (the compaction's own gate refuses it too), and the
            // spend confirmation and re-anchor below are not run: every row
            // it spends stays the unconfirmed (or confirmed) pointer it was.
            summary.spender_ambiguous = true;
            push_log(&format!(
                "[arc-ingest] {txid} the spender's stored bytes are exactly 64 bytes: its path is not \
                 its proof, nothing latched"
            ));
            return summary;
        }
        Ok(Some(stored_beef)) => {
            let stored_anchor = crate::reorg_sweep::stored_bump_anchor(&stored_beef, txid);
            let reanchor = already_verified
                && pushed_anchor.as_ref().is_some_and(|p| {
                    overlay_discovery::pot::reorg::is_reanchor(stored_anchor.as_ref(), p)
                });
            if !already_verified || reanchor {
                match stitch_and_trim_pot_beef(txid, &stored_beef, bump_hex) {
                    Some(compacted) => match pot_storage.compact_pot_beef(txid, &compacted).await {
                        Ok(()) => {
                            summary.pot_beef_compacted = true;
                            if reanchor {
                                summary.pot_beef_reanchored = true;
                                push_log(&format!(
                                    "[arc-ingest] {txid} pot-beef RE-ANCHORED {stored_anchor:?} → {pushed_anchor:?} (the stored bump named an orphan's block)"
                                ));
                            }
                        }
                        Err(e) => {
                            push_log(&format!("[arc-ingest] {txid} pot-beef compact failed: {e}"));
                        }
                    },
                    None => {
                        // Fail-closed: an unstitchable pushed bump writes nothing;
                        // the poll backstop retries this row later.
                        push_log(&format!(
                            "[arc-ingest] {txid} pot-beef stitch failed (backstop will retry)"
                        ));
                    }
                }
            }
        }
        Ok(None) => {} // no pot beef — nothing to do
        Err(e) => push_log(&format!("[arc-ingest] {txid} pot-beef read failed: {e}")),
    }

    // 2. pot_records spend-confirmation latch (this txid as the spender).
    //
    // THE 64-BYTE RULE, where no bytes of the spender are held here (no
    // `pot_beefs` row, or its read faulted): only a txid and a path are in
    // hand, and no read is added on this route for them. The bound, from the
    // transaction format: a transaction of one input and one output
    // serializes to 60 + (unlocking script) + (locking script) bytes, so one
    // of 64 bytes holds 4 bytes of script in all, and its input's outpoint
    // is bytes 5..41. A row is selected here only by `spendingTxid = txid`,
    // a pointer written for a transaction whose bytes hash to `txid` and
    // consume an INDEXED outpoint (`ls_pot` after the engine's walk, or the
    // discovery pass after its content-addressed binding read; a pointer the
    // re-point on the broadcaster's word wrote (`repoint_arcade_named`) names
    // a txid whose bytes were not read, and its confirmation rests on that
    // word). (a) A FORGED
    // entry (the two child hashes of an inner node of a real block's tree)
    // has those 36 bytes fixed by the two hash outputs: naming a chosen
    // outpoint is a preimage of 288 chosen bits, so its bytes never consume
    // an indexed outpoint, and other bytes hashing to the same `txid` are a
    // collision. (b) A genuine 64-byte transaction that a true path proves
    // is mined; a false path for it needs its bytes to be an inner node,
    // which is (a).
    // #284: a confirm-only latch — no spender raw in hand → verdict = None
    // (the stored verdict/verdictTxid are left UNCHANGED); the spentHeight
    // rides along from the (route-verified, structurally re-checked) bump.
    let spent_height =
        beef_limits::merkle_path_from_hex(bump_hex, beef_limits::PUSH_PROOF_MAX_BYTES)
            .ok()
            .map(|mp| u64::from(mp.block_height));
    match pot_storage.find_unconfirmed_by_spending_txid(txid).await {
        Ok(records) => {
            for rec in records {
                // #301 gate M1: the guarded CAS — the row was selected BY
                // spendingTxid = txid, so a hit changes no pointer (and the
                // old unguarded write's pointer re-write is gone); a miss
                // means the pointer moved mid-loop → write NOTHING, count.
                match pot_storage
                    .mark_confirmed_for_spender(&rec.txid, rec.output_index, txid, spent_height)
                    .await
                {
                    Ok(true) => {
                        summary.spends_confirmed += 1;
                        // bsv-low loop 6 (2026-09-07): this latch is the FIRST time the
                        // index knows a mined spend (Arcade's MINED push, ~4.5 min after
                        // the block) — and it used to notify nobody: the seat's row and
                        // card waited for a client re-read or the 15-min cron's flush.
                        // Note the outpoint; the route flushes ONE pot-changed webhook
                        // (`pot_changes`), the app-layer files each seat's `pot` event.
                        crate::pot_changes::note(&rec.txid, rec.output_index);
                    }
                    Ok(false) => {
                        summary.spends_cas_missed += 1;
                        push_log(&format!(
                            "[arc-ingest] {}:{} pointer moved off {txid} in the row-loop window \
                             (bsv-low#301) — confirmed NOTHING; the poll chaser covers the row",
                            rec.txid, rec.output_index
                        ));
                    }
                    Err(e) => {
                        summary.spends_cas_errors += 1;
                        push_log(&format!(
                            "[arc-ingest] {}:{} spend-confirm CAS failed: {e}",
                            rec.txid, rec.output_index
                        ));
                    }
                }
            }
        }
        Err(e) => push_log(&format!("[arc-ingest] {txid} spender lookup failed: {e}")),
    }

    // 3. bsv-low M19 R2: rows ALREADY CONFIRMED by this spender at a
    //    different height are RE-ANCHORED to the block this verified push
    //    names (a re-anchor is a replacement, never a cas_missed). A
    //    height-less confirmation is FILLED, not re-anchored, by the confirm
    //    arm above (`is_reanchor` is false for it).
    if let Some(new_height) = pushed_height {
        match pot_storage.find_confirmed_by_spending_txid(txid).await {
            Ok(records) => {
                for rec in records {
                    // a row holds only a height: the same height is the same
                    // anchor for it (the stored BUMP above is what a same-height
                    // root change replaces); a height-less row is the confirm
                    // arm's fill, never a re-anchor
                    if rec.spent_height.is_none() || rec.spent_height == Some(new_height) {
                        continue;
                    }
                    match pot_storage
                        .reanchor_confirmed_for_spender(
                            &rec.txid,
                            rec.output_index,
                            txid,
                            new_height,
                        )
                        .await
                    {
                        Ok(true) => {
                            summary.spends_reanchored += 1;
                            push_log(&format!(
                                "[arc-ingest] {}:{} RE-ANCHORED {:?} → {new_height} on the verified push for {txid}",
                                rec.txid, rec.output_index, rec.spent_height
                            ));
                            crate::pot_changes::note(&rec.txid, rec.output_index);
                        }
                        Ok(false) => summary.spends_cas_missed += 1,
                        Err(e) => {
                            summary.spends_cas_errors += 1;
                            push_log(&format!(
                                "[arc-ingest] {}:{} re-anchor CAS failed: {e}",
                                rec.txid, rec.output_index
                            ));
                        }
                    }
                }
            }
            Err(e) => push_log(&format!(
                "[arc-ingest] {txid} confirmed-spender lookup failed: {e}"
            )),
        }
    }
    summary
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "test code")]
pub(crate) mod tests {
    use super::*;
    use bsv_rs::transaction::MockChainTracker;

    #[tokio::test]
    async fn load_0112_root_rung_limit_counts_actual_http_attempts() {
        let fetcher = ChainProofFetcher::new(None)
            .with_sources(ProofSources::parse("bitails,woc,bananablocks"));
        TEST_HTTP_RESPONSES.with(|r| r.borrow_mut().clear());
        TEST_HTTP_CALLS.with(|c| c.set(0));
        let meter = overlay_engine::meter::LoadMeter::default();
        meter
            .scope(overlay_engine::meter::root_scope(async {
                for n in 0..4 {
                    assert!(matches!(
                        fetcher.fetch_raw_hex(&format!("{n:064x}")).await,
                        Err(GASPError::DefinitiveNotFound(_))
                    ));
                }
                assert!(matches!(
                    fetcher.fetch_raw_hex(TXID).await,
                    Err(GASPError::CourierBudget)
                ));
            }))
            .await;
        assert_eq!(TEST_HTTP_CALLS.with(Cell::get), 12);
        assert_eq!(meter.snapshot().courier_rungs, 12);
        assert_eq!(meter.snapshot().calls_out, 12);
    }

    #[tokio::test]
    async fn load_0112_raw_absence_requires_all_three_definite_answers() {
        let fetcher = ChainProofFetcher::new(None)
            .with_sources(ProofSources::parse("bitails,woc,bananablocks"));
        TEST_HTTP_RESPONSES.with(|r| r.borrow_mut().clear());
        TEST_HTTP_CALLS.with(|c| c.set(0));
        let result = fetcher.fetch_raw_hex(TXID).await;
        assert!(
            matches!(result, Err(GASPError::DefinitiveNotFound(_))),
            "{result:?}"
        );
        assert_eq!(TEST_HTTP_CALLS.with(Cell::get), 3);
        for status in [429, 500, 503] {
            TEST_HTTP_RESPONSES.with(|r| {
                r.borrow_mut().insert(
                    format!("{}/tx/{TXID}/hex", fetcher.woc_base),
                    (status, "not found".into()),
                );
            });
            assert!(!matches!(
                fetcher.fetch_raw_hex(TXID).await,
                Err(GASPError::DefinitiveNotFound(_))
            ));
        }
        TEST_HTTP_RESPONSES.with(|r| {
            r.borrow_mut().insert(
                format!("{}/tx/{TXID}/hex", fetcher.woc_base),
                (200, "Transaction not found".into()),
            );
        });
        assert!(matches!(
            fetcher.fetch_raw_hex(TXID).await,
            Err(GASPError::DefinitiveNotFound(_))
        ));
        let disabled = ChainProofFetcher::new(None);
        assert!(!matches!(
            disabled.fetch_raw_hex(TXID).await,
            Err(GASPError::DefinitiveNotFound(_))
        ));
    }

    const TXID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const HEIGHT: u32 = 830_000;

    // ── INCIDENT D1-CALLBACK-FLOOD 2026-09-01: the three pure decisions ──

    #[tokio::test]
    async fn proofs_completion_lands_after_shared_budget_is_spent() {
        use overlay_engine::storage::{memory::MemoryStorage, Storage};
        use overlay_engine::types::Output;
        let tx = Transaction::from_hex(&format!(
            "0100000001{}0000000000ffffffff010100000000000000015100000000",
            "12".repeat(32)
        ))
        .unwrap();
        let txid = tx.id();
        let tsc =
            serde_json::json!({"index":1,"txOrId":txid,"nodes":["22".repeat(32)]}).to_string();
        let bump = tsc_body_to_bump_hex(&tsc, 904734).unwrap();
        let root = MerklePath::from_hex(&bump)
            .unwrap()
            .compute_root(Some(&txid))
            .unwrap();
        let mut tracker = bsv_rs::transaction::MockChainTracker::new(1_000_000);
        tracker.add_root(904734, root);
        let tracker: Rc<dyn ChainTracker> = Rc::new(tracker);
        TEST_HTTP_RESPONSES.with(|responses| {
            let mut responses = responses.borrow_mut();
            responses.clear();
            responses.insert(
                format!("{DEFAULT_WOC_BASE}/tx/hash/{txid}"),
                (200, r#"{"blockheight":904734}"#.into()),
            );
            responses.insert(
                format!("{DEFAULT_WOC_BASE}/tx/{txid}/proof/tsc"),
                (200, format!("[{tsc}]")),
            );
        });
        let shared = Rc::new(
            ChainProofFetcher::new(Some(tracker.clone()))
                .with_sources(ProofSources::parse("woc"))
                .with_budget(0),
        );
        assert!(shared.verified_proof_for(&txid).await.is_none());
        let store = MemoryStorage::new();
        store
            .insert_output(&Output {
                txid: txid.clone(),
                output_index: 0,
                topic: "test".into(),
                spent: false,
                output_script: vec![0x51],
                satoshis: 1,
                outputs_consumed: vec![],
                consumed_by: vec![],
                beef: Some(tx.to_beef(true).unwrap()),
                block_height: None,
                score: Some(1.0),
            })
            .await
            .unwrap();
        let mut engine = overlay_engine::engine::Engine::new(
            HashMap::new(),
            HashMap::new(),
            Box::new(store),
            None,
            Default::default(),
        );
        engine.set_ancestor_fetcher(shared.clone());
        let completion = ChainProofFetcher::new(Some(tracker))
            .with_sources(ProofSources::parse("woc"))
            .with_budget(crate::TRANSACTION_PROOF_FETCH_BUDGET);
        assert_eq!(
            engine
                .complete_missing_proofs(1, 0)
                .await
                .unwrap()
                .completed,
            0
        );
        assert_eq!(
            engine
                .complete_missing_proofs_with(
                    &completion,
                    crate::TRANSACTION_PROOF_COMPLETION_LIMIT,
                    0
                )
                .await
                .unwrap()
                .completed,
            1
        );
        assert_eq!(shared.budget.get(), 0);
        assert_eq!(
            completion.budget.get(),
            crate::TRANSACTION_PROOF_FETCH_BUDGET - 1
        );
        let row = engine
            .storage()
            .find_output(&txid, 0, Some("test"), None, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            beef_limits::own_proof(row.beef.as_ref().unwrap(), &txid)
                .unwrap()
                .unwrap()
                .to_hex(),
            bump
        );
    }

    fn proofs_fixture_responses(txid: &str) {
        TEST_HTTP_RESPONSES.with(|responses| {
            let mut responses = responses.borrow_mut();
            responses.clear();
            responses.insert(
                format!("{DEFAULT_WOC_BASE}/tx/hash/{txid}"),
                (200, r#"{"blockheight":904734}"#.into()),
            );
            responses.insert(
                format!("{DEFAULT_WOC_BASE}/tx/{txid}/proof/tsc"),
                (200, include_str!("../tests/fixtures/proof-woc.json").into()),
            );
        });
    }

    #[tokio::test]
    async fn proofs_diagnostics_share_parser_and_leave_state_untouched() {
        let txid = "11".repeat(32);
        proofs_fixture_responses(&txid);
        let hex =
            tsc_body_to_bump_hex(include_str!("../tests/fixtures/proof-bitails.json"), 904734)
                .unwrap();
        let root = MerklePath::from_hex(&hex)
            .unwrap()
            .compute_root(Some(&txid))
            .unwrap();
        let mut tracker = bsv_rs::transaction::MockChainTracker::new(1_000_000);
        tracker.add_root(904734, root);
        let fetcher =
            ChainProofFetcher::new(Some(Rc::new(tracker))).with_sources(ProofSources::parse("woc"));
        let probe = fetcher.diagnose_rung("woc", &txid).await;
        let json = serde_json::to_value(&probe).unwrap();
        assert_eq!(json["judge"], "valid");
        assert_eq!(json["requests"][0]["httpStatus"], 200);
        assert_eq!(json["requests"][1]["parseResult"], "bump");
        assert!(json.get("bump").is_none());
        assert_eq!(probe.bump, Some(hex.clone()));
        assert!(fetcher.rung_stats().is_empty());
        assert!(fetcher.proof_memo.borrow().is_empty());
        assert_eq!(fetcher.budget.get(), DEFAULT_FETCH_BUDGET);
        assert_eq!(fetcher.verified_proof_for(&txid).await, Some(hex));
    }

    /// Amended by bsv-low #834: pruned Bitails' `/tx` 404 for a proofless subject is "could not look" on BOTH
    /// families (it was a legacy fault and a `notfound` ask): never a fault, outside the cell's denominator.
    #[tokio::test]
    async fn obs_625_bitails_unmined_404_is_notfound_in_the_new_family_only() {
        TEST_HTTP_RESPONSES.with(|responses| responses.borrow_mut().clear());
        let counts = CourierCounters::new(crate::courier_counters::Reader::Janitor);
        let fetcher = ChainProofFetcher::new(None)
            .with_sources(ProofSources::parse("bitails"))
            .with_courier_counters(counts.clone());
        let probe = fetcher.diagnose_rung("bitails", &"ab".repeat(32)).await;
        fetcher.note_proof_probe(&probe).await;
        assert!(!probe.fault);
        assert_eq!(probe.parse_result, "could-not-look");
        assert_eq!(fetcher.proof_tallies.borrow()["bitails"].fault, 0);
        assert_eq!(fetcher.proof_tallies.borrow()["bitails"].couldnotlook, 1);
        fetcher
            .fetch_verified_proof(&"ab".repeat(32))
            .await
            .unwrap();
        let rows = counts.take();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows["courier_janitor_bitails_couldnotlook_total"], 1);
    }

    #[tokio::test]
    async fn obs_625_spend_and_presence_readers_split_shape_from_transport() {
        use crate::courier_counters::Reader;
        let txid = "ab".repeat(32);
        let spent = format!(
            r#"{{"outputs":[{{"index":0,"spent":true,"spentIn":{{"txid":"{}"}}}}]}}"#,
            "cd".repeat(32)
        );
        // bsv-low #834: the janitor's per-output spend 404 from pruned Bitails is "could not look"; the door's
        // presence read keeps its 404 `notfound`.
        for (status, body, outcome, door_outcome) in [
            (404, "", "couldnotlook", "notfound"),
            (503, "", "fault", "fault"),
            (200, "broken json", "shape", "shape"),
            (200, spent.as_str(), "ok", "ok"),
        ] {
            let counts = CourierCounters::new(Reader::Janitor);
            let fetcher = ChainProofFetcher::new(None)
                .with_sources(ProofSources::parse("bitails"))
                .with_courier_counters(counts.clone());
            let url = bitails_tx_url(DEFAULT_BITAILS_BASE, &txid);
            TEST_HTTP_RESPONSES.with(|r| r.borrow_mut().insert(url.clone(), (status, body.into())));
            let _ = fetcher
                .call_rung("bitails_tx", &url, None, |s, b| {
                    parse_bitails_tx_spend_body(s, b, &txid, 0)
                })
                .await;
            let rows = counts.take();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[&format!("courier_janitor_bitails_{outcome}_total")], 1);
            let door = CourierCounters::new(Reader::Door);
            let _ = ProofSources::parse("bitails")
                .bitails_presence_counted(&txid, Some(&door))
                .await;
            let rows = door.take();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[&format!("courier_door_bitails_{door_outcome}_total")], 1);
        }
    }

    #[tokio::test]
    async fn obs_625_bitails_pruned_spend_answer_is_notfound_not_shape() {
        let txid = "ab".repeat(32);
        let counts = CourierCounters::new(crate::courier_counters::Reader::Janitor);
        let fetcher = ChainProofFetcher::new(None)
            .with_sources(ProofSources::parse("bitails"))
            .with_courier_counters(counts.clone());
        let url = bitails_tx_url(DEFAULT_BITAILS_BASE, &txid);
        let pruned = r#"{"outputs":[{"index":0,"spent":""}]}"#;
        TEST_HTTP_RESPONSES.with(|r| r.borrow_mut().insert(url.clone(), (200, pruned.into())));
        let call = fetcher
            .call_rung("bitails_tx", &url, None, |s, b| parse_bitails_tx_spend_body(s, b, &txid, 0))
            .await;
        // The ladder keeps "could not look"; the courier family counts it apart (bsv-low #834: `couldnotlook`,
        // outside the cell's asks), and it is no fault on the legacy tally either.
        assert!(matches!(call, RungCall::Fault(_)));
        let rows = counts.take();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows["courier_janitor_bitails_couldnotlook_total"], 1);
        assert_eq!(fetcher.rung_stats()["bitails_tx"].fault, 0);
        assert_eq!(fetcher.rung_stats()["bitails_tx"].couldnotlook, 1);
    }

    #[tokio::test]
    async fn obs_625_budget_stops_and_disabled_sources_are_not_asks() {
        TEST_HTTP_RESPONSES.with(|r| r.borrow_mut().clear());
        let counts = CourierCounters::new(crate::courier_counters::Reader::Door);
        let disabled = ChainProofFetcher::new(None).with_courier_counters(counts.clone());
        let _ = disabled.fetch_raw_hex(TXID).await;
        assert!(counts.take().is_empty());
        let enabled = ChainProofFetcher::new(None)
            .with_sources(ProofSources::parse("bitails"))
            .with_courier_counters(counts.clone());
        overlay_engine::meter::root_scope(async {
            for n in 0..16 {
                let _ = enabled.fetch_raw_hex(&format!("{n:064x}")).await;
            }
        })
        .await;
        assert_eq!(counts.take()["courier_door_bitails_notfound_total"], 12);
    }

    /// The lens's MEDIUM-1: a proof rung's 404 stays a FAULT on the legacy
    /// tally (the `courier_{rung}_fault_total` row, the `[proof]` line and the
    /// probe's `parseResult`), exactly as on main b4ae1c6; only the new
    /// per-reader family records it `notfound`.
    #[tokio::test]
    async fn obs_625_fold_a_proof_rung_404_is_a_legacy_fault_and_a_new_notfound() {
        TEST_PROOF_LOGS.with(|logs| logs.borrow_mut().clear());
        TEST_HTTP_RESPONSES.with(|r| r.borrow_mut().clear());
        let counts = CourierCounters::new(crate::courier_counters::Reader::Janitor);
        let fetcher = ChainProofFetcher::new(None)
            .with_sources(ProofSources::parse("woc"))
            .with_courier_counters(counts.clone());
        let txid = "44".repeat(32);
        assert!(fetcher.verified_proof_for(&txid).await.is_none());
        assert_eq!(fetcher.proof_tallies.borrow()["woc"].fault, 1);
        assert_eq!(
            TEST_PROOF_LOGS.with(|logs| logs.borrow().clone()),
            vec!["[proof] rung=woc status=Some(404) parse=http-error judge=not-run".to_string()]
        );
        let rows = counts.take();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows["courier_janitor_woc_notfound_total"], 1);
        let probe = fetcher.diagnose_rung("woc", &txid).await;
        assert_eq!(probe.parse_result, "http-error");
        assert!(probe.fault);
        assert_eq!(
            serde_json::to_value(&probe).unwrap()["parseResult"],
            "http-error"
        );
    }

    /// `fetch_verified_proof_or_silence`: `Ok(None)` only where every rung gave a word (not-found, unmined, a path
    /// our headers refuse); a rung that gave none (429, 5xx, a body that does not read, a height with no header)
    /// makes it an `Err`. A rung with the path answers whatever another did. The plain read's answer is unmoved.
    #[tokio::test]
    async fn form_w1_the_ladder_tells_no_path_from_no_answer() {
        let txid = "11".repeat(32);
        let hex =
            tsc_body_to_bump_hex(include_str!("../tests/fixtures/proof-woc.json"), 904734).unwrap();
        let root = MerklePath::from_hex(&hex)
            .unwrap()
            .compute_root(Some(&txid))
            .unwrap();
        let ladder = |root: Option<&str>| {
            let mut tracker = bsv_rs::transaction::MockChainTracker::new(1_000_000);
            if let Some(root) = root {
                tracker.add_root(904734, root.to_string());
            }
            ChainProofFetcher::new(Some(Rc::new(tracker)))
                .with_sources(ProofSources::parse("arcade,bitails,woc"))
        };
        let arcade = format!("{DEFAULT_ARCADE_URL}/tx/{txid}");
        let bitails = format!("{DEFAULT_BITAILS_BASE}/tx/{txid}");
        let woc = format!("{DEFAULT_WOC_BASE}/tx/hash/{txid}");
        let clear = || TEST_HTTP_RESPONSES.with(|r| r.borrow_mut().clear());
        let answer = |url: &str, status: u16, body: &str| {
            TEST_HTTP_RESPONSES.with(|r| r.borrow_mut().insert(url.into(), (status, body.into())))
        };
        // Every rung: not-found.
        clear();
        assert_eq!(
            ladder(None).fetch_verified_proof_or_silence(&txid).await,
            Ok(None)
        );
        for (url, status, body, silent) in [
            (&arcade, 503, "", true),
            (&arcade, 200, "not json", true),
            (&arcade, 200, r#"{"txStatus":"SEEN_ON_NETWORK"}"#, false),
            (&bitails, 500, "", true),
            (&woc, 429, "", true),
            (&woc, 200, r#"{"blockheight":0}"#, false),
        ] {
            clear();
            answer(url, status, body);
            let fetcher = ladder(None);
            let told = fetcher.fetch_verified_proof_or_silence(&txid).await;
            assert_eq!(told.is_err(), silent, "{url} {status} {body}: {told:?}");
            assert_eq!(
                fetcher.fetch_verified_proof_exhaustive(&txid).await,
                Ok(None)
            );
        }
        // WoC has the path: taken though Arcade gave no word; refused by our headers, a word.
        proofs_fixture_responses(&txid);
        answer(&arcade, 503, "");
        let found = ladder(Some(&root))
            .fetch_verified_proof_or_silence(&txid)
            .await;
        assert_eq!(found, Ok(Some(hex)));
        proofs_fixture_responses(&txid);
        let refused = ladder(Some(&"22".repeat(32)))
            .fetch_verified_proof_or_silence(&txid)
            .await;
        assert_eq!(refused, Ok(None));
    }

    #[tokio::test]
    async fn proofs_rung_failures_are_counted_and_logged_once() {
        TEST_PROOF_LOGS.with(|logs| logs.borrow_mut().clear());
        TEST_HTTP_RESPONSES.with(|responses| responses.borrow_mut().clear());
        let fetcher = ChainProofFetcher::new(None).with_sources(ProofSources::parse("woc"));
        for n in 1..=3 {
            assert!(fetcher
                .verified_proof_for(&format!("{n:064x}"))
                .await
                .is_none());
        }
        assert_eq!(fetcher.proof_tallies.borrow()["woc"].fault, 3);
        assert_eq!(
            TEST_PROOF_LOGS.with(|logs| logs
                .borrow()
                .iter()
                .filter(|s| s.contains("rung=woc"))
                .count()),
            1
        );
        let txid = "11".repeat(32);
        proofs_fixture_responses(&txid);
        let rejected = fetcher.diagnose_rung("woc", &txid).await;
        assert_eq!(rejected.judge, "rejected");
        fetcher.note_proof_probe(&rejected).await;
        TEST_HTTP_RESPONSES.with(|r| {
            r.borrow_mut().insert(
                format!("{DEFAULT_WOC_BASE}/tx/{txid}/proof/tsc"),
                (200, "invalid".into()),
            )
        });
        let malformed = fetcher.diagnose_rung("woc", &txid).await;
        assert_eq!(malformed.parse_result, "invalid-tsc");
        fetcher.note_proof_probe(&malformed).await;
        assert_eq!(fetcher.proof_tallies.borrow()["woc"].fault, 5);
        assert_eq!(TEST_PROOF_LOGS.with(|logs| logs.borrow().len()), 1);
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE ops_counters (name TEXT PRIMARY KEY, value INTEGER);")
            .unwrap();
        let name = crate::ops::courier_counter_name("woc", "fault");
        db.execute(
            crate::ops::BUMP_COUNTER_SQL,
            rusqlite::params![name, fetcher.proof_tallies.borrow()["woc"].fault],
        )
        .unwrap();
        assert_eq!(
            db.query_row("SELECT value FROM ops_counters", [], |r| r.get::<_, u32>(0))
                .unwrap(),
            5
        );
    }

    #[test]
    fn proofs_tsc_rejects_ambiguous_arrays_and_non_string_nodes() {
        assert!(tsc_body_to_bump_hex("[]", 1).is_none());
        assert!(tsc_body_to_bump_hex("[{},{}]", 1).is_none());
        let body =
            serde_json::json!({"index":1,"txOrId":"11".repeat(32),"nodes":["22".repeat(32),null]});
        assert!(tsc_body_to_bump_hex(&body.to_string(), 1).is_none());
    }

    #[test]
    fn proofs_tsc_provider_shapes_match() {
        let object = include_str!("../tests/fixtures/proof-bitails.json");
        let array = include_str!("../tests/fixtures/proof-woc.json");
        let expected = tsc_body_to_bump_hex(object, 904734).expect("object proof");
        assert_eq!(tsc_body_to_bump_hex(array, 904734), Some(expected));
    }

    /// The attempt cap: first attempt always; then the per-attempt spacing
    /// must elapse; at the cap never again. Failure never SPEEDS a retry.
    #[test]
    fn rebroadcast_eligible_caps_and_spaces() {
        let now = 10_000_000_000i64;
        assert!(rebroadcast_eligible(0, 0, now), "first attempt is free");
        assert!(
            rebroadcast_eligible(0, now, now),
            "attempts=0 ignores last_ms"
        );
        // Attempt 2 needs 1 h since the first.
        assert!(!rebroadcast_eligible(1, now - 3_599_000, now));
        assert!(rebroadcast_eligible(1, now - 3_600_000, now));
        // Attempt 3 needs 6 h since the second.
        assert!(!rebroadcast_eligible(2, now - 21_599_000, now));
        assert!(rebroadcast_eligible(2, now - 21_600_000, now));
        // The lifetime cap: never again, however old the last attempt.
        assert!(!rebroadcast_eligible(REBROADCAST_MAX_ATTEMPTS, 0, now));
        assert!(!rebroadcast_eligible(REBROADCAST_MAX_ATTEMPTS + 50, 0, now));
        // Clock skew (last_ms in the future) never panics and never spins.
        assert!(!rebroadcast_eligible(1, now + 60_000, now));
    }

    /// The retire fold: every uncertain arm KEEPS; only a corroborated
    /// terminal verdict (or 48 h+ absence everywhere) retires.
    /// bsv-low #451 slice C (iv): the memo kind a retire reason names.
    #[test]
    fn a_retire_reason_names_its_memo_kind() {
        assert_eq!(
            verdict_kind_of_retire_reason("arcade REJECTED: UTXO_SPENT (70): x"),
            "refused"
        );
        assert_eq!(
            verdict_kind_of_retire_reason("network-absent 172800s: arcade 404 + both indexers 404"),
            "retired"
        );
        let bind_marks = TX_ANY_VERDICT_UPSERT_SQL.matches('?').count();
        assert_eq!(
            bind_marks, 4,
            "txid, verdictAtMs, kind, evidence — judged {TX_ANY_VERDICT_UPSERT_SQL}"
        );
        assert!(
            TX_ANY_VERDICT_UPSERT_SQL.contains("WHERE tx_any_verdicts.kind IS NOT 'unconfirmable'"),
            "the janitor never downgrades a proven input conflict (MEDIUM-3c)"
        );
        assert_eq!(TX_ANY_VERDICT_DELETE_SQL.matches('?').count(), 1);
        assert_eq!(TX_ANY_VERDICT_GC_SQL.matches('?').count(), 1);
    }

    #[test]
    fn retire_verdict_fails_safe_on_every_uncertain_arm() {
        let fatal = ArcadeLook::Fatal("REJECTED".into(), "UTXO_SPENT (70): x".into());
        let old = RETIRE_MIN_AGE_SECS;
        let ancient = RETIRE_ABSENT_MIN_AGE_SECS;
        // Corroborated terminal → retire, reason names the verdict.
        let r = retire_verdict(&fatal, Some(false), Some(false), old).expect("retire");
        assert!(r.starts_with("arcade REJECTED: UTXO_SPENT"), "{r}");
        // Too young → keep, even with a full terminal + absence bar.
        assert_eq!(
            retire_verdict(&fatal, Some(false), Some(false), old - 1),
            None
        );
        // Arcade Present → keep, whatever the indexers say.
        assert_eq!(
            retire_verdict(&ArcadeLook::Present, Some(false), Some(false), ancient),
            None
        );
        // Any indexer holding it → keep; one-sided 404 / fault → keep.
        assert_eq!(
            retire_verdict(&fatal, Some(true), Some(false), ancient),
            None
        );
        assert_eq!(retire_verdict(&fatal, Some(false), None, ancient), None);
        assert_eq!(retire_verdict(&fatal, None, Some(false), ancient), None);
        // Arcade FAULT never retires, however absent and old.
        assert_eq!(
            retire_verdict(&ArcadeLook::Fault, Some(false), Some(false), ancient),
            None
        );
        // Arcade 404 + both indexers 404: only past the 48 h bar.
        assert_eq!(
            retire_verdict(&ArcadeLook::Missing, Some(false), Some(false), ancient - 1),
            None
        );
        let r = retire_verdict(&ArcadeLook::Missing, Some(false), Some(false), ancient)
            .expect("retire");
        assert!(r.starts_with("network-absent"), "{r}");
    }

    /// Review finding MEDIUM (2026-09-01): a planted `arc_terminal` row (the
    /// webhook token is the public txid) must never override a LIVE Arcade
    /// answer — it only fills a fault.
    #[test]
    fn fold_arcade_look_live_answer_wins_over_webhook_evidence() {
        let plant = Some(("REJECTED".to_string(), "planted".to_string()));
        assert_eq!(
            fold_arcade_look(ArcadeLook::Present, plant.clone()),
            ArcadeLook::Present
        );
        assert_eq!(
            fold_arcade_look(ArcadeLook::Missing, plant.clone()),
            ArcadeLook::Missing
        );
        let live_fatal = ArcadeLook::Fatal("DOUBLE_SPEND_ATTEMPTED".into(), "live".into());
        assert_eq!(
            fold_arcade_look(live_fatal.clone(), plant.clone()),
            live_fatal
        );
        // Only an unreachable Arcade lets the recorded evidence speak, under its own provenance (bsv-low #621,
        // the W2-WORDS-L5 lens MEDIUM-1: never Arcade's live `Fatal`).
        assert_eq!(
            fold_arcade_look(ArcadeLook::Fault, plant),
            ArcadeLook::Recorded("REJECTED".into(), "planted".into())
        );
        assert_eq!(fold_arcade_look(ArcadeLook::Fault, None), ArcadeLook::Fault);
    }

    /// bsv-low #765: what the retire pass does with a recorded status for a subject whose live look faulted at the
    /// pass, read through the pass's own candidate statements under real SQLite and its own verdict. The pass
    /// examines only a STORED row (`transactions` or `pot_beefs`) at least `RETIRE_MIN_AGE_SECS` proofless, so a
    /// subject younger than loop 18's `REFUSAL_ABSENT_MIN_AGE_MS` or never admitted is never read, whatever
    /// `arc_terminal` holds; and the pass retires (a store latch and a `/tx-any` memo). Amended by bsv-low #831 half
    /// 2: a retired `pot_beefs` row whose pot is live is then ENDED by the existing eviction, through ONE seam
    /// (`end_retired_pot`, reached only from the `pot_beefs` arm), under a reason that serves no chain word.
    /// bsv-low #831 (the FIX-831-B lens's MEDIUM-2): the overlay's courier sink is the app layer's #731 rule (a
    /// loopback origin only, the URL's own path kept), installed at all three entries, and the budget tier's lever runs
    /// the tick's own pass function.
    #[test]
    fn i831_m_the_courier_sink_is_loopback_only_and_the_lever_runs_the_ticks_pass() {
        assert_eq!(
            courier_sink_of(Some(" http://127.0.0.1:8809/ ")).as_deref(),
            Some("http://127.0.0.1:8809")
        );
        assert_eq!(
            courier_sink_of(Some("http://localhost:4000")).as_deref(),
            Some("http://localhost:4000")
        );
        for refused in [
            "",
            "https://127.0.0.1:9",
            "http://127.0.0.1",
            "http://127.0.0.1:9/path",
            "http://127.0.0.1:x9",
            "http://api.whatsonchain.com:80",
            "http://127.0.0.1.attacker.example:80",
        ] {
            assert_eq!(courier_sink_of(Some(refused)), None, "{refused}");
        }
        assert_eq!(courier_sink_of(None), None);
        let woc = format!("{DEFAULT_WOC_BASE}/tx/hash/ab?x=1");
        assert_eq!(courier_target(&woc, None), woc);
        assert_eq!(
            courier_target(&woc, Some("http://127.0.0.1:9")),
            "http://127.0.0.1:9/v1/bsv/main/tx/hash/ab?x=1"
        );
        let me: String = include_str!("proof_fetcher.rs")
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(me.contains(
            "lettarget=COURIER_SINK.with(|s|courier_target(url,s.borrow().as_deref()));letrequest=worker::Request::new_with_init(&target,&init)"
        ));
        let lever = &me[me.find("pubasyncfninternal_retire_pass(").unwrap()..];
        let lever = &lever[..lever.find("pubfn").unwrap_or(lever.len())];
        assert!(lever
            .contains("crate::tip_pass::bearer_ok(authorization.as_deref(),secret.as_deref())"));
        assert!(lever.contains("crate::d1_ledger::passes(\"retire\",run_retire_pass("));
        let lib: String = include_str!("lib.rs")
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert_eq!(
            lib.matches("crate::proof_fetcher::set_courier_sink(env.var(\"COURIER_SINK\").ok().map(|v|v.to_string()));")
                .count(),
            3,
            "the fetch, the scheduled tick and the queue install it"
        );
        assert!(lib.contains("(Method::Post,\"/internal/retire-pass\")=>{crate::proof_fetcher::internal_retire_pass(req,&env).await}"));
    }

    #[test]
    fn i765_a_recorded_status_reaches_no_young_or_never_admitted_subject_at_the_retire_pass() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                assert!(
                    e.to_string()
                        .to_ascii_lowercase()
                        .contains("duplicate column"),
                    "migration failed under real SQLite: {e}\n{sql}"
                );
            }
        }
        let now_ms: i64 = 1_800_000_000_000;
        let floor_ms = crate::admit_fast::REFUSAL_ABSENT_MIN_AGE_MS as i64;
        // The candidate statements' own floor is the verdict's, and it lies above loop 18's floor.
        for sql in [
            RETIRE_CANDIDATES_TRANSACTIONS_SQL,
            RETIRE_CANDIDATES_POT_BEEFS_SQL,
        ] {
            assert!(
                sql.contains(&format!(
                    "w.first_seen_ms <= ?1 - {}",
                    RETIRE_MIN_AGE_SECS * 1000
                )),
                "{sql}"
            );
        }
        assert!(RETIRE_MIN_AGE_SECS * 1000 > floor_ms);
        // Subjects, each with a recorded REJECTED status written two hours before the pass.
        let young = "a1".repeat(32); // admitted 9 min ago: under loop 18's floor
        let mid = "b2".repeat(32); // admitted 30 min ago: past loop 18's floor, under the candidate floor
        let never = "c3".repeat(32); // a recorded status and a watch row, no stored row
        let aged = "d4".repeat(32); // admitted 2 h ago: the only candidate
        let admitted = [
            (&young, 9 * 60_000i64),
            (&mid, 30 * 60_000),
            (&aged, 2 * 3_600_000),
        ];
        for (txid, ago) in admitted {
            let at = now_ms - ago;
            conn.execute(
                "INSERT INTO transactions (txid, beef, has_proof, created_at) VALUES (?1, X'00', 0, ?2)",
                rusqlite::params![txid, at / 1000],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO pot_beefs (txid, beef, createdAt, has_proof) VALUES (?1, X'00', ?2, 0)",
                rusqlite::params![txid, at / 1000],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO proofless_watch (txid, first_seen_ms) VALUES (?1, ?2)",
                rusqlite::params![txid, at],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO proofless_watch (txid, first_seen_ms) VALUES (?1, ?2)",
            rusqlite::params![never, now_ms - 2 * 3_600_000],
        )
        .unwrap();
        for txid in [&young, &mid, &never, &aged] {
            conn.execute(
                "INSERT INTO arc_terminal (txid, status, extra, first_ms) VALUES (?1, 'REJECTED', 'recorded', ?2)",
                rusqlite::params![txid, now_ms - 2 * 3_600_000],
            )
            .unwrap();
        }
        for sql in [
            RETIRE_CANDIDATES_TRANSACTIONS_SQL,
            RETIRE_CANDIDATES_POT_BEEFS_SQL,
        ] {
            let mut st = conn.prepare(sql).unwrap();
            let row = |r: &rusqlite::Row<'_>| Ok((r.get(0)?, r.get(1)?, r.get(2)?));
            // bsv-low #831 (the FIX-831-B lens's LOW-4): the pot_beefs arm's second bind is its rotation's start
            let rows: Vec<(String, i64, Option<String>)> =
                if sql == RETIRE_CANDIDATES_POT_BEEFS_SQL {
                    st.query_map(rusqlite::params![now_ms, ""], row)
                } else {
                    st.query_map(rusqlite::params![now_ms], row)
                }
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert_eq!(
                rows,
                vec![(aged.clone(), 2 * 3_600, Some("REJECTED".to_string()))],
                "only the stored subject past the candidate floor is read: {sql}"
            );
        }
        // The verdict, given the young subjects' ages anyway, keeps them.
        let recorded = fold_arcade_look(
            ArcadeLook::Fault,
            Some(("REJECTED".to_string(), "recorded".to_string())),
        );
        for age_secs in [9 * 60, 30 * 60, RETIRE_MIN_AGE_SECS - 1] {
            assert_eq!(
                retire_verdict(&recorded, Some(false), Some(false), age_secs),
                None
            );
        }
        // The pass writes a store latch and a memo, and (bsv-low #831 half 2) ends a retired live pot through ONE
        // seam: the pass body names no eviction itself; the candidate step names it once, behind the pot_beefs arm.
        let src = include_str!("proof_fetcher.rs");
        let start = src
            .find("pub(crate) async fn run_retire_pass(")
            .expect("the retire pass");
        let end = start + src[start..].find("\n}\n").expect("its end");
        let body = &src[start..end];
        for absent in [
            "evict_txid_everywhere",
            "pot_evictions",
            "OpenEviction",
            "eviction_word",
        ] {
            assert!(!body.contains(absent), "the retire pass names {absent}");
        }
        assert!(
            body.contains("RetireStore::Transactions") && body.contains("RetireStore::PotBeefs")
        );
        let step = &src[src
            .find("pub(crate) async fn retire_candidate<")
            .expect("the step")..];
        let step = &step[..step.find("\n}\n").expect("its end")];
        // bsv-low #831 (the FIX-831-B lens's MEDIUM-1): the engine arm latches the pot's stored BEEF, then the one
        // end step runs for both arms; it ends a pot only with that latch held (`RETIRE_END_STATE_SQL`'s `latched`)
        let arm = step
            .find("if store == RetireStore::Transactions {")
            .expect("the engine arm's pot latch");
        let pot_latch = step
            .find(".latch(RetireStore::PotBeefs, &row.txid, &reason, asked_ms)")
            .expect("the pot_beefs latch on the same evidence");
        assert_eq!(step.matches("end_retired_pot(").count(), 1);
        assert!(
            arm < pot_latch && pot_latch < step.find("end_retired_pot(").unwrap(),
            "the engine arm latches the pot before the one end step"
        );
        assert!(RETIRE_END_STATE_SQL.contains("structurally_unprovable = 1 AND has_proof = 0"));
        let port = &src[src
            .find("impl RetirePort for WorkerRetire")
            .expect("the worker's port")..];
        let port = &port[..port.find("\n}\n").expect("its end")];
        assert!(port.contains("RETIRE_TRANSACTIONS_SQL") && port.contains("RETIRE_POT_BEEFS_SQL"));
        assert_eq!(
            port.matches("crate::admit_fast::evict_txid_everywhere(")
                .count(),
            1
        );
    }

    /// bsv-low #765: one candidate through the retire pass's own steps, under real SQLite. The candidate is a
    /// `transactions` row, `proofless_ago_ms` proofless, with `recorded` (a recorded status) in `arc_terminal` when
    /// given; the live look is `live`, both indexers answer absent. The pass's statements read it, its evidence is
    /// built and folded as `run_retire_pass` does, `retire_verdict` decides, and the pass's latch and memo statements
    /// write. Returns the stored `retired_reason` and the memo's (kind, evidence), or None when the row is kept.
    fn i765_pass_one(
        live: ArcadeLook,
        recorded: Option<(&str, &str)>,
        proofless_ago_ms: i64,
    ) -> Option<(String, (String, String))> {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            if let Err(e) = conn.execute_batch(sql) {
                assert!(
                    e.to_string()
                        .to_ascii_lowercase()
                        .contains("duplicate column"),
                    "migration failed under real SQLite: {e}\n{sql}"
                );
            }
        }
        let now: i64 = 1_800_000_000_000;
        let txid = "e5".repeat(32);
        let at = now - proofless_ago_ms;
        conn.execute(
            "INSERT INTO transactions (txid, beef, has_proof, created_at) VALUES (?1, X'00', 0, ?2)",
            rusqlite::params![txid, at / 1000],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO proofless_watch (txid, first_seen_ms) VALUES (?1, ?2)",
            rusqlite::params![txid, at],
        )
        .unwrap();
        if let Some((status, extra)) = recorded {
            conn.execute(
                "INSERT INTO arc_terminal (txid, status, extra, first_ms) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![txid, status, extra, at],
            )
            .unwrap();
        }
        let mut st = conn.prepare(RETIRE_CANDIDATES_TRANSACTIONS_SQL).unwrap();
        let rows: Vec<RetireCandidateRow> = st
            .query_map(rusqlite::params![now], |r| {
                Ok(RetireCandidateRow {
                    txid: r.get(0)?,
                    age_secs: r.get::<_, i64>(1)? as f64,
                    term_status: r.get(2)?,
                    term_extra: r.get(3)?,
                })
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        drop(st);
        assert_eq!(rows.len(), 1, "the candidate is read");
        let row = &rows[0];
        let webhook_evidence = row
            .term_status
            .clone()
            .map(|s| (s, row.term_extra.clone().unwrap_or_default()));
        let look = fold_arcade_look(live, webhook_evidence);
        if matches!(look, ArcadeLook::Present) {
            return None;
        }
        let reason = retire_verdict(&look, Some(false), Some(false), row.age_secs as i64)?;
        let changed = conn
            .execute(
                RETIRE_TRANSACTIONS_SQL,
                rusqlite::params![now, reason, row.txid],
            )
            .unwrap();
        assert_eq!(changed, 1, "the latch is written");
        let kind = verdict_kind_of_retire_reason(&reason);
        conn.execute(
            TX_ANY_VERDICT_UPSERT_SQL,
            rusqlite::params![row.txid, now, kind, reason],
        )
        .unwrap();
        let stored: String = conn
            .query_row(
                "SELECT retired_reason FROM transactions WHERE txid = ?1",
                [&row.txid],
                |r| r.get(0),
            )
            .unwrap();
        let memo: (String, String) = conn
            .query_row(
                "SELECT kind, evidence FROM tx_any_verdicts WHERE txid = ?1",
                [&row.txid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        Some((stored, memo))
    }

    const I765_HOUR_MS: i64 = 3_600_000;

    /// bsv-low #765 (1): a recorded REJECTED status for a candidate whose live look faulted at the pass, both
    /// indexers absent, 2 h proofless, is kept: a recorded word takes the absence arm and its 48 h floor.
    #[test]
    fn i765_b_a_recorded_status_on_a_2h_candidate_is_not_retired() {
        let out = i765_pass_one(
            ArcadeLook::Fault,
            Some(("REJECTED", "UTXO_SPENT (70): recorded")),
            2 * I765_HOUR_MS,
        );
        assert_eq!(out, None, "a recorded status retires nothing under 48 h");
    }

    /// bsv-low #765 (2): the same recorded status on a candidate 49 h proofless is retired as an absence, byte for
    /// byte what a live 404 (`Missing`) yields for the same candidate: the absence reason and the `retired` memo.
    #[test]
    fn i765_c_a_recorded_status_on_a_49h_candidate_is_the_absence_retirement() {
        let recorded = i765_pass_one(
            ArcadeLook::Fault,
            Some(("REJECTED", "UTXO_SPENT (70): recorded")),
            49 * I765_HOUR_MS,
        )
        .expect("retired past 48 h");
        let missing =
            i765_pass_one(ArcadeLook::Missing, None, 49 * I765_HOUR_MS).expect("retired past 48 h");
        assert_eq!(
            recorded, missing,
            "byte-identical to the absence retirement"
        );
        assert!(recorded.0.starts_with("network-absent "), "{}", recorded.0);
        assert_eq!(recorded.1 .0, "retired");
        assert_eq!(recorded.1 .1, recorded.0);
        assert!(!recorded.0.contains("REJECTED"), "{}", recorded.0);
    }

    /// bsv-low #765 (3): a LIVE REJECTED (`Fatal`, Arcade's own answer at the pass), both indexers absent, 2 h
    /// proofless, is retired as before: the 1 h floor, the `arcade REJECTED: ...` reason, the `refused` memo.
    #[test]
    fn i765_d_a_live_rejected_on_a_2h_candidate_is_retired_as_refused() {
        let (stored, (kind, evidence)) = i765_pass_one(
            ArcadeLook::Fatal("REJECTED".into(), "UTXO_SPENT (70): live".into()),
            None,
            2 * I765_HOUR_MS,
        )
        .expect("a live refusal retires past 1 h");
        assert_eq!(stored, "arcade REJECTED: UTXO_SPENT (70): live");
        assert_eq!(kind, "refused");
        assert_eq!(evidence, stored);
        // A recorded row beside it changes nothing: the live word wins.
        let with_row = i765_pass_one(
            ArcadeLook::Fatal("REJECTED".into(), "UTXO_SPENT (70): live".into()),
            Some(("REJECTED", "recorded")),
            2 * I765_HOUR_MS,
        );
        assert_eq!(with_row, Some((stored.clone(), (kind, evidence))));
    }

    /// bsv-low #765 (4): a bare `Fault` (no recorded status), both indexers absent, is never retired at any age.
    #[test]
    fn i765_e_a_bare_fault_is_never_retired() {
        for hours in [2, 47, 49, 24 * 365] {
            assert_eq!(
                i765_pass_one(ArcadeLook::Fault, None, hours * I765_HOUR_MS),
                None,
                "{hours} h"
            );
        }
    }

    /// P0-2d (bsv-stack-lean #52): the live look reads the one verdict
    /// function. A refusal in any case is Fatal; an ORPHAN view or any other
    /// defined word is Present; a word Arcade does not define is no answer
    /// (Fault: the webhook evidence and the both-indexer bar decide).
    #[test]
    fn live_arcade_look_reads_the_one_verdict() {
        let x = || "x".to_string();
        for w in ["REJECTED", "rejected", " DOUBLE_SPEND_ATTEMPTED "] {
            assert_eq!(
                live_arcade_look(w, x()),
                ArcadeLook::Fatal(w.trim().to_ascii_uppercase(), x()),
                "{w:?}"
            );
        }
        // bsv-low #845: Arcade's ranks below SEEN are a hint, never presence; the #836 fold's L3: so are its two words
        // that carry no network verdict
        for w in ["RECEIVED", "sent_to_network", "ACCEPTED_BY_NETWORK", "PENDING_RETRY", "unknown"] {
            assert_eq!(
                live_arcade_look(w, x()),
                ArcadeLook::Holding(w.to_ascii_uppercase()),
                "{w:?}"
            );
        }
        // bsv-low #836: the non-final REJECTED is a time, never Arcade's terminal word
        assert_eq!(
            live_arcade_look("REJECTED", "TX_LOCK_TIME (35): lock time (9) as block height is not less than block height (8)".into()),
            ArcadeLook::NotFinal(
                "REJECTED".into(),
                "TX_LOCK_TIME (35): lock time (9) as block height is not less than block height (8)".into()
            )
        );
        for w in [
            "SEEN_ON_NETWORK",
            "STUMP_PROCESSING",
            "immutable",
            "SEEN_IN_ORPHAN_MEMPOOL",
        ] {
            assert_eq!(live_arcade_look(w, x()), ArcadeLook::Present, "{w:?}");
        }
        for w in ["", "NOT_A_STATUS", "MINED_IN_STALE_BLOCK", "STORED"] {
            assert_eq!(live_arcade_look(w, x()), ArcadeLook::Fault, "{w:?}");
        }
    }

    /// A minimal valid single-tx-block BUMP proving `txid` as the sole tx —
    /// whose merkle root IS `txid`. Mirrors the proven lookup_service fixture.
    pub(crate) fn single_tx_bump(txid: &str, height: u32) -> MerklePath {
        MerklePath::new(height, vec![vec![MerklePathLeaf::new_txid(0, txid.into())]])
            .expect("valid single-leaf merkle path")
    }

    // ── 0. #273 rebroadcast-backstop presence classification ─────────────────

    #[test]
    fn presence_positive_from_either_indexer_is_present() {
        // A single indexer holding the tx is enough to STAND DOWN (positive
        // presence is cheap to trust — the harmful error is a missed rescue,
        // and proof completion covers a present tx).
        assert_eq!(
            classify_presence(Some(bool_presence(true)), None),
            NetworkPresence::Present { height: None }
        );
        assert_eq!(
            classify_presence(None, Some(bool_presence(true))),
            NetworkPresence::Present { height: None }
        );
        assert_eq!(
            classify_presence(Some(bool_presence(true)), Some(bool_presence(false))),
            NetworkPresence::Present { height: None }
        );
        assert_eq!(
            classify_presence(Some(bool_presence(false)), Some(bool_presence(true))),
            NetworkPresence::Present { height: None }
        );
    }

    #[test]
    fn presence_absent_requires_both_definitive_404s() {
        // The ACTION verdict needs BOTH indexers' definitive 404 — a negative
        // never rests on one provider's word (#212/#213/#214 doctrine).
        assert_eq!(
            classify_presence(Some(bool_presence(false)), Some(bool_presence(false))),
            NetworkPresence::Absent
        );
        // One-sided 404s and faults are inconclusive → no action, retried.
        assert_eq!(
            classify_presence(Some(bool_presence(false)), None),
            NetworkPresence::Inconclusive
        );
        assert_eq!(
            classify_presence(None, Some(bool_presence(false))),
            NetworkPresence::Inconclusive
        );
        assert_eq!(classify_presence(None, None), NetworkPresence::Inconclusive);
    }

    // ── 0b. #273 rebroadcast legs (gate NEW-LOW: the stripped-row rescue) ────

    /// The all-proven fixture BEEF (subject a7d76588… + its bump — the
    /// mined-claim shape; shared with ef.rs's suite).
    const PARENT_BEEF_HEX: &str = include_str!("../tests/fixtures/ef/parent_a7d76588_beef.hex");
    const SUBJECT_RAW_HEX: &str = include_str!("../tests/fixtures/ef/subject_e98cdd1f.rawhex");

    #[test]
    fn stripped_beef_row_rescues_via_the_subject_raw() {
        use bsv_rs::transaction::{Beef, Transaction};
        // A #268-M1 STRIPPED mined-claim row, built by the REAL strip
        // producer: the bump-only parent does not survive, so the stored
        // BEEF is a single proofless tx with unsourceable inputs.
        let beef = Beef::from_hex(PARENT_BEEF_HEX.trim()).unwrap().to_binary();
        let subject_txid = {
            let b = Beef::from_binary(&beef).unwrap();
            b.txs.last().unwrap().txid()
        };
        let stripped =
            crate::ef::strip_subject_bump(&beef, &subject_txid).expect("fixture must sanitize");
        // Premise pinned: NO EF is constructible from the stripped row —
        // exactly the shape that previously dead-ended in rebroadcast_failed.
        assert!(
            crate::ef::beef_to_ef_batch(&stripped).is_err(),
            "a stripped bump-only-parent BEEF must not EF-convert"
        );

        // The backstop's real leg producer falls back to the SUBJECT RAW:
        // one leg, content-addressed to the subject, bytes = the raw tx.
        let (subj, legs) =
            rebroadcast_legs(&stripped).expect("a stripped row must still be broadcastable");
        assert_eq!(subj, subject_txid);
        assert_eq!(legs.len(), 1, "subject raw alone");
        assert_eq!(legs[0].0, subject_txid);
        let parsed = Transaction::from_binary(&legs[0].1).unwrap();
        assert_eq!(
            parsed.id(),
            subject_txid,
            "the broadcast bytes ARE the subject raw"
        );

        // The ordinary shapes are untouched: a normal unproven-subject BEEF
        // still yields its EF legs (subject last) …
        let unproven = {
            let b = Beef::from_hex(PARENT_BEEF_HEX.trim()).unwrap();
            let raw = b.txs.last().unwrap().tx().unwrap().to_hex();
            let mut nb = Beef::new();
            nb.merge_transaction(Transaction::from_hex(&raw).unwrap());
            nb.to_binary()
        };
        let (subj2, legs2) = rebroadcast_legs(&unproven).unwrap();
        assert_eq!(subj2, subject_txid);
        assert_eq!(legs2.last().unwrap().0, subject_txid);
        // … an all-proven (unstripped mined-claim) BEEF falls back to raw …
        let (subj3, legs3) = rebroadcast_legs(&beef).unwrap();
        assert_eq!((subj3.as_str(), legs3.len()), (subject_txid.as_str(), 1));
        // … and garbage is honestly unbroadcastable.
        assert!(rebroadcast_legs(&[0xde, 0xad]).is_none());
    }

    /// THE REBROADCAST BACKSTOP posts no row that holds an unproven transaction of the unlisted form, as its subject,
    /// as an ancestor it would post, or as one it could not convert: the row is a failed attempt of the pass, its txid
    /// in the log. An ordinary row, and one whose ancestor of the form carries its path, are posted as before.
    #[tokio::test]
    async fn form_w4_the_backstop_posts_no_row_of_the_unlisted_form() {
        use crate::broadcaster::TEST_POSTED;
        let tx_of = |source: &str, lock: &[u8]| {
            let mut tx = Transaction::new();
            let mut input = bsv_rs::transaction::TransactionInput::new(source.to_string(), 0);
            input.unlocking_script =
                Some(bsv_rs::script::UnlockingScript::from_binary(&[0x51]).unwrap());
            tx.inputs.push(input);
            tx.outputs.push(bsv_rs::transaction::TransactionOutput::new(
                1,
                bsv_rs::script::LockingScript::from_binary(lock).unwrap(),
            ));
            tx
        };
        let form = &overlay_engine::unlisted_form::UNLISTED_FORM_PREFIX[..];
        let plain = &[0x51u8][..];
        // (the grandparent's lock, held or not), (the parent's lock, proven or not), the subject's; the posts
        for (grandparent, parent, subject, posts) in [
            ((plain, true), (plain, false), plain, 2),
            ((plain, true), (plain, false), form, 0),
            ((plain, true), (form, false), plain, 0),
            ((plain, false), (form, false), plain, 0),
            ((plain, true), (form, true), plain, 1),
        ] {
            let (older, held) = (tx_of(&"11".repeat(32), grandparent.0), grandparent.1);
            let middle = tx_of(&older.id(), parent.0);
            let row = tx_of(&middle.id(), subject);
            let mut beef = Beef::new();
            if held {
                let at = beef.merge_bump(single_tx_bump(&older.id(), 900_000));
                beef.merge_raw_tx(older.to_binary(), Some(at));
            }
            let at = parent
                .1
                .then(|| beef.merge_bump(single_tx_bump(&middle.id(), 900_001)));
            beef.merge_raw_tx(middle.to_binary(), at);
            beef.merge_raw_tx(row.to_binary(), None);
            let id = row.id();
            // Absent at both indexers: WoC's 404 is the stand-in's default, BananaBlocks' names its not-found.
            TEST_HTTP_RESPONSES.with(|r| {
                let mut r = r.borrow_mut();
                r.clear();
                r.insert(
                    format!("{DEFAULT_BANANABLOCKS_BASE}/tx/{id}"),
                    (404, r#"{"error":"Transaction not found"}"#.into()),
                );
            });
            TEST_POSTED.with(|posted| posted.borrow_mut().clear());
            TEST_PROOF_LOGS.with(|logs| logs.borrow_mut().clear());
            let candidate = overlay_engine::storage::TransactionBeef {
                txid: id.clone(),
                beef: beef.to_binary(),
                early_gasp: false,
            };
            let sources = ProofSources::parse("woc,bananablocks");
            let s = rebroadcast_absent_admitted(vec![candidate], None, None, sources, None).await;
            let posted = TEST_POSTED.with(|posted| posted.borrow().len());
            assert_eq!(posted, posts, "{s:?}");
            let outcome = if posts > 0 {
                "rescued"
            } else {
                "unlisted-form"
            };
            assert_eq!(s.attempted, [(id.clone(), outcome)]);
            assert_eq!(
                (s.rebroadcast, s.rebroadcast_failed),
                (usize::from(posts > 0), usize::from(posts == 0))
            );
            let named = TEST_PROOF_LOGS.with(|logs| {
                let logs = logs.borrow();
                logs.iter().any(|l| l.contains(&format!("{id} not posted")))
            });
            assert_eq!(named, posts == 0);
        }
    }

    // ── 1. Arcade merklePath extraction ──────────────────────────────────────

    /// bsv-low M19B-G1 round 2 (review MED-3): the ladder's rung fold. A
    /// candidate at a height OUR header source does not serve
    /// (`BlockNotFound`) is that rung's miss (the next rung is asked), a
    /// refuted one likewise; only a READ fault aborts the ladder; every
    /// other caller of `verify_bump_detailed` still sees the absent header
    /// as a fault (never a refutation).
    #[tokio::test]
    async fn a_rung_whose_height_our_header_source_lacks_falls_through_to_the_next_rung() {
        use bsv_rs::transaction::{ChainTrackerError, MockChainTracker};
        struct NoHeaderTracker;
        #[async_trait::async_trait]
        impl ChainTracker for NoHeaderTracker {
            async fn is_valid_root_for_height(
                &self,
                _root: &str,
                height: u32,
            ) -> Result<bool, ChainTrackerError> {
                Err(ChainTrackerError::BlockNotFound(height))
            }
            async fn current_height(&self) -> Result<u32, ChainTrackerError> {
                Ok(965_860)
            }
        }
        struct StarvedTracker;
        #[async_trait::async_trait]
        impl ChainTracker for StarvedTracker {
            async fn is_valid_root_for_height(
                &self,
                _root: &str,
                _height: u32,
            ) -> Result<bool, ChainTrackerError> {
                Err(ChainTrackerError::NetworkError("starved".into()))
            }
            async fn current_height(&self) -> Result<u32, ChainTrackerError> {
                Ok(965_860)
            }
        }
        let txid = "ab".repeat(32);
        let bump = single_tx_bump(&txid, 965_773).to_hex();
        // the pure fold
        assert_eq!(rung_step(&BumpVerdict::Valid), RungStep::Accept);
        assert!(matches!(
            rung_step(&BumpVerdict::Invalid),
            RungStep::NextRung(_)
        ));
        assert!(matches!(rung_step(&BumpVerdict::NoHeader { height: 965_773, message: "x".into() }), RungStep::NextRung(_)), "no header at the candidate's height: the NEXT rung is asked, the ladder does not abort");
        assert_eq!(
            rung_step(&BumpVerdict::Fault("starved".into())),
            RungStep::Abort("starved".into())
        );
        // the verdicts from real tracker answers
        let mut valid = MockChainTracker::new(965_860);
        valid.add_root(965_773, txid.clone());
        assert_eq!(
            verify_bump_outcome(Some(&valid), &bump, &txid).await,
            BumpVerdict::Valid
        );
        assert_eq!(
            verify_bump_outcome(Some(&MockChainTracker::new(965_860)), &bump, &txid).await,
            BumpVerdict::Invalid
        );
        assert_eq!(
            verify_bump_outcome(None, &bump, &txid).await,
            BumpVerdict::Invalid,
            "no header source proves nothing"
        );
        assert_eq!(
            verify_bump_outcome(Some(&valid), "zz", &txid).await,
            BumpVerdict::Invalid,
            "a malformed bump"
        );
        assert!(matches!(
            verify_bump_outcome(Some(&NoHeaderTracker), &bump, &txid).await,
            BumpVerdict::NoHeader {
                height: 965_773,
                ..
            }
        ));
        assert!(matches!(
            verify_bump_outcome(Some(&StarvedTracker), &bump, &txid).await,
            BumpVerdict::Fault(_)
        ));
        // every other caller: the absent header stays a FAULT (retried), the starved read too
        assert!(verify_bump_detailed(Some(&NoHeaderTracker), &bump, &txid)
            .await
            .is_err());
        assert!(verify_bump_detailed(Some(&StarvedTracker), &bump, &txid)
            .await
            .is_err());
        assert_eq!(
            verify_bump_detailed(Some(&valid), &bump, &txid).await,
            Ok(true)
        );
        assert_eq!(
            verify_bump_detailed(Some(&MockChainTracker::new(965_860)), &bump, &txid).await,
            Ok(false)
        );
        // the real ladder reports its budget (review MED-2); at 0 its ask is the
        // budget refusal (`Ok(None)`, no courier reached), which the consumer
        // never reads as "no proof" because it checks the budget first
        let f =
            ChainProofFetcher::new(Some(std::rc::Rc::new(MockChainTracker::new(1)))).with_budget(3);
        assert_eq!(f.budget_remaining(), Some(3));
        let spent =
            ChainProofFetcher::new(Some(std::rc::Rc::new(MockChainTracker::new(1)))).with_budget(0);
        assert_eq!(spent.budget_remaining(), Some(0));
        assert_eq!(spent.verified_proof_for_detailed(&txid).await, Ok(None));
    }

    #[test]
    fn arcade_mined_with_merklepath_extracts_bump() {
        let bump_hex = single_tx_bump(TXID, HEIGHT).to_hex();
        let body = format!(
            r#"{{"txid":"{TXID}","txStatus":"MINED","blockHeight":{HEIGHT},"merklePath":"{bump_hex}"}}"#
        );
        assert_eq!(
            parse_arcade_merklepath(&body).as_deref(),
            Some(bump_hex.as_str())
        );
    }

    #[test]
    fn arcade_unmined_yields_none() {
        // SEEN_ON_NETWORK (not mined) → no proof; the ladder retries next tick.
        let body = format!(r#"{{"txid":"{TXID}","txStatus":"SEEN_ON_NETWORK"}}"#);
        assert!(parse_arcade_merklepath(&body).is_none());
    }

    #[test]
    fn arcade_mined_without_merklepath_yields_none() {
        let body = format!(r#"{{"txid":"{TXID}","txStatus":"MINED"}}"#);
        assert!(parse_arcade_merklepath(&body).is_none());
        // Empty merklePath is also nothing.
        let empty = format!(r#"{{"txid":"{TXID}","txStatus":"MINED","merklePath":""}}"#);
        assert!(parse_arcade_merklepath(&empty).is_none());
    }

    // ── 2. TSC → BUMP conversion ─────────────────────────────────────────────

    #[test]
    fn tsc_json_converts_to_parseable_bump() {
        let json = r#"{
            "index": 0,
            "txOrId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "target": "0000000000000000000000000000000000000000000000000000000000000000",
            "nodes": [
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
            ]
        }"#;
        let bump_hex = tsc_json_to_bump_hex(json, HEIGHT).expect("TSC converts");
        let mp = MerklePath::from_hex(&bump_hex).expect("BUMP parses back");
        assert_eq!(mp.block_height, HEIGHT);
        assert_eq!(mp.path.len(), 3);
    }

    #[test]
    fn tsc_json_rejects_malformed() {
        assert!(tsc_json_to_bump_hex("not json", HEIGHT).is_none());
        assert!(tsc_json_to_bump_hex("{}", HEIGHT).is_none());
        // A bad-length node hash is rejected.
        let bad = r#"{"index":0,"txOrId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","nodes":["zz"]}"#;
        assert!(tsc_json_to_bump_hex(bad, HEIGHT).is_none());
    }

    /// LOCK-0814: a TSC proof whose `index` lies one past the width of the tree its `nodes` span does not read:
    /// the converter refuses it before any path is built (the admin probe then answers `invalid-tsc`, its shape
    /// fault). The last index inside still converts and parses back. The path the unguarded converter built for
    /// that index is refused by bsv-rs 0.8.14's BUMP reader (it read on 0.8.13): the converter no longer hands it
    /// on. RED with the guard removed (`tsc_json_to_bump_hex` answers `Some`).
    #[test]
    fn lock0814_a_tsc_index_outside_its_tree_does_not_read() {
        let txid = "a".repeat(64);
        let nodes = ["b".repeat(64), "c".repeat(64), "d".repeat(64)];
        let json =
            |index: u64| serde_json::json!({"index":index,"txOrId":txid,"nodes":nodes}).to_string();
        let inside =
            tsc_json_to_bump_hex(&json(7), HEIGHT).expect("the last index inside converts");
        MerklePath::from_hex(&inside).expect("and parses back");
        assert!(
            tsc_json_to_bump_hex(&json(8), HEIGHT).is_none(),
            "one past the width"
        );
        assert!(tsc_body_to_bump_hex(&format!("[{}]", json(8)), HEIGHT).is_none());
        assert!(tsc_json_to_bump_hex(&json(u64::MAX), HEIGHT).is_none());
        assert!(tsc_index_outside_tree(8, 3) && !tsc_index_outside_tree(7, 3));
        // The path an unguarded converter builds for index 8: bsv-rs's constructor takes it, its reader does not.
        let mut path = Vec::new();
        let mut offset = 8u64;
        for (level, node) in nodes.iter().enumerate() {
            let mut leaves = Vec::new();
            if level == 0 {
                leaves.push(MerklePathLeaf::new_txid(offset, txid.clone()));
            }
            leaves.push(MerklePathLeaf::new(offset ^ 1, node.clone()));
            leaves.sort_by_key(|l| l.offset);
            path.push(leaves);
            offset /= 2;
        }
        let built = MerklePath::new(HEIGHT, path).expect("the constructor checks no tree width");
        assert!(
            MerklePath::from_hex(&built.to_hex()).is_err(),
            "bsv-rs 0.8.14's reader refuses a leaf outside its level"
        );
    }

    // ── 3. verify_bump against chaintracks (rejects a forged root) ───────────

    #[tokio::test]
    async fn verify_bump_accepts_a_root_the_tracker_confirms() {
        // Single-leaf bump: its computed root IS the txid. A tracker that knows
        // that root at that height confirms it.
        let bump_hex = single_tx_bump(TXID, HEIGHT).to_hex();
        let mut tracker = MockChainTracker::new(HEIGHT + 6);
        tracker.add_root(HEIGHT, TXID.to_string());
        assert!(verify_bump(Some(&tracker), &bump_hex, TXID).await);
    }

    #[tokio::test]
    async fn verify_bump_rejects_a_forged_root() {
        // The tracker only vouches for a DIFFERENT root at this height → the
        // bump's real root fails verification (fail-closed, no positive).
        let bump_hex = single_tx_bump(TXID, HEIGHT).to_hex();
        let mut tracker = MockChainTracker::new(HEIGHT + 6);
        tracker.add_root(
            HEIGHT,
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
        );
        assert!(!verify_bump(Some(&tracker), &bump_hex, TXID).await);
    }

    #[tokio::test]
    async fn verify_bump_fails_closed_without_a_tracker() {
        let bump_hex = single_tx_bump(TXID, HEIGHT).to_hex();
        assert!(!verify_bump(None, &bump_hex, TXID).await);
    }

    #[tokio::test]
    async fn verify_bump_rejects_garbage_bump_hex() {
        let mut tracker = MockChainTracker::new(HEIGHT + 6);
        tracker.add_root(HEIGHT, TXID.to_string());
        assert!(!verify_bump(Some(&tracker), "deadbeef", TXID).await);
    }

    // ── 4. unmined at every tier → the ladder yields None ────────────────────

    #[tokio::test]
    async fn ladder_yields_none_when_verify_never_passes() {
        // A tracker that vouches for NOTHING → even a well-formed bump can't
        // pass verify, so the whole ladder degrades to None (retry), never a
        // spurious proof. (Network tiers are exercised on mainnet in P5.)
        let bump_hex = single_tx_bump(TXID, HEIGHT).to_hex();
        let tracker = MockChainTracker::new(HEIGHT + 6); // no roots added
        assert!(!verify_bump(Some(&tracker), &bump_hex, TXID).await);
    }

    // ── 5. spend-confirmation chaser pass (#186) ─────────────────────────────

    use overlay_discovery::pot::storage::{
        MemoryPotStorage, PotRecord, PotStorage, PotStorageError, VerdictWrite,
    };

    /// A fetcher whose `verified_proof_for` returns a (dummy) verified bump ONLY
    /// for the txids in `minable` — models the chaintracks-verified vs unmined
    /// outcome without hitting the network (the concrete ChainProofFetcher is
    /// network-only). `fetch_ancestor` is never called by the pass.
    #[derive(Default)]
    struct MockProofFetcher {
        minable: std::collections::HashSet<String>,
        /// `(txid, vout)` → the spender the chain HINT names (`resolve_spender`).
        spender_hints: std::collections::HashMap<(String, u32), String>,
        /// spender → the raw hex `spender_binding_raw` hands back for it
        /// (present = binds; absent = fetched-but-does-not-bind).
        binding_raw: std::collections::HashMap<String, String>,
        /// When set, `resolve_spender` errors (the transport-fault path).
        hint_fault: bool,
        /// txid → a REAL bump hex to serve instead of the opaque "beefbump"
        /// (cells that exercise BEEF assembly / height parsing).
        real_bumps: std::collections::HashMap<String, String>,
    }

    #[async_trait(?Send)]
    impl AncestorFetcher for MockProofFetcher {
        async fn fetch_ancestor(&self, txid: &str) -> Result<FetchedAncestor, GASPError> {
            Err(GASPError::NodeNotFound(format!(
                "mock: no ancestor for {txid}"
            )))
        }
        async fn verified_proof_for(&self, txid: &str) -> Option<String> {
            self.minable.contains(txid).then(|| {
                self.real_bumps
                    .get(txid)
                    .cloned()
                    .unwrap_or_else(|| "beefbump".to_string())
            })
        }
        async fn resolve_spender(&self, txid: &str, vout: u32) -> Result<Option<String>, String> {
            if self.hint_fault {
                return Err("mock: hint transport down".into());
            }
            Ok(self.spender_hints.get(&(txid.to_string(), vout)).cloned())
        }

        /// The script rung's answer rides `spender_hints` under the key
        /// `("script:<scripthash>", 0)` → one candidate (no new field, so
        /// every existing literal construction of the mock still compiles).
        async fn resolve_spender_by_script(
            &self,
            scripthash_le_hex: &str,
            _funding_txid: &str,
        ) -> Result<Vec<String>, String> {
            if self.hint_fault {
                return Err("mock: history transport down".into());
            }
            Ok(self
                .spender_hints
                .get(&(format!("script:{scripthash_le_hex}"), 0))
                .cloned()
                .into_iter()
                .collect())
        }
        async fn spender_binding_raw(
            &self,
            spender: &str,
            _txid: &str,
            _vout: u32,
        ) -> Result<Option<String>, String> {
            Ok(self.binding_raw.get(spender).cloned())
        }
    }

    fn spent_unconfirmed(txid: &str, spender: &str) -> PotRecord {
        PotRecord {
            txid: txid.into(),
            output_index: 0,
            spent: true,
            spending_txid: Some(spender.into()),
            spent_confirmed: false,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn spend_confirmation_upgrades_when_spend_is_mined() {
        let store = MemoryPotStorage::new();
        // Admit then record a 0-conf spend (spent, unconfirmed).
        store
            .store_record(&PotRecord {
                txid: "potA".into(),
                output_index: 0,
                spent: false,
                spending_txid: None,
                spent_confirmed: false,
                ..Default::default()
            })
            .await
            .unwrap();
        store
            .mark_spent("potA", 0, "settleA", false, None, None, None)
            .await
            .unwrap();

        let fetcher = MockProofFetcher {
            minable: ["settleA".to_string()].into_iter().collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.scanned, 1);
        assert_eq!(s.confirmed, 1);
        assert_eq!(s.still_unconfirmed, 0);

        // The row is now SPV-confirmed and drops out of the candidate set.
        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert!(r.spent_confirmed, "a verified spend latches spentConfirmed");
        assert_eq!(r.spending_txid.as_deref(), Some("settleA"));
        assert!(store
            .find_spent_unconfirmed(10, 0)
            .await
            .unwrap()
            .is_empty());
    }

    /// A pot row spent-marked by an UNCONFIRMED claim `claimed` (the parked
    /// non-final refund shape), stored and ready for the chaser.
    async fn pot_with_parked_claim(store: &MemoryPotStorage, pot: &str, claimed: &str) {
        store
            .store_record(&PotRecord {
                txid: pot.into(),
                output_index: 0,
                spent: false,
                spending_txid: None,
                spent_confirmed: false,
                ..Default::default()
            })
            .await
            .unwrap();
        store
            .mark_spent(pot, 0, claimed, false, None, None, Some(false))
            .await
            .unwrap();
    }

    /// THE LIVE REGRESSION (2026-08-18, pot e450f668…:0): the recorded pointer
    /// is a parked non-final refund that will never mine; the actual settle
    /// mined an hour earlier. Full ladder green (hint + binding + proof) ⇒
    /// the pointer is DISPLACED to the true spender, spentConfirmed latched.
    #[tokio::test]
    async fn a_mined_true_spender_displaces_a_parked_claim() {
        let store = MemoryPotStorage::new();
        pot_with_parked_claim(&store, "potA", "refundA").await;
        let fetcher = MockProofFetcher {
            minable: ["settleA".to_string()].into_iter().collect(),
            spender_hints: [(("potA".to_string(), 0u32), "settleA".to_string())]
                .into_iter()
                .collect(),
            binding_raw: [("settleA".to_string(), "not-parseable-raw".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 1);
        assert_eq!(s.displace_attempts, 1);
        assert_eq!(s.displace_faults, 0);
        assert_eq!(
            s.still_unconfirmed, 0,
            "a displaced row ENDED the tick confirmed — it must not read as still-unconfirmed"
        );
        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(
            r.spending_txid.as_deref(),
            Some("settleA"),
            "the pointer must name the TRUE spender after displacement"
        );
        assert!(r.spent_confirmed, "displacement latches spentConfirmed");
        // A displaced row drops out of the candidate set — the loop ends.
        assert!(store
            .find_spent_unconfirmed(10, 0)
            .await
            .unwrap()
            .is_empty());
    }

    /// An unmined hint must NEVER displace: that would let one mempool claim
    /// overwrite another. Binding green, proof absent ⇒ nothing written.
    #[tokio::test]
    async fn an_unmined_hint_never_displaces() {
        let store = MemoryPotStorage::new();
        pot_with_parked_claim(&store, "potA", "refundA").await;
        let fetcher = MockProofFetcher {
            spender_hints: [(("potA".to_string(), 0u32), "settleA".to_string())]
                .into_iter()
                .collect(),
            binding_raw: [("settleA".to_string(), "not-parseable-raw".to_string())]
                .into_iter()
                .collect(),
            ..Default::default() // minable EMPTY: the hint is not mined
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 0);
        assert_eq!(s.displace_attempts, 1);
        assert_eq!(s.displace_faults, 0, "unmined is a wait, not a fault");
        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(
            r.spending_txid.as_deref(),
            Some("refundA"),
            "pointer untouched"
        );
        assert!(!r.spent_confirmed);
    }

    /// A hint whose raw bytes do NOT consume the outpoint is a lying (or
    /// garbled) indexer answer — REFUSED at the binding, counted as a fault,
    /// never written, even though the liar's tx is "mined".
    #[tokio::test]
    async fn a_hint_that_fails_the_input_binding_is_refused() {
        let store = MemoryPotStorage::new();
        pot_with_parked_claim(&store, "potA", "refundA").await;
        let fetcher = MockProofFetcher {
            minable: ["liarTx".to_string()].into_iter().collect(),
            spender_hints: [(("potA".to_string(), 0u32), "liarTx".to_string())]
                .into_iter()
                .collect(),
            ..Default::default() // binding_raw EMPTY: the bytes do not bind
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 0);
        assert_eq!(
            s.displace_faults, 1,
            "a non-binding hint is a counted refusal"
        );
        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(
            r.spending_txid.as_deref(),
            Some("refundA"),
            "pointer untouched"
        );
        assert!(!r.spent_confirmed);
    }

    /// The hint naming the RECORDED pointer is the ordinary "not mined yet"
    /// case — no displacement machinery beyond the equality check runs.
    #[tokio::test]
    async fn a_hint_agreeing_with_the_recorded_pointer_is_left_to_the_proof_chase() {
        let store = MemoryPotStorage::new();
        pot_with_parked_claim(&store, "potA", "refundA").await;
        let fetcher = MockProofFetcher {
            spender_hints: [(("potA".to_string(), 0u32), "refundA".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 0);
        assert_eq!(s.displace_attempts, 1);
        assert_eq!(s.displace_faults, 0);
        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(r.spending_txid.as_deref(), Some("refundA"));
        assert!(!r.spent_confirmed);
    }

    /// No hint at all: nothing to reconcile against; the ordinary chase keeps
    /// the row for next tick. Entered (counted) but neither fault nor write.
    #[tokio::test]
    async fn no_hint_leaves_the_row_to_the_ordinary_chase() {
        let store = MemoryPotStorage::new();
        pot_with_parked_claim(&store, "potA", "refundA").await;
        let fetcher = MockProofFetcher::default();
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 0);
        assert_eq!(s.displace_attempts, 1);
        assert_eq!(s.displace_faults, 0);
        assert!(
            !store
                .get_spent_status("potA", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed
        );
    }

    /// A hint transport fault is COUNTED and skipped — never read as "no
    /// spender" (unknown must not read as fine), never a write.
    #[tokio::test]
    async fn a_hint_transport_fault_is_counted_never_a_verdict() {
        let store = MemoryPotStorage::new();
        pot_with_parked_claim(&store, "potA", "refundA").await;
        let fetcher = MockProofFetcher {
            hint_fault: true,
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 0);
        assert_eq!(s.displace_faults, 1);
        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(
            r.spending_txid.as_deref(),
            Some("refundA"),
            "pointer untouched"
        );
        assert!(!r.spent_confirmed);
    }

    /// The reconcile pipeline is BOUNDED per tick: with more displaceable rows
    /// than the cap, exactly `DISPLACE_CAP_PER_TICK` are attempted; the rest
    /// stay ordinary still-unconfirmed candidates for the next (random-sampled)
    /// tick.
    #[tokio::test]
    async fn the_reconcile_pipeline_is_bounded_per_tick() {
        let store = MemoryPotStorage::new();
        let n = DISPLACE_CAP_PER_TICK + 2;
        let mut hints = std::collections::HashMap::new();
        let mut minable = std::collections::HashSet::new();
        let mut binding_raw = std::collections::HashMap::new();
        for i in 0..n {
            let pot = format!("pot{i}");
            let claim = format!("refund{i}");
            let truth = format!("settle{i}");
            pot_with_parked_claim(&store, &pot, &claim).await;
            hints.insert((pot, 0u32), truth.clone());
            minable.insert(truth.clone());
            binding_raw.insert(truth, "not-parseable-raw".to_string());
        }
        let fetcher = MockProofFetcher {
            minable,
            spender_hints: hints,
            binding_raw,
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displace_attempts, DISPLACE_CAP_PER_TICK);
        assert_eq!(s.displaced, DISPLACE_CAP_PER_TICK);
        assert_eq!(
            s.still_unconfirmed,
            n - DISPLACE_CAP_PER_TICK,
            "displaced rows ended confirmed; only the uncapped remainder is still unconfirmed"
        );
        let remaining = store.find_spent_unconfirmed(20, 0).await.unwrap();
        assert_eq!(remaining.len(), n - DISPLACE_CAP_PER_TICK);
    }

    // ══ The reconcile's CONCRETE layer (gate findings 1/4/7: the ladder tests
    // above stub these; the URL/parse/walk are where the HIGH shipped) ══

    /// FINDING-1 PIN + ladder-order URL pins: every rung's route is the one
    /// that EXISTS, live-probed 2026-08-18. WoC's plausible `/out/` variant is
    /// a router miss; BananaBlocks' `_`/`:`-joined outpoint forms 400.
    #[test]
    fn every_hint_rung_url_is_the_route_that_exists() {
        let woc = woc_spent_url("https://api.whatsonchain.com/v1/bsv/main", "aabb", 3);
        assert_eq!(
            woc,
            "https://api.whatsonchain.com/v1/bsv/main/tx/aabb/3/spent"
        );
        assert!(
            !woc.contains("/out/"),
            "the /out/ shape is a router miss, not an API answer"
        );
        assert_eq!(
            bananablocks_spend_url("https://bananablocks.com/api/v1", "aabb", 3),
            "https://bananablocks.com/api/v1/txo/aabb/3/spend"
        );
        assert_eq!(
            bitails_spent_url("https://api.bitails.io", "aabb", 3),
            "https://api.bitails.io/tx/aabb/output/3/spent"
        );
    }

    const OUTPOINT_TX: &str = "e450f6686efb27662a387fd7af0fb7d992648186d3e2e219ef9cd1af72c51d58";

    #[test]
    fn bananablocks_parse_matches_the_live_shapes() {
        let spender = "3d".repeat(32);
        let spent = format!(
            "{{\"spent\":true,\"spentTxid\":\"{}\",\"txid\":\"{OUTPOINT_TX}\",\"vout\":0}}",
            spender.to_uppercase()
        );
        assert_eq!(
            parse_bananablocks_spend_body(200, &spent, OUTPOINT_TX),
            Ok(Some(spender))
        );
        let unspent = format!("{{\"spent\":false,\"txid\":\"{OUTPOINT_TX}\",\"vout\":0}}");
        assert_eq!(
            parse_bananablocks_spend_body(200, &unspent, OUTPOINT_TX),
            Ok(None)
        );
        assert_eq!(
            parse_bananablocks_spend_body(
                404,
                "{\"error\":\"Transaction not found\"}",
                OUTPOINT_TX
            ),
            Ok(None)
        );
        // Drift: spent:true without a usable spender = FAULT, never "no hint".
        assert!(parse_bananablocks_spend_body(200, "{\"spent\":true}", OUTPOINT_TX).is_err());
        assert!(parse_bananablocks_spend_body(200, "{}", OUTPOINT_TX).is_err());
        assert!(parse_bananablocks_spend_body(500, "boom", OUTPOINT_TX).is_err());
        // An indexer echoing the OUTPOINT's own txid is noise, and with no
        // other candidate that makes the answer drift ⇒ fault.
        let echo = format!("{{\"spent\":true,\"spentTxid\":\"{OUTPOINT_TX}\"}}");
        assert!(parse_bananablocks_spend_body(200, &echo, OUTPOINT_TX).is_err());
    }

    #[test]
    fn bitails_parse_faults_on_todays_500_and_reads_both_spender_spellings() {
        // Today's live behavior: 500 Unhandled Error ⇒ FAULT (falls through).
        assert!(parse_bitails_spend_body(500, "{\"statusCode\":500}", OUTPOINT_TX).is_err());
        let spender = "3d".repeat(32);
        for body in [
            format!("{{\"spent\":true,\"spentTxid\":\"{spender}\"}}"),
            format!("{{\"spent\":true,\"spentIn\":{{\"txid\":\"{spender}\"}}}}"),
        ] {
            assert_eq!(
                parse_bitails_spend_body(200, &body, OUTPOINT_TX),
                Ok(Some(spender.clone()))
            );
        }
        assert_eq!(
            parse_bitails_spend_body(200, "{\"spent\":false}", OUTPOINT_TX),
            Ok(None)
        );
        assert_eq!(parse_bitails_spend_body(404, "nope", OUTPOINT_TX), Ok(None));
        assert!(parse_bitails_spend_body(200, "{\"spent\":true}", OUTPOINT_TX).is_err());
    }

    /// FINDING-7 PIN (WoC rung): a 2xx without a well-formed txid is a FAULT,
    /// never "no hint" — and the excerpt is char-boundary-safe.
    #[test]
    fn woc_parse_garbled_200_is_a_fault_not_a_no() {
        let spender = "f3".repeat(32);
        let ok = format!("{{\"txid\":\"{}\",\"vin\":12}}", spender.to_uppercase());
        assert_eq!(
            parse_woc_spend_body(200, &ok, OUTPOINT_TX),
            Ok(Some(spender))
        );
        assert_eq!(
            parse_woc_spend_body(404, "404 page not found", OUTPOINT_TX),
            Ok(None)
        );
        for body in [
            "{}",
            "{\"txid\":null}",
            "{\"txid\":\"short\"}",
            "not json",
            "{\"txid\":12}",
        ] {
            assert!(
                parse_woc_spend_body(200, body, OUTPOINT_TX).is_err(),
                "{body:?}"
            );
        }
        assert!(parse_woc_spend_body(500, "boom", OUTPOINT_TX).is_err());
        assert!(parse_woc_spend_body(429, "rate", OUTPOINT_TX).is_err());
        // A multibyte char straddling the 120-byte excerpt cut must yield an
        // Err, never a char-boundary panic that kills the whole tick.
        let straddle = format!("{{\"note\":\"{}\"}}", "é".repeat(80));
        assert!(parse_woc_spend_body(200, &straddle, OUTPOINT_TX).is_err());
    }

    /// A REAL spender tx for the input-walk cells: one input consuming
    /// `pot_txid:vout`, one dust output (bytes serialize + reparse cleanly).
    pub(crate) fn real_spender_raw(pot_txid: &str, vout: u32) -> String {
        use bsv_rs::script::LockingScript;
        use bsv_rs::transaction::{TransactionInput, TransactionOutput};
        let mut tx = Transaction::new();
        tx.inputs
            .push(TransactionInput::new(pot_txid.to_string(), vout));
        tx.outputs.push(TransactionOutput {
            satoshis: Some(1),
            locking_script: LockingScript::from_hex("51").unwrap(),
            change: false,
        });
        tx.to_hex()
    }

    /// review LOW-1: a pot_beef BEEF where the subject appears as a SIBLING
    /// leaf in an earlier bump (so `find_bump` returns the wrong one) still
    /// reads the subject's OWN bump via `own_bump_hex` — the pot_beefs
    /// completion fast path's reader. Money-safe today (pot BEEFs are
    /// single-subject), pinned for consistency with engine.rs/reorg_sweep.rs.
    #[test]
    fn own_bump_hex_reads_the_subjects_own_bump_not_find_bump() {
        use bsv_rs::transaction::{Beef, BeefTx, MerklePath, MerklePathLeaf, Transaction};
        let a_raw = real_spender_raw(&"aa".repeat(32), 0);
        let s_raw = real_spender_raw(&"bb".repeat(32), 0);
        let a = Transaction::from_hex(&a_raw).unwrap().id();
        let s = Transaction::from_hex(&s_raw).unwrap().id();
        // bump0 at 965_700 proves A, with S present as a SIBLING hash (not flagged)
        let bump_a = MerklePath::new_unchecked(
            965_700,
            vec![vec![
                MerklePathLeaf::new_txid(0, a.clone()),
                MerklePathLeaf::new(1, s.clone()),
            ]],
        )
        .unwrap();
        // bump1 at 965_773 is S's OWN single-leaf proof
        let bump_s =
            MerklePath::new_unchecked(965_773, vec![vec![MerklePathLeaf::new_txid(0, s.clone())]])
                .unwrap();
        let mut beef = Beef::new();
        let b0 = beef.merge_bump(bump_a);
        let b1 = beef.merge_bump(bump_s);
        beef.merge_raw_tx(hex::decode(&a_raw).unwrap(), Some(b0));
        beef.merge_raw_tx(hex::decode(&s_raw).unwrap(), Some(b1));
        // find_bump returns bump0 (S is a sibling there) — the WRONG height
        assert_eq!(beef.find_bump(&s).map(|b| b.block_height), Some(965_700));
        // own_bump_hex returns S's OWN bump — the right height
        let own = own_bump_hex(&beef.to_binary(), &s).unwrap();
        assert_eq!(
            MerklePath::from_hex(&own).unwrap().block_height,
            965_773,
            "the subject's own bump, not find_bump's"
        );
        assert_eq!(beef.find_txid(&s).and_then(BeefTx::bump_index), Some(b1));
    }

    /// FINDING-4 PIN: the REAL input walk against real bytes — each conjunct
    /// (txid equality, vout equality) falls to its own cell, so deleting
    /// either breaks a test (the mutation the mock layer could never see).
    #[test]
    fn the_input_walk_binds_only_the_exact_outpoint() {
        let pot = "ab".repeat(32);
        let raw = real_spender_raw(&pot, 2);
        assert_eq!(
            tx_consumes_outpoint(&raw, &pot, 2),
            Ok(true),
            "binds its outpoint"
        );
        assert_eq!(
            tx_consumes_outpoint(&raw, &pot, 3),
            Ok(false),
            "wrong vout must not bind"
        );
        let other = "cd".repeat(32);
        assert_eq!(
            tx_consumes_outpoint(&raw, &other, 2),
            Ok(false),
            "wrong txid must not bind"
        );
        assert_eq!(
            tx_consumes_outpoint(&raw, &pot.to_uppercase(), 2),
            Ok(true),
            "txid compare is case-insensitive"
        );
        assert!(
            tx_consumes_outpoint("zz-not-hex", &pot, 2).is_err(),
            "garbage is a fault"
        );
    }

    /// The assembled displaced-spender BEEF is a REAL atomic beef: it parses,
    /// carries the spender at its bump height, and garbage in either half is
    /// an Err (the leg logs + proceeds — enrichment never blocks the pointer).
    #[test]
    fn assemble_spender_beef_round_trips_and_fails_closed() {
        let pot = "ab".repeat(32);
        let raw = real_spender_raw(&pot, 0);
        let spender = Transaction::from_hex(&raw).unwrap().id();
        let bump_hex = single_tx_bump(&spender, 901_000).to_hex();
        let beef = assemble_spender_beef(&raw, &bump_hex, &spender).unwrap();
        assert_eq!(stored_bump_height(&beef, &spender), Some(901_000));
        assert!(assemble_spender_beef("zz", &bump_hex, &spender).is_err());
        assert!(assemble_spender_beef(&raw, "zz", &spender).is_err());
    }

    /// End-to-end enrichment: a displacement whose binding raw + bump are REAL
    /// leaves the spender's atomic BEEF in the store (classifiable win) and
    /// stamps bytes-finality with the `output_spent` rule (final bytes ⇒ true).
    #[tokio::test]
    async fn displacement_persists_the_spender_beef_and_bytes_finality() {
        let store = MemoryPotStorage::new();
        let pot = "ab".repeat(32);
        pot_with_parked_claim(&store, &pot, "refundA").await;
        let raw = real_spender_raw(&pot, 0);
        let spender = Transaction::from_hex(&raw).unwrap().id();
        let fetcher = MockProofFetcher {
            minable: [spender.clone()].into_iter().collect(),
            spender_hints: [((pot.clone(), 0u32), spender.clone())]
                .into_iter()
                .collect(),
            binding_raw: [(spender.clone(), raw)].into_iter().collect(),
            real_bumps: [(spender.clone(), single_tx_bump(&spender, 901_000).to_hex())]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 1);
        let r = store.get_spent_status(&pot, 0).await.unwrap().unwrap();
        assert_eq!(r.spending_txid.as_deref(), Some(spender.as_str()));
        assert_eq!(
            r.spender_final,
            Some(true),
            "lock_time 0 bytes are final by the output_spent rule"
        );
        assert!(
            store.get_beef(&spender).await.unwrap().is_some(),
            "the proven bytes must be durably stored so the win stays classifiable"
        );
    }

    /// The leg maps a displacement-CAS MISS (pointer moved/competing-confirmed
    /// inside the verify window) to cas_missed — wrote nothing, retried next
    /// tick. Pinned through a store whose displace CAS always misses.
    struct DisplaceMissStore {
        inner: MemoryPotStorage,
    }

    #[async_trait(?Send)]
    impl PotStorage for DisplaceMissStore {
        async fn store_record(&self, r: &PotRecord) -> Result<(), PotStorageError> {
            self.inner.store_record(r).await
        }
        async fn get_spent_status(
            &self,
            txid: &str,
            output_index: u32,
        ) -> Result<Option<PotRecord>, PotStorageError> {
            self.inner.get_spent_status(txid, output_index).await
        }
        async fn find_spent_unconfirmed(
            &self,
            limit: u64,
            min_age_secs: u64,
        ) -> Result<Vec<PotRecord>, PotStorageError> {
            self.inner.find_spent_unconfirmed(limit, min_age_secs).await
        }
        async fn mark_spent(
            &self,
            txid: &str,
            output_index: u32,
            spending_txid: &str,
            confirmed: bool,
            verdict: Option<VerdictWrite<'_>>,
            spent_height: Option<u64>,
            spender_final: Option<bool>,
        ) -> Result<(), PotStorageError> {
            self.inner
                .mark_spent(
                    txid,
                    output_index,
                    spending_txid,
                    confirmed,
                    verdict,
                    spent_height,
                    spender_final,
                )
                .await
        }
        async fn mark_confirmed_for_spender(
            &self,
            txid: &str,
            output_index: u32,
            spending_txid: &str,
            spent_height: Option<u64>,
        ) -> Result<bool, PotStorageError> {
            self.inner
                .mark_confirmed_for_spender(txid, output_index, spending_txid, spent_height)
                .await
        }
        async fn displace_spend_for(
            &self,
            _txid: &str,
            _output_index: u32,
            _from_spender: &str,
            _to_spender: &str,
            _spent_height: Option<u64>,
            _spender_final: Option<bool>,
        ) -> Result<bool, PotStorageError> {
            Ok(false) // the guard missed: pointer moved inside the window
        }
        async fn store_beef(&self, txid: &str, beef: &[u8]) -> Result<(), PotStorageError> {
            self.inner.store_beef(txid, beef).await
        }
        async fn get_beef(&self, txid: &str) -> Result<Option<Vec<u8>>, PotStorageError> {
            self.inner.get_beef(txid).await
        }
    }

    #[tokio::test]
    async fn a_displacement_cas_miss_is_counted_and_writes_nothing() {
        let store = DisplaceMissStore {
            inner: MemoryPotStorage::new(),
        };
        pot_with_parked_claim(&store.inner, "potA", "refundA").await;
        let fetcher = MockProofFetcher {
            minable: ["settleA".to_string()].into_iter().collect(),
            spender_hints: [(("potA".to_string(), 0u32), "settleA".to_string())]
                .into_iter()
                .collect(),
            binding_raw: [("settleA".to_string(), "not-parseable-raw".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 0);
        assert_eq!(
            s.cas_missed, 1,
            "a guard miss is counted, never silently dropped"
        );
        assert_eq!(
            s.still_unconfirmed, 1,
            "the row stays a candidate for next tick"
        );
        let r = store
            .inner
            .get_spent_status("potA", 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            r.spending_txid.as_deref(),
            Some("refundA"),
            "nothing was written"
        );
        assert!(!r.spent_confirmed);
    }

    /// The Memory displacement CAS itself: both guard arms + the happy write
    /// (pointer + confirm latch + incoming height/finality; verdict UNTOUCHED).
    #[tokio::test]
    async fn memory_displace_cas_guards_and_writes() {
        let store = MemoryPotStorage::new();
        pot_with_parked_claim(&store, "potA", "refundA").await;
        // Stale verdict keyed to the OLD spender must survive displacement.
        store
            .mark_spent(
                "potA",
                0,
                "refundA",
                false,
                Some(VerdictWrite::bare("refund")),
                None,
                Some(false),
            )
            .await
            .unwrap();
        // Guard 1: from-pointer mismatch ⇒ no-op.
        assert!(!store
            .displace_spend_for("potA", 0, "someoneElse", "settleA", Some(9), Some(true))
            .await
            .unwrap());
        // Happy: guarded displacement writes pointer/confirm/height/finality.
        assert!(store
            .displace_spend_for("potA", 0, "refundA", "settleA", Some(9), Some(true))
            .await
            .unwrap());
        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(r.spending_txid.as_deref(), Some("settleA"));
        assert!(r.spent_confirmed);
        assert_eq!(r.spent_height, Some(9));
        assert_eq!(r.spender_final, Some(true));
        assert_eq!(
            r.verdict.as_deref(),
            Some("refund"),
            "verdict columns untouched"
        );
        assert_eq!(
            r.verdict_txid.as_deref(),
            Some("refundA"),
            "stale verdict stays keyed to the OLD txid — the reader guard hides it"
        );
        // Guard 2: already-confirmed ⇒ no-op (never displace chain truth).
        assert!(!store
            .displace_spend_for("potA", 0, "settleA", "later", Some(10), None)
            .await
            .unwrap());
        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(r.spending_txid.as_deref(), Some("settleA"));
    }

    /// FINDING-5 PIN: the hint and binding legs draw from the SAME per-tick
    /// budget as every other courier read — at zero budget both REFUSE with a
    /// counted fault BEFORE any HTTP, preserving the pinned budget-0 ⇒
    /// no-courier-traffic property for the whole fetcher. (If the guard were
    /// deleted, the native run would surface a transport error instead — the
    /// "budget" text assert distinguishes the two.)
    #[tokio::test]
    async fn hint_and_binding_refuse_at_zero_budget_before_any_courier_traffic() {
        let fetcher = ChainProofFetcher::new(None).with_budget(0);
        let e = fetcher
            .resolve_spender(&"aa".repeat(32), 0)
            .await
            .unwrap_err();
        assert!(e.contains("budget"), "hint must refuse on budget, got: {e}");
        let e = fetcher
            .spender_binding_raw(&"bb".repeat(32), &"aa".repeat(32), 0)
            .await
            .unwrap_err();
        assert!(
            e.contains("budget"),
            "binding must refuse on budget, got: {e}"
        );
    }

    #[tokio::test]
    async fn spend_confirmation_leaves_unmined_untouched() {
        let store = MemoryPotStorage::new();
        store
            .store_record(&PotRecord {
                txid: "potA".into(),
                output_index: 0,
                spent: false,
                spending_txid: None,
                spent_confirmed: false,
                ..Default::default()
            })
            .await
            .unwrap();
        store
            .mark_spent("potA", 0, "settleA", false, None, None, None)
            .await
            .unwrap();

        // The spending tx is NOT verifiably mined → fail-closed, no upgrade.
        let fetcher = MockProofFetcher {
            minable: std::collections::HashSet::new(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.scanned, 1);
        assert_eq!(s.confirmed, 0);
        assert_eq!(s.still_unconfirmed, 1);

        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert!(!r.spent_confirmed, "an unverified spend is never latched");
        assert_eq!(
            store.find_spent_unconfirmed(10, 0).await.unwrap().len(),
            1,
            "the row stays a candidate for the next tick"
        );
    }

    #[tokio::test]
    async fn spend_confirmation_no_candidates_is_a_noop() {
        let store = MemoryPotStorage::new();
        let fetcher = MockProofFetcher {
            minable: std::collections::HashSet::new(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s, SpendConfirmSummary::default());
    }

    #[tokio::test]
    async fn spend_confirmation_only_upgrades_the_mined_row() {
        let store = MemoryPotStorage::new();
        for (txid, spender) in [("potA", "settleA"), ("potB", "settleB")] {
            store
                .store_record(&spent_unconfirmed(txid, spender))
                .await
                .unwrap();
        }
        // Only settleA is mined.
        let fetcher = MockProofFetcher {
            minable: ["settleA".to_string()].into_iter().collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.scanned, 2);
        assert_eq!(s.confirmed, 1);
        assert_eq!(s.still_unconfirmed, 1);

        assert!(
            store
                .get_spent_status("potA", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed
        );
        assert!(
            !store
                .get_spent_status("potB", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed
        );
    }

    // ── 5b. #301: the confirmed write is a guarded CAS ───────────────────────

    /// A fetcher that DISPLACES the row's spend pointer inside the proof-
    /// fetch await window — the exact #301 race shape (the chaser's
    /// candidate read and its confirmed write straddle this call) — then
    /// returns a verified proof for the ORIGINALLY-read spender.
    struct RacingFetcher {
        store: std::rc::Rc<MemoryPotStorage>,
        /// (txid, vout, new_spender, confirmed, height) applied on first call.
        displacement: (String, u32, String, bool, Option<u64>),
        fired: std::cell::Cell<bool>,
    }

    #[async_trait(?Send)]
    impl AncestorFetcher for RacingFetcher {
        async fn fetch_ancestor(&self, txid: &str) -> Result<FetchedAncestor, GASPError> {
            Err(GASPError::NodeNotFound(format!(
                "mock: no ancestor for {txid}"
            )))
        }
        async fn verified_proof_for(&self, _txid: &str) -> Option<String> {
            if !self.fired.replace(true) {
                let (t, v, s, confirmed, h) = &self.displacement;
                self.store
                    .mark_spent(t, *v, s, *confirmed, None, *h, None)
                    .await
                    .unwrap();
            }
            Some("beefbump".to_string())
        }
    }

    /// #301 producer path, unconfirmed-displacement shape: the pointer moves
    /// to an UNCONFIRMED S2 while the chaser verifies S1's proof. The CAS
    /// misses (counted), the row keeps S2 unconfirmed — and the pass's
    /// NORMAL candidate selection re-surfaces it (no explicit re-chase hook
    /// needed: `find_spent_unconfirmed` matches it again).
    #[tokio::test]
    async fn spend_confirmation_cas_miss_leaves_the_displaced_row_a_candidate() {
        let store = std::rc::Rc::new(MemoryPotStorage::new());
        store
            .store_record(&spent_unconfirmed("potA", "settleS1"))
            .await
            .unwrap();

        let fetcher = RacingFetcher {
            store: store.clone(),
            displacement: ("potA".into(), 0, "settleS2".into(), false, None),
            fired: std::cell::Cell::new(false),
        };
        let s = complete_spend_confirmations(store.as_ref(), &fetcher, 20, 0).await;
        assert_eq!((s.scanned, s.confirmed, s.cas_missed), (1, 0, 1));

        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(
            r.spending_txid.as_deref(),
            Some("settleS2"),
            "the stale S1 write never resets the displaced pointer"
        );
        assert!(!r.spent_confirmed, "nothing confirmed on a stale read");
        assert_eq!(
            store.find_spent_unconfirmed(10, 0).await.unwrap().len(),
            1,
            "the CAS-missed row is RE-VISITED by the normal candidate scan \
             (spent=1, spentConfirmed=0 still matches) — not stranded"
        );
    }

    /// #301 producer path, the REORG shape the issue was filed for: a
    /// CONFIRMED S2 lands while the chaser verifies S1's proof. Pre-#301
    /// the unguarded write reset the pointer to S1 and the row — now
    /// confirmed-with-a-stale-pointer — was invisible to every re-chase.
    /// Under the CAS: miss (counted), S2's confirmed pointer + height
    /// survive, and the row is terminal (confirmed by the competing
    /// verified writer — nothing left to re-chase).
    #[tokio::test]
    async fn spend_confirmation_cas_miss_never_resets_a_reorg_confirmed_pointer() {
        let store = std::rc::Rc::new(MemoryPotStorage::new());
        store
            .store_record(&spent_unconfirmed("potA", "settleS1"))
            .await
            .unwrap();

        let fetcher = RacingFetcher {
            store: store.clone(),
            displacement: ("potA".into(), 0, "settleS2".into(), true, Some(802_000)),
            fired: std::cell::Cell::new(false),
        };
        let s = complete_spend_confirmations(store.as_ref(), &fetcher, 20, 0).await;
        assert_eq!((s.scanned, s.confirmed, s.cas_missed), (1, 0, 1));

        let r = store.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(r.spending_txid.as_deref(), Some("settleS2"));
        assert!(r.spent_confirmed, "the reorg-confirmed pointer SURVIVES");
        assert_eq!(r.spent_height, Some(802_000), "S2 keeps its own height");
        assert!(
            store
                .find_spent_unconfirmed(10, 0)
                .await
                .unwrap()
                .is_empty(),
            "terminal: confirmed by the competing writer, nothing to re-chase"
        );
    }

    // ── 6. push-primary /arc-ingest consumer + poll backstop (#228) ──────────

    /// Two distinct valid mainnet raw txs (same fixtures as the pot storage
    /// tests) — used to build REAL BEEFs for the stitch/compact path.
    const RAW_A: &str = "0100000001c997a5e56e104102fa209c6a852dd90660a20b2d9c352423edce25857fcd3704000000004847304402204e45e16932b8af514961a1d3a1a25fdf3f4f7732e9d624c6c61548ab5fb8cd410220181522ec8eca07de4860a4acdd12909d831cc56cbbac4622082221a8768d1d0901ffffffff0200ca9a3b00000000434104ae1a62fe09c5f51b13905f07f06b99a2f7159b2225f374cd378d71302fa28414e7aab37397f554a7df5f142c21c1b7303b8a0626f1baded5c72a704f7e6cd84cac00286bee0000000043410411db93e1dcdb8a016b49840f8c53bc1eb68a382e97b1482ecad7b148a6909a5cb2e0eaddfb84ccf9744464f82e160bfa9b8b64f9d4c03f999b8643f656b412a3ac00000000";

    /// A proofless single-tx BEEF for RAW_A + its txid.
    fn proofless_pot_beef() -> (Vec<u8>, String) {
        use bsv_rs::transaction::{Beef, Transaction};
        let tx = Transaction::from_hex(RAW_A).unwrap();
        let txid = tx.id();
        let mut beef = Beef::new();
        beef.merge_transaction(tx);
        (beef.to_binary(), txid)
    }

    /// A STRUCTURALLY-bumped pot BEEF exactly as an ungated admit leaves it
    /// (bytes carry a bump nobody verified). `lock_time_salt` varies the
    /// txid so tests can seed many distinct rows from one raw fixture.
    fn structurally_bumped_pot_beef(bump_height: u32, lock_time_salt: u32) -> (Vec<u8>, String) {
        use bsv_rs::transaction::Transaction;
        // Salt the lock_time in the RAW BYTES (its trailing 4 LE bytes) and
        // parse fresh: `Transaction` caches raw bytes + hash at parse time,
        // so a post-parse field mutation would keep the stale txid.
        let mut raw = hex::decode(RAW_A).unwrap();
        let n = raw.len();
        raw[n - 4..].copy_from_slice(&lock_time_salt.to_le_bytes());
        let mut tx = Transaction::from_binary(&raw).unwrap();
        let txid = tx.id();
        tx.merkle_path = Some(single_tx_bump(&txid, bump_height));
        (tx.to_beef(true).unwrap(), txid)
    }

    /// The subject's own bump height inside a stored BEEF (None = proofless).
    fn stored_bump_height(beef: &[u8], txid: &str) -> Option<u32> {
        let b = bsv_rs::transaction::Beef::from_binary(beef).ok()?;
        let idx = b.find_txid(txid)?.bump_index()?;
        Some(b.bumps.get(idx)?.block_height)
    }

    /// bsv-low#304 fast-path test fetcher: configurable stored-bump verdict
    /// + refetch table, with call counters so tests can assert "no courier
    ///   fetch happened" through the REAL pass (never hand-fed candidates).
    struct ReverifyFetcher {
        verify_ok: bool,
        refetch: std::collections::HashMap<String, String>,
        verify_calls: std::cell::Cell<usize>,
        fetch_calls: std::cell::Cell<usize>,
    }

    impl ReverifyFetcher {
        fn new(verify_ok: bool) -> Self {
            Self {
                verify_ok,
                refetch: std::collections::HashMap::new(),
                verify_calls: std::cell::Cell::new(0),
                fetch_calls: std::cell::Cell::new(0),
            }
        }
    }

    #[async_trait(?Send)]
    impl AncestorFetcher for ReverifyFetcher {
        async fn fetch_ancestor(&self, txid: &str) -> Result<FetchedAncestor, GASPError> {
            Err(GASPError::NodeNotFound(format!(
                "mock: no ancestor for {txid}"
            )))
        }
        async fn verified_proof_for(&self, txid: &str) -> Option<String> {
            self.fetch_calls.set(self.fetch_calls.get() + 1);
            self.refetch.get(txid).cloned()
        }
        async fn verify_proof(&self, _txid: &str, _bump_hex: &str) -> bool {
            self.verify_calls.set(self.verify_calls.get() + 1);
            self.verify_ok
        }
    }

    // ── bsv-low#304: stored-bump re-verify fast path (poll pass) ─────────

    #[tokio::test]
    async fn stored_bump_reverify_fast_path_latches_without_fetch_or_rewrite() {
        let store = MemoryPotStorage::new();
        let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 0);
        store.store_beef(&txid, &beef).await.unwrap();

        let fetcher = ReverifyFetcher::new(true);
        let pass = complete_pot_beef_proofs(&store, &fetcher, None, 20, 0).await;
        assert_eq!(pass.already_proven, 1, "verified stored bump latches");
        assert_eq!(pass.completed, 0);
        assert_eq!(pass.still_unconfirmed, 0);
        assert_eq!(fetcher.verify_calls.get(), 1);
        assert_eq!(
            fetcher.fetch_calls.get(),
            0,
            "the fast path never touches the courier"
        );

        // Latched (out of the candidate set), bytes untouched.
        assert!(store
            .find_pot_beefs_for_proof_check(10, 0)
            .await
            .unwrap()
            .is_empty());
        assert!(store.pot_beef_proof_verified(&txid).await.unwrap());
        assert_eq!(
            store.get_beef(&txid).await.unwrap().unwrap(),
            beef,
            "no byte rewrite"
        );
    }

    // ── bsv-low #470 PRE557: the confirming block's time, never NOW ──────

    /// The #375 cutoff (2026-08-08 01:26:29Z), unix seconds.
    const PRE557_CUTOFF_SECS: u64 = 1_786_152_389;
    /// A re-index's NOW (2026-10-18), unix seconds.
    const PRE557_NOW_SECS: u64 = 1_792_300_000;

    /// A header source fake: answers per (height, root), counts its reads.
    struct FakeBlockTimes {
        answers: BlockTimeMemo,
        reads: std::cell::Cell<usize>,
    }

    impl FakeBlockTimes {
        fn new(entries: BlockTimeMemo) -> Self {
            Self {
                answers: entries,
                reads: std::cell::Cell::new(0),
            }
        }
    }

    #[async_trait(?Send)]
    impl BlockTimeSource for FakeBlockTimes {
        async fn block_time(&self, height: u32, merkle_root: &str) -> Result<Option<u64>, String> {
            self.reads.set(self.reads.get() + 1);
            self.answers
                .get(&(height, merkle_root.to_string()))
                .cloned()
                .unwrap_or(Ok(None))
        }
    }

    /// A pot row admitted at `created_at` with its stored BEEF (the re-index's re-admission shape).
    async fn pre557_store_pot(store: &MemoryPotStorage, txid: &str, beef: &[u8], created_at: u64) {
        store
            .store_record(&PotRecord {
                txid: txid.to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        store
            .created_at_secs
            .lock()
            .unwrap()
            .insert((txid.to_string(), 0), created_at);
        store.store_beef(txid, beef).await.unwrap();
    }

    fn pre557_created_at(store: &MemoryPotStorage, txid: &str) -> Option<u64> {
        store
            .created_at_secs
            .lock()
            .unwrap()
            .get(&(txid.to_string(), 0))
            .copied()
    }

    #[tokio::test]
    async fn pre557_a_reindexed_pre_cutoff_pot_is_stamped_with_its_block_time() {
        let store = MemoryPotStorage::new();
        let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 7);
        pre557_store_pot(&store, &txid, &beef, PRE557_NOW_SECS).await;
        let block = PRE557_CUTOFF_SECS - 86_400;
        // a one-leaf bump's root is the txid itself
        let times = FakeBlockTimes::new(BlockTimeMemo::from([(
            (HEIGHT, txid.clone()),
            Ok(Some(block)),
        )]));

        let fetcher = ReverifyFetcher::new(true);
        let pass = complete_pot_beef_proofs(&store, &fetcher, Some(&times), 20, 0).await;
        assert_eq!(pass.already_proven, 1, "the verified row still latches");
        assert_eq!(pass.block_time_stamped, 1);
        assert_eq!(
            times.reads.get(),
            1,
            "one header read, at the bump's height and root"
        );
        assert_eq!(
            pre557_created_at(&store, &txid),
            Some(block),
            "the re-index's NOW becomes the confirming block's time: the era filter writes it off again"
        );
        assert_eq!(store.block_times.lock().unwrap().get(&txid), Some(&block));
    }

    #[tokio::test]
    async fn pre557_b_reindexed_post_cutoff_pot_keeps_its_real_time() {
        let store = MemoryPotStorage::new();
        let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 8);
        pre557_store_pot(&store, &txid, &beef, PRE557_NOW_SECS).await;
        let block = PRE557_CUTOFF_SECS + 30 * 86_400;
        let times = FakeBlockTimes::new(BlockTimeMemo::from([(
            (HEIGHT, txid.clone()),
            Ok(Some(block)),
        )]));

        let pass =
            complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&times), 20, 0)
                .await;
        assert_eq!(pass.block_time_stamped, 1);
        assert_eq!(pre557_created_at(&store, &txid), Some(block));
    }

    #[tokio::test]
    async fn pre557_c_unmined_pot_keeps_now_and_is_marked() {
        let store = MemoryPotStorage::new();
        let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 9);
        pre557_store_pot(&store, &txid, &beef, PRE557_NOW_SECS).await;
        let times =
            FakeBlockTimes::new(BlockTimeMemo::from([((HEIGHT, txid.clone()), Ok(Some(1)))]));

        // chaintracks refutes the stored bump and no courier holds a proof: unmined
        let pass =
            complete_pot_beef_proofs(&store, &ReverifyFetcher::new(false), Some(&times), 20, 0)
                .await;
        assert_eq!(pass.still_unconfirmed, 1);
        assert_eq!(pass.block_time_stamped, 0);
        assert_eq!(
            times.reads.get(),
            0,
            "no header is read for an unlatched proof"
        );
        assert_eq!(
            pre557_created_at(&store, &txid),
            Some(PRE557_NOW_SECS),
            "unmined: NOW"
        );
        assert!(
            !store.block_times.lock().unwrap().contains_key(&txid),
            "and no block time"
        );
    }

    #[tokio::test]
    async fn pre557_d_an_unreadable_header_holds_the_stamp_never_the_latch() {
        for answer in [Err("chaintracks 503".to_string()), Ok(None)] {
            let store = MemoryPotStorage::new();
            let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 10);
            pre557_store_pot(&store, &txid, &beef, PRE557_NOW_SECS).await;
            let times = FakeBlockTimes::new(BlockTimeMemo::from([(
                (HEIGHT, txid.clone()),
                answer.clone(),
            )]));

            let pass =
                complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&times), 20, 0)
                    .await;
            assert_eq!(
                pass.already_proven, 1,
                "{answer:?}: the latch never waits for a stamp (MEDIUM-3)"
            );
            assert!(store.pot_beef_proof_verified(&txid).await.unwrap());
            assert_eq!(pass.block_time_held, 1);
            assert_eq!(pre557_created_at(&store, &txid), Some(PRE557_NOW_SECS));

            // the header source answers on a later pass: the latched row is stamped then
            let block = PRE557_CUTOFF_SECS - 86_400;
            let later = FakeBlockTimes::new(BlockTimeMemo::from([(
                (HEIGHT, txid.clone()),
                Ok(Some(block)),
            )]));
            let again =
                complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&later), 20, 0)
                    .await;
            assert_eq!(
                again.scanned, 0,
                "{answer:?}: no longer a completion candidate"
            );
            assert_eq!(again.block_time_stamped, 1);
            assert_eq!(pre557_created_at(&store, &txid), Some(block));
        }
    }

    #[tokio::test]
    async fn pre557_e_a_live_pot_admitted_before_its_block_keeps_its_admission_time() {
        let block = PRE557_NOW_SECS;
        // admitted ten minutes before the block, and (clock skew) an hour after a header time
        for (salt, admitted) in [(11, block - 600), (12, block + 3_600)] {
            let store = MemoryPotStorage::new();
            let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, salt);
            pre557_store_pot(&store, &txid, &beef, admitted).await;
            let times = FakeBlockTimes::new(BlockTimeMemo::from([(
                (HEIGHT, txid.clone()),
                Ok(Some(block)),
            )]));
            let pass =
                complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&times), 20, 0)
                    .await;
            assert_eq!(pass.block_time_stamped, 1);
            assert_eq!(
                pre557_created_at(&store, &txid),
                Some(admitted),
                "the admission time stands"
            );
        }
    }

    /// The lens's LOW-4: the slack is pinned at its boundary. An admission 7,200 s after the block is the
    /// overlay's own and kept; 7,201 s after is moved to the block's time.
    #[tokio::test]
    async fn pre557_h_the_slack_boundary_is_7200_kept_and_7201_moved() {
        let block = PRE557_CUTOFF_SECS - 86_400;
        for (salt, admitted, want) in [
            (14, block + 7_200, block + 7_200),
            (15, block + 7_201, block),
        ] {
            let store = MemoryPotStorage::new();
            let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, salt);
            pre557_store_pot(&store, &txid, &beef, admitted).await;
            let times = FakeBlockTimes::new(BlockTimeMemo::from([(
                (HEIGHT, txid.clone()),
                Ok(Some(block)),
            )]));
            let pass =
                complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&times), 20, 0)
                    .await;
            assert_eq!(pass.block_time_stamped, 1);
            assert_eq!(
                pre557_created_at(&store, &txid),
                Some(want),
                "admitted at block + {}",
                admitted - block
            );
        }
    }

    /// The lens's MEDIUM-2: a TWO-LEAF bump, whose root is not the txid. The header source is keyed on the
    /// ROOT the bump computes, so a stamp that asks with the txid (the lens's mutant M3) finds no header.
    #[tokio::test]
    async fn pre557_i_a_two_leaf_bump_asks_the_header_by_its_computed_root() {
        use bsv_rs::transaction::Transaction;
        let mut raw = hex::decode(RAW_A).unwrap();
        let n = raw.len();
        raw[n - 4..].copy_from_slice(&16u32.to_le_bytes());
        let mut tx = Transaction::from_binary(&raw).unwrap();
        let txid = tx.id();
        let bump = MerklePath::new(
            HEIGHT,
            vec![vec![
                MerklePathLeaf::new_txid(0, txid.clone()),
                MerklePathLeaf::new(1, "cd".repeat(32)),
            ]],
        )
        .expect("a valid two-leaf merkle path");
        let root = bump.compute_root(Some(&txid)).unwrap().to_ascii_lowercase();
        assert_ne!(root, txid, "the fixture's root is not its txid");
        tx.merkle_path = Some(bump);
        let beef = tx.to_beef(true).unwrap();

        let store = MemoryPotStorage::new();
        pre557_store_pot(&store, &txid, &beef, PRE557_NOW_SECS).await;
        let block = PRE557_CUTOFF_SECS - 86_400;
        let times = FakeBlockTimes::new(BlockTimeMemo::from([(
            (HEIGHT, root.clone()),
            Ok(Some(block)),
        )]));
        let pass =
            complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&times), 20, 0)
                .await;
        assert_eq!(pass.already_proven, 1);
        assert_eq!(
            pass.block_time_stamped, 1,
            "the header is found by the bump's computed root"
        );
        assert_eq!(pre557_created_at(&store, &txid), Some(block));
    }

    #[tokio::test]
    async fn pre557_g_the_stamps_per_pass_are_bounded_and_the_rest_wait() {
        let store = MemoryPotStorage::new();
        let block = PRE557_CUTOFF_SECS - 86_400;
        let mut answers = BlockTimeMemo::new();
        let mut txids = Vec::new();
        for salt in 0..(POT_BLOCK_TIME_STAMPS_PER_PASS as u32 + 5) {
            let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 1_000 + salt);
            pre557_store_pot(&store, &txid, &beef, PRE557_NOW_SECS).await;
            answers.insert((HEIGHT, txid.clone()), Ok(Some(block)));
            txids.push(txid);
        }
        let times = FakeBlockTimes::new(answers);
        let limit = txids.len() as u64;
        let first =
            complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&times), limit, 0)
                .await;
        assert_eq!(
            first.already_proven,
            txids.len(),
            "every row latches: the cap bounds the stamp step alone"
        );
        assert_eq!(first.block_time_stamped, POT_BLOCK_TIME_STAMPS_PER_PASS);
        assert_eq!(
            first.block_time_held, 0,
            "the rest are not read this pass, nothing is held"
        );
        let second =
            complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&times), limit, 0)
                .await;
        assert_eq!(second.scanned, 0);
        assert_eq!(
            second.block_time_stamped, 5,
            "the rest are stamped on the next pass"
        );
        for txid in &txids {
            assert_eq!(pre557_created_at(&store, txid), Some(block));
        }
    }

    /// The PRE557 lens's HIGH-1 witness: a re-indexed pot whose proof the `/arc-ingest` MINED push (or a
    /// reorg re-anchor) latches is never a completion candidate again, so a stamp that rides the latch
    /// never reaches it. The stamp is its own step over the verified, unstamped rows.
    #[tokio::test]
    async fn lens_w2_push_latched_reindexed_pot_is_never_stamped() {
        let store = MemoryPotStorage::new();
        let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 13);
        pre557_store_pot(&store, &txid, &beef, PRE557_NOW_SECS).await;
        let block = PRE557_CUTOFF_SECS - 86_400;
        let pushed = apply_pushed_proof_to_pot_stores(
            &store,
            &txid,
            &single_tx_bump(&txid, HEIGHT).to_hex(),
        )
        .await;
        assert!(pushed.pot_beef_compacted, "the push latched the pot");
        assert!(store.pot_beef_proof_verified(&txid).await.unwrap());
        let times = FakeBlockTimes::new(BlockTimeMemo::from([(
            (HEIGHT, txid.clone()),
            Ok(Some(block)),
        )]));
        let pass =
            complete_pot_beef_proofs(&store, &ReverifyFetcher::new(true), Some(&times), 20, 0)
                .await;
        assert_eq!(pass.scanned, 0, "a latched pot is no completion candidate");
        assert_eq!(
            pre557_created_at(&store, &txid),
            Some(block),
            "the push-latched pot's NOW becomes its block's time"
        );
        assert_eq!(pass.block_time_stamped, 1);
    }

    #[test]
    fn pre557_f_the_header_time_binds_to_the_bump_root() {
        use crate::chain_tracker::{header_time_for_root, CtHeaderFacts};
        let facts = CtHeaderFacts {
            hash: "aa".repeat(32),
            merkle_root: Some("bb".repeat(32)),
            time: Some(1_786_000_000),
        };
        assert_eq!(
            header_time_for_root(Some(&facts), &"BB".repeat(32)),
            Some(1_786_000_000)
        );
        assert_eq!(
            header_time_for_root(Some(&facts), &"cc".repeat(32)),
            None,
            "another root"
        );
        assert_eq!(
            header_time_for_root(None, &"bb".repeat(32)),
            None,
            "no header"
        );
        let untimed = CtHeaderFacts {
            time: None,
            ..facts
        };
        assert_eq!(
            header_time_for_root(Some(&untimed), &"bb".repeat(32)),
            None,
            "no time"
        );
    }

    #[tokio::test]
    async fn stored_bump_failing_reverify_is_not_latched_and_falls_to_refetch() {
        // bsv-low#304 gate LOW-3: the fail branch runs NATIVELY (its log is
        // push_log — a console_log here aborts off-wasm) and behaves
        // fail-closed: chaintracks says no → NOT latched, the courier
        // refetch path is taken, and with nothing refetchable the row stays
        // an honest candidate.
        let store = MemoryPotStorage::new();
        let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 0);
        store.store_beef(&txid, &beef).await.unwrap();

        let fetcher = ReverifyFetcher::new(false);
        let pass = complete_pot_beef_proofs(&store, &fetcher, None, 20, 0).await;
        assert_eq!(pass.already_proven, 0, "a FAILED re-verify must not latch");
        assert_eq!(pass.still_unconfirmed, 1);
        assert_eq!(fetcher.verify_calls.get(), 1);
        assert_eq!(
            fetcher.fetch_calls.get(),
            1,
            "falls through to the refetch path"
        );
        assert!(
            !store.pot_beef_proof_verified(&txid).await.unwrap(),
            "fake bump stays unverified"
        );
        assert_eq!(
            store
                .find_pot_beefs_for_proof_check(10, 0)
                .await
                .unwrap()
                .len(),
            1,
            "still a candidate — retried next tick"
        );
    }

    #[tokio::test]
    async fn failed_reverify_with_a_refetched_proof_replaces_the_fake_bump() {
        let store = MemoryPotStorage::new();
        let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 0);
        store.store_beef(&txid, &beef).await.unwrap();

        let mut fetcher = ReverifyFetcher::new(false);
        fetcher
            .refetch
            .insert(txid.clone(), single_tx_bump(&txid, HEIGHT + 1).to_hex());
        let pass = complete_pot_beef_proofs(&store, &fetcher, None, 20, 0).await;
        assert_eq!(
            pass.completed, 1,
            "the verified refetched proof stitches in"
        );
        assert_eq!(pass.already_proven, 0);

        let stored = store.get_beef(&txid).await.unwrap().unwrap();
        assert_eq!(
            stored_bump_height(&stored, &txid),
            Some(HEIGHT + 1),
            "the fake bump was REPLACED by the chaintracks-verified one"
        );
        assert!(store.pot_beef_proof_verified(&txid).await.unwrap());
        assert!(store
            .find_pot_beefs_for_proof_check(10, 0)
            .await
            .unwrap()
            .is_empty());
    }

    // ── bsv-low#304 gate M-5: order + starvation visibility ──────────────

    /// A fetcher pair model of the invocation's SUBREQUEST WALL: a shared
    /// allowance every chaintracks-ish op consumes; at 0 further reads
    /// FAULT (detailed) / fail closed (bool), exactly like a starved tick.
    struct StarvingFetcher {
        allowance: std::rc::Rc<std::cell::Cell<u32>>,
        bump_for: std::collections::HashMap<String, String>,
    }

    #[async_trait(?Send)]
    impl AncestorFetcher for StarvingFetcher {
        async fn fetch_ancestor(&self, txid: &str) -> Result<FetchedAncestor, GASPError> {
            Err(GASPError::NodeNotFound(format!(
                "mock: no ancestor for {txid}"
            )))
        }
        async fn verified_proof_for(&self, txid: &str) -> Option<String> {
            self.verified_proof_for_detailed(txid).await.unwrap_or(None)
        }
        async fn verified_proof_for_detailed(&self, txid: &str) -> Result<Option<String>, String> {
            if self.allowance.get() == 0 {
                return Err("chaintracks read starved at the subrequest wall".into());
            }
            self.allowance.set(self.allowance.get() - 1);
            Ok(self.bump_for.get(txid).cloned())
        }
        async fn verify_proof(&self, _txid: &str, _bump_hex: &str) -> bool {
            if self.allowance.get() == 0 {
                return false; // starved read fail-closes (the silent shape M-5 surfaces)
            }
            self.allowance.set(self.allowance.get() - 1);
            true
        }
    }

    #[tokio::test]
    async fn credit_anchor_chaser_runs_before_the_bulk_drain() {
        // bsv-low#304 gate M-5(a): with an op allowance of EXACTLY ONE, the
        // shipped order must spend it on the #186 spend-confirmation chaser
        // (the credit anchor) — the pot-beef bulk drain starves instead.
        // RED-form: swap the order inside run_pot_maintenance and the drain
        // eats the allowance, the anchor faults, and `confirmed` stays 0.
        let store = MemoryPotStorage::new();
        store
            .store_record(&spent_unconfirmed("potA", SETTLE_A))
            .await
            .unwrap();
        for salt in 0..5u32 {
            let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, salt);
            store.store_beef(&txid, &beef).await.unwrap();
        }

        let allowance = std::rc::Rc::new(std::cell::Cell::new(1u32));
        let spend_fetcher = StarvingFetcher {
            allowance: allowance.clone(),
            bump_for: std::collections::HashMap::from([(
                SETTLE_A.to_string(),
                single_tx_bump(SETTLE_A, HEIGHT).to_hex(),
            )]),
        };
        let pot_fetcher = StarvingFetcher {
            allowance: allowance.clone(),
            bump_for: std::collections::HashMap::new(),
        };

        let (spend, pot) = run_pot_maintenance(
            &store,
            &spend_fetcher,
            20,
            &pot_fetcher,
            None,
            POT_PROOF_PASS_LIMIT,
            0,
        )
        .await;

        assert_eq!(spend.confirmed, 1, "the credit anchor ran FIRST and landed");
        assert_eq!(spend.tracker_faults, 0);
        assert!(
            store
                .get_spent_status("potA", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed,
            "spentConfirmed latched by the anchor"
        );
        // The bulk drain hit the wall AFTER the anchor: nothing latched,
        // every row honestly still a candidate.
        assert_eq!(pot.already_proven, 0);
        assert_eq!(pot.still_unconfirmed, 5);
        assert_eq!(
            store
                .find_pot_beefs_for_proof_check(100, 0)
                .await
                .unwrap()
                .len(),
            5,
            "starved drain latches nothing (fail-safe, retried next tick)"
        );
    }

    #[tokio::test]
    async fn a_starved_chaser_read_is_a_counted_tracker_fault_not_a_chain_verdict() {
        // bsv-low#304 gate M-5(b): a chaintracks/proof READ FAULT is counted
        // under tracker_faults — DISTINGUISHABLE from still_unconfirmed
        // ("chain says not yet"), so a subrequest-wall starvation is visible.
        let store = MemoryPotStorage::new();
        store
            .store_record(&spent_unconfirmed("potA", SETTLE_A))
            .await
            .unwrap();
        let starved = StarvingFetcher {
            allowance: std::rc::Rc::new(std::cell::Cell::new(0)),
            bump_for: std::collections::HashMap::new(),
        };
        let s = complete_spend_confirmations(&store, &starved, 20, 0).await;
        assert_eq!(s.tracker_faults, 1, "the fault is counted separately");
        assert_eq!(
            s.still_unconfirmed, 0,
            "a read fault is NOT 'not mined yet'"
        );
        assert_eq!(s.confirmed, 0);
        assert!(
            !store
                .get_spent_status("potA", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed,
            "nothing latched on a fault (fail-closed)"
        );
    }

    // ── bsv-low#304 gate LOW-3 residual: the REAL fetcher at budget 0 ─────

    #[tokio::test]
    async fn bulk_reverify_is_chaintracks_only_with_the_real_fetcher() {
        // The admin drain's exact configuration: the PRODUCTION
        // ChainProofFetcher with budget 0 — the fast path chaintracks-verifies
        // stored bumps (latching genuine ones), and the courier path REFUSES
        // at zero budget (push_log, natively safe — the residual swap this
        // test exists to pin). A MockChainTracker vouches for the bumped
        // row's root; the proofless row can only go the (refused) courier way.
        let store = MemoryPotStorage::new();
        let (bumped, txid_bumped) = structurally_bumped_pot_beef(HEIGHT, 1);
        store.store_beef(&txid_bumped, &bumped).await.unwrap();
        let (proofless, txid_proofless) = proofless_pot_beef();
        assert_ne!(txid_bumped, txid_proofless);
        store.store_beef(&txid_proofless, &proofless).await.unwrap();

        let mut tracker = MockChainTracker::new(HEIGHT + 6);
        tracker.add_root(HEIGHT, txid_bumped.clone());
        let fetcher = ChainProofFetcher::new(Some(std::rc::Rc::new(tracker))).with_budget(0);

        let pass =
            complete_pot_beef_proofs(&store, &fetcher, None, ADMIN_REVERIFY_MAX_LIMIT, 0).await;
        assert_eq!(pass.scanned, 2);
        assert_eq!(
            pass.already_proven, 1,
            "real chaintracks re-verify latches the bumped row"
        );
        assert_eq!(
            pass.still_unconfirmed, 1,
            "the proofless row is REFUSED at zero courier budget — chaintracks-only"
        );
        assert!(store.pot_beef_proof_verified(&txid_bumped).await.unwrap());
        assert!(!store
            .pot_beef_proof_verified(&txid_proofless)
            .await
            .unwrap());
    }

    // ── bsv-low#304 gate M-2: the backlog drains in one wide pass ────────

    #[tokio::test]
    #[allow(
        clippy::assertions_on_constants,
        reason = "deliberate drift pin: the drain-math floor on the shipped page const"
    )]
    async fn one_pass_drains_a_backlog_wider_than_the_old_page() {
        // The shipped cron page must clear a whole seeded backlog in ONE
        // pass — the pre-M-2 page of 20 strands rows 21+ for later ticks,
        // keeping /tx-any's WoC-first external leg warm (the 429 doctrine).
        assert!(
            POT_PROOF_PASS_LIMIT >= 96,
            "drain math: at {POT_PROOF_PASS_LIMIT}/tick x 96 ticks/day a ~3,000-row \
             backlog must clear in hours, not weeks — do not shrink this below ~96 \
             without redoing the bsv-low#304 M-2 math"
        );

        let store = MemoryPotStorage::new();
        let mut txids = Vec::new();
        for salt in 0..25u32 {
            let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, salt);
            store.store_beef(&txid, &beef).await.unwrap();
            txids.push(txid);
        }
        assert_eq!(
            store
                .find_pot_beefs_for_proof_check(1000, 0)
                .await
                .unwrap()
                .len(),
            25
        );

        let fetcher = ReverifyFetcher::new(true);
        let pass = complete_pot_beef_proofs(&store, &fetcher, None, POT_PROOF_PASS_LIMIT, 0).await;
        assert_eq!(
            pass.already_proven, 25,
            "one shipped-page pass drains the whole seeded backlog"
        );
        assert_eq!(
            fetcher.fetch_calls.get(),
            0,
            "chaintracks-only — zero courier fetches"
        );
        assert!(store
            .find_pot_beefs_for_proof_check(1000, 0)
            .await
            .unwrap()
            .is_empty());
    }

    /// 64-hex settle txids (a bump subject must be a real txid shape).
    const SETTLE_A: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const SETTLE_B: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    // ── #284 decoded-params lazy backfill ────────────────────────────────

    use overlay_discovery::pot::{encode_covenant_param_pushes, CovenantParams, POC5_TEMPLATE_HEX};

    fn backfill_params() -> CovenantParams {
        CovenantParams {
            pub_a: [0x02; 33],
            pub_b: [0x03; 33],
            pub_tower: [0x04; 33],
            pay_pkh_a: [0xAA; 20],
            pay_pkh_b: [0xBB; 20],
            rake_pkh: [0xCC; 20],
            stake_a: 1250,
            stake_b: 1250,
            fee_sats: 100,
            recovery_height: 900_000,
        }
    }

    /// A byte-faithful covenant lock: frozen HEAD ‖ encoded params ‖ TAIL.
    fn covenant_lock(p: &CovenantParams) -> Vec<u8> {
        let t = POC5_TEMPLATE_HEX;
        let mut s = hex::decode(&t[..t.find('<').unwrap()]).unwrap();
        s.extend(encode_covenant_param_pushes(p));
        s.extend(hex::decode(&t[t.rfind('>').unwrap() + 1..]).unwrap());
        s
    }

    fn p2pkh_script(pkh: &[u8; 20]) -> Vec<u8> {
        let mut s = vec![0x76, 0xa9, 0x14];
        s.extend_from_slice(pkh);
        s.extend_from_slice(&[0x88, 0xac]);
        s
    }

    /// A tx paying the given `(sats, lock)` outputs from a salt-derived
    /// dummy input; returns `(beef_bytes, txid)`.
    fn tx_beef(salt: u8, outs: &[(u64, Vec<u8>)]) -> (Vec<u8>, String) {
        use bsv_rs::script::LockingScript;
        use bsv_rs::transaction::{Beef, TransactionInput, TransactionOutput};
        let mut tx = Transaction::new();
        tx.add_input(TransactionInput::new(hex::encode([salt; 32]), 0))
            .unwrap();
        for (sats, lock) in outs {
            tx.add_output(TransactionOutput {
                satoshis: Some(*sats),
                locking_script: LockingScript::from_binary(lock).unwrap(),
                change: false,
            })
            .unwrap();
        }
        let txid = tx.id();
        let mut beef = Beef::new();
        beef.merge_transaction(tx);
        (beef.to_binary(), txid)
    }

    /// A spender of `pot_txid:0` paying `outs`; returns `(beef, txid)`.
    fn spender_beef(pot_txid: &str, outs: &[(u64, Vec<u8>)]) -> (Vec<u8>, String) {
        use bsv_rs::script::LockingScript;
        use bsv_rs::transaction::{Beef, TransactionInput, TransactionOutput};
        let mut tx = Transaction::new();
        tx.add_input(TransactionInput::new(pot_txid.to_string(), 0))
            .unwrap();
        for (sats, lock) in outs {
            tx.add_output(TransactionOutput {
                satoshis: Some(*sats),
                locking_script: LockingScript::from_binary(lock).unwrap(),
                change: false,
            })
            .unwrap();
        }
        let txid = tx.id();
        let mut beef = Beef::new();
        beef.merge_transaction(tx);
        (beef.to_binary(), txid)
    }

    /// An undecoded (pre-#284) pot_records row for `(txid, 0)`.
    fn undecoded_row(txid: &str) -> PotRecord {
        PotRecord {
            txid: txid.into(),
            output_index: 0,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn backfill_decodes_covenant_bare_p2pkh_and_unknown_shapes() {
        let store = MemoryPotStorage::new();
        let p = backfill_params();
        // Covenant pot (funded value == stakeA+stakeB).
        let (cov_beef, cov_txid) = tx_beef(1, &[(2500, covenant_lock(&p))]);
        // Bare 2-of-3 pot.
        let mut bare = vec![0x52];
        for seed in [0x02u8, 0x03, 0x04] {
            bare.push(33);
            bare.extend_from_slice(&[seed; 33]);
        }
        bare.push(0x53);
        bare.push(0xae);
        let (bare_beef, bare_txid) = tx_beef(2, &[(4000, bare)]);
        // A plain hop P2PKH.
        let (hop_beef, hop_txid) = tx_beef(3, &[(546, p2pkh_script(&[0xDD; 20]))]);
        // An unrecognized lock shape.
        let (odd_beef, odd_txid) = tx_beef(4, &[(1000, vec![0x6a, 0x01, 0xff])]);

        for (txid, beef) in [
            (&cov_txid, &cov_beef),
            (&bare_txid, &bare_beef),
            (&hop_txid, &hop_beef),
            (&odd_txid, &odd_beef),
        ] {
            store.store_record(&undecoded_row(txid)).await.unwrap();
            store.store_beef(txid, beef).await.unwrap();
        }

        let s = backfill_decoded_params(&store, 20).await;
        assert_eq!(s.scanned, 4);
        assert_eq!(s.decoded, 4);
        assert_eq!(s.missing_beef, 0);

        let cov = store.get_spent_status(&cov_txid, 0).await.unwrap().unwrap();
        assert_eq!(cov.lock_kind.as_deref(), Some("covenant"));
        assert_eq!(cov.decoded_covenant_params(), Some(p));
        assert_eq!(cov.pot_sats, Some(2500));
        let bare = store
            .get_spent_status(&bare_txid, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bare.lock_kind.as_deref(), Some("bare"));
        assert!(bare.params_decoded);
        let hop = store.get_spent_status(&hop_txid, 0).await.unwrap().unwrap();
        assert_eq!(hop.lock_kind.as_deref(), Some("p2pkh"));
        let odd = store.get_spent_status(&odd_txid, 0).await.unwrap().unwrap();
        assert_eq!(odd.lock_kind, None, "unrecognized shape stays kind-less…");
        assert!(odd.params_decoded, "…but the decode attempt is recorded");

        // TERMINATION: every row decoded — the next tick scans nothing.
        let s2 = backfill_decoded_params(&store, 20).await;
        assert_eq!(s2.scanned, 0, "decoded rows are never rescanned");
    }

    #[tokio::test]
    async fn backfill_missing_beef_stays_a_candidate() {
        let store = MemoryPotStorage::new();
        store
            .store_record(&undecoded_row("potNoBeef"))
            .await
            .unwrap();
        let s = backfill_decoded_params(&store, 20).await;
        assert_eq!((s.scanned, s.decoded, s.missing_beef), (1, 0, 1));
        // Still a candidate next tick (retry forever, bounded per tick).
        let s2 = backfill_decoded_params(&store, 20).await;
        assert_eq!(s2.scanned, 1, "a missing-BEEF row is retried");
        let r = store
            .get_spent_status("potNoBeef", 0)
            .await
            .unwrap()
            .unwrap();
        assert!(!r.params_decoded);
    }

    #[tokio::test]
    async fn backfill_computes_the_verdict_for_a_spent_covenant_row() {
        let store = MemoryPotStorage::new();
        let p = backfill_params();
        let (cov_beef, cov_txid) = tx_beef(1, &[(2500, covenant_lock(&p))]);
        // The exact winner-B template: pot 2500, fee 100 → net 2400, rake 25.
        let (settle_bytes, settle_txid) = spender_beef(
            &cov_txid,
            &[
                (25, p2pkh_script(&p.rake_pkh)),
                (2375, p2pkh_script(&p.pay_pkh_b)),
            ],
        );

        // A pre-#284 row that is already SPENT (unconfirmed pointer), with
        // both BEEFs durably stored.
        store.store_record(&undecoded_row(&cov_txid)).await.unwrap();
        store
            .mark_spent(&cov_txid, 0, &settle_txid, false, None, None, None)
            .await
            .unwrap();
        store.store_beef(&cov_txid, &cov_beef).await.unwrap();
        store.store_beef(&settle_txid, &settle_bytes).await.unwrap();

        let s = backfill_decoded_params(&store, 20).await;
        assert_eq!((s.scanned, s.decoded, s.verdicts), (1, 1, 1));
        let r = store.get_spent_status(&cov_txid, 0).await.unwrap().unwrap();
        assert_eq!(r.verdict.as_deref(), Some("winner-b"));
        assert_eq!(r.verdict_txid.as_deref(), Some(settle_txid.as_str()));
        assert_eq!(r.spent_height, None, "this pass verifies no height");
        // #406: this synthetic spender carries no signatures, and the pass
        // held its durable bytes — so the signer question is CONCLUDED, not
        // deferred: 'unresolved' rides the same verdict write.
        assert_eq!(r.settle_signers.as_deref(), Some("unresolved"));

        // A spent BARE row never gets a verdict from the backfill.
        let mut bare = vec![0x52];
        for seed in [0x02u8, 0x03, 0x04] {
            bare.push(33);
            bare.extend_from_slice(&[seed; 33]);
        }
        bare.push(0x53);
        bare.push(0xae);
        let (bare_beef, bare_txid) = tx_beef(2, &[(4000, bare)]);
        let (bspend, bspend_txid) = spender_beef(
            &bare_txid,
            &[
                (1800, p2pkh_script(&[0xAA; 20])),
                (1800, p2pkh_script(&[0xBB; 20])),
            ],
        );
        store
            .store_record(&undecoded_row(&bare_txid))
            .await
            .unwrap();
        store
            .mark_spent(&bare_txid, 0, &bspend_txid, false, None, None, None)
            .await
            .unwrap();
        store.store_beef(&bare_txid, &bare_beef).await.unwrap();
        store.store_beef(&bspend_txid, &bspend).await.unwrap();
        let s = backfill_decoded_params(&store, 20).await;
        assert_eq!(s.verdicts, 0, "bare pots NEVER get a stored verdict");
        let r = store
            .get_spent_status(&bare_txid, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r.lock_kind.as_deref(), Some("bare"));
        assert_eq!(r.verdict, None);
    }

    // ── bsv-low #406: the settleSigners HISTORIC backfill ────────────────────

    /// A decoded covenant row carrying a pre-#406 verdict (no signers) —
    /// exactly what the old writer left behind.
    fn pre406_row(txid: &str, p: &CovenantParams, pot_sats: u64) -> PotRecord {
        PotRecord {
            txid: txid.into(),
            output_index: 0,
            params_decoded: true,
            lock_kind: Some("covenant".into()),
            pub_a: Some(hex::encode(p.pub_a)),
            pub_b: Some(hex::encode(p.pub_b)),
            pub_tower: Some(hex::encode(p.pub_tower)),
            pay_pkh_a: Some(hex::encode(p.pay_pkh_a)),
            pay_pkh_b: Some(hex::encode(p.pay_pkh_b)),
            rake_pkh: Some(hex::encode(p.rake_pkh)),
            stake_a: Some(p.stake_a),
            stake_b: Some(p.stake_b),
            fee_sats: Some(p.fee_sats),
            recovery_height: Some(p.recovery_height),
            pot_sats: Some(pot_sats),
            ..Default::default()
        }
    }

    /// Params whose key triple is REAL (deterministic scalars 1/2/3), so a
    /// signed spend can actually verify.
    fn real_key_params() -> ([bsv_rs::primitives::ec::PrivateKey; 3], CovenantParams) {
        let key = |scalar: u8| {
            let mut b = [0u8; 32];
            b[31] = scalar;
            bsv_rs::primitives::ec::PrivateKey::from_bytes(&b).unwrap()
        };
        let keys = [key(1), key(2), key(3)];
        let p = CovenantParams {
            pub_a: keys[0].public_key().to_compressed(),
            pub_b: keys[1].public_key().to_compressed(),
            pub_tower: keys[2].public_key().to_compressed(),
            pay_pkh_a: [0xAA; 20],
            pay_pkh_b: [0xBB; 20],
            rake_pkh: [0xCC; 20],
            stake_a: 1250,
            stake_b: 1250,
            fee_sats: 100,
            recovery_height: 900_000,
        };
        (keys, p)
    }

    /// A spender of `pot_txid:0` SIGNED by `signers` against the pot's real
    /// covenant lock digest (SIGHASH_ALL|FORKID) — the shape the network
    /// actually validated. Returns `(beef, txid)`.
    fn signed_spender_beef(
        pot_txid: &str,
        p: &CovenantParams,
        pot_sats: u64,
        signers: &[&bsv_rs::primitives::ec::PrivateKey],
        outs: &[(u64, Vec<u8>)],
    ) -> (Vec<u8>, String) {
        use bsv_rs::primitives::bsv::sighash::{
            compute_sighash_for_signing, parse_transaction, SighashParams, SIGHASH_ALL,
            SIGHASH_FORKID,
        };
        use bsv_rs::script::{LockingScript, UnlockingScript};
        use bsv_rs::transaction::{Beef, TransactionInput, TransactionOutput};
        let lock = covenant_lock(p);
        // Build twice rather than mutate: `Transaction::to_binary` CACHES its
        // serialization, so an unlock spliced in after a digest read would be
        // silently dropped from every later serialization (found the hard
        // way — the beef carried the unsigned skeleton).
        let build = |unlock: Option<&[u8]>| {
            let mut tx = Transaction::new();
            let mut input = TransactionInput::new(pot_txid.to_string(), 0);
            if let Some(u) = unlock {
                input.unlocking_script = Some(UnlockingScript::from_binary(u).unwrap());
            }
            tx.add_input(input).unwrap();
            for (sats, out_lock) in outs {
                tx.add_output(TransactionOutput {
                    satoshis: Some(*sats),
                    locking_script: LockingScript::from_binary(out_lock).unwrap(),
                    change: false,
                })
                .unwrap();
            }
            tx
        };
        // The digest does not commit the input script (BIP-143), so sign over
        // the skeleton's bytes.
        let raw = build(None).to_binary();
        let parsed = parse_transaction(&raw).unwrap();
        let digest = compute_sighash_for_signing(&SighashParams {
            version: parsed.version,
            inputs: &parsed.inputs,
            outputs: &parsed.outputs,
            locktime: parsed.locktime,
            input_index: 0,
            subscript: &lock,
            satoshis: pot_sats,
            scope: SIGHASH_ALL | SIGHASH_FORKID,
        });
        let mut unlock = vec![0x00]; // CHECKMULTISIG null dummy
        for sk in signers {
            let mut der = sk.sign(&digest).unwrap().to_der();
            der.push((SIGHASH_ALL | SIGHASH_FORKID) as u8);
            unlock.push(der.len() as u8);
            unlock.extend_from_slice(&der);
        }
        let tx = build(Some(&unlock));
        let txid = tx.id();
        let mut beef = Beef::new();
        beef.merge_transaction(tx);
        (beef.to_binary(), txid)
    }

    #[tokio::test]
    async fn signers_backfill_latches_who_signed_from_the_durable_bytes() {
        let store = MemoryPotStorage::new();
        let (keys, p) = real_key_params();
        let pot_txid = hex::encode([0x11u8; 32]);
        // Signed by seat B + the TOWER — the enforced family.
        let (settle_bytes, settle_txid) = signed_spender_beef(
            &pot_txid,
            &p,
            2500,
            &[&keys[1], &keys[2]],
            &[(2375, p2pkh_script(&p.pay_pkh_b))],
        );
        store
            .store_record(&pre406_row(&pot_txid, &p, 2500))
            .await
            .unwrap();
        store
            .mark_spent(
                &pot_txid,
                0,
                &settle_txid,
                false,
                Some(VerdictWrite::bare("winner-b")), // the pre-#406 writer's shape
                None,
                None,
            )
            .await
            .unwrap();
        store.store_beef(&settle_txid, &settle_bytes).await.unwrap();

        let s = backfill_settle_signers(&store, 20).await;
        assert_eq!(
            (s.scanned, s.latched, s.unresolved, s.missing_beef),
            (1, 1, 0, 0)
        );
        let r = store.get_spent_status(&pot_txid, 0).await.unwrap().unwrap();
        assert_eq!(r.settle_signers.as_deref(), Some("tower-b"));
        // The stored verdict is preserved (the outputs match no template, so
        // the re-derivation came up empty and the pass ECHOED the stored
        // string — a pure signers-attach).
        assert_eq!(r.verdict.as_deref(), Some("winner-b"));
        assert_eq!(r.verdict_txid.as_deref(), Some(settle_txid.as_str()));

        // TERMINATION: latched rows leave the candidate set.
        let s2 = backfill_settle_signers(&store, 20).await;
        assert_eq!(s2.scanned, 0);
    }

    #[tokio::test]
    async fn payouts_backfill_measures_the_homes_from_the_durable_bytes() {
        // bsv-low #468: a pre-#468 spent row (decoded homes, no payouts) is
        // measured from its stored spender BEEF and leaves the candidate set.
        let store = MemoryPotStorage::new();
        let (keys, p) = real_key_params();
        let pot_txid = hex::encode([0x46u8; 32]);
        let (settle_bytes, settle_txid) = signed_spender_beef(
            &pot_txid,
            &p,
            2500,
            &[&keys[1], &keys[2]],
            &[(2375, p2pkh_script(&p.pay_pkh_b))],
        );
        store
            .store_record(&pre406_row(&pot_txid, &p, 2500))
            .await
            .unwrap();
        store
            .mark_spent(
                &pot_txid,
                0,
                &settle_txid,
                false,
                Some(VerdictWrite::bare("winner-b")),
                None,
                None,
            )
            .await
            .unwrap();
        store.store_beef(&settle_txid, &settle_bytes).await.unwrap();

        let s = backfill_spender_payouts(&store, 20).await;
        assert_eq!((s.scanned, s.measured, s.missing_beef), (1, 1, 0));
        let r = store.get_spent_status(&pot_txid, 0).await.unwrap().unwrap();
        assert_eq!(
            (r.spender_pay_a_sats, r.spender_pay_b_sats),
            (Some(0), Some(2375)),
            "home A paid nothing (a measured 0, not an unknown), home B the payout"
        );
        // TERMINATION: a measured row leaves the candidate set.
        let s2 = backfill_spender_payouts(&store, 20).await;
        assert_eq!(s2.scanned, 0);
    }

    #[tokio::test]
    async fn payouts_backfill_missing_spender_beef_stays_a_candidate_and_undecoded_rows_are_not_candidates(
    ) {
        let store = MemoryPotStorage::new();
        let (_, p) = real_key_params();
        let pot_txid = hex::encode([0x47u8; 32]);
        store
            .store_record(&pre406_row(&pot_txid, &p, 2500))
            .await
            .unwrap();
        store
            .mark_spent(
                &pot_txid,
                0,
                &hex::encode([0x48u8; 32]),
                false,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        // A spent row with NO decoded home (a hop outpoint, a bare pot): never a candidate.
        let bare = hex::encode([0x49u8; 32]);
        store
            .store_record(&PotRecord {
                txid: bare.clone(),
                output_index: 0,
                ..Default::default()
            })
            .await
            .unwrap();
        store
            .mark_spent(
                &bare,
                0,
                &hex::encode([0x4au8; 32]),
                false,
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let s = backfill_spender_payouts(&store, 20).await;
        assert_eq!((s.scanned, s.measured, s.missing_beef), (1, 0, 1));
        let s2 = backfill_spender_payouts(&store, 20).await;
        assert_eq!(
            (s2.scanned, s2.missing_beef),
            (1, 1),
            "no bytes yet: still a candidate, never latched out"
        );
    }

    #[tokio::test]
    async fn signers_backfill_missing_spender_beef_stays_a_candidate() {
        let store = MemoryPotStorage::new();
        let (_, p) = real_key_params();
        let pot_txid = hex::encode([0x22u8; 32]);
        store
            .store_record(&pre406_row(&pot_txid, &p, 2500))
            .await
            .unwrap();
        store
            .mark_spent(
                &pot_txid,
                0,
                "deadbeef",
                false,
                Some(VerdictWrite::bare("winner-a")),
                None,
                None,
            )
            .await
            .unwrap();
        let s = backfill_settle_signers(&store, 20).await;
        assert_eq!((s.scanned, s.latched, s.missing_beef), (1, 0, 1));
        // Retried next tick — the spender bytes can still arrive.
        let s2 = backfill_settle_signers(&store, 20).await;
        assert_eq!(s2.scanned, 1);
        let r = store.get_spent_status(&pot_txid, 0).await.unwrap().unwrap();
        assert_eq!(r.settle_signers, None, "nothing concluded without bytes");
    }

    #[tokio::test]
    async fn signers_backfill_concludes_unresolved_for_an_unsigned_spender() {
        let store = MemoryPotStorage::new();
        let (_, p) = real_key_params();
        let pot_txid = hex::encode([0x33u8; 32]);
        // Durable spender bytes with NO signatures at all.
        let (settle_bytes, settle_txid) =
            spender_beef(&pot_txid, &[(2375, p2pkh_script(&p.pay_pkh_a))]);
        store
            .store_record(&pre406_row(&pot_txid, &p, 2500))
            .await
            .unwrap();
        store
            .mark_spent(
                &pot_txid,
                0,
                &settle_txid,
                false,
                Some(VerdictWrite::bare("winner-a")),
                None,
                None,
            )
            .await
            .unwrap();
        store.store_beef(&settle_txid, &settle_bytes).await.unwrap();
        let s = backfill_settle_signers(&store, 20).await;
        assert_eq!((s.scanned, s.latched, s.unresolved), (1, 0, 1));
        let r = store.get_spent_status(&pot_txid, 0).await.unwrap().unwrap();
        assert_eq!(r.settle_signers.as_deref(), Some("unresolved"));
        // TERMINATION: 'unresolved' leaves the candidate set — no tick-loop.
        let s2 = backfill_settle_signers(&store, 20).await;
        assert_eq!(s2.scanned, 0);
    }

    #[tokio::test]
    async fn pushed_proof_confirms_spends_and_the_chaser_skips_them() {
        // pushed-proof-then-chaser-skips: /arc-ingest receives (and verifies)
        // the settle's bump → apply_pushed_proof_to_pot_stores latches every
        // pot outpoint that settle spent → the #186 poll chaser finds ZERO
        // candidates and never asks a courier — through the real producers
        // (mark_spent → find_unconfirmed_by_spending_txid → mark_spent
        // confirmed → find_spent_unconfirmed → complete_spend_confirmations).
        let store = MemoryPotStorage::new();
        for pot in ["potA", "potB"] {
            store
                .store_record(&spent_unconfirmed(pot, SETTLE_A))
                .await
                .unwrap();
        }
        // A third pot spent by a DIFFERENT settle stays untouched.
        store
            .store_record(&spent_unconfirmed("potC", SETTLE_B))
            .await
            .unwrap();

        let bump_hex = single_tx_bump(SETTLE_A, HEIGHT).to_hex();
        let s = apply_pushed_proof_to_pot_stores(&store, SETTLE_A, &bump_hex).await;
        assert_eq!(
            s.spends_confirmed, 2,
            "both outpoints the settle spent are latched"
        );

        for pot in ["potA", "potB"] {
            assert!(
                store
                    .get_spent_status(pot, 0)
                    .await
                    .unwrap()
                    .unwrap()
                    .spent_confirmed
            );
        }
        assert!(
            !store
                .get_spent_status("potC", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed
        );

        // The chaser (min_age 0 = widest possible candidate set) now sees only
        // potC — and with an unminable fetcher it upgrades nothing.
        let fetcher = MockProofFetcher {
            minable: std::collections::HashSet::new(),
            ..Default::default()
        };
        let chase = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(chase.scanned, 1, "pushed-latched rows are skipped entirely");
        assert_eq!(chase.sample, vec![SETTLE_B.to_string()]);
        assert_eq!(chase.confirmed, 0);
    }

    // ── bsv-low handoff #2b: proof-poll retirement through the REAL passes ──

    /// The #186 chaser's confirm is a retirement moment: once the settle's
    /// proof chaintracks-verifies, the superseded pre-signed refund —
    /// stored as poll-pool bytes when it was submitted as a spend — is
    /// latched structurally unprovable and leaves the pot-beef poll pool,
    /// through the REAL producers (mark_spent → find_spent_unconfirmed →
    /// complete_spend_confirmations → mark_confirmed_for_spender →
    /// retirement → find_pot_beefs_for_proof_check). Before the confirm,
    /// NOTHING is latched (the no-unconfirmed-latch pin, pass-level).
    #[tokio::test]
    async fn chaser_confirm_retires_superseded_refund_from_the_poll_pool() {
        let store = MemoryPotStorage::new();
        let pot = "ee".repeat(32);
        store.store_record(&undecoded_row(&pot)).await.unwrap();
        let (settle_beef, settle_txid) = spender_beef(&pot, &[(1200, p2pkh_script(&[0xAA; 20]))]);
        let (refund_beef, refund_txid) = spender_beef(&pot, &[(2400, p2pkh_script(&[0xBB; 20]))]);
        store.store_beef(&settle_txid, &settle_beef).await.unwrap();
        store.store_beef(&refund_txid, &refund_beef).await.unwrap();
        store
            .mark_spent(&pot, 0, &settle_txid, false, None, None, None)
            .await
            .unwrap();
        assert_eq!(
            store
                .find_pot_beefs_for_proof_check(10, 0)
                .await
                .unwrap()
                .len(),
            2,
            "no confirm yet ⇒ nothing retired — both spenders still poll"
        );

        let fetcher = MockProofFetcher {
            minable: [settle_txid.clone()].into_iter().collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.confirmed, 1);

        let pool: Vec<String> = store
            .find_pot_beefs_for_proof_check(10, 0)
            .await
            .unwrap()
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert!(
            !pool.contains(&refund_txid),
            "the superseded refund is retired from the poll pool"
        );
        assert!(
            pool.contains(&settle_txid),
            "the confirmed spender still completes its own proof normally"
        );
    }

    /// bsv-low loop 6 (2026-09-07): the push path's spend confirmation is an
    /// EVENT — the pot outpoint it confirms is noted for the pot-changed webhook
    /// (the route flushes it), so a seat's served row/card flips on the callback,
    /// not on the next client re-read or the 15-min cron.
    #[tokio::test]
    async fn pushed_proof_that_confirms_a_spend_notes_the_pot_outpoint_for_the_webhook() {
        let _ = crate::pot_changes::drain(); // this thread's set may carry other tests' notes
        let store = MemoryPotStorage::new();
        let pot = "ee".repeat(32);
        store.store_record(&undecoded_row(&pot)).await.unwrap();
        let (settle_beef, settle_txid) = spender_beef(&pot, &[(1200, p2pkh_script(&[0xAA; 20]))]);
        store.store_beef(&settle_txid, &settle_beef).await.unwrap();
        // the settle is the row's spender, UNCONFIRMED (SEEN, not mined)
        store
            .mark_spent(&pot, 0, &settle_txid, false, None, None, None)
            .await
            .unwrap();
        let bump_hex = single_tx_bump(&settle_txid, HEIGHT).to_hex();
        let s = apply_pushed_proof_to_pot_stores(&store, &settle_txid, &bump_hex).await;
        assert_eq!(s.spends_confirmed, 1, "the pushed bump confirms the spend");
        let noted = crate::pot_changes::drain();
        assert!(
            noted.contains(&(pot.clone(), 0)),
            "the confirmed pot outpoint must be noted for the pot-changed webhook, got {noted:?}"
        );
        // and NOT when nothing confirmed (a second push of the same bump)
        let s2 = apply_pushed_proof_to_pot_stores(&store, &settle_txid, &bump_hex).await;
        assert_eq!(s2.spends_confirmed, 0);
        assert!(
            crate::pot_changes::drain().is_empty(),
            "no confirmation, no note"
        );
    }

    /// bsv-low #523 (M26, loop 21 pair 1's refundLandedVerify): a spend the index learns by a PASS (the spender
    /// came from outside the overlay's own broadcast: the tower broadcast the parked refund) is a pot CHANGE in
    /// the pass that latches it. The proof-completion pass (`run_pot_maintenance`, what `/admin/complete-proofs`
    /// and the scheduled tick both run) confirmed the refund twenty-two minutes after its block and the seat's
    /// owed list heard nothing for another four. The latency this pin measures is ZERO passes: when the pass
    /// that latched the spend returns, the pot's outpoint is in the pot-changed set its caller flushes.
    /// To red: drop the `pot_changes::note` from the confirm arm of `complete_spend_confirmations`.
    #[tokio::test]
    async fn the_proof_completion_pass_notes_the_pot_whose_spend_it_confirms() {
        let _ = crate::pot_changes::drain();
        let store = MemoryPotStorage::new();
        // the tower-parked refund: the row's pointer, never verifiably mined so far
        pot_with_parked_claim(&store, "potM26", "refundM26").await;
        let _ = crate::pot_changes::drain(); // the admission's own notes are not the pass's
        let fetcher = MockProofFetcher {
            minable: ["refundM26".to_string()].into_iter().collect(),
            ..Default::default()
        };
        let (spend, _pot) = run_pot_maintenance(&store, &fetcher, 20, &fetcher, None, 20, 0).await;
        assert_eq!(spend.confirmed, 1, "the pass confirms the refund");
        let noted = crate::pot_changes::drain();
        assert!(
            noted.contains(&("potm26".to_string(), 0)),
            "the pass that latched the spend noted its pot for the pot-changed push, got {noted:?}"
        );
        // a pass that latches nothing notes nothing (never a poll in disguise)
        let (again, _) = run_pot_maintenance(&store, &fetcher, 20, &fetcher, None, 20, 0).await;
        assert_eq!(again.confirmed, 0);
        assert!(crate::pot_changes::drain().is_empty(), "no latch, no note");
    }

    /// bsv-low #523: the same rule for the pass's DISPLACEMENT arm (the recorded claim was never mined, the
    /// chain's actual spender is; the row ends the pass confirmed under another spender).
    /// To red: drop the `pot_changes::note` from the displaced arm.
    #[tokio::test]
    async fn the_proof_completion_pass_notes_the_pot_whose_spend_it_displaces() {
        let store = MemoryPotStorage::new();
        pot_with_parked_claim(&store, "potD", "refundD").await;
        let _ = crate::pot_changes::drain();
        let fetcher = MockProofFetcher {
            minable: ["settleD".to_string()].into_iter().collect(),
            spender_hints: [(("potD".to_string(), 0u32), "settleD".to_string())]
                .into_iter()
                .collect(),
            binding_raw: [("settleD".to_string(), "not-parseable-raw".to_string())]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(s.displaced, 1);
        let noted = crate::pot_changes::drain();
        assert!(
            noted.contains(&("potd".to_string(), 0)),
            "the displaced pot is noted, got {noted:?}"
        );
    }

    /// bsv-low #523: the MISSING-SPEND discovery pass (both the scheduled one and the by-outpoints one share
    /// `discover_spend_for_row`) writes the pointer of a spend nobody presented: the pot is noted in that pass.
    /// To red: drop the `pot_changes::note` from the discovery's `mark_spent` success arm.
    #[tokio::test]
    async fn the_missing_spend_discovery_notes_the_pot_whose_spender_it_finds() {
        use overlay_discovery::pot::storage::MemoryPotStorage;
        let pot = "ab".repeat(32);
        let store = MemoryPotStorage::default();
        store
            .store_record(&PotRecord {
                txid: pot.clone(),
                output_index: 0,
                lock_kind: Some("covenant".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let _ = crate::pot_changes::drain();
        let spender = "22".repeat(32);
        let fetcher = MockProofFetcher {
            minable: Default::default(),
            spender_hints: [((pot.clone(), 0u32), spender.clone())]
                .into_iter()
                .collect(),
            binding_raw: [(spender.clone(), "00".to_string())].into_iter().collect(),
            hint_fault: false,
            real_bumps: Default::default(),
        };
        let s = discover_spends_for_outpoints(&store, &fetcher, &[(pot.clone(), 0)]).await;
        assert_eq!(s.discovered, 1);
        let noted = crate::pot_changes::drain();
        assert!(
            noted.contains(&(pot.clone(), 0)),
            "the discovered pot is noted, got {noted:?}"
        );
        // already spent: nothing to discover, nothing noted
        let s2 = discover_spends_for_outpoints(&store, &fetcher, &[(pot.clone(), 0)]).await;
        assert_eq!(s2.discovered, 0);
        assert!(crate::pot_changes::drain().is_empty());
    }

    /// Confirm beats the latch through the PRODUCTION push path: a reorg
    /// makes the latched refund the real spend, its chaintracks-verified
    /// bump arrives via /arc-ingest, and `apply_pushed_proof_to_pot_stores`
    /// (which deliberately reads the row DIRECTLY, not through the pool)
    /// stitches, compacts, and clears the latch — the latch can never
    /// suppress a real proof.
    #[tokio::test]
    async fn pushed_proof_for_a_latched_row_clears_the_latch() {
        let store = MemoryPotStorage::new();
        let pot = "ff".repeat(32);
        store.store_record(&undecoded_row(&pot)).await.unwrap();
        let (settle_beef, settle_txid) = spender_beef(&pot, &[(1200, p2pkh_script(&[0xAA; 20]))]);
        let (refund_beef, refund_txid) = spender_beef(&pot, &[(2400, p2pkh_script(&[0xBB; 20]))]);
        store.store_beef(&settle_txid, &settle_beef).await.unwrap();
        store.store_beef(&refund_txid, &refund_beef).await.unwrap();
        // The settle confirms ⇒ the refund is latched and out of the pool.
        store
            .mark_spent(
                &pot,
                0,
                &settle_txid,
                true,
                None,
                Some(u64::from(HEIGHT)),
                None,
            )
            .await
            .unwrap();
        assert!(store.is_structurally_unprovable(&refund_txid));

        // The reorg: the REFUND's verified bump is pushed.
        let bump_hex = single_tx_bump(&refund_txid, HEIGHT).to_hex();
        let s = apply_pushed_proof_to_pot_stores(&store, &refund_txid, &bump_hex).await;
        assert!(
            s.pot_beef_compacted,
            "the latch must not block the push path"
        );
        assert!(
            !store.is_structurally_unprovable(&refund_txid),
            "confirm beats the latch — the verified writer cleared it"
        );
        assert!(store.pot_beef_proof_verified(&refund_txid).await.unwrap());
    }

    /// #301 gate M1 producer path (the RacingFetcher pattern for the PUSH
    /// consumer): a storage whose `find_unconfirmed_by_spending_txid`
    /// answers the stale selection and THEN displaces one selected row's
    /// pointer — modelling a reorg-confirmed S2 landing between the push
    /// consumer's selection and its per-row write.
    struct DisplacingStore {
        inner: std::rc::Rc<MemoryPotStorage>,
        /// (txid, vout, new_spender, confirmed, height) applied AFTER the
        /// selection is taken (once).
        displacement: (String, u32, String, bool, Option<u64>),
        fired: std::cell::Cell<bool>,
    }

    #[async_trait(?Send)]
    impl PotStorage for DisplacingStore {
        async fn store_record(&self, r: &PotRecord) -> Result<(), PotStorageError> {
            self.inner.store_record(r).await
        }
        #[allow(clippy::too_many_arguments)]
        async fn mark_spent(
            &self,
            txid: &str,
            output_index: u32,
            spending_txid: &str,
            confirmed: bool,
            verdict: Option<VerdictWrite<'_>>,
            spent_height: Option<u64>,
            spender_final: Option<bool>,
        ) -> Result<(), PotStorageError> {
            self.inner
                .mark_spent(
                    txid,
                    output_index,
                    spending_txid,
                    confirmed,
                    verdict,
                    spent_height,
                    spender_final,
                )
                .await
        }
        async fn get_spent_status(
            &self,
            txid: &str,
            output_index: u32,
        ) -> Result<Option<PotRecord>, PotStorageError> {
            self.inner.get_spent_status(txid, output_index).await
        }
        async fn store_beef(&self, txid: &str, beef: &[u8]) -> Result<(), PotStorageError> {
            self.inner.store_beef(txid, beef).await
        }
        async fn get_beef(&self, txid: &str) -> Result<Option<Vec<u8>>, PotStorageError> {
            self.inner.get_beef(txid).await
        }
        async fn mark_confirmed_for_spender(
            &self,
            txid: &str,
            output_index: u32,
            spending_txid: &str,
            spent_height: Option<u64>,
        ) -> Result<bool, PotStorageError> {
            self.inner
                .mark_confirmed_for_spender(txid, output_index, spending_txid, spent_height)
                .await
        }
        async fn find_unconfirmed_by_spending_txid(
            &self,
            spending_txid: &str,
        ) -> Result<Vec<PotRecord>, PotStorageError> {
            // Take the (soon to be stale) selection FIRST, then displace —
            // the exact row-loop race window shape.
            let stale = self
                .inner
                .find_unconfirmed_by_spending_txid(spending_txid)
                .await?;
            if !self.fired.replace(true) {
                let (t, v, s, confirmed, h) = &self.displacement;
                self.inner
                    .mark_spent(t, *v, s, *confirmed, None, *h, None)
                    .await?;
            }
            Ok(stale)
        }
    }

    /// #301 gate M1: the push consumer's per-row confirm is the guarded
    /// CAS. A reorg-confirmed S2 landing after the `spendingTxid = T`
    /// selection but before the row's write is NEVER reset to T (pre-fix
    /// the unguarded `mark_spent(confirmed)` re-wrote the pointer from the
    /// stale selection); the miss is counted, the untouched sibling row
    /// still latches.
    #[tokio::test]
    async fn pushed_proof_cas_miss_never_resets_a_mid_loop_reorg_pointer() {
        let inner = std::rc::Rc::new(MemoryPotStorage::new());
        // Both pots selected by SETTLE_A; potA is displaced mid-loop.
        inner
            .store_record(&spent_unconfirmed("potA", SETTLE_A))
            .await
            .unwrap();
        inner
            .store_record(&spent_unconfirmed("potB", SETTLE_A))
            .await
            .unwrap();
        let store = DisplacingStore {
            inner: inner.clone(),
            displacement: ("potA".into(), 0, SETTLE_B.into(), true, Some(802_000)),
            fired: std::cell::Cell::new(false),
        };

        let bump_hex = single_tx_bump(SETTLE_A, HEIGHT).to_hex();
        let s = apply_pushed_proof_to_pot_stores(&store, SETTLE_A, &bump_hex).await;
        assert_eq!(
            (s.spends_confirmed, s.spends_cas_missed, s.spends_cas_errors),
            (1, 1, 0),
            "the displaced row misses (counted); the intact sibling latches"
        );

        // The reorg-confirmed S2 pointer + height SURVIVE (pre-#301-M1 the
        // stale write reset the pointer to SETTLE_A).
        let a = inner.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert_eq!(a.spending_txid.as_deref(), Some(SETTLE_B));
        assert!(a.spent_confirmed);
        assert_eq!(a.spent_height, Some(802_000), "S2 keeps its own height");
        // The sibling latched under the pushed spender.
        let b = inner.get_spent_status("potB", 0).await.unwrap().unwrap();
        assert_eq!(b.spending_txid.as_deref(), Some(SETTLE_A));
        assert!(b.spent_confirmed);
        // Terminal for potA (competing-confirmed), nothing left to chase.
        assert!(inner
            .find_spent_unconfirmed(10, 0)
            .await
            .unwrap()
            .is_empty());
    }

    /// #301 gate M2: a CAS write that ERRORS (the driver-rejects-RETURNING
    /// failure mode) is COUNTED in both consumers — a total failure
    /// self-announces as scanned>0 & confirmed=0 & cas_errors>0 instead of
    /// silently stalling confirmations with clean-looking counters.
    struct FailingCasStore(std::rc::Rc<MemoryPotStorage>);

    #[async_trait(?Send)]
    impl PotStorage for FailingCasStore {
        async fn store_record(&self, r: &PotRecord) -> Result<(), PotStorageError> {
            self.0.store_record(r).await
        }
        #[allow(clippy::too_many_arguments)]
        async fn mark_spent(
            &self,
            txid: &str,
            output_index: u32,
            spending_txid: &str,
            confirmed: bool,
            verdict: Option<VerdictWrite<'_>>,
            spent_height: Option<u64>,
            spender_final: Option<bool>,
        ) -> Result<(), PotStorageError> {
            self.0
                .mark_spent(
                    txid,
                    output_index,
                    spending_txid,
                    confirmed,
                    verdict,
                    spent_height,
                    spender_final,
                )
                .await
        }
        async fn get_spent_status(
            &self,
            txid: &str,
            output_index: u32,
        ) -> Result<Option<PotRecord>, PotStorageError> {
            self.0.get_spent_status(txid, output_index).await
        }
        async fn store_beef(&self, txid: &str, beef: &[u8]) -> Result<(), PotStorageError> {
            self.0.store_beef(txid, beef).await
        }
        async fn get_beef(&self, txid: &str) -> Result<Option<Vec<u8>>, PotStorageError> {
            self.0.get_beef(txid).await
        }
        async fn mark_confirmed_for_spender(
            &self,
            _txid: &str,
            _output_index: u32,
            _spending_txid: &str,
            _spent_height: Option<u64>,
        ) -> Result<bool, PotStorageError> {
            Err(PotStorageError::Database(
                "RETURNING rejected (test)".into(),
            ))
        }
        async fn find_spent_unconfirmed(
            &self,
            limit: u64,
            min_age_secs: u64,
        ) -> Result<Vec<PotRecord>, PotStorageError> {
            self.0.find_spent_unconfirmed(limit, min_age_secs).await
        }
        async fn find_unconfirmed_by_spending_txid(
            &self,
            spending_txid: &str,
        ) -> Result<Vec<PotRecord>, PotStorageError> {
            self.0
                .find_unconfirmed_by_spending_txid(spending_txid)
                .await
        }
    }

    #[tokio::test]
    async fn cas_errors_are_counted_in_both_consumers_never_silent() {
        let inner = std::rc::Rc::new(MemoryPotStorage::new());
        inner
            .store_record(&spent_unconfirmed("potA", SETTLE_A))
            .await
            .unwrap();
        let store = FailingCasStore(inner.clone());

        // Poll chaser: the proof verifies, the CAS errors → counted.
        let fetcher = MockProofFetcher {
            minable: [SETTLE_A.to_string()].into_iter().collect(),
            ..Default::default()
        };
        let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
        assert_eq!(
            (s.scanned, s.confirmed, s.cas_missed, s.cas_errors),
            (1, 0, 0, 1),
            "the M2 signature: scanned>0, confirmed=0, cas_errors>0"
        );

        // Push consumer: same signature in its own summary shape.
        let bump_hex = single_tx_bump(SETTLE_A, HEIGHT).to_hex();
        let p = apply_pushed_proof_to_pot_stores(&store, SETTLE_A, &bump_hex).await;
        assert_eq!(
            (p.spends_confirmed, p.spends_cas_missed, p.spends_cas_errors),
            (0, 0, 1)
        );

        // Fail-safe: the row is untouched and still a candidate for retry.
        let r = inner.get_spent_status("potA", 0).await.unwrap().unwrap();
        assert!(!r.spent_confirmed);
        assert_eq!(inner.find_spent_unconfirmed(10, 0).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn pushed_proof_compacts_pot_beef_and_the_poll_pass_skips_it() {
        // Same skip property for the pot_beefs pass: a pushed proof stitches +
        // compacts the stored BEEF, so find_pot_beefs_for_proof_check returns
        // nothing and the poll pass never runs the courier ladder for it.
        let store = MemoryPotStorage::new();
        let (beef, txid) = proofless_pot_beef();
        store.store_beef(&txid, &beef).await.unwrap();
        assert_eq!(
            store
                .find_pot_beefs_for_proof_check(10, 0)
                .await
                .unwrap()
                .len(),
            1,
            "proofless row is a candidate before the push"
        );

        let bump_hex = single_tx_bump(&txid, HEIGHT).to_hex();
        let s = apply_pushed_proof_to_pot_stores(&store, &txid, &bump_hex).await;
        assert!(
            s.pot_beef_compacted,
            "the pushed bump compacts the stored BEEF"
        );

        // The stored BEEF now proves its own tx…
        let stored = store.get_beef(&txid).await.unwrap().unwrap();
        assert!(overlay_discovery::pot::storage::pot_beef_has_proof(
            &txid, &stored
        ));
        // …and the poll pass has nothing left to do.
        assert!(store
            .find_pot_beefs_for_proof_check(10, 0)
            .await
            .unwrap()
            .is_empty());
        let pass_fetcher = ChainProofFetcher::new(None).with_budget(0);
        let pass = complete_pot_beef_proofs(&store, &pass_fetcher, None, 20, 0).await;
        assert_eq!(
            pass.scanned, 0,
            "a pushed-compacted BEEF is never re-polled"
        );
    }

    #[tokio::test]
    async fn pushed_proof_latches_a_structurally_bumped_unverified_row() {
        // bsv-low#304 gate LOW-2: the push consumer gates on the VERIFIED
        // latch, not byte structure. A fake-bumped row admitted via the
        // REAL admit path (store_beef) used to be skipped as "already
        // proven" — the free route-verified push now REPLACES the untrusted
        // bump and latches, with zero courier/poll-pass involvement.
        let store = MemoryPotStorage::new();
        let (beef, txid) = structurally_bumped_pot_beef(HEIGHT, 0);
        store.store_beef(&txid, &beef).await.unwrap();
        assert!(!store.pot_beef_proof_verified(&txid).await.unwrap());

        let pushed = single_tx_bump(&txid, HEIGHT + 2).to_hex();
        let s = apply_pushed_proof_to_pot_stores(&store, &txid, &pushed).await;
        assert!(
            s.pot_beef_compacted,
            "a structurally-bumped UNVERIFIED row must accept the verified push"
        );
        assert!(store.pot_beef_proof_verified(&txid).await.unwrap());
        assert!(store
            .find_pot_beefs_for_proof_check(10, 0)
            .await
            .unwrap()
            .is_empty());
        let stored = store.get_beef(&txid).await.unwrap().unwrap();
        assert_eq!(
            stored_bump_height(&stored, &txid),
            Some(HEIGHT + 2),
            "the untrusted admit bump was replaced by the pushed verified one"
        );

        // Idempotence: a second push against the now-VERIFIED row is a
        // no-op (verified rows are authoritative — nothing to strengthen).
        let again = apply_pushed_proof_to_pot_stores(&store, &txid, &pushed).await;
        assert!(
            !again.pot_beef_compacted,
            "an already-verified row is left alone"
        );
    }

    #[tokio::test]
    async fn pushed_malformed_bump_writes_nothing_fail_closed() {
        // Malformed-merklePath fail-closed at the apply layer: an unstitchable
        // bump must leave the stored BEEF byte-identical and the spend rows
        // unlatched — the poll backstop retains the row. (At the route, a
        // malformed/forged merklePath is already refused 422 by verify_bump
        // before apply is ever reached; this pins the second, independent
        // layer.)
        let store = MemoryPotStorage::new();
        let (beef, txid) = proofless_pot_beef();
        store.store_beef(&txid, &beef).await.unwrap();
        store
            .store_record(&spent_unconfirmed("potA", &txid))
            .await
            .unwrap();

        let s = apply_pushed_proof_to_pot_stores(&store, &txid, "deadbeef").await;
        assert_eq!(
            s,
            PushedPotSummary::default(),
            "a malformed bump latches NOTHING"
        );
        // The stored BEEF is byte-identical, the spend row unlatched, and both
        // remain poll-backstop candidates.
        assert_eq!(store.get_beef(&txid).await.unwrap().unwrap(), beef);
        assert!(
            !store
                .get_spent_status("potA", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed
        );
        assert_eq!(
            store
                .find_pot_beefs_for_proof_check(10, 0)
                .await
                .unwrap()
                .len(),
            1,
            "the proofless row remains a backstop candidate"
        );
        assert_eq!(store.find_spent_unconfirmed(10, 0).await.unwrap().len(), 1);

        // A well-formed bump for a DIFFERENT txid is equally refused (its
        // root cannot be computed for OUR txid's leaf).
        let foreign = single_tx_bump(TXID, HEIGHT).to_hex();
        let s = apply_pushed_proof_to_pot_stores(&store, &txid, &foreign).await;
        assert_eq!(
            s,
            PushedPotSummary::default(),
            "a foreign bump latches NOTHING"
        );
    }

    #[tokio::test]
    async fn spend_chaser_backstop_age_gate_young_waits_old_polls() {
        // no-push-then-backstop-polls + webhook-outage degradation at the pot
        // level: a fresh 0-conf spend is NOT polled while inside the backstop
        // window (its push is still expected); once the window passes with no
        // push, the SAME pass polls and confirms it exactly as pre-#228.
        let store = MemoryPotStorage::new();
        store
            .store_record(&spent_unconfirmed("potA", "settleA"))
            .await
            .unwrap();
        // Re-record the spend at clock time so spentAt is stamped by the real
        // producer (mark_spent).
        store
            .mark_spent("potA", 0, "settleA", false, None, None, None)
            .await
            .unwrap();

        let fetcher = MockProofFetcher {
            minable: ["settleA".to_string()].into_iter().collect(),
            ..Default::default()
        };
        let min_age = PUSH_BACKSTOP_MIN_AGE_SECS;

        // Young: skipped entirely (not even scanned).
        let s = complete_spend_confirmations(&store, &fetcher, 20, min_age).await;
        assert_eq!(s.scanned, 0, "a young spend waits for its push");
        assert!(
            !store
                .get_spent_status("potA", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed
        );

        // The webhook never delivers; the row ages past the gate → the
        // backstop polls and confirms (degradation to polling, not nothing).
        store.advance_clock(min_age);
        let s = complete_spend_confirmations(&store, &fetcher, 20, min_age).await;
        assert_eq!(s.scanned, 1);
        assert_eq!(
            s.confirmed, 1,
            "the backstop completes what the push missed"
        );
        assert!(
            store
                .get_spent_status("potA", 0)
                .await
                .unwrap()
                .unwrap()
                .spent_confirmed
        );
    }

    #[tokio::test]
    async fn pot_beef_pass_backstop_age_gate_young_waits_old_polls() {
        // The same young-waits/old-polls property for the pot_beefs pass,
        // through its real candidate producer (store_beef stamps createdAt).
        let store = MemoryPotStorage::new();
        let (beef, txid) = proofless_pot_beef();
        store.store_beef(&txid, &beef).await.unwrap();

        let min_age = PUSH_BACKSTOP_MIN_AGE_SECS;
        assert!(
            store
                .find_pot_beefs_for_proof_check(10, min_age)
                .await
                .unwrap()
                .is_empty(),
            "a young pot BEEF waits for its push"
        );
        store.advance_clock(min_age);
        let cands = store
            .find_pot_beefs_for_proof_check(10, min_age)
            .await
            .unwrap();
        assert_eq!(cands.len(), 1, "past the window the backstop takes over");
        assert_eq!(cands[0].0, txid);
    }

    /// bsv-low W4 (2026-09-04): a stale UNSPENT pot gets its spender from the
    /// hint ladder, bound by the spender's raw, and recorded UNCONFIRMED; a
    /// hint that does not bind is ignored; a ladder fault is counted, never a write.
    #[test]
    fn ladder_verdict_two_clean_negatives_beat_a_faulted_third_rung() {
        assert_eq!(
            ladder_verdict(0, vec![]).unwrap(),
            None,
            "every rung answered: no spender"
        );
        assert_eq!(
            ladder_verdict(2, vec!["bitails_tx: circuit open".into()]).unwrap(),
            None
        );
        assert_eq!(
            ladder_verdict(3, vec!["x".into(), "y".into()]).unwrap(),
            None
        );
        let e = ladder_verdict(1, vec!["woc: HTTP 500".into()]).unwrap_err();
        assert!(e.contains("1 clean negative(s) (need 2)") && e.contains("woc: HTTP 500"));
        assert!(ladder_verdict(0, vec!["a".into()]).is_err());
    }

    #[test]
    fn courier_url_builders_hit_the_probed_endpoints() {
        // Every URL a rung hits, pinned to the shape probed live on 2026-09-04.
        assert_eq!(
            bananablocks_spend_url("https://bananablocks.com/api/v1", "aa", 2),
            "https://bananablocks.com/api/v1/txo/aa/2/spend"
        );
        assert_eq!(
            bananablocks_tx_hex_url("https://bananablocks.com/api/v1", "aa"),
            "https://bananablocks.com/api/v1/tx/aa/hex"
        );
        assert_eq!(
            bitails_tx_url("https://api.bitails.io", "aa"),
            "https://api.bitails.io/tx/aa"
        );
        assert_eq!(
            bitails_script_history_url("https://api.bitails.io", "ff"),
            "https://api.bitails.io/scripthash/ff/history"
        );
        assert_eq!(
            woc_script_history_url("https://api.whatsonchain.com/v1/bsv/main", "ff"),
            "https://api.whatsonchain.com/v1/bsv/main/script/ff/history"
        );
        assert_eq!(
            woc_spent_url("https://api.whatsonchain.com/v1/bsv/main", "aa", 3),
            "https://api.whatsonchain.com/v1/bsv/main/tx/aa/3/spent"
        );
    }

    /// bsv-low #451 slice B: Bitails (index 2) is never the START rung and always the LAST; the healthy pair rotates.
    /// RED before (the ladder rotated over all three): start 2 opened on Bitails.
    #[test]
    fn spend_rung_order_rotates_the_healthy_pair_and_keeps_bitails_terminal() {
        for start in 0..7usize {
            let order = spend_rung_order(start);
            assert_eq!(
                order.len(),
                3,
                "start {start}: every rung once — judged {order:?}"
            );
            assert_ne!(
                order[0], 2,
                "start {start}: pruned Bitails never opens the ladder — judged {order:?}"
            );
            assert_eq!(
                order[2], 2,
                "start {start}: Bitails is the terminal rung — judged {order:?}"
            );
            let mut pair = order[..2].to_vec();
            pair.sort_unstable();
            assert_eq!(
                pair,
                vec![0, 1],
                "start {start}: the healthy pair both asked — judged {order:?}"
            );
        }
        assert_ne!(
            spend_rung_order(0)[0],
            spend_rung_order(1)[0],
            "the pair ROTATES between ticks"
        );
    }

    /// bsv-low #451 slice B (the gate's HIGH-1 / HIGH-2): only a FRESH SEEN stops the proof ladder; the orphan view,
    /// the pre-network ranks, a stale SEEN, a refusal and MINED-without-a-path ask on.
    #[tokio::test]
    async fn proof_window_disabled_sources_make_zero_requests() {
        TEST_HTTP_CALLS.with(|calls| calls.set(0));
        let fetcher = ChainProofFetcher::new(None)
            .with_arcade_url("https://override.example")
            .with_woc_api_key(Some("fixture".into()));
        assert!(fetcher.verified_proof_for("aa").await.is_none());
        assert!(fetcher.fetch_raw_hex("aa").await.is_err());
        assert!(fetcher.spender_hint_ladder("aa", 0).await.is_err());
        assert!(fetcher.output_script_from_courier("aa", 0).await.is_err());
        assert!(fetcher.scripthash_history_ladder("aa", "bb").await.is_err());
        let sources = ProofSources::default();
        assert!(sources.bitails_presence_counted("aa", None).await.is_none());
        assert!(sources.woc_presence(None, "aa").await.is_none());
        assert_eq!(
            sources
                .arcade_look("https://override.example", "aa", None)
                .await,
            ArcadeLook::Fault
        );
        assert_eq!(TEST_HTTP_CALLS.with(Cell::get), 0);
        assert!(
            !fetcher.rung_stats().is_empty(),
            "disabled attempts are visible skips"
        );
        let enabled = ChainProofFetcher::new(None).with_sources(ProofSources::parse("bitails"));
        assert!(enabled.fetch_raw_hex("aa").await.is_err());
        assert_eq!(
            TEST_HTTP_CALLS.with(Cell::get),
            1,
            "only the named rung reaches the mock transport"
        );
    }

    #[tokio::test]
    async fn copy_memo_budget_zero_logs_once_and_new_run_retries() {
        TEST_HTTP_CALLS.with(|calls| calls.set(0));
        TEST_PROOF_LOGS.with(|logs| logs.borrow_mut().clear());
        let fetcher = ChainProofFetcher::new(None)
            .with_sources(ProofSources::parse("bitails"))
            .with_budget(0);
        for _ in 0..3 {
            assert!(fetcher.verified_proof_for("aa").await.is_none());
            assert!(fetcher.fetch_ancestor("aa").await.is_err());
            assert!(fetcher
                .verified_proof_for_exhaustive("AA")
                .await
                .unwrap()
                .is_none());
        }
        assert_eq!(TEST_HTTP_CALLS.with(Cell::get), 0);
        assert_eq!(TEST_PROOF_LOGS.with(|logs| logs.borrow().len()), 1);
        let next = ChainProofFetcher::new(None).with_sources(ProofSources::parse("bitails"));
        assert!(next.verified_proof_for("aa").await.is_none());
        assert_eq!(TEST_HTTP_CALLS.with(Cell::get), 1);
    }

    #[tokio::test]
    async fn copy_memo_ancestor_fault_is_kept_across_proof_paths() {
        TEST_HTTP_CALLS.with(|calls| calls.set(0));
        let fetcher = ChainProofFetcher::new(None).with_sources(ProofSources::parse("bitails"));
        assert!(matches!(
            fetcher.fetch_ancestor("aa").await,
            Err(GASPError::NodeNotFound(_))
        ));
        let calls = TEST_HTTP_CALLS.with(Cell::get);
        assert!(fetcher.verified_proof_for_detailed("aa").await.is_err());
        assert!(fetcher.verified_proof_for_exhaustive("aa").await.is_err());
        assert!(matches!(
            fetcher.fetch_ancestor("AA").await,
            Err(GASPError::NodeNotFound(_))
        ));
        assert_eq!(TEST_HTTP_CALLS.with(Cell::get), calls);
        assert_eq!(fetcher.budget.get(), DEFAULT_FETCH_BUDGET - 1);
    }

    #[tokio::test]
    async fn copy_memo_partial_negative_never_becomes_exhaustive_evidence() {
        TEST_HTTP_CALLS.with(|calls| calls.set(0));
        let fetcher = ChainProofFetcher::new(None);
        fetcher.proof_memo.borrow_mut().insert(
            "aa".into(),
            ProofMemo {
                outcome: Ok(None),
                exhaustive: false,
            },
        );
        assert!(fetcher.verified_proof_for("aa").await.is_none());
        assert!(fetcher
            .verified_proof_for_exhaustive("aa")
            .await
            .unwrap_err()
            .contains("unmined hint"));
        assert_eq!(TEST_HTTP_CALLS.with(Cell::get), 0);
    }

    #[tokio::test]
    async fn copy_sync_budget_does_not_spend_completion_allowance() {
        let completion = ChainProofFetcher::new(None);
        let sync = ChainProofFetcher::new(None).with_budget(crate::GASP_PROOF_FETCH_BUDGET);
        assert_eq!(crate::GASP_PROOF_FETCH_BUDGET, 60);
        for i in 0..61 {
            assert!(sync
                .verified_proof_for(&format!("{i:064x}"))
                .await
                .is_none());
        }
        assert_eq!(sync.budget_remaining(), Some(0));
        assert_eq!(completion.budget_remaining(), Some(DEFAULT_FETCH_BUDGET));
        let source = include_str!("lib.rs");
        assert!(source.contains(
            "courier_fetcher(env, proof_tracker.clone()).with_budget(GASP_PROOF_FETCH_BUDGET)"
        ));
        assert!(source.contains("engine.set_gasp_ancestor_fetcher(std::rc::Rc::new(sync_fetcher))"));
    }

    #[tokio::test]
    async fn copy_memo_negative_is_shared_by_output_ancestor_and_exhaustive() {
        TEST_HTTP_CALLS.with(|calls| calls.set(0));
        let fetcher = ChainProofFetcher::new(None).with_sources(ProofSources::parse("bitails"));
        assert!(fetcher.verified_proof_for("aa").await.is_none());
        let requests = TEST_HTTP_CALLS.with(Cell::get);
        let remaining = fetcher.budget_remaining();
        assert!(requests > 0);
        assert!(fetcher
            .verified_proof_for_exhaustive("aa")
            .await
            .unwrap()
            .is_none());
        assert!(fetcher.fetch_ancestor("aa").await.is_err());
        assert!(fetcher.verified_proof_for("AA").await.is_none());
        assert_eq!(
            TEST_HTTP_CALLS.with(Cell::get),
            requests,
            "one negative ask per transaction per run"
        );
        assert_eq!(fetcher.budget_remaining(), remaining);
    }

    #[test]
    fn proof_window_sources_parse_only_named_rungs() {
        let sources = ProofSources::parse(" woc,arcade,woc,unknown ");
        assert!(sources.enabled("woc") && sources.enabled("arcade"));
        assert!(!sources.enabled("bitails") && !sources.enabled("bananablocks"));
        let fetcher = ChainProofFetcher::new(None)
            .with_sources(sources)
            .with_arcade_url("https://override.example/");
        assert_eq!(fetcher.arcade_url, "https://override.example");
        assert!(fetcher.bitails_base.is_empty());
    }

    #[test]
    fn proof_window_fetcher_starts_without_explorer_bases() {
        let fetcher = ChainProofFetcher::new(None);
        assert!(fetcher.arcade_url.is_empty());
        assert!(fetcher.bananablocks_base.is_empty());
        assert!(fetcher.woc_base.is_empty());
        assert!(fetcher.bitails_base.is_empty());
    }

    #[test]
    fn parse_arcade_proof_look_allow_list_and_freshness() {
        let now = 1_789_683_775_142_i64; // 2026-09-17T22:22:55.142Z
        let mined = r#"{"txStatus":"MINED","merklePath":"fe0a0b0c","blockHeight":965000,"timestamp":"2026-01-01T00:00:00Z"}"#;
        assert_eq!(
            parse_arcade_proof_look(200, mined, now),
            ArcadeProofLook::Mined("fe0a0b0c".into())
        );
        for st in ["SEEN_ON_NETWORK", "seen_multiple_nodes"] {
            let body = format!(r#"{{"txStatus":"{st}","timestamp":"2026-09-17T22:10:00Z"}}"#);
            assert_eq!(
                parse_arcade_proof_look(200, &body, now),
                ArcadeProofLook::KnownUnmined(st.to_ascii_uppercase()),
                "a fresh SEEN stops the ladder — judged {body}"
            );
        }
        let stale = r#"{"txStatus":"SEEN_ON_NETWORK","timestamp":"2026-09-17T21:52:00Z"}"#;
        assert_eq!(
            parse_arcade_proof_look(200, stale, now),
            ArcadeProofLook::Unknown,
            "31 minutes old: the couriers are asked"
        );
        assert_eq!(
            parse_arcade_proof_look(200, r#"{"txStatus":"SEEN_ON_NETWORK"}"#, now),
            ArcadeProofLook::Unknown,
            "no stamp: not fresh"
        );
        assert_eq!(
            parse_arcade_proof_look(
                200,
                r#"{"txStatus":"SEEN_ON_NETWORK","timestamp":"0001-01-01T00:00:00Z"}"#,
                now
            ),
            ArcadeProofLook::Unknown
        );
        for st in [
            "SEEN_IN_ORPHAN_MEMPOOL",
            "MINED_IN_STALE_BLOCK",
            "RECEIVED",
            "STORED",
            "ANNOUNCED_TO_NETWORK",
            "REQUESTED_BY_NETWORK",
            "SENT_TO_NETWORK",
            "ACCEPTED_BY_NETWORK",
            "REJECTED",
            "DOUBLE_SPEND_ATTEMPTED",
            "",
        ] {
            let body = format!(r#"{{"txStatus":"{st}","timestamp":"2026-09-17T22:22:00Z"}}"#);
            assert_eq!(
                parse_arcade_proof_look(200, &body, now),
                ArcadeProofLook::Unknown,
                "not on the allow-list: ask on — judged {body}"
            );
        }
        assert_eq!(
            parse_arcade_proof_look(200, r#"{"txStatus":"MINED"}"#, now),
            ArcadeProofLook::Unknown,
            "MINED without a path: ask on"
        );
        assert_eq!(
            parse_arcade_proof_look(
                404,
                r#"{"txStatus":"SEEN_ON_NETWORK","timestamp":"2026-09-17T22:22:00Z"}"#,
                now
            ),
            ArcadeProofLook::Unknown,
            "a 404 body is not a look"
        );
        assert_eq!(
            parse_arcade_proof_look(200, "not json", now),
            ArcadeProofLook::Unknown
        );
        assert_eq!(
            parse_arcade_proof_look(503, "", now),
            ArcadeProofLook::Unknown
        );
    }

    /// bsv-low #451 slice B: Arcade's status stamp read as an instant (the freshness bound rests on it).
    #[test]
    fn rfc3339_utc_ms_reads_arcade_stamps() {
        assert_eq!(
            rfc3339_utc_ms("2026-09-17T22:22:55.142485Z"),
            Some(1_789_683_775_142)
        );
        assert_eq!(
            rfc3339_utc_ms("2026-09-17T22:22:55Z"),
            Some(1_789_683_775_000)
        );
        assert_eq!(
            rfc3339_utc_ms("2026-01-01T00:00:00Z"),
            Some(1_767_225_600_000)
        );
        assert_eq!(rfc3339_utc_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            rfc3339_utc_ms("2026-09-17T22:22:55+00:00"),
            Some(1_789_683_775_000)
        );
        assert_eq!(
            rfc3339_utc_ms("0001-01-01T00:00:00Z").map(|v| v < 0),
            Some(true),
            "Arcade's zero stamp is far in the past, never fresh"
        );
        for bad in [
            "",
            "2026-09-17",
            "2026-09-17T22:22:55",
            "2026-13-01T00:00:00Z",
            "2026-09-17T25:00:00Z",
            "not a time",
            "2026-09-17T22:22:55.abcZ",
            "2026-09-31T00:00:00Z",
            "2026-02-29T00:00:00Z",
            "2026-04-31T00:00:00Z",
            "2026-09-00T00:00:00Z",
            "2026-09-17T-1:00:00Z",
            "2026-09-17T22:+5:00Z",
            "2026-09-17T22:22:-0Z",
        ] {
            assert_eq!(rfc3339_utc_ms(bad), None, "judged {bad:?}");
        }
        // the delta-verify's LOW-C: the day is bound by its month, leap years included
        assert_eq!(
            rfc3339_utc_ms("2024-02-29T00:00:00Z"),
            Some(1_709_164_800_000)
        );
        assert!(
            rfc3339_utc_ms("2000-02-29T00:00:00Z").is_some(),
            "400-year leap"
        );
        assert_eq!(
            rfc3339_utc_ms("1900-02-29T00:00:00Z"),
            None,
            "100-year non-leap"
        );
        assert_eq!(days_in_month(2026, 2), 28);
        assert_eq!(days_in_month(2028, 2), 29);
        assert_eq!(days_in_month(2026, 13), 0);
    }

    #[test]
    fn rotate_order_visits_every_rung_once_from_a_moving_start() {
        assert_eq!(rotate_order(3, 0), vec![0, 1, 2]);
        assert_eq!(rotate_order(3, 4), vec![1, 2, 0]);
        assert_eq!(rotate_order(0, 7), Vec::<usize>::new());
        assert!(!circuit_open(RUNG_CIRCUIT_TRIP - 1));
        assert!(circuit_open(RUNG_CIRCUIT_TRIP));
    }

    #[test]
    fn bitails_tx_body_names_a_spender_and_never_reads_pruned_as_unspent() {
        let t = "aa".repeat(32);
        let spent = format!(
            r#"{{"txid":"{t}","outputs":[{{"index":0,"spent":true,"spentIn":{{"txid":"{}"}}}},{{"index":1,"spent":false}}]}}"#,
            "bb".repeat(32)
        );
        assert_eq!(
            parse_bitails_tx_spend_body(200, &spent, &t, 0).unwrap(),
            Some("bb".repeat(32))
        );
        assert_eq!(
            parse_bitails_tx_spend_body(200, &spent, &t, 1).unwrap(),
            None
        );
        // pruned: `spent: ""` is "could not look", never unspent
        let pruned = format!(r#"{{"txid":"{t}","outputs":[{{"index":0,"spent":""}}]}}"#);
        assert!(parse_bitails_tx_spend_body(200, &pruned, &t, 0).is_err());
        assert!(
            parse_bitails_tx_spend_body(200, &spent, &t, 5).is_err(),
            "no such output"
        );
        assert_eq!(parse_bitails_tx_spend_body(404, "", &t, 0).unwrap(), None);
        assert!(parse_bitails_tx_spend_body(500, "", &t, 0).is_err());
    }

    #[test]
    fn script_history_parsers_name_every_other_tx_newest_first_and_capped() {
        let f = "aa".repeat(32);
        let s1 = "bb".repeat(32);
        let s2 = "cc".repeat(32);
        let woc = format!(
            r#"[{{"tx_hash":"{f}","height":10}},{{"tx_hash":"{s1}","height":10}},{{"tx_hash":"{s2}","height":12}}]"#
        );
        assert_eq!(
            parse_woc_script_history(200, &woc, &f).unwrap(),
            Some(vec![s2.clone(), s1.clone()])
        );
        let only = format!(r#"[{{"tx_hash":"{f}","height":10}}]"#);
        assert_eq!(
            parse_woc_script_history(200, &only, &f).unwrap(),
            None,
            "the funding tx alone = no other tx"
        );
        let bit = format!(
            r#"{{"scripthash":"x","history":[{{"txid":"{s1}","blockheight":10}},{{"txid":"{f}","blockheight":10}}]}}"#
        );
        assert_eq!(
            parse_bitails_script_history(200, &bit, &f).unwrap(),
            Some(vec![s1.clone()])
        );
        assert!(parse_woc_script_history(429, "", &f).is_err());
        let rows: Vec<(String, u64)> = (0..6).map(|i| (format!("{:0>64x}", i + 1), i)).collect();
        assert_eq!(
            script_history_candidates(&rows, "zz").unwrap().len(),
            SCRIPT_HISTORY_MAX_CANDIDATES
        );
    }

    #[test]
    fn scripthash_and_script_helpers() {
        // sha256("") reversed, the Electrum scripthash of an empty script
        assert_eq!(
            scripthash_le_hex(&[]),
            "55b852781b9995a44c939b64e441ae2724b96f99c8f4fb9a141cfc9842c4b0e3"
        );
        let mut p2pkh = vec![0x76, 0xa9, 0x14];
        p2pkh.extend([0u8; 20]);
        p2pkh.extend([0x88, 0xac]);
        assert!(is_p2pkh_script(&p2pkh));
        assert!(!is_p2pkh_script(&[0x51]));
        // the funding output script from a raw tx (a synthetic one-output tx)
        let mut tx = Transaction::new();
        tx.add_output(bsv_rs::transaction::TransactionOutput {
            satoshis: Some(1000),
            locking_script: bsv_rs::script::LockingScript::from_binary(&[0x51, 0x52]).unwrap(),
            change: false,
        })
        .unwrap();
        let raw = tx.to_binary();
        let id = tx.id();
        assert_eq!(funding_output_script(&raw, &id, 0), Some(vec![0x51, 0x52]));
        assert_eq!(funding_output_script(&raw, &id, 1), None);
        assert_eq!(
            funding_output_script(&raw, &"00".repeat(32), 0),
            None,
            "another tx's id"
        );
        let bb = r#"{"value":1000,"index":0,"script_pubkey":"5152"}"#.to_string();
        assert_eq!(
            parse_bananablocks_txo_script(200, &bb).unwrap(),
            Some(vec![0x51, 0x52])
        );
        assert_eq!(parse_bananablocks_txo_script(404, "").unwrap(), None);
    }

    #[tokio::test]
    async fn discover_missing_spends_resolves_a_pot_through_the_script_rung_when_outpoint_rungs_cannot(
    ) {
        use overlay_discovery::pot::storage::MemoryPotStorage;
        // A pot whose funding raw is in the store; no outpoint hint at all
        // (the shape Bitails' retirement leaves behind) — the script rung
        // names the spender, the binding raw proves it, the pass records it.
        let mut tx = Transaction::new();
        tx.add_output(bsv_rs::transaction::TransactionOutput {
            satoshis: Some(1000),
            locking_script: bsv_rs::script::LockingScript::from_binary(&[0x51, 0x52, 0x53])
                .unwrap(),
            change: false,
        })
        .unwrap();
        let pot = tx.id();
        let sh = scripthash_le_hex(&[0x51, 0x52, 0x53]);
        let store = MemoryPotStorage::default();
        store
            .store_record(&PotRecord {
                txid: pot.clone(),
                output_index: 0,
                lock_kind: Some("covenant".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        store.store_beef(&pot, &tx.to_binary()).await.unwrap();
        let spender = "11".repeat(32);
        let mut hints = std::collections::HashMap::new();
        hints.insert((format!("script:{sh}"), 0), spender.clone());
        let mut binding = std::collections::HashMap::new();
        binding.insert(spender.clone(), "00".to_string());
        let fetcher = MockProofFetcher {
            minable: Default::default(),
            spender_hints: hints,
            binding_raw: binding,
            hint_fault: false,
            real_bumps: Default::default(),
        };
        let s = discover_missing_spends(&store, &fetcher, 5, 0).await;
        assert_eq!(
            (s.scanned, s.discovered, s.by_script, s.no_hint, s.faults),
            (1, 1, 1, 0, 0)
        );
        let rec = store.get_spent_status(&pot, 0).await.unwrap().unwrap();
        assert!(rec.spent && rec.spending_txid.as_deref() == Some(spender.as_str()));
        // examined rows are stamped: a second pass with the same store finds no candidate
        let s2 = discover_missing_spends(&store, &fetcher, 5, 0).await;
        assert_eq!(s2.scanned, 0);
    }

    /// bsv-low §H4 (2026-09-06): the by-outpoints pass discovers a NAMED row at
    /// once with the same rungs and the same write as the scheduled pass; an
    /// outpoint the store does not know, or already spent, is simply not a
    /// candidate.
    #[tokio::test]
    async fn discover_spends_for_outpoints_ignores_the_age_floor() {
        use overlay_discovery::pot::storage::MemoryPotStorage;
        let pot = "ab".repeat(32);
        let store = MemoryPotStorage::default();
        store
            .store_record(&PotRecord {
                txid: pot.clone(),
                output_index: 0,
                lock_kind: Some("covenant".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        store
            .created_at_secs
            .lock()
            .unwrap()
            .insert((pot.clone(), 0), now);
        let spender = "22".repeat(32);
        let mut hints = std::collections::HashMap::new();
        hints.insert((pot.clone(), 0), spender.clone());
        let mut binding = std::collections::HashMap::new();
        binding.insert(spender.clone(), "00".to_string());
        let fetcher = MockProofFetcher {
            minable: Default::default(),
            spender_hints: hints,
            binding_raw: binding,
            hint_fault: false,
            real_bumps: Default::default(),
        };
        // (the age floor itself is a D1 SQL clause — its RED premise is pinned in the
        // real-SQLite tier: `pot_unspent_by_outpoints_sql_ignores_the_age_floor_real_sqlite`)
        // the by-outpoints pass: discovered at once, the unknown outpoint ignored
        let s = discover_spends_for_outpoints(
            &store,
            &fetcher,
            &[(pot.clone(), 0), ("cd".repeat(32), 0)],
        )
        .await;
        assert_eq!((s.scanned, s.discovered, s.no_hint, s.faults), (1, 1, 0, 0));
        let rec = store.get_spent_status(&pot, 0).await.unwrap().unwrap();
        assert!(rec.spent && rec.spending_txid.as_deref() == Some(spender.as_str()));
        // now spent: no longer a candidate
        let s2 = discover_spends_for_outpoints(&store, &fetcher, &[(pot.clone(), 0)]).await;
        assert_eq!(s2.scanned, 0);
    }

    #[tokio::test]
    async fn fix837_b_the_discovery_pass_records_a_held_joins_hop_spends_with_no_courier_word() {
        use bsv_rs::script::LockingScript;
        use bsv_rs::transaction::{Transaction as Tx, TransactionInput, TransactionOutput};
        use overlay_discovery::pot::storage::MemoryPotStorage;
        // bsv-low #837 (loop 44 pair 1): the JOIN is HELD (its pot row and stored bytes), its hop's row was written
        // AFTER it (spent = 0), and no courier names a spender (the pruned indexers): the pass's pot candidate
        // records the hop's spend from the JOIN's own bytes, so the owed list never offers that hop's sweep.
        let mut hop = Tx::new();
        hop.add_input(TransactionInput::new("41".repeat(32), 0))
            .unwrap();
        hop.add_output(TransactionOutput {
            satoshis: Some(20_000),
            locking_script: LockingScript::from_binary(&p2pkh_script(&[0x41; 20])).unwrap(),
            change: false,
        })
        .unwrap();
        let mut join = Tx::new();
        let mut input = TransactionInput::new(hop.id(), 0);
        input.source_transaction = Some(Box::new(hop.clone()));
        join.inputs.push(input);
        join.outputs.push(TransactionOutput {
            satoshis: Some(2_500),
            locking_script: LockingScript::from_binary(&covenant_lock(&backfill_params())).unwrap(),
            change: false,
        });
        let beef = bsv_rs::transaction::Beef::from_binary(&join.to_beef(true).unwrap())
            .unwrap()
            .to_binary_atomic(&join.id())
            .unwrap();
        let store = MemoryPotStorage::default();
        store
            .store_record(&PotRecord {
                txid: join.id(),
                output_index: 0,
                lock_kind: Some("covenant".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        store
            .store_record(&PotRecord {
                txid: hop.id(),
                output_index: 0,
                lock_kind: Some("p2pkh".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        store.store_beef(&join.id(), &beef).await.unwrap();
        let fetcher = MockProofFetcher {
            minable: Default::default(),
            spender_hints: Default::default(),
            binding_raw: Default::default(),
            hint_fault: false,
            real_bumps: Default::default(),
        };
        let s = discover_missing_spends(&store, &fetcher, 1, 0).await;
        assert_eq!(s.scanned, 1, "the pot goes first");
        assert_eq!(s.join_hops_marked, 1, "{s:?}");
        let row = store.get_spent_status(&hop.id(), 0).await.unwrap().unwrap();
        assert!(row.spent && !row.spent_confirmed, "{row:?}");
        assert_eq!(row.spending_txid.as_deref(), Some(join.id().as_str()));
    }

    /// bsv-low #837, the FIX-837 lens's MEDIUM-1: the scheduled discovery pass reads at most
    /// `JOIN_HOP_READS_PER_PASS` JOIN input rows over ALL its pot candidates, whatever a stranger's admitted bodies
    /// make them: five covenant-shaped JOINs of 64 carried P2PKH inputs each (320 input rows) cost the pass 64 reads;
    /// each JOIN past its own window and each JOIN the pass's budget left are COUNTED, and read by a later pass. RED
    /// on 9d380f8c: the pass marked all 320 (one read each).
    #[tokio::test]
    async fn fix837f_m1_the_discovery_pass_reads_a_bounded_number_of_join_inputs() {
        use bsv_rs::script::LockingScript;
        use bsv_rs::transaction::{Transaction as Tx, TransactionInput, TransactionOutput};
        use overlay_discovery::pot::lowfund_topic_manager::JOIN_HOP_READS_PER_PASS;
        use overlay_discovery::pot::storage::MemoryPotStorage;
        let store = MemoryPotStorage::default();
        let widths = [64u32, 64, 64, 64, 64, 2, 2, 2];
        let mut honest = Vec::new();
        for (j, width) in widths.into_iter().enumerate() {
            let j = j as u8;
            let mut funding = Tx::new();
            funding
                .add_input(TransactionInput::new(
                    format!("{:02x}", 0x60 + j).repeat(32),
                    0,
                ))
                .unwrap();
            for i in 0..width as u8 {
                funding
                    .add_output(TransactionOutput {
                        satoshis: Some(1_000),
                        locking_script: LockingScript::from_binary(&p2pkh_script(&[i; 20]))
                            .unwrap(),
                        change: false,
                    })
                    .unwrap();
            }
            let mut join = Tx::new();
            for i in 0..width {
                let mut input = TransactionInput::new(funding.id(), i);
                input.source_transaction = Some(Box::new(funding.clone()));
                join.inputs.push(input);
            }
            join.outputs.push(TransactionOutput {
                satoshis: Some(50_000),
                locking_script: LockingScript::from_binary(&covenant_lock(&backfill_params()))
                    .unwrap(),
                change: false,
            });
            let beef = bsv_rs::transaction::Beef::from_binary(&join.to_beef(true).unwrap())
                .unwrap()
                .to_binary_atomic(&join.id())
                .unwrap();
            store
                .store_record(&PotRecord {
                    txid: join.id(),
                    output_index: 0,
                    lock_kind: Some("covenant".into()),
                    ..Default::default()
                })
                .await
                .unwrap();
            for i in 0..width {
                store
                    .store_record(&PotRecord {
                        txid: funding.id(),
                        output_index: i,
                        lock_kind: Some("p2pkh".into()),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
            }
            store.store_beef(&join.id(), &beef).await.unwrap();
            if width == 2 {
                honest.push(funding.id());
            }
        }
        let fetcher = MockProofFetcher {
            minable: Default::default(),
            spender_hints: Default::default(),
            binding_raw: Default::default(),
            hint_fault: false,
            real_bumps: Default::default(),
        };
        // the eight pots are the pass's first candidates (pots first)
        let s = discover_missing_spends(&store, &fetcher, 8, 0).await;
        assert_eq!(s.scanned, 8, "{s:?}");
        assert!(
            s.join_hop_reads <= JOIN_HOP_READS_PER_PASS,
            "the pass's JOIN input reads are bounded: {s:?}"
        );
        assert_eq!(s.join_hops_marked, s.join_hop_reads, "{s:?}");
        assert_eq!(
            s.join_hop_inputs_deferred,
            5 * 64 + 3 * 2 - s.join_hop_reads,
            "every input the pass did not read is counted: {s:?}"
        );
        assert_eq!(s.join_hop_pots_deferred, 0, "{s:?}");
        // the reserve: the honest JOINs are read whole wherever the strangers sort
        for funding in &honest {
            for i in 0..2 {
                let row = store.get_spent_status(funding, i).await.unwrap().unwrap();
                assert!(row.spent, "honest hop {funding}:{i} marked: {s:?}");
            }
        }
    }

    #[tokio::test]
    async fn discover_missing_spends_pots_first_and_new_era_counted() {
        use overlay_discovery::pot::storage::MemoryPotStorage;
        // Two rows: a hop/change row (`p2pkh`, the tm_lowfund index) that is
        // lexically FIRST, and a covenant pot admitted after the new-era
        // cutoff. With limit 1 the pass must take the POT, not the hop row —
        // and its discovery must count as new-era.
        let hop = "aa".repeat(32);
        let pot = "bb".repeat(32);
        let store = MemoryPotStorage::default().with_created_at(
            &pot,
            0,
            MISSING_SPEND_NEW_ERA_CUTOFF_SECS + 60,
        );
        store
            .store_record(&PotRecord {
                txid: hop.clone(),
                output_index: 2,
                lock_kind: Some("p2pkh".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        store
            .store_record(&PotRecord {
                txid: pot.clone(),
                output_index: 0,
                lock_kind: Some("covenant".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let spender = "11".repeat(32);
        let mut hints = std::collections::HashMap::new();
        hints.insert((pot.clone(), 0), spender.clone());
        hints.insert((hop.clone(), 2), spender.clone());
        let mut binding = std::collections::HashMap::new();
        binding.insert(spender.clone(), "00".to_string());
        let fetcher = MockProofFetcher {
            minable: Default::default(),
            spender_hints: hints,
            binding_raw: binding,
            hint_fault: false,
            real_bumps: Default::default(),
        };
        let s = discover_missing_spends(&store, &fetcher, 1, 0).await;
        assert_eq!(s.scanned, 1);
        assert_eq!(s.hop_rows, 0, "the pot goes first; the hop row waits");
        assert_eq!(s.discovered, 1);
        assert_eq!(
            s.discovered_new_era, 1,
            "a post-cutoff pot the pass had to discover is the page"
        );
        assert!(
            store
                .get_spent_status(&pot, 0)
                .await
                .unwrap()
                .unwrap()
                .spent
        );
        assert!(
            !store
                .get_spent_status(&hop, 2)
                .await
                .unwrap()
                .unwrap()
                .spent
        );
        // The next pass takes the hop row: counted as a hop row, never new-era (no stamp).
        let s2 = discover_missing_spends(&store, &fetcher, 1, 0).await;
        assert_eq!(
            (
                s2.scanned,
                s2.hop_rows,
                s2.discovered,
                s2.discovered_new_era
            ),
            (1, 1, 1, 0)
        );
    }

    #[tokio::test]
    async fn discover_missing_spends_records_bound_hints_unconfirmed() {
        use overlay_discovery::pot::storage::MemoryPotStorage;
        let store = MemoryPotStorage::default();
        let pot_a = "aa".repeat(32);
        let pot_b = "bb".repeat(32);
        let pot_c = "cc".repeat(32);
        for p in [&pot_a, &pot_b, &pot_c] {
            store
                .store_record(&PotRecord {
                    txid: p.clone(),
                    output_index: 0,
                    spent: false,
                    spending_txid: None,
                    spent_confirmed: false,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let spender_a = "11".repeat(32);
        let spender_b = "22".repeat(32);
        let mut hints = std::collections::HashMap::new();
        hints.insert((pot_a.clone(), 0), spender_a.clone());
        hints.insert((pot_b.clone(), 0), spender_b.clone());
        let mut binding = std::collections::HashMap::new();
        binding.insert(spender_a.clone(), "00".to_string()); // a binds
        let fetcher = MockProofFetcher {
            minable: Default::default(),
            spender_hints: hints,
            binding_raw: binding,
            hint_fault: false,
            real_bumps: Default::default(),
        };
        let s = discover_missing_spends(&store, &fetcher, 20, 0).await;
        assert_eq!(s.scanned, 3);
        assert_eq!(s.discovered, 1, "only the bound hint is recorded");
        assert_eq!(s.unbound, 1, "b's hint did not bind → ignored");
        assert_eq!(s.no_hint, 1, "c: nobody reports a spender");
        let a = store.get_spent_status(&pot_a, 0).await.unwrap().unwrap();
        assert!(
            a.spent && a.spending_txid.as_deref() == Some(spender_a.as_str()) && !a.spent_confirmed
        );
        let b = store.get_spent_status(&pot_b, 0).await.unwrap().unwrap();
        assert!(!b.spent);
        // a ladder fault is counted and writes nothing
        let faulty = MockProofFetcher {
            minable: Default::default(),
            spender_hints: Default::default(),
            binding_raw: Default::default(),
            hint_fault: true,
            real_bumps: Default::default(),
        };
        let s2 = discover_missing_spends(&store, &faulty, 20, 0).await;
        assert_eq!(
            s2.faults, 2,
            "b and c are still unspent candidates; both faulted"
        );
        assert_eq!(s2.discovered, 0);
    }
    /// Loop-3 hardening: the service-backed ancestry walk's pure halves.
    #[test]
    fn ancestry_assembly_validates_and_names_the_subject() {
        // proven parent (from its real BEEF) + the unmined subject that spends it
        let pb = Beef::from_hex(PARENT_BEEF_HEX.trim()).unwrap();
        let parent = pb.txs.last().unwrap();
        let parent_txid = parent.txid();
        let parent_raw = parent.tx().unwrap().to_hex();
        let parent_bump = pb.bumps[parent.bump_index().unwrap()].to_hex();
        let subject_raw = SUBJECT_RAW_HEX.trim().to_string();
        let subject_txid = Transaction::from_hex(&subject_raw).unwrap().id();
        assert_eq!(
            raw_input_txids(&subject_raw).unwrap(),
            vec![parent_txid.clone()]
        );

        let entries: Vec<AncestryEntry> = vec![
            (
                parent_txid.clone(),
                parent_raw.clone(),
                Some(parent_bump.clone()),
            ),
            (subject_txid.clone(), subject_raw.clone(), None),
        ];
        let bytes =
            assemble_ancestry_beef(&subject_txid, &entries).expect("valid ancestry assembles");
        let mut parsed = Beef::from_binary(&bytes).unwrap();
        assert_eq!(parsed.atomic_txid.as_deref(), Some(subject_txid.as_str()));
        assert!(parsed.is_valid(false));
        assert_eq!(parsed.txs.len(), 2);

        // an unmined subject whose parent is ABSENT is refused — never a partial serve
        let partial: Vec<AncestryEntry> = vec![(subject_txid.clone(), subject_raw.clone(), None)];
        assert!(assemble_ancestry_beef(&subject_txid, &partial).is_err());
        // an unknown subject is refused
        assert!(assemble_ancestry_beef(&"00".repeat(32), &entries).is_err());
        assert!(raw_input_txids("zz").is_err());
    }

    /// `/beef-any`'s unmined branch (`assemble_unmined_beef`): an ancestry holding a transaction of the unlisted form
    /// with no verified path is not served, as the subject or as an ancestor; an ordinary one, and one whose ancestor
    /// of the form carries its verified path, is served as `assemble_ancestry_beef` writes it.
    #[tokio::test]
    async fn form_w2_an_unmined_ancestry_of_the_unlisted_form_is_not_served() {
        let tx_of = |source: &str, lock: &[u8]| {
            let mut tx = Transaction::new();
            let mut input = bsv_rs::transaction::TransactionInput::new(source.to_string(), 0);
            input.unlocking_script =
                Some(bsv_rs::script::UnlockingScript::from_binary(&[0x51]).unwrap());
            tx.inputs.push(input);
            tx.outputs.push(bsv_rs::transaction::TransactionOutput::new(
                1,
                bsv_rs::script::LockingScript::from_binary(lock).unwrap(),
            ));
            tx
        };
        let form = &overlay_engine::unlisted_form::UNLISTED_FORM_PREFIX;
        // (the grandparent's lock, the parent's, the subject's), and whether the parent is proven too
        for (locks, parent_proven, served) in [
            ([&[0x51][..], &[0x51], &[0x51]], false, true),
            ([&[0x51], &[0x51], form], false, false),
            ([&[0x51], form, &[0x51]], false, false),
            ([&[0x51], form, &[0x51]], true, true),
            ([form, &[0x51], &[0x51]], false, true),
        ] {
            let grandparent = tx_of(&"11".repeat(32), locks[0]);
            let parent = tx_of(&grandparent.id(), locks[1]);
            let subject = tx_of(&parent.id(), locks[2]);
            let fetcher = ChainProofFetcher::new(None)
                .with_sources(ProofSources::parse("bitails,woc,bananablocks"));
            let bump = |tx: &Transaction| single_tx_bump(&tx.id(), 900_000).to_hex();
            let mut entries: Vec<AncestryEntry> = vec![(subject.id(), subject.to_hex(), None)];
            entries.push((
                parent.id(),
                parent.to_hex(),
                parent_proven.then(|| bump(&parent)),
            ));
            if !parent_proven {
                entries.push((
                    grandparent.id(),
                    grandparent.to_hex(),
                    Some(bump(&grandparent)),
                ));
            }
            TEST_HTTP_RESPONSES.with(|r| {
                let mut r = r.borrow_mut();
                r.clear();
                for (id, raw, _) in &entries {
                    r.insert(
                        format!("{DEFAULT_WOC_BASE}/tx/{id}/hex"),
                        (200, raw.clone()),
                    );
                }
            });
            // The couriers' verified answers, as the ladder remembers them.
            for (id, _, bump) in &entries[1..] {
                fetcher.proof_memo.borrow_mut().insert(
                    id.clone(),
                    ProofMemo {
                        outcome: Ok(bump.clone()),
                        exhaustive: true,
                    },
                );
            }
            let answer = fetcher.assemble_unmined_beef(&subject.id()).await;
            if served {
                let expected = assemble_ancestry_beef(&subject.id(), &entries).unwrap();
                assert_eq!(answer, Ok(expected), "{locks:?}");
            } else {
                let e = answer.expect_err("not served");
                assert!(e.contains("served only with its merkle path"), "{e}");
            }
        }
        // The route answers an Err of the assembly as an ancestry it cannot serve: a 404.
        let src = include_str!("routes.rs");
        let arm = &src[src
            .find("fetcher.assemble_unmined_beef(&txid).await")
            .unwrap()..];
        let arm = &arm[arm.find("Err(e) =>").unwrap()..];
        assert!(
            arm[..arm.find("404,").unwrap()].contains("ancestry not resolvable via the couriers")
        );
    }

    // ── bsv-low #986 (READ-986 item 2(b), FIX-986): every pass latches the VERDICT GROUP from the held bytes ──
    //
    // Family D of READ-986: a pre-signed refund broadcast at its recovery height outside the overlay's door is
    // found by the discovery pass (a pointer with NO verdict), proved by the confirmation pass (still none), and
    // the janitor skipped the decoded row, so D1's results view classified it per request from the spender's BEEF
    // while the owed actor (no bytes held) served `unresolved`. These pins hold each writer to the stored column.
    mod fix986 {
        use super::*;
        use overlay_discovery::pot::storage::{
            MemoryPotStorage, PotRecord, PotStorage, VerdictWrite,
        };
        use overlay_discovery::pot::CovenantParams;

        /// The pot's pre-signed REFUND (the T_refund exit: each seat's stake less its fee share, nLockTime at
        /// `lock_time`, the pot input non-final), signed by `signers` over the real covenant lock's BIP-143 digest
        /// as the network validated it. `(beef, txid, raw hex)`.
        fn signed_refund_beef(
            pot_txid: &str,
            p: &CovenantParams,
            pot_sats: u64,
            signers: &[&bsv_rs::primitives::ec::PrivateKey],
            lock_time: u32,
        ) -> (Vec<u8>, String, String) {
            use bsv_rs::primitives::bsv::sighash::{
                compute_sighash_for_signing, parse_transaction, SighashParams, SIGHASH_ALL,
                SIGHASH_FORKID,
            };
            use bsv_rs::script::{LockingScript, UnlockingScript};
            use bsv_rs::transaction::{Beef, TransactionInput, TransactionOutput};
            let lock = covenant_lock(p);
            let fee_b = p.fee_sats / 2;
            let fee_a = p.fee_sats - fee_b;
            let outs = [
                (p.stake_a - fee_a, p2pkh_script(&p.pay_pkh_a)),
                (p.stake_b - fee_b, p2pkh_script(&p.pay_pkh_b)),
            ];
            let build = |unlock: Option<&[u8]>| {
                let mut tx = Transaction::new();
                let mut input = TransactionInput::new(pot_txid.to_string(), 0);
                input.sequence = 0xffff_fffe;
                if let Some(u) = unlock {
                    input.unlocking_script = Some(UnlockingScript::from_binary(u).unwrap());
                }
                tx.add_input(input).unwrap();
                for (sats, out_lock) in &outs {
                    tx.add_output(TransactionOutput {
                        satoshis: Some(*sats),
                        locking_script: LockingScript::from_binary(out_lock).unwrap(),
                        change: false,
                    })
                    .unwrap();
                }
                tx.lock_time = lock_time;
                tx
            };
            let raw = build(None).to_binary();
            let parsed = parse_transaction(&raw).unwrap();
            let digest = compute_sighash_for_signing(&SighashParams {
                version: parsed.version,
                inputs: &parsed.inputs,
                outputs: &parsed.outputs,
                locktime: parsed.locktime,
                input_index: 0,
                subscript: &lock,
                satoshis: pot_sats,
                scope: SIGHASH_ALL | SIGHASH_FORKID,
            });
            let mut unlock = vec![0x00];
            for sk in signers {
                let mut der = sk.sign(&digest).unwrap().to_der();
                der.push((SIGHASH_ALL | SIGHASH_FORKID) as u8);
                unlock.push(der.len() as u8);
                unlock.extend_from_slice(&der);
            }
            let tx = build(Some(&unlock));
            let txid = tx.id();
            let raw_hex = tx.to_hex();
            let mut beef = Beef::new();
            beef.merge_transaction(tx);
            (beef.to_binary(), txid, raw_hex)
        }

        fn group_of(r: &PotRecord) -> (Option<&str>, Option<&str>, Option<&str>) {
            (
                r.verdict.as_deref(),
                r.verdict_txid.as_deref(),
                r.settle_signers.as_deref(),
            )
        }

        /// (a) THE DISCOVERY PASS: a spend the couriers name, bound by its raw, whose BEEF the store already holds
        /// is recorded WITH its verdict group in the pointer's own write (the door's atomicity): `refund`, keyed to
        /// the spender, WHO SIGNED `coop` from the spend's own signatures against the committed triple. A pot whose
        /// spender bytes are absent is recorded bare, as before, and the summary counts the difference. RED on
        /// main: `mark_spent(.., None, ..)`, the group `(None, None, None)` on both (and no `verdicts` field).
        #[tokio::test]
        async fn fix986_a_the_discovery_pass_latches_the_verdict_group_when_the_spenders_beef_is_held(
        ) {
            let store = MemoryPotStorage::new();
            let (keys, p) = real_key_params();
            let pot_held = hex::encode([0x86u8; 32]);
            let pot_bare = hex::encode([0x87u8; 32]);
            for pot in [&pot_held, &pot_bare] {
                store
                    .store_record(&pre406_row(pot, &p, 2500))
                    .await
                    .unwrap();
            }
            let (beef, refund, raw) =
                signed_refund_beef(&pot_held, &p, 2500, &[&keys[0], &keys[1]], 900_040);
            store.store_beef(&refund, &beef).await.unwrap();
            let (_, refund_bare, raw_bare) =
                signed_refund_beef(&pot_bare, &p, 2500, &[&keys[0], &keys[1]], 900_040);
            let fetcher = MockProofFetcher {
                spender_hints: [
                    ((pot_held.clone(), 0u32), refund.clone()),
                    ((pot_bare.clone(), 0u32), refund_bare.clone()),
                ]
                .into_iter()
                .collect(),
                binding_raw: [(refund.clone(), raw), (refund_bare.clone(), raw_bare)]
                    .into_iter()
                    .collect(),
                ..Default::default()
            };
            // OWED-1282: the pass keeps the raw it reads, so the bare case is a store that refuses the bytes
            store.fault_next_beef_writes(2);
            let s = discover_spends_for_outpoints(
                &store,
                &fetcher,
                &[(pot_held.clone(), 0), (pot_bare.clone(), 0)],
            )
            .await;
            assert_eq!((s.discovered, s.verdicts), (2, 1), "{s:?}");
            let held = store.get_spent_status(&pot_held, 0).await.unwrap().unwrap();
            assert!(held.spent && !held.spent_confirmed);
            assert_eq!(held.spending_txid.as_deref(), Some(refund.as_str()));
            assert_eq!(
                group_of(&held),
                (Some("refund"), Some(refund.as_str()), Some("coop")),
                "the verdict group rode the pointer's write, from the held bytes: {held:?}"
            );
            let bare = store.get_spent_status(&pot_bare, 0).await.unwrap().unwrap();
            assert!(bare.spent && bare.spending_txid.as_deref() == Some(refund_bare.as_str()));
            assert_eq!(
                group_of(&bare),
                (None, None, None),
                "no bytes held: the pointer is written bare and the group waits for them"
            );
        }

        /// (b) THE CONFIRMATION PASS: the chase confirms a bare pointer (the discovery pass's, written before the
        /// bytes arrived) and latches its verdict group from the BEEF held since, under the pointer CAS; a row that
        /// already carries a group for its live pointer is left as it is; a row whose bytes are still absent is
        /// confirmed bare (the backfill's second set takes it). And the DISPLACEMENT arm: the proven bytes in hand
        /// classify the displaced-in spender under the NEW pointer. RED on main: the chase and the displacement
        /// write no verdict (`(None, None, None)` after both).
        #[tokio::test]
        async fn fix986_b_the_confirmation_pass_latches_the_verdict_group_on_a_bare_pointer() {
            let store = MemoryPotStorage::new();
            let (keys, p) = real_key_params();
            let pot_held = hex::encode([0x88u8; 32]);
            let pot_kept = hex::encode([0x89u8; 32]);
            let pot_absent = hex::encode([0x8au8; 32]);
            let mut minable = std::collections::HashSet::new();
            for pot in [&pot_held, &pot_kept, &pot_absent] {
                store
                    .store_record(&pre406_row(pot, &p, 2500))
                    .await
                    .unwrap();
            }
            // the discovery pass's bare pointer, then the bytes
            let (beef, refund, _) =
                signed_refund_beef(&pot_held, &p, 2500, &[&keys[1], &keys[2]], 900_040);
            store
                .mark_spent(&pot_held, 0, &refund, false, None, None, None)
                .await
                .unwrap();
            store.store_beef(&refund, &beef).await.unwrap();
            minable.insert(refund.clone());
            // a door-written group for its live pointer: kept as it is
            let (beef_k, refund_k, _) =
                signed_refund_beef(&pot_kept, &p, 2500, &[&keys[0], &keys[1]], 900_040);
            store
                .mark_spent(
                    &pot_kept,
                    0,
                    &refund_k,
                    false,
                    Some(VerdictWrite::bare("refund")),
                    None,
                    None,
                )
                .await
                .unwrap();
            store.store_beef(&refund_k, &beef_k).await.unwrap();
            minable.insert(refund_k.clone());
            // bytes absent: confirmed bare
            let (_, refund_a, _) =
                signed_refund_beef(&pot_absent, &p, 2500, &[&keys[0], &keys[1]], 900_040);
            store
                .mark_spent(&pot_absent, 0, &refund_a, false, None, None, None)
                .await
                .unwrap();
            minable.insert(refund_a.clone());
            let fetcher = MockProofFetcher {
                minable,
                ..Default::default()
            };
            let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
            assert_eq!((s.scanned, s.confirmed, s.verdicts), (3, 3, 1), "{s:?}");
            let held = store.get_spent_status(&pot_held, 0).await.unwrap().unwrap();
            assert!(held.spent_confirmed);
            assert_eq!(
                group_of(&held),
                (Some("refund"), Some(refund.as_str()), Some("tower-b")),
                "the chase classified the bare pointer from the held bytes: {held:?}"
            );
            let kept = store.get_spent_status(&pot_kept, 0).await.unwrap().unwrap();
            assert_eq!(
                group_of(&kept),
                (Some("refund"), Some(refund_k.as_str()), None),
                "a group keyed to the live pointer is not rewritten (its signers stay the signers backfill's)"
            );
            let absent = store
                .get_spent_status(&pot_absent, 0)
                .await
                .unwrap()
                .unwrap();
            assert!(absent.spent_confirmed);
            assert_eq!(group_of(&absent), (None, None, None));

            // THE DISPLACEMENT ARM: a parked claim displaced by the mined refund, its verdict from the proven bytes.
            let pot_d = hex::encode([0x8bu8; 32]);
            store
                .store_record(&pre406_row(&pot_d, &p, 2500))
                .await
                .unwrap();
            pot_with_parked_claim(&store, &pot_d, "parkedClaim").await;
            let (_, actual, raw) =
                signed_refund_beef(&pot_d, &p, 2500, &[&keys[0], &keys[1]], 900_040);
            let fetcher = MockProofFetcher {
                minable: [actual.clone()].into_iter().collect(),
                spender_hints: [((pot_d.clone(), 0u32), actual.clone())]
                    .into_iter()
                    .collect(),
                binding_raw: [(actual.clone(), raw)].into_iter().collect(),
                real_bumps: [(actual.clone(), single_tx_bump(&actual, 901_000).to_hex())]
                    .into_iter()
                    .collect(),
                ..Default::default()
            };
            let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
            assert_eq!((s.displaced, s.verdicts), (1, 1), "{s:?}");
            let d = store.get_spent_status(&pot_d, 0).await.unwrap().unwrap();
            assert_eq!(d.spending_txid.as_deref(), Some(actual.as_str()));
            assert_eq!(
                group_of(&d),
                (Some("refund"), Some(actual.as_str()), Some("coop")),
                "the displaced-in spender's group, from the proven bytes in hand: {d:?}"
            );
        }

        /// The store's bytes of `spender`, as the readers read them: parsed, bound to its txid.
        async fn held_id(store: &MemoryPotStorage, spender: &str) -> Option<String> {
            let beef = store.get_beef(spender).await.unwrap()?;
            beef_limits::subject_from_beef(&beef, Some(spender), &beef_limits::STORED_BEEF_LIMITS)
                .ok()
                .map(|tx| tx.id())
        }

        /// OWED-1282 (f), THE DISCOVERY PASS keeps the raw it read to bind the spender: the pointer AND the bytes
        /// are stored, the bytes hash to the pointer, and the verdict group rides the pointer's write. A courier
        /// body that is not the named spender stores nothing (the pointer as before). RED on the base: no bytes.
        #[tokio::test]
        async fn owed1282_f1_the_discovery_pass_stores_the_spenders_bytes() {
            let store = MemoryPotStorage::new();
            let (keys, p) = real_key_params();
            let pot = hex::encode([0x91u8; 32]);
            let pot_lie = hex::encode([0x92u8; 32]);
            for pot in [&pot, &pot_lie] {
                store
                    .store_record(&pre406_row(pot, &p, 2500))
                    .await
                    .unwrap();
            }
            let (_, refund, raw) =
                signed_refund_beef(&pot, &p, 2500, &[&keys[0], &keys[1]], 900_040);
            let lie = "ab".repeat(32);
            let fetcher = MockProofFetcher {
                spender_hints: [
                    ((pot.clone(), 0u32), refund.clone()),
                    ((pot_lie.clone(), 0u32), lie.clone()),
                ]
                .into_iter()
                .collect(),
                binding_raw: [(refund.clone(), raw.clone()), (lie.clone(), raw)]
                    .into_iter()
                    .collect(),
                ..Default::default()
            };
            let s = discover_spends_for_outpoints(
                &store,
                &fetcher,
                &[(pot.clone(), 0), (pot_lie.clone(), 0)],
            )
            .await;
            assert_eq!(s.discovered, 2, "{s:?}");
            let row = store.get_spent_status(&pot, 0).await.unwrap().unwrap();
            assert_eq!(row.spending_txid.as_deref(), Some(refund.as_str()));
            assert_eq!(held_id(&store, &refund).await.as_ref(), Some(&refund));
            assert_eq!(
                group_of(&row),
                (Some("refund"), Some(refund.as_str()), Some("coop"))
            );
            assert!(store.get_beef(&lie).await.unwrap().is_none());
        }

        /// OWED-1282 (f), THE CONFIRMATION PASS: a spend it proves whose bytes the index lacks is fetched through
        /// the couriers' ladder, hash-checked and stored, and its verdict latched; and a row confirmed EARLIER and
        /// still without bytes (never a chase candidate again) gets the same step. A body that is not the pointer's
        /// transaction is not stored. The step is bounded a pass. RED on the base: no bytes for any.
        #[tokio::test]
        async fn owed1282_f2_the_confirmation_pass_stores_a_proven_spenders_bytes() {
            let store = MemoryPotStorage::new();
            let (keys, p) = real_key_params();
            let mut binding_raw = std::collections::HashMap::new();
            let mut refunds = Vec::new();
            // 0: confirmed by this pass; 1: confirmed earlier; 2: confirmed earlier, the courier lies
            for (n, byte) in [0x93u8, 0x94, 0x95].into_iter().enumerate() {
                let pot = hex::encode([byte; 32]);
                store
                    .store_record(&pre406_row(&pot, &p, 2500))
                    .await
                    .unwrap();
                let (_, refund, raw) =
                    signed_refund_beef(&pot, &p, 2500, &[&keys[0], &keys[1]], 900_040);
                store
                    .mark_spent(&pot, 0, &refund, n > 0, None, None, None)
                    .await
                    .unwrap();
                let served = if n == 2 {
                    SUBJECT_RAW_HEX.trim().to_string()
                } else {
                    raw
                };
                binding_raw.insert(refund.clone(), served);
                refunds.push((pot, refund));
            }
            let fetcher = MockProofFetcher {
                minable: [refunds[0].1.clone()].into_iter().collect(),
                binding_raw,
                real_bumps: [(
                    refunds[0].1.clone(),
                    single_tx_bump(&refunds[0].1, 901_000).to_hex(),
                )]
                .into_iter()
                .collect(),
                ..Default::default()
            };
            let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
            assert_eq!((s.scanned, s.confirmed), (1, 1), "{s:?}");
            for (pot, refund) in &refunds[..2] {
                assert_eq!(held_id(&store, refund).await.as_ref(), Some(refund));
                let row = store.get_spent_status(pot, 0).await.unwrap().unwrap();
                assert!(row.spent_confirmed);
                assert_eq!(
                    group_of(&row),
                    (Some("refund"), Some(refund.as_str()), Some("coop"))
                );
            }
            assert!(store.get_beef(&refunds[2].1).await.unwrap().is_none());
        }

        /// `n` decoded covenant pots, each spent by its refund and confirmed EARLIER, the index holding no bytes of
        /// any spender; the couriers serve every raw. Answers `(pot, refund)` and the fetcher.
        async fn confirmed_without_bytes(
            store: &MemoryPotStorage,
            first: u8,
            n: u8,
        ) -> (Vec<(String, String)>, MockProofFetcher) {
            let (keys, p) = real_key_params();
            let mut binding_raw = std::collections::HashMap::new();
            let mut refunds = Vec::new();
            for byte in first..first + n {
                let pot = hex::encode([byte; 32]);
                store
                    .store_record(&pre406_row(&pot, &p, 2500))
                    .await
                    .unwrap();
                let (_, refund, raw) =
                    signed_refund_beef(&pot, &p, 2500, &[&keys[0], &keys[1]], 900_040);
                store
                    .mark_spent(&pot, 0, &refund, true, None, None, None)
                    .await
                    .unwrap();
                binding_raw.insert(refund.clone(), raw);
                refunds.push((pot, refund));
            }
            let fetcher = MockProofFetcher {
                binding_raw,
                ..Default::default()
            };
            (refunds, fetcher)
        }

        /// OWED-1282-B (REVIEW-2's LOW-5), THE STEP'S BOUND with more candidates than it: six confirmed pots lack
        /// their spender's bytes and every raw is served; one pass stores exactly `SPENDER_BYTES_CAP_PER_TICK`, the
        /// next the rest. RED with the bound removed: six in the first pass.
        #[tokio::test]
        async fn owed1282_f3_the_bytes_step_stores_at_most_its_bound_a_pass() {
            let store = MemoryPotStorage::new();
            let (refunds, fetcher) = confirmed_without_bytes(&store, 0xa0, 6).await;
            async fn held(store: &MemoryPotStorage, refunds: &[(String, String)]) -> usize {
                let mut n = 0;
                for (_, refund) in refunds {
                    n += usize::from(held_id(store, refund).await.is_some());
                }
                n
            }
            let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
            assert_eq!(s.spender_bytes, SPENDER_BYTES_CAP_PER_TICK, "{s:?}");
            assert_eq!(held(&store, &refunds).await, SPENDER_BYTES_CAP_PER_TICK);
            let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
            assert_eq!(s.spender_bytes, 6 - SPENDER_BYTES_CAP_PER_TICK, "{s:?}");
            assert_eq!(held(&store, &refunds).await, 6);
        }

        /// OWED-1282-B (REVIEW-1's LOW-1), THE STEP TELLS THE POT'S SEATS when it writes no verdict. The bytes' own
        /// write marks nobody (a `pot_beefs` row under the spender's txid names no party of a pot), and a seat bound
        /// by its hop marker alone waits for a write of the pot's own row. Where the step latches a verdict that
        /// write is the latch; where it does not (the row's verdict is already current; the row is not decoded) it
        /// writes the spender's facts under the pointer (`store_spender_facts`, the door's spend hook's write): on
        /// D1 an UPDATE of `pot_records`, which `owed_dirty_pot_records_update` marks for the pot's seats (the app
        /// layer's `owed1282_k` runs that statement over the shipped triggers). RED at 75b16890: no write of the
        /// pot's row for either.
        #[tokio::test]
        async fn owed1282_f4_bytes_stored_without_a_verdict_still_write_the_pots_row() {
            let store = MemoryPotStorage::new();
            let (keys, p) = real_key_params();
            // 0: confirmed earlier, its verdict group already current; 1: confirmed by THIS pass, never decoded
            let pots = [hex::encode([0xb0u8; 32]), hex::encode([0xb1u8; 32])];
            store
                .store_record(&pre406_row(&pots[0], &p, 2500))
                .await
                .unwrap();
            store
                .store_record(&PotRecord {
                    txid: pots[1].clone(),
                    output_index: 0,
                    lock_kind: Some("covenant".into()),
                    ..Default::default()
                })
                .await
                .unwrap();
            let mut binding_raw = std::collections::HashMap::new();
            let mut refunds = Vec::new();
            for (n, pot) in pots.iter().enumerate() {
                let (_, refund, raw) =
                    signed_refund_beef(pot, &p, 2500, &[&keys[0], &keys[1]], 900_040);
                let verdict = (n == 0).then_some(VerdictWrite {
                    verdict: "refund",
                    settle_signers: Some("coop"),
                });
                store
                    .mark_spent(pot, 0, &refund, n == 0, verdict, None, None)
                    .await
                    .unwrap();
                binding_raw.insert(refund.clone(), (raw.len() / 2, raw));
                refunds.push(refund);
            }
            let sizes: Vec<u64> = refunds.iter().map(|r| binding_raw[r].0 as u64).collect();
            let fetcher = MockProofFetcher {
                minable: [refunds[1].clone()].into_iter().collect(),
                binding_raw: binding_raw
                    .into_iter()
                    .map(|(k, (_, raw))| (k, raw))
                    .collect(),
                real_bumps: [(
                    refunds[1].clone(),
                    single_tx_bump(&refunds[1], 901_000).to_hex(),
                )]
                .into_iter()
                .collect(),
                ..Default::default()
            };
            let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
            assert_eq!(
                (s.confirmed, s.spender_bytes, s.verdicts),
                (1, 2, 0),
                "{s:?}"
            );
            for (n, pot) in pots.iter().enumerate() {
                assert_eq!(
                    held_id(&store, &refunds[n]).await.as_ref(),
                    Some(&refunds[n])
                );
                let row = store.get_spent_status(pot, 0).await.unwrap().unwrap();
                assert_eq!(
                    (row.spender_facts_txid.as_deref(), row.spender_size_bytes),
                    (Some(refunds[n].as_str()), Some(sizes[n])),
                    "pot {n}: the pot's own row is written under the pointer"
                );
            }
            // a verdict the step latches is the pot's write: no second one
            let (latched, fetcher) = confirmed_without_bytes(&store, 0xc0, 1).await;
            let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
            assert_eq!((s.spender_bytes, s.verdicts), (1, 1), "{s:?}");
            let row = store
                .get_spent_status(&latched[0].0, 0)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.verdict.as_deref(), Some("refund"));
            assert_eq!(row.spender_facts_txid, None);
        }

        /// `pot:0` spent by a transaction of the unlisted form: (its txid, its raw hex).
        fn of_the_form(pot: &str) -> (String, String) {
            let mut tx = Transaction::new();
            let mut input = bsv_rs::transaction::TransactionInput::new(pot.to_string(), 0);
            input.unlocking_script =
                Some(bsv_rs::script::UnlockingScript::from_binary(&[]).unwrap());
            tx.inputs.push(input);
            tx.outputs.push(bsv_rs::transaction::TransactionOutput::new(
                0,
                bsv_rs::script::LockingScript::from_binary(
                    &overlay_engine::unlisted_form::UNLISTED_FORM_PREFIX,
                )
                .unwrap(),
            ));
            (tx.id(), tx.to_hex())
        }

        /// A courier's raw of the unlisted form is stored only with a verified path. THE DISCOVERY PASS holds none:
        /// the pointer is written and counted as before, no bytes are, and none are counted. THE CONFIRMATION PASS
        /// stores the one it proved now, its path kept, and not the one confirmed earlier whose path it does not hold.
        #[tokio::test]
        async fn form_w3_a_spender_of_the_unlisted_form_is_stored_only_with_its_path() {
            let store = MemoryPotStorage::new();
            let (_, p) = real_key_params();
            let pots = [0xd0u8, 0xd1, 0xd2].map(|byte| hex::encode([byte; 32]));
            let spenders = [0, 1, 2].map(|n| of_the_form(&pots[n]));
            for pot in &pots {
                store
                    .store_record(&pre406_row(pot, &p, 2500))
                    .await
                    .unwrap();
            }
            let binding_raw: std::collections::HashMap<_, _> = spenders.iter().cloned().collect();
            let found = MockProofFetcher {
                spender_hints: [((pots[0].clone(), 0u32), spenders[0].0.clone())]
                    .into_iter()
                    .collect(),
                binding_raw: binding_raw.clone(),
                ..Default::default()
            };
            let s = discover_spends_for_outpoints(&store, &found, &[(pots[0].clone(), 0)]).await;
            assert_eq!(
                (s.discovered, s.spender_bytes, s.faults),
                (1, 0, 0),
                "{s:?}"
            );
            let row = store.get_spent_status(&pots[0], 0).await.unwrap().unwrap();
            assert_eq!(row.spending_txid.as_deref(), Some(spenders[0].0.as_str()));
            assert!(store.get_beef(&spenders[0].0).await.unwrap().is_none());

            // 1: confirmed by this pass, its path in hand; 2: confirmed earlier, none in hand
            for n in [1usize, 2] {
                store
                    .mark_spent(&pots[n], 0, &spenders[n].0, n == 2, None, None, None)
                    .await
                    .unwrap();
            }
            let proven = MockProofFetcher {
                minable: [spenders[1].0.clone()].into_iter().collect(),
                binding_raw,
                real_bumps: [(
                    spenders[1].0.clone(),
                    single_tx_bump(&spenders[1].0, 901_000).to_hex(),
                )]
                .into_iter()
                .collect(),
                ..Default::default()
            };
            let s = complete_spend_confirmations(&store, &proven, 20, 0).await;
            assert_eq!((s.confirmed, s.spender_bytes), (1, 1), "{s:?}");
            let held = store.get_beef(&spenders[1].0).await.unwrap().unwrap();
            assert!(beef_limits::has_proof(&held, &spenders[1].0));
            assert!(store.get_beef(&spenders[2].0).await.unwrap().is_none());
        }

        /// CONFIRMED EARLIER, its bytes never stored: the bytes step asks the ladder for the path of a spender of the
        /// unlisted form. With none to be had nothing is written. The pass that finds one stores the bytes with it and
        /// writes the pot's row; the spender takes no place after, and once its payouts are measured from those bytes
        /// the pot is no candidate.
        #[tokio::test]
        async fn form_w3_b_a_spender_confirmed_earlier_is_stored_with_the_path_the_ladder_finds() {
            let store = MemoryPotStorage::new();
            let (_, p) = real_key_params();
            let pot = hex::encode([0xd4u8; 32]);
            let (spender, raw) = of_the_form(&pot);
            store
                .store_record(&pre406_row(&pot, &p, 2500))
                .await
                .unwrap();
            store
                .mark_spent(&pot, 0, &spender, true, None, None, None)
                .await
                .unwrap();
            let couriers = |mined: bool| MockProofFetcher {
                minable: mined.then(|| spender.clone()).into_iter().collect(),
                binding_raw: [(spender.clone(), raw.clone())].into_iter().collect(),
                real_bumps: [(spender.clone(), single_tx_bump(&spender, 901_000).to_hex())]
                    .into_iter()
                    .collect(),
                ..Default::default()
            };

            let s = complete_spend_confirmations(&store, &couriers(false), 20, 0).await;
            assert_eq!((s.spender_bytes, s.verdicts), (0, 0), "{s:?}");
            assert!(store.get_beef(&spender).await.unwrap().is_none());
            let row = store.get_spent_status(&pot, 0).await.unwrap().unwrap();
            assert_eq!(row.spender_facts_txid, None);

            let s = complete_spend_confirmations(&store, &couriers(true), 20, 0).await;
            assert_eq!(s.spender_bytes, 1, "stored on the pass that finds its path");
            let held = store.get_beef(&spender).await.unwrap().unwrap();
            let path = beef_limits::own_bump(&held, &spender).expect("stored with its path");
            assert_eq!(path.block_height, 901_000);
            let row = store.get_spent_status(&pot, 0).await.unwrap().unwrap();
            assert_eq!(row.spender_facts_txid.as_deref(), Some(spender.as_str()));

            let s = complete_spend_confirmations(&store, &couriers(true), 20, 0).await;
            assert_eq!(s.spender_bytes, 0, "asked for once");
            assert_eq!(backfill_spender_payouts(&store, 20).await.measured, 1);
            let left = store.find_spender_payouts_unlatched(20).await.unwrap();
            assert!(left.is_empty(), "{left:?}");
        }

        /// (c) THE BACKFILL'S SECOND CANDIDATE SET: the 27-shaped rows of READ-986 (spent, confirmed, a decoded
        /// covenant, no current verdict, the spender's BEEF held) are latched; a row whose spender bytes are ABSENT
        /// is not a candidate and never latched; an UNCONFIRMED pointer is not one either; a STALE group (keyed to
        /// a displaced pointer) is a candidate and is re-keyed to the live spender; a BARE pot and a row holding a
        /// current group are not candidates. Termination: the next pass finds no candidate. RED on main: the set
        /// does not exist (`find_spent_unclassified`), the 27-shaped row keeps `(None, None, None)`.
        #[tokio::test]
        async fn fix986_c_the_backfill_takes_confirmed_unclassified_covenant_rows_and_never_an_absent_or_unconfirmed_one(
        ) {
            let store = MemoryPotStorage::new();
            let (keys, p) = real_key_params();
            let mk = |b: u8| hex::encode([b; 32]);
            let (shaped, absent, unconfirmed, stale, bare, current) =
                (mk(0x91), mk(0x92), mk(0x93), mk(0x94), mk(0x95), mk(0x96));
            for pot in [&shaped, &absent, &unconfirmed, &stale, &current] {
                store
                    .store_record(&pre406_row(pot, &p, 2500))
                    .await
                    .unwrap();
            }
            let refund_of =
                |pot: &str| signed_refund_beef(pot, &p, 2500, &[&keys[0], &keys[1]], 900_040);
            // (i) the 27-shaped row: discovered bare, confirmed bare, the bytes held
            let (beef, r_shaped, _) = refund_of(&shaped);
            store
                .mark_spent(&shaped, 0, &r_shaped, true, None, Some(900_040), None)
                .await
                .unwrap();
            store.store_beef(&r_shaped, &beef).await.unwrap();
            // (ii) confirmed, no bytes
            let (_, r_absent, _) = refund_of(&absent);
            store
                .mark_spent(&absent, 0, &r_absent, true, None, Some(900_040), None)
                .await
                .unwrap();
            // (iii) unconfirmed, bytes held
            let (beef_u, r_unconf, _) = refund_of(&unconfirmed);
            store
                .mark_spent(&unconfirmed, 0, &r_unconf, false, None, None, None)
                .await
                .unwrap();
            store.store_beef(&r_unconf, &beef_u).await.unwrap();
            // (iv) a stale group: the door's `winner-a` keyed to a claim, then the chain's spender confirmed over it
            let (beef_s, r_stale, _) = refund_of(&stale);
            store
                .mark_spent(
                    &stale,
                    0,
                    "parkedClaim",
                    false,
                    Some(VerdictWrite::bare("winner-a")),
                    None,
                    None,
                )
                .await
                .unwrap();
            store
                .mark_spent(&stale, 0, &r_stale, true, None, Some(900_041), None)
                .await
                .unwrap();
            store.store_beef(&r_stale, &beef_s).await.unwrap();
            let s0 = store.get_spent_status(&stale, 0).await.unwrap().unwrap();
            assert_eq!(
                group_of(&s0),
                (Some("winner-a"), Some("parkedClaim"), None),
                "the premise: a group keyed to the displaced claim"
            );
            // (v) a bare 2-of-3 pot, spent, confirmed, bytes held: never a stored verdict
            let mut bare_lock = vec![0x52];
            for seed in [0x02u8, 0x03, 0x04] {
                bare_lock.push(33);
                bare_lock.extend_from_slice(&[seed; 33]);
            }
            bare_lock.push(0x53);
            bare_lock.push(0xae);
            store
                .store_record(&PotRecord {
                    txid: bare.clone(),
                    output_index: 0,
                    params_decoded: true,
                    lock_kind: Some("bare".into()),
                    pot_sats: Some(4000),
                    ..Default::default()
                })
                .await
                .unwrap();
            let (beef_b, r_bare, _) = refund_of(&bare);
            store
                .mark_spent(&bare, 0, &r_bare, true, None, Some(900_040), None)
                .await
                .unwrap();
            store.store_beef(&r_bare, &beef_b).await.unwrap();
            // (vi) a current group
            let (beef_c, r_cur, _) = refund_of(&current);
            store
                .mark_spent(
                    &current,
                    0,
                    &r_cur,
                    true,
                    Some(VerdictWrite::bare("refund")),
                    Some(900_040),
                    None,
                )
                .await
                .unwrap();
            store.store_beef(&r_cur, &beef_c).await.unwrap();

            let s = backfill_decoded_params(&store, 20).await;
            assert_eq!(
                (
                    s.scanned,
                    s.spent_unclassified,
                    s.spent_classified,
                    s.verdicts
                ),
                (0, 2, 2, 2),
                "the second set is the shaped row and the stale one: {s:?}"
            );
            let r = store.get_spent_status(&shaped, 0).await.unwrap().unwrap();
            assert_eq!(
                group_of(&r),
                (Some("refund"), Some(r_shaped.as_str()), Some("coop")),
                "the 27-shaped row is latched from its held bytes: {r:?}"
            );
            assert!(
                r.spent_confirmed && r.spent_height == Some(900_040),
                "nothing else touched"
            );
            let r = store.get_spent_status(&stale, 0).await.unwrap().unwrap();
            assert_eq!(
                group_of(&r),
                (Some("refund"), Some(r_stale.as_str()), Some("coop")),
                "the stale group is re-keyed to the live spender: {r:?}"
            );
            for (pot, why) in [
                (&absent, "no bytes held"),
                (&unconfirmed, "an unconfirmed pointer"),
            ] {
                let r = store.get_spent_status(pot, 0).await.unwrap().unwrap();
                assert_eq!(group_of(&r), (None, None, None), "{why}: never latched");
            }
            let r = store.get_spent_status(&bare, 0).await.unwrap().unwrap();
            assert_eq!(
                group_of(&r),
                (None, None, None),
                "a bare pot never carries a verdict"
            );
            let r = store.get_spent_status(&current, 0).await.unwrap().unwrap();
            assert_eq!(
                group_of(&r),
                (Some("refund"), Some(r_cur.as_str()), None),
                "a current group is not a candidate"
            );
            // TERMINATION: the latched rows leave the set; the absent and unconfirmed ones were never in it.
            let s2 = backfill_decoded_params(&store, 20).await;
            assert_eq!((s2.spent_unclassified, s2.verdicts), (0, 0), "{s2:?}");
            // THE PURE HALF the app layer's differential pin replays: the parse hash-bound to the spender, then the
            // one classifier; another txid's bytes or a foreign spender classify nothing.
            let rec = store.get_spent_status(&shaped, 0).await.unwrap().unwrap();
            let g =
                classify_stored_spend(&rec, &r_shaped, &beef).expect("the shipped bytes classify");
            assert_eq!(
                g.write_concluded(),
                VerdictWrite {
                    verdict: "refund",
                    settle_signers: Some("coop")
                }
            );
            assert_eq!(
                classify_stored_spend(&rec, &r_absent, &beef),
                None,
                "not the named spender's bytes"
            );
            assert_eq!(
                classify_stored_spend(&rec, &r_shaped, &beef_u),
                None,
                "another spend's bytes"
            );
        }
    }

    /// PORT-0811: the proof completion's stitch reads the stored subject
    /// alone. A stored pot BEEF whose subject spends 420 of one unproven
    /// parent's 4,000 one-byte outputs stitches its verified proof (the
    /// subject and its BUMP, nothing under it), and the result is what a
    /// linked read and its trim leave of an ancestry that links.
    #[test]
    fn p0811_l_the_stitch_reads_the_stored_subject_alone() {
        use bsv_rs::script::{LockingScript, Script, UnlockingScript};
        use bsv_rs::transaction::{Beef, Transaction, TransactionInput, TransactionOutput};
        let one = || LockingScript::from_script(Script::from_binary(&[0x51]).unwrap());
        let shaped = |outputs: u32, spent: u32| {
            let mut parent = Transaction::new();
            parent.inputs.push(TransactionInput {
                source_txid: Some("aa".repeat(32)),
                unlocking_script: Some(UnlockingScript::from_script(Script::new())),
                ..Default::default()
            });
            for _ in 0..outputs {
                parent.outputs.push(TransactionOutput::new(1, one()));
            }
            let parent_txid = parent.id();
            let mut child = Transaction::new();
            for vout in 0..spent {
                child.inputs.push(TransactionInput {
                    source_txid: Some(parent_txid.clone()),
                    source_output_index: vout,
                    unlocking_script: Some(UnlockingScript::from_script(Script::new())),
                    ..Default::default()
                });
            }
            child.outputs.push(TransactionOutput::new(1, one()));
            let mut beef = Beef::new();
            beef.merge_raw_tx(parent.to_binary(), None);
            beef.merge_raw_tx(child.to_binary(), None);
            (beef.to_binary(), child)
        };
        let (stored, child) = shaped(4_000, 420);
        let txid = child.id();
        let bump_hex = single_tx_bump(&txid, 900_000).to_hex();
        let compacted = stitch_and_trim_pot_beef(&txid, &stored, &bump_hex)
            .expect("a stored row that reads stitches its verified proof");
        let parsed = Beef::from_binary(&compacted).unwrap();
        assert_eq!(parsed.txs.len(), 1, "the subject alone, nothing under it");
        assert!(parsed.find_txid(&txid).is_some_and(|e| e.has_proof()));
        assert_eq!(
            Transaction::from_beef(&compacted, Some(&txid))
                .unwrap()
                .to_binary(),
            child.to_binary()
        );
        // An ancestry that links leaves the same bytes after the trim.
        let (small, small_child) = shaped(3, 3);
        let small_txid = small_child.id();
        let small_bump = single_tx_bump(&small_txid, 900_000);
        let mut linked = Transaction::from_beef(&small, Some(&small_txid)).unwrap();
        linked.merkle_path = Some(small_bump.clone());
        let mut trimmed = Beef::from_binary(&linked.to_beef(true).unwrap()).unwrap();
        trimmed.trim_known_proven();
        assert_eq!(
            stitch_and_trim_pot_beef(&small_txid, &small, &small_bump.to_hex()),
            Some(trimmed.to_binary())
        );
    }

    /// Lane COINBASE-100-C-FOLD-2: THE 64-BYTE RULE at the spend latches
    /// (CVE-2017-12842; bsv-rs 0.8.15, GHSA-jjhc-7hvh-c3hm). Where the
    /// spender's bytes are in hand, a transaction of exactly 64 bytes is
    /// never confirmed, re-anchored or displaced in as a confirmed spender on
    /// a path's word; at 65 bytes each road latches as before.
    mod cb100f2 {
        use super::*;
        use bsv_rs::script::{LockingScript, Script, UnlockingScript};
        use bsv_rs::transaction::{Beef, TransactionInput, TransactionOutput};
        use overlay_discovery::pot::storage::{MemoryPotStorage, PotStorage};

        /// One input spending `source:0` under an empty unlocking script, one
        /// output under a lock of `len - 60` bytes: `len` bytes.
        fn tx_of(source: &str, len: usize) -> Transaction {
            let mut tx = Transaction::new();
            let mut input = TransactionInput::new(source.to_string(), 0);
            input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
            tx.inputs.push(input);
            let mut lock = vec![0x61; len - 61];
            lock.push(0x51);
            tx.outputs.push(TransactionOutput::new(
                900,
                LockingScript::from_binary(&lock).unwrap(),
            ));
            assert_eq!(tx.to_binary().len(), len);
            tx
        }

        /// The spender's proofless stored BEEF (the bytes `ls_pot` keeps).
        fn stored_beef(tx: &Transaction) -> Vec<u8> {
            let mut beef = Beef::new();
            beef.merge_raw_tx(tx.to_binary(), None);
            beef.to_binary()
        }

        /// THE PUSH (`/arc-ingest`'s pot fan-out, the ladder's re-anchor):
        /// a verified path for a spender whose stored bytes are 64 bytes
        /// confirms no unconfirmed row it spends and re-anchors no confirmed
        /// one; the push lands nothing (`spender_ambiguous`). At 65 bytes the
        /// unconfirmed row is confirmed and the confirmed one re-anchored.
        #[tokio::test]
        async fn cb100f2_b_the_push_latches_nothing_for_a_64_byte_spender() {
            for len in [64usize, 65] {
                let store = MemoryPotStorage::new();
                let spender = tx_of(&"aa".repeat(32), len);
                let sid = spender.id();
                store
                    .store_record(&spent_unconfirmed("potA", &sid))
                    .await
                    .unwrap();
                store
                    .store_record(&spent_unconfirmed("potB", &sid))
                    .await
                    .unwrap();
                store
                    .mark_spent("potB", 0, &sid, true, None, Some(800_000), None)
                    .await
                    .unwrap();
                store
                    .store_beef(&sid, &stored_beef(&spender))
                    .await
                    .unwrap();
                let bump = single_tx_bump(&sid, HEIGHT).to_hex();
                let s = apply_pushed_proof_to_pot_stores(&store, &sid, &bump).await;
                let a = store.get_spent_status("potA", 0).await.unwrap().unwrap();
                let b = store.get_spent_status("potB", 0).await.unwrap().unwrap();
                if len == 64 {
                    assert!(s.spender_ambiguous, "{s:?}");
                    assert!(!s.landed_anything(), "{s:?}");
                    assert!(!a.spent_confirmed, "the unconfirmed row stays unconfirmed");
                    assert_eq!(a.spending_txid.as_deref(), Some(sid.as_str()));
                    assert_eq!(b.spent_height, Some(800_000), "no re-anchor");
                } else {
                    assert!(!s.spender_ambiguous, "{s:?}");
                    assert_eq!((s.spends_confirmed, s.spends_reanchored), (1, 1), "{s:?}");
                    assert!(a.spent_confirmed);
                    assert_eq!(b.spent_height, Some(u64::from(HEIGHT)));
                }
            }
        }

        /// THE CHASE (`complete_spend_confirmations`): a decoded covenant row
        /// carrying no verdict, its spender's bytes stored and a verified
        /// proof served: at 64 bytes the row stays unconfirmed, counted
        /// `ambiguous_refused`; at 65 it is confirmed.
        #[tokio::test]
        async fn cb100f2_d_the_chase_confirms_no_64_byte_spender_whose_bytes_it_holds() {
            let (_, p) = real_key_params();
            for len in [64usize, 65] {
                let store = MemoryPotStorage::new();
                let pot = "ab".repeat(32);
                store
                    .store_record(&pre406_row(&pot, &p, 2500))
                    .await
                    .unwrap();
                let spender = tx_of(&pot, len);
                let sid = spender.id();
                store
                    .mark_spent(&pot, 0, &sid, false, None, None, None)
                    .await
                    .unwrap();
                store
                    .store_beef(&sid, &stored_beef(&spender))
                    .await
                    .unwrap();
                let fetcher = MockProofFetcher {
                    minable: [sid.clone()].into_iter().collect(),
                    real_bumps: [(sid.clone(), single_tx_bump(&sid, HEIGHT).to_hex())]
                        .into_iter()
                        .collect(),
                    ..Default::default()
                };
                let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
                let r = store.get_spent_status(&pot, 0).await.unwrap().unwrap();
                if len == 64 {
                    assert_eq!((s.confirmed, s.ambiguous_refused), (0, 1), "{s:?}");
                    assert!(!r.spent_confirmed);
                } else {
                    assert_eq!((s.confirmed, s.ambiguous_refused), (1, 0), "{s:?}");
                    assert!(r.spent_confirmed);
                }
            }
        }

        /// THE DISPLACEMENT (the chase's reconcile): a hinted spender whose
        /// binding raw is 64 bytes is never displaced in as a confirmed
        /// spender (no proof is asked); at 65 bytes it is, as before.
        #[tokio::test]
        async fn cb100f2_e_no_64_byte_spender_is_displaced_in_confirmed() {
            for len in [64usize, 65] {
                let store = MemoryPotStorage::new();
                let pot = "ac".repeat(32);
                pot_with_parked_claim(&store, &pot, "refundA").await;
                let actual = tx_of(&pot, len);
                let aid = actual.id();
                let fetcher = MockProofFetcher {
                    minable: [aid.clone()].into_iter().collect(),
                    spender_hints: [((pot.clone(), 0u32), aid.clone())].into_iter().collect(),
                    binding_raw: [(aid.clone(), actual.to_hex())].into_iter().collect(),
                    real_bumps: [(aid.clone(), single_tx_bump(&aid, HEIGHT).to_hex())]
                        .into_iter()
                        .collect(),
                    ..Default::default()
                };
                let s = complete_spend_confirmations(&store, &fetcher, 20, 0).await;
                let r = store.get_spent_status(&pot, 0).await.unwrap().unwrap();
                if len == 64 {
                    assert_eq!((s.displaced, s.ambiguous_refused), (0, 1), "{s:?}");
                    assert_eq!(r.spending_txid.as_deref(), Some("refundA"));
                    assert!(!r.spent_confirmed);
                } else {
                    assert_eq!((s.displaced, s.ambiguous_refused), (1, 0), "{s:?}");
                    assert_eq!(r.spending_txid.as_deref(), Some(aid.as_str()));
                    assert!(r.spent_confirmed);
                }
            }
        }
    }
}
