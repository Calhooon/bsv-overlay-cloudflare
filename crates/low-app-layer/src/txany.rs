//! `GET /tx-any/:txid` — tx-level presence / confirmation / raw bytes for
//! ARBITRARY txids, honoring the READ HIERARCHY (owner doctrine, bsv-low
//! #229, 2026-07-22):
//!
//!   1. **Index-native leg (system of record for BYTES, not for network
//!      presence).** Every tx LOW ever broadcast is admitted to the overlay
//!      and its BEEF is stored durably (`pot_beefs` / `transactions`). If the
//!      stored BEEF carries a chaintracks-verified BUMP (stitched by the
//!      completion pass / arc-ingest merkle push), the tx is PROVEN mined —
//!      presence, raw bytes, confirmation, and height all answer from the
//!      index, zero external reads. A stored BEEF WITHOUT a BUMP proves only
//!      that we HOLD the bytes (bsv-low #247): the broadcast gate has had
//!      holes (#267/#268) and the sibling admission modes
//!      (historical-tx / GASP sync / peer crawl) are ungated by design, so
//!      the PRESENCE question falls through to the external leg alongside
//!      the confirmation question — the raw is still served either way.
//!   2. **First-party presence for OUR subjects only.** Held bytes or a
//!      local submit record permit Arcade GET /tx. Its fresh SEEN is a hint;
//!      MINED/IMMUTABLE need a subject- and height-bound canonical proof.
//!   3. **Foreign subjects go to couriers.** A mined foreign transaction
//!      needs a merkle proof checked against our headers. An unmined one
//!      is hearsay: tier=hint, hintSource and observedAtMs, present:null.
//!      Hash-verified raw may accompany either; raw never establishes mining.
//!      WoC's node is one capable mempool source; BananaBlocks is the
//!      convention's unprobed second candidate. Bitails is pruned; Arcade
//!      only knows submitted bytes. One capable source means UNKNOWN,
//!      counted, with no request-time Absent memo. Faults are always unknown.
//!
//! Wire body: `{"txid","present","confirmed","height","rawHex","source"}`
//! where `source` is `"index"` / `"index+external"` / `"external"` / `"memo"` (bsv-low #451: the durable
//! verdict memo — a corroborated absence or refusal, a retired row, a proven input conflict) / `null`
//! (unknown). All-null fields = nothing could be established.

use serde_json::json;

/// A tx that is unquestionably mined (mainnet, height 958886 — the same
/// route-sanity anchor the client used: bsv-low `homeCards.ts
/// KNOWN_MINED_TXID`). If Bitails 404s THIS txid, its tx route is
/// broken/moved and its 404s prove nothing.
pub const KNOWN_MINED_TXID: &str =
    "f358a4dd67c9d7b3a295d05d7a23abc0b85ba1f95c8afa756f1f466419be5e1c";

/// Hard TTL for the in-isolate `/tx-any` cache, milliseconds (same figure as
/// `/spent-any` — bounds upstream pressure; isolate recycling empties it).
pub const TX_ANY_CACHE_TTL_MS: f64 = 15_000.0;

/// bsv-low #451 slice B (2026-09-17): an `unconfirmable` verdict (an input spent by a DIFFERENT confirmed tx —
/// chain truth short of a reorg) lives in the in-isolate cache this long. The seeded home of a lived-in identity asks
/// the same dead stories on every boot, and each ask was a WoC read, a Bitails read and up to three courier ladders
/// (1.3–2.0 s per ask, measured on the beta budget hand). The ISOLATE cache, never the edge: the 2026-09-10 gate's
/// HIGH-1/2 rule (a courier's word never outlives the isolate) stands.
pub const TX_ANY_UNCONFIRMABLE_TTL_MS: f64 = 10.0 * 60_000.0;

/// PURE: how long one `/tx-any` answer lives in the isolate cache.
pub fn tx_any_cache_ttl_ms(answer: &TxAnyAnswer) -> f64 {
    if answer.unconfirmable {
        TX_ANY_UNCONFIRMABLE_TTL_MS
    } else {
        TX_ANY_CACHE_TTL_MS
    }
}

/// Arcade is the first external source for subjects without a verified bump,
/// only where the overlay holds bytes or a submit record names the subject. Fresh SEEN_ON_NETWORK,
/// SEEN_MULTIPLE_NODES are presence hints. Orphan and pre-network
/// words do not count. A hint expires after ARCADE_WORD_FRESH_MS so a wedged
/// broadcaster cannot hold the question forever. MINED and IMMUTABLE carry
/// a merkle path and height that the caller must verify against our headers
/// before serving confirmation. Unknown words defer to capable couriers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArcadeWord {
    /// The network holds it unmined, said within the freshness window.
    SeenFresh,
    /// Mined, per Arcade: the bump hex and the height, to be VERIFIED by the caller.
    Mined { bump_hex: String, height: u64 },
    /// No usable word: ask the couriers.
    Unknown,
}

/// How old Arcade's status stamp may be for its live word to stand alone (the push-backstop reasoning:
/// `PUSH_BACKSTOP_MIN_AGE_SECS` on the overlay — after this long the push has had its chance).
pub const ARCADE_WORD_FRESH_MS: i64 = 30 * 60 * 1_000;

/// First-party unmined presence hints. No status here writes a chain word.
/// RECEIVED/STORED/ANNOUNCED/REQUESTED/SENT and ACCEPTED_BY_NETWORK are
/// pre-SEEN ranks, never network presence (the 2026-09-17 HIGH-1 allow-list).
pub const ARCADE_SEEN_STATUSES: &[&str] = &["SEEN_ON_NETWORK", "SEEN_MULTIPLE_NODES"];

/// PURE: the three-way read of one Arcade body at `now_ms`.
pub fn parse_arcade_word(status: u16, body: &str, now_ms: i64) -> ArcadeWord {
    if !(200..300).contains(&status) {
        return ArcadeWord::Unknown;
    }
    let Ok(v) = serde_json::from_str::<serde_json::Value>(body) else {
        return ArcadeWord::Unknown;
    };
    let tx_status = v
        .get("txStatus")
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .trim()
        .to_ascii_uppercase();
    if tx_status == "MINED" || tx_status == "IMMUTABLE" {
        let path = v
            .get("merklePath")
            .and_then(|m| m.as_str())
            .map(str::trim)
            .filter(|m| !m.is_empty() && m.bytes().all(|b| b.is_ascii_hexdigit()));
        let height = v
            .get("blockHeight")
            .and_then(|h| h.as_u64())
            .filter(|h| *h > 0);
        return match (path, height) {
            (Some(p), Some(h)) => ArcadeWord::Mined {
                bump_hex: p.to_ascii_lowercase(),
                height: h,
            },
            _ => ArcadeWord::Unknown,
        };
    }
    if !ARCADE_SEEN_STATUSES.contains(&tx_status.as_str()) {
        return ArcadeWord::Unknown;
    }
    let fresh = v
        .get("timestamp")
        .and_then(|t| t.as_str())
        .and_then(rfc3339_utc_ms)
        .map(|ts| now_ms - ts < ARCADE_WORD_FRESH_MS && ts <= now_ms + 60_000)
        .unwrap_or(false);
    if fresh {
        ArcadeWord::SeenFresh
    } else {
        ArcadeWord::Unknown
    }
}

/// PURE: Arcade's word for a txid the index HOLDS, under the 64-byte rule
/// (`overlay_engine::beef_limits::is_ambiguous_merkle_leaf`, CVE-2017-12842):
/// a transaction whose held raw is exactly 64 bytes is never served
/// `confirmed` on the word of a merkle path, so Arcade's MINED word for it is
/// read as what it says without the path, Arcade holds it: presence
/// ([`ArcadeWord::SeenFresh`], `confirmed: false`), the hint tier. Every
/// other word, and every other length, passes as it is.
pub fn held_arcade_word(word: ArcadeWord, held_raw_hex: Option<&str>) -> ArcadeWord {
    match word {
        ArcadeWord::Mined { .. }
            if held_raw_hex
                .is_some_and(overlay_engine::beef_limits::hex_is_ambiguous_merkle_leaf) =>
        {
            ArcadeWord::SeenFresh
        }
        other => other,
    }
}

/// Bind the hint to the asked subject before using its word.
pub fn parse_arcade_subject_word(status: u16, body: &[u8], txid: &str, now_ms: i64) -> ArcadeWord {
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(body) else {
        return ArcadeWord::Unknown;
    };
    if !v
        .get("txid")
        .and_then(|v| v.as_str())
        .is_some_and(|id| id.eq_ignore_ascii_case(txid))
    {
        return ArcadeWord::Unknown;
    }
    std::str::from_utf8(body)
        .ok()
        .map(|body| parse_arcade_word(status, body, now_ms))
        .unwrap_or(ArcadeWord::Unknown)
}

/// A mined claim becomes evidence only for this subject, this height and
/// the canonical header root. The BUMP's own height must agree as well.
pub fn mined_proof_matches(txid: &str, bump_hex: &str, height: u64, canonical: &str) -> bool {
    overlay_engine::beef_limits::merkle_path_from_hex(
        bump_hex,
        overlay_engine::beef_limits::COURIER_PROOF_MAX_BYTES,
    )
    .ok()
    .filter(|mp| {
        u64::from(mp.block_height) == height
            && mp.path.first().is_some_and(|leaves| {
                leaves.iter().any(|leaf| {
                    leaf.txid
                        && leaf
                            .hash
                            .as_deref()
                            .is_some_and(|id| id.eq_ignore_ascii_case(txid))
                })
            })
    })
    .and_then(|mp| mp.compute_root(Some(txid)).ok())
    .is_some_and(|root| root.eq_ignore_ascii_case(canonical))
}

/// LOCK-0814: a TSC proof's `index` lies outside the tree its `levels` nodes
/// span (`index >> levels != 0`; a shift of 64 or more leaves every `u64`
/// inside). The overlay's `proof_fetcher::tsc_index_outside_tree` and
/// `tracker_host::tsc_proof` read the same rule.
pub fn tsc_index_outside_tree(index: u64, levels: usize) -> bool {
    u32::try_from(levels)
        .ok()
        .and_then(|levels| index.checked_shr(levels))
        .is_some_and(|rest| rest != 0)
}

/// WoC's documented TSC courier shape, converted to a BUMP before binding.
pub fn courier_tsc_bump(body: &[u8], height: u64) -> Option<String> {
    use bsv_rs::transaction::{MerklePath, MerklePathLeaf};
    if body.len() > overlay_engine::beef_limits::COURIER_PROOF_MAX_BYTES {
        return None;
    }
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    let v = if v.is_array() { v.get(0)? } else { &v };
    let txid = v.get("txOrId")?.as_str()?;
    if txid.len() != 64 || hex::decode(txid).is_err() {
        return None;
    }
    let mut offset = v.get("index")?.as_u64()?;
    let nodes = v.get("nodes")?.as_array()?;
    // LOCK-0814: an index outside the tree the nodes span is no proof of this
    // txid (bsv-rs 0.8.14's BUMP reader refuses the path it builds): refused
    // before a path is built, on either bsv-rs.
    if tsc_index_outside_tree(offset, nodes.len()) {
        return None;
    }
    let mut path = Vec::new();
    for (level, node) in nodes.iter().enumerate() {
        let mut leaves = Vec::new();
        if level == 0 {
            leaves.push(MerklePathLeaf::new_txid(offset, txid.to_string()));
        }
        let sibling = offset ^ 1;
        let node = node.as_str()?;
        if node != "*" && (node.len() != 64 || hex::decode(node).is_err()) {
            return None;
        }
        leaves.push(if node == "*" {
            MerklePathLeaf::new_duplicate(sibling)
        } else {
            MerklePathLeaf::new(sibling, node.to_string())
        });
        leaves.sort_by_key(|leaf| leaf.offset);
        path.push(leaves);
        offset /= 2;
    }
    MerklePath::new(u32::try_from(height).ok()?, path)
        .ok()
        .map(|mp| mp.to_hex())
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

/// bsv-low #451 slice C (iii) (2026-09-18): one memoised UNCONFIRMABLE verdict (`tx_any_verdicts`, overlay
/// migration 151) — the input a different confirmed tx spent, and that spender.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerdictMemo {
    pub txid: String,
    pub verdict_at_ms: i64,
    /// `<txid>:<vout>` of the input the conflicting spend consumed (empty for an absence verdict).
    pub input_outpoint: String,
    /// The confirmed spender of that input (empty for an absence verdict).
    pub spender_txid: String,
    /// bsv-low #451 slice C (iv), migration 152: what kind of negative this is.
    pub kind: VerdictKind,
    /// The evidence, as words (the janitor's retire reason; the input and its spender).
    pub evidence: String,
}

/// The kinds of negative a memo can hold. `Unconfirmable` = an input a DIFFERENT confirmed tx spent (the subject can
/// never confirm); `Absent` = legacy request-time absence (unsafe generations retired on read); `Refused` = Arcade's terminal refusal corroborated by both indexers' absence. Every kind answers
/// `present: false`; only `Unconfirmable` sets the client's `unconfirmable` flag (the refund rebroadcast retirement
/// reads it, and only an input conflict earns it).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerdictKind {
    Unconfirmable,
    /// Legacy request-time absence; no new request-time writer. A young tx can
    /// double-404 for seconds, so this kind lives only `VERDICT_MEMO_MAX_AGE_MS` (the second gate's MEDIUM-3a).
    Absent,
    /// Arcade's terminal refusal corroborated by both indexers' absence — the eviction's or the retire pass's word.
    Refused,
    /// The overlay's dead-letter pass retired the row after 48 h of corroborated network absence (the second gate's
    /// HIGH-2): terminal while the row stays retired — a proof landing clears the latch AND deletes the memo.
    Retired,
}

impl VerdictKind {
    pub fn as_str(self) -> &'static str {
        match self {
            VerdictKind::Unconfirmable => "unconfirmable",
            VerdictKind::Absent => "absent",
            VerdictKind::Refused => "refused",
            VerdictKind::Retired => "retired",
        }
    }
    /// A row written before migration 152 carries no kind: it was an unconfirmable verdict (the only kind then).
    pub fn parse(s: Option<&str>) -> Option<VerdictKind> {
        match s.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
            None | Some("") | Some("unconfirmable") => Some(VerdictKind::Unconfirmable),
            Some("absent") => Some(VerdictKind::Absent),
            Some("refused") => Some(VerdictKind::Refused),
            Some("retired") => Some(VerdictKind::Retired),
            _ => None,
        }
    }
    /// Terminal kinds answer at any age; an `Absent` inside its window.
    pub fn terminal(self) -> bool {
        !matches!(self, VerdictKind::Absent)
    }
}

/// PURE: the `/tx-any` answer a fresh memo yields for a row whose index bytes are `index_raw` (served beside the
/// negative when held): every kind is a corroborated `present: false`; only an input conflict is `unconfirmable`.
pub fn answer_from_verdict_memo(memo: &VerdictMemo, index_raw: Option<String>) -> TxAnyAnswer {
    let mut a = decide_tx_any(
        index_raw,
        None,
        Some(&TxObservation::Absent),
        AbsenceCorroboration::CorroboratedAbsent,
    );
    a.unconfirmable = memo.kind == VerdictKind::Unconfirmable;
    a.terminal = memo.kind.terminal();
    a.source = Some("memo");
    a
}

/// How old a request-time ABSENCE memo may be to answer without the couriers: five minutes (the second gate's
/// MEDIUM-3a: a tx the client just broadcast through its direct-ARC fallback can double-404 for seconds; an
/// absence can end), so it is re-asked, and for an index-unknown row the request-time break-glass re-asks once per
/// window per txid at most. The janitor's 48-hour absence is the `Retired` kind, terminal while the row is retired. An `Unconfirmable` or `Refused` memo is TERMINAL and answers at any age (slice C (iv),
/// measured 2026-09-18 03:47Z: when the hour lapsed and the request path no longer re-derived the verdict, every
/// dead story turned into a recurring `null` — 109 client reads on the felt, 44 `/utxo-status` in one second):
/// an input a different CONFIRMED tx spent, or Arcade's terminal word corroborated by both indexers' absence, is
/// chain truth short of a reorg deeper than that spender, a headline event; the reorg sweep is where such a memo
/// would be revisited, never the request path.
pub const VERDICT_MEMO_MAX_AGE_MS: i64 = 5 * 60_000;

/// PURE: does a memo answer for `txid` at `now_ms`? A terminal kind at any age (never from the future); an absence
/// inside `max_age_ms`.
pub fn verdict_memo_answers(memo: &VerdictMemo, txid: &str, now_ms: i64, max_age_ms: i64) -> bool {
    let age = now_ms - memo.verdict_at_ms;
    // Retire the old request-time false absence immediately after an upgrade.
    if memo.kind == VerdictKind::Absent
        && (memo.evidence.contains("woc 404 + bitails 404")
            || memo.evidence.contains("arcade 404 + woc 404"))
    {
        return false;
    }
    if memo.txid != txid.to_ascii_lowercase() || age < 0 {
        return false;
    }
    if memo.kind.terminal() {
        true
    } else {
        age < max_age_ms
    }
}

/// bsv-low #626 (the observability bar, issue 2): the tx-any memos this worker reads or writes, counted on the
/// overlay's durable counters as `applayer_txany_memo_<op>_<kind>_total`. The durable verdict memo's kinds
/// (`tx_any_verdicts.kind`) are HIT here only: the overlay writes them (its retire pass and its eviction, counted
/// there as `txany_memo_write_<kind>_total`). `anchor` is the Arcade anchor probe's thirty-second route memo,
/// `isolate_unconfirmable` the ten-minute isolate cache of an unconfirmable answer; both are written here.
pub const MEMO_HIT_KINDS: [&str; 6] = [
    "absent",
    "unconfirmable",
    "refused",
    "retired",
    "anchor",
    "isolate_unconfirmable",
];
/// The kinds this worker writes (see [`MEMO_HIT_KINDS`]).
pub const MEMO_WRITE_KINDS: [&str; 2] = ["anchor", "isolate_unconfirmable"];

/// PURE: the durable name of one memo write or hit.
pub fn memo_counter(op: &str, kind: &str) -> String {
    format!("applayer_txany_memo_{op}_{kind}_total")
}

/// Every memo name this worker can write (the overlay seeds each at 0).
pub fn memo_counter_names() -> Vec<String> {
    let hits = MEMO_HIT_KINDS.iter().map(|k| memo_counter("hit", k));
    let writes = MEMO_WRITE_KINDS.iter().map(|k| memo_counter("write", k));
    writes.chain(hits).collect()
}

/// The memo read for one txid, column order = the row's fields.
pub const VERDICT_MEMO_READ_SQL: &str =
    "SELECT txid, verdictAtMs, inputOutpoint, spenderTxid, kind, evidence FROM tx_any_verdicts WHERE txid = ?";
/// The memo read for `n` txids (`IN (?, …)`), the same columns — the batched `/tx-any` and `/spent-any` legs.
pub fn verdict_memo_read_many_sql(n: usize) -> String {
    let marks = std::iter::repeat_n("?", n).collect::<Vec<_>>().join(", ");
    format!("SELECT txid, verdictAtMs, inputOutpoint, spenderTxid, kind, evidence FROM tx_any_verdicts WHERE txid IN ({marks})")
}
/// bsv-low #451 slice C (v): the `/spent-any` reason for an outpoint of a tx with a terminal negative verdict — the
/// tx never confirmed, so its outputs are moot; no courier is asked. `known:false` keeps the honest unknown for every
/// consumer (a landing proof never rests on it), the reason says why.
pub const SPENT_ANY_REASON_TX_ABSENT: &str = "tx-absent";
/// The memo upsert (the same statement the overlay's dead-letter pass runs, by value).
pub const VERDICT_MEMO_UPSERT_SQL: &str = "INSERT INTO tx_any_verdicts (txid, verdictAtMs, inputOutpoint, spenderTxid, kind, evidence) VALUES (?, ?, ?, ?, ?, ?) \
     ON CONFLICT(txid) DO UPDATE SET verdictAtMs = excluded.verdictAtMs, inputOutpoint = excluded.inputOutpoint, spenderTxid = excluded.spenderTxid, kind = excluded.kind, evidence = excluded.evidence";

/// The external (WoC) observation of a txid, already shape-validated by the
/// route glue. `Present.raw_hex` is `Some` ONLY when the fetched raw bytes
/// HASHED to the txid (the route verifies before constructing this).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxObservation {
    /// WoC 200 on `/tx/hash/{txid}`: `confirmed` = `confirmations >= 1`;
    /// `raw_hex` = the hash-VERIFIED raw (None when the raw fetch failed or
    /// the bytes didn't hash to the txid).
    Present {
        confirmed: bool,
        raw_hex: Option<String>,
    },
    /// Our broadcaster's hint. Presence does not require a courier to hold bytes.
    /// Confirmation is set only after proof verification against our headers.
    FirstPartyPresent {
        confirmed: bool,
        raw_hex: Option<String>,
    },
    /// Foreign unmined presence is hearsay with provenance, never a served fact.
    CourierHint {
        raw_hex: Option<String>,
        source: &'static str,
        observed_at_ms: i64,
    },
    /// WoC definitive 404 — "this txid is not in my index".
    Absent,
    /// Transport / 5xx / rate-limit / malformed body.
    Fault,
}

/// A capable second source corroborates an ABSENT claim (negatives are never one
/// provider's word — the #212/#213/#214 lesson).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbsenceCorroboration {
    /// Two sources established capable of seeing this unmined subject.
    /// No request-time writer currently has such evidence.
    CorroboratedAbsent,
    /// Anything else — fault, 200 (contradiction), rotten route.
    Unknown,
}

/// The assembled `/tx-any` answer, pre-JSON.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TxAnyAnswer {
    /// `Some(true)` = provably NETWORK-present (index BEEF with a verified
    /// BUMP, or an external indexer's hash-verified positive);
    /// `Some(false)` = provably absent (corroborated double-404);
    /// `None` = unknown.
    ///
    /// bsv-low #247: own-store bytes WITHOUT a BUMP no longer assert
    /// presence on their own. Admission is broadcast-gated on the money
    /// path, but (a) the gate had holes (#267 degraded-Arcade false-SEEN,
    /// #268 fake-bump efs==0 — both since closed) and (b) the sibling
    /// admission modes (historical-tx / GASP / peer-crawl) are ungated by
    /// design — so "we hold the bytes" is NOT "the network saw it", and the
    /// client treats `present` as network truth (a zombie orphan JOIN served
    /// present:true kept its bounded rebroadcasts alive forever).
    pub present: Option<bool>,
    /// `Some(true)` = mined by a canonical-header-checked proof;
    /// `Some(false)` = our first-party presence without a mined proof;
    /// `None` = unknown (including foreign unmined courier hints).
    pub confirmed: Option<bool>,
    /// The mined block height per a chaintracks-VERIFIED bump: the stored
    /// BEEF's (index leg), or — bsv-low #451 slice B — Arcade's MINED claim
    /// whose path computed, from this txid, the root chaintracks holds at
    /// that height (`routes::arcade_confirmation_look`). The courier leg
    /// never claims a height (a `confirmations` count is a claim, not a proof).
    pub height: Option<u64>,
    /// The raw tx bytes as lowercase hex — index-extracted or externally
    /// hash-verified. Never an unverified byte. Still served when the
    /// network verdict is absent/unknown (they are the caller's own admitted
    /// bytes — e.g. for a rebroadcast).
    pub raw_hex: Option<String>,
    /// Which leg answered: `"index"` / `"index+external"` / `"external"`.
    pub source: Option<&'static str>,
    /// bsv-low #247: `true` = PROVABLY UNCONFIRMABLE — an input of this tx
    /// is spent by a DIFFERENT, CONFIRMED tx, so this tx can never land.
    /// A terminal skip signal the client may consume to stop bounded
    /// rebroadcasts. Only ever set alongside `present: Some(false)` (the
    /// route probes inputs only for a corroborated-absent index-held tx);
    /// `false` means "not proven unconfirmable", never "confirmable".
    pub unconfirmable: bool,
    /// #639: a definitive verdict, never a short lived request-time absence.
    pub terminal: bool,
    /// bsv-low 2026-09-21 (the era belt on "tables that didn't start"): the courier's CLAIMED mined height (WoC's
    /// `blockheight` on the external leg, `parse_woc_blockheight`), NEVER verified against chaintracks and never a
    /// substitute for `height` (the proven one, index/Arcade). Served for DISPLAY-TIER readers that must date a tx
    /// the index no longer holds (a closed table advert judged against the written-off era); a money reader that
    /// keys on this field is a defect. `None` when no courier answered, the tx is unconfirmed, or the leg was not the
    /// couriers'.
    pub claimed_height: Option<u64>,
    pub hint_source: Option<&'static str>,
    pub observed_at_ms: Option<i64>,
}

/// bsv-low #692 (RC-L34-OWED-COURIER-RETIRE): is this `/tx-any` answer a CHAINTRACKS-CHECKED mined word?
/// `confirmed == Some(true)` AND a proven `height` — the index BUMP's (`decide_tx_any`'s index leg), or the
/// external leg's `/proof/tsc` bound through [`mined_proof_matches`] against the canonical root chaintracks holds
/// at that height (`routes::tx_any_external_leg`). It is NEVER a courier's bare `claimed_height` (that never sets
/// `confirmed`/`height`), never a first-party SEEN (`confirmed == Some(false)`), never the honest unknown
/// (`confirmed == None`). The owed recompute reads it to let a swept payout's mined-confirmation fall back to the
/// proof when the spent-any ladder's only confirming courier (WoC `/0/spent`) faults; absence stays "could not
/// look" (this answers `false`, never a fabricated confirmation).
pub fn proof_mined_word(answer: &TxAnyAnswer) -> bool {
    answer.confirmed == Some(true) && answer.height.is_some()
}

/// The pure `/tx-any` decision table (unit-tested; the route feeds it real
/// observations). `index_raw_hex` is the raw extracted from a STORED BEEF
/// (already txid-bound by `extract_raw_tx_hex`); `index_height` is the BUMP
/// height when the completion pass has stitched one.
pub fn decide_tx_any(
    index_raw_hex: Option<String>,
    index_height: Option<u64>,
    external: Option<&TxObservation>,
    absence: AbsenceCorroboration,
) -> TxAnyAnswer {
    if let Some(raw) = index_raw_hex {
        // Index-native ONLY with a verified BUMP: a chaintracks-verified
        // merkle path is the strongest network truth there is.
        if let Some(h) = index_height {
            return TxAnyAnswer {
                present: Some(true),
                confirmed: Some(true),
                height: Some(h),
                raw_hex: Some(raw),
                source: Some("index"),
                unconfirmable: false,
                terminal: false,
                claimed_height: None,
                hint_source: None,
                observed_at_ms: None,
            };
        }
        // Stored bytes WITHOUT a BUMP (#247): the store proves we HOLD the
        // bytes, not that the network ever saw them (see the `present` doc
        // — gate holes + deliberately ungated sibling admission modes), so
        // the PRESENCE question falls through to the external leg:
        //  - an external positive corroborates network presence
        //    (mempool `confirmed:false` or mined `confirmed:true`);
        //  - a CORROBORATED double-404 is an honest network-absent — the
        //    raw is still served (the caller's own bytes, rebroadcastable);
        //  - anything else is the honest unknown (`present: null`), raw
        //    still served. Fail-safe either way: the client's
        //    positive-anywhere-outranks-negatives read stays intact.
        return match external {
            Some(
                TxObservation::Present { confirmed, .. }
                | TxObservation::FirstPartyPresent { confirmed, .. },
            ) => TxAnyAnswer {
                present: Some(true),
                confirmed: Some(*confirmed),
                height: None,
                raw_hex: Some(raw),
                source: Some("index+external"),
                unconfirmable: false,
                terminal: false,
                claimed_height: None,
                hint_source: None,
                observed_at_ms: None,
            },
            Some(TxObservation::Absent) if absence == AbsenceCorroboration::CorroboratedAbsent => {
                TxAnyAnswer {
                    present: Some(false),
                    confirmed: None,
                    height: None,
                    raw_hex: Some(raw),
                    source: Some("index+external"),
                    unconfirmable: false,
                    terminal: false,
                    claimed_height: None,
                    hint_source: None,
                    observed_at_ms: None,
                }
            }
            _ => TxAnyAnswer {
                present: None,
                confirmed: None,
                height: None,
                raw_hex: Some(raw),
                source: Some("index"),
                unconfirmable: false,
                terminal: false,
                claimed_height: None,
                hint_source: None,
                observed_at_ms: None,
            },
        };
    }
    // Break-glass external leg (legacy / foreign txids only).
    match external {
        Some(TxObservation::CourierHint {
            raw_hex,
            source,
            observed_at_ms,
        }) => TxAnyAnswer {
            raw_hex: raw_hex.clone(),
            hint_source: Some(source),
            observed_at_ms: Some(*observed_at_ms),
            source: Some("external"),
            ..TxAnyAnswer::default()
        },
        Some(TxObservation::FirstPartyPresent { confirmed, raw_hex }) => TxAnyAnswer {
            present: Some(true),
            confirmed: Some(*confirmed),
            height: None,
            raw_hex: raw_hex.clone(),
            source: Some("external"),
            unconfirmable: false,
            terminal: false,
            claimed_height: None,
            hint_source: None,
            observed_at_ms: None,
        },
        Some(TxObservation::Present { confirmed, raw_hex }) => match raw_hex {
            // Positive presence ONLY with hash-verified bytes in hand — a
            // bare WoC pointer whose raw could not be fetched/verified is an
            // honest unknown, never a positive.
            Some(raw) => TxAnyAnswer {
                present: Some(true),
                confirmed: Some(*confirmed),
                height: None,
                raw_hex: Some(raw.clone()),
                source: Some("external"),
                unconfirmable: false,
                terminal: false,
                claimed_height: None,
                hint_source: None,
                observed_at_ms: None,
            },
            None => TxAnyAnswer::default(),
        },
        Some(TxObservation::Absent) => match absence {
            AbsenceCorroboration::CorroboratedAbsent => TxAnyAnswer {
                present: Some(false),
                confirmed: None,
                height: None,
                raw_hex: None,
                source: Some("external"),
                unconfirmable: false,
                terminal: false,
                claimed_height: None,
                hint_source: None,
                observed_at_ms: None,
            },
            AbsenceCorroboration::Unknown => TxAnyAnswer::default(),
        },
        Some(TxObservation::Fault) | None => TxAnyAnswer::default(),
    }
}

/// PURE (#247): does ONE input's spend observation prove the subject can
/// never confirm? True iff the input's outpoint is VERIFIED spent by a
/// DIFFERENT tx that is CONFIRMED — a confirmed conflicting spend is
/// permanent (absent a reorg), so the subject is provably unconfirmable.
/// Everything else (unknown, unspent, spent by the subject itself, spent
/// unconfirmed) proves nothing — fail toward `false` (keep retrying),
/// never toward a fabricated terminal verdict.
pub fn input_proves_unconfirmable(
    subject_txid: &str,
    known: bool,
    spent: Option<bool>,
    spending_txid: Option<&str>,
    spent_confirmed: Option<bool>,
) -> bool {
    known
        && spent == Some(true)
        && spent_confirmed == Some(true)
        && spending_txid.is_some_and(|s| !s.eq_ignore_ascii_case(subject_txid))
}

/// PURE: WoC's `blockheight` on `/tx/hash/{txid}` as the courier's CLAIMED mined height (`TxAnyAnswer::claimed_height`):
/// a positive integer, else `None` (absent, 0 = unconfirmed, a non-number). A claim, never a proof: the display
/// tier's dating of a tx the index no longer holds; `height` stays the chaintracks-verified word.
pub fn parse_woc_blockheight(v: &serde_json::Value) -> Option<u64> {
    v.get("blockheight")
        .and_then(|h| h.as_u64())
        .filter(|h| *h > 0)
}

/// Parse a WoC `GET /tx/hash/{txid}` 200 body into the confirmation claim:
/// `Some(confirmations >= 1)`. A body WITHOUT a numeric `confirmations` field is
/// `None`: NOT "unconfirmed" (bsv-low #527, the fold's LOW-3: the era belt reads
/// `present:true, confirmed:false` as "present and unconfirmed = current-era",
/// so a partial or re-shaped courier body answered `confirmed:false` could date
/// an old advert as current). The leg turns `None` into a FAULT (unknown), the
/// fail-safe word for every reader (unknown ⇒ retry, never a landing, never a
/// pending presence). Before this a malformed body read as `false` (the
/// retired client's `wocTxConfirmed` parity, which had no reader that trusted
/// `false` as a positive fact).
pub fn parse_woc_confirmations(v: &serde_json::Value) -> Option<bool> {
    v.get("confirmations")
        .and_then(serde_json::Value::as_u64)
        .map(|c| c >= 1)
}

/// bsv-low #606: the WHOLE claim of a WoC `GET /tx/hash/{txid}` 200 body, for the asked `txid_lc`: `Some(true)`
/// mined, `Some(false)` present and UNCONFIRMED, `None` no claim (the leg's FAULT).
///
/// WoC's shapes, probed live 2026-10-12 (the L22-E602-CELL review): a MEMPOOL transaction's body has the keys
/// `hash, locktime, size, txid, version, vin, vout` and NO `confirmations` field; a MINED one adds `blockhash,
/// blockheight, blocktime, confirmations, time`. #527 LOW-3 (2026-09-28) read every body without the field as a
/// fault, so every unconfirmed foreign transaction was a fault from then on.
///
/// - A body WITH `confirmations` keeps LOW-3's path (`parse_woc_confirmations`): numeric, else no claim.
/// - A body WITHOUT it is an unconfirmed presence only when it is structurally WoC's mempool transaction: `txid`
///   the asked txid (any case), `vin` and `vout` arrays, and no `blockhash` / `blockheight` (a mined body that lost
///   its count is no claim). LOW-3's concern (a partial or re-shaped body read as "present, unconfirmed") is met by
///   these keys and by the hash-verified raw the leg then fetches; `{}`, a foreign `txid` or a missing array stay
///   faults.
pub fn parse_woc_tx_claim(v: &serde_json::Value, txid_lc: &str) -> Option<bool> {
    if v.get("confirmations").is_some() {
        return parse_woc_confirmations(v);
    }
    let txid_ok = v
        .get("txid")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|t| t.eq_ignore_ascii_case(txid_lc));
    let shaped = v.get("vin").is_some_and(serde_json::Value::is_array)
        && v.get("vout").is_some_and(serde_json::Value::is_array);
    let mined_keys = v.get("blockhash").is_some() || v.get("blockheight").is_some();
    (txid_ok && shaped && !mined_keys).then_some(false)
}

/// bsv-low #868: the outcome of ONE courier rung's presence ask on `/tx-any`'s external leg, the last word of its
/// counter `tx_any_courier_<rung>_<outcome>_total` (the family beside `tx_any_courier_proof_fault_total`, extended,
/// never renamed).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CourierRungOutcome {
    /// present and unconfirmed
    Present,
    /// a mined claim (proven or not: the proof's fault keeps its own counter)
    Mined,
    /// the rung's clean "not held" (WoC behind its healthy route, BananaBlocks' recorded not-found)
    Absent,
    /// the rung cannot answer this question (Bitails' 404)
    CouldNotLook,
    /// transport, rate limit, 5xx, a body that is no claim
    Fault,
}

impl CourierRungOutcome {
    /// The outcome of a rung's observation (a `Present` by its `confirmed`).
    pub fn of(observation: &TxObservation) -> Self {
        match observation {
            TxObservation::Present {
                confirmed: true, ..
            } => Self::Mined,
            TxObservation::Present { .. } => Self::Present,
            TxObservation::Absent => Self::Absent,
            _ => Self::Fault,
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::Mined => "mined",
            Self::Absent => "absent",
            Self::CouldNotLook => "couldnotlook",
            Self::Fault => "fault",
        }
    }
}

/// bsv-low #868: the courier rungs of `/tx-any`'s external leg, in the order they are asked.
pub const COURIER_PRESENCE_RUNGS: [&str; 3] = ["woc", "bananablocks", "bitails"];

/// bsv-low #868: `tx_any_courier_<rung>_<outcome>_total`.
pub fn courier_rung_counter(rung: &str, outcome: CourierRungOutcome) -> String {
    format!("tx_any_courier_{rung}_{}_total", outcome.name())
}

/// PURE (bsv-low #868): BananaBlocks' NATIVE `GET /api/v1/tx/{txid}` 200 body as a presence claim for the asked
/// `txid_lc`: `Some((false, None))` present and UNCONFIRMED, `Some((true, Some(height)))` a MINED claim, `None` no
/// word (the leg's fault). Probed 2026-10-24 on five unmined subjects and their block (bsv-low
/// `docs/audit/COURIER-CAPABILITY-2026-10-24.md`): an unmined body is `confirmed: false`, `block_height: 0`,
/// `block_time: 0`, no `block_hash`, no `confirmations`; a mined one `confirmed: true`, `block_height`, `block_hash`
/// and `confirmations` (omitted at one confirmation: block 972476's subjects). Read, as its docs say, by the
/// always-present `confirmed` boolean and `block_height`, never by `confirmations` (a missing field is never a
/// fault). `confirmation_unknown: true` ("the block read failed, so `confirmed: false` is not a verdict that the
/// transaction is unmined", documented, never seen live) is no word; so is a body for another txid, a `confirmed`
/// that is not a boolean, and a mined body without a positive height. The WoC-style mirror
/// (`/api/v1/bsv/main/tx/hash/{txid}`) is never read for presence: its mined body carries no `confirmations`.
pub fn parse_bananablocks_tx_claim(
    v: &serde_json::Value,
    txid_lc: &str,
) -> Option<(bool, Option<u64>)> {
    let txid_ok = v
        .get("txid")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|t| t.eq_ignore_ascii_case(txid_lc));
    if !txid_ok
        || v.get("confirmation_unknown")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
    {
        return None;
    }
    let height = v
        .get("block_height")
        .and_then(serde_json::Value::as_u64)
        .filter(|h| *h > 0);
    match v.get("confirmed").and_then(serde_json::Value::as_bool)? {
        false => Some((false, None)),
        true => height.map(|h| (true, Some(h))),
    }
}

/// PURE (bsv-low #868): is this BananaBlocks native `/tx/{txid}` answer its CLEAN "not held"? A 404 whose body is
/// the recorded `{"error":"Transaction not found"}` (probed 2026-10-24 on an invented txid). Any other 404 (an empty
/// body, a proxy's page) is no word. Never an absence by itself: the leg needs WoC's node to say so too.
pub fn bananablocks_tx_not_found(status: u16, body: &[u8]) -> bool {
    status == 404
        && serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(str::to_owned))
            .as_deref()
            == Some("Transaction not found")
}

/// PURE (bsv-low #868): Bitails' `GET /tx/{txid}` 200 body as a POSITIVE presence witness for the asked `txid_lc`:
/// `confirmations: 0` is present and UNCONFIRMED (five of five unmined subjects, probed 2026-10-24); a positive
/// `confirmations` with a positive `blockheight` a MINED claim; anything else no word. Its 404 is never read here: it is
/// "could not look" (it dropped `e3340463...`, a below-floor transaction it had served, while WoC's node and
/// BananaBlocks still held it), never an absence.
pub fn parse_bitails_tx_presence(
    v: &serde_json::Value,
    txid_lc: &str,
) -> Option<(bool, Option<u64>)> {
    let txid_ok = v
        .get("txid")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|t| t.eq_ignore_ascii_case(txid_lc));
    if !txid_ok {
        return None;
    }
    match v.get("confirmations").and_then(serde_json::Value::as_u64)? {
        0 => Some((false, None)),
        _ => v
            .get("blockheight")
            .and_then(serde_json::Value::as_u64)
            .filter(|h| *h > 0)
            .map(|h| (true, Some(h))),
    }
}

/// Verify externally-fetched raw bytes: they must parse AND hash to `txid`.
/// Returns the lowercase hex, or `None` (a lying/garbled provider byte never
/// leaves the server).
pub fn verify_raw_bytes(raw: &[u8], txid: &str) -> Option<String> {
    let tx = bsv_rs::transaction::Transaction::from_binary(raw).ok()?;
    if !tx.id().eq_ignore_ascii_case(txid) {
        return None;
    }
    Some(hex::encode(raw))
}

/// The `/tx-any` wire body. `unconfirmable` is additive (#247) — pre-#247
/// clients ignore it; a client that consumes it gets the terminal-skip
/// signal for a provably-dead tx.
/// bsv-low W-C.3 — the batched route's bound: one `/tx-any?txids=` answers up
/// to this many txids (the client chunks). Matches the tower's `/cases` shape.
pub const TX_ANY_BATCH_MAX: usize = 50;

/// bsv-low W-C.3 (gate MED-2) — how many txids one batched `IN (…)` query
/// asks for: with the per-row byte bound below, one query materializes at
/// most `TX_ANY_BATCH_D1_CHUNK × TX_ANY_BATCH_BEEF_MAX_BYTES` of BEEF (4 MiB)
/// before the hex doubles it, on a set an unauthenticated caller chose.
pub const TX_ANY_BATCH_D1_CHUNK: usize = 16;

/// bsv-low W-C.3 (gate MED-2) — the largest stored BEEF the batched index leg
/// serves (bytes). A bigger row is not served by the batch (the txid lands in
/// `unknown`, `index-miss`) and the per-txid route reads it on its own.
pub const TX_ANY_BATCH_BEEF_MAX_BYTES: u64 = 262_144;

/// `txids=<txid>,…` → lowercase txids, duplicates collapsed (first occurrence
/// kept, order preserved), empty items between commas ignored; `Err` names
/// the refusal (400). One malformed item refuses the whole list: a client
/// must never read a half-answered map as complete. The bound is checked
/// BEFORE the push (a 51st distinct txid is refused, not admitted).
pub fn parse_txids(param: &str) -> Result<Vec<String>, String> {
    let mut out: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for item in param.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if !crate::logic::valid_txid(item) {
            return Err(format!("malformed txid (expect 64 hex chars): {item:?}"));
        }
        let lc = item.to_ascii_lowercase();
        if !seen.insert(lc.clone()) {
            continue;
        }
        if out.len() >= TX_ANY_BATCH_MAX {
            return Err(format!("too many txids (max {TX_ANY_BATCH_MAX})"));
        }
        out.push(lc);
    }
    if out.is_empty() {
        return Err("empty txids parameter".to_string());
    }
    Ok(out)
}

/// bsv-low W-C.3 (gate MED-3) — the batched index-leg query for one table and
/// `n` txids: `txid IN (?,…)` bounded by the per-row byte budget. Pure, so it
/// is PREPARED against the production schema in `tests/sql_prepares_sqlite.rs`
/// like every other builder in this crate.
pub fn tx_any_index_leg_batch_sql(table: &str, proof_col: &str, n: usize) -> String {
    let marks = vec!["?"; n.max(1)].join(",");
    format!(
        "SELECT txid, hex(beef) AS beef, {proof_col} AS proofVerified FROM {table} \
         WHERE txid IN ({marks}) AND length(beef) <= {TX_ANY_BATCH_BEEF_MAX_BYTES}"
    )
}

/// bsv-low W-C.3 — the batched route's answer for ONE index read: exactly the
/// single route's decision when its index leg DECIDES (raw AND a verified-BUMP
/// height → `decide_tx_any` on the index alone), and `None` for anything the
/// index did not decide (the batch never runs the external leg — gate MED-1).
pub fn batch_index_answer(
    index_raw: Option<String>,
    index_height: Option<u64>,
) -> Option<TxAnyAnswer> {
    if index_raw.is_some() && index_height.is_some() {
        Some(decide_tx_any(
            index_raw,
            index_height,
            None,
            AbsenceCorroboration::Unknown,
        ))
    } else {
        None
    }
}

/// bsv-low W-C.3 — the fold of one chunk's served rows into `(resolved,
/// unresolved)`: a served row whose BEEF the extractor decodes for its txid is
/// resolved `(txid, raw, height)` — final at this table; a txid the table did
/// not serve, or served with bytes the extractor could not decode/extract for
/// it, is unresolved and falls through to the next table (then to `unknown`).
/// The extractor is injected so the fall-through semantics are pinned without
/// a BEEF fixture. Pure.
pub type IndexExtract<'a> = &'a dyn Fn(&str, &str, bool) -> Option<(String, Option<u64>)>;
/// A resolved index row: `(txid, raw hex, verified-BUMP height)`.
pub type IndexResolved = Vec<(String, String, Option<u64>)>;

pub fn fold_index_rows(
    served: &[(String, Option<String>, bool)],
    chunk: &[String],
    extract: IndexExtract<'_>,
) -> (IndexResolved, Vec<String>) {
    let mut resolved: IndexResolved = Vec::new();
    let mut hit: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (txid, beef, proof_verified) in served {
        if hit.contains(txid) {
            continue;
        }
        let Some(beef) = beef else { continue };
        if let Some((raw, height)) = extract(beef, txid, *proof_verified) {
            resolved.push((txid.clone(), raw, height));
            hit.insert(txid.clone());
        }
    }
    let unresolved = chunk
        .iter()
        .filter(|k| !hit.contains(*k))
        .cloned()
        .collect();
    (resolved, unresolved)
}

/// The one `/tx-any` answer as a JSON value (the single route's body, the
/// batched route's per-txid entry — one writer, so the two cannot drift).
pub fn tx_any_value(txid: &str, a: &TxAnyAnswer) -> serde_json::Value {
    let mut value = json!({
        "txid": txid,
        "present": a.present,
        "confirmed": a.confirmed,
        "height": a.height,
        "rawHex": a.raw_hex,
        "source": a.source,
        "unconfirmable": a.unconfirmable,
        "claimedHeight": a.claimed_height,
        "tier": if a.hint_source.is_some() { "hint" } else if a.height.is_some() { "proven" }
            else if a.present == Some(true) { "first-party" } else { "unknown" },
        "hintSource": a.hint_source,
        "observedAtMs": a.observed_at_ms,
    });
    if a.present == Some(false) {
        value["terminal"] = json!(a.terminal || a.unconfirmable);
    }
    value
}

/// bsv-low W-C.3 — the batched body: `answers[txid]` = the single route's
/// body for that txid; `unknown` = the txids this batch did not answer, each
/// with its reason under `reasons` (`index-miss` | `index-unproven` |
/// `index-fault`, gate LOW-6) — listed apart, never a null.
pub fn tx_any_batch_body(answers: &[(String, TxAnyAnswer)], unknown: &[(String, &str)]) -> String {
    let mut map = serde_json::Map::new();
    for (txid, a) in answers {
        map.insert(txid.clone(), tx_any_value(txid, a));
    }
    let mut reasons = serde_json::Map::new();
    for (txid, why) in unknown {
        reasons.insert(txid.clone(), json!(why));
    }
    let unknown_ids: Vec<&str> = unknown.iter().map(|(t, _)| t.as_str()).collect();
    json!({
        "answers": serde_json::Value::Object(map),
        "unknown": unknown_ids,
        "reasons": serde_json::Value::Object(reasons),
    })
    .to_string()
}

pub fn tx_any_body(txid: &str, a: &TxAnyAnswer) -> String {
    tx_any_value(txid, a).to_string()
}

/// #639: preserve the outpoint body, adding only the absence verdict's finality.
pub fn spent_any_body(entries: &[crate::logic::OutpointStatus], terminals: &[bool]) -> String {
    spent_any_body_sourced(entries, terminals, &[])
}

/// bsv-low #723: the `/spent-any` body with each KNOWN SPENT row's `spentConfirmedSource` (additive; `sources[i]`
/// for row `i`, `results::spent_confirmed_word`'s source, `null` when no word). A row that is not a known spend, or
/// past `sources`, carries no such key, so its bytes are unchanged.
pub fn spent_any_body_sourced(
    entries: &[crate::logic::OutpointStatus],
    terminals: &[bool],
    sources: &[Option<&'static str>],
) -> String {
    let mut body: serde_json::Value =
        serde_json::from_str(&crate::logic::utxo_status_body(entries))
            .expect("the status builder emits JSON");
    if let Some(rows) = body.as_array_mut() {
        for (row, terminal) in rows.iter_mut().zip(terminals) {
            if row["reason"] == SPENT_ANY_REASON_TX_ABSENT {
                row["terminal"] = json!(terminal);
            }
        }
        for (row, source) in rows.iter_mut().zip(sources) {
            if row["known"] == true && row["spent"] == true {
                row["spentConfirmedSource"] = json!(source);
            }
        }
    }
    body.to_string()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {

    /// COINBASE-100-C-FOLD: the `/tx-any` Arcade leg for a txid the index HOLDS. A held raw of exactly 64
    /// bytes is never served `confirmed` on Arcade's MINED path: the word read is presence (`SeenFresh`), so the
    /// answer is present, unconfirmed (the hint tier), through the same `decide_tx_any` the route runs. A held raw
    /// of 63 or 65 bytes, and no held raw, pass the MINED word as before; a word that is not MINED passes as it is.
    #[test]
    fn cb100cf_a_held_64_byte_raw_is_never_confirmed_on_arcades_path() {
        let mined = ArcadeWord::Mined {
            bump_hex: "ab".repeat(40),
            height: 900_000,
        };
        for bytes in [63usize, 64, 65] {
            let raw = "11".repeat(bytes);
            let word = held_arcade_word(mined.clone(), Some(&raw));
            if bytes == 64 {
                assert_eq!(word, ArcadeWord::SeenFresh, "{bytes} bytes");
                let answer = decide_tx_any(
                    Some(raw.clone()),
                    None,
                    Some(&TxObservation::Present {
                        confirmed: false,
                        raw_hex: None,
                    }),
                    AbsenceCorroboration::Unknown,
                );
                assert_eq!(
                    answer.confirmed,
                    Some(false),
                    "{bytes} bytes: never confirmed"
                );
            } else {
                assert_eq!(word, mined, "{bytes} bytes: the MINED word as before");
            }
        }
        assert_eq!(held_arcade_word(mined.clone(), None), mined);
        let raw = "11".repeat(64);
        for word in [ArcadeWord::SeenFresh, ArcadeWord::Unknown] {
            assert_eq!(held_arcade_word(word.clone(), Some(&raw)), word);
        }
        // The route reads the word through it, with the held raw.
        let routes = include_str!("routes.rs");
        let look = &routes[routes.find("async fn arcade_confirmation_look(").unwrap()..];
        let look = &look[..look.find("\n}\n").unwrap()];
        assert!(look.contains("crate::txany::held_arcade_word(word, held_raw_hex)"));
        assert!(routes.contains("arcade_confirmation_look(key, index_raw.as_deref(), caller, env)"));
    }
    /// LOCK-0814: the rule the three TSC converters read, at its edges: a tree of n levels spans 2^n leaves, so
    /// 2^n - 1 is inside and 2^n is not; 64 levels or more leave every u64 inside (no shift overflow).
    #[test]
    fn lock0814_a_tsc_index_outside_tree_at_its_edges() {
        for n in 1..64usize {
            assert!(!tsc_index_outside_tree((1u64 << n) - 1, n), "{n} levels");
            assert!(tsc_index_outside_tree(1u64 << n, n), "{n} levels");
        }
        assert!(tsc_index_outside_tree(1, 0));
        assert!(!tsc_index_outside_tree(0, 0));
        assert!(!tsc_index_outside_tree(u64::MAX, 64));
        assert!(!tsc_index_outside_tree(u64::MAX, 200));
    }

    use super::*;

    /// bsv-low #451 slice C (iii): a verdict memo answers for its own txid inside the hour, never older, never
    /// from the future, never for another txid.
    #[test]
    fn ns2_l4_proof_binding_checks_subject_root_and_height() {
        use bsv_rs::transaction::{MerklePath, MerklePathLeaf};
        let txid = "11".repeat(32);
        let sibling = "22".repeat(32);
        let mp = MerklePath::new(
            970733,
            vec![vec![
                MerklePathLeaf::new_txid(0, txid.clone()),
                MerklePathLeaf::new(1, sibling.clone()),
            ]],
        )
        .unwrap();
        let root = mp.compute_root(Some(&txid)).unwrap();
        assert!(mined_proof_matches(&txid, &mp.to_hex(), 970733, &root));
        assert!(!mined_proof_matches(&sibling, &mp.to_hex(), 970733, &root));
        assert!(!mined_proof_matches(&txid, &mp.to_hex(), 970734, &root));
        assert!(!mined_proof_matches(
            &txid,
            &mp.to_hex(),
            970733,
            &"33".repeat(32)
        ));
    }

    /// bsv-low #692 (RC-L34): [`proof_mined_word`] is a CHAINTRACKS-CHECKED mined word (`confirmed == Some(true)`
    /// AND a proven `height`), never a courier's BARE claimed height, never a first-party SEEN, never the honest
    /// unknown. This is the sole gate between the owed recompute's swept-payout confirmation and the external leg,
    /// so a courier's `blockheight` (#606) can never confirm a payout without a proof checked against our headers.
    #[test]
    fn e692_c_only_a_chaintracks_checked_mined_word_is_a_proof_mined_word() {
        // a proven mined word: the external leg's `/proof/tsc` bound against the canonical root, or the index BUMP
        let proven = TxAnyAnswer {
            present: Some(true),
            confirmed: Some(true),
            height: Some(970_733),
            source: Some("external"),
            ..TxAnyAnswer::default()
        };
        assert!(proof_mined_word(&proven));
        // a courier's BARE claimed height (#606: a display-tier claim, NEVER verified): confirmed/height unset
        let bare_height = TxAnyAnswer {
            raw_hex: Some("0100".into()),
            claimed_height: Some(970_733),
            hint_source: Some("woc"),
            source: Some("external"),
            ..TxAnyAnswer::default()
        };
        assert!(
            !proof_mined_word(&bare_height),
            "a courier's bare blockheight never confirms"
        );
        // confirmed CLAIM with NO proven height (never trust it as mined): the owed caller must see a proven height
        let no_height = TxAnyAnswer {
            present: Some(true),
            confirmed: Some(true),
            height: None,
            claimed_height: Some(970_733),
            ..TxAnyAnswer::default()
        };
        assert!(
            !proof_mined_word(&no_height),
            "confirmed without a proven height is never a proof-mined word"
        );
        // first-party SEEN (present, unconfirmed): not mined
        let seen = TxAnyAnswer {
            present: Some(true),
            confirmed: Some(false),
            ..TxAnyAnswer::default()
        };
        assert!(!proof_mined_word(&seen));
        // the honest unknown (a courier fault): could not look, never a confirmation
        assert!(!proof_mined_word(&TxAnyAnswer::default()));
    }

    #[test]
    fn ns2_l3_every_presence_word_is_in_tracker_vocabulary() {
        let vocabulary: serde_json::Value =
            serde_json::from_str(include_str!("../tests/vectors/arcade_vocabulary.json")).unwrap();
        // The recorded SDK corpus includes deliberate invalid-response cases;
        // successful recorded words must be in the complete tracker vocabulary.
        // SEEN_MULTIPLE_NODES is in Verdict::from_arc_body, beyond that corpus.
        let recorded: serde_json::Value =
            serde_json::from_str(include_str!("../tests/vectors/arc_tx_status_verdicts.json"))
                .unwrap();
        for case in recorded["cases"].as_array().unwrap() {
            if case["expect"]["result"] == "success" {
                assert!(vocabulary["words"]
                    .as_array()
                    .unwrap()
                    .contains(&case["body"]["txStatus"]));
            }
        }
        for word in ARCADE_SEEN_STATUSES {
            assert!(vocabulary["words"]
                .as_array()
                .unwrap()
                .contains(&json!(word)));
        }
        assert!(!ARCADE_SEEN_STATUSES.contains(&"ACCEPTED_BY_NETWORK"));
    }

    #[test]
    fn ns2_614_subject_binding_and_seen_hint() {
        let now = rfc3339_utc_ms("2026-10-12T18:15:00Z").unwrap();
        for status in ["SEEN_ON_NETWORK", "SEEN_MULTIPLE_NODES"] {
            let body = json!({"txid":"ab".repeat(32), "txStatus":status,
                "timestamp":"2026-10-12T18:15:00Z"})
            .to_string();
            assert_eq!(
                parse_arcade_subject_word(200, body.as_bytes(), &"ab".repeat(32), now),
                ArcadeWord::SeenFresh
            );
            assert_eq!(
                parse_arcade_subject_word(200, body.as_bytes(), &"cd".repeat(32), now),
                ArcadeWord::Unknown
            );
        }
    }

    #[test]
    fn ns2_614_both_false_absence_memo_generations_are_ignored() {
        let now = 1000;
        let mut memo = VerdictMemo {
            txid: "ab".repeat(32),
            verdict_at_ms: now,
            input_outpoint: String::new(),
            spender_txid: String::new(),
            kind: VerdictKind::Absent,
            evidence: "request-time break-glass: woc 404 + bitails 404 behind a healthy route"
                .into(),
        };
        assert!(!verdict_memo_answers(
            &memo,
            &memo.txid,
            now,
            VERDICT_MEMO_MAX_AGE_MS
        ));
        memo.evidence =
            "request-time break-glass: arcade 404 + woc 404 behind healthy routes".into();
        assert!(!verdict_memo_answers(
            &memo,
            &memo.txid,
            now,
            VERDICT_MEMO_MAX_AGE_MS
        ));
        assert!(!verdict_memo_answers(
            &memo,
            &memo.txid,
            now + VERDICT_MEMO_MAX_AGE_MS,
            VERDICT_MEMO_MAX_AGE_MS
        ));
    }

    #[test]
    fn a_verdict_memo_answers_inside_the_hour_for_its_own_txid() {
        let now = 1_789_683_775_142_i64;
        let m = |age: i64| VerdictMemo {
            txid: "ab".repeat(32),
            verdict_at_ms: now - age,
            input_outpoint: format!("{}:0", "cd".repeat(32)),
            spender_txid: "ef".repeat(32),
            kind: VerdictKind::Unconfirmable,
            evidence: String::new(),
        };
        assert!(
            verdict_memo_answers(&m(1_000), &"AB".repeat(32), now, VERDICT_MEMO_MAX_AGE_MS),
            "a minute old, case-insensitive"
        );
        assert!(verdict_memo_answers(
            &m(VERDICT_MEMO_MAX_AGE_MS - 1),
            &"ab".repeat(32),
            now,
            VERDICT_MEMO_MAX_AGE_MS
        ));
        // slice C (iv), measured: a proven input conflict is TERMINAL — it answers at any age (a lapsed memo turned
        // every dead story into a recurring null on the felt)
        assert!(
            verdict_memo_answers(
                &m(VERDICT_MEMO_MAX_AGE_MS),
                &"ab".repeat(32),
                now,
                VERDICT_MEMO_MAX_AGE_MS
            ),
            "past the window: an input conflict still answers"
        );
        assert!(
            verdict_memo_answers(
                &m(30 * 24 * 60 * 60_000),
                &"ab".repeat(32),
                now,
                VERDICT_MEMO_MAX_AGE_MS
            ),
            "a month old: still terminal"
        );
        let refused = |age: i64| VerdictMemo {
            kind: VerdictKind::Refused,
            ..m(age)
        };
        assert!(
            verdict_memo_answers(
                &refused(2 * VERDICT_MEMO_MAX_AGE_MS),
                &"ab".repeat(32),
                now,
                VERDICT_MEMO_MAX_AGE_MS
            ),
            "a corroborated refusal is terminal too"
        );
        let absent = |age: i64| VerdictMemo {
            kind: VerdictKind::Absent,
            ..m(age)
        };
        assert!(
            verdict_memo_answers(
                &absent(VERDICT_MEMO_MAX_AGE_MS - 1),
                &"ab".repeat(32),
                now,
                VERDICT_MEMO_MAX_AGE_MS
            ),
            "a fresh absence answers"
        );
        assert!(
            !verdict_memo_answers(
                &absent(VERDICT_MEMO_MAX_AGE_MS),
                &"ab".repeat(32),
                now,
                VERDICT_MEMO_MAX_AGE_MS
            ),
            "a five-minute-old absence is re-asked (an absence can end)"
        );
        let retired = |age: i64| VerdictMemo {
            kind: VerdictKind::Retired,
            ..m(age)
        };
        assert!(
            verdict_memo_answers(
                &retired(30 * 24 * 60 * 60_000),
                &"ab".repeat(32),
                now,
                VERDICT_MEMO_MAX_AGE_MS
            ),
            "a retired row's absence is terminal while it stays retired"
        );
        assert!(
            !verdict_memo_answers(&m(-5_000), &"ab".repeat(32), now, VERDICT_MEMO_MAX_AGE_MS),
            "from the future: no"
        );
        assert!(
            !verdict_memo_answers(&m(1_000), &"ff".repeat(32), now, VERDICT_MEMO_MAX_AGE_MS),
            "another txid: no"
        );
    }

    /// bsv-low #451 slice C (iv): every memo kind is a corroborated `present: false`; only an input conflict sets
    /// `unconfirmable`; the index bytes ride beside the negative when held; a pre-152 row (no kind) is unconfirmable.
    #[test]
    fn a_memo_answers_present_false_and_only_a_conflict_is_unconfirmable() {
        let base = VerdictMemo {
            txid: "ab".repeat(32),
            verdict_at_ms: 1,
            input_outpoint: String::new(),
            spender_txid: String::new(),
            kind: VerdictKind::Absent,
            evidence: "network-absent".into(),
        };
        let a = answer_from_verdict_memo(&base, Some("0100".into()));
        assert_eq!(
            (
                a.present,
                a.confirmed,
                a.unconfirmable,
                a.raw_hex.as_deref(),
                a.source
            ),
            (Some(false), None, false, Some("0100"), Some("memo"))
        );
        let a = answer_from_verdict_memo(
            &VerdictMemo {
                kind: VerdictKind::Refused,
                ..base.clone()
            },
            None,
        );
        assert_eq!(
            (a.present, a.unconfirmable, a.raw_hex),
            (Some(false), false, None)
        );
        let a = answer_from_verdict_memo(
            &VerdictMemo {
                kind: VerdictKind::Unconfirmable,
                ..base.clone()
            },
            Some("0100".into()),
        );
        assert_eq!(
            (a.present, a.unconfirmable),
            (Some(false), true),
            "an input conflict is the one unconfirmable kind"
        );
        assert_eq!(
            VerdictKind::parse(None),
            Some(VerdictKind::Unconfirmable),
            "a pre-152 row"
        );
        assert_eq!(
            VerdictKind::parse(Some("")),
            Some(VerdictKind::Unconfirmable)
        );
        assert_eq!(
            VerdictKind::parse(Some("Absent")),
            Some(VerdictKind::Absent)
        );
        assert_eq!(
            VerdictKind::parse(Some("refused")),
            Some(VerdictKind::Refused)
        );
        assert_eq!(
            VerdictKind::parse(Some("retired")),
            Some(VerdictKind::Retired)
        );
        assert_eq!(
            VerdictKind::parse(Some("nope")),
            None,
            "an unknown kind is no memo"
        );
        // the second gate's HIGH-2: the janitor's retired row answers `present: false` at any age
        let retired = VerdictMemo {
            kind: VerdictKind::Retired,
            verdict_at_ms: 1,
            ..base.clone()
        };
        let a = answer_from_verdict_memo(&retired, Some("0100".into()));
        assert_eq!(
            (a.present, a.unconfirmable, a.source),
            (Some(false), false, Some("memo"))
        );
        assert!(
            verdict_memo_answers(
                &retired,
                &"ab".repeat(32),
                1_789_683_775_142,
                VERDICT_MEMO_MAX_AGE_MS
            ),
            "a month-old retired memo still answers"
        );
        assert_eq!(verdict_memo_read_many_sql(2), "SELECT txid, verdictAtMs, inputOutpoint, spenderTxid, kind, evidence FROM tx_any_verdicts WHERE txid IN (?, ?)");
        assert_eq!(
            verdict_memo_read_many_sql(1).replace("IN (?)", "= ?"),
            VERDICT_MEMO_READ_SQL,
            "the same columns as the single read"
        );
    }

    /// bsv-low #451 slice B: an unconfirmable verdict lives 10 minutes in the isolate; everything else 15 s.
    #[test]
    fn unconfirmable_answers_live_longer_in_the_isolate() {
        let mut a = TxAnyAnswer::default();
        assert_eq!(tx_any_cache_ttl_ms(&a), TX_ANY_CACHE_TTL_MS);
        a.present = Some(false);
        a.unconfirmable = true;
        assert_eq!(tx_any_cache_ttl_ms(&a), TX_ANY_UNCONFIRMABLE_TTL_MS);
        assert!(
            tx_any_cache_ttl_ms(&a) > tx_any_cache_ttl_ms(&TxAnyAnswer::default()),
            "the negative outlives the ordinary answer"
        );
    }

    /// bsv-low #451 slice B (the gate's HIGH-1 / HIGH-2 / MEDIUM-1): an allow-list with a freshness bound; MINED is
    /// a claim carrying its path and height; the orphan view, the pre-network ranks, a stale SEEN, a refusal, an
    /// empty status, a 404 and a fault all send the question to the couriers (Unknown).
    #[test]
    fn arcade_word_allow_list_and_freshness() {
        let now = 1_789_683_775_142_i64; // 2026-09-17T22:22:55.142Z
        let fresh = r#"{"txStatus":"SEEN_ON_NETWORK","timestamp":"2026-09-17T22:10:00Z"}"#;
        assert_eq!(parse_arcade_word(200, fresh, now), ArcadeWord::SeenFresh);
        let fresh2 = r#"{"txStatus":"seen_multiple_nodes","timestamp":"2026-09-17T22:22:50.5Z"}"#;
        assert_eq!(parse_arcade_word(200, fresh2, now), ArcadeWord::SeenFresh);
        let stale = r#"{"txStatus":"SEEN_ON_NETWORK","timestamp":"2026-09-17T21:52:00Z"}"#;
        assert_eq!(
            parse_arcade_word(200, stale, now),
            ArcadeWord::Unknown,
            "31 minutes old: the couriers decide"
        );
        let future = r#"{"txStatus":"SEEN_ON_NETWORK","timestamp":"2026-09-17T23:30:00Z"}"#;
        assert_eq!(
            parse_arcade_word(200, future, now),
            ArcadeWord::Unknown,
            "a stamp from the future is no word"
        );
        let unstamped = r#"{"txStatus":"SEEN_ON_NETWORK"}"#;
        assert_eq!(
            parse_arcade_word(200, unstamped, now),
            ArcadeWord::Unknown,
            "no stamp: not fresh"
        );
        let zero = r#"{"txStatus":"SEEN_ON_NETWORK","timestamp":"0001-01-01T00:00:00Z"}"#;
        assert_eq!(parse_arcade_word(200, zero, now), ArcadeWord::Unknown);
        for st in [
            "SEEN_IN_ORPHAN_MEMPOOL",
            "MINED_IN_STALE_BLOCK",
            "RECEIVED",
            "STORED",
            "ANNOUNCED_TO_NETWORK",
            "REQUESTED_BY_NETWORK",
            "SENT_TO_NETWORK",
            "ACCEPTED_BY_NETWORK",
            "QUEUED",
            "UNKNOWN",
            "REJECTED",
            "DOUBLE_SPEND_ATTEMPTED",
            "",
        ] {
            let body = format!(r#"{{"txStatus":"{st}","timestamp":"2026-09-17T22:22:00Z"}}"#);
            assert_eq!(
                parse_arcade_word(200, &body, now),
                ArcadeWord::Unknown,
                "not on the allow-list: the couriers decide — judged {body}"
            );
        }
        let mined = r#"{"txStatus":"MINED","blockHeight":965000,"merklePath":"FE0A0B0C","timestamp":"2026-01-01T00:00:00Z"}"#;
        assert_eq!(
            parse_arcade_word(200, mined, now),
            ArcadeWord::Mined {
                bump_hex: "fe0a0b0c".into(),
                height: 965000
            },
            "a MINED word is a claim, age-free, carried for verification"
        );
        assert_eq!(
            parse_arcade_word(
                200,
                r#"{"txStatus":"IMMUTABLE","blockHeight":1,"merklePath":"aa"}"#,
                now
            ),
            ArcadeWord::Mined {
                bump_hex: "aa".into(),
                height: 1
            }
        );
        assert_eq!(
            parse_arcade_word(200, r#"{"txStatus":"MINED","blockHeight":965000}"#, now),
            ArcadeWord::Unknown,
            "MINED without a path: nothing to verify"
        );
        assert_eq!(
            parse_arcade_word(200, r#"{"txStatus":"MINED","merklePath":"aa"}"#, now),
            ArcadeWord::Unknown,
            "MINED without a height: nothing to verify against"
        );
        assert_eq!(
            parse_arcade_word(
                200,
                r#"{"txStatus":"MINED","blockHeight":0,"merklePath":"aa"}"#,
                now
            ),
            ArcadeWord::Unknown
        );
        assert_eq!(
            parse_arcade_word(
                200,
                r#"{"txStatus":"MINED","blockHeight":5,"merklePath":"zz"}"#,
                now
            ),
            ArcadeWord::Unknown,
            "a non-hex path is no bump"
        );
        assert_eq!(
            parse_arcade_word(404, fresh, now),
            ArcadeWord::Unknown,
            "a 404 body is not a look"
        );
        assert_eq!(parse_arcade_word(200, "not json", now), ArcadeWord::Unknown);
        assert_eq!(parse_arcade_word(503, "", now), ArcadeWord::Unknown);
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

    /// bsv-low #451 slice B: a bumpless index row + Arcade's live word = present (unconfirmed / confirmed), the raw
    /// served from the index, source `index+external` — the same shape a WoC witness produced.
    #[test]
    fn arcade_witness_beside_index_bytes_decides_like_woc() {
        let raw = "0100".to_string();
        // the route builds the observation from the word: SeenFresh → unconfirmed presence; a VERIFIED Mined → confirmed
        let seen = TxObservation::Present {
            confirmed: false,
            raw_hex: None,
        };
        let a = decide_tx_any(
            Some(raw.clone()),
            None,
            Some(&seen),
            AbsenceCorroboration::Unknown,
        );
        assert_eq!(
            (a.present, a.confirmed, a.raw_hex.as_deref(), a.source),
            (
                Some(true),
                Some(false),
                Some("0100"),
                Some("index+external")
            )
        );
        let mined = TxObservation::Present {
            confirmed: true,
            raw_hex: None,
        };
        let a = decide_tx_any(Some(raw), None, Some(&mined), AbsenceCorroboration::Unknown);
        assert_eq!(
            (a.present, a.confirmed, a.source),
            (Some(true), Some(true), Some("index+external"))
        );
    }

    fn raw() -> String {
        "aabbccdd00".into() // opaque placeholder bytes — the decision table never parses them
    }

    #[test]
    fn index_leg_with_bump_is_fully_native() {
        // Even a contradicting external observation is irrelevant — the index
        // never consults it once the BUMP proves the mine.
        let a = decide_tx_any(
            Some(raw()),
            Some(958_886),
            Some(&TxObservation::Absent),
            AbsenceCorroboration::CorroboratedAbsent,
        );
        assert_eq!(a.present, Some(true));
        assert_eq!(a.confirmed, Some(true));
        assert_eq!(a.height, Some(958_886));
        assert_eq!(a.raw_hex, Some(raw()));
        assert_eq!(a.source, Some("index"));
    }

    #[test]
    fn index_leg_without_bump_defers_presence_to_the_external_leg() {
        // bsv-low #247: own-store bytes with no BUMP are not network truth.
        // An external positive corroborates presence (and confirmation).
        let a = decide_tx_any(
            Some(raw()),
            None,
            Some(&TxObservation::Present {
                confirmed: true,
                raw_hex: None,
            }),
            AbsenceCorroboration::Unknown,
        );
        assert_eq!((a.present, a.confirmed), (Some(true), Some(true)));
        assert_eq!(a.source, Some("index+external"));

        // External present-but-unconfirmed still corroborates PRESENCE
        // (mempool) — confirmed honestly false.
        let a = decide_tx_any(
            Some(raw()),
            None,
            Some(&TxObservation::Present {
                confirmed: false,
                raw_hex: None,
            }),
            AbsenceCorroboration::Unknown,
        );
        assert_eq!((a.present, a.confirmed), (Some(true), Some(false)));
        assert_eq!(a.source, Some("index+external"));

        // THE #247 fix: a CORROBORATED double-404 for an index-held,
        // bump-less tx is an honest network-absent (the zombie orphan JOIN
        // class) — present:false, raw still served (the caller's own bytes).
        let a = decide_tx_any(
            Some(raw()),
            None,
            Some(&TxObservation::Absent),
            AbsenceCorroboration::CorroboratedAbsent,
        );
        assert_eq!((a.present, a.confirmed), (Some(false), None));
        assert_eq!(a.raw_hex, Some(raw()));
        assert_eq!(a.source, Some("index+external"));

        // An UNCORROBORATED 404 / a fault is the honest unknown — never a
        // negative on one provider's word, and no longer a fabricated
        // positive from our own store either.
        for (external, absence) in [
            (TxObservation::Absent, AbsenceCorroboration::Unknown),
            (TxObservation::Fault, AbsenceCorroboration::Unknown),
            (
                TxObservation::Fault,
                AbsenceCorroboration::CorroboratedAbsent,
            ),
        ] {
            let a = decide_tx_any(Some(raw()), None, Some(&external), absence);
            assert_eq!((a.present, a.confirmed), (None, None), "{external:?}");
            assert_eq!(a.raw_hex, Some(raw()), "raw is still served");
            assert_eq!(a.source, Some("index"));
        }
    }

    #[test]
    fn unconfirmable_requires_a_confirmed_conflicting_spender() {
        // Provably unconfirmable: an input spent by a DIFFERENT confirmed tx.
        let subject = "aa".repeat(32);
        let other = "bb".repeat(32);
        assert!(input_proves_unconfirmable(
            &subject,
            true,
            Some(true),
            Some(&other),
            Some(true)
        ));
        // Everything weaker proves NOTHING (fail toward retry):
        // spent by the subject itself (i.e. the subject IS the spender),
        for (known, spent, spender, conf) in [
            (true, Some(true), Some(subject.as_str()), Some(true)), // self-spend
            (true, Some(true), Some(other.as_str()), Some(false)),  // unconfirmed conflict
            (true, Some(true), Some(other.as_str()), None),         // confirmation unknown
            (true, Some(false), None, None),                        // unspent
            (false, Some(true), Some(other.as_str()), Some(true)),  // unverified read
            (true, None, Some(other.as_str()), Some(true)),         // spend unknown
        ] {
            assert!(
                !input_proves_unconfirmable(&subject, known, spent, spender, conf),
                "({known},{spent:?},{spender:?},{conf:?}) must not prove unconfirmable"
            );
        }
    }

    #[test]
    fn external_positive_requires_verified_raw() {
        // Verified raw in hand → positive with the raw served.
        let a = decide_tx_any(
            None,
            None,
            Some(&TxObservation::Present {
                confirmed: true,
                raw_hex: Some(raw()),
            }),
            AbsenceCorroboration::Unknown,
        );
        assert_eq!((a.present, a.confirmed), (Some(true), Some(true)));
        assert_eq!(a.raw_hex, Some(raw()));
        assert_eq!(a.source, Some("external"));

        // A bare pointer whose raw could not be verified is an honest
        // unknown — never a positive off an unverified claim.
        let a = decide_tx_any(
            None,
            None,
            Some(&TxObservation::Present {
                confirmed: true,
                raw_hex: None,
            }),
            AbsenceCorroboration::Unknown,
        );
        assert_eq!(a, TxAnyAnswer::default());
    }

    #[test]
    fn absence_requires_corroboration() {
        // WoC 404 alone → unknown (one provider's negative is never the
        // network verdict).
        let a = decide_tx_any(
            None,
            None,
            Some(&TxObservation::Absent),
            AbsenceCorroboration::Unknown,
        );
        assert_eq!(a, TxAnyAnswer::default());

        // Both 404 + healthy route → provably absent.
        let a = decide_tx_any(
            None,
            None,
            Some(&TxObservation::Absent),
            AbsenceCorroboration::CorroboratedAbsent,
        );
        assert_eq!(a.present, Some(false));
        assert_eq!(a.source, Some("external"));
    }

    #[test]
    fn faults_are_unknown() {
        let a = decide_tx_any(
            None,
            None,
            Some(&TxObservation::Fault),
            AbsenceCorroboration::CorroboratedAbsent, // even a "corroborated" absence can't rescue a WoC fault
        );
        assert_eq!(a, TxAnyAnswer::default());
        let a = decide_tx_any(None, None, None, AbsenceCorroboration::Unknown);
        assert_eq!(a, TxAnyAnswer::default());
    }

    #[test]
    fn woc_confirmations_parse() {
        assert_eq!(
            parse_woc_confirmations(&json!({"confirmations": 3})),
            Some(true)
        );
        assert_eq!(
            parse_woc_confirmations(&json!({"confirmations": 0})),
            Some(false)
        );
        // bsv-low #527 LOW-3: a body without the field is NOT "unconfirmed" — it is no claim at all (the leg faults)
        assert_eq!(parse_woc_confirmations(&json!({})), None);
        assert_eq!(
            parse_woc_confirmations(&json!({"confirmations": "3"})),
            None
        );
        assert_eq!(
            parse_woc_confirmations(&json!({"confirmations": null})),
            None
        );
    }

    /// bsv-low #606: WoC's MEMPOOL body (the keys measured live 2026-10-12: no `confirmations`) is an unconfirmed
    /// presence; a mined body keeps its answer; `{}`, a string count, a foreign txid, a missing array and a mined
    /// key without the count stay no claim. RED on `22742afd` (the leg read every such body through
    /// `parse_woc_confirmations`: `None`).
    #[test]
    fn e606_a_the_woc_mempool_body_is_an_unconfirmed_presence() {
        let t = "16c657c6".repeat(8);
        let mempool = json!({"hash": t, "locktime": 0, "size": 191, "txid": t, "version": 1, "vin": [{"txid": "aa".repeat(32), "vout": 0}], "vout": [{"value": 0.0002019, "n": 0}]});
        assert_eq!(parse_woc_tx_claim(&mempool, &t), Some(false));
        assert_eq!(
            parse_woc_tx_claim(&mempool, &t.to_ascii_uppercase()),
            Some(false)
        );
        let mut mined = mempool.clone();
        mined["blockhash"] = json!("00".repeat(32));
        mined["blockheight"] = json!(970_733);
        mined["blocktime"] = json!(1_791_800_000u64);
        mined["time"] = json!(1_791_800_000u64);
        mined["confirmations"] = json!(3);
        assert_eq!(parse_woc_tx_claim(&mined, &t), Some(true));
        let mut zero = mempool.clone();
        zero["confirmations"] = json!(0);
        assert_eq!(parse_woc_tx_claim(&zero, &t), Some(false));
        assert_eq!(parse_woc_tx_claim(&json!({}), &t), None);
        let mut s = mined.clone();
        s["confirmations"] = json!("3");
        assert_eq!(parse_woc_tx_claim(&s, &t), None);
        assert_eq!(
            parse_woc_tx_claim(&mempool, &"ee".repeat(32)),
            None,
            "a foreign txid"
        );
        let mut no_vin = mempool.clone();
        no_vin.as_object_mut().unwrap().remove("vin");
        assert_eq!(parse_woc_tx_claim(&no_vin, &t), None);
        let mut lost_count = mined.clone();
        lost_count.as_object_mut().unwrap().remove("confirmations");
        assert_eq!(
            parse_woc_tx_claim(&lost_count, &t),
            None,
            "a mined body without its count"
        );
    }

    #[test]
    fn raw_verification_binds_the_hash() {
        // A real minimal tx: version|0 inputs|0 outputs|locktime.
        let bytes = hex::decode("01000000000000000000").unwrap();
        let txid = bsv_rs::transaction::Transaction::from_binary(&bytes)
            .unwrap()
            .id();
        assert_eq!(verify_raw_bytes(&bytes, &txid), Some(hex::encode(&bytes)));
        // Wrong txid → refused.
        assert_eq!(verify_raw_bytes(&bytes, &"0".repeat(64)), None);
        // Garbage bytes → refused.
        assert_eq!(verify_raw_bytes(&[0x00, 0x01], &txid), None);
    }

    #[test]
    fn wire_body_shape() {
        let a = TxAnyAnswer {
            present: Some(true),
            confirmed: Some(true),
            height: Some(1),
            raw_hex: Some("aa".into()),
            source: Some("index"),
            unconfirmable: false,
            terminal: false,
            claimed_height: None,
            hint_source: None,
            observed_at_ms: None,
        };
        let v: serde_json::Value = serde_json::from_str(&tx_any_body("ab", &a)).unwrap();
        assert_eq!(v["txid"], "ab");
        assert_eq!(v["present"], true);
        assert_eq!(v["confirmed"], true);
        assert_eq!(v["height"], 1);
        assert!(
            v["claimedHeight"].is_null(),
            "no courier claim on an index answer"
        );
        let mut c = a.clone();
        c.claimed_height = Some(967_123);
        assert_eq!(tx_any_value("ab", &c)["claimedHeight"], 967_123);
        assert_eq!(
            parse_woc_blockheight(&serde_json::json!({"blockheight": 967123})),
            Some(967_123)
        );
        assert_eq!(
            parse_woc_blockheight(&serde_json::json!({"blockheight": 0})),
            None,
            "0 = unconfirmed"
        );
        assert_eq!(
            parse_woc_blockheight(&serde_json::json!({"blockheight": "967123"})),
            None,
            "a non-number is no claim"
        );
        assert_eq!(
            parse_woc_blockheight(&serde_json::json!({"confirmations": 3})),
            None,
            "absent"
        );
        assert_eq!(v["rawHex"], "aa");
        assert_eq!(v["source"], "index");
        assert_eq!(v["unconfirmable"], false);
        let empty: serde_json::Value =
            serde_json::from_str(&tx_any_body("ab", &TxAnyAnswer::default())).unwrap();
        assert!(empty["present"].is_null());
        assert!(empty["source"].is_null());
    }

    // ── bsv-low W-C.3 (2026-09-09/10): the batched, index-only route ──

    fn mined() -> TxAnyAnswer {
        TxAnyAnswer {
            present: Some(true),
            confirmed: Some(true),
            height: Some(965_000),
            raw_hex: Some(raw()),
            source: Some("index"),
            unconfirmable: false,
            terminal: false,
            claimed_height: None,
            hint_source: None,
            observed_at_ms: None,
        }
    }

    #[test]
    fn parse_txids_lowercases_dedupes_bounds_and_refuses_any_malformed_item() {
        let a = "ab".repeat(32);
        let b = "cd".repeat(32);
        assert_eq!(
            parse_txids(&format!("{},{a},{b},,", a.to_uppercase())).unwrap(),
            vec![a.clone(), b.clone()]
        );
        assert!(parse_txids("").unwrap_err().contains("empty"));
        assert!(parse_txids(",,").unwrap_err().contains("empty"));
        assert!(parse_txids("abcd").unwrap_err().contains("malformed txid"));
        assert!(parse_txids(&format!("{a},zz"))
            .unwrap_err()
            .contains("malformed txid"));
        let fifty: Vec<String> = (0..50).map(|i| format!("{:064x}", i + 1)).collect();
        assert_eq!(parse_txids(&fifty.join(",")).unwrap().len(), 50);
        let mut dup = fifty.clone();
        dup.push(fifty[0].clone());
        assert_eq!(parse_txids(&dup.join(",")).unwrap().len(), 50);
        let mut over = fifty;
        over.push(format!("{:064x}", 99));
        assert!(parse_txids(&over.join(","))
            .unwrap_err()
            .contains("too many txids"));
    }

    #[test]
    fn the_batched_entry_is_the_single_body_and_unknowns_stay_apart_with_reasons() {
        let a = "ab".repeat(32);
        let u = "ee".repeat(32);
        let f = "ff".repeat(32);
        let body: serde_json::Value = serde_json::from_str(&tx_any_batch_body(
            &[(a.clone(), mined())],
            &[(u.clone(), "index-miss"), (f.clone(), "index-fault")],
        ))
        .unwrap();
        let single: serde_json::Value = serde_json::from_str(&tx_any_body(&a, &mined())).unwrap();
        assert_eq!(body["answers"][&a], single);
        assert!(
            body["answers"].get(&u).is_none(),
            "an unknown txid is NOT in answers"
        );
        assert_eq!(body["unknown"], json!([u, f]));
        assert_eq!(body["reasons"][&u], json!("index-miss"));
        assert_eq!(body["reasons"][&f], json!("index-fault"));
    }

    /// The equivalence the batch rests on: an index HIT is answered by the very
    /// call the single route makes for an index hit; anything else is not
    /// answered at all (never a guess, never the external leg).
    #[test]
    fn the_batch_answers_an_index_hit_exactly_as_the_single_route_and_nothing_else() {
        let single = decide_tx_any(Some(raw()), Some(7), None, AbsenceCorroboration::Unknown);
        assert_eq!(
            batch_index_answer(Some(raw()), Some(7)),
            Some(single.clone())
        );
        assert_eq!(single.present, Some(true));
        assert_eq!(single.confirmed, Some(true));
        assert_eq!(
            batch_index_answer(Some(raw()), None),
            None,
            "a proofless row is not decided"
        );
        assert_eq!(batch_index_answer(None, Some(7)), None);
        assert_eq!(batch_index_answer(None, None), None);
    }

    /// The batched index leg's only real logic: a served, decodable row is a
    /// hit (final at its table); an undecodable row and an unserved txid fall
    /// through; a duplicate row never double-counts.
    #[test]
    fn fold_index_rows_hits_are_final_and_everything_else_falls_through() {
        let a = "aa".repeat(32);
        let b = "bb".repeat(32);
        let c = "cc".repeat(32);
        let extract = |beef: &str, txid: &str, pv: bool| -> Option<(String, Option<u64>)> {
            if beef == "bad" {
                return None;
            }
            Some((format!("raw-{txid}"), if pv { Some(1) } else { None }))
        };
        let served = vec![
            (a.clone(), Some("good".to_string()), true),
            (b.clone(), Some("bad".to_string()), true),
            (a.clone(), Some("good".to_string()), false), // a duplicate row
            (c.clone(), None, true),                      // served without bytes
        ];
        let chunk = vec![a.clone(), b.clone(), c.clone(), "dd".repeat(32)];
        let (resolved, unresolved) = fold_index_rows(&served, &chunk, &extract);
        assert_eq!(resolved, vec![(a.clone(), format!("raw-{a}"), Some(1))]);
        assert_eq!(unresolved, vec![b, c, "dd".repeat(32)]);
    }

    #[test]
    fn the_batched_index_sql_carries_one_mark_per_txid_and_the_byte_bound() {
        let sql = tx_any_index_leg_batch_sql("pot_beefs", "proof_verified", 3);
        assert_eq!(sql.matches('?').count(), 3);
        assert!(sql.contains("length(beef) <= 262144"));
        assert!(sql.contains("FROM pot_beefs"));
        assert!(tx_any_index_leg_batch_sql("transactions", "has_proof", 1)
            .contains("has_proof AS proofVerified"));
    }

    /// bsv-low #868: the three new readers over the probe's recorded bodies, verbatim
    /// (`tests/fixtures/courier_probe_868.json`).
    #[test]
    fn c868_the_presence_readers_read_the_recorded_bodies() {
        let v: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/courier_probe_868.json")).unwrap();
        let rec = |k: &str| {
            let b = &v["bodies"][k];
            let url = b["url"].as_str().unwrap();
            (
                u16::try_from(b["status"].as_u64().unwrap()).unwrap(),
                b["body"].as_str().unwrap().to_string(),
                url.rsplit('/').next().unwrap().to_string(),
            )
        };
        let json = |b: &str| serde_json::from_str::<serde_json::Value>(b).unwrap();
        for (k, want) in [
            ("bb_tx_unmined", Some((false, None))),
            ("bb_tx_flip_unmined", Some((false, None))),
            ("bb_tx_mined", Some((true, Some(972_476)))),
            (
                "bb_tx_mined_with_confirmations",
                Some((true, Some(972_341))),
            ),
            ("bb_tx_flip_mined", Some((true, Some(972_477)))),
        ] {
            let (status, body, txid) = rec(k);
            assert_eq!(status, 200);
            assert_eq!(
                parse_bananablocks_tx_claim(&json(&body), &txid),
                want,
                "{k}"
            );
            assert_eq!(
                parse_bananablocks_tx_claim(&json(&body), &"00".repeat(32)),
                None,
                "{k}: another txid's body"
            );
            let mut unknown = json(&body);
            unknown["confirmation_unknown"] = serde_json::json!(true);
            assert_eq!(parse_bananablocks_tx_claim(&unknown, &txid), None, "{k}");
        }
        let (status, body, _) = rec("bb_tx_not_found");
        assert!(bananablocks_tx_not_found(status, body.as_bytes()));
        assert!(!bananablocks_tx_not_found(404, b""));
        assert!(!bananablocks_tx_not_found(429, body.as_bytes()));
        let (status, body, _) = rec("bitails_tx_not_found");
        assert!(
            !bananablocks_tx_not_found(status, body.as_bytes()),
            "Bitails' 404 body"
        );
        for (k, want) in [
            ("bitails_tx_unmined", Some((false, None))),
            ("bitails_tx_mined", Some((true, Some(972_476)))),
        ] {
            let (_, body, txid) = rec(k);
            assert_eq!(parse_bitails_tx_presence(&json(&body), &txid), want, "{k}");
        }
        // the WoC-style mirror is not this reader's body: WoC's own claim reader is (its keys, no `confirmed`)
        assert_eq!(
            parse_bananablocks_tx_claim(
                &serde_json::json!({"txid": "ab".repeat(32), "vin": [], "vout": []}),
                &"ab".repeat(32)
            ),
            None
        );
        assert_eq!(
            courier_rung_counter("bananablocks", CourierRungOutcome::Present),
            "tx_any_courier_bananablocks_present_total"
        );
    }
}
