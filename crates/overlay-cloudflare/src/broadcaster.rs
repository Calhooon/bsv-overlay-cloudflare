//! Worker-side broadcasters — uses Cloudflare Workers Fetch API to propagate
//! transactions to SHIP peers and to the BSV network via ARC.

use async_trait::async_trait;
use overlay_engine::broadcaster::{ArcBroadcaster, Broadcaster};
use overlay_engine::types::TaggedBEEF;

/// Broadcaster implementation using Cloudflare Workers `Fetch` API.
///
/// POSTs the BEEF bytes to `{host_url}/submit` with appropriate headers, with
/// no time bound of its own on the request.
///
/// Deprecated since 0.5.1: the Worker's engine is no longer handed it. An
/// engine handed a peer poster posts inside `Engine::submit`, before the
/// admission is written; the Worker propagates after its response instead,
/// through the mainnet fan-out (`mainnet_fanout.rs`). It is kept, unchanged,
/// because a patch release removes no public item, and goes at the next
/// breaking release.
#[deprecated(
    since = "0.5.1",
    note = "the Worker's engine is no longer handed a peer poster; this posts with no time bound inside Engine::submit, before the write; the mainnet fan-out (mainnet_fanout.rs) propagates after the response; removed at the next breaking release"
)]
pub struct WorkerBroadcaster;

#[async_trait(?Send)]
#[expect(
    deprecated,
    reason = "the deprecated type's own trait impl: rustc reads an impl of a deprecated type in its own crate as a use of it"
)]
impl Broadcaster for WorkerBroadcaster {
    async fn broadcast_to_host(
        &self,
        host_url: &str,
        tagged_beef: &TaggedBEEF,
    ) -> Result<(), String> {
        let url = format!("{}/submit", host_url.trim_end_matches('/'));

        let topics_json = serde_json::to_string(&tagged_beef.topics).map_err(|e| e.to_string())?;

        // Build the request
        let mut init = worker::RequestInit::new();
        init.with_method(worker::Method::Post);

        let headers = worker::Headers::new();
        let _ = headers.set("Content-Type", "application/octet-stream");
        let _ = headers.set("X-Topics", &topics_json);
        init.with_headers(headers);

        // Convert BEEF bytes to a Uint8Array for the body
        let uint8_array = js_sys::Uint8Array::from(tagged_beef.beef.as_slice());
        init.with_body(Some(uint8_array.into()));

        let request = worker::Request::new_with_init(&url, &init)
            .map_err(|e| format!("Failed to create request: {e}"))?;

        let response = worker::Fetch::Request(request)
            .send()
            .await
            .map_err(|e| format!("Fetch to {url} failed: {e}"))?;

        let status = response.status_code();
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!("Peer {url} returned HTTP {status}"))
        }
    }
}

// ============================================================================
// ARC Broadcaster — network broadcast to miners via TAAL's ARC API
// ============================================================================

/// ARC broadcaster using Cloudflare Workers `Fetch` API.
///
/// POSTs the raw transaction (JSON `{ "rawTx": "<hex>" }`) to ARC's `/v1/tx`
/// endpoint, matching the TS SDK's `ARC.broadcast()` format.
pub struct WorkerArcBroadcaster {
    api_key: String,
}

impl WorkerArcBroadcaster {
    /// ARC mainnet endpoint.
    const ARC_URL: &'static str = "https://arc.taal.com";

    /// Create a new ARC broadcaster with the given TAAL API key.
    pub fn new(api_key: String) -> Self {
        Self { api_key }
    }
}

/// ARC `/v1/tx` JSON response.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArcResponse {
    #[serde(default)]
    txid: String,
    #[serde(default)]
    tx_status: String,
    #[serde(default)]
    extra_info: String,
}

/// admit-fast: what ONE live Arcade look says about a fast-admitted subject
/// (the pending watch's input; [`ArcadeBroadcaster::witness_look`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WitnessLook {
    /// SEEN_ON_NETWORK or better: the network holds it (the #371 bar). The second member is Arcade's own stamp
    /// of that status in ms (its `timestamp`, `None` when absent or unreadable; bsv-low #621).
    Seen(String, Option<i64>),
    /// REJECTED / DOUBLE_SPEND_ATTEMPTED (status, extra_info): the evidence
    /// check decides, never this look alone.
    Fatal(String, String),
    /// bsv-low #836: Arcade's REJECTED that names TX_LOCK_TIME (35): held, not final (the word, Arcade's text and
    /// what the text says, its peer's height a hint). No evidence check, no eviction while the chain's bound holds
    /// ([`bound_witness_look`]): the watch keeps looking and ends with the subject unlatched.
    NotFinal(String, String, crate::door_words::NotFinal),
    /// An orphan view: Arcade cannot see the parents; a verdict neither way.
    Orphan(String),
    /// A lifecycle status below SEEN: keep watching.
    Pending(String),
    /// Arcade does not know it, answered about something else, or faulted.
    Unknown,
}

/// PURE: one live Arcade word (the subject's, its txid already matched) as the pending watch's look. A REJECTED
/// that names TX_LOCK_TIME (35) is `NotFinal` (bsv-low #836), never `Fatal`: the watch runs no evidence check on it.
pub(crate) fn witness_look_of(
    tx_status: String,
    extra_info: String,
    timestamp: Option<&str>,
) -> WitnessLook {
    match classify_arcade_status(&tx_status) {
        GateVerdict::Reached => WitnessLook::Seen(
            tx_status,
            timestamp.and_then(crate::proof_fetcher::rfc3339_utc_ms),
        ),
        GateVerdict::Fatal => match crate::door_words::lock_time_not_final(&tx_status, &extra_info)
        {
            Some(nf) => WitnessLook::NotFinal(tx_status, extra_info, nf),
            None => WitnessLook::Fatal(tx_status, extra_info),
        },
        GateVerdict::Orphan => WitnessLook::Orphan(tx_status),
        GateVerdict::Pending => WitnessLook::Pending(tx_status),
    }
}

/// PURE (bsv-low #836 fold, the lens's M1): the watch's look under the chain's bound: a `NotFinal` past it
/// (`door_words::not_final_holds`) is Arcade's `Fatal` word again, and the watch runs its evidence check; every other
/// look is itself.
pub(crate) fn bound_witness_look(look: WitnessLook, bound: &crate::door_words::LockBound) -> WitnessLook {
    match look {
        WitnessLook::NotFinal(status, extra, nf) if !crate::door_words::not_final_holds(&nf, bound) => {
            WitnessLook::Fatal(status, extra)
        }
        look => look,
    }
}

/// The classified outcome of one ARC broadcast attempt (broadcast-gated
/// submit, bsv-low overlay-first 2026-07-17).
///
/// The three-way split is load-bearing for the gate:
/// - `Accepted` → the network took the tx (admit may proceed);
/// - `Rejected` → the network DEFINITIVELY refused it (admit must NOT proceed,
///   and no other broadcaster should be tried — a real rejection is not a
///   transport problem);
/// - transport/parse trouble is the `Err(String)` of [`arc_verdict`]'s caller
///   (retryable against a fallback broadcaster).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArcOutcome {
    /// The tx was taken, by the verdict's own bar and never by an answer's free
    /// text; carries ARC's txid.
    Accepted(String),
    /// Network definitively rejected the tx; carries the reason.
    Rejected(String),
    /// bsv-low #397 — accepted SYNCHRONOUSLY by Arcade (validated + queued)
    /// but not yet WITNESSED as seen: the status tracker was slow past the
    /// grace window and the corroborator could not decide either way. Only
    /// ever produced for a subject whose ancestry is PROVEN (single-leg —
    /// `has_unproven_ancestry` false): a 0-conf-ancestry subject keeps the
    /// #267 two-witness bar and refuses instead. The caller ADMITS (the
    /// synchronous validation caught every genuine-invalidity class; the
    /// tracker lagging must not read as the network refusing) but must NOT
    /// latch `network_seen` — the SEEN witness arrives via the background
    /// re-checks / #371 latch / reconcile, and money views stay gated on it.
    ///
    /// From [`arc_verdict`] and [`corroborator_verdict`] it is a RECEIPT: the
    /// answer's free text reads "already known" ([`already_known`]) and no
    /// typed status word says so. A receipt is no accept and no refusal, and
    /// it names no broadcaster for the `network_seen` latch.
    AcceptedPending(String),
}

/// A hex run this long is a txid / script / BEEF blob, i.e. RANDOM DATA — not
/// status text. `already_known` is applied to non-2xx ARC bodies that ECHO the
/// subject txid, and a txid is 64 chars of uniformly random hex, so an
/// all-DIGIT needle like the `257` node code occurs in it by chance (measured
/// on bsv-low's own ledger: 6 of 158 real txids contain "257" — 3.8%, ~1 in
/// 26). See bsv-low #212.
const MIN_HEX_RUN: usize = 8;

/// Is `b` a regex `\w` byte (`[A-Za-z0-9_]`)? — mirrors JS `\b` semantics.
fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Replace every run of ≥[`MIN_HEX_RUN`] hex chars with a SPACE (never "", so
/// the strip can't splice two fragments into a keyword). None of the alpha
/// needles below can survive inside hex anyway — `k`, `l`, `m`, `n`, `o`, `r`,
/// `s`, `w`, `y` are not hex digits — so this only removes random data.
fn strip_long_hex_runs(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut run = String::new();
    for c in s.chars() {
        if c.is_ascii_hexdigit() {
            run.push(c);
            continue;
        }
        if run.len() >= MIN_HEX_RUN {
            out.push(' ');
        } else {
            out.push_str(&run);
        }
        run.clear();
        out.push(c);
    }
    if run.len() >= MIN_HEX_RUN {
        out.push(' ');
    } else {
        out.push_str(&run);
    }
    out
}

/// Words that DECLARE a status code, i.e. the only tokens that may introduce a
/// bare `257`. Kept as SHORT as the true-positive corpus allows — every extra
/// marker is another way to say "already known" to a number in prose.
///
/// Dropped deliberately: `arc`/`rpc`/`status` (nothing needs them) and
/// `reject`/`rejected` — the latter are live false-positive surface, because
/// `routes.rs` wraps every refusal as `network rejected: {reason}` and one
/// reason is `{txStatus} {extraInfo}` = `REJECTED {extraInfo}`, so an extraInfo
/// merely BEGINNING with a number would put a bare `257` right after
/// "rejected". Mirrors the client's `CODE_257_MARKED` alternation exactly.
const CODE_MARKERS: &[&str] = &["returned", "error", "code"];

/// `needle` present as a whole word (JS `\b<needle>\b`). Inside a txid the
/// digits sit between hex word-chars, so a bounded match cannot fire.
fn contains_word(hay: &str, needle: &str) -> bool {
    let bytes = hay.as_bytes();
    let n = needle.len();
    let mut from = 0usize;
    while let Some(i) = hay[from..].find(needle) {
        let at = from + i;
        let before_ok = at == 0 || !is_word_byte(bytes[at - 1]);
        let end = at + n;
        let after_ok = end >= bytes.len() || !is_word_byte(bytes[end]);
        if before_ok && after_ok {
            return true;
        }
        // `needle` is ASCII, so `at + 1` is always a char boundary.
        from = at + 1;
    }
    false
}

/// Is `257` present as the already-known STATUS CODE (as opposed to an
/// incidental NUMBER in prose)? — the #212 residual. Exact mirror of the
/// client's `code257` in `bsv-low` `app/src/lib/broadcast.ts`.
///
/// 257 is the node's `txn-already-known` reject code and the only needle with
/// no alpha content — which is precisely why it is dangerous: it is also an
/// ordinary number a rejection body can quote. All three of these are REAL,
/// plausible ARC rejection shapes that a bare `\b257\b` called "already known":
///   {"detail":"Fee too low","extraInfo":"minimum expected fee is 257 sat, …"}
///   {"detail":"Unlocking scripts not valid","extraInfo":"script evaluated false at op 257"}
///   nLockTime 257 not satisfied
///
/// WHICH WAY TO FAIL — the two errors are NOT symmetric, so this is biased on
/// purpose. A FALSE POSITIVE reads a definitive network rejection as a
/// receipt (the #212 bug, when a receipt was still an accept): a submit can
/// then go on as pending where it should have been refused. A FALSE
/// NEGATIVE makes a redundant re-broadcast look
/// like a failure: the caller retries an idempotent step, costing a retry and
/// nothing else. Where the evidence is ambiguous, take the false NEGATIVE.
///
/// A code appears in exactly three dresses; nothing else counts:
///  1. WHOLE FIELD — 257 is the entire value, no other word content;
///  2. QUOTED VALUE — `"257"` / `'257'`, the JSON dress of (1);
///  3. MARKER-ADJACENT — a [`CODE_MARKERS`] word immediately precedes it with
///     only 1–4 non-word chars between (`code 257`, `(code 257)`,
///     `arc error 257`, `node returned 257`).
///
/// In the prose counter-examples the preceding word is `is` / `op` /
/// `nlocktime` — never a marker, never quoted, never the whole field.
fn code_257(t: &str) -> bool {
    let bytes = t.as_bytes();
    // 1. WHOLE FIELD: JS `/^\W*257\W*$/` — trimming non-word chars off both
    //    ends leaves exactly "257".
    if t.trim_matches(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) == "257" {
        return true;
    }
    // 2. QUOTED VALUE: JS `/["']257["']/`.
    if t.contains("\"257\"") || t.contains("'257'") {
        return true;
    }
    // 3. MARKER-ADJACENT: JS
    //    `/(^|[^0-9a-z_])(?:returned|error|code)[^0-9a-z_]{1,4}257([^0-9a-z_]|$)/`.
    let mut from = 0usize;
    while let Some(i) = t[from..].find("257") {
        let at = from + i;
        from = at + 1; // "257" is ASCII, so at+1 is always a char boundary.
                       // Word boundaries around the digits (a longer number is not the code).
        if at > 0 && is_word_byte(bytes[at - 1]) {
            continue;
        }
        let end = at + 3;
        if end < bytes.len() && is_word_byte(bytes[end]) {
            continue;
        }
        // Walk back over 1..=4 non-word separator bytes (the regex quantifier).
        let mut j = at;
        let mut seps = 0usize;
        while j > 0 && seps < 4 && !is_word_byte(bytes[j - 1]) {
            j -= 1;
            seps += 1;
        }
        if seps == 0 {
            continue;
        }
        // Byte comparison, never `&t[..j]`: `j` can land mid-UTF-8 (a
        // continuation byte is non-word), and slicing there would PANIC.
        for marker in CODE_MARKERS {
            let m = marker.as_bytes();
            if j >= m.len() && &bytes[j - m.len()..j] == m {
                let start = j - m.len();
                if start == 0 || !is_word_byte(bytes[start - 1]) {
                    return true;
                }
            }
        }
    }
    false
}

/// Does this free text READ as "the network already has this exact tx"
/// (mirrors the bsv-low client's `alreadyKnown`, incl. the literal 257
/// txn-already-known node code)? Text is never a node's word: the two verdicts
/// below answer it with a RECEIPT ([`ArcOutcome::AcceptedPending`]), never an
/// accept.
/// NEGATED forms are stripped first: "unknown"/"unseen"/"not seen" are failures.
/// An ORPHAN dress is never already-known (bsv-low #652): `SEEN_IN_ORPHAN_MEMPOOL` carries `seen`, and an orphan
/// view says the network does NOT hold the parents (the client's `isOrphanDress`, #267).
///
/// bsv-low #212, belt AND braces on a money path — a false positive here turns
/// a DEFINITIVE network rejection into a receipt:
///  1. long hex runs are stripped first, so an echoed txid cannot supply a
///     needle;
///  2. the numeric node code must appear as a CODE and not as a number in prose
///     ([`code_257`]) — and each of its three dresses is word-bounded, so it
///     could not fire from inside a txid even if step 1 were bypassed.
///
/// The alpha needles stay unbounded on purpose — bounding would MISS the real
/// `ARC_ALREADY_KNOWN` / `already_known` dress (`_` is a word char). `mined` is
/// the ONE exception: it is WORD-BOUNDED here to match the client's
/// `\bmined\b`. Unbounded (as this was) `MINED_IN_STALE_BLOCK` read as
/// "already known", so a non-2xx stale-block body missed the transient `Err`
/// finding 6 requires — and so did any body containing `undetermined` /
/// `examined`. That was a real
/// TS/Rust divergence AND a false positive in the money-visible direction.
///
/// This function is a character-for-character mirror of the bsv-low client's
/// `alreadyKnown` (`app/src/lib/broadcast.ts`); the two test suites share one
/// corpus and both must agree on every case in it.
pub(crate) fn already_known(s: &str) -> bool {
    let stripped = strip_long_hex_runs(&s.to_lowercase());
    // bsv-low #652: the orphan guard, then the `not seen` neutralization (the non-2xx arm had neither)
    if stripped.contains("orphan") {
        return false;
    }
    known_needle(&stripped.replace("not seen", " "))
}

/// The belt before bsv-low #652 (no orphan guard, no `not seen`): what a client mirror not yet carrying #652 reads
/// as already-known. [`terminal_refusal_reason`] keeps a detail only when THIS reads false, so no mirror version
/// can read the refusal it carries as a success.
fn already_known_without_the_652_guards(s: &str) -> bool {
    known_needle(&strip_long_hex_runs(&s.to_lowercase()))
}

/// The needles over lowercased, hex-stripped text, its negated forms neutralized.
fn known_needle(stripped: &str) -> bool {
    let t = stripped.replace("unknown", " ").replace("unseen", " ");
    t.contains("already")
        || t.contains("known")
        || contains_word(&t, "mined")
        || t.contains("seen")
        || code_257(&t)
}

/// PURE: classify one ARC HTTP response into accept / reject / transport
/// trouble (adversarial review 2026-07-17, finding 1 — the classification is
/// LOAD-BEARING: a definitive rejection refuses admission with NO fallback, so
/// only ARC's actual PER-TX verdict class may land there):
/// - free text that reads "already known/mined" → `AcceptedPending`, a receipt
///   (a redundant re-broadcast is no failure, and text is no accept);
/// - HTTP 460–479 (ARC's per-tx validation codes: 460 malformed, 461 unlock
///   invalid, 462/463/464, 465 fee floor, 473…) and 2xx-with-error-`txStatus`
///   → `Rejected` (definitive — a second broadcaster would say the same);
/// - EVERYTHING else non-2xx — 401/403 (a rotated/expired key), 404/405 (a
///   gateway misroute), 400, 429, 5xx — is TRANSPORT trouble (`Err`): the
///   caller tries the fallback host, and the client keeps its direct path.
///   `MINED_IN_STALE_BLOCK` is transient (reorged txs normally re-mine) —
///   transport, never a definitive refusal (finding 6).
pub fn arc_verdict(status: u16, body: &str) -> Result<ArcOutcome, String> {
    if (200..300).contains(&status) {
        // 2xx: the JSON txStatus is the verdict.
        let arc_resp: ArcResponse = match serde_json::from_str(body) {
            Ok(r) => r,
            Err(e) => return Err(format!("unparseable ARC response: {e} — body: {body}")),
        };
        let error_statuses = ["DOUBLE_SPEND_ATTEMPTED", "REJECTED", "INVALID", "MALFORMED"];
        let upper_status = arc_resp.tx_status.to_uppercase();
        let is_orphan = arc_resp.extra_info.to_uppercase().contains("ORPHAN")
            || upper_status.contains("ORPHAN");
        if error_statuses.iter().any(|s| upper_status == *s) || is_orphan {
            // A redundant re-broadcast dressed as an error: a receipt.
            if already_known(&arc_resp.extra_info) {
                return Ok(ArcOutcome::AcceptedPending(arc_resp.txid));
            }
            return Ok(ArcOutcome::Rejected(
                format!("{} {}", arc_resp.tx_status, arc_resp.extra_info)
                    .trim()
                    .to_string(),
            ));
        }
        if upper_status == "MINED_IN_STALE_BLOCK" {
            return Err(format!("ARC transient: {upper_status}"));
        }
        return Ok(ArcOutcome::Accepted(arc_resp.txid));
    }
    // Non-2xx whose text reads already-known/mined: a receipt.
    if already_known(body) {
        let txid = serde_json::from_str::<ArcResponse>(body)
            .map(|r| r.txid)
            .unwrap_or_default();
        return Ok(ArcOutcome::AcceptedPending(txid));
    }
    if (460..480).contains(&status) {
        return Ok(ArcOutcome::Rejected(format!("ARC HTTP {status}: {body}")));
    }
    Err(format!("ARC HTTP {status}: {body}"))
}

#[cfg(all(test, not(target_arch = "wasm32")))]
thread_local! {
    /// The transactions (hex) a native test's passes posted.
    pub(crate) static TEST_POSTED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The native tests' ARC: keeps what it is posted and accepts it.
#[cfg(all(test, not(target_arch = "wasm32")))]
async fn post_arc_raw(_: &str, _: Option<&str>, tx_hex: &str) -> Result<(u16, String), String> {
    TEST_POSTED.with(|posted| posted.borrow_mut().push(tx_hex.to_string()));
    Ok((
        200,
        r#"{"txid":"","txStatus":"SEEN_ON_NETWORK","extraInfo":""}"#.into(),
    ))
}

/// One raw `{ "rawTx": <hex> }` POST to an ARC-compatible `/v1/tx`, returning
/// `(http_status, body)`. `Err` is transport-only (fetch/DNS/connect failure);
/// the HTTP verdict is the CALLER's to classify ([`arc_verdict`] for the
/// primary gate, [`corroborator_verdict`] for the #214 corroboration leg).
/// `api_key: None` posts keyless (GorillaPool).
#[cfg(not(all(test, not(target_arch = "wasm32"))))]
async fn post_arc_raw(
    base_url: &str,
    api_key: Option<&str>,
    tx_hex: &str,
) -> Result<(u16, String), String> {
    let url = format!("{}/v1/tx", base_url.trim_end_matches('/'));
    let body = serde_json::json!({ "rawTx": tx_hex }).to_string();

    let mut init = worker::RequestInit::new();
    init.with_method(worker::Method::Post);
    let headers = worker::Headers::new();
    let _ = headers.set("Content-Type", "application/json");
    if let Some(key) = api_key {
        let _ = headers.set("Authorization", &format!("Bearer {key}"));
    }
    init.with_headers(headers);
    init.with_body(Some(worker::wasm_bindgen::JsValue::from_str(&body)));

    let request = worker::Request::new_with_init(&url, &init)
        .map_err(|e| format!("Failed to create ARC request: {e}"))?;
    let mut response = worker::Fetch::Request(request)
        .send()
        .await
        .map_err(|e| format!("ARC fetch {url} failed: {e}"))?;
    let status = response.status_code();
    let text = response
        .text()
        .await
        .unwrap_or_else(|_| String::from("<no body>"));
    Ok((status, text))
}

/// One raw `{ "rawTx": <hex> }` POST to an ARC-compatible `/v1/tx`, returning
/// the classified verdict. `api_key: None` posts keyless (GorillaPool).
async fn post_arc_tx(
    base_url: &str,
    api_key: Option<&str>,
    tx_hex: &str,
) -> Result<ArcOutcome, String> {
    let (status, text) = post_arc_raw(base_url, api_key, tx_hex).await?;
    arc_verdict(status, &text)
}

/// GorillaPool's keyless ARC endpoint — the same fallback the bsv-low client
/// proxy uses. Tried only on TRANSPORT trouble, never after a real rejection.
const GORILLAPOOL_ARC_URL: &str = "https://arc.gorillapool.io";

/// Broadcast one Extended-Format (or raw) tx hex with TAAL-then-GorillaPool
/// transport fallback. A DEFINITIVE rejection from either host short-circuits
/// (no second opinion shopping — the gate must refuse); only transport
/// trouble falls through. `Err` = both transports failed (caller: 502).
pub async fn broadcast_tx_hex_gated(
    taal_api_key: Option<&str>,
    tx_hex: &str,
) -> Result<ArcOutcome, String> {
    let taal_err = match post_arc_tx(WorkerArcBroadcaster::ARC_URL, taal_api_key, tx_hex).await {
        Ok(outcome) => return Ok(outcome),
        Err(e) => e,
    };
    worker::console_log!(
        "broadcast-gated: TAAL transport trouble ({taal_err}); trying GorillaPool"
    );
    match post_arc_tx(GORILLAPOOL_ARC_URL, None, tx_hex).await {
        Ok(outcome) => Ok(outcome),
        Err(gp_err) => Err(format!("taal: {taal_err}; gorillapool: {gp_err}")),
    }
}

// ============================================================================
// #214 corroboration — Arcade's REJECTED is never authoritative uncorroborated
// ============================================================================
//
// Mainnet ground truth (bsv-low #214, 2026-07-20/21): Arcade-v2-us-1's
// validator view went STALE. It async-REJECTED (`PROCESSING (4)`) txs that
// TAAL accepted as SEEN within seconds and that MINED in block 958776; the
// REJECTED verdict was STICKY (persisted ≥28 min, across 3 blocks, `GET /tx`
// still REJECTED for a 3-conf tx) and CASCADED ("parent rejected") to every
// descendant, while its /health reported healthy throughout. No timing / wait /
// co-delivery strategy can outlast that (the full-batch rung already
// co-delivers and failed every attempt), so before the exhausted ladder is
// allowed to become a DEFINITIVE 422 refusal, a SECOND independent broadcaster
// (TAAL → GorillaPool) must corroborate the rejection. The #192/#193 invariant
// is untouched: admission still requires a REAL network accept — just not
// specifically Arcade's word for it.

/// PURE (#214): STRICT accept semantics for the corroborating broadcaster.
///
/// This deliberately does NOT reuse [`arc_verdict`]'s accept arm: `arc_verdict`
/// treats ANY parseable 2xx with a non-error `txStatus` (including `RECEIVED`,
/// `STORED`, or an empty string) as `Accepted`, which is fine for a primary
/// gate that ALSO polls, but a corroborator's word overrides another
/// broadcaster's explicit REJECTED — a 200-shaped ack without a real
/// network-accept marker must NOT do that. The bar is the SAME one the primary
/// Arcade gate uses: `txStatus` rank ≥ `ARCADE_GATE_STATUS`
/// (`SEEN_ON_NETWORK`; ARC and Arcade share the status vocabulary), read from
/// the typed field of a 2xx answer and from nowhere else.
///
/// The contract (mirrors [`arc_verdict`]'s):
/// - `Ok(Accepted)` — a REAL network accept: `txStatus` ≥ SEEN_ON_NETWORK
///   (SEEN/SEEN_MULTIPLE/MINED/IMMUTABLE);
/// - `Ok(AcceptedPending)` — a RECEIPT: free text that reads "already known"
///   ([`already_known`]) in a non-2xx answer or beside a typed refusal. It
///   names no latch; where Arcade accepted the bytes the subject is admitted
///   pending, everywhere else it decides nothing ([`receipt_decides_nothing`]);
/// - `Ok(Rejected)` — a definitive per-tx refusal: 2xx error `txStatus`
///   (REJECTED/DOUBLE_SPEND_ATTEMPTED/INVALID/MALFORMED) or HTTP 460–479;
/// - `Err` — transport trouble OR an INCONCLUSIVE answer (sub-SEEN status,
///   unparseable body, ORPHAN view). Inconclusive is grouped with transport on
///   purpose: it neither confirms nor refutes Arcade's rejection, and the
///   fail direction must be an honest 502 ("unavailable"), never a false 422
///   ("refused") — the client's direct-ARC fallback keeps money moving.
///
/// ORPHAN is classified INCONCLUSIVE here (unlike [`arc_verdict`], which
/// rejects it): "I cannot see the parent" is exactly the stale-view failure
/// mode this corroboration exists to catch, not a script/fee refusal of the
/// subject — an orphan answer must never CONFIRM another provider's REJECTED.
///
/// A 2xx body that is JSON but not an object is a fault too (`Err`).
pub fn corroborator_verdict(status: u16, body: &str) -> Result<ArcOutcome, String> {
    corroborator_read(status, body).1
}

/// PURE: the ONE parse of a corroborator's answer: the txid it names (empty when it names none) and its verdict
/// ([`corroborator_verdict`]), both from the same reading of the body.
fn corroborator_read(status: u16, body: &str) -> (String, Result<ArcOutcome, String>) {
    if (200..300).contains(&status) {
        return match serde_json::from_str::<ArcResponse>(body) {
            // serde reads a struct from an array too: only an object names its fields
            Ok(_) if !body.trim_start().starts_with('{') => (
                String::new(),
                Err("corroborator: 2xx body is not a JSON object — inconclusive".to_string()),
            ),
            Ok(r) => (r.txid.clone(), corroborator_typed_verdict(r)),
            Err(e) => (
                String::new(),
                Err(format!("corroborator: unparseable 2xx body: {e} — {body}")),
            ),
        };
    }
    let named = serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get("txid")?.as_str().map(str::to_string))
        .unwrap_or_default();
    // Non-2xx whose text reads already-known/mined: a receipt, never the
    // network's word.
    let verdict = if already_known(body) {
        Ok(ArcOutcome::AcceptedPending(named.clone()))
    } else if (460..480).contains(&status) {
        Ok(ArcOutcome::Rejected(format!("ARC HTTP {status}: {body}")))
    } else {
        Err(format!("corroborator: ARC HTTP {status}: {body}"))
    };
    (named, verdict)
}

/// PURE: [`corroborator_verdict`]'s 2xx arm, over the parsed answer.
fn corroborator_typed_verdict(arc_resp: ArcResponse) -> Result<ArcOutcome, String> {
    let upper_status = arc_resp.tx_status.to_uppercase();
    let is_orphan =
        arc_resp.extra_info.to_uppercase().contains("ORPHAN") || upper_status.contains("ORPHAN");
    if is_orphan {
        return Err(format!(
            "corroborator: orphan view (inconclusive): {} {}",
            arc_resp.tx_status, arc_resp.extra_info
        ));
    }
    let error_statuses = ["DOUBLE_SPEND_ATTEMPTED", "REJECTED", "INVALID", "MALFORMED"];
    if error_statuses.iter().any(|s| upper_status == *s) {
        // A redundant re-broadcast dressed as an error: a receipt.
        if already_known(&arc_resp.extra_info) {
            return Ok(ArcOutcome::AcceptedPending(arc_resp.txid));
        }
        return Ok(ArcOutcome::Rejected(
            format!("{} {}", arc_resp.tx_status, arc_resp.extra_info)
                .trim()
                .to_string(),
        ));
    }
    // THE accept gate: the corroborator's own network-accept marker, the
    // same bar as the primary Arcade gate. MINED_IN_STALE_BLOCK, RECEIVED,
    // STORED, ACCEPTED_BY_NETWORK, empty and unknown statuses all rank
    // below it → inconclusive.
    if arcade_status_rank(&upper_status) >= arcade_status_rank(ARCADE_GATE_STATUS) {
        return Ok(ArcOutcome::Accepted(arc_resp.txid));
    }
    Err(format!(
        "corroborator: 2xx without a network-accept marker (txStatus {:?}) — inconclusive",
        arc_resp.tx_status
    ))
}

/// The words of [`receipt_decides_nothing`] that no other answer carries.
const RECEIPT_ALONE: &str = "could not confirm it by a typed status word";

/// The words of [`fold_refuse_bar`]'s receipt beside a typed refusal that no other answer carries.
const RECEIPT_BESIDE_REFUSAL: &str = "; the other answered in free text)";

/// PURE: the retryable answer (`Err`, the caller's 502) where a corroborator's
/// receipt is all there is: Arcade refused the subject, or was never asked. The
/// provider's text is left out, and [`already_known`] reads false on it.
fn receipt_decides_nothing(subject_txid: &str) -> String {
    format!(
        "a broadcaster answered for {subject_txid} in free text but the corroborating broadcaster {RECEIPT_ALONE} — not admitting, not refusing (retryable)"
    )
}

/// PURE: is this retryable answer one a receipt decided, whatever fold carried it? The submit answer's reason class.
pub(crate) fn is_receipt_answer(error: &str) -> bool {
    error.contains(RECEIPT_ALONE) || error.contains(RECEIPT_BESIDE_REFUSAL)
}

/// PURE: which of the three receipt arms made this retryable answer, for the log; `None` for every other answer.
/// `efs_len` 0 is the mined claim ([`corroborated_mined_claim`]).
fn receipt_arm(error: &str, efs_len: usize) -> Option<&'static str> {
    if !is_receipt_answer(error) {
        None
    } else if error.contains(RECEIPT_BESIDE_REFUSAL) {
        Some("beside the other host's typed refusal")
    } else if efs_len == 0 {
        Some("on a mined claim")
    } else {
        Some("after Arcade's refusal")
    }
}

/// PURE: the log line of a 502 whose words a receipt decided, naming its arm ([`receipt_arm`]); `None` for every
/// other answer.
pub(crate) fn receipt_answer_line(
    subject_txid: &str,
    error: &str,
    efs_len: usize,
) -> Option<String> {
    receipt_arm(error, efs_len).map(|arm| {
        format!(
            "POST /submit(broadcast-gated): {subject_txid} answered 502 on a second broadcaster's free text ({arm})"
        )
    })
}

/// PURE: [`corroborator_verdict`] of an answer to a POST of `txid`. An answer that names another transaction is a
/// fault (`Err`, inconclusive) whatever its status: never an accept, a refusal or a receipt for this one. An empty
/// or absent txid passes, and ASCII case is ignored. The id compared is the one the verdict's own parse read
/// ([`corroborator_read`]), and it is left out of the fault's text.
fn corroborator_answer(status: u16, body: &str, txid: &str) -> Result<ArcOutcome, String> {
    let (named, verdict) = corroborator_read(status, body);
    if !named.is_empty() && !named.eq_ignore_ascii_case(txid) {
        return Err(format!(
            "corroborator: HTTP {status} about a different transaction than {txid} — inconclusive"
        ));
    }
    verdict
}

/// PURE (#214): fold the corroborator's word into an EXHAUSTED Arcade ladder.
/// Only ever reached via [`GateStep::AsyncRejected`] (a synchronous validation
/// failure returns from [`ladder_step`] long before exhaustion — see the
/// SyncRejected note there).
///
/// - Corroborator ACCEPTED → `Ok(Accepted(subject))` — the #192/#193 invariant
///   holds: the tx IS network-accepted, on a second broadcaster's real accept
///   marker. Arcade's stale REJECTED does not get to refuse it. We return OUR
///   subject txid, never the corroborator's echoed one (identity discipline —
///   same rule as `submit_once_and_gate`'s txid-mismatch guard).
/// - Corroborator REJECTED → `Ok(Rejected)` — two independent broadcasters
///   refused it; the 422 is genuinely definitive.
/// - Corroborator transport/inconclusive → `Err` → 502. Better an honest
///   "unavailable" (the client's direct-ARC fallback keeps money moving) than
///   a false "refused" (which the client treats as terminal, by design).
/// - Corroborator RECEIPT → `Err` → 502: text does not overrule Arcade's typed
///   refusal, and does not confirm it.
fn corroborated_exhaustion(
    corroborator: Result<ArcOutcome, String>,
    subject_txid: &str,
) -> Result<ArcOutcome, String> {
    match corroborator {
        Ok(ArcOutcome::Accepted(_)) => Ok(ArcOutcome::Accepted(subject_txid.to_string())),
        Ok(ArcOutcome::Rejected(r)) => Ok(ArcOutcome::Rejected(format!(
            "network did not accept {subject_txid}; retried; corroborated by second broadcaster: {r}"
        ))),
        Ok(ArcOutcome::AcceptedPending(_)) => Err(receipt_decides_nothing(subject_txid)),
        Err(t) => Err(format!(
            "Arcade did not accept {subject_txid} and the corroborating broadcaster was inconclusive — not admitting, not refusing: {t}"
        )),
    }
}

/// PURE (#397): fold the corroborator's word into a SYNC-ACCEPTED subject the
/// tracker never reported SEEN within the grace budget ([`GateStep::AcceptedUnseen`]).
/// The evidence in hand: Arcade VALIDATED the bytes and queued them (every
/// genuine-invalidity class fails synchronously or fatally — a silent tracker
/// is a lagging tracker, not a network refusal). The missing piece is a
/// network WITNESS, so ask the second broadcaster:
///
/// - Corroborator ACCEPTED → `Ok(Accepted)` — a real network-accept marker
///   from an independent broadcaster (the same admit bar
///   [`corroborated_exhaustion`] already uses, reached ~30 s sooner). The
///   corroborator also actively propagates the EF — the durability belt the
///   ghost-canary incident showed a single queued copy lacks.
/// - Corroborator REJECTED → `Err` → 502, deliberately NOT a 422: Arcade
///   validated the same EF the corroborator refused — the providers CONFLICT,
///   and neither single-provider verdict is the network's
///   ([`gate_accept_claim_with`]'s exact doctrine). Fail closed on admission,
///   keep the refusal retryable.
/// - Corroborator RECEIPT → `Ok(AcceptedPending)` whatever the ancestry: Arcade
///   validated and queued these bytes, which is what the fast answer admits
///   pending on, and a second submit of a tx the corroborator holds is no
///   failure. Never latched here: the pending watch reads Arcade's typed word.
/// - Corroborator transport/inconclusive → the tiers split on ancestry:
///     * UNPROVEN ancestry (`has_unproven_ancestry`) → `Err` → 502. The #267
///       bar stands: a 0-conf-ancestry subject (the JOIN) never enters the
///       index on one provider's unwitnessed word — that exact shape once
///       played a hand on a phantom pot.
///     * PROVEN ancestry (single-leg: settles/refunds/sweeps) →
///       `Ok(AcceptedPending)` — admit on the synchronous validation and act
///       on failure: the caller must NOT latch `network_seen` (money views
///       stay gated on the real witness), the background re-checks latch it
///       when the tracker catches up, and the reconcile ladder displaces the
///       claim if the tx truly never propagates.
fn corroborated_unseen(
    corroborator: Result<ArcOutcome, String>,
    efs_len: usize,
    subject_txid: &str,
) -> Result<ArcOutcome, String> {
    match corroborator {
        Ok(ArcOutcome::Accepted(_)) => Ok(ArcOutcome::Accepted(subject_txid.to_string())),
        Ok(ArcOutcome::Rejected(r)) => Err(format!(
            "providers CONFLICT on {subject_txid}: Arcade accepted the EF synchronously but the \
             corroborating broadcaster refused it ({r}) — not admitting, not refusing (#397/#214)"
        )),
        Ok(ArcOutcome::AcceptedPending(_)) => {
            Ok(ArcOutcome::AcceptedPending(subject_txid.to_string()))
        }
        Err(t) => {
            if has_unproven_ancestry(efs_len) {
                Err(format!(
                    "Arcade sync-accepted {subject_txid} but never reported it SEEN, and the \
                     corroborator was inconclusive ({t}) — subject rides UNPROVEN ancestry, so the \
                     #267 two-witness bar refuses to admit (retryable)"
                ))
            } else {
                gate_log(&format!(
                    "[arcade] {subject_txid} sync-accepted, tracker lagging, corroborator inconclusive ({t}) — \
                     PROVEN-ancestry subject admits PENDING (#397); network_seen stays unlatched until witnessed"
                ));
                Ok(ArcOutcome::AcceptedPending(subject_txid.to_string()))
            }
        }
    }
}

/// PURE (#267): fold the corroborator's word into an Arcade ACCEPT claim for
/// a subject with UNPROVEN ancestry. The bsv-low #267 incident: a degraded
/// Arcade holding a JOIN only in its ORPHAN pool (parents 0-conf, absent from
/// its node) echoed a gate-satisfying txStatus and the overlay admitted a tx
/// the public network never received — because an ACCEPT was never
/// corroborated (#214 corroborates only rejections). So for an
/// unproven-parent subject, Arcade's accept claim is a CLAIM, not an admit:
///
/// - Corroborator ACCEPTED → `Ok(Accepted(subject))` — a second broadcaster's
///   REAL network-accept marker confirms the claim (the #192/#193 invariant
///   now holds against a degraded-accept Arcade too). Our subject txid, never
///   the corroborator's echo (same identity discipline as
///   `submit_once_and_gate`).
/// - Corroborator REJECTED → `Err` → 502, deliberately NOT a 422: the two
///   providers CONFLICT (Arcade says accepted, the corroborator says
///   refused), so neither single-provider verdict is the network's — #214's
///   own doctrine. Fail CLOSED on admission (refuse to admit) but keep the
///   refusal honest ("unavailable", retryable), never terminal.
/// - Corroborator RECEIPT → `Ok(AcceptedPending)`: Arcade's typed claim stands
///   as the fast answer takes it, admitted pending and never latched here.
/// - Corroborator transport/inconclusive → `Err` → 502. A degraded
///   corroborator must NEVER fall back to trusting Arcade alone — that is
///   the incident. The client's direct-ARC fallback keeps money moving.
///
/// AVAILABILITY, stated honestly: the corroborator hosts (TAAL → GorillaPool)
/// are the SAME hosts the client's direct-ARC fallback uses. An
/// unproven-parent overlay admission is therefore available only when BOTH
/// Arcade AND (TAAL ∪ GorillaPool) answer — min(Arcade, TAAL∪GP), a strict
/// availability reduction versus pre-#267. That is the correct fail-closed
/// trade, not a free one: in the window where TAAL∪GP are down, the client's
/// own fallback is down too, and the only thing an uncorroborated admit
/// could have bought is the #267 incident.
fn corroborated_accept_claim(
    corroborator: Result<ArcOutcome, String>,
    subject_txid: &str,
) -> Result<ArcOutcome, String> {
    match corroborator {
        Ok(ArcOutcome::Accepted(_)) => Ok(ArcOutcome::Accepted(subject_txid.to_string())),
        Ok(ArcOutcome::AcceptedPending(_)) => {
            Ok(ArcOutcome::AcceptedPending(subject_txid.to_string()))
        }
        Ok(ArcOutcome::Rejected(r)) => Err(format!(
            "Arcade claims {subject_txid} accepted but the corroborating broadcaster rejected it ({r}) — conflicting single-provider verdicts; not admitting, not refusing"
        )),
        Err(t) => Err(format!(
            "Arcade claims {subject_txid} accepted but the corroborating broadcaster could not confirm it — not admitting an unproven-parent subject on one provider's word (#267): {t}"
        )),
    }
}

/// PURE (#268): fold the corroborator's word into a SUBMITTER-ASSERTED
/// "already mined" claim (`efs` empty — every tx in the BEEF, including the
/// SUBJECT, carries a bump). The bump is NEVER validated at this layer
/// (`HistoricalTxNoSpv`), so before #268 this claim admitted with ZERO
/// network contact: a fake bump on the subject itself made `beef_to_ef_batch`
/// return no legs and the gate said "already mined — skipping broadcast".
/// Now the claim must be corroborated against a real provider — the
/// subject's RAW bytes are re-broadcast (TAAL → GorillaPool), and only a typed
/// status word at SEEN_ON_NETWORK or above (MINED is one) admits. An "already
/// mined" in free text is a receipt, and decides nothing here; an orphan view
/// is inconclusive.
///
/// - Corroborator ACCEPTED → `Ok(Accepted(subject))` (our subject txid,
///   never the corroborator's echo — the usual identity discipline).
/// - Corroborator REJECTED → `Err` → 502, deliberately NOT a 422: one
///   provider's definitive refusal contradicting the submitter's bump is
///   still ONE provider's word (#214) — refuse admission, keep it retryable.
/// - Transport/inconclusive, or a RECEIPT → `Err` → 502. Never admit on the
///   submitter's unvalidated bump alone — that is the #268 hole itself.
fn corroborated_mined_claim(
    corroborator: Result<ArcOutcome, String>,
    subject_txid: &str,
) -> Result<ArcOutcome, String> {
    match corroborator {
        Ok(ArcOutcome::Accepted(_)) => Ok(ArcOutcome::Accepted(subject_txid.to_string())),
        Ok(ArcOutcome::AcceptedPending(_)) => Err(receipt_decides_nothing(subject_txid)),
        Ok(ArcOutcome::Rejected(r)) => Err(format!(
            "submitter claims {subject_txid} already mined (bump attached) but the corroborating broadcaster rejected it ({r}) — refusing to admit an unverified mined-claim (#268); not refusing definitively"
        )),
        Err(t) => Err(format!(
            "submitter claims {subject_txid} already mined (bump attached) but the corroborating broadcaster could not confirm it — not admitting on an unvalidated bump (#268): {t}"
        )),
    }
}

/// PURE (bsv-low#268 gate LOW-M): fold the two corroborator hosts' verdicts
/// under the #214 TWO-PROVIDER bar in BOTH directions. Reached only when
/// the FIRST host did not accept (an accept short-circuits before this):
///
/// - EITHER host's genuine accept → `Accepted` (the network provably has /
///   took the tx — one real accept marker suffices, as ever);
/// - BOTH hosts definitively rejected → `Rejected` (a definitive refusal —
///   which flows to a terminal 422 via `corroborated_exhaustion` — now
///   requires two independent providers, the same bar #214 demands of a
///   rejection before it may terminate the ladder; previously ONE host's
///   460–479/REJECTED settled the corroboration alone);
/// - a RECEIPT beside another receipt or an inconclusive answer → the receipt;
///   beside a definitive rejection → `Err`: the typed word is not overruled by
///   text, and one provider's is not definitive;
/// - anything else (one-sided reject + inconclusive, double inconclusive)
///   → `Err` — an honest "unavailable" (502, retryable), never a
///   single-provider refusal.
fn fold_refuse_bar(
    first: Result<ArcOutcome, String>,
    second: Result<ArcOutcome, String>,
) -> Result<ArcOutcome, String> {
    match (first, second) {
        (Ok(ArcOutcome::Accepted(t)), _) | (_, Ok(ArcOutcome::Accepted(t))) => {
            Ok(ArcOutcome::Accepted(t))
        }
        (Ok(ArcOutcome::Rejected(a)), Ok(ArcOutcome::Rejected(b))) => Ok(ArcOutcome::Rejected(
            format!("both corroborators rejected — taal: {a}; gorillapool: {b}"),
        )),
        (Ok(ArcOutcome::Rejected(a)), Err(b)) => Err(format!(
            "one-provider rejection is not definitive (taal rejected: {a}; gorillapool inconclusive: {b})"
        )),
        (Err(a), Ok(ArcOutcome::Rejected(b))) => Err(format!(
            "one-provider rejection is not definitive (taal inconclusive: {a}; gorillapool rejected: {b})"
        )),
        (Err(a), Err(b)) => Err(format!("taal: {a}; gorillapool: {b}")),
        (Ok(ArcOutcome::Rejected(r)), Ok(ArcOutcome::AcceptedPending(_)))
        | (Ok(ArcOutcome::AcceptedPending(_)), Ok(ArcOutcome::Rejected(r))) => Err(format!(
            "one-provider rejection is not definitive (one host rejected: {r}{RECEIPT_BESIDE_REFUSAL}"
        )),
        (Ok(ArcOutcome::AcceptedPending(t)), _) | (_, Ok(ArcOutcome::AcceptedPending(t))) => {
            Ok(ArcOutcome::AcceptedPending(t))
        }
    }
}

/// Corroborate one tx hex (the subject's EF — ARC accepts Extended Format in
/// `rawTx`) against TAAL, then GorillaPool. A genuine ACCEPT from TAAL
/// short-circuits; every other TAAL answer — INCLUDING a definitive
/// rejection (bsv-low#268 gate LOW-M) — consults GorillaPool before the
/// verdict settles, folded under the two-provider refuse bar
/// ([`fold_refuse_bar`]): a definitive `Rejected` now needs BOTH hosts'
/// word, exactly as #214 demands before a refusal may become terminal.
/// This is a REAL broadcast attempt, not a status read — deliberately: the
/// corroborator proves network acceptance by the same means the client's
/// direct-ARC fallback would, and a re-broadcast of an already-accepted tx
/// is idempotent. TAAL's receipt (free text) consults GorillaPool too: its
/// typed word may still be the accept.
///
/// `host`: NL-6d, both hosts' base replaced by one (`CORROBORATOR_URL`, the
/// route tier's local fixture, so a CI witness never posts to TAAL or
/// GorillaPool); `None` in production.
///
/// bsv-low #621 (L5): the answer also names the broadcaster whose answer ACCEPTED (TAAL first, then GorillaPool),
/// `None` when neither did; the verdict is unchanged.
///
/// `txid` is the transaction `tx_hex` holds: each host's answer is read as an answer about it
/// ([`corroborator_answer`]).
pub(crate) async fn corroborate_tx_hex(
    taal_api_key: Option<&str>,
    host: Option<&str>,
    txid: &str,
    tx_hex: &str,
) -> (Result<ArcOutcome, String>, Option<crate::ops::SeenSource>) {
    let taal_url = host.unwrap_or(WorkerArcBroadcaster::ARC_URL);
    let gp_url = host.unwrap_or(GORILLAPOOL_ARC_URL);
    let taal = match post_arc_raw(taal_url, taal_api_key, tx_hex).await {
        Ok((status, body)) => corroborator_answer(status, &body, txid),
        Err(e) => Err(e),
    };
    if matches!(taal, Ok(ArcOutcome::Accepted(_))) {
        let by = accepting_corroborator(&taal, None);
        return (taal, by);
    }
    worker::console_log!(
        "corroborate: TAAL did not accept ({}); consulting GorillaPool (two-provider bar)",
        match &taal {
            Ok(ArcOutcome::Rejected(r)) => format!("rejected: {r}"),
            Err(e) => format!("inconclusive: {e}"),
            Ok(ArcOutcome::Accepted(_)) => unreachable!("accept short-circuits"),
            Ok(ArcOutcome::AcceptedPending(_)) => "a receipt in free text".to_string(),
        }
    );
    let gp = match post_arc_raw(gp_url, None, tx_hex).await {
        Ok((status, body)) => corroborator_answer(status, &body, txid),
        Err(e) => Err(e),
    };
    let by = accepting_corroborator(&taal, Some(&gp));
    (fold_refuse_bar(taal, gp), by)
}

/// PURE (bsv-low #621): the broadcaster an answer names, only when the answer is an ACCEPT.
fn named_accept(
    answer: &Result<ArcOutcome, String>,
    source: crate::ops::SeenSource,
) -> Option<crate::ops::SeenSource> {
    matches!(answer, Ok(ArcOutcome::Accepted(_))).then_some(source)
}

/// PURE (bsv-low #621; the W2-WORDS-L5 lens, LOW-2): the corroborator [`corroborate_tx_hex`] names as the one that
/// ACCEPTED (the #413 dual push's `network_seen` source): TAAL's accept is TAAL's, else GorillaPool's accept
/// (`gorillapool`, `None` when GorillaPool was not asked) is GorillaPool's, else none.
fn accepting_corroborator(
    taal: &Result<ArcOutcome, String>,
    gorillapool: Option<&Result<ArcOutcome, String>>,
) -> Option<crate::ops::SeenSource> {
    named_accept(taal, crate::ops::SeenSource::Taal)
        .or_else(|| gorillapool.and_then(|gp| named_accept(gp, crate::ops::SeenSource::GorillaPool)))
}

/// PURE (#216): corroborate a subject WITH its ancestry. Feed each ANCESTOR ef
/// to the corroborating broadcaster FIRST to prime its mempool, THEN corroborate
/// the SUBJECT — the subject's verdict is the ONLY thing that decides
/// accept/reject (identical strict semantics to [`corroborate_tx_hex`]).
///
/// WHY: during an Arcade validator outage (#214), a pre-signed refund that
/// spends a still-0-conf pot could not be corroborated — the corroborator
/// (TAAL/GorillaPool) only ever received the SUBJECT alone, so with a
/// partial/stale UTXO view it saw a "missing parent" → inconclusive → 502, and
/// the refund was un-broadcastable until Arcade recovered (bsv-low #216, the
/// stuck refund `1d65d2fe…` on 2026-07-21). Submitting the parent(s) first lets
/// a degraded broadcaster ingest the parent chain into its own mempool and
/// validate the child standalone — the corroboration analogue of the #209
/// recast-parent-then-child doctrine (btc-relay-rs `RecastParentThenChild`,
/// dHouse `provenAncestryBeef`).
///
/// The `submit_one` closure is the transport (TAAL→GorillaPool for the real
/// path; a mock in tests) — this function is the PURE control flow, so the
/// ordering ("parents primed before the subject decides") and the strict
/// "only-the-subject-verdict-decides" semantics are unit-tested natively without
/// the worker runtime.
///
/// - SUBJECT-FIRST fast path (bsv-low #272): the subject's EF is submitted
///   FIRST, alone — EF inlines every input's source script + satoshis, so a
///   HEALTHY corroborator validates it standalone and answers with a real
///   network-accept in one POST. Only when that first attempt does NOT
///   accept (inconclusive/transport — the #216 partial-UTXO-view shape — or
///   a rejection that may be a missing-parent artifact) are the ancestors
///   primed and the subject retried; the PRIMED attempt's verdict is then
///   final, which is byte-identical to the pre-#272 always-primed semantics.
///   This cut the measured JOIN-submit corroboration from N+1 serial POSTs
///   to 1 on the happy path (the 15–16 s regression that sat ON the tower's
///   15 s overlay-leg cap).
/// - Parents are primed in ANCESTRY ORDER (the caller's EF batch is already
///   parents-before-children, subject last — [`beef_to_ef_batch`]); the
///   subject is SKIPPED in the parent loop and decided last.
/// - Per-parent verdicts are IGNORED (a parent already-known / SEEN / even a
///   transport blip is fine — the submit only primes the mempool). A parent
///   submit NEVER causes an Accept, and a parent submit FAILURE never flips the
///   subject's verdict.
async fn corroborate_batch_with<'a, F, Fut>(
    efs: &'a [EfTx],
    subject_txid: &str,
    window: LegWindow,
    mut submit_one: F,
) -> LegWalk
where
    F: FnMut(&'a EfTx) -> Fut,
    Fut: std::future::Future<Output = Result<ArcOutcome, String>>,
{
    // NL-6d: no count refuses here. Until NL-6d a batch of more than 32 legs
    // (`MAX_CORROBORATION_LEGS`) was inconclusive before any submit (502,
    // nothing admitted), and a deferred job answered that 502 on each of its
    // runs. Now the ancestors are read one at a time from the window's
    // cursor; past the window's budget the walk PAUSES at the leg it reached
    // and the caller defers the rest (the request to the queue, a run to the
    // next run), never a partial corroboration that could admit: only the
    // subject's verdict after EVERY ancestor was primed decides.
    let Some(subject_ef) = efs.iter().find(|e| e.txid == subject_txid) else {
        return LegWalk::Decided(Err(format!(
            "subject {subject_txid} not present in EF batch"
        )));
    };
    let ancestors: Vec<&EfTx> = efs.iter().filter(|e| e.txid != subject_txid).collect();
    let from = window.from.min(ancestors.len());

    // SUBJECT-FIRST (#272): only a genuine ACCEPT short-circuits — the same
    // strict bar as everywhere ([`corroborator_verdict`]'s typed
    // SEEN-or-better). Anything else (inconclusive, transport, a receipt, or a rejection
    // that may be a missing-parent artifact of the corroborator's own view)
    // falls through to the primed attempt, whose verdict is final. A walk
    // resumed past its first leg has asked it already (NL-6d).
    if from == 0 {
        let first = submit_one(subject_ef).await;
        if matches!(first, Ok(ArcOutcome::Accepted(_))) {
            return LegWalk::Decided(first);
        }
    }

    // Prime the corroborator's mempool with each ANCESTOR — best-effort,
    // verdicts discarded (they only prime). Ancestry order is preserved; the
    // subject is skipped here and decided last. NL-6d: one leg at a time from
    // the cursor, at most the window's budget of them.
    let end = from
        .saturating_add(window.budget.max(1))
        .min(ancestors.len());
    for ef in &ancestors[from..end] {
        let _ = submit_one(ef).await;
    }
    if end < ancestors.len() {
        return LegWalk::Paused { reached: end };
    }

    // ONLY the subject's (primed) verdict decides accept/reject — a primed
    // parent can never admit on its own (the #192/#193 invariant: admission
    // still requires a REAL network-accept marker on the SUBJECT).
    LegWalk::Decided(submit_one(subject_ef).await)
}

/// NL-6d: where a corroboration's ancestor walk starts and how many ancestors
/// one invocation reads. The request reads from 0 under
/// `ef_deferred::IN_REQUEST_CORROBORATION_LEGS`; a deferred job's run reads
/// from the leg the last invocation reached under
/// `ef_deferred::RUN_CORROBORATION_LEGS`. A routing window, never a refusal:
/// a walk past it pauses ([`LegWalk::Paused`]) and the caller defers.
///
/// The bound it replaces, said so it is not lost: #267's
/// `MAX_CORROBORATION_LEGS` (32) bounded the serial POSTs one request makes
/// (~32 POSTs, ~10 s) by refusing any larger batch (502, nothing admitted);
/// the request's window keeps that work bound and the rest of the walk runs
/// on the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LegWindow {
    /// Ancestors already primed by an earlier invocation (the job's cursor).
    pub from: usize,
    /// Ancestors this invocation reads at most (at least one is always read).
    pub budget: usize,
}

impl LegWindow {
    /// The request's window: from the first ancestor, the request's budget.
    pub const fn in_request() -> Self {
        Self {
            from: 0,
            budget: crate::ef_deferred::IN_REQUEST_CORROBORATION_LEGS,
        }
    }
}

/// NL-6d: what one invocation's walk of a corroboration came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LegWalk {
    /// Every ancestor was primed (or the subject-first attempt accepted): the
    /// subject's verdict, the corroboration's answer.
    Decided(Result<ArcOutcome, String>),
    /// The window's budget was spent with ancestors left: `reached` ancestors
    /// are primed (in ancestry order); the next invocation starts there.
    Paused {
        /// The ancestors primed so far.
        reached: usize,
    },
}

/// PURE (#216/#267): does this EF batch carry UNPROVEN ancestry — legs beyond
/// the subject itself? The one signal, used two ways:
/// - #216: the exhaustion corroboration primes ancestors first
///   ([`corroborate_batch_with`]) only when there IS an ancestor to prime; a
///   single-leg batch stays subject-only ([`corroborate_tx_hex`]).
/// - #267: an Arcade ACCEPT claim is corroborated before it may admit only
///   for unproven-parent subjects ([`corroborated_accept_claim`]); a
///   proven-parent (single-EF) subject keeps the uncorroborated fast path —
///   see the risk-class note in `gate_accept_claim`.
///
/// #397: which corroborating broadcast answers an UNSEEN step — the same
/// ancestry-primed selection the accept-claim leg uses (#216: a corroborator
/// with a partial UTXO view can only validate a 0-conf-parent subject with
/// the parents fed first).
fn unseen_corroboration_kind(efs_len: usize) -> CorroborationKind {
    if has_unproven_ancestry(efs_len) {
        CorroborationKind::WithAncestry
    } else {
        CorroborationKind::SubjectOnly
    }
}

fn has_unproven_ancestry(efs_len: usize) -> bool {
    efs_len > 1
}

#[async_trait(?Send)]
impl ArcBroadcaster for WorkerArcBroadcaster {
    async fn broadcast(&self, raw_tx_hex: &str) -> Result<String, String> {
        // Same wire + verdict as the gated path (arc_verdict) — one dialect.
        match post_arc_tx(Self::ARC_URL, Some(&self.api_key), raw_tx_hex).await? {
            // The delivery is all this answers, so a receipt is one too.
            ArcOutcome::Accepted(txid) | ArcOutcome::AcceptedPending(txid) => Ok(txid),
            ArcOutcome::Rejected(reason) => Err(format!("ARC broadcast rejected: {reason}")),
        }
    }
}

// ============================================================================
// Arcade V2 broadcaster — the overlay's SOLE network broadcaster (#192/#193)
// ============================================================================
//
// Owner decision (2026-07-19): the overlay broadcasts through Arcade V2
// (`arcade-v2-us-1.bsvblockchain.tech`), not TAAL ARC, because an Arcade submit
// propagates to the whole mainnet AND Arcade delivers the merkle proof for free
// in its MINED callback. Arcade is EF-only (`Arcade never reads BEEF`) and
// asynchronous: `POST /tx` (single) / `POST /txs` (batch) returns 202, and the
// verdict lands later. We gate admission on `SEEN_ON_NETWORK` by polling
// `GET /tx/{txid}` (bounded), and register `X-CallbackUrl` (→ our /arc-ingest),
// `X-CallbackToken`, `X-FullStatusUpdates:true` so a later MINED status pushes
// the free merkle path back for proof completion (the PRIMARY proof source).
//
// Ported/adapted from `~/bsv/btc-relay-rs/src/broadcast.rs` (arcade_broadcast /
// arcade_tx_status) + `~/bsv/zanaadu/overlay/src/broadcaster.rs`
// (ArcadeBroadcaster). This uses bounded POLLING (worker setTimeout) rather
// than an SSE stream so it stays wasm-clean with no extra deps.

use crate::ef::{beef_to_ef_batch, EfTx};

/// PURE (bsv-low #836 fold, the lens's M1): the lock the gated door holds for its subject: the subject's EF entry's
/// own lock (read from the parsed transaction `beef_to_ef_batch` converted), else, on the #268 mined-claim path
/// (no EF entry), the lock of the claim's raw. `None`: neither is held (the text's lock height bounds the hold).
pub fn gated_subject_lock(
    subject_ef: Option<&EfTx>,
    mined_subject_raw: Option<&[u8]>,
) -> Option<crate::door_words::SubjectLock> {
    subject_ef
        .map(|e| e.lock)
        .or_else(|| mined_subject_raw.and_then(crate::door_words::SubjectLock::of_raw))
}

/// Default live Arcade V2 mainnet endpoint (overridable via `ARCADE_URL`).
pub const ARCADE_DEFAULT_URL: &str = "https://arcade-v2-us-1.bsvblockchain.tech";

/// Explicit service identity on every Arcade call (INCIDENT D1-CALLBACK-FLOOD
/// 2026-09-01): on incident day Arcade's edge began 403-ing bare/default
/// user agents, which would silently blind the SEEN gate, the status probes
/// and the proof couriers (every one degrades toward refuse/retry, so the
/// failure shape is invisible-but-expensive). We identify honestly — this is
/// our traffic, and BSVA should be able to attribute it.
pub(crate) const OVERLAY_USER_AGENT: &str = "low-overlay/1.0 (+https://bsvarcade.com)";

/// Gate admission on this status (or better). `SEEN_ON_NETWORK` lands ~3s after
/// submit and is reliable; `SEEN_MULTIPLE_NODES` is erratic so we do NOT gate on
/// it (btc-relay-rs arcade-v2-integration.md §4).
pub(crate) const ARCADE_GATE_STATUS: &str = "SEEN_ON_NETWORK";

/// Arcade's hard rejects (REJECTED, DOUBLE_SPEND_ATTEMPTED) — never wait these out, never admit.
///
/// #214 — **Arcade REJECTED is never authoritative uncorroborated.** On
/// 2026-07-20/21 Arcade-v2-us-1's stale validator view reported REJECTED for
/// txs that TAAL accepted in seconds and that MINED in block 958776; the
/// verdict was sticky (≥28 min, still REJECTED for a 3-conf tx) and cascaded
/// ("parent rejected") to descendants. These statuses therefore terminate a
/// GATE STEP (stop waiting), but an exhausted ladder must pass through the
/// second-broadcaster corroboration in `broadcast_efs_gated` before it may
/// become a definitive `Rejected`/422. Note also: Arcade's MINED callback
/// (/arc-ingest) will never fire for a txid its view holds at REJECTED — proof
/// completion for such txs rides the Bitails/WoC couriers (`proof_fetcher.rs`
/// ladder, which treats a non-MINED Arcade answer as merely "no proof here",
/// never as terminal).
/// pub(crate) since INCIDENT D1-CALLBACK-FLOOD 2026-09-01: `/arc-ingest`
/// matches webhook statuses against this same reading to RECORD terminal verdicts
/// (evidence intake only — the corroboration bar above is unchanged).
/// P0-2d (bsv-stack-lean #52): read through the one reading of Arcade's
/// words (the tracker's since #624), so a lower-case `rejected` is the same
/// refusal as `REJECTED`.
/// bsv-low #619 (L3): the word is the tracker's hint, the refusal the host's
/// policy over it (`door_words`).
pub(crate) fn is_arcade_fatal(tx_status: &str) -> bool {
    crate::door_words::arcade_hint(tx_status, "", 0)
        .as_ref()
        .is_some_and(crate::door_words::refusal)
}

/// Give up waiting for propagation after this long — the tx was submitted but
/// never became demonstrably SEEN, so the caller must NOT admit it (fail-closed).
/// Since #397 this budget governs only the RESUBMIT rungs (attempt 2 / full
/// batch, the async-REJECTED-flip retry paths); the FIRST attempt uses
/// [`ARCADE_SEEN_GRACE_MS`] and routes a slow tracker to the corroborator
/// instead of waiting this out.
const ARCADE_WAIT_TIMEOUT_MS: u64 = 20_000;

/// bsv-low #397 — the first-attempt SEEN grace. Measured SEEN latency on both
/// stacks is ~2.2 s (one poll cycle; the canary's `GET /canary` window is the
/// live baseline), so three cycles of grace cover the healthy case with slack.
/// Past this the tracker is LAGGING, and a lagging tracker must not read as a
/// rejected tx: the ladder asks the SECOND broadcaster instead of waiting —
/// under lag a sit admits in ~8 s (grace + corroborate) rather than refusing
/// at 20–40 s (the 2026-08-18 CEO-call class).
const ARCADE_SEEN_GRACE_MS: u64 = 6_000;

/// Poll `GET /tx/{txid}` at this cadence while gating.
const ARCADE_POLL_INTERVAL_MS: u64 = 2_000;

/// Rank ARC lifecycle statuses so "target or better" comparisons work.
/// Unknown statuses rank lowest (0). Since P0-2d (bsv-stack-lean #52) only
/// the ARC corroborator ranks with this; Arcade's words are read by
/// [`classify_arcade_status`] through the tracker (`door_words::arcade_hint`).
fn arcade_status_rank(status: &str) -> u8 {
    match status {
        "RECEIVED" => 1,
        "STORED" => 2,
        "ANNOUNCED_TO_NETWORK" => 3,
        "REQUESTED_BY_NETWORK" => 4,
        "SENT_TO_NETWORK" => 5,
        "ACCEPTED_BY_NETWORK" => 6,
        "SEEN_ON_NETWORK" => 7,
        "SEEN_MULTIPLE_NODES" => 8,
        "MINED" => 9,
        "IMMUTABLE" => 10,
        _ => 0,
    }
}

/// Classify one Arcade status against the gate target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GateVerdict {
    /// Reached the target status (or better) → safe to admit.
    Reached,
    /// A fatal status (REJECTED / DOUBLE_SPEND_ATTEMPTED) → never admit.
    Fatal,
    /// An ORPHAN view (`SEEN_IN_ORPHAN_MEMPOOL`, #267): Arcade holds the tx
    /// but cannot see its parents. NOT Pending (waiting cannot resolve it —
    /// Arcade orphan-and-forgets, it never re-evaluates when the parents
    /// arrive), NOT Reached (an orphan-pool residence is not a network
    /// accept — the bsv-low #267 incident admitted a JOIN the public network
    /// never held on exactly this view), NOT Fatal (the tx bytes are fine;
    /// the parents are merely missing from Arcade's view). The orphan answer
    /// means "missing parents", so the caller answers it with parents: route
    /// to the ancestry rungs (full-batch resubmit + ancestry-primed
    /// corroboration) instead of the Pending→timeout→502 spiral.
    Orphan,
    /// A non-terminal status below the target → keep waiting.
    Pending,
}

///
/// P0-2d (bsv-stack-lean #52): one word, one verdict (any letter case). The
/// gate's bar is [`ARCADE_GATE_STATUS`] or better: seen, in a block
/// (STUMP_PROCESSING) or mined. #267: `SEEN_IN_ORPHAN_MEMPOOL` is the
/// tracker's `OrphanMempool`, never `Seen`, and an orphan-pool view is never
/// a network accept. A word Arcade does not define
/// is no answer: Pending (never admits, never refuses; the ladder ends at the
/// second broadcaster).
///
/// bsv-low #619 (L3): Arcade's word enters as the tracker's `Hint`
/// (`door_words::arcade_hint`, since #624 (L8) read by bsv-tracker's
/// `Verdict::from_arc_body` + `into_hint`) and the verdict is the
/// host's admission policy over that hint (`door_words::gate`); the answers
/// are pinned byte-identical (`door_answer_table`).
pub(crate) fn classify_arcade_status(status: &str) -> GateVerdict {
    crate::door_words::gate(crate::door_words::arcade_hint(status, "", 0).as_ref())
}

/// Async sleep via JS `setTimeout` (Cloudflare Workers runtime). Compiles on the
/// host for unit tests (js-sys is a normal crate); only exercised at runtime on
/// wasm — the pure classification tests never call it. `pub(crate)`: the
/// scheduled handler's step deadlines (bsv-low#257) race against it.
pub(crate) async fn sleep_ms(ms: u64) {
    use worker::js_sys;
    use worker::wasm_bindgen::prelude::*;
    use worker::wasm_bindgen::JsCast;
    use worker::wasm_bindgen_futures::JsFuture;

    let promise = js_sys::Promise::new(&mut |resolve, _reject| {
        let global = js_sys::global();
        let _ = js_sys::Reflect::get(&global, &JsValue::from_str("setTimeout")).and_then(
            |set_timeout| {
                let set_timeout = set_timeout.dyn_into::<js_sys::Function>()?;
                set_timeout.call2(&JsValue::NULL, &resolve, &JsValue::from_f64(ms as f64))
            },
        );
    });
    let _ = JsFuture::from(promise).await;
}

/// Arcade `GET /tx/{txid}` / `POST /tx` JSON envelope (single submit).
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArcadeStatusResponse {
    #[serde(default)]
    txid: String,
    #[serde(default)]
    tx_status: String,
    #[serde(default)]
    timestamp: Option<String>,
    /// The node's human-readable status detail. #209: previously DISCARDED —
    /// now captured so a definitive rejection threads a structured reason a
    /// fallback can key on (rather than a bare `Arcade REJECTED <txid>`).
    ///
    /// STALE-`extraInfo` TRAP (#213) — DO NOT gate on this field. After an
    /// orphan recovers via an explicit resubmit, `GET /tx` returns a HEALTHY
    /// `txStatus` (e.g. `SEEN_MULTIPLE_NODES`) ALONGSIDE the OLD failure
    /// `extraInfo` (`PROCESSING (4): … failed to validate transaction`). Every
    /// gate/classification here reads ONLY `tx_status` ([`classify_arcade_status`]),
    /// so it is correct today; any future rule that consulted `extra_info` to
    /// refuse/concede would mis-gate a recovered, healthy transaction. This
    /// field is for REASON TEXT ONLY.
    #[serde(default)]
    extra_info: String,
}

/// Arcade's SYNCHRONOUS per-tx validation-failure body (#213). Arcade
/// validates script + fee synchronously (EF inlines each input's source
/// script and satoshis, so only UTXO *existence* is deferred), and a
/// definitive verdict lands as `HTTP 400`:
///
/// ```json
/// {"error":"transaction failed validation",
///  "reason":"TX_INVALID (31): … -> UNKNOWN (0): insufficient-fee"}
/// ```
///
/// We key on the STRUCTURED `error` field value (never a substring of prose —
/// this repo has been bitten twice by free-text matching on a money path,
/// #210/#212). The `reason` is version-brittle node wording, captured for the
/// human-readable message only, never matched on.
#[derive(Debug, serde::Deserialize)]
struct ArcadeSubmitError {
    #[serde(default)]
    error: String,
    #[serde(default)]
    reason: String,
    /// #228 (arcade#260, LIVE 2026-07-22): the ADDITIVE ARC status code some
    /// 400 bodies now carry. It is a STRUCTURED verdict field (never prose):
    ///  - `476` — the tx is NON-FINAL (nLockTime/sequence not yet satisfiable
    ///    against the node's chain view). Arcade persists NOTHING server-side
    ///    for it, so it is RETRYABLE by definition — classing it definitive
    ///    would manufacture the exact false-verdict bug class #213 fixed,
    ///    inverted.
    ///  - `466` — CONFLICT, a VIEW verdict. Verified against arcade's actual
    ///    code table (`errors/errors.go`: `StatusConflict = 466`;
    ///    `services/propagation/propagator.go classifyFailureLine`:
    ///    `TX_CONFLICTING (36) → 466`): a double-spend verdict computed from
    ///    the PEER'S mempool/UTXO view during propagation — exactly the
    ///    provably stale-able view class #214 says must never terminate
    ///    uncorroborated. It re-enters the ladder like an async rejection;
    ///    its exhausted ladder ends at the #214 corroborator, never at an
    ///    uncorroborated 422.
    ///  - `467` — TERMINAL. `StatusGeneric = 467` wraps `TX_INVALID (31)`
    ///    (script/fee/policy), computed from the tx bytes themselves —
    ///    provider-independent, the same definitive class as the structured
    ///    validation-failure body.
    ///  - ABSENT — a pre-#260 responder; classification falls through to the
    ///    `error`-field equality below, byte-for-byte unchanged (tolerance).
    #[serde(default)]
    status: Option<u16>,
}

/// The exact value of Arcade's `error` field for a definitive per-tx
/// validation failure. A whole-FIELD equality (not a prose substring).
const ARCADE_VALIDATION_FAILED_ERROR: &str = "transaction failed validation";

/// #228 (arcade#260): additive `status` code for a NON-FINAL submit — nothing
/// persisted server-side; retryable after locktime/chain-view catch-up.
const ARCADE_STATUS_NON_FINAL: u16 = 476;
/// #228 (arcade#260): additive `status` code for a CONFLICT verdict — arcade's
/// `StatusConflict` (`TX_CONFLICTING` from the propagation peer's mempool/UTXO
/// view). A VIEW verdict, not a bytes verdict: per #214 it must never terminate
/// the ladder uncorroborated (see `ArcadeSubmitError::status`).
const ARCADE_STATUS_CONFLICT: u16 = 466;
/// #228 (arcade#260): additive `status` codes that are TERMINAL per-tx
/// verdicts. 466 is deliberately NOT here — arcade's own table says it is a
/// conflict from the peer's stale-able view (the #214/#213 false-verdict
/// class), so it re-enters the ladder and corroborates on exhaustion.
const ARCADE_STATUS_TERMINAL: [u16; 1] = [467];

/// #228 (arcade#260): the stable cascade-rejection label. Arcade condemns a
/// descendant of a rejected ancestor with
/// `parent rejected (ancestor <txid>): retryable` — the prefix is a committed
/// stable API (arcade#260 kept it deliberately), and the `: retryable` hint
/// says a resubmit CAN succeed once the ancestor recovers. Unlike the
/// script/fee validation failure (provider-independent, computed from the EF
/// body alone), a cascade verdict depends on Arcade's — provably stale-able
/// (#214) — view of the ANCESTOR, so it must never terminate the ladder.
///
/// Matching bias: both halves of the committed label must be present. A false
/// positive here converts a terminal Return into a Retry, which lands at the
/// exhausted-ladder corroboration (#214) — the fail-safe direction (never a
/// fabricated success, never a false 422). A false negative keeps today's
/// behaviour. So `contains` on the stable label is safe on this money path.
const ARCADE_CASCADE_PREFIX: &str = "parent rejected (ancestor ";
const ARCADE_CASCADE_RETRYABLE_HINT: &str = "): retryable";

/// True iff `reason` carries Arcade's #260 cascade-rejection retryable label
/// (see [`ARCADE_CASCADE_PREFIX`]). Wrappers (`arcade_fatal_reason`, the
/// `error: reason` join) put text around the label, so this is containment of
/// BOTH committed halves, not a whole-field equality.
fn cascade_retryable(reason: &str) -> bool {
    reason.contains(ARCADE_CASCADE_PREFIX) && reason.contains(ARCADE_CASCADE_RETRYABLE_HINT)
}

/// Classified outcome of ONE Arcade EF submit POST (`POST /tx` | `POST /txs`).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SubmitOutcome {
    /// 2xx accept-for-processing — carries the response body for status parse.
    Processing(String),
    /// A SYNCHRONOUS, DEFINITIVE per-tx rejection (#213): `HTTP 400` carrying
    /// the structured `{"error":"transaction failed validation", …}` body.
    /// Script/fee already failed — a resubmit cannot change it; admit nothing.
    SyncRejected(String),
    /// A rejection computed from the provider's OWN (provably stale-able,
    /// #214) mempool/UTXO VIEW — today the arcade#260 `status: 466` conflict
    /// verdict (`TX_CONFLICTING` seen by a propagation peer). NOT terminal:
    /// it re-enters the resubmit ladder exactly like an async rejection, and
    /// its exhausted ladder must pass the #214 corroborator before any 422.
    ViewRejected(String),
    /// TRANSPORT trouble — 5xx, auth (401/403), gateway misroute (404/405),
    /// rate-limit (429), timeouts, an unrecognised 400. The caller falls back.
    Transport(String),
}

/// One gate step's outcome (submit + SEEN-gate of a single body).
#[derive(Debug, PartialEq, Eq)]
enum GateStep {
    /// Subject reached `SEEN_ON_NETWORK` (or better) — admit may proceed.
    Accepted,
    /// Synchronous definitive per-tx rejection ([`SubmitOutcome::SyncRejected`]).
    SyncRejected(String),
    /// The 202-then-async-`REJECTED` shape (#211): submit was ACCEPTED for
    /// processing (2xx) but the subject never became SEEN and went to a fatal
    /// status. This is AMBIGUOUS — a missing parent and a genuine double-spend
    /// are character-identical here — so the caller RESUBMITS (waiting is
    /// proven useless) rather than concluding "missing parent".
    AsyncRejected(String),
    /// #267: Arcade holds the subject only as an ORPHAN
    /// (`SEEN_IN_ORPHAN_MEMPOOL` on the echo/poll) — it cannot see the
    /// parents. Unlike `AsyncRejected` this is NOT ambiguous: the answer IS
    /// "missing parents", so a subject-only resubmit is pointless — the
    /// caller jumps straight to the ancestry rungs (full-batch resubmit +
    /// ancestry-primed corroboration). Never admits, never definitively
    /// rejects, on the orphan view alone.
    Orphan(String),
    /// bsv-low #397: the submit was accepted SYNCHRONOUSLY (2xx — Arcade
    /// validated the bytes and queued them) but the STATUS TRACKER never
    /// reported SEEN within the poll budget and never reported anything
    /// fatal either. Every genuine-invalidity class (fee, format, script,
    /// mempool double-spend) surfaces synchronously or as a fatal status —
    /// this shape is a LAGGING TRACKER, and a lagging tracker must not read
    /// as a rejected tx. The ladder answers it by asking the SECOND
    /// broadcaster instead of waiting the lag out.
    AcceptedUnseen,
    /// admit-fast (bsv-low 2026-09-15, the owner's admission model): Arcade
    /// accepted the submit SYNCHRONOUSLY (2xx: the bytes validated and
    /// queued, the echo below SEEN) and the broadcaster is in FAST-ANSWER
    /// mode, so the gate returns NOW, before any poll. The caller admits
    /// PENDING (`network_seen` unlatched) and the witness (the pending
    /// watch, the callbacks, the #413 dual push) arrives in the background;
    /// a corroborated refusal there EVICTS. Only ever produced when the
    /// broadcaster's `fast_answer` is on (off by default).
    SyncAccepted,
}

/// A reached POST echo is a stored acceptance; fast admission leaves its
/// witness to the pending watch, just like the original submit (#612).
fn reached_submit_echo(fast_answer: bool) -> GateStep {
    if fast_answer {
        GateStep::SyncAccepted
    } else {
        GateStep::Accepted
    }
}

/// The transport fault a STORED echo answers under an OPEN eviction (#612): never an admission. The route reads it
/// by this name on a resumed run (bsv-low #838, the FIX-838 lens's LOW-1).
pub(crate) const STORED_ECHO_UNDER_EVICTION: &str =
    "Arcade stored echo predates eviction or freshness bound";

/// Arcade POST submitResponse carries txid, status and txStatus, no timestamp.
/// Under an OPEN eviction a stored echo never readmits; only the network
/// fresh accept on OUR re-present readmits through this POST path (#513).
/// With no eviction the echo is an idempotent ack. The stamped branch below
/// is defensive for a future body shape, not a delivered readmission rule.
fn submit_echo_is_fresh(stamp: Option<&str>, now_ms: i64, evicted_at_ms: Option<i64>) -> bool {
    let Some(evicted) = evicted_at_ms else {
        return true;
    };
    let Some(stamp) = stamp else { return false };
    crate::proof_fetcher::rfc3339_utc_ms(stamp)
        .is_some_and(|at| at <= now_ms + 60_000 && now_ms - at < 30 * 60_000 && at > evicted)
}

/// What the pre-flight probe's stored SEEN answers (bsv-low #636). The probe's `GET /tx` is Arcade's STORED status,
/// as the POST echo is (#612): never fresh evidence. So it never latches `network_seen` and never readmits an OPEN
/// eviction on its own word: under an open eviction only a stamp after the eviction, inside the freshness bound
/// ([`submit_echo_is_fresh`], 30 minutes, live on the probe though defensive on the stampless POST echo), goes on; a
/// stamp after the eviction but past the bound is refused too (the B-DOOR-3 lens's M1: Arcade never re-validates a row
/// it holds at SEEN, so such a subject waits for its MINED push or the operator). Every probe that goes on admits
/// PENDING in both modes; the pending watch owns the latch, reading the SAME store 2 to 18 s later (the lens's L1:
/// "never latches" holds at the door, the latch is Arcade's stored word read again, not the network's live word).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeSeen {
    /// `AcceptedPending`: admitted (an open eviction readmitted by the route), `network_seen` unlatched.
    Pending,
    /// [`STORED_ECHO_UNDER_EVICTION`]: under the open eviction, a stored SEEN that predates it, carries no readable
    /// stamp, or is past the 30 minute bound: the retryable 502.
    StoredUnderEviction,
}

/// PURE (bsv-low #637): the witnessed mode's duplicate of a STANDING admission. A re-present Arcade echoes at its
/// stored SEEN is corroborated as an accept claim (#267), and a corroborator that holds the bytes STORED is
/// inconclusive, so the duplicate answered 502 while the first admission stood. The policy: such a duplicate is the
/// PENDING ACK of the admission the index already holds (no latch, the pending watch owning the witness), exactly
/// where (1) the ladder answered `Err`, (2) the echo was a duplicate's stored SEEN whose claim's corroboration was
/// INCONCLUSIVE (a conflict, a corroborator's refusal, stays the 502), (3) the witnessed mode (the fast mode admits
/// the echo pending already), (4) no OPEN eviction (#612: a stored word never readmits), and (5) the index holds the
/// subject's admission now. Anything else keeps today's answer: a first presentation keeps the #267 two-witness bar.
pub(crate) fn duplicate_of_a_standing_admission(
    ladder_failed: bool,
    duplicate_unconfirmed: bool,
    fast_answer: bool,
    open_eviction: bool,
    standing: bool,
) -> bool {
    ladder_failed && duplicate_unconfirmed && !fast_answer && !open_eviction && standing
}

/// The B-DOOR-3 lens's L4: the shape of a duplicate the route asks the index about (the flags of
/// [`duplicate_of_a_standing_admission`] the broadcaster and the door know before the read).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DuplicateShape {
    pub(crate) duplicate_unconfirmed: bool,
    pub(crate) fast_answer: bool,
    pub(crate) open_eviction: bool,
}

impl DuplicateShape {
    /// Whether the ladder's answer has the shape whose standing the index decides (the read is made only then).
    pub(crate) fn asks_the_index(self, outcome: &Result<ArcOutcome, String>) -> bool {
        duplicate_of_a_standing_admission(
            outcome.is_err(),
            self.duplicate_unconfirmed,
            self.fast_answer,
            self.open_eviction,
            true,
        )
    }
}

/// PURE (bsv-low #637, the B-DOOR-3 lens's L4): the route's answer after the ladder: the pending ack of a STANDING
/// admission's duplicate, else the ladder's own answer unchanged.
pub(crate) fn standing_duplicate_answer(
    outcome: Result<ArcOutcome, String>,
    subject_txid: &str,
    shape: DuplicateShape,
    standing: bool,
) -> Result<ArcOutcome, String> {
    if duplicate_of_a_standing_admission(
        outcome.is_err(),
        shape.duplicate_unconfirmed,
        shape.fast_answer,
        shape.open_eviction,
        standing,
    ) {
        Ok(ArcOutcome::AcceptedPending(subject_txid.to_string()))
    } else {
        outcome
    }
}

/// PURE (bsv-low #636, the B-DOOR-3 lens's L4): the probe arm's whole answer, or `None` when the probe is not the
/// subject's (another txid, none) or its stored word is below SEEN. MINED and IMMUTABLE are Reached too.
pub(crate) fn probe_answer(
    probe: Option<&ArcadeStatusResponse>,
    subject_txid: &str,
    now_ms: i64,
    evicted_at_ms: Option<i64>,
) -> Option<Result<ArcOutcome, String>> {
    let p = probe.filter(|r| r.txid.eq_ignore_ascii_case(subject_txid))?;
    if !matches!(classify_arcade_status(&p.tx_status), GateVerdict::Reached) {
        return None;
    }
    Some(match probe_seen(p.timestamp.as_deref(), now_ms, evicted_at_ms) {
        ProbeSeen::Pending => Ok(ArcOutcome::AcceptedPending(subject_txid.to_string())),
        ProbeSeen::StoredUnderEviction => Err(STORED_ECHO_UNDER_EVICTION.into()),
    })
}

/// The pending arm's log words (the B-DOOR-3 lens's L2): a witnessed-mode pending admission on a stored Reached echo
/// (#636's probe, #637's standing duplicate) is not #397's lagging tracker. `receipt`: a second broadcaster answered
/// for the subject in free text ([`ArcadeBroadcaster::receipt_answered`]), which is what the witnessed mode then
/// admits on, never an inconclusive answer.
pub(crate) fn pending_admission_words(
    fast_answer: bool,
    duplicate_echo: bool,
    receipt: bool,
) -> &'static str {
    match (fast_answer, duplicate_echo) {
        (true, true) => "the fast answer on a stored Reached echo",
        (true, false) => "the fast answer",
        (false, true) => "a stored Reached echo: the pre-flight probe (#636) or a standing duplicate (#637)",
        (false, false) if receipt => {
            "Arcade accepted, the corroborator answered with a receipt in free text"
        }
        (false, false) => "tracker lagging, corroborator inconclusive (#397)",
    }
}

/// PURE (bsv-low #636): the probe's stored SEEN, judged by its stamp against the open eviction, if any.
pub(crate) fn probe_seen(stamp: Option<&str>, now_ms: i64, evicted_at_ms: Option<i64>) -> ProbeSeen {
    if submit_echo_is_fresh(stamp, now_ms, evicted_at_ms) {
        ProbeSeen::Pending
    } else {
        ProbeSeen::StoredUnderEviction
    }
}

/// Classify one Arcade submit HTTP response (#213). PURE — unit-tested.
pub(crate) fn classify_submit_response(status: u16, body: &str) -> SubmitOutcome {
    if (200..300).contains(&status) {
        return SubmitOutcome::Processing(body.to_string());
    }
    // #213: a SYNCHRONOUS HTTP 400 carrying the structured validation-failure
    // body is a DEFINITIVE per-tx verdict — NOT transport. The old code comment
    // ("an HTTP failure is never a per-tx verdict") was empirically false: a
    // definitive refusal must return 422/admit-nothing, never fall through to a
    // re-broadcast of a tx the network already refused.
    if status == 400 {
        if let Ok(err) = serde_json::from_str::<ArcadeSubmitError>(body) {
            let reason = if err.reason.is_empty() {
                err.error.clone()
            } else {
                format!("{}: {}", err.error, err.reason)
            };
            // #228 (arcade#260): the ADDITIVE structured `status` field is
            // consulted FIRST — when present it is the verdict.
            match err.status {
                // 476 NON-FINAL: nothing persisted server-side; retryable
                // after locktime/chain-view catch-up. Classing this definitive
                // would be a manufactured false verdict (the #213 class,
                // inverted) — it is TRANSPORT (429-style: the caller falls
                // back / retries; routes.rs never turns it into a 422).
                Some(ARCADE_STATUS_NON_FINAL) => {
                    return SubmitOutcome::Transport(format!(
                        "Arcade non-final (status 476, retryable — nothing persisted): {reason}"
                    ));
                }
                // 466 CONFLICT: a verdict from the peer's stale-able
                // mempool/UTXO view (arcade `StatusConflict` ←
                // `TX_CONFLICTING`), the #214/#213 class — never terminal
                // uncorroborated. Re-enters the ladder; exhaustion ends at
                // the corroborator.
                Some(ARCADE_STATUS_CONFLICT) => {
                    return SubmitOutcome::ViewRejected(format!(
                        "(status 466 conflict — provider-view verdict, corroborate) {reason}"
                    ));
                }
                // 467: terminal per-tx verdict (TX_INVALID — script/fee/policy
                // computed from the tx bytes) — same definitive class as the
                // structured validation-failure body.
                Some(s) if ARCADE_STATUS_TERMINAL.contains(&s) => {
                    return SubmitOutcome::SyncRejected(format!("(status {s}) {reason}"));
                }
                // Absent (pre-#260 responder) or an unrecognised code: fall
                // through to the pre-#260 classification, unchanged.
                _ => {}
            }
            if err.error == ARCADE_VALIDATION_FAILED_ERROR {
                return SubmitOutcome::SyncRejected(reason);
            }
        }
    }
    // Everything else non-2xx is transport trouble → fall back. A bare 400 that
    // is NOT the structured validation-failure shape fails SAFE this way (we
    // never fabricate a definitive rejection from an unrecognised body).
    SubmitOutcome::Transport(format!("Arcade submit HTTP {status}: {body}"))
}

/// One rung of the subject-only resubmit ladder (#211): given a gate step,
/// either RETURN a terminal outcome or RETRY (advance to the next resubmit).
/// PURE — this is the real producer of the ladder's control flow, so the
/// "resubmit fires on async REJECTED, but NOT on a synchronous rejection"
/// behaviour is unit-tested without the worker runtime.
#[derive(Debug, PartialEq, Eq)]
enum Ladder {
    /// Terminal — return this outcome now.
    Return(ArcOutcome),
    /// The 202-then-async-REJECTED shape — advance to the next resubmit.
    Retry,
    /// #267: an ORPHAN view — skip the remaining subject-only rungs (a
    /// subject resubmit cannot supply the missing parents) and jump straight
    /// to the ancestry rungs: the full-batch resubmit, then the
    /// ancestry-primed exhaustion corroboration.
    Ancestry,
    /// #397: sync-accepted but the tracker never said SEEN in budget — ask
    /// the second broadcaster NOW (`corroborated_unseen`) instead of burning
    /// another poll window; a resubmit cannot make a lagging tracker faster.
    Unseen,
}

/// How one classified submit outcome enters the gate (PURE — the real
/// producer between [`classify_submit_response`] and [`ladder_step`], so the
/// "466 conflict retries the ladder / 467 terminates it" behaviour is
/// unit-tested end-to-end without the worker runtime).
#[derive(Debug, PartialEq, Eq)]
enum SubmitEntry {
    /// 2xx accepted-for-processing — proceed to the SEEN gate with this body.
    Proceed(String),
    /// A gate step decided synchronously by the submit response itself:
    /// - `SyncRejected` → terminal via [`ladder_step`] (unless cascade);
    /// - a [`SubmitOutcome::ViewRejected`] (466 conflict) maps to
    ///   `AsyncRejected` — the ambiguous/retryable class whose exhausted
    ///   ladder ends at the #214 corroborator, never an uncorroborated 422.
    Step(GateStep),
    /// Transport trouble — the caller falls back (fail-closed).
    Transport(String),
}

fn submit_entry(outcome: SubmitOutcome) -> SubmitEntry {
    match outcome {
        SubmitOutcome::Processing(body) => SubmitEntry::Proceed(body),
        SubmitOutcome::SyncRejected(r) => SubmitEntry::Step(GateStep::SyncRejected(r)),
        // #228/#214: a provider-VIEW verdict (466 conflict) joins the async
        // class — retry the ladder, corroborate on exhaustion.
        SubmitOutcome::ViewRejected(r) => SubmitEntry::Step(GateStep::AsyncRejected(r)),
        SubmitOutcome::Transport(e) => SubmitEntry::Transport(e),
    }
}

fn ladder_step(step: GateStep, subject_txid: &str) -> Ladder {
    match step {
        GateStep::Accepted => Ladder::Return(ArcOutcome::Accepted(subject_txid.to_string())),
        // A SYNCHRONOUS validation failure (bad script / low fee) is definitive
        // — a resubmit cannot change it. Admit nothing; do NOT retry.
        //
        // #228 (arcade#260): a cascade rejection carrying the stable
        // `parent rejected (ancestor <txid>): retryable` label RETRIES, even
        // in synchronous dress. The #214 provider-independence rationale
        // below does NOT cover it: a cascade verdict is computed from
        // Arcade's (provably stale-able) view of the ANCESTOR, not from the
        // EF body alone — so it belongs with the ambiguous/retryable class,
        // and its exhausted ladder still ends at the #214 corroborator, never
        // at an uncorroborated 422.
        GateStep::SyncRejected(r) if cascade_retryable(&r) => Ladder::Retry,
        // #214: (non-cascade) sync stays UNCORROBORATED on purpose. The
        // corroboration leg exists because Arcade's ASYNC verdict depends on
        // its (provably stale-able) network/UTXO view; the synchronous 400 is
        // computed from the EF body alone — script and fee, with every
        // input's source script and satoshis inlined — so it is
        // provider-independent: any honest validator returns the same answer.
        // The #214 repro confirms the sync path was NOT implicated: every
        // false rejection that night was the 202-then-async-REJECTED shape
        // (`PROCESSING (4)`), never the structured sync-400 body. Returning
        // here (never `Retry`) is also what keeps the corroborator out of the
        // sync path by construction — corroboration lives strictly past the
        // exhausted ladder.
        GateStep::SyncRejected(r) => Ladder::Return(ArcOutcome::Rejected(r)),
        // Network did not accept — ambiguous (missing parent vs double-spend
        // vs a stale Arcade validator view, #214); an explicit resubmit is the
        // only recovery. Retry.
        GateStep::AsyncRejected(_) => Ladder::Retry,
        // #267: an orphan view is NOT ambiguous — the answer is "missing
        // parents", so answer it with parents (the ancestry rungs). Never a
        // Return: an orphan view alone may neither admit nor reject.
        GateStep::Orphan(_) => Ladder::Ancestry,
        // #397: sync-accepted, tracker never said SEEN in budget. Not a
        // Return (nothing witnessed), not a Retry (a resubmit cannot speed a
        // lagging tracker), not Ancestry (nothing says parents are missing) —
        // ask the second broadcaster.
        GateStep::AcceptedUnseen => Ladder::Unseen,
        // admit-fast: the sync accept IS the answer — a PENDING admission
        // (nothing witnessed it), never a witnessed accept, never a retry,
        // never a corroboration on the wire: the background owns the rest.
        GateStep::SyncAccepted => {
            Ladder::Return(ArcOutcome::AcceptedPending(subject_txid.to_string()))
        }
    }
}

/// Which rung of the gated ladder a submit serves ([`broadcast_efs_gated_with`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubmitRung {
    /// `POST /tx` of the subject's EF alone (attempts 1 and 2). `graced`
    /// (#397) selects the SEEN-poll budget: attempt 1 waits only
    /// [`ARCADE_SEEN_GRACE_MS`] (a lagging tracker routes to the corroborator
    /// instead of being waited out); the async-flip RETRY keeps the full
    /// [`ARCADE_WAIT_TIMEOUT_MS`] (its wait is about Arcade re-validating,
    /// not about the tracker).
    SubjectOnly { graced: bool },
    /// Whole parents-first `/txs` feed, then windowed own-txid `/tx`
    /// registrations and the subject's gate (attempt 3).
    FullBatch,
}

/// Which corroborating broadcast the ladder requests: the #214 subject-only
/// leg, the #216 ancestry-primed batch, or the #268 mined-claim probe (the
/// subject's RAW bytes re-broadcast to a real provider — a genuinely mined
/// tx answers typed MINED; a fake-bumped one cannot).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CorroborationKind {
    SubjectOnly,
    WithAncestry,
    MinedClaim,
}

/// Gate-flow logging that is safe on the native host: the wiring tests drive
/// [`broadcast_efs_gated_with`] natively, where a `worker::console_log!` call
/// would abort (js-sys imported functions cannot be called off-wasm — the
/// same constraint `sleep_ms` documents).
fn gate_log(msg: &str) {
    #[cfg(target_arch = "wasm32")]
    worker::console_log!("{msg}");
    #[cfg(not(target_arch = "wasm32"))]
    let _ = msg;
}

/// #267: gate a would-be-terminal ladder outcome before it may leave the
/// gated broadcast. Rejections pass through untouched (the SyncRejected 422
/// semantics are #213's, unchanged). An ACCEPT claim:
///
/// - UNPROVEN ancestry (`efs_len > 1` — the #216 signal): Arcade's word
///   alone must NOT admit. This is the incident class: Arcade can hold the
///   subject only as an ORPHAN (parents 0-conf, absent from its node) or in
///   an otherwise-degraded view and still echo a gate-satisfying txStatus,
///   vouching for a tx the public network never received. Run the #216
///   ancestry-first corroboration (`corroborate(WithAncestry)` → the
///   [`corroborate_batch_with`] flow: ancestors primed to the corroborator
///   first, subject last, the subject's verdict ALONE decides) and admit
///   only on the corroborator's genuine accept ([`corroborated_accept_claim`]
///   — anything else fails CLOSED to Err/502, never back to trusting
///   Arcade). The wall-clock lands in the `corroborate` Server-Timing
///   segment via `ArcadeBroadcaster::corroborate_ms`.
/// - Single-EF subject (`efs_len == 1`) — SUBJECT-ONLY corroborate-on-accept
///   (bsv-low#268, closing the #267 review's residual). One leg means every
///   parent arrived with a merkle-path bump ATTACHED in the submitted BEEF
///   (`beef_to_ef_batch` skips a leg on `has_proof()` PRESENCE — the bump is
///   NOT SPV-validated at this layer, `HistoricalTxNoSpv`), i.e. "parents
///   are mined" is a SUBMITTER-ASSERTED signal, not a verified fact: a
///   fabricated parent bump used to make an unproven subject look single-EF
///   and ride the uncorroborated fast path (needing only a degraded/false-
///   SEEN Arcade — the proven-to-occur #267 condition). The fast path is
///   REMOVED: the accept claim is corroborated subject-only (the EF inlines
///   every input's source script + satoshis, so a healthy second broadcaster
///   can validate it standalone; ~1 corroborator POST on the happy path).
///   Fail direction unchanged: anything but the corroborator's genuine
///   accept refuses admission (Err → 502, the client retries) — never
///   admit-on-unknown, never a single-provider 422.
async fn gate_accept_claim_with<C, CFut>(
    outcome: ArcOutcome,
    efs_len: usize,
    subject_txid: &str,
    corroborate: &mut C,
) -> Result<ArcOutcome, String>
where
    C: FnMut(CorroborationKind) -> CFut,
    CFut: std::future::Future<Output = Result<ArcOutcome, String>>,
{
    match outcome {
        ArcOutcome::Rejected(_) => Ok(outcome),
        // #397: never produced by a ladder Return (AcceptedUnseen maps to
        // Ladder::Unseen, whose corroboration is its own — corroborated_unseen);
        // pass through defensively rather than double-corroborating.
        ArcOutcome::AcceptedPending(_) => Ok(outcome),
        ArcOutcome::Accepted(_) => {
            let kind = if has_unproven_ancestry(efs_len) {
                CorroborationKind::WithAncestry
            } else {
                CorroborationKind::SubjectOnly
            };
            gate_log(&format!(
                "[arcade] {subject_txid} accept claim ({} unproven ancestor(s)) — corroborating before admit (#267/#268, {kind:?})",
                efs_len.saturating_sub(1)
            ));
            let corroborated = corroborate(kind).await;
            corroborated_accept_claim(corroborated, subject_txid)
        }
    }
}

/// PURE (#267 review hardening): the gated-broadcast LADDER control flow,
/// generic over the submit/poll transport (`submit_gate`) and the
/// corroborating broadcaster (`corroborate`) — the same injectable-closure
/// pattern as [`corroborate_batch_with`], so the ENFORCEMENT WIRING is
/// unit-tested natively, not just the leaf classifiers: "an Arcade-echoed
/// SEEN with unproven ancestry cannot return Accepted without a corroborator
/// accept" and "an orphan answer skips the subject-only rungs" are pinned at
/// THIS level (reverting a `gate_accept_claim_with` callsite to
/// `return Ok(outcome)` fails the wiring tests, not just a leaf test).
///
/// `submit_gate(rung)` performs one submit+SEEN-gate of the subject alone or
/// of the full ancestry batch; `corroborate(kind)` runs the #214
/// subject-only or #216 ancestry-primed corroborating broadcast; `efs_len`
/// is the EF leg count ([`has_unproven_ancestry`]). The real transports are
/// injected by [`ArcadeBroadcaster::broadcast_efs_gated`].
async fn broadcast_efs_gated_with<S, SFut, C, CFut>(
    efs_len: usize,
    subject_txid: &str,
    mut submit_gate: S,
    mut corroborate: C,
) -> Result<ArcOutcome, String>
where
    S: FnMut(SubmitRung) -> SFut,
    SFut: std::future::Future<Output = Result<GateStep, String>>,
    C: FnMut(CorroborationKind) -> CFut,
    CFut: std::future::Future<Output = Result<ArcOutcome, String>>,
{
    // #268: an EMPTY EF batch is the submitter's claim that EVERYTHING —
    // including the SUBJECT — is already mined (bump attached, NEVER
    // validated at this layer). It used to admit with ZERO network contact
    // ("already mined — skipping broadcast"); now the claim must be
    // corroborated against a real provider, and anything but the
    // corroborator's genuine accept refuses admission (Err → 502, the
    // client retries — never admit-on-unknown).
    if efs_len == 0 {
        gate_log(&format!(
            "[arcade] {subject_txid} all-proven BEEF (submitter-asserted mined) — corroborating the claim before admit (#268)"
        ));
        let corroborated = corroborate(CorroborationKind::MinedClaim).await;
        return corroborated_mined_claim(corroborated, subject_txid);
    }

    // #267: set when an ORPHAN view routes us straight to the ancestry
    // rungs (attempt 3 + the ancestry-primed exhaustion corroboration) —
    // the remaining subject-only rungs cannot supply the missing parents.
    let mut orphan_shortcut = false;

    // ── Attempt 1: SUBJECT ONLY, GRACED (#397). Arcade sources unconfirmed
    // parents itself; the SEEN poll gets only the short grace — a lagging
    // tracker routes to the corroborator instead of being waited out.
    gate_log(&format!(
        "[arcade] submitting subject-only {subject_txid} → gating on {ARCADE_GATE_STATUS} (graced)"
    ));
    let step = submit_gate(SubmitRung::SubjectOnly { graced: true }).await?;
    match ladder_step(step, subject_txid) {
        Ladder::Return(outcome) => {
            return gate_accept_claim_with(outcome, efs_len, subject_txid, &mut corroborate).await;
        }
        Ladder::Ancestry => {
            gate_log(&format!(
                "[arcade] {subject_txid} held as ORPHAN — routing to ancestry rungs (#267)"
            ));
            orphan_shortcut = true;
        }
        // #397: sync-accepted, tracker silent past the grace — ask the second
        // broadcaster now (ancestry-primed when the parents are unproven, the
        // same #216 selection the accept-claim leg uses).
        Ladder::Unseen => {
            let corroborated = corroborate(unseen_corroboration_kind(efs_len)).await;
            return corroborated_unseen(corroborated, efs_len, subject_txid);
        }
        Ladder::Retry => {}
    }

    // ── Attempt 2: RESUBMIT the subject alone (waiting is proven useless;
    // Arcade needs an explicit resubmit to re-attempt orphan resolution).
    // Skipped on the orphan shortcut — a subject-only resubmit cannot
    // supply the missing parents.
    if !orphan_shortcut {
        gate_log(&format!(
            "[arcade] {subject_txid} not accepted — resubmitting subject-only"
        ));
        let step = submit_gate(SubmitRung::SubjectOnly { graced: false }).await?;
        match ladder_step(step, subject_txid) {
            Ladder::Return(outcome) => {
                return gate_accept_claim_with(outcome, efs_len, subject_txid, &mut corroborate)
                    .await;
            }
            Ladder::Ancestry => {
                gate_log(&format!(
                    "[arcade] {subject_txid} held as ORPHAN — routing to ancestry rungs (#267)"
                ));
                orphan_shortcut = true;
            }
            // #397: the RESUBMIT sync-accepted and then the tracker stayed
            // silent for the full budget — same answer as attempt 1's grace:
            // the second broadcaster decides.
            Ladder::Unseen => {
                let corroborated = corroborate(unseen_corroboration_kind(efs_len)).await;
                return corroborated_unseen(corroborated, efs_len, subject_txid);
            }
            Ladder::Retry => {}
        }
    }

    // ── CORROBORATE — deliberately BEFORE the full-batch rung (#214).
    //
    // Ordering decision (the rung-3 poisoning question): under a stale
    // Arcade validator view, re-submitting ANCESTORS in the batch rung can
    // WORSEN state — a previously-SEEN ancestor gets re-validated against
    // the same stale view, its stored status can flip to REJECTED, and
    // Arcade's "parent rejected" cascade then condemns every descendant
    // (observed on 2026-07-20/21: sticky REJECTED for txs MINED in
    // 958776). So before feeding Arcade any ancestors, ask a SECOND
    // broadcaster about the SUBJECT:
    //  - corroborator ACCEPTS → return Accepted now — the batch rung is
    //    skipped entirely, so a stale Arcade never gets an ancestor
    //    resubmit to poison;
    //  - corroborator REJECTS → two independent broadcasters refused the
    //    subject — definitively Rejected, and the batch rung is pointless;
    //  - corroborator transport/inconclusive → the batch rung is still the
    //    right move: a GENUINE missing-parent orphan (the shape #211 built
    //    this rung for) is only fixable by feeding Arcade the ancestry.
    //    The poisoning residual survives ONLY in this arm (both
    //    broadcasters unable to confirm), which is exactly when we have no
    //    better information anyway — and the final corroboration below
    //    still stands between any fallout and a definitive 422.
    //
    // #267: skipped on the orphan shortcut — the orphan answer already
    // says "missing parents", and a subject-only corroboration would see
    // the same missing parent (the #216 lesson); go straight to the
    // ancestry rungs, whose exhaustion corroboration is ancestry-primed.
    if !orphan_shortcut {
        let corroborated = corroborate(CorroborationKind::SubjectOnly).await;
        match corroborated_exhaustion(corroborated, subject_txid) {
            Ok(outcome) => {
                gate_log(&format!(
                    "[arcade] {subject_txid} corroborated pre-batch → {outcome:?}"
                ));
                return Ok(outcome);
            }
            Err(inconclusive) if has_unproven_ancestry(efs_len) => {
                gate_log(&format!(
                    "[arcade] corroborator inconclusive for {subject_txid} ({inconclusive}) — trying full ancestry batch"
                ));
            }
            // No ancestors to feed — the ladder is exhausted and the
            // corroborator could not decide. Honest 502, never a false 422.
            Err(inconclusive) => return Err(inconclusive),
        }
    }

    // ── Attempt 3: FULL ANCESTRY BATCH — feed any parent Arcade could not
    // source from the live network (reached when the corroborator could
    // not decide — see the ordering note above — or directly on the #267
    // orphan shortcut, whose answer IS "missing parents").
    gate_log(&format!(
        "[arcade] {subject_txid} still not accepted — resubmitting full batch ({efs_len} legs)"
    ));
    let step = submit_gate(SubmitRung::FullBatch).await?;
    match ladder_step(step, subject_txid) {
        Ladder::Return(outcome) => {
            return gate_accept_claim_with(outcome, efs_len, subject_txid, &mut corroborate).await;
        }
        // #397: the batch sync-accepted and the tracker stayed silent.
        // `corroborated_unseen` (not the exhaustion mapper) keeps the
        // conflict doctrine exact: Arcade DID accept these bytes, so a
        // corroborator rejection is a provider CONFLICT (Err/502), never the
        // two-provider 422 the exhaustion arm means.
        Ladder::Unseen => {
            let corroborated = corroborate(unseen_corroboration_kind(efs_len)).await;
            return corroborated_unseen(corroborated, efs_len, subject_txid);
        }
        // Retry (async-rejected) and Ancestry (still orphan) both fall
        // through to the exhaustion corroboration — the ladder has no
        // rungs left, and for a still-orphan view the ancestry-primed
        // corroborator below is exactly the remaining move.
        Ladder::Retry | Ladder::Ancestry => {}
    }

    // Exhausted the resubmit ladder. Tonight's #214 outage proved Arcade's
    // async REJECTED alone is NOT trustworthy here, so the exhausted
    // verdict is whatever the corroborating broadcaster says (second
    // attempt — the pre-batch one was transport/inconclusive, and both
    // transports can be transient): Accepted admits (real network accept),
    // Rejected → 422 (two broadcasters agree), inconclusive → Err → 502.
    //
    // #216: when there IS ancestry (efs_len > 1), corroborate WITH it —
    // prime the corroborator's mempool with the parent chain FIRST so a
    // degraded broadcaster with a partial UTXO view can validate a subject
    // that spends a still-0-conf parent (the stuck-refund scenario). With a
    // single leg there is no parent to feed, so it stays subject-only. The
    // #214 semantics are UNCHANGED: only the subject's real network-accept
    // marker admits; a corroborator Rejected is the definitive 422; anything
    // else is an honest Err/502. Priming ancestors is safe — the
    // corroborator (TAAL/GorillaPool) is the HEALTHY broadcaster here, not
    // the stale Arcade view (see `corroborate_batch`'s poisoning note).
    let corroborated = if has_unproven_ancestry(efs_len) {
        corroborate(CorroborationKind::WithAncestry).await
    } else {
        corroborate(CorroborationKind::SubjectOnly).await
    };
    corroborated_exhaustion(corroborated, subject_txid)
}

/// ARCREGD-H2: one ancestry walk per pass, with pause ending the ladder.
/// A consumer presents the subject, then reserves its walk before any registration (including the
/// orphan shortcut); registrations spend only the remaining 256-leg budget.
/// The request keeps the direct orphan feed, so H1's 40-hop chain can resolve
/// in-request. Cache the walk's word, including an inconclusive result: the
/// exhaustion arm cannot spend the same window a second time in this pass.
async fn broadcast_efs_gated_in_window_with<S, SFut, C, CFut>(
    efs_len: usize,
    subject_txid: &str,
    window: LegWindow,
    mut submit_gate: S,
    mut corroborate: C,
) -> (Result<ArcOutcome, String>, Option<usize>)
where
    S: FnMut(SubmitRung, usize) -> SFut,
    SFut: std::future::Future<Output = Result<GateStep, String>>,
    C: FnMut(CorroborationKind) -> CFut,
    CFut: std::future::Future<Output = LegWalk>,
{
    let paused = std::cell::Cell::new(None);
    let cached_walk = std::cell::RefCell::new(None);
    let first_step = std::cell::RefCell::new(None);
    let mut registration_budget = window.budget;
    if window.budget == crate::ef_deferred::RUN_CORROBORATION_LEGS && has_unproven_ancestry(efs_len)
    {
        // Keep the first subject presentation on every run (NL-6d's route
        // witness); only later rungs can feed/register ancestors. Replay its
        // word into the pure ladder below without posting it twice.
        let step = match submit_gate(SubmitRung::SubjectOnly { graced: true }, window.budget).await
        {
            Ok(step) => step,
            Err(error) => return (Err(error), None),
        };
        // Route synchronous refusals through the request ladder's exact arms:
        // cascade-retryable ancestor views cannot become definitive refusals.
        if let GateStep::SyncRejected(reason) = &step {
            if let Ladder::Return(outcome) =
                ladder_step(GateStep::SyncRejected(reason.clone()), subject_txid)
            {
                return (Ok(outcome), None);
            }
        }
        *first_step.borrow_mut() = Some(step);
        let walk = corroborate(CorroborationKind::WithAncestry).await;
        if let LegWalk::Paused { reached } = walk {
            return (
                Err(format!(
                    "corroboration paused at ancestor {reached} (NL-6d)"
                )),
                Some(reached),
            );
        }
        // Reserve even a subject-first fast accept conservatively; never
        // let the look+registration calls add another 256-leg run's work.
        let walked = efs_len
            .saturating_sub(1)
            .saturating_sub(window.from)
            .min(window.budget);
        registration_budget = registration_budget.saturating_sub(walked);
        *cached_walk.borrow_mut() = Some(walk);
    }
    let answer = broadcast_efs_gated_with(
        efs_len,
        subject_txid,
        |rung| {
            // A paused pre-batch corroboration cannot invoke the real rung 3.
            let cached = if rung == (SubmitRung::SubjectOnly { graced: true }) {
                first_step.borrow_mut().take()
            } else {
                None
            };
            let step = if paused.get().is_none() && cached.is_none() {
                Some(submit_gate(rung, registration_budget))
            } else {
                None
            };
            async move {
                if let Some(cached) = cached {
                    return Ok(cached);
                }
                match step {
                    Some(step) => step.await,
                    None => Err("corroboration paused; ladder stopped (NL-6d)".into()),
                }
            }
        },
        |kind| {
            let cached = if kind == CorroborationKind::WithAncestry {
                cached_walk.borrow().clone()
            } else {
                None
            };
            // The cached walk, or the corroboration to ask when none is cached.
            let pending = match cached {
                Some(walk) => Ok(walk),
                None => Err(corroborate(kind)),
            };
            let paused = &paused;
            let cached_walk = &cached_walk;
            async move {
                let walk = match pending {
                    Ok(walk) => walk,
                    Err(ask) => ask.await,
                };
                if kind == CorroborationKind::WithAncestry {
                    *cached_walk.borrow_mut() = Some(walk.clone());
                }
                match walk {
                    LegWalk::Decided(answer) => answer,
                    LegWalk::Paused { reached } => {
                        paused.set(Some(reached));
                        Err(format!(
                            "corroboration paused at ancestor {reached} (NL-6d)"
                        ))
                    }
                }
            }
        },
    )
    .await;
    (answer, paused.get())
}

/// INCIDENT D1-CALLBACK-FLOOD 2026-09-01 — the ladder for a subject Arcade
/// ALREADY holds terminal (pre-flight probe: REJECTED / DOUBLE_SPEND_ATTEMPTED).
/// PURE control flow, natively wiring-tested like `broadcast_efs_gated_with`.
///
/// No submit rung runs: re-POSTing the subject to Arcade cannot change a
/// verdict its engine has already reached, and every such POST re-spins its
/// durable retry (the wedge) — the corroborator is consulted directly, with
/// bsv-low #519 (loop 20, 2026-09-21): a subject Arcade holds TERMINAL is judged by the INDEXERS' presence — the
/// chain's own word (mined, or held unconfirmed, or absent) — never by a broadcaster's echo. Before this, #214 sent
/// the decision to the corroborator (TAAL → GorillaPool), whose answer for a txid it already knows is its STORED
/// status: a JOIN refused as a double spend six hours earlier (its input spent by a confirmed competitor) was
/// re-presented, Arcade said terminal REJECTED, the corroborator echoed the accept it stored before the competitor
/// mined, and the door READMITTED the evicted pot — a public lever to resurrect any refused JOIN from its bytes.
/// #214's own case (Arcade's stale REJECTED for a tx MINED in 958776) is `Present` here and admits as it always did.
///
/// The arms, with the gate's findings folded (2026-09-21):
/// - Mined `Present` admits under our subject txid (#214). Mempool presence never readmits.
/// - `Absent` with the admission at least `REFUSAL_ABSENT_MIN_AGE_MS` old is the two-source refusal (#513's evidence
///   rule: Arcade's own fatal word plus both indexers absent) and answers Rejected — the route's 422, an open
///   eviction re-run. `Absent` on a YOUNG (or never-admitted) subject answers a retryable Err instead (the gate's
///   MEDIUM-1, Rule 6): the indexers' unconfirmed word is one node's mempool (Bitails, pruned, answers 404 for every
///   unmined tx: measured 2026-09-21), so a valid tx Arcade wrongly holds terminal that has not propagated yet must
///   not read as a client-terminal 422 — the client's own direct leg propagates it, and a later re-present finds it.
/// - `Inconclusive` (a courier faulted, or this isolate's courier budget for terminal subjects is spent) is an honest
///   Err/502: the client retries later; never admit-on-unknown, never admit on an echo.
///
/// The refusal's text carries Arcade's `extraInfo` (the gate's MEDIUM-2: the client's refund classifier keys on
/// `utxo_spent | spent by | double spend | txn-mempool-conflict`) with the tokens the client's already-known belt
/// matches scrubbed out (`already | known | seen | mined`: a 422 must never read as success on an older client).
/// #602: only mined presence overrules a terminal broadcaster. Mempool presence is a live race,
/// retryable while young and the standing refusal while aged; it never readmits or witnesses.
pub fn terminal_at_arcade_by_presence(
    presence: crate::proof_fetcher::NetworkPresence,
    young: bool,
    subject_txid: &str,
    arcade_status: &str,
    extra_info: &str,
    bound: &crate::door_words::LockBound,
) -> Result<ArcOutcome, String> {
    use crate::proof_fetcher::NetworkPresence;
    // bsv-low #836: Arcade's non-final word (REJECTED naming TX_LOCK_TIME (35)) is a time, never a verdict: mined
    // presence admits as for every terminal word; anything else is the retryable answer, never a 422. The fold (the
    // lens's M1): only while the chain's bound holds; past it the word is judged as every terminal word below.
    if let Some(nf) = crate::door_words::lock_time_not_final_under(arcade_status, extra_info, bound) {
        return match presence {
            NetworkPresence::Present { height: Some(_) } => {
                Ok(ArcOutcome::Accepted(subject_txid.to_string()))
            }
            _ => Err(lock_time_not_final_answer(subject_txid, arcade_status, &nf)),
        };
    }
    match presence {
        // #602 fold (LOW-3, LOW-5, stated): the courier's `blockheight` is trusted as
        // the chain's word (a mislabelled orphan admits once; a MINED push corrects it),
        // and the race word below applies to EVERY Arcade-terminal status, not only a
        // conflict-shaped one: stricter than #602's proposal.
        NetworkPresence::Present { height: Some(_) } => Ok(ArcOutcome::Accepted(subject_txid.to_string())),
        NetworkPresence::Present { height: None } if young => Err(format!(
            "Arcade holds {subject_txid} terminal ({arcade_status}); mempool presence is a live race: retryable (#602)"
        )),
        NetworkPresence::Present { height: None } => Ok(ArcOutcome::Rejected(terminal_refusal_reason(subject_txid, arcade_status, extra_info))),
        NetworkPresence::Absent if young => Err(format!(
            "Arcade holds {subject_txid} terminal ({arcade_status}) and the indexers do not hold it yet, but the admission is under ten minutes old or not recorded: the network has not had its window — retryable, never a definitive refusal on a young subject (#519, Rule 6)"
        )),
        NetworkPresence::Absent => Ok(ArcOutcome::Rejected(terminal_refusal_reason(
            subject_txid,
            arcade_status,
            extra_info,
        ))),
        NetworkPresence::Inconclusive => Err(format!(
            "Arcade holds {subject_txid} terminal ({arcade_status}) and the indexers are inconclusive (a courier faulted, or this isolate's courier budget for terminal subjects is spent): the network's word is unavailable — retryable, never admitted on a broadcaster's echo (#519)"
        )),
    }
}

/// PURE (bsv-low #920): does the door's terminal judgement read the admission's age for this presence? Mempool-only
/// presence does (#602's race word: retryable while young). Absence does, EXCEPT under an OPEN eviction: Rule 6's
/// floor keeps a first presentation of a young subject Arcade holds terminal from a client-terminal 422 while the
/// network has not had its window, but an open eviction is the ledger's two-source refusal already made (#513's
/// evidence rule: Arcade's OWN fatal word plus both indexers absent, which needs no age; the floor is for a refusal
/// that rests on absence, #740), and the probe's terminal word is Arcade's own `GET /tx`, never a pushed status. So
/// a re-present that reads Arcade terminal again and both indexers absent answers the Rejected arm (its eviction
/// re-run, the refusal's memo, the 422), where it answered the retryable 502 for ten minutes (L51 pair 17: 23:49Z
/// to 00:01Z). A fresh courier read still decides it (`must_reask_before_refusing`).
pub fn terminal_reads_age(
    presence: &crate::proof_fetcher::NetworkPresence,
    under_open_eviction: bool,
) -> bool {
    use crate::proof_fetcher::NetworkPresence;
    match presence {
        NetworkPresence::Absent => !under_open_eviction,
        NetworkPresence::Present { height: None } => true,
        _ => false,
    }
}

/// PURE (bsv-low #836): the door's retryable answer to Arcade's non-final word (the 502 shape a young subject
/// gets): Arcade's text scrubbed as #519 scrubs a refusal's, the lock height and Arcade's PEER's height named as
/// hints (the lag is the courier's, never the chain's; neither is a gate input).
pub fn lock_time_not_final_answer(
    subject_txid: &str,
    arcade_status: &str,
    nf: &crate::door_words::NotFinal,
) -> String {
    let height = |h: Option<u64>| h.map_or("?".to_string(), |h| h.to_string());
    format!(
        "Arcade {arcade_status} {subject_txid} TX_LOCK_TIME (lock height {}, Arcade's peer at {}): not final against Arcade's peer's chain view, a time, never a verdict: retryable, present it again after the lock height (#836); {}",
        height(nf.lock_height),
        height(nf.peer_height),
        nf.reason
    )
}

/// PURE (bsv-low #836, the gated arm's first presentation): the END of the ladder for a subject Arcade answered
/// non-final inside the chain's bound (`not_final`, the retryable answer). The ladder ran as for any terminal echo
/// (the resubmit, the corroborator), and an accept stands; a refusal (two broadcasters' word, the 422) or an
/// inconclusive answer (an `Err`) is the retryable not-final answer instead: never a 422, an eviction, a refusal
/// memo or a latch. With no such word the ladder's answer stands as it is.
pub fn ladder_end_under_hold(
    answer: Result<ArcOutcome, String>,
    not_final: Option<String>,
) -> Result<ArcOutcome, String> {
    match (not_final, answer) {
        (Some(not_final), Ok(ArcOutcome::Rejected(_)) | Err(_)) => Err(not_final),
        (_, answer) => answer,
    }
}

/// The not-final hold of ONE gated request (bsv-low #836): Arcade's non-final word on the subject inside the
/// chain's bound, noted by the gate's fatal step (the submit echo and the SEEN poll) and read once by the ladder's
/// end. Pure: the gate's two sites and the ladder's end call these and nothing else touches the word, so the pin
/// that drives them drives the hold's wiring.
#[derive(Debug, Default)]
struct NotFinalHold(std::cell::RefCell<Option<String>>);

impl NotFinalHold {
    /// The gate's step for Arcade's FATAL word on the subject: the step every terminal word gives the ladder
    /// ([`GateStep::AsyncRejected`], so the resubmit and the corroborator run). With `not_final` (the word read
    /// non-final inside the chain's bound, `door_words::lock_time_not_final_under`) the retryable answer is noted
    /// for the ladder's end.
    fn fatal_step(
        &self,
        subject_txid: &str,
        arcade_status: &str,
        extra_info: &str,
        not_final: Option<&crate::door_words::NotFinal>,
    ) -> GateStep {
        if let Some(nf) = not_final {
            *self.0.borrow_mut() =
                Some(lock_time_not_final_answer(subject_txid, arcade_status, nf));
        }
        GateStep::AsyncRejected(arcade_fatal_reason(subject_txid, arcade_status, extra_info))
    }

    /// A re-present re-fed inside the hold whose fresh look is no longer Arcade's terminal word: the ladder runs
    /// as on a first presentation, and the stored word's retryable answer is noted for its end.
    fn note(&self, not_final: String) {
        *self.0.borrow_mut() = Some(not_final);
    }

    /// The ladder's END ([`ladder_end_under_hold`] over the noted word, taken): the answer, and whether the hold
    /// replaced it (the request's terminal judgement is then `NotFinal`).
    fn end(&self, answer: Result<ArcOutcome, String>) -> (Result<ArcOutcome, String>, bool) {
        let not_final = self.0.borrow_mut().take();
        let held = not_final.is_some() && matches!(&answer, Ok(ArcOutcome::Rejected(_)) | Err(_));
        (ladder_end_under_hold(answer, not_final), held)
    }
}

/// PURE (the delta-verify's LOW, 2026-09-21): a definitive refusal must rest on a FRESH courier read. A memoised
/// `Absent` taken while the subject was young (and answered retryable then) must not carry it across the age floor
/// into a 422: when the memo would decide a refusal, the couriers are asked again (the cap still bounds it).
pub fn must_reask_before_refusing(
    presence: crate::proof_fetcher::NetworkPresence,
    young: bool,
    source: &str,
) -> bool {
    matches!(
        presence,
        crate::proof_fetcher::NetworkPresence::Absent
            | crate::proof_fetcher::NetworkPresence::Present { height: None }
    ) && !young
        && source == "memo"
}

/// PURE (#519, the gate's MEDIUM-2 + NIT-3): the two-source refusal's text, Arcade's `extraInfo` threaded as TEXT
/// (never a gate: the #213 stale-`extraInfo` trap) so the client's refund classifier keys on the node's reason,
/// with the already-known belt's tokens scrubbed — and the belt itself (`already_known`, the client's Rust mirror)
/// run over the result: a detail the scrub could not clear (a `257` dress, a token the rules miss) is dropped whole,
/// so the mirror holds by construction, never by token rules (the delta-verify's NIT).
pub fn terminal_refusal_reason(
    subject_txid: &str,
    arcade_status: &str,
    extra_info: &str,
) -> String {
    let tail = format!(
        "{subject_txid}; both indexers absent (#519: an Arcade-terminal subject is judged by the chain's indexers, never a broadcaster's echo)"
    );
    let detail = scrub_already_known_tokens(extra_info);
    if !detail.is_empty() {
        let with_detail = format!("Arcade {arcade_status} {detail} {tail}");
        if !already_known(&with_detail) && !already_known_without_the_652_guards(&with_detail) {
            return with_detail;
        }
    }
    format!("Arcade {arcade_status} {tail}")
}

/// PURE: drop every whitespace token the already-known belt would match (`already`; `known` outside `unknown`;
/// `seen` outside `unseen`; `mined`), keeping the node's reason readable (`utxo already spent by tx` → `utxo spent
/// by tx`, which the client's refund classifier still reads as a spent input).
pub fn scrub_already_known_tokens(s: &str) -> String {
    s.split_whitespace()
        .filter(|tok| {
            let t = tok.to_ascii_lowercase();
            let known = t.contains("known") && !t.contains("unknown");
            let seen = t.contains("seen") && !t.contains("unseen");
            !(t.contains("already") || known || seen || t.contains("mined"))
        })
        // a token that was only punctuation around a dropped word is a crumb (the second delta-verify's NIT)
        .filter(|tok| tok.chars().any(|c| c.is_ascii_alphanumeric()))
        .collect::<Vec<_>>()
        .join(" ")
}

/// #519 (the gate's LOW-3): how long an isolate remembers an indexer verdict for an Arcade-terminal subject
/// (`Present` / `Absent` only; a fault is never remembered), so a re-present loop over one txid costs the couriers'
/// shared budget once a minute, not once a request.
pub const TERMINAL_MEMO_TTL_MS: f64 = 60_000.0;
/// #519 (the gate's LOW-3): how many terminal subjects an isolate may ask the couriers about per sliding minute — the
/// public gated `/submit` is request-driven, and WoC's anonymous bucket also carries the pending watch's evidence
/// checks, the retire pass (capped at 8 per tick for the same reason) and the backstop. Over the cap the ask is
/// `Inconclusive` (a retryable 502), counted.
pub const TERMINAL_ASKS_PER_WINDOW: usize = 20;
/// The window the terminal-ask cap counts over, in milliseconds.
pub const TERMINAL_ASK_WINDOW_MS: f64 = 60_000.0;

/// PURE: the memo lookup — a remembered verdict younger than `ttl_ms`.
pub fn terminal_memo_lookup(
    memo: &std::collections::HashMap<String, (crate::proof_fetcher::NetworkPresence, f64)>,
    txid: &str,
    now: f64,
    ttl_ms: f64,
) -> Option<crate::proof_fetcher::NetworkPresence> {
    memo.get(txid)
        .filter(|(_, at)| now - *at >= 0.0 && now - *at < ttl_ms)
        .map(|(p, _)| *p)
}

/// PURE: remember a verdict — never a fault (`Inconclusive`), which must be re-asked, and never an `Absent` read
/// while the subject was YOUNG (the second delta-verify, 2026-09-21): a memo `Absent` is then always an OLD fresh
/// read and may decide a refusal within its minute, while a young subject's next re-present asks the couriers again.
pub fn terminal_memo_store(
    memo: &mut std::collections::HashMap<String, (crate::proof_fetcher::NetworkPresence, f64)>,
    txid: &str,
    presence: crate::proof_fetcher::NetworkPresence,
    young: bool,
    now: f64,
) {
    use crate::proof_fetcher::NetworkPresence;
    let remember = match presence {
        NetworkPresence::Present { height: Some(_) } => true,
        NetworkPresence::Present { height: None } => false,
        NetworkPresence::Absent => !young,
        NetworkPresence::Inconclusive => false,
    };
    if remember {
        memo.insert(txid.to_string(), (presence, now));
    }
}

/// PURE: the sliding-window cap — `true` records the ask and lets it go to the couriers.
pub fn terminal_ask_allowed_in(
    asks: &mut std::collections::VecDeque<f64>,
    now: f64,
    cap: usize,
    window_ms: f64,
) -> bool {
    while asks.front().is_some_and(|t| now - *t >= window_ms) {
        asks.pop_front();
    }
    if asks.len() >= cap {
        return false;
    }
    asks.push_back(now);
    true
}

/// bsv-low #836 fold: the most txids one isolate remembers re-feeding (a bound on the memo, never on a body).
pub const REFEED_MEMO_CAP: usize = 1_024;

thread_local! {
    static REFED: std::cell::RefCell<std::collections::HashSet<String>> =
        std::cell::RefCell::new(std::collections::HashSet::new());
}

/// bsv-low #836 fold (the lens's M1, part 3): `true` the first time this isolate re-feeds `txid` (inside the hold
/// with its lock reached, or past the bound: one memo, one re-feed a txid an isolate), `false` after (and once
/// [`REFEED_MEMO_CAP`] txids are held: no re-feed, the judgement stands).
pub fn refeed_once(txid: &str) -> bool {
    REFED.with(|r| {
        let mut r = r.borrow_mut();
        r.len() < REFEED_MEMO_CAP && r.insert(txid.to_ascii_lowercase())
    })
}

/// Why the door re-feeds a re-presented subject Arcade holds terminal with its non-final word (bsv-low #836).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refeed {
    /// Inside the hold, and the chain the door reads has reached the subject's own lock
    /// (`door_words::lock_reached`): the network can take it now. Every end stays the hold's.
    LockReached,
    /// Past the hold's bound: the word is Arcade's refusal again and the fresh look is judged as any terminal word.
    PastBound,
}

/// PURE (bsv-low #836): whether a re-present whose stored word at Arcade is `tx_status` / `extra_info` is re-fed,
/// by the subject's own lock and the verified tip (`bound`) alone. No lock-time word: never. Past the hold's bound
/// (`door_words::not_final_holds` false): yes, as since #836's fold. Inside the hold: only once the lock is reached
/// (`door_words::lock_reached`); before that the network would refuse the same bytes again, and with no tip nothing
/// is fed. Arcade's peer's height (in the text) is not an input.
pub fn refeed_decision(
    tx_status: &str,
    extra_info: &str,
    bound: &crate::door_words::LockBound,
) -> Option<Refeed> {
    let nf = crate::door_words::lock_time_not_final(tx_status, extra_info)?;
    if !crate::door_words::not_final_holds(&nf, bound) {
        Some(Refeed::PastBound)
    } else if crate::door_words::lock_reached(bound) {
        Some(Refeed::LockReached)
    } else {
        None
    }
}

/// [`refeed_decision`] for a request that holds the subject's own leg (`has_leg`), once a txid an isolate
/// ([`refeed_once`], asked last so a re-present that is not re-fed spends nothing).
pub fn refeed_now(
    tx_status: &str,
    extra_info: &str,
    bound: &crate::door_words::LockBound,
    has_leg: bool,
    subject_txid: &str,
) -> Option<Refeed> {
    let why = refeed_decision(tx_status, extra_info, bound)?;
    (has_leg && refeed_once(subject_txid)).then_some(why)
}

/// PURE (bsv-low #836): what the request goes on with after a re-feed: the look that replaces the probe (`None`:
/// the stored word stays) and, for the ladder's end, the stored word's retryable answer to note (`None`: nothing).
///
/// [`Refeed::PastBound`]: the fresh look replaces the probe and is judged as any word (unchanged).
/// [`Refeed::LockReached`] (inside the hold), by the fresh look:
/// - none, or about another txid: the stored word stays (the hold's judgement of it: mined admits, else the
///   retryable not-final answer);
/// - Arcade's terminal word again: its non-final word replaces the stored one (the same judgement, its text
///   current); any other terminal word leaves the stored one in place, so the end is still the hold's;
/// - SEEN or better: it replaces the probe and the pre-flight arm admits it pending;
/// - anything else (Arcade holds it below SEEN, or as an orphan): it replaces the probe, the ladder runs with no
///   callback registration as for any known subject, and the stored word's answer is noted so a refusal or an
///   inconclusive end is the retryable not-final answer, as on a first presentation inside the hold.
pub(crate) fn probe_after_refeed(
    why: Refeed,
    subject_txid: &str,
    stored: &ArcadeStatusResponse,
    fresh: Option<ArcadeStatusResponse>,
) -> (Option<ArcadeStatusResponse>, Option<String>) {
    if why == Refeed::PastBound {
        return (fresh, None);
    }
    let Some(fresh) = fresh.filter(|r| r.txid.eq_ignore_ascii_case(subject_txid)) else {
        return (None, None);
    };
    match classify_arcade_status(&fresh.tx_status) {
        GateVerdict::Fatal => {
            let again = crate::door_words::lock_time_not_final(&fresh.tx_status, &fresh.extra_info);
            (again.is_some().then_some(fresh), None)
        }
        GateVerdict::Reached => (Some(fresh), None),
        _ => {
            let note = crate::door_words::lock_time_not_final(&stored.tx_status, &stored.extra_info)
                .map(|nf| lock_time_not_final_answer(subject_txid, &stored.tx_status, &nf));
            (Some(fresh), note)
        }
    }
}

thread_local! {
    static TERMINAL_MEMO: std::cell::RefCell<std::collections::HashMap<String, (crate::proof_fetcher::NetworkPresence, f64)>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
    static TERMINAL_ASKS: std::cell::RefCell<std::collections::VecDeque<f64>> =
        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
}

/// How the ladder judged an Arcade-terminal subject (the gate's LOW-2: the operator sees which arm fired).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalJudgement {
    /// An indexer holds it mined: admitted.
    Present,
    /// An indexer holds it in the mempool: a race with Arcade's word.
    Race,
    /// Both indexers say absent past the age floor: refused.
    Absent,
    /// Absent but young: the retryable word.
    Young,
    /// The indexers could not say.
    Inconclusive,
    /// This isolate's terminal-ask cap was spent.
    Capped,
    /// bsv-low #836: Arcade's word is the non-final REJECTED (TX_LOCK_TIME (35)) and no indexer holds it mined: the
    /// retryable answer, never a 422, never an eviction.
    NotFinal,
}

impl TerminalJudgement {
    /// The judgement of an indexer presence, for a young subject or a capped ask.
    pub fn of(presence: crate::proof_fetcher::NetworkPresence, young: bool, capped: bool) -> Self {
        use crate::proof_fetcher::NetworkPresence;
        if capped {
            return TerminalJudgement::Capped;
        }
        match presence {
            NetworkPresence::Present { height: Some(_) } => TerminalJudgement::Present,
            NetworkPresence::Present { height: None } => TerminalJudgement::Race,
            NetworkPresence::Absent if young => TerminalJudgement::Young,
            NetworkPresence::Absent => TerminalJudgement::Absent,
            NetworkPresence::Inconclusive => TerminalJudgement::Inconclusive,
        }
    }
    /// [`Self::of`] under Arcade's word (bsv-low #836): a non-final word that no indexer holds mined is
    /// [`Self::NotFinal`], whatever the indexers or the cap said.
    pub fn of_word(
        presence: crate::proof_fetcher::NetworkPresence,
        young: bool,
        capped: bool,
        arcade_status: &str,
        extra_info: &str,
        bound: &crate::door_words::LockBound,
    ) -> Self {
        let judged = Self::of(presence, young, capped);
        if judged != TerminalJudgement::Present
            && crate::door_words::lock_time_not_final_under(arcade_status, extra_info, bound).is_some()
        {
            TerminalJudgement::NotFinal
        } else {
            judged
        }
    }
    /// The ops counter this judgement bumps.
    pub fn counter(self) -> &'static str {
        match self {
            TerminalJudgement::Present => crate::ops::COUNTER_SUBMIT_TERMINAL_PRESENT,
            TerminalJudgement::Race => crate::ops::COUNTER_SUBMIT_TERMINAL_RACE,
            TerminalJudgement::Absent => crate::ops::COUNTER_SUBMIT_TERMINAL_ABSENT,
            TerminalJudgement::Young => crate::ops::COUNTER_SUBMIT_TERMINAL_YOUNG,
            TerminalJudgement::Inconclusive => crate::ops::COUNTER_SUBMIT_TERMINAL_INCONCLUSIVE,
            TerminalJudgement::Capped => crate::ops::COUNTER_SUBMIT_TERMINAL_CAPPED,
            TerminalJudgement::NotFinal => crate::ops::COUNTER_SUBMIT_LOCK_TIME_NOT_FINAL,
        }
    }
}

/// A terminal judgement uses courier evidence, never a broadcaster SEEN word.
pub fn admission_has_broadcaster_witness(terminal: Option<TerminalJudgement>) -> bool {
    terminal.is_none()
}

/// Index the full batch with ancestors before the subject; registration
/// selects by input distance rather than by this dependency order.
fn full_batch_legs<'a>(efs: &'a [EfTx], subject_txid: &'a str) -> impl Iterator<Item = &'a EfTx> {
    efs.iter()
        .filter(move |e| e.txid != subject_txid)
        .chain(efs.iter().filter(move |e| e.txid == subject_txid))
}

/// Read only EF input references, borrowing past scripts without hydrating
/// source transactions. Breadth-first traversal makes both seats' nearest
/// parents precede either seat's older hops, independent of BEEF sort order.
fn nearest_registration_legs<'a>(
    efs: &'a [EfTx],
    subject_txid: &'a str,
    budget: usize,
) -> Vec<&'a EfTx> {
    use std::collections::{HashMap, HashSet, VecDeque};
    if budget == 0 {
        return Vec::new();
    }
    let by_txid: HashMap<_, _> = full_batch_legs(efs, subject_txid)
        .map(|leg| (leg.txid.as_str(), leg))
        .collect();
    let mut queue = VecDeque::from([subject_txid.to_string()]);
    let mut seen = HashSet::from([subject_txid.to_string()]);
    let mut selected = Vec::new();
    while let Some(txid) = queue.pop_front() {
        let Some(leg) = by_txid.get(txid.as_str()) else {
            continue;
        };
        if txid != subject_txid {
            selected.push(*leg);
            if selected.len() == budget {
                break;
            }
        }
        // These bytes were produced by to_ef, not supplied as an EF by a caller.
        let mut read = bsv_rs::primitives::Reader::new(&leg.ef);
        let parents = (|| -> bsv_rs::Result<()> {
            read.read_bytes(10)?; // version and EF marker
            for _ in 0..read.read_var_int_num()? {
                let mut id = read.read_bytes(32)?.to_vec();
                id.reverse();
                let parent = hex::encode(id);
                if by_txid.contains_key(parent.as_str()) && seen.insert(parent.clone()) {
                    queue.push_back(parent);
                }
                read.read_bytes(4)?; // vout
                let unlock_len = read.read_var_int_num()?;
                read.read_bytes(unlock_len)?;
                read.read_bytes(12)?; // sequence and source satoshis
                let lock_len = read.read_var_int_num()?;
                read.read_bytes(lock_len)?;
            }
            Ok(())
        })();
        if parents.is_err() {
            break;
        } // malformed internal EF: still reach the subject
    }
    selected
}

/// #640: bounded registration, separate from the complete parents-first feed.
/// Read the nearest ancestors; the subject is outside the window and always posted.
/// Arcade's API has only GET /tx/:txid, no batched status read (api_server/routes.go).
/// POST /txs shares ONE callback pair, so own-txid registration requires /tx.
async fn register_full_batch_with<
    'a,
    Look,
    LookFut,
    Post,
    PostFut,
    Feed,
    FeedFut,
    Subject,
    SubjectFut,
>(
    efs: &'a [EfTx],
    subject_txid: &'a str,
    window: LegWindow,
    mut look: Look,
    mut post: Post,
    feed: Feed,
    subject: Subject,
) -> (Result<GateStep, String>, usize)
where
    Look: FnMut(&'a EfTx) -> LookFut,
    LookFut: std::future::Future<Output = Option<ArcadeStatusResponse>>,
    Post: FnMut(&'a EfTx, bool) -> PostFut,
    PostFut: std::future::Future<Output = ()>,
    Feed: FnOnce(Vec<&'a EfTx>) -> FeedFut,
    FeedFut: std::future::Future<Output = ()>,
    Subject: FnOnce(&'a EfTx) -> SubjectFut,
    SubjectFut: std::future::Future<Output = Result<GateStep, String>>,
{
    let budget = window
        .budget
        .min(crate::ef_deferred::RUN_CORROBORATION_LEGS);
    let ancestors = nearest_registration_legs(efs, subject_txid, budget);
    let mut skipped = efs
        .iter()
        .filter(|e| e.txid != subject_txid)
        .count()
        .saturating_sub(ancestors.len());
    let mut registrations = Vec::new();
    let mut terminal = std::collections::HashSet::new();
    for leg in ancestors.into_iter().take(budget) {
        let status = look(leg)
            .await
            .filter(|r| r.txid.eq_ignore_ascii_case(&leg.txid));
        // A matching terminal read suppresses this leg in both acts (L3).
        if status
            .as_ref()
            .is_some_and(|r| classify_arcade_status(&r.tx_status) == GateVerdict::Fatal)
        {
            skipped += 1;
            terminal.insert(leg.txid.as_str());
            continue;
        }
        registrations.push((leg, status.is_none()));
    }
    // ARCREGD-H1: the registration window never caps the orphan feed.
    // Preserve the base's complete dependency-ordered /txs body, without
    // callback headers. The EF batch is already sorted parents-first.
    feed(
        full_batch_legs(efs, subject_txid)
            .filter(|leg| !terminal.contains(leg.txid.as_str()))
            .collect(),
    )
    .await;
    for (leg, register) in registrations {
        post(leg, register).await;
    }
    // An ancestor's refusal or timeout never prevents the subject's own POST.
    let answer = match efs.iter().find(|e| e.txid == subject_txid) {
        Some(leg) => subject(leg).await,
        None => Err(format!("subject {subject_txid} has no EF leg")),
    };
    (answer, skipped)
}

/// Human-readable fatal reason for a status response, folding in the captured
/// `extra_info` when present (#209). Never used to GATE — reason text only.
fn arcade_fatal_reason(txid: &str, status: &str, extra_info: &str) -> String {
    if extra_info.is_empty() {
        format!("Arcade {status} {txid}")
    } else {
        format!("Arcade {status} {txid} ({extra_info})")
    }
}

/// Arcade V2 broadcaster (async EF, SEEN-gated, callback-registering).
///
/// Not an `ArcBroadcaster` by construction — the primary path takes the full
/// BEEF's Extended-Format legs (`broadcast_efs_gated`) and gates D1 admission
/// on the returned `ArcOutcome`. It ALSO implements `ArcBroadcaster` (best-effort
/// single-tx submit) so it can occupy the engine's generic-broadcast slot.
pub struct ArcadeBroadcaster {
    courier_counters: Option<crate::courier_counters::Counters>,
    /// Base URL, e.g. `https://arcade-v2-us-1.bsvblockchain.tech` (no trailing `/tx`).
    base_url: String,
    /// `X-CallbackUrl` for the MINED webhook (our `/arc-ingest`). `None` → no
    /// callback registered (SEEN is still gated by polling).
    callback_url: Option<String>,
    /// TAAL key for the #214 corroborating broadcaster. `None` still
    /// corroborates: TAAL is tried keyless (its 401 is transport) and
    /// GorillaPool is keyless by design.
    corroborator_taal_key: Option<String>,
    /// Wall-clock spent in the #214 corroboration leg(s), for the `corroborate`
    /// Server-Timing segment (#195 — the new leg must be attributable, not
    /// smeared into `arcade-broadcast`). `Cell`: the worker isolate is
    /// single-threaded and every async path here is `?Send`.
    corroborate_ms: std::cell::Cell<f64>,
    /// Wall-clock spent inside the SEEN-gate poll loop (`poll_for_status`),
    /// for the `arcade-poll` Server-Timing segment (bsv-low #272 — the
    /// 15–16 s JOIN-submit budget must be attributable per slice: submit
    /// POSTs vs poll waits vs corroboration).
    poll_ms: std::cell::Cell<f64>,
    /// admit-fast: answer the gate on Arcade's synchronous accept (no SEEN
    /// poll on the wire). OFF by default — the route turns it on from the
    /// derived `AdmitPolicy` (`ADMIT_FAST`).
    fast_answer: bool,
    duplicate_echo: std::cell::Cell<bool>,
    /// The B-DOOR-3 lens's L3: the request's subject, so a full-batch ancestor leg's echo never marks the duplicate.
    request_subject: std::cell::RefCell<String>,
    /// bsv-low #637: the corroboration asked after a duplicate echo answered inconclusive (a corroborator STORED, an
    /// orphan view, a transport fault), never a conflict.
    claim_unconfirmed: std::cell::Cell<bool>,
    evicted_at_ms: Option<i64>,
    /// #519: the wall-clock of the indexers' judgement of an Arcade-terminal subject (its own Server-Timing segment).
    terminal_ms: std::cell::Cell<f64>,
    /// #519: how the last Arcade-terminal subject of this request was judged (the route counts it).
    terminal_judged: std::cell::Cell<Option<TerminalJudgement>>,
    /// bsv-low #836: Arcade's non-final word on this request's subject inside the chain's bound, as the door's
    /// retryable answer; the ladder's end reads it ([`NotFinalHold`]).
    not_final_seen: NotFinalHold,
    /// #519: the WoC key the presence read carries (the same one `evidence_check` reads; none installed today).
    woc_api_key: Option<String>,
    proof_sources: crate::proof_fetcher::ProofSources,
    /// NL-6d: one base for both corroborating hosts (`CORROBORATOR_URL`, a local fixture); `None` in production.
    corroborator_url: Option<String>,
    /// NL-6d: the window of ancestors this invocation's corroboration reads ([`LegWindow`]).
    legs: LegWindow,
    registration_skipped: std::cell::Cell<usize>,
    /// NL-6d: set when a corroboration's walk paused at this many primed ancestors (the caller defers the rest).
    legs_paused: std::cell::Cell<Option<usize>>,
    /// bsv-low #621 (L5): the FIRST broadcaster this request saw say SEEN or better for the subject (Arcade's
    /// poll or witnessed-mode stored echo; a corroborator's accept), with its stamp when its answer carried one. The
    /// pre-flight probe names none since bsv-low #636 (it admits pending).
    /// The route latches `network_seen` under this name ([`Self::witnessed_by`]).
    witnessed_by: std::cell::Cell<Option<(crate::ops::SeenSource, Option<i64>)>>,
    /// Set when a corroboration of the request's SUBJECT answered with a receipt ([`Self::note_receipt`]). Kept
    /// apart from the ladder's error text, which a later step can replace.
    receipt_answered: std::cell::Cell<bool>,
    /// bsv-low #836 fold (the lens's M1): the chaintracks tip a non-final word's hold is bounded by.
    chain_tracker: Option<std::rc::Rc<dyn bsv_rs::transaction::ChainTracker>>,
    /// The subject's own lock, read from the bytes the door broadcasts (`broadcast_efs_gated`).
    subject_lock: std::cell::Cell<Option<crate::door_words::SubjectLock>>,
    /// The tip, asked once a request and only of a non-final word.
    lock_tip: std::cell::Cell<Option<Option<u64>>>,
}

impl ArcadeBroadcaster {
    /// bsv-low #836 fold: the chaintracks tip that bounds Arcade's non-final word at the door.
    pub(crate) fn with_chain_tracker(
        mut self,
        tracker: Option<std::rc::Rc<dyn bsv_rs::transaction::ChainTracker>>,
    ) -> Self {
        self.chain_tracker = tracker;
        self
    }

    /// bsv-low #836 fold (the lens's M1): the bound of a non-final word for this request's subject: its bytes' lock,
    /// the tip (asked once), the clock.
    async fn lock_bound(&self) -> crate::door_words::LockBound {
        let tip = match self.lock_tip.get() {
            Some(tip) => tip,
            None => {
                let tip = crate::door_words::chain_tip(self.chain_tracker.as_deref()).await;
                self.lock_tip.set(Some(tip));
                tip
            }
        };
        crate::door_words::LockBound {
            lock: self.subject_lock.get(),
            tip,
            now_secs: crate::door_words::now_secs(),
        }
    }

    /// bsv-low #836 fold: Arcade's word as the door's non-final answer, under the chain's bound (the tip is asked
    /// only when the text names TX_LOCK_TIME).
    async fn not_final_now(&self, tx_status: &str, extra_info: &str) -> Option<crate::door_words::NotFinal> {
        crate::door_words::lock_time_not_final(tx_status, extra_info)?;
        crate::door_words::lock_time_not_final_under(tx_status, extra_info, &self.lock_bound().await)
    }

    pub(crate) fn with_courier_counters(
        mut self,
        counters: crate::courier_counters::Counters,
    ) -> Self {
        self.courier_counters = Some(counters);
        self
    }

    /// Whether the submit's own answer already reached the gate (Arcade echoed SEEN or MINED for a known transaction).
    pub fn duplicate_echo(&self) -> bool {
        self.duplicate_echo.get()
    }

    /// bsv-low #637: the submit's echo was a duplicate's stored SEEN and the corroboration its accept claim asked
    /// answered INCONCLUSIVE (never a conflict): the shape `duplicate_of_a_standing_admission` reads.
    pub fn duplicate_echo_unconfirmed(&self) -> bool {
        self.duplicate_echo.get() && self.claim_unconfirmed.get()
    }

    /// The B-DOOR-3 lens's L3: the subject of this request, the one txid whose Reached echo is the duplicate.
    pub(crate) fn begin_request(&self, subject_txid: &str) {
        self.request_subject.replace(subject_txid.to_string());
    }

    /// A single-body POST echoed Reached for `echo_txid`: the duplicate #637 reads only when it is the request's
    /// subject (the full-batch rung registers each ancestor leg under its own txid; the lens's L3).
    pub(crate) fn note_reached_echo(&self, echo_txid: &str) {
        if echo_txid.eq_ignore_ascii_case(&self.request_subject.borrow()) {
            self.duplicate_echo.set(true);
        }
    }

    /// The probe arm's step (bsv-low #636, the B-DOOR-3 lens's L4 and L2): [`probe_answer`], and a probe that answers
    /// is a stored Reached echo of a known txid, so it marks the duplicate (the fast mode counts it `fast-echo`, the
    /// witnessed mode `submit_duplicate_in_flight_total`; no corroboration runs, so #637's claim stays unmarked).
    pub(crate) fn take_probe(
        &self,
        probe: Option<&ArcadeStatusResponse>,
        subject_txid: &str,
        now_ms: i64,
    ) -> Option<Result<ArcOutcome, String>> {
        let answer = probe_answer(probe, subject_txid, now_ms, self.evicted_at_ms)?;
        self.duplicate_echo.set(true);
        Some(answer)
    }

    /// Mark the subject evicted at `at` milliseconds (the ledger's open eviction), if any.
    pub fn with_evicted_at_ms(mut self, at: Option<i64>) -> Self {
        self.evicted_at_ms = at;
        self
    }

    /// Create a broadcaster against `base_url` (default endpoint if empty).
    pub fn new(base_url: impl Into<String>) -> Self {
        let base_url = base_url.into();
        let base_url = if base_url.trim().is_empty() {
            ARCADE_DEFAULT_URL.to_string()
        } else {
            base_url.trim_end_matches('/').to_string()
        };
        Self {
            base_url,
            callback_url: None,
            courier_counters: None,
            corroborator_taal_key: None,
            corroborate_ms: std::cell::Cell::new(0.0),
            poll_ms: std::cell::Cell::new(0.0),
            fast_answer: false,
            duplicate_echo: std::cell::Cell::new(false),
            request_subject: std::cell::RefCell::new(String::new()),
            claim_unconfirmed: std::cell::Cell::new(false),
            evicted_at_ms: None,
            terminal_ms: std::cell::Cell::new(0.0),
            terminal_judged: std::cell::Cell::new(None),
            receipt_answered: std::cell::Cell::new(false),
            not_final_seen: NotFinalHold::default(),
            woc_api_key: None,
            proof_sources: crate::proof_fetcher::ProofSources::default(),
            corroborator_url: None,
            legs: LegWindow::in_request(),
            registration_skipped: std::cell::Cell::new(0),
            legs_paused: std::cell::Cell::new(None),
            witnessed_by: std::cell::Cell::new(None),
            chain_tracker: None,
            subject_lock: std::cell::Cell::new(None),
            lock_tip: std::cell::Cell::new(None),
        }
    }

    /// NL-6d: the corroboration's ancestor window for this invocation (default: the request's,
    /// [`LegWindow::in_request`]).
    #[must_use]
    pub fn with_leg_window(mut self, window: LegWindow) -> Self {
        self.legs = window;
        self
    }

    /// #640: ancestors left unregistered by the registration window.
    pub fn registration_legs_skipped(&self) -> usize {
        self.registration_skipped.get()
    }

    /// NL-6d: `Some(reached)` when a corroboration of this invocation paused with `reached` ancestors primed: the
    /// ladder answered `Err` for it, and the caller defers the rest of the walk from there (never a 502 for a count).
    pub fn corroboration_paused_at(&self) -> Option<usize> {
        self.legs_paused.get()
    }

    /// NL-6d: route both corroborating hosts to one base (`CORROBORATOR_URL`; the route tier's fixture). Empty or
    /// unset: TAAL then GorillaPool, as before.
    #[must_use]
    pub fn with_corroborator_url(mut self, url: Option<String>) -> Self {
        self.corroborator_url = url
            .map(|u| u.trim().trim_end_matches('/').to_string())
            .filter(|u| !u.is_empty());
        self
    }

    /// Enable the explorers `sources` names for the presence reads.
    pub fn with_proof_sources(mut self, sources: crate::proof_fetcher::ProofSources) -> Self {
        self.proof_sources = sources;
        self
    }

    /// #519: the WoC API key for the terminal judgement's presence read (`evidence_check` reads the same secret).
    pub fn with_woc_api_key(mut self, key: Option<String>) -> Self {
        self.woc_api_key = key.filter(|k| !k.trim().is_empty());
        self
    }

    /// #519: milliseconds spent judging Arcade-terminal subjects by the indexers in this request (the `terminal`
    /// Server-Timing segment, carved out of `arcade-broadcast` like the corroborate leg).
    pub fn terminal_ms(&self) -> f64 {
        self.terminal_ms.get()
    }

    /// A terminal courier admission has no broadcaster SEEN witness (#602).
    pub fn admission_is_witnessed(&self) -> bool {
        admission_has_broadcaster_witness(self.terminal_judgement())
    }

    /// #519: how this request's Arcade-terminal subject was judged, if one was.
    pub fn terminal_judgement(&self) -> Option<TerminalJudgement> {
        self.terminal_judged.get()
    }

    /// #519: the indexers' presence for an Arcade-terminal subject — the isolate's memo first, then the per-minute
    /// cap, then both couriers (a verdict remembered, a fault not). The second element names the source.
    async fn terminal_presence(
        &self,
        txid: &str,
        now: f64,
    ) -> (crate::proof_fetcher::NetworkPresence, &'static str) {
        if let Some(p) = TERMINAL_MEMO
            .with(|m| terminal_memo_lookup(&m.borrow(), txid, now, TERMINAL_MEMO_TTL_MS))
        {
            return (p, "memo");
        }
        self.terminal_presence_fresh(txid, now).await
    }

    /// #519: the couriers asked NOW (the memo bypassed, the cap kept): the read a refusal must rest on.
    async fn terminal_presence_fresh(
        &self,
        txid: &str,
        now: f64,
    ) -> (crate::proof_fetcher::NetworkPresence, &'static str) {
        use crate::proof_fetcher::NetworkPresence;
        let allowed = TERMINAL_ASKS.with(|a| {
            terminal_ask_allowed_in(
                &mut a.borrow_mut(),
                now,
                TERMINAL_ASKS_PER_WINDOW,
                TERMINAL_ASK_WINDOW_MS,
            )
        });
        if !allowed {
            return (NetworkPresence::Inconclusive, "capped");
        }
        // bsv-low #868: the slot beside WoC's node is Bitails' positive, else BananaBlocks' native view
        let (source, bitails) = self
            .proof_sources
            .mempool_witness_presence_counted(txid, self.courier_counters.as_ref())
            .await;
        let woc = self
            .proof_sources
            .woc_presence_counted(self.woc_api_key.as_deref(), txid, self.courier_counters.as_ref())
            .await;
        // bsv-low #619 (L3): each courier's answer as the tracker's hint from its source, folded by the host's
        // two-source bar; `terminal_at_arcade_by_presence` is the host's policy over the fold
        use crate::door_words::{courier_hint, WOC_SOURCE};
        (
            crate::door_words::courier_presence(
                &courier_hint(source, bitails, 0),
                &courier_hint(WOC_SOURCE, woc, 0),
            ),
            "couriers",
        )
    }

    /// #519: remember a fresh verdict (the branch calls it AFTER the age decision: `terminal_memo_store`'s rule).
    fn terminal_remember(
        &self,
        txid: &str,
        presence: crate::proof_fetcher::NetworkPresence,
        young: bool,
        now: f64,
    ) {
        TERMINAL_MEMO
            .with(|m| terminal_memo_store(&mut m.borrow_mut(), txid, presence, young, now));
    }

    /// admit-fast (bsv-low 2026-09-15): answer the gate on Arcade's
    /// synchronous accept — `submit_once_and_gate` returns
    /// `GateStep::SyncAccepted` on a 2xx whose echo is below SEEN instead of
    /// polling; a fatal / orphan / already-SEEN echo still decides first. The
    /// witness moves to the background (the route's pending watch).
    #[must_use]
    pub fn with_fast_answer(mut self, on: bool) -> Self {
        self.fast_answer = on;
        self
    }

    /// Register the MINED webhook (`X-CallbackUrl`), typically
    /// `{HOSTING_URL}/arc-ingest`. Empty → no-op.
    #[must_use]
    pub fn with_callback(mut self, url: impl Into<String>) -> Self {
        let url = url.into();
        if !url.trim().is_empty() {
            self.callback_url = Some(url);
        }
        self
    }

    /// Provide the TAAL key for the #214 corroborating broadcaster (optional —
    /// corroboration runs keyless without it; see `corroborator_taal_key`).
    #[must_use]
    pub fn with_corroborator_key(mut self, key: Option<String>) -> Self {
        self.corroborator_taal_key = key.filter(|k| !k.trim().is_empty());
        self
    }

    /// Milliseconds ACCUMULATED across every corroboration leg this
    /// broadcaster instance has run (each `corroborate_subject` /
    /// `corroborate_batch` call ADDS its wall-clock; nothing resets it — 0
    /// only if no corroboration ever ran). routes.rs constructs a fresh
    /// `ArcadeBroadcaster` per /submit request, so read there this is the
    /// request's total `corroborate` Server-Timing segment (#195).
    pub fn corroborate_ms(&self) -> f64 {
        self.corroborate_ms.get()
    }

    /// bsv-low #621 (L5): who witnessed the subject in this request, first writer first (`None`: nobody said SEEN
    /// or better; an admission under the fast answer is witnessed later, by the pending watch).
    pub fn witnessed_by(&self) -> Option<(crate::ops::SeenSource, Option<i64>)> {
        self.witnessed_by.get()
    }

    /// Record a witness unless one is recorded: the first SEEN of the request names the latch.
    fn note_witness(&self, source: Option<crate::ops::SeenSource>, at_ms: Option<i64>) {
        if let (Some(source), None) = (source, self.witnessed_by.get()) {
            self.witnessed_by.set(Some((source, at_ms)));
        }
    }

    /// Whether a second broadcaster answered for this request's subject with a receipt: free text that reads
    /// "already known", alone or beside the other host's typed refusal.
    pub(crate) fn receipt_answered(&self) -> bool {
        self.receipt_answered.get()
    }

    /// Note a corroboration's answer for `txid` when it is a receipt and `txid` is the request's subject (an
    /// ancestor's answer decides nothing).
    fn note_receipt(&self, txid: &str, answer: &Result<ArcOutcome, String>) {
        let receipt = match answer {
            Ok(ArcOutcome::AcceptedPending(_)) => true,
            Err(e) => is_receipt_answer(e),
            Ok(_) => false,
        };
        if receipt && txid.eq_ignore_ascii_case(&self.request_subject.borrow()) {
            self.receipt_answered.set(true);
        }
    }

    /// The one call every corroboration of this request makes ([`corroborate_tx_hex`] at this broadcaster's hosts),
    /// its receipt noted.
    async fn corroborate_tx(
        &self,
        txid: &str,
        tx_hex: &str,
    ) -> (Result<ArcOutcome, String>, Option<crate::ops::SeenSource>) {
        let (res, by) = corroborate_tx_hex(
            self.corroborator_taal_key.as_deref(),
            self.corroborator_url.as_deref(),
            txid,
            tx_hex,
        )
        .await;
        self.note_receipt(txid, &res);
        (res, by)
    }

    /// Milliseconds ACCUMULATED inside the SEEN-gate poll loop across this
    /// broadcaster instance (bsv-low #272 — read per request in routes.rs
    /// as the `arcade-poll` Server-Timing segment; the remainder of
    /// `arcade-broadcast` is then submit-POST wall-clock).
    pub fn poll_wait_ms(&self) -> f64 {
        self.poll_ms.get()
    }

    /// Run the #214 corroborating broadcast for the subject's EF hex,
    /// accounting its wall-clock into [`Self::corroborate_ms`].
    async fn corroborate_subject(&self, subject_ef: &EfTx) -> Result<ArcOutcome, String> {
        let started = worker::js_sys::Date::now();
        let (res, by) = self
            .corroborate_tx(&subject_ef.txid, &hex::encode(&subject_ef.ef))
            .await;
        self.note_witness(by, None);
        self.corroborate_ms
            .set(self.corroborate_ms.get() + (worker::js_sys::Date::now() - started));
        res
    }

    /// Run the #268 mined-claim corroborating broadcast: the subject's RAW
    /// bytes (its EF does not exist — the submitter attached a bump, so
    /// `beef_to_ef_batch` skipped it) re-broadcast to TAAL → GorillaPool. A
    /// typed status word is read as [`corroborator_verdict`] reads it, free
    /// text at most as a receipt; [`corroborated_mined_claim`] folds the answer.
    /// Wall-clock accounted into [`Self::corroborate_ms`].
    async fn corroborate_mined_raw(
        &self,
        subject_txid: &str,
        subject_raw: &[u8],
    ) -> Result<ArcOutcome, String> {
        let started = worker::js_sys::Date::now();
        let (res, by) = self
            .corroborate_tx(subject_txid, &hex::encode(subject_raw))
            .await;
        self.note_witness(by, None);
        self.corroborate_ms
            .set(self.corroborate_ms.get() + (worker::js_sys::Date::now() - started));
        res
    }

    /// Run the #216 corroborating broadcast WITH ancestry: prime the
    /// corroborator with each ancestor EF first, then corroborate the subject
    /// ([`corroborate_batch_with`]), accounting wall-clock into
    /// [`Self::corroborate_ms`].
    ///
    /// POISONING NOTE: feeding ancestors to the CORROBORATOR (TAAL →
    /// GorillaPool) is safe — TAAL/GorillaPool are NOT the stale-view
    /// broadcaster in the #214/#216 scenario (Arcade is), and the parents here
    /// (the pot / the JOIN funding the pot) are valid, already-broadcast funded
    /// txs. This is DELIBERATELY not a resubmit to ARCADE: re-feeding ancestors
    /// to a stale Arcade validator is the #214 poisoning risk (a previously-SEEN
    /// ancestor can flip to REJECTED and cascade "parent rejected"), which is
    /// exactly why the pre-batch corroboration and the Arcade batch rung stay
    /// subject-first. Here the target is a HEALTHY second broadcaster whose
    /// mempool we WANT to hold the parent so it can validate the child.
    async fn corroborate_batch(
        &self,
        efs: &[EfTx],
        subject_txid: &str,
    ) -> Result<ArcOutcome, String> {
        let started = worker::js_sys::Date::now();
        // bsv-low #621: the LAST call's accepting broadcaster; the subject's verdict is always the last call
        // (subject-first's accept returns at once; otherwise the primed subject closes the walk)
        let last_by: std::rc::Rc<std::cell::Cell<Option<crate::ops::SeenSource>>> = Default::default();
        let walk = corroborate_batch_with(efs, subject_txid, self.legs, |ef| {
            let last_by = last_by.clone();
            async move {
                let (res, by) = self.corroborate_tx(&ef.txid, &hex::encode(&ef.ef)).await;
                last_by.set(by);
                res
            }
        })
        .await;
        let res = match walk {
            LegWalk::Decided(res) => {
                if matches!(res, Ok(ArcOutcome::Accepted(_))) {
                    self.note_witness(last_by.get(), None);
                }
                res
            }
            // NL-6d / ARCREGD-H2: preserve pause through the typed ladder
            // adapter. No later rung runs; the route defers from this cursor.
            LegWalk::Paused { reached } => {
                self.legs_paused.set(Some(reached));
                gate_log(&format!(
                    "[arcade] {subject_txid} corroboration paused at ancestor {reached} of {} (this invocation's \
                     window: from {}, {} legs); the rest is deferred (NL-6d)",
                    efs.len().saturating_sub(1),
                    self.legs.from,
                    self.legs.budget
                ));
                Err(format!(
                    "corroboration of {subject_txid} paused at ancestor {reached} of {}: the rest of the walk is \
                     deferred, not refused (NL-6d)",
                    efs.len().saturating_sub(1)
                ))
            }
        };
        self.corroborate_ms
            .set(self.corroborate_ms.get() + (worker::js_sys::Date::now() - started));
        res
    }

    fn tx_endpoint(&self) -> String {
        format!("{}/tx", self.base_url)
    }
    fn status_endpoint(&self, txid: &str) -> String {
        format!("{}/tx/{}", self.base_url, txid)
    }

    /// Convert a BEEF hex to its unproven EF legs and gate on SEEN. Convenience
    /// wrapper over [`broadcast_efs_gated`](Self::broadcast_efs_gated).
    pub async fn broadcast_beef_gated(&self, beef_hex: &str) -> Result<ArcOutcome, String> {
        let beef_bytes = hex::decode(beef_hex.trim()).map_err(|e| format!("BEEF hex: {e}"))?;
        let (efs, subject_txid) =
            beef_to_ef_batch(&beef_bytes).map_err(|e| format!("EF conversion: {e}"))?;
        // #268: when every leg claims a bump (efs empty), the subject's RAW
        // is the mined-claim corroboration body.
        let mined_subject_raw = if efs.is_empty() {
            crate::ef::proven_subject_raw(&beef_bytes)
        } else {
            None
        };
        // #519: a caller without a ledger view treats an absent Arcade-terminal subject as YOUNG (the retryable word,
        // never a definitive 422 it cannot justify by age); the route passes the ledger's own age.
        self.broadcast_efs_gated(
            &efs,
            &subject_txid,
            mined_subject_raw.as_deref(),
            std::future::ready(true),
        )
        .await
    }

    /// Submit `efs` (unproven Extended-Format legs, dependency order) to Arcade
    /// and gate on the SUBJECT reaching `SEEN_ON_NETWORK`.
    ///
    /// Mirrors [`broadcast_tx_hex_gated`]'s `Result<ArcOutcome, String>`
    /// contract so the broadcast-gated route is a drop-in swap:
    /// - `Ok(Accepted(txid))` — the network took the subject (admit may proceed);
    /// - `Ok(Rejected(reason))` — Arcade definitively refused it (admit nothing);
    /// - `Err(transport)` — submit/gate transport trouble or never-SEEN timeout
    ///   (fail-closed: the caller falls back to its own direct broadcast).
    ///
    /// An empty `efs` (every tx CLAIMS a bump — including the subject) is NO
    /// LONGER an ungated no-op success (bsv-low#268): the bump is
    /// submitter-asserted and never validated here, so the "already mined"
    /// claim is corroborated against a real provider via the subject's RAW
    /// bytes (`mined_subject_raw`); without the corroborator's genuine
    /// accept — or without the raw itself — admission is refused (`Err` →
    /// 502, retryable).
    ///
    /// SUBJECT-ONLY + ADAPTIVE RESUBMIT (#209/#211). Mainnet-proven: Arcade
    /// resolves unconfirmed parents from the live network, so submitting the
    /// SUBJECT ALONE succeeds even 8+ unconfirmed ancestors deep — we no longer
    /// push the whole ancestry batch on the money path. If the subject is
    /// submitted (202) but never becomes SEEN and goes to a fatal status, that
    /// shape is AMBIGUOUS (a missing parent is character-identical to a genuine
    /// double-spend) and Arcade does NOT self-heal orphans — so we EXPLICITLY
    /// resubmit (subject again, then the full ancestry batch); waiting is proven
    /// useless. A resubmit of a real double-spend is safe: it fails identically,
    /// costing one round-trip on an already-terminal case. Because of that
    /// ambiguity we NEVER report "missing parent" — the reason stays
    /// "network did not accept; retried".
    ///
    /// #214: Arcade's async REJECTED is additionally NOT trusted on its own —
    /// its validator view has gone provably stale (REJECTED for txs that MINED)
    /// — so before an exhausted ladder becomes a definitive `Rejected` (→ 422,
    /// which the client treats as terminal by design), a SECOND broadcaster
    /// (TAAL → GorillaPool, `corroborate_tx_hex`) must corroborate. Its real
    /// network accept admits; its rejection confirms the 422; anything else is
    /// an honest `Err`/502. A synchronous validation failure (SyncRejected)
    /// stays uncorroborated — see `ladder_step`.
    ///
    /// #267: Arcade's ACCEPT is not trusted on its own either, when the
    /// subject has UNPROVEN ancestry — every accept-shaped exit passes
    /// `gate_accept_claim_with` (corroborate-on-accept; a single-EF subject
    /// keeps the fast path — see that function's honest-residual note and
    /// bsv-low#268). And an ORPHAN view (`SEEN_IN_ORPHAN_MEMPOOL`)
    /// short-circuits the subject-only rungs straight to the ancestry rungs —
    /// the orphan answer means "missing parents", so it is answered with
    /// parents, never with a Pending→timeout→502 and never with an admit.
    ///
    /// This is a thin transport-injection wrapper: the ladder control flow
    /// lives in `broadcast_efs_gated_with` (natively wiring-tested); this
    /// method supplies the real Arcade submit/poll and TAAL→GorillaPool
    /// corroboration transports.
    pub async fn broadcast_efs_gated<Y>(
        &self,
        efs: &[EfTx],
        subject_txid: &str,
        mined_subject_raw: Option<&[u8]>,
        // #519 (the gate's MEDIUM-1): "the admission is younger than `REFUSAL_ABSENT_MIN_AGE_MS`, or unknown",
        // awaited only when an Arcade-terminal subject reads absent at the indexers (a lazy ledger read).
        subject_young: Y,
    ) -> Result<ArcOutcome, String>
    where
        Y: std::future::Future<Output = bool>,
    {
        self.begin_request(subject_txid);
        // The subject's own EF is what we broadcast first (subject-only).
        // `None` ONLY on the #268 mined-claim path (efs empty), where no
        // submit rung ever runs — the pure control flow corroborates the
        // claim and returns before touching a rung.
        let subject_ef = efs.iter().find(|e| e.txid == subject_txid);
        if !efs.is_empty() && subject_ef.is_none() {
            return Err(format!("subject {subject_txid} not present in EF batch"));
        }
        // bsv-low #836 fold (the lens's M1): the subject's own lock, read from the parsed subject the EF batch
        // converted (no Extended Format bytes are parsed back), or from the mined claim's raw
        self.subject_lock.set(gated_subject_lock(subject_ef, mined_subject_raw));

        // INCIDENT D1-CALLBACK-FLOOD 2026-09-01 — pre-flight status probe: a
        // RE-PRESENT of a subject Arcade already witnessed ≥SEEN skips the
        // whole ladder. Every skipped rung is one fewer POST and, decisively,
        // one fewer CALLBACK REGISTRATION — the incident's flood was Arcade
        // fanning status flips to thousands of registrations accumulated by
        // ladder re-presents of the same subjects (client retry ladders, the
        // tower's 5-min sweep). The bar is IDENTICAL to the ladder's own
        // accept (`network_witnessed` = the #371 one-GET ≥SEEN witness, gated
        // on the echoed txid), so this is the same verdict cheaper, not a
        // weaker one. A probe miss (unknown/orphan/fatal/transport) changes
        // nothing — the ladder runs exactly as before.
        let mut probe = self.tx_status(subject_txid).await;
        // bsv-low #836: Arcade stores its peer's TX_LOCK_TIME line as a terminal REJECTED and never re-validates it
        // ("resubmit after the locktime expires"). The door re-feeds the subject ONCE an isolate, subject only,
        // never registering a callback, and reads Arcade again: inside the hold as soon as the verified tip has
        // reached the subject's own lock (a SEEN then takes the pre-flight accept below; every other end stays
        // the hold's retryable answer), and past the bound (the fresh look judged as every terminal word)
        if let Some((why, fresh)) = self.refeed_non_final(&probe, subject_txid, subject_ef).await {
            let (look, note) = match probe.as_ref() {
                Some(stored) => probe_after_refeed(why, subject_txid, stored, fresh),
                None => (None, None),
            };
            if let Some(note) = note {
                self.not_final_seen.note(note);
            }
            if look.is_some() {
                probe = look;
            }
        }
        let probe_is_subject = probe
            .as_ref()
            .is_some_and(|r| r.txid.eq_ignore_ascii_case(subject_txid));
        let probe_status = probe.as_ref().map(|r| r.tx_status.as_str()).unwrap_or("");
        // bsv-low #636: the probe reads Arcade's STORED status (the row's last transition at its stamp), never fresh
        // evidence: it latches nothing at the door (the pending watch reads the same store 2 to 18 s later and owns
        // the latch) and, under an OPEN eviction, goes on only on a stamp after the eviction AND inside #612's 30
        // minute bound: a stored SEEN older than the eviction, unstamped, or stamped after it but past the bound is
        // the stored echo's 502 (the B-DOOR-3 lens's M1: for the last no door path readmits until its MINED push or
        // the operator; counted `stored_echo_under_eviction`)
        if let Some(answer) =
            self.take_probe(probe.as_ref(), subject_txid, worker::Date::now().as_millis() as i64)
        {
            let stamp = probe.as_ref().and_then(|r| r.timestamp.as_deref()).unwrap_or("no stamp");
            gate_log(&match &answer {
                Ok(_) => format!(
                    "[arcade] {subject_txid} already >= {ARCADE_GATE_STATUS} (pre-flight probe, stored at {stamp}): ladder + callback re-registration skipped; admitted PENDING, the pending watch owns the latch (#636)"
                ),
                Err(_) => format!(
                    "[arcade] {subject_txid} already >= {ARCADE_GATE_STATUS} (pre-flight probe, stored at {stamp}) under an OPEN eviction: a stored word before the eviction or past the 30 min bound never readmits (#636)"
                ),
            });
            return answer;
        }
        // TERMINAL AT ARCADE → NEVER RE-FEED IT (INCIDENT D1-CALLBACK-FLOOD
        // 2026-09-01, the wedge): a subject Arcade holds at REJECTED /
        // DOUBLE_SPEND_ATTEMPTED never touches an Arcade rung again (re-POSTing
        // it buys nothing but another spin of its durable-retry engine and,
        // before the register-once rule below, another callback registration).
        // #214 stands — Arcade's REJECTED alone is not the verdict — but since
        // bsv-low #519 (2026-09-21) the second source is the CHAIN'S INDEXERS,
        // not a corroborating broadcaster: a broadcaster answers a known txid
        // with its stored status, and that echo readmitted a refused JOIN's
        // evicted pot six hours after the network settled against it.
        if probe_is_subject && matches!(classify_arcade_status(probe_status), GateVerdict::Fatal) {
            let started = worker::js_sys::Date::now();
            let extra_info = probe.as_ref().map(|r| r.extra_info.as_str()).unwrap_or("");
            let (mut presence, mut source) = self.terminal_presence(subject_txid, started).await;
            // #602: the age floor applies to absence and mempool-only presence; bsv-low #920: never to absence
            // under an OPEN eviction (`terminal_reads_age`)
            let young = if terminal_reads_age(&presence, self.evicted_at_ms.is_some()) {
                subject_young.await
            } else {
                false
            };
            // the delta-verify's LOW: a 422 rests on a FRESH read — a memoised Absent taken while the subject was
            // young must not carry it across the floor (the client's direct leg may have landed it meanwhile)
            if must_reask_before_refusing(presence, young, source) {
                let (p, src) = self.terminal_presence_fresh(subject_txid, started).await;
                presence = p;
                source = src;
            }
            // remembered only AFTER the age decision (the second delta-verify's residual): a young Absent is never
            // memoised, so a memo Absent was itself an old fresh read and may decide a refusal within its minute —
            // the dedupe of one refused txid's re-present loop (LOW-3) stands beside the fresh-read rule
            if source == "couriers" {
                self.terminal_remember(subject_txid, presence, young, started);
            }
            // bsv-low #836 fold: the chain's bound, asked only when Arcade's text names TX_LOCK_TIME
            let bound = if crate::door_words::lock_time_not_final(probe_status, extra_info).is_some() {
                self.lock_bound().await
            } else {
                crate::door_words::LockBound::default()
            };
            let judgement = TerminalJudgement::of_word(
                presence,
                young,
                source == "capped",
                probe_status,
                extra_info,
                &bound,
            );
            self.terminal_ms
                .set(self.terminal_ms.get() + (worker::js_sys::Date::now() - started));
            self.terminal_judged.set(Some(judgement));
            gate_log(&format!(
                "[arcade] {subject_txid} held TERMINAL by Arcade ({probe_status}) — skipping every Arcade rung; judged by the indexers ({source}: {presence:?}{}) → {judgement:?}, never a broadcaster's echo (#519)",
                if young { ", the admission young" } else { "" }
            ));
            return terminal_at_arcade_by_presence(
                presence,
                young,
                subject_txid,
                probe_status,
                extra_info,
                &bound,
            );
        }
        // REGISTER ONCE PER TXID: a subject Arcade already holds (pending,
        // orphan, or terminal) has its callback registered from its first
        // presentation, and Arcade accumulates a fresh registration per POST
        // — the incident's fuel. Only a subject Arcade does not know gets the
        // callback headers on this ladder. The ladder itself still runs (a
        // re-present with ancestry can turn an orphan into an accept).
        let register_callback = !probe_is_subject;
        if !register_callback {
            gate_log(&format!(
                "[arcade] {subject_txid} already known to Arcade — re-presenting WITHOUT callback re-registration"
            ));
        }

        let (answer, paused) = broadcast_efs_gated_in_window_with(
            efs.len(),
            subject_txid,
            self.legs,
            |rung, registration_budget| async move {
                let subject_ef = subject_ef
                    .ok_or_else(|| format!("subject {subject_txid} has no EF leg"))?;
                match rung {
                    SubmitRung::SubjectOnly { graced } => {
                        self.submit_once_and_gate(
                            &self.tx_endpoint(),
                            &subject_ef.ef,
                            subject_txid,
                            1,
                            if graced { ARCADE_SEEN_GRACE_MS } else { ARCADE_WAIT_TIMEOUT_MS },
                            register_callback,
                        )
                        .await
                    }
                    SubmitRung::FullBatch => {
                        // Only single-leg /tx posts register; the full /txs feed below never does.
                        // #640: 32 ancestors per request, 256 per consumer run,
                        // nearest registrations first; feed the whole batch parents-first.
                        // Each /tx body carries only the leg named by its token.
                        // The single-subject body enables the echoed-status short-circuit
                        // here too: admit-fast Pending answers AcceptedPending; its
                        // pending watch is armed by the route, with no SEEN poll.
                        let (answer, skipped) = register_full_batch_with(
                            efs, subject_txid, LegWindow { from: 0, budget: registration_budget },
                            |leg| async move {
                                overlay_engine::gasp::race_or_deadline(
                                    self.tx_status(&leg.txid), sleep_ms(2_000),
                                ).await.flatten()
                            },
                            |leg, register| async move {
                                // Best effort, including a hung Arcade: never hold the subject.
                                let _ = overlay_engine::gasp::race_or_deadline(
                                    self.submit_ef(&self.tx_endpoint(), &leg.txid, &leg.ef, register),
                                    sleep_ms(2_000),
                                ).await;
                            },
                            |legs| async move {
                                let body: Vec<u8> = legs.iter().flat_map(|leg| leg.ef.iter().copied()).collect();
                                let _ = self.post_ef_raw(
                                    &format!("{}/txs", self.base_url), subject_txid, &body, false,
                                ).await;
                            },
                            |leg| async move {
                                self.submit_once_and_gate(
                                    &self.tx_endpoint(), &leg.ef, &leg.txid, 1,
                                    ARCADE_WAIT_TIMEOUT_MS, register_callback,
                                ).await
                            },
                        ).await;
                        self.registration_skipped.set(self.registration_skipped.get() + skipped);
                        answer
                    }
                }
            },
            |kind| async move {
                let answer = match kind {
                    CorroborationKind::SubjectOnly => {
                        match subject_ef {
                            Some(subject_ef) => self.corroborate_subject(subject_ef).await,
                            None => Err(format!("subject {subject_txid} has no EF leg")),
                        }
                    }
                    CorroborationKind::WithAncestry => {
                        self.corroborate_batch(efs, subject_txid).await
                    }
                    // #268: the "already mined" claim probe. No raw in the
                    // BEEF (txid-only subject) → inconclusive → refuse.
                    CorroborationKind::MinedClaim => match mined_subject_raw {
                        Some(raw) => self.corroborate_mined_raw(subject_txid, raw).await,
                        None => Err(format!(
                            "all-proven BEEF for {subject_txid} carries no subject raw — cannot corroborate the mined-claim; refusing to admit (#268)"
                        )),
                    },
                };
                // bsv-low #637: after a duplicate echo, the corroboration is its accept claim's
                if self.duplicate_echo.get() && answer.is_err() {
                    self.claim_unconfirmed.set(true);
                }
                match self.legs_paused.get() {
                    Some(reached) => LegWalk::Paused { reached },
                    None => LegWalk::Decided(answer),
                }
            },
        ).await;
        self.legs_paused.set(paused);
        let (answer, held) = self.not_final_seen.end(answer);
        if held {
            self.terminal_judged.set(Some(TerminalJudgement::NotFinal));
        }
        answer
    }

    /// Submit one EF body and SEEN-gate the subject: submit → (echoed-status
    /// short-circuit) → poll. Returns a [`GateStep`]; `Err` is transport
    /// trouble the caller falls back on. `batch_len == 1` enables the
    /// echoed-status short-circuit (a single-tx submit body carries the current
    /// txStatus; a resubmit of a known tx can come back already SEEN/MINED).
    async fn submit_once_and_gate(
        &self,
        endpoint: &str,
        body: &[u8],
        subject_txid: &str,
        batch_len: usize,
        poll_budget_ms: u64,
        register_callback: bool,
    ) -> Result<GateStep, String> {
        let submit_body = match submit_entry(
            self.submit_ef(endpoint, subject_txid, body, register_callback)
                .await,
        ) {
            SubmitEntry::Proceed(b) => b,
            SubmitEntry::Step(step) => return Ok(step),
            SubmitEntry::Transport(e) => return Err(e),
        };

        // A single submit echoes the current status; a resubmit of a known tx
        // can come back already SEEN/MINED, satisfying the gate without a poll.
        if batch_len == 1 {
            if let Ok(parsed) = serde_json::from_str::<ArcadeStatusResponse>(&submit_body) {
                if !parsed.txid.is_empty() && parsed.txid != subject_txid {
                    // Never gate/admit under a mismatched identity.
                    return Err(format!(
                        "Arcade txid {} != local subject txid {subject_txid}",
                        parsed.txid
                    ));
                }
                match classify_arcade_status(&parsed.tx_status) {
                    GateVerdict::Reached => {
                        self.note_reached_echo(subject_txid);
                        if !submit_echo_is_fresh(
                            parsed.timestamp.as_deref(),
                            worker::Date::now().as_millis() as i64,
                            self.evicted_at_ms,
                        ) {
                            return Err(STORED_ECHO_UNDER_EVICTION.into());
                        }
                        // Witnessed mode still corroborates; a duplicate of a STANDING admission whose
                        // corroborator is inconclusive is the route's pending ack (bsv-low #637).
                        worker::console_log!(
                            "[arcade] {subject_txid} accepted at {} (no poll needed)",
                            parsed.tx_status
                        );
                        if !self.fast_answer {
                            // bsv-low #621: the witnessed mode's stored echo names the latch (the POST echo
                            // carries no stamp: the overlay's clock)
                            self.note_witness(Some(crate::ops::SeenSource::Arcade), None);
                        }
                        return Ok(reached_submit_echo(self.fast_answer));
                    }
                    GateVerdict::Fatal => {
                        // bsv-low #836: a non-final word inside the chain's bound is noted, and the ladder runs
                        // on (the resubmit, the corroborator: an accept admits); its END is the retryable answer
                        // in place of a refusal or an inconclusive word ([`NotFinalHold`])
                        let nf = self
                            .not_final_now(&parsed.tx_status, &parsed.extra_info)
                            .await;
                        return Ok(self.not_final_seen.fatal_step(
                            subject_txid,
                            &parsed.tx_status,
                            &parsed.extra_info,
                            nf.as_ref(),
                        ));
                    }
                    // #267: an echoed ORPHAN view stops the gate here — no
                    // poll (waiting cannot conjure the missing parents).
                    GateVerdict::Orphan => {
                        return Ok(GateStep::Orphan(arcade_fatal_reason(
                            subject_txid,
                            &parsed.tx_status,
                            &parsed.extra_info,
                        )));
                    }
                    GateVerdict::Pending => {
                        // admit-fast: a sync accept below SEEN IS the answer
                        // when the fast answer is on — nothing polled on the
                        // wire; the pending watch and the callbacks witness
                        // it in the background.
                        if self.fast_answer {
                            worker::console_log!(
                                "[arcade] {subject_txid} sync-accepted at {} — fast answer (admit-fast): the witness is the background's",
                                parsed.tx_status
                            );
                            return Ok(GateStep::SyncAccepted);
                        }
                    }
                }
            }
        }

        self.poll_for_status(subject_txid, poll_budget_ms).await
    }

    /// POST the EF body to `endpoint` (callback headers set) and CLASSIFY the
    /// response (#213): a synchronous HTTP 400 validation-failure is a
    /// definitive per-tx rejection ([`SubmitOutcome::SyncRejected`]), NOT
    /// transport. Genuine transport failures (5xx, auth, misroute, 429,
    /// timeouts, connection errors) stay [`SubmitOutcome::Transport`].
    async fn submit_ef(
        &self,
        endpoint: &str,
        token: &str,
        body: &[u8],
        register_callback: bool,
    ) -> SubmitOutcome {
        // #413 instrumentation (2026-08-26): the phantom forensics found an
        // arcade POST answering in 34 ms with no record ever created, and the
        // leg's status/latency was invisible in every log. One line per POST:
        // cheap, and the next anomaly names itself.
        let t0 = worker::js_sys::Date::now();
        let out = match self
            .post_ef_raw(endpoint, token, body, register_callback)
            .await
        {
            Ok((status, text)) => {
                gate_log(&format!(
                    "[arcade] POST {} → HTTP {status} in {:.0}ms ({} bytes sent, body head: {})",
                    endpoint,
                    worker::js_sys::Date::now() - t0,
                    body.len(),
                    &text.chars().take(80).collect::<String>()
                ));
                classify_submit_response(status, &text)
            }
            Err(transport) => {
                gate_log(&format!(
                    "[arcade] POST {} TRANSPORT-FAILED in {:.0}ms ({} bytes sent): {}",
                    endpoint,
                    worker::js_sys::Date::now() - t0,
                    body.len(),
                    &transport.chars().take(120).collect::<String>()
                ));
                SubmitOutcome::Transport(transport)
            }
        };
        out
    }

    /// POST the EF body to `endpoint`, registering the callback headers, and
    /// return `(http_status, body)`. `Err` only for a genuine fetch/transport
    /// failure (connection refused, DNS, etc.) — the HTTP status is handed back
    /// verbatim for the caller to classify.
    async fn post_ef_raw(
        &self,
        endpoint: &str,
        token: &str,
        body: &[u8],
        register_callback: bool,
    ) -> Result<(u16, String), String> {
        use worker::js_sys::Uint8Array;

        let headers = worker::Headers::new();
        let _ = headers.set("Content-Type", "application/octet-stream");
        let _ = headers.set("User-Agent", OVERLAY_USER_AGENT);
        // Each leg's own txid scopes its status stream and authenticates
        // its MINED webhook to /arc-ingest (bsv-low #640).
        // `register_callback == false` (INCIDENT D1-CALLBACK-FLOOD 2026-09-01:
        // a re-present of a subject Arcade already holds) sends NEITHER
        // callback header: Arcade accumulates one registration per POST, and
        // the first presentation already registered this txid.
        if register_callback {
            let _ = headers.set("X-CallbackToken", token);
            // INCIDENT D1-CALLBACK-FLOOD 2026-09-01: `X-FullStatusUpdates: true`
            // is GONE. It subscribed every registration to every lifecycle flip,
            // and nothing consumed those: the SEEN gate POLLS `GET /tx/{txid}`
            // (never the webhook), and `/arc-ingest` discards non-MINED bodies.
            // Meanwhile Arcade's retry engine, wedged on ~51 network-invalid txs
            // (retryCount 1,483 and climbing on a tx whose extraInfo already said
            // "giving up"), fanned EVERY flip to EVERY registration accumulated
            // by re-presents — ~370 webhooks/s, 32M/day, ~$37/day. Default
            // registrations still deliver the two statuses we act on: MINED
            // (the merklePath push) and the terminal verdicts `/arc-ingest` now
            // records. Never reintroduce full-status without a consumer.
            if let Some(ref cb) = self.callback_url {
                let _ = headers.set("X-CallbackUrl", cb);
            }
        }

        let mut init = worker::RequestInit::new();
        init.with_method(worker::Method::Post);
        init.with_headers(headers);
        init.with_body(Some(Uint8Array::from(body).into()));

        let request = worker::Request::new_with_init(endpoint, &init)
            .map_err(|e| format!("Failed to create Arcade request: {e}"))?;
        let mut response = worker::Fetch::Request(request)
            .send()
            .await
            .map_err(|e| format!("Arcade fetch {endpoint} failed: {e}"))?;

        let status = response.status_code();
        let text = response.text().await.unwrap_or_default();
        Ok((status, text))
    }

    /// Best-effort EF submit for the engine's generic-broadcast slot (non-money
    /// `CurrentTx`). 2xx accept-for-processing → the body; anything else → `Err`
    /// (the engine treats it as non-fatal). The money path uses
    /// [`submit_once_and_gate`](Self::submit_once_and_gate).
    async fn post_ef(&self, endpoint: &str, token: &str, body: &[u8]) -> Result<String, String> {
        // The engine slot only fires for a tx not yet applied (the all-dupe
        // skip), i.e. a first presentation — register.
        let (status, text) = self.post_ef_raw(endpoint, token, body, true).await?;
        if !(200..300).contains(&status) {
            return Err(format!("Arcade submit HTTP {status}: {text}"));
        }
        Ok(text)
    }

    /// Poll `GET /tx/{txid}` until the subject reaches the gate (or better),
    /// hits a fatal status, surfaces an ORPHAN view (#267 — routed to the
    /// ancestry rungs, not waited out), or `budget_ms` elapses. Timeout →
    /// [`GateStep::AcceptedUnseen`] (#397): the POST was accepted
    /// synchronously (this poll only ever runs after
    /// [`SubmitEntry::Proceed`]), so a silent tracker is a LAGGING tracker —
    /// the ladder answers it with the second broadcaster, never with an
    /// admit and never by waiting the lag out.
    async fn poll_for_status(&self, txid: &str, budget_ms: u64) -> Result<GateStep, String> {
        let started = worker::js_sys::Date::now();
        // Accumulate this loop's wall-clock into `poll_ms` on EVERY exit —
        // scopeguard-free: the loop has 3 exits, each stamps before return.
        let stamp = |cell: &std::cell::Cell<f64>| {
            cell.set(cell.get() + (worker::js_sys::Date::now() - started));
        };
        let mut waited = 0u64;
        loop {
            if let Some(resp) = self.tx_status(txid).await {
                // GATE on `tx_status` ONLY — never `extra_info` (stale-extraInfo
                // trap, #213: a recovered orphan returns a healthy status with
                // the OLD failure extraInfo still attached).
                match classify_arcade_status(&resp.tx_status) {
                    GateVerdict::Reached => {
                        worker::console_log!(
                            "[arcade] {txid} reached {} (polled {waited} ms)",
                            resp.tx_status
                        );
                        stamp(&self.poll_ms);
                        // bsv-low #621: Arcade's polled SEEN names the latch, at its own stamp
                        self.note_witness(
                            Some(crate::ops::SeenSource::Arcade),
                            resp.timestamp
                                .as_deref()
                                .and_then(crate::proof_fetcher::rfc3339_utc_ms),
                        );
                        return Ok(GateStep::Accepted);
                    }
                    GateVerdict::Fatal => {
                        // #209: fold the captured extra_info into the reason text
                        // (reason ONLY — the gate above already decided on status).
                        stamp(&self.poll_ms);
                        // bsv-low #836: a non-final word inside the chain's bound is noted for the ladder's end
                        // ([`NotFinalHold`]); the ladder runs on
                        let nf = self.not_final_now(&resp.tx_status, &resp.extra_info).await;
                        return Ok(self.not_final_seen.fatal_step(
                            txid,
                            &resp.tx_status,
                            &resp.extra_info,
                            nf.as_ref(),
                        ));
                    }
                    // #267: an ORPHAN view ends the poll immediately —
                    // `SEEN_IN_ORPHAN_MEMPOOL` used to rank 0 → Pending →
                    // 20s timeout → 502, when the answer ("missing parents")
                    // was already in hand. Route to the ancestry rungs.
                    GateVerdict::Orphan => {
                        stamp(&self.poll_ms);
                        return Ok(GateStep::Orphan(arcade_fatal_reason(
                            txid,
                            &resp.tx_status,
                            &resp.extra_info,
                        )));
                    }
                    GateVerdict::Pending => {}
                }
            }
            if waited >= budget_ms {
                stamp(&self.poll_ms);
                worker::console_log!(
                    "[arcade] {txid} sync-accepted but not {ARCADE_GATE_STATUS} within {}ms — tracker lagging (#397)",
                    budget_ms
                );
                return Ok(GateStep::AcceptedUnseen);
            }
            sleep_ms(ARCADE_POLL_INTERVAL_MS).await;
            waited += ARCADE_POLL_INTERVAL_MS;
        }
    }

    /// bsv-low #371: does Arcade ITSELF report `txid` at SEEN_ON_NETWORK or
    /// better? One `GET /tx/{txid}`, no polling. `Orphan` is NOT seen (#267:
    /// an orphan-pool residence is not a network accept), a fatal status is
    /// not seen, an unknown txid / transport fault is not seen — every
    /// non-Reached answer degrades to `false`, which for the caller means
    /// "no latch, the merkle bar stays" (the pre-#371 behaviour). The echoed
    /// txid MUST match the asked one (gate L4): Arcade's `GET /tx/{txid}`
    /// always echoes the subject (#213 recorded bodies), so an absent or
    /// different echo is an upstream answering about something else — it
    /// must never latch OUR subject. Fails toward the merkle bar only.
    pub async fn network_witnessed(&self, txid: &str) -> bool {
        self.network_seen_stamp(txid).await.is_some()
    }

    /// bsv-low #621 (L5): [`Self::network_witnessed`] with Arcade's own stamp of the status: `Some(stamp)` when
    /// Arcade's live word is SEEN or better for THIS txid (`stamp` its `timestamp` in ms, `None` when the body
    /// carries none or an unreadable one), `None` when it is not.
    pub async fn network_seen_stamp(&self, txid: &str) -> Option<Option<i64>> {
        match self.tx_status(txid).await {
            Some(r)
                if r.txid.eq_ignore_ascii_case(txid)
                    && matches!(classify_arcade_status(&r.tx_status), GateVerdict::Reached) =>
            {
                Some(r.timestamp.as_deref().and_then(crate::proof_fetcher::rfc3339_utc_ms))
            }
            _ => None,
        }
    }

    /// bsv-low #836: a probe that reads Arcade's non-final word for the subject, re-fed when [`refeed_now`] says so
    /// (inside the hold once the verified tip has reached the subject's own lock; past the bound; one per txid an
    /// isolate): subject only, with NO callback registration (the D1-CALLBACK-FLOOD rule stands for every other
    /// terminal word), bounded at 2 s, then Arcade asked again. `Some((why, look))`: re-fed, and the fresh look
    /// ([`probe_after_refeed`] says what replaces the probe); `None`: no re-feed (no lock-time word, the lock not
    /// reached, no tip, no subject leg, already re-fed here).
    async fn refeed_non_final(
        &self,
        probe: &Option<ArcadeStatusResponse>,
        subject_txid: &str,
        subject_ef: Option<&EfTx>,
    ) -> Option<(Refeed, Option<ArcadeStatusResponse>)> {
        let p = probe.as_ref().filter(|r| r.txid.eq_ignore_ascii_case(subject_txid))?;
        crate::door_words::lock_time_not_final(&p.tx_status, &p.extra_info)?;
        let bound = self.lock_bound().await;
        let why = refeed_now(&p.tx_status, &p.extra_info, &bound, subject_ef.is_some(), subject_txid)?;
        let leg = subject_ef?;
        gate_log(&format!(
            "[arcade] {subject_txid} {} TX_LOCK_TIME, {} (tip {:?}): re-fed once, subject only, no callback (#836)",
            p.tx_status,
            match why {
                Refeed::LockReached => "inside the hold with its lock reached",
                Refeed::PastBound => "past the chain's bound",
            },
            bound.tip
        ));
        let _ = overlay_engine::gasp::race_or_deadline(
            self.submit_ef(&self.tx_endpoint(), subject_txid, &leg.ef, false),
            sleep_ms(2_000),
        )
        .await;
        Some((why, self.tx_status(subject_txid).await))
    }

    /// admit-fast: ONE `GET /tx/{txid}` classified for the pending watch (the
    /// background job behind a fast admission). The echoed txid must match
    /// the asked one (gate L4), else `Unknown` — an upstream answering about
    /// something else never witnesses, never condemns, OUR subject.
    pub(crate) async fn witness_look(&self, txid: &str) -> WitnessLook {
        match self.tx_status(txid).await {
            Some(r) if r.txid.eq_ignore_ascii_case(txid) => {
                witness_look_of(r.tx_status, r.extra_info, r.timestamp.as_deref())
            }
            _ => WitnessLook::Unknown,
        }
    }

    /// `GET /tx/{txid}` → the parsed status response if Arcade knows the txid
    /// (non-empty `txStatus`), else `None`. Carries `extra_info` for reason
    /// text — see the [`ArcadeStatusResponse`] stale-extraInfo trap note.
    async fn tx_status(&self, txid: &str) -> Option<ArcadeStatusResponse> {
        let url = self.status_endpoint(txid);
        let headers = worker::Headers::new();
        let _ = headers.set("User-Agent", OVERLAY_USER_AGENT);
        let mut init = worker::RequestInit::new();
        init.with_method(worker::Method::Get);
        init.with_headers(headers);
        let mut observation = self.courier_counters.as_ref().map(|c| c.attempt("arcade"));
        let mut outcome = crate::courier_counters::Outcome::Fault;
        let answer = async {
            let request = worker::Request::new_with_init(&url, &init).ok()?;
            let mut response = worker::Fetch::Request(request).send().await.ok()?;
            let status = response.status_code();
            outcome = crate::courier_counters::Outcome::response(status, false, true);
            if !(200..300).contains(&status) {
                return None;
            }
            let text = match response.text().await {
                Ok(text) => text,
                Err(_) => {
                    outcome = crate::courier_counters::Outcome::Fault;
                    return None;
                }
            };
            let parsed: ArcadeStatusResponse = serde_json::from_str(&text).ok()?;
            if parsed.tx_status.is_empty() {
                None
            } else {
                outcome = if parsed.txid.eq_ignore_ascii_case(txid) {
                    crate::courier_counters::Outcome::Ok
                } else {
                    crate::courier_counters::Outcome::Shape
                };
                Some(parsed)
            }
        }
        .await;
        crate::courier_counters::Attempt::set(&mut observation, outcome);
        answer
    }
}

#[async_trait(?Send)]
impl ArcBroadcaster for ArcadeBroadcaster {
    /// Engine generic-broadcast slot (non-money `CurrentTx` submits). Arcade is
    /// EF-only, so a bare raw tx is submitted best-effort and this returns the
    /// content-addressed txid on a 2xx accept-for-processing; the engine treats
    /// any error here as non-fatal. The money path uses `broadcast_efs_gated`.
    async fn broadcast(&self, raw_tx_hex: &str) -> Result<String, String> {
        let bytes = hex::decode(raw_tx_hex.trim()).map_err(|e| format!("raw tx hex: {e}"))?;
        let txid = bsv_rs::transaction::Transaction::from_hex(raw_tx_hex.trim())
            .map_err(|e| format!("parse raw tx: {e}"))?
            .id();
        // 2xx accept-for-processing is success for the engine's non-fatal path.
        let _ = self.post_ef(&self.tx_endpoint(), &txid, &bytes).await?;
        Ok(txid)
    }
}

/// The shipped ladder over a second submit in the witnessed mode, for the pin that follows it into the pending
/// watch (`admit_fast`): Arcade's own step, then the second broadcaster's wire answer.
#[cfg(test)]
pub(crate) async fn second_submit_answer(
    legs: usize,
    subject_txid: &str,
    tracker_silent: bool,
    corroborator: (u16, &str),
) -> Result<ArcOutcome, String> {
    broadcast_efs_gated_with(
        legs,
        subject_txid,
        |_| async move {
            Ok(if tracker_silent {
                GateStep::AcceptedUnseen
            } else {
                reached_submit_echo(false)
            })
        },
        |_| async move { corroborator_verdict(corroborator.0, corroborator.1) },
    )
    .await
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic, reason = "test code")]
mod tests {
    use super::*;

    // ── #213: SYNCHRONOUS submit classification ─────────────────────────────
    //
    // These feed `classify_submit_response` the EXACT bodies Arcade returned on
    // mainnet (issue #213, real proof txids). routes.rs maps `SyncRejected` →
    // HTTP 422 (admit nothing) and `Transport` → HTTP 502 (fall back).

    /// The real HTTP 400 bodies Arcade returns SYNCHRONOUSLY for a definitive
    /// per-tx verdict (script + fee validate synchronously because EF inlines
    /// each input's source). Proof txids in #213.
    const ARCADE_SYNC_400_LOW_FEE: &str = r#"{"error":"transaction failed validation","reason":"TX_INVALID (31): GoBDK fail to ValidateTransaction -> TX_POLICY (39): transaction fee is too low -> UNKNOWN (0): insufficient-fee"}"#;
    const ARCADE_SYNC_400_BAD_SIG: &str = r#"{"error":"transaction failed validation","reason":"TX_INVALID (31): GoBDK fail to ValidateTransaction -> UNKNOWN (0): Script failed an OP_EQUALVERIFY operation"}"#;

    #[test]
    fn submit_sync_400_validation_failure_is_a_definitive_rejection() {
        // #213: the load-bearing fix — a synchronous 400 with the structured
        // {"error":"transaction failed validation",…} body is a DEFINITIVE
        // per-tx verdict (→ 422), never transport (→ 502 → the client
        // re-broadcasts a tx the network already refused).
        for body in [ARCADE_SYNC_400_LOW_FEE, ARCADE_SYNC_400_BAD_SIG] {
            match classify_submit_response(400, body) {
                SubmitOutcome::SyncRejected(reason) => {
                    // The structured `reason` is threaded through for the caller.
                    assert!(reason.contains("transaction failed validation"), "{reason}");
                }
                other => panic!("sync 400 must be SyncRejected, got {other:?}"),
            }
        }
    }

    #[test]
    fn submit_transport_failures_stay_transport_never_a_rejection() {
        // 5xx, auth (401/403), gateway misroute (404/405), rate-limit (429) and
        // an UNRECOGNISED 400 all fail SAFE to Transport — the caller falls back
        // (502) and we NEVER fabricate a definitive rejection from a body that
        // isn't the structured validation-failure shape.
        for (status, body) in [
            (500u16, "upstream boom"),
            (502, "bad gateway"),
            (503, "unavailable"),
            (401, "unauthorized"),
            (403, "forbidden"),
            (404, "not found"),
            (429, "slow down"),
            // A 400 that is NOT the {error:"transaction failed validation"} shape.
            (400, r#"{"error":"bad request","message":"missing header"}"#),
            (400, "plain text bad request"),
        ] {
            assert!(
                matches!(
                    classify_submit_response(status, body),
                    SubmitOutcome::Transport(_)
                ),
                "HTTP {status} must be Transport"
            );
        }
    }

    #[test]
    fn submit_2xx_is_processing_for_the_gate() {
        let body = r#"{"txid":"ab","txStatus":"RECEIVED"}"#;
        assert!(matches!(
            classify_submit_response(202, body),
            SubmitOutcome::Processing(_)
        ));
    }

    // ── #228 (arcade#260): the ADDITIVE `status` field in the 400 body ──────
    //
    // Arcade v0.10.1-alpha.1 (LIVE 2026-07-22) adds a structured `status` code
    // to the synchronous 400 JSON. 476 = NON-FINAL (nothing persisted
    // server-side → retryable); 466/467 = terminal; ABSENT = a pre-#260
    // responder, classified byte-for-byte as before. All through the real
    // producer, `classify_submit_response`.

    /// The post-#260 NON-FINAL 400: additive `status: 476` + retryable hint.
    const ARCADE_400_STATUS_476_NON_FINAL: &str = r#"{"error":"transaction failed validation","reason":"TX_INVALID (31): GoBDK fail to ValidateTransaction -> UNKNOWN (0): non-final transaction: retryable","status":476}"#;

    #[test]
    fn post260_status_476_non_final_is_retryable_transport_never_a_rejection() {
        // The load-bearing #228 fix: a 476 non-final 400 persists NOTHING
        // server-side and is retryable — classing it SyncRejected would
        // manufacture a definitive 422 for a tx that simply isn't final YET
        // (the #213 false-verdict class, inverted). It must be Transport (the
        // caller falls back / retries), even though the body ALSO carries the
        // pre-#260 `error: "transaction failed validation"` value.
        match classify_submit_response(400, ARCADE_400_STATUS_476_NON_FINAL) {
            SubmitOutcome::Transport(reason) => {
                assert!(reason.contains("476"), "{reason}");
                assert!(reason.contains("retryable"), "{reason}");
            }
            other => panic!("status 476 must be Transport (retryable), got {other:?}"),
        }
        // Same verdict when the error field is absent — the structured status
        // code alone decides.
        let bare = r#"{"reason":"non-final transaction","status":476}"#;
        assert!(matches!(
            classify_submit_response(400, bare),
            SubmitOutcome::Transport(_)
        ));
    }

    #[test]
    fn post260_status_467_is_terminal_and_does_not_retry() {
        // 467 = arcade StatusGeneric ← TX_INVALID (31): script/fee/policy,
        // computed from the tx bytes — provider-independent, definitive.
        let body = r#"{"error":"transaction failed validation","reason":"TX_INVALID (31): terminal verdict","status":467}"#;
        let step = match classify_submit_response(400, body) {
            SubmitOutcome::SyncRejected(r) => {
                assert!(r.contains("status 467"), "{r}");
                r
            }
            other => panic!("status 467 must be SyncRejected, got {other:?}"),
        };
        // Terminal all the way through the real producers: submit_entry keeps
        // it a SyncRejected step and ladder_step Returns, never Retries.
        let entry = submit_entry(SubmitOutcome::SyncRejected(step));
        let SubmitEntry::Step(gate_step) = entry else {
            panic!("467 must enter the gate as a step, got {entry:?}");
        };
        assert!(
            matches!(
                ladder_step(gate_step, "ab"),
                Ladder::Return(ArcOutcome::Rejected(_))
            ),
            "status 467 must terminate the ladder"
        );
    }

    #[test]
    fn post260_status_466_conflict_retries_and_corroborates_never_terminal() {
        // 466 = arcade StatusConflict ← TX_CONFLICTING (36): a double-spend
        // verdict from the propagation PEER'S mempool/UTXO view — the provably
        // stale-able #214/#213 class. Verified against arcade's own table
        // (errors/errors.go + propagator.go classifyFailureLine). Classing it
        // terminal would manufacture an uncorroborated false 422 for a tx a
        // stale view merely BELIEVES conflicted. Through the real producers:
        // classify → ViewRejected → submit_entry → AsyncRejected → ladder
        // Retry (whose exhaustion path is the #214 corroborator).
        let body = r#"{"error":"transaction failed validation","reason":"TX_CONFLICTING (36): double spend detected","status":466}"#;
        let outcome = classify_submit_response(400, body);
        let SubmitOutcome::ViewRejected(reason) = outcome else {
            panic!("status 466 must be ViewRejected (view verdict), got {outcome:?}");
        };
        assert!(reason.contains("466"), "{reason}");

        let entry = submit_entry(SubmitOutcome::ViewRejected(reason));
        let SubmitEntry::Step(step) = entry else {
            panic!("466 must enter the gate as a step, got {entry:?}");
        };
        assert!(
            matches!(step, GateStep::AsyncRejected(_)),
            "466 must join the async/ambiguous class, got {step:?}"
        );
        assert_eq!(
            ladder_step(step, "ab"),
            Ladder::Retry,
            "a 466 conflict must resubmit (and corroborate on exhaustion), never 422 outright"
        );
    }

    #[test]
    fn post260_absent_or_unrecognised_status_keeps_pre260_classification() {
        // ABSENT `status` (a pre-#260 responder): the original #213 bodies
        // classify exactly as before — SyncRejected on the whole-field error
        // equality. (Tolerance requirement of #228.)
        for body in [ARCADE_SYNC_400_LOW_FEE, ARCADE_SYNC_400_BAD_SIG] {
            assert!(matches!(
                classify_submit_response(400, body),
                SubmitOutcome::SyncRejected(_)
            ));
        }
        // An UNRECOGNISED status code falls through to the same pre-#260 path:
        // with the validation-failure error → SyncRejected …
        let unrecognised =
            r#"{"error":"transaction failed validation","reason":"fee too low","status":465}"#;
        assert!(matches!(
            classify_submit_response(400, unrecognised),
            SubmitOutcome::SyncRejected(_)
        ));
        // … and without it → Transport (never a fabricated rejection).
        let unrecognised_other = r#"{"error":"bad request","reason":"","status":465}"#;
        assert!(matches!(
            classify_submit_response(400, unrecognised_other),
            SubmitOutcome::Transport(_)
        ));
    }

    // ── #228 (arcade#260): cascade `parent rejected … : retryable` label ────

    /// The post-#260 cascade label around a REAL ledger txid (stable prefix,
    /// explicit retryable hint).
    const CASCADE_ANCESTOR: &str =
        "2c50a257da80421f8a31c98bedc728b19e437edff0e2e84b74278f4b20d82256";

    #[test]
    fn post260_cascade_retryable_sync_rejection_retries_the_ladder() {
        // A cascade rejection in SYNCHRONOUS dress: classified SyncRejected by
        // the real classifier, but the ladder must RETRY it — the verdict
        // depends on Arcade's (stale-able, #214) view of the ANCESTOR, not on
        // the EF body, so it is not the provider-independent terminal class.
        let body = format!(
            r#"{{"error":"transaction failed validation","reason":"parent rejected (ancestor {CASCADE_ANCESTOR}): retryable"}}"#
        );
        let step = match classify_submit_response(400, &body) {
            SubmitOutcome::SyncRejected(r) => GateStep::SyncRejected(r),
            other => panic!("cascade sync 400 must classify SyncRejected, got {other:?}"),
        };
        assert_eq!(
            ladder_step(step, "ab"),
            Ladder::Retry,
            "a cascade-retryable sync rejection must resubmit, not 422"
        );
    }

    #[test]
    fn post260_cascade_retryable_async_rejection_still_retries() {
        // The same label in ASYNC dress (poll → fatal status, extra_info
        // carries the cascade) — already a Retry today; pinned so the #228
        // adoption can never regress it.
        let reason = arcade_fatal_reason(
            "ab",
            "REJECTED",
            &format!("parent rejected (ancestor {CASCADE_ANCESTOR}): retryable"),
        );
        assert_eq!(
            ladder_step(GateStep::AsyncRejected(reason), "ab"),
            Ladder::Retry
        );
    }

    #[test]
    fn post260_cascade_without_the_retryable_hint_stays_terminal() {
        // Only the COMMITTED label (both halves) retries. A cascade-looking
        // reason WITHOUT the `: retryable` hint keeps today's terminal
        // behaviour — we never invent a retry from half a label.
        let body = format!(
            r#"{{"error":"transaction failed validation","reason":"parent rejected (ancestor {CASCADE_ANCESTOR}): double spend"}}"#
        );
        let step = match classify_submit_response(400, &body) {
            SubmitOutcome::SyncRejected(r) => GateStep::SyncRejected(r),
            other => panic!("must classify SyncRejected, got {other:?}"),
        };
        assert!(matches!(
            ladder_step(step, "ab"),
            Ladder::Return(ArcOutcome::Rejected(_))
        ));
    }

    // ── #211: the resubmit ladder (control flow, real producer) ─────────────

    #[test]
    fn ladder_retries_on_async_reject_but_not_on_sync_reject() {
        // The async-REJECTED shape (202 then never-SEEN → fatal status) is the
        // ONLY step that fires a resubmit; a synchronous validation failure is
        // definitive and terminates immediately.
        assert_eq!(
            ladder_step(GateStep::AsyncRejected("Arcade REJECTED ab".into()), "ab"),
            Ladder::Retry,
            "async REJECTED must resubmit"
        );
        assert_eq!(
            ladder_step(GateStep::SyncRejected("insufficient-fee".into()), "ab"),
            Ladder::Return(ArcOutcome::Rejected("insufficient-fee".into())),
            "sync rejection must NOT resubmit (definitive)"
        );
        assert_eq!(
            ladder_step(GateStep::Accepted, "ab"),
            Ladder::Return(ArcOutcome::Accepted("ab".into())),
        );
    }

    // ── #214: exhausted-ladder corroboration (pure control-flow producers) ──
    //
    // Ground truth: Arcade-v2-us-1's stale validator view async-REJECTED txs
    // that TAAL SEENed in seconds and that MINED in block 958776 — sticky,
    // cascading, /health green throughout. The exhausted ladder therefore may
    // not become a definitive 422 on Arcade's word alone; these tests pin the
    // corroboration semantics through the REAL pure producers
    // (`corroborator_verdict` classifies the corroborator's actual
    // (status, body) wire answer; `corroborated_exhaustion` folds it into the
    // exhausted verdict that `broadcast_efs_gated` returns and routes.rs maps
    // to 200/422/502).

    /// The corroborator's REAL accept shape: TAAL answers `/v1/tx` 200 with a
    /// SEEN_ON_NETWORK txStatus.
    const CORR_SEEN_BODY: &str = r#"{"txid":"ab","txStatus":"SEEN_ON_NETWORK","extraInfo":""}"#;

    #[test]
    fn corroborator_accept_requires_a_real_network_accept_marker() {
        // Genuine accepts: SEEN_ON_NETWORK or better.
        for status in [
            "SEEN_ON_NETWORK",
            "SEEN_MULTIPLE_NODES",
            "MINED",
            "IMMUTABLE",
        ] {
            let body = format!(r#"{{"txid":"ab","txStatus":"{status}","extraInfo":""}}"#);
            assert_eq!(
                corroborator_verdict(200, &body).unwrap(),
                ArcOutcome::Accepted("ab".into()),
                "{status} is a real network accept"
            );
        }
        // A 200-SHAPED ACK WITHOUT THE ACCEPT MARKER IS NOT AN ACCEPT — the
        // load-bearing #214 requirement. Sub-SEEN statuses, an empty status
        // object and MINED_IN_STALE_BLOCK are all INCONCLUSIVE (Err), because
        // the corroborator's word here overrides another broadcaster's
        // explicit REJECTED and must therefore be a real accept, never an ack.
        for body in [
            r#"{"txid":"ab","txStatus":"RECEIVED"}"#.to_string(),
            r#"{"txid":"ab","txStatus":"STORED"}"#.to_string(),
            r#"{"txid":"ab","txStatus":"ANNOUNCED_TO_NETWORK"}"#.to_string(),
            r#"{"txid":"ab","txStatus":"ACCEPTED_BY_NETWORK"}"#.to_string(),
            r#"{"txid":"ab","txStatus":"MINED_IN_STALE_BLOCK"}"#.to_string(),
            r#"{"txid":"ab","txStatus":""}"#.to_string(),
            "{}".to_string(),
        ] {
            assert!(
                corroborator_verdict(200, &body).is_err(),
                "200 without an accept marker must be inconclusive: {body}"
            );
        }
        // Unparseable 2xx junk is inconclusive too, never an accept.
        assert!(corroborator_verdict(200, "<html>gateway junk</html>").is_err());
    }

    #[test]
    fn corroborator_definitive_rejections_and_transport_classify_apart() {
        // Definitive: 2xx error txStatus and the 460–479 verdict class.
        for s in ["REJECTED", "DOUBLE_SPEND_ATTEMPTED", "INVALID", "MALFORMED"] {
            let body = format!(r#"{{"txid":"ab","txStatus":"{s}","extraInfo":"fee too low"}}"#);
            assert!(
                matches!(
                    corroborator_verdict(200, &body).unwrap(),
                    ArcOutcome::Rejected(_)
                ),
                "{s} must corroborate the rejection"
            );
        }
        for status in [460u16, 461, 465, 473] {
            assert!(matches!(
                corroborator_verdict(status, "invalid").unwrap(),
                ArcOutcome::Rejected(_)
            ));
        }
        // Transport stays transport (Err) — 5xx, auth, misroute, rate-limit.
        for status in [400u16, 401, 403, 404, 429, 500, 502, 503] {
            assert!(
                corroborator_verdict(status, "trouble").is_err(),
                "HTTP {status}"
            );
        }
        // Already-known in free text is a receipt, never an accept.
        assert!(matches!(
            corroborator_verdict(422, "txn-already-known (code 257)").unwrap(),
            ArcOutcome::AcceptedPending(_)
        ));
        let dressed =
            r#"{"txid":"ab","txStatus":"REJECTED","extraInfo":"transaction already mined"}"#;
        assert!(matches!(
            corroborator_verdict(200, dressed).unwrap(),
            ArcOutcome::AcceptedPending(_)
        ));
        // ORPHAN is INCONCLUSIVE for a corroborator (unlike arc_verdict): "I
        // can't see the parent" is the stale-view failure mode itself and must
        // never CONFIRM another provider's REJECTED.
        let orphan = r#"{"txid":"ab","txStatus":"SEEN_IN_ORPHAN_MEMPOOL","extraInfo":""}"#;
        assert!(corroborator_verdict(200, orphan).is_err());
    }

    #[test]
    fn exhausted_ladder_with_corroborator_accept_admits() {
        // exhausted + corroborator-accepts ⇒ Accepted. The #192/#193 invariant
        // holds — admission rides the corroborator's REAL network accept — and
        // the returned txid is OUR subject, never the corroborator's echo.
        let subject = "2c50a257da80421f8a31c98bedc728b19e437edff0e2e84b74278f4b20d82256";
        let corroborator = corroborator_verdict(200, CORR_SEEN_BODY);
        assert_eq!(
            corroborated_exhaustion(corroborator, subject).unwrap(),
            ArcOutcome::Accepted(subject.to_string()),
            "a second broadcaster's real accept must override Arcade's stale REJECTED"
        );
    }

    #[test]
    fn exhausted_ladder_with_corroborator_reject_stays_rejected() {
        // exhausted + corroborator-rejects ⇒ Rejected (→ 422): two independent
        // broadcasters refused the subject.
        let body = r#"{"txid":"ab","txStatus":"REJECTED","extraInfo":"fee too low"}"#;
        let corroborator = corroborator_verdict(200, body);
        match corroborated_exhaustion(corroborator, "ab").unwrap() {
            ArcOutcome::Rejected(reason) => {
                assert!(reason.contains("network did not accept ab"), "{reason}");
                assert!(reason.contains("corroborated"), "{reason}");
            }
            other => panic!("must stay Rejected, got {other:?}"),
        }
    }

    #[test]
    fn exhausted_ladder_with_corroborator_transport_is_err_never_a_false_422() {
        // exhausted + corroborator-transport/inconclusive ⇒ Err (→ 502): the
        // client's direct-ARC fallback keeps money moving — better an honest
        // "unavailable" than a false "refused" (which the client treats as
        // terminal, by design).
        for corroborator in [
            Err("taal: fetch failed; gorillapool: fetch failed".to_string()),
            corroborator_verdict(503, "unavailable"),
            // A 200-shaped ack without the accept marker lands here too.
            corroborator_verdict(200, r#"{"txid":"ab","txStatus":"RECEIVED"}"#),
        ] {
            assert!(
                corroborated_exhaustion(corroborator, "ab").is_err(),
                "inconclusive corroboration must be Err/502, never Rejected/422"
            );
        }
    }

    #[test]
    fn sync_400_is_definitive_and_never_reaches_the_corroborator() {
        // #214 item 2: the synchronous structured 400 is provider-independent
        // (script/fee computed from the EF body alone — no network/UTXO view
        // involved, so a stale validator view cannot produce it; every falsy
        // in the #214 repro was the ASYNC 202-then-REJECTED shape). It stays
        // an immediate definitive 422 with NO corroborator call — proven via
        // the real control-flow producers: `classify_submit_response` yields
        // SyncRejected, and `ladder_step(SyncRejected)` RETURNS (never
        // `Retry`), so `broadcast_efs_gated` exits before the corroboration
        // legs, which live strictly past the exhausted ladder.
        let step = match classify_submit_response(400, ARCADE_SYNC_400_LOW_FEE) {
            SubmitOutcome::SyncRejected(r) => GateStep::SyncRejected(r),
            other => panic!("sync 400 must classify SyncRejected, got {other:?}"),
        };
        match ladder_step(step, "ab") {
            Ladder::Return(ArcOutcome::Rejected(reason)) => {
                assert!(reason.contains("transaction failed validation"), "{reason}");
            }
            other => panic!("sync rejection must Return(Rejected) — never Retry (which is the only path to corroboration) — got {other:?}"),
        }
    }

    // ── #216: corroborate WITH ancestry (pure batch control flow) ───────────
    //
    // Ground truth: during the #214 Arcade outage a pre-signed refund spending a
    // still-0-conf pot could not be corroborated — the corroborator only ever
    // received the SUBJECT alone, saw a "missing parent" and returned
    // inconclusive → 502. `corroborate_batch_with` primes the corroborator's
    // mempool with the ANCESTORS first, then lets ONLY the subject's verdict
    // decide. These tests drive the REAL pure producer with a mocked transport
    // (the same `submit_one` closure shape the worker path injects
    // `corroborate_tx_hex` into), so ordering + the strict "subject decides"
    // semantics are proven natively.

    /// NL-6d: the walk with a window that covers every ancestor, answered as the corroboration's verdict.
    async fn whole_batch<F, Fut>(
        efs: &[EfTx],
        subject: &str,
        mut submit_one: F,
    ) -> Result<ArcOutcome, String>
    where
        F: FnMut(String) -> Fut,
        Fut: std::future::Future<Output = Result<ArcOutcome, String>>,
    {
        let window = LegWindow {
            from: 0,
            budget: usize::MAX,
        };
        match corroborate_batch_with(efs, subject, window, |ef| submit_one(hex::encode(&ef.ef)))
            .await
        {
            LegWalk::Decided(res) => res,
            LegWalk::Paused { reached } => panic!("a whole window paused at {reached}"),
        }
    }

    /// A parent + subject EF batch (ancestry order, subject last). Subject EF
    /// bytes `[4,5]` (hex "0405"); parent `[1,2,3]` (hex "010203").
    fn parent_and_subject() -> (Vec<EfTx>, String) {
        (
            vec![
                EfTx {
                    txid: "parent".into(),
                    lock: crate::door_words::SubjectLock::Final,
                    ef: vec![1, 2, 3],
                },
                EfTx {
                    txid: "subject".into(),
                    lock: crate::door_words::SubjectLock::Final,
                    ef: vec![4, 5],
                },
            ],
            "subject".to_string(),
        )
    }

    #[tokio::test]
    async fn batch_accepts_subject_only_after_parent_primed() {
        // (a) The corroborator SEENs the subject ONLY once the parent has been
        // primed into its mempool (subject-alone stays inconclusive). Priming
        // the parent first flips it to Accepted — the whole point of #216.
        //
        // RED-VERIFY: neuter the parent-submit loop in `corroborate_batch_with`
        // (backup copy) → parent_seen stays false → the subject-alone answer is
        // RECEIVED → inconclusive Err → this `unwrap` panics → the test fails.
        let (efs, subject) = parent_and_subject();
        let subject_hex = hex::encode([4u8, 5]);
        let parent_seen = std::cell::Cell::new(false);
        let out = whole_batch(&efs, &subject, |tx_hex| {
            let is_subject = tx_hex == subject_hex;
            if !is_subject {
                parent_seen.set(true);
            }
            let seen = parent_seen.get();
            async move {
                if is_subject {
                    // With the parent primed the corroborator can validate the
                    // child (SEEN); without it, it can only see RECEIVED.
                    let status = if seen { "SEEN_ON_NETWORK" } else { "RECEIVED" };
                    corroborator_verdict(
                        200,
                        &format!(r#"{{"txid":"subject","txStatus":"{status}"}}"#),
                    )
                } else {
                    corroborator_verdict(200, r#"{"txid":"parent","txStatus":"SEEN_ON_NETWORK"}"#)
                }
            }
        })
        .await;
        assert_eq!(
            out.unwrap(),
            ArcOutcome::Accepted("subject".into()),
            "parent primed before the subject → the corroborator admits the subject"
        );
    }

    #[tokio::test]
    async fn batch_subject_rejection_is_rejected_regardless_of_parents() {
        // (b) The subject's verdict is the ONLY arbiter: a corroborator that
        // rejects the subject ⇒ Rejected, no matter how the parents fared.
        let (efs, subject) = parent_and_subject();
        let subject_hex = hex::encode([4u8, 5]);
        let out = whole_batch(&efs, &subject, |tx_hex| {
            let is_subject = tx_hex == subject_hex;
            async move {
                if is_subject {
                    corroborator_verdict(
                        200,
                        r#"{"txid":"subject","txStatus":"REJECTED","extraInfo":"fee too low"}"#,
                    )
                } else {
                    corroborator_verdict(200, r#"{"txid":"parent","txStatus":"SEEN_ON_NETWORK"}"#)
                }
            }
        })
        .await;
        assert!(matches!(out.unwrap(), ArcOutcome::Rejected(_)));
    }

    #[tokio::test]
    async fn batch_subject_transport_failure_is_err() {
        // (c) Transport trouble on the subject ⇒ Err (→ 502), even with a
        // healthy parent prime.
        let (efs, subject) = parent_and_subject();
        let subject_hex = hex::encode([4u8, 5]);
        let out = whole_batch(&efs, &subject, |tx_hex| {
            let is_subject = tx_hex == subject_hex;
            async move {
                if is_subject {
                    Err::<ArcOutcome, String>(
                        "taal: fetch failed; gorillapool: fetch failed".into(),
                    )
                } else {
                    corroborator_verdict(200, r#"{"txid":"parent","txStatus":"SEEN_ON_NETWORK"}"#)
                }
            }
        })
        .await;
        assert!(out.is_err());
    }

    #[tokio::test]
    async fn batch_subject_200_without_seen_marker_is_never_accepted() {
        // (d) THE #192/#193 guard on the batch path: a 200-shaped ack WITHOUT a
        // real network-accept marker must be inconclusive (Err), NEVER Accept —
        // a primed parent can never manufacture an accept out of a sub-SEEN
        // subject answer.
        let (efs, subject) = parent_and_subject();
        let subject_hex = hex::encode([4u8, 5]);
        for status in ["RECEIVED", "STORED", "ACCEPTED_BY_NETWORK", ""] {
            let out = whole_batch(&efs, &subject, |tx_hex| {
                let is_subject = tx_hex == subject_hex;
                let status = status.to_string();
                async move {
                    if is_subject {
                        corroborator_verdict(
                            200,
                            &format!(r#"{{"txid":"subject","txStatus":"{status}"}}"#),
                        )
                    } else {
                        corroborator_verdict(
                            200,
                            r#"{"txid":"parent","txStatus":"SEEN_ON_NETWORK"}"#,
                        )
                    }
                }
            })
            .await;
            assert!(
                out.is_err(),
                "200 txStatus {status:?} without SEEN must be inconclusive, never Accept"
            );
        }
    }

    #[tokio::test]
    async fn batch_parent_submit_failures_do_not_flip_the_subject_verdict() {
        // (e) A parent submit that hard-fails (transport boom) is IGNORED — it
        // only primes the mempool. The subject's real SEEN still admits.
        let (efs, subject) = parent_and_subject();
        let subject_hex = hex::encode([4u8, 5]);
        let out = whole_batch(&efs, &subject, |tx_hex| {
            let is_subject = tx_hex == subject_hex;
            async move {
                if is_subject {
                    corroborator_verdict(200, r#"{"txid":"subject","txStatus":"SEEN_ON_NETWORK"}"#)
                } else {
                    Err::<ArcOutcome, String>("parent transport boom".into())
                }
            }
        })
        .await;
        assert_eq!(
            out.unwrap(),
            ArcOutcome::Accepted("subject".into()),
            "a failed parent prime must not flip the subject's accept"
        );
    }

    #[tokio::test]
    async fn batch_subject_first_fast_path_skips_the_primes_on_a_genuine_accept() {
        // bsv-low#272: a HEALTHY corroborator SEENs the subject standalone
        // (EF inlines source scripts + sats), so the happy path is ONE POST —
        // no ancestor primes at all. This is the N+1→1 latency fix.
        let efs = vec![
            EfTx {
                txid: "g".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0xaa],
            }, // grandparent
            EfTx {
                txid: "p".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0xbb],
            }, // parent
            EfTx {
                txid: "subject".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0xcc],
            }, // subject last
        ];
        let order = std::cell::RefCell::new(Vec::<String>::new());
        let out = whole_batch(&efs, "subject", |tx_hex| {
            order.borrow_mut().push(tx_hex.clone());
            async move {
                corroborator_verdict(200, r#"{"txid":"subject","txStatus":"SEEN_ON_NETWORK"}"#)
            }
        })
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::Accepted("subject".into()));
        assert_eq!(
            *order.borrow(),
            vec![hex::encode([0xccu8])],
            "a genuine accept on the subject-first attempt must skip every prime"
        );
    }

    #[tokio::test]
    async fn batch_degraded_path_primes_parents_in_ancestry_order_then_subject_decides() {
        // The #216 shape: subject-alone is inconclusive (the corroborator's
        // partial UTXO view can't validate it) → parents are primed in
        // ANCESTRY ORDER, then the subject is retried LAST and its primed
        // verdict is final — byte-identical to the pre-#272 semantics.
        let efs = vec![
            EfTx {
                txid: "g".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0xaa],
            }, // grandparent
            EfTx {
                txid: "p".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0xbb],
            }, // parent
            EfTx {
                txid: "subject".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0xcc],
            }, // subject last
        ];
        let order = std::cell::RefCell::new(Vec::<String>::new());
        let primed = std::cell::Cell::new(false);
        let out = whole_batch(&efs, "subject", |tx_hex| {
            order.borrow_mut().push(tx_hex.clone());
            let is_subject = tx_hex == hex::encode([0xccu8]);
            if !is_subject {
                primed.set(true);
            }
            let seen = primed.get();
            async move {
                if is_subject {
                    let status = if seen { "SEEN_ON_NETWORK" } else { "RECEIVED" };
                    corroborator_verdict(
                        200,
                        &format!(r#"{{"txid":"subject","txStatus":"{status}"}}"#),
                    )
                } else {
                    corroborator_verdict(200, r#"{"txid":"p","txStatus":"SEEN_ON_NETWORK"}"#)
                }
            }
        })
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::Accepted("subject".into()));
        assert_eq!(
            *order.borrow(),
            vec![
                hex::encode([0xccu8]), // subject-first probe (inconclusive)
                hex::encode([0xaau8]), // primes, ancestry order
                hex::encode([0xbbu8]),
                hex::encode([0xccu8]), // subject decided last
            ],
            "degraded path: subject probe, parents primed in ancestry order, subject last"
        );
    }

    #[tokio::test]
    async fn batch_missing_subject_in_efs_is_an_error() {
        let efs = vec![EfTx {
            txid: "parent".into(),
            lock: crate::door_words::SubjectLock::Final,
            ef: vec![1, 2, 3],
        }];
        let out = whole_batch(&efs, "subject", |_tx_hex| async {
            corroborator_verdict(200, r#"{"txStatus":"SEEN_ON_NETWORK"}"#)
        })
        .await;
        assert!(out.is_err(), "a batch without the subject leg is an error");
    }

    #[test]
    fn unproven_ancestry_signal_gates_batch_corroboration_and_accept_claims() {
        // The ONE signal, two consumers (#216/#267/#268): efs.len()==1
        // (claimed-proven ancestry) keeps corroboration SUBJECT-ONLY — but
        // since #268 the accept claim is corroborated on this arm too (the
        // uncorroborated fast path is dead); efs.len()>1 routes the
        // exhaustion corroboration through the ancestry-carrying
        // `corroborate_batch` AND the #267 corroborate-on-accept gate.
        assert!(
            !has_unproven_ancestry(1),
            "single leg → subject-only corroboration (still corroborated on accept, #268)"
        );
        assert!(
            has_unproven_ancestry(2),
            "ancestry present → batch corroboration, corroborate-on-accept"
        );
        assert!(has_unproven_ancestry(9));
    }

    // ── NL-6d: the legs read one at a time, the window routes, never refuses ─

    /// `count` parent legs + the subject leg, through the real batch producer.
    fn chain_batch(count: usize) -> (Vec<EfTx>, String) {
        let mut efs: Vec<EfTx> = (0..count)
            .map(|i| EfTx {
                txid: format!("p{i}"),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![(i % 250) as u8, (i / 250) as u8],
            })
            .collect();
        efs.push(EfTx {
            txid: "subject".into(),
            lock: crate::door_words::SubjectLock::Final,
            ef: vec![0xff, 0xff, 0xff],
        });
        (efs, "subject".to_string())
    }

    /// One invocation of the walk under `window` against a corroborator that answers the subject an orphan view
    /// until every ancestor in `primed` (shared across invocations) was posted. Returns the walk and the posts.
    async fn walk_once(
        efs: &[EfTx],
        subject: &str,
        window: LegWindow,
        primed: &std::cell::RefCell<std::collections::HashMap<String, usize>>,
    ) -> (LegWalk, usize) {
        let subject_hex = hex::encode([0xffu8, 0xff, 0xff]);
        let ancestors = efs.len() - 1;
        let posts = std::cell::Cell::new(0usize);
        let walk = corroborate_batch_with(efs, subject, window, |ef| {
            let tx_hex = hex::encode(&ef.ef);
            posts.set(posts.get() + 1);
            let is_subject = tx_hex == subject_hex;
            if !is_subject {
                *primed.borrow_mut().entry(tx_hex).or_default() += 1;
            }
            let all = primed.borrow().len() == ancestors;
            async move {
                if is_subject && !all {
                    corroborator_verdict(
                        200,
                        r#"{"txid":"subject","txStatus":"SEEN_IN_ORPHAN_MEMPOOL"}"#,
                    )
                } else {
                    corroborator_verdict(200, r#"{"txid":"subject","txStatus":"SEEN_ON_NETWORK"}"#)
                }
            }
        })
        .await;
        (walk, posts.get())
    }

    #[tokio::test]
    async fn thirty_three_legs_are_read_whole_in_the_requests_window() {
        // NL-6d: the batch the old leg cap refused (33 legs > 32: a 502 with zero submits) is read whole in the
        // request's window, each ancestor once, and the subject decides.
        let (efs, subject) = chain_batch(32);
        assert_eq!(efs.len(), 33);
        let primed = std::cell::RefCell::new(std::collections::HashMap::new());
        let (walk, posts) = walk_once(&efs, &subject, LegWindow::in_request(), &primed).await;
        assert_eq!(
            walk,
            LegWalk::Decided(Ok(ArcOutcome::Accepted("subject".into())))
        );
        assert_eq!(
            posts,
            1 + 32 + 1,
            "the subject first, each ancestor once, the subject last"
        );
        assert!(primed.borrow().values().all(|n| *n == 1));
    }

    #[tokio::test]
    async fn a_thousand_legs_pause_at_each_window_and_resume_from_the_leg_reached() {
        // NL-6d: 999 ancestors. The request reads its window and pauses; each run resumes from the cursor the last
        // one reached and reads the run's window; the last run primes the rest and the subject decides. No ancestor
        // is posted twice (no run starts over), none is skipped, and no invocation answers before every ancestor was
        // read.
        use crate::ef_deferred::{IN_REQUEST_CORROBORATION_LEGS, RUN_CORROBORATION_LEGS};
        let (efs, subject) = chain_batch(999);
        let primed = std::cell::RefCell::new(std::collections::HashMap::new());
        let (walk, _) = walk_once(&efs, &subject, LegWindow::in_request(), &primed).await;
        assert_eq!(
            walk,
            LegWalk::Paused {
                reached: IN_REQUEST_CORROBORATION_LEGS
            }
        );
        let mut cursor = IN_REQUEST_CORROBORATION_LEGS;
        let mut runs = 0;
        let verdict = loop {
            runs += 1;
            assert!(runs < 100, "the walk must finish");
            let window = LegWindow {
                from: cursor,
                budget: RUN_CORROBORATION_LEGS,
            };
            match walk_once(&efs, &subject, window, &primed).await.0 {
                LegWalk::Paused { reached } => {
                    assert_eq!(
                        reached,
                        cursor + RUN_CORROBORATION_LEGS,
                        "a run reads its whole window"
                    );
                    cursor = reached;
                }
                LegWalk::Decided(v) => break v,
            }
        };
        assert_eq!(verdict, Ok(ArcOutcome::Accepted("subject".into())));
        assert_eq!(
            runs,
            (999 - IN_REQUEST_CORROBORATION_LEGS).div_ceil(RUN_CORROBORATION_LEGS)
        );
        let primed = primed.borrow();
        assert_eq!(primed.len(), 999, "every ancestor read");
        assert!(primed.values().all(|n| *n == 1), "no ancestor read twice");
    }

    #[tokio::test]
    async fn a_resumed_walk_skips_the_subject_first_attempt_and_a_paused_walk_never_decides() {
        // NL-6d: a walk resumed past its first leg posts no subject-first attempt (the first invocation made it), and
        // a walk that pauses never posts the subject's deciding attempt: a partial corroboration cannot admit.
        let (efs, subject) = chain_batch(10);
        let subject_hex = hex::encode([0xffu8, 0xff, 0xff]);
        let order = std::cell::RefCell::new(Vec::<String>::new());
        let walk = corroborate_batch_with(&efs, &subject, LegWindow { from: 4, budget: 3 }, |ef| {
            order.borrow_mut().push(hex::encode(&ef.ef));
            async {
                corroborator_verdict(200, r#"{"txid":"subject","txStatus":"SEEN_ON_NETWORK"}"#)
            }
        })
        .await;
        assert_eq!(walk, LegWalk::Paused { reached: 7 });
        let posted = order.borrow().clone();
        assert_eq!(
            posted,
            (4..7).map(|i| hex::encode(&efs[i].ef)).collect::<Vec<_>>()
        );
        assert!(!posted.contains(&subject_hex));
        // a zero budget still reads a leg, so a run always advances its cursor
        let walk = corroborate_batch_with(
            &efs,
            &subject,
            LegWindow { from: 9, budget: 0 },
            |_ef| async {
                corroborator_verdict(200, r#"{"txid":"subject","txStatus":"SEEN_ON_NETWORK"}"#)
            },
        )
        .await;
        assert_eq!(
            walk,
            LegWalk::Decided(Ok(ArcOutcome::Accepted("subject".into())))
        );
    }

    #[test]
    fn no_count_refuses_a_corroboration() {
        // NL-6d source pin: the leg cap and its refusal are gone from the producer.
        let src = include_str!("broadcaster.rs");
        let prod = &src[..src.find("#[cfg(test)]").expect("the test module")];
        assert!(!prod.contains(&["const MAX_CORROBORATION", "_LEGS"].concat()));
        assert!(!prod.contains(&["corroboration leg", " cap:"].concat()));
        assert!(!prod.contains(&["efs.len() > MAX_", "CORROBORATION"].concat()));
    }

    // ── #267: corroborate-on-accept — Arcade's ACCEPT is never authoritative
    //    for an unproven-parent subject ─────────────────────────────────────
    //
    // Ground truth (bsv-low #267, 2026-07-27/28): a degraded Arcade held a
    // JOIN only in its ORPHAN pool (parents 0-conf, absent from its node) yet
    // echoed a gate-satisfying txStatus; the overlay admitted, the hand
    // played out, and BOTH the JOIN and the settle were WoC/Bitails-404
    // twenty minutes later (Server-Timing showed corroborate=0.0 — #214
    // corroborates only REJECTIONS). These tests pin the corroborate-on-accept
    // fold through the REAL pure producers: `corroborator_verdict` classifies
    // the corroborator's wire answer, `corroborate_batch_with` runs the #216
    // ancestry-first control flow, and `corroborated_accept_claim` folds the
    // result into the accept claim that `gate_accept_claim` returns.

    #[test]
    fn accept_claim_with_corroborator_accept_admits_with_our_subject_txid() {
        // A second broadcaster's REAL network accept confirms Arcade's claim
        // → admit, under OUR subject txid (never the corroborator's echo).
        let subject = "2c50a257da80421f8a31c98bedc728b19e437edff0e2e84b74278f4b20d82256";
        let corroborator = corroborator_verdict(200, CORR_SEEN_BODY);
        assert_eq!(
            corroborated_accept_claim(corroborator, subject).unwrap(),
            ArcOutcome::Accepted(subject.to_string())
        );
    }

    #[test]
    fn accept_claim_with_corroborator_inconclusive_fails_closed_never_trusting_arcade() {
        // THE #267 fix: when the corroborator cannot confirm, the admit is
        // REFUSED (Err → 502) — never a fall-back to trusting Arcade's word
        // alone (which IS the incident). Every inconclusive dress: transport
        // failure on both hosts, a 200-shaped sub-SEEN ack, and the
        // incident's own shape — the corroborator too holding only an ORPHAN
        // view.
        for corroborator in [
            Err("taal: fetch failed; gorillapool: fetch failed".to_string()),
            corroborator_verdict(503, "unavailable"),
            corroborator_verdict(200, r#"{"txid":"ab","txStatus":"RECEIVED"}"#),
            corroborator_verdict(
                200,
                r#"{"txid":"ab","txStatus":"SEEN_IN_ORPHAN_MEMPOOL","extraInfo":""}"#,
            ),
        ] {
            let out = corroborated_accept_claim(corroborator, "ab");
            let err = out.expect_err("inconclusive corroboration must refuse the admit");
            assert!(err.contains("not admitting"), "{err}");
        }
    }

    #[test]
    fn accept_claim_with_corroborator_reject_refuses_admission_without_a_false_422() {
        // Arcade says accepted, the corroborator says refused: CONFLICTING
        // single-provider verdicts. Fail closed on admission (never admit on
        // Arcade's word) but never mint a definitive 422 from one provider's
        // rejection either (#214's own doctrine) — Err → an honest,
        // retryable 502.
        let body = r#"{"txid":"ab","txStatus":"REJECTED","extraInfo":"fee too low"}"#;
        let corroborator = corroborator_verdict(200, body);
        let out = corroborated_accept_claim(corroborator, "ab");
        let err = out.expect_err("a conflicting reject must be Err/502, never Ok");
        assert!(err.contains("conflicting"), "{err}");
    }

    #[tokio::test]
    async fn accept_claim_primed_parent_can_never_manufacture_a_subject_accept() {
        // The #211/#212-class invariant, extended through the NEW accept-claim
        // path end-to-end (real producers: corroborate_batch_with →
        // corroborated_accept_claim): a parent primed as SEEN plus a subject
        // that never gets past a sub-SEEN ack must NOT admit — the subject's
        // verdict alone decides, and an ack is not a verdict.
        //
        // RED-VERIFY: neuter `corroborated_accept_claim`'s Err arm (backup
        // copy) to return Ok(Accepted) — "trust Arcade when the corroborator
        // can't confirm" — and this test fails.
        let (efs, subject) = parent_and_subject();
        let subject_hex = hex::encode([4u8, 5]);
        for status in ["RECEIVED", "STORED", "ACCEPTED_BY_NETWORK", ""] {
            let corroborated = whole_batch(&efs, &subject, |tx_hex| {
                let is_subject = tx_hex == subject_hex;
                let status = status.to_string();
                async move {
                    if is_subject {
                        corroborator_verdict(
                            200,
                            &format!(r#"{{"txid":"subject","txStatus":"{status}"}}"#),
                        )
                    } else {
                        corroborator_verdict(
                            200,
                            r#"{"txid":"parent","txStatus":"SEEN_ON_NETWORK"}"#,
                        )
                    }
                }
            })
            .await;
            assert!(
                corroborated_accept_claim(corroborated, &subject).is_err(),
                "primed parent + sub-SEEN subject ({status:?}) must never admit"
            );
        }
    }

    #[tokio::test]
    async fn incident_267_orphan_vouching_arcade_cannot_admit_uncorroborated() {
        // The incident, replayed through the real producers: Arcade claims the
        // subject accepted, but the corroborator — even AFTER the parents are
        // primed — holds it only as an orphan. The accept claim must be
        // refused (Err → 502), never admitted.
        let (efs, subject) = parent_and_subject();
        let subject_hex = hex::encode([4u8, 5]);
        let corroborated = whole_batch(&efs, &subject, |tx_hex| {
            let is_subject = tx_hex == subject_hex;
            async move {
                if is_subject {
                    corroborator_verdict(
                        200,
                        r#"{"txid":"subject","txStatus":"SEEN_IN_ORPHAN_MEMPOOL","extraInfo":""}"#,
                    )
                } else {
                    corroborator_verdict(200, r#"{"txid":"parent","txStatus":"SEEN_ON_NETWORK"}"#)
                }
            }
        })
        .await;
        assert!(
            corroborated_accept_claim(corroborated, &subject).is_err(),
            "an orphan-view corroboration must never confirm Arcade's accept claim"
        );
    }

    // ── #267 hardening: the ENFORCEMENT WIRING itself ───────────────────────
    //
    // The leaf tests above prove the classifiers and the fold; these prove
    // the LADDER actually routes through them — `broadcast_efs_gated_with` is
    // the REAL control flow the worker path runs (the method injects only
    // transports), so reverting a `gate_accept_claim_with` callsite to
    // `return Ok(outcome)`, or un-wiring the orphan shortcut, fails HERE even
    // while every leaf test stays green.

    /// INCIDENT D1-CALLBACK-FLOOD 2026-09-01 + bsv-low #519 (2026-09-21): a subject Arcade already holds TERMINAL
    /// never touches a submit rung, and its verdict is the CHAIN'S INDEXERS', never a corroborating broadcaster's
    /// echo: Present admits under OUR subject txid (#214's case: Arcade's REJECTED was stale, the tx mined),
    /// Absent is the two-source refusal (the 422; an open eviction re-runs) once the admission is old enough, a
    /// YOUNG absent subject answers the retryable word (the gate's MEDIUM-1, Rule 6), Inconclusive an honest Err.
    #[test]
    fn terminal_at_arcade_is_judged_by_the_indexers_never_a_broadcasters_echo() {
        use crate::proof_fetcher::NetworkPresence;
        assert_eq!(
            terminal_at_arcade_by_presence(
                NetworkPresence::Present {
                    height: Some(970710)
                },
                false,
                "subject",
                "REJECTED",
                "",
                &crate::door_words::LockBound::default(),
            )
            .unwrap(),
            ArcOutcome::Accepted("subject".into())
        );
        assert_eq!(
            terminal_at_arcade_by_presence(
                NetworkPresence::Present {
                    height: Some(970710)
                },
                true,
                "subject",
                "REJECTED",
                "",
                &crate::door_words::LockBound::default(),
            )
            .unwrap(),
            ArcOutcome::Accepted("subject".into()),
            "an indexer holding it is the network holding it, young or not"
        );
        let refused = terminal_at_arcade_by_presence(
            NetworkPresence::Absent,
            false,
            "subject",
            "REJECTED",
            "",
            &crate::door_words::LockBound::default(),
        )
        .unwrap();
        match refused {
            ArcOutcome::Rejected(r) => {
                assert!(
                    r.contains("Arcade REJECTED subject")
                        && r.contains("both indexers absent")
                        && r.contains("#519"),
                    "{r}"
                );
            }
            other => panic!("Absent must refuse, got {other:?}"),
        }
        let young = terminal_at_arcade_by_presence(
            NetworkPresence::Absent,
            true,
            "subject",
            "REJECTED",
            "",
            &crate::door_words::LockBound::default(),
        )
        .unwrap_err();
        assert!(
            young.contains("young") && young.contains("retryable") && young.contains("Rule 6"),
            "{young}"
        );
        let err = terminal_at_arcade_by_presence(
            NetworkPresence::Inconclusive,
            false,
            "subject",
            "DOUBLE_SPEND_ATTEMPTED",
            "",
            &crate::door_words::LockBound::default(),
        )
        .unwrap_err();
        assert!(
            err.contains("inconclusive")
                && err.contains("retryable")
                && err.contains("never admitted"),
            "{err}"
        );
        // THE 09:39Z SHAPE, pinned by construction: a corroborator's stored accept is not an input here at all —
        // the decision takes the indexers' presence and nothing else. The classifier's rules are pinned in
        // `proof_fetcher` (a negative needs BOTH indexers clean; one holder is Present; a fault is Inconclusive).
        assert!(matches!(
            crate::proof_fetcher::classify_presence(
                Some(NetworkPresence::Absent),
                Some(NetworkPresence::Absent)
            ),
            NetworkPresence::Absent
        ));
        assert!(matches!(
            crate::proof_fetcher::classify_presence(
                Some(NetworkPresence::Present { height: None }),
                Some(NetworkPresence::Absent)
            ),
            NetworkPresence::Present { height: None }
        ));
        assert!(matches!(
            crate::proof_fetcher::classify_presence(None, Some(NetworkPresence::Absent)),
            NetworkPresence::Inconclusive
        ));
        // the judgement the operator counts
        assert_eq!(
            TerminalJudgement::of(NetworkPresence::Absent, true, false),
            TerminalJudgement::Young
        );
        assert_eq!(
            TerminalJudgement::of(NetworkPresence::Inconclusive, false, true),
            TerminalJudgement::Capped
        );
        assert_eq!(
            TerminalJudgement::of(
                NetworkPresence::Present {
                    height: Some(970710)
                },
                true,
                false
            ),
            TerminalJudgement::Present
        );
    }

    /// The gate's MEDIUM-2 + NIT-3: the refusal carries Arcade's `extraInfo` so the client's refund classifier
    /// (`utxo_spent | spent by | double spend | txn-mempool-conflict`) keys on it, and never a token the client's
    /// already-known belt matches (`already_known` is that belt's Rust mirror): a 422 must never read as success.
    #[test]
    fn the_terminal_refusal_carries_the_nodes_reason_and_never_reads_as_already_known() {
        let shapes = [
            "UTXO_SPENT (70): UTXO_SPENT (70): 8b6f324a92e45013aa5a893d2b43bb29c64482bbcf2d25b37b87f20cfaba5c30:0 utxo already spent by tx 2e8522349f6e0de46358423ebb946dd523ae2729df0b335b1b28208209612f56[0]",
            "258 txn-mempool-conflict (double spend attempted)",
            "PROCESSING (4): failed to validate transaction: missing inputs",
            "",
        ];
        for (i, extra) in shapes.iter().enumerate() {
            let reason = terminal_refusal_reason(
                "3b14f0e654db348ba70ac6f70c87df8eeede689ab6c5969c0ae33b97511babfc",
                "REJECTED",
                extra,
            );
            assert!(!already_known(&reason), "shape {i}: {reason}");
            assert!(
                reason.contains("both indexers absent") && reason.contains("#519"),
                "{reason}"
            );
        }
        let spent = terminal_refusal_reason("x", "REJECTED", shapes[0]).to_lowercase();
        assert!(
            spent.contains("utxo_spent") && spent.contains("spent by tx"),
            "the refund classifier's needles survive: {spent}"
        );
        let conflict = terminal_refusal_reason("x", "REJECTED", shapes[1]).to_lowercase();
        assert!(
            conflict.contains("txn-mempool-conflict") && conflict.contains("double spend"),
            "{conflict}"
        );
        // the young and inconclusive words never read as already-known either
        for e in [
            terminal_at_arcade_by_presence(
                crate::proof_fetcher::NetworkPresence::Absent,
                true,
                "x",
                "REJECTED",
                shapes[0],
                &crate::door_words::LockBound::default(),
            )
            .unwrap_err(),
            terminal_at_arcade_by_presence(
                crate::proof_fetcher::NetworkPresence::Inconclusive,
                false,
                "x",
                "REJECTED",
                "",
                &crate::door_words::LockBound::default(),
            )
            .unwrap_err(),
        ] {
            assert!(!already_known(&e), "{e}");
        }
        assert_eq!(scrub_already_known_tokens("utxo already spent by tx; txn-already-known; unknown inputs; unseen; mined; examined"), "utxo spent by tx; unknown inputs; unseen;");
        assert_eq!(
            scrub_already_known_tokens("(already known )"),
            "",
            "no punctuation crumbs"
        );
        // the delta-verify's NIT: the belt itself runs over the result, so a dress the scrub cannot clear (a `257`
        // code, a token the rules miss) drops the detail whole — the mirror holds by construction
        for extra in [
            "error code 257 (already known)",
            "unknownknown inputs",
            "\"257\"",
        ] {
            let reason = terminal_refusal_reason("x", "REJECTED", extra);
            assert!(!already_known(&reason), "{reason}");
            assert!(
                reason.starts_with("Arcade REJECTED x;"),
                "the detail dropped whole: {reason}"
            );
        }
    }

    /// The gate's LOW-3: a re-present loop costs the couriers' shared budget once a minute per txid (the memo), and at
    /// most `TERMINAL_ASKS_PER_WINDOW` distinct asks per sliding minute per isolate (the cap); a fault is re-asked.
    #[test]
    fn terminal_judgements_are_memoised_and_capped() {
        use crate::proof_fetcher::NetworkPresence;
        let mut memo = std::collections::HashMap::new();
        terminal_memo_store(&mut memo, "a", NetworkPresence::Absent, false, 1_000.0);
        terminal_memo_store(
            &mut memo,
            "b",
            NetworkPresence::Inconclusive,
            false,
            1_000.0,
        );
        assert_eq!(
            terminal_memo_lookup(
                &memo,
                "a",
                1_000.0 + TERMINAL_MEMO_TTL_MS - 1.0,
                TERMINAL_MEMO_TTL_MS
            ),
            Some(NetworkPresence::Absent)
        );
        assert_eq!(
            terminal_memo_lookup(
                &memo,
                "a",
                1_000.0 + TERMINAL_MEMO_TTL_MS,
                TERMINAL_MEMO_TTL_MS
            ),
            None,
            "expired"
        );
        assert_eq!(
            terminal_memo_lookup(&memo, "b", 1_001.0, TERMINAL_MEMO_TTL_MS),
            None,
            "a fault is never remembered"
        );
        assert_eq!(
            terminal_memo_lookup(&memo, "a", 999.0, TERMINAL_MEMO_TTL_MS),
            None,
            "a clock from the future answers nothing"
        );
        let mut asks = std::collections::VecDeque::new();
        assert!(terminal_ask_allowed_in(&mut asks, 0.0, 2, 60_000.0));
        assert!(terminal_ask_allowed_in(&mut asks, 1.0, 2, 60_000.0));
        assert!(
            !terminal_ask_allowed_in(&mut asks, 2.0, 2, 60_000.0),
            "the cap"
        );
        assert!(
            terminal_ask_allowed_in(&mut asks, 60_000.0, 2, 60_000.0),
            "the window slid"
        );
        assert_eq!(asks.len(), 2);
        // the delta-verify's LOW: a refusal never rests on a memo written while the subject was young; since the
        // second delta-verify a young Absent is never remembered, so the belt below fires only for a memo the store
        // rule cannot write (kept as the belt; the store rule is pinned beside it)
        assert!(must_reask_before_refusing(
            NetworkPresence::Absent,
            false,
            "memo"
        ));
        let mut m2 = std::collections::HashMap::new();
        terminal_memo_store(&mut m2, "y", NetworkPresence::Absent, true, 5.0);
        assert!(m2.is_empty(), "a young Absent is never remembered");
        terminal_memo_store(&mut m2, "o", NetworkPresence::Absent, false, 5.0);
        terminal_memo_store(
            &mut m2,
            "p",
            NetworkPresence::Present {
                height: Some(970710),
            },
            true,
            5.0,
        );
        assert_eq!(
            terminal_memo_lookup(&m2, "o", 6.0, TERMINAL_MEMO_TTL_MS),
            Some(NetworkPresence::Absent),
            "an old Absent is remembered"
        );
        assert_eq!(
            terminal_memo_lookup(&m2, "p", 6.0, TERMINAL_MEMO_TTL_MS),
            Some(NetworkPresence::Present {
                height: Some(970710)
            }),
            "a Present is remembered, young or not"
        );
        assert!(
            !must_reask_before_refusing(NetworkPresence::Absent, true, "memo"),
            "young: the retryable word, no refusal to rest"
        );
        assert!(
            !must_reask_before_refusing(NetworkPresence::Absent, false, "couriers"),
            "already fresh"
        );
        assert!(
            !must_reask_before_refusing(
                NetworkPresence::Present {
                    height: Some(970710)
                },
                false,
                "memo"
            ),
            "an admission may rest on the memo"
        );
    }

    fn arcreg_ef(parents: &[String]) -> Vec<u8> {
        let mut ef = vec![1, 0, 0, 0, 0, 0, 0, 0, 0, 0xef, parents.len() as u8];
        for id in parents {
            let mut bytes = hex::decode(id).unwrap();
            bytes.reverse();
            ef.extend(bytes);
            ef.extend([0; 4]);
            ef.push(0);
            ef.extend([0xff; 4]);
            ef.extend([0; 8]);
            ef.push(0);
        }
        ef.push(0);
        ef.extend([0; 4]);
        ef
    }

    #[test]
    fn arcreg_h1_nearest_across_both_join_seats() {
        let ids: Vec<_> = (0..5).map(|i| format!("{i:064x}")).collect();
        let efs = vec![
            EfTx {
                txid: ids[0].clone(),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&[]),
            },
            EfTx {
                txid: ids[1].clone(),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&ids[0..1]),
            },
            EfTx {
                txid: ids[2].clone(),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&ids[1..2]),
            },
            EfTx {
                txid: ids[3].clone(),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&[]),
            },
            EfTx {
                txid: ids[4].clone(),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&[ids[2].clone(), ids[3].clone()]),
            },
        ];
        let legs = nearest_registration_legs(&efs, &ids[4], 2);
        assert_eq!(
            legs.iter().map(|e| &e.txid).collect::<Vec<_>>(),
            vec![&ids[2], &ids[3]]
        );
    }

    fn arcregd_chain(n: usize) -> Vec<EfTx> {
        (0..=n)
            .map(|i| EfTx {
                txid: format!("{i:064x}"),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&if i == 0 {
                    vec![]
                } else {
                    vec![format!("{:064x}", i - 1)]
                }),
            })
            .collect()
    }

    #[tokio::test]
    async fn arcregd_h1_feed_is_whole_and_parents_first() {
        let efs = arcregd_chain(40);
        let feed_calls = std::cell::Cell::new(0);
        let registrations = std::cell::Cell::new(0);
        let (answer, skipped) = register_full_batch_with(
            &efs,
            &efs[40].txid,
            LegWindow::in_request(),
            |_| async { None },
            |_, register| {
                assert!(register);
                registrations.set(registrations.get() + 1);
                async {}
            },
            |legs| {
                feed_calls.set(feed_calls.get() + 1);
                assert_eq!(
                    legs.iter().map(|leg| &leg.txid).collect::<Vec<_>>(),
                    efs.iter().map(|leg| &leg.txid).collect::<Vec<_>>(),
                    "one complete body in dependency order, even past the registration window"
                );
                async {}
            },
            |_| {
                registrations.set(registrations.get() + 1);
                async { Ok(GateStep::SyncAccepted) }
            },
        )
        .await;
        assert!(answer.is_ok());
        assert_eq!(feed_calls.get(), 1);
        assert_eq!(registrations.get(), 32 + 1);
        assert_eq!(skipped, 8);
    }

    #[tokio::test]
    async fn arcregd_h1_orphan_missing_fortieth_parent_resolves_at_rung_three() {
        let efs = arcregd_chain(40);
        let held = std::cell::Cell::new(false);
        let rungs = std::cell::RefCell::new(Vec::new());
        let answer = broadcast_efs_gated_with(
            efs.len(),
            &efs[40].txid,
            |rung| {
                rungs.borrow_mut().push(rung);
                let efs = &efs;
                let held = &held;
                async move {
                    if matches!(rung, SubmitRung::SubjectOnly { .. }) {
                        return Ok(GateStep::Orphan("missing root".into()));
                    }
                    register_full_batch_with(
                        efs,
                        &efs[40].txid,
                        LegWindow::in_request(),
                        |_| async { None },
                        |_, _| async {},
                        |legs| {
                            // Arcade has the newer parents, but needs the root (40 hops away).
                            held.set(legs.iter().any(|leg| leg.txid == efs[0].txid));
                            async {}
                        },
                        |_| async {
                            Ok(if held.get() {
                                GateStep::SyncAccepted
                            } else {
                                GateStep::Orphan("missing root".into())
                            })
                        },
                    )
                    .await
                    .0
                }
            },
            |_| async { Err("no corroborator witness in this pin".into()) },
        )
        .await;
        assert!(
            matches!(answer, Ok(ArcOutcome::AcceptedPending(_))),
            "{answer:?}"
        );
        assert_eq!(
            *rungs.borrow(),
            vec![
                SubmitRung::SubjectOnly { graced: true },
                SubmitRung::FullBatch
            ]
        );
    }

    /// A stale ancestor word on a deferred job's first run must leave the job
    /// retryable, without the route's durable refusal / 422 arm.
    #[tokio::test]
    async fn arcregd2_h1_first_run_cascade_refusal_leaves_job_pending() {
        let asks = std::cell::Cell::new(0);
        let (answer, paused) = broadcast_efs_gated_in_window_with(
            81,
            "subject",
            LegWindow {
                from: 0,
                budget: crate::ef_deferred::RUN_CORROBORATION_LEGS,
            },
            |_, _| async {
                Ok(GateStep::SyncRejected(
                    "error: parent rejected (ancestor 00aa): retryable".into(),
                ))
            },
            |_| {
                asks.set(asks.get() + 1);
                async { LegWalk::Paused { reached: 32 } }
            },
        )
        .await;
        let status = match &answer {
            Ok(ArcOutcome::Rejected(_)) => 422,
            Err(_) => 502,
            other => panic!("unexpected answer: {other:?}"),
        };
        assert_eq!(
            crate::ef_deferred::settle(status),
            crate::ef_deferred::Settle::Again,
            "first-run stale view must not finish the job with a durable refusal: {answer:?}"
        );
        assert!(
            answer.is_err(),
            "only Rejected enters the route's durable refusal arm"
        );
        assert_eq!(paused, Some(32));
        assert_eq!(asks.get(), 1);
    }

    #[tokio::test]
    async fn arcregd2_h1_run_refusals_use_request_ladder_arms() {
        for (reason, accepted, expected_asks) in [
            ("error: parent rejected (ancestor 00aa): retryable", true, 2),
            ("transaction failed validation: script", false, 0),
        ] {
            let asks = std::cell::Cell::new(0);
            let (answer, paused) = broadcast_efs_gated_in_window_with(
                81,
                "subject",
                LegWindow {
                    from: 32,
                    budget: crate::ef_deferred::RUN_CORROBORATION_LEGS,
                },
                |_, _| async { Ok(GateStep::SyncRejected(reason.into())) },
                |_| {
                    asks.set(asks.get() + 1);
                    async { LegWalk::Decided(Ok(ArcOutcome::Accepted("subject".into()))) }
                },
            )
            .await;
            assert_eq!(paused, None);
            assert_eq!(asks.get(), expected_asks, "{answer:?}");
            assert_eq!(
                matches!(answer, Ok(ArcOutcome::Accepted(_))),
                accepted,
                "{answer:?}"
            );
            if !accepted {
                assert!(matches!(answer, Ok(ArcOutcome::Rejected(_))));
            }
        }
    }

    #[tokio::test]
    async fn arcregd_h2_paused_prebatch_stops_every_later_rung() {
        let rungs = std::cell::RefCell::new(Vec::new());
        let asks = std::cell::Cell::new(0);
        let (answer, paused) = broadcast_efs_gated_in_window_with(
            301,
            "subject",
            LegWindow::in_request(),
            |rung, _| {
                rungs.borrow_mut().push(rung);
                async { Ok(GateStep::AsyncRejected("retry".into())) }
            },
            |_| {
                asks.set(asks.get() + 1);
                async { LegWalk::Paused { reached: 32 } }
            },
        )
        .await;
        assert!(answer.is_err());
        assert_eq!(paused, Some(32));
        assert_eq!(asks.get(), 1, "no repeated exhaustion walk");
        assert_eq!(
            *rungs.borrow(),
            vec![
                SubmitRung::SubjectOnly { graced: true },
                SubmitRung::SubjectOnly { graced: false }
            ]
        );
    }

    #[tokio::test]
    async fn arcregd_h2_300_leg_job_advances_each_run_under_1000_calls() {
        let efs = arcregd_chain(300);
        let mut cursor = 32; // the request's NL-6d walk paused here
        let mut done = false;
        let mut run_calls = Vec::new();
        for run in 1..=crate::ef_deferred::JOB_ATTEMPTS {
            // Conservative allowance for subject probes, rungs, polls and
            // their corroborator fallback calls (the counted ancestors below
            // also spend two calls, even when the first host could accept).
            // Reserve 36 here, plus the explicit final subject's two calls
            // and the feed/subject pair's two calls below: 40 in total.
            let calls = std::cell::Cell::new(36usize);
            let window = LegWindow {
                from: cursor,
                budget: crate::ef_deferred::RUN_CORROBORATION_LEGS,
            };
            let (answer, paused) = broadcast_efs_gated_in_window_with(
                efs.len(),
                &efs[300].txid,
                window,
                |rung, registrations| {
                    if rung == SubmitRung::FullBatch {
                        calls.set(calls.get() + 2 * registrations.min(300) + 2);
                    }
                    async { Ok(GateStep::Orphan("missing parent".into())) }
                },
                |kind| {
                    let efs = &efs;
                    let calls = &calls;
                    async move {
                        if kind != CorroborationKind::WithAncestry {
                            return LegWalk::Decided(Err("inconclusive".into()));
                        }
                        corroborate_batch_with(efs, &efs[300].txid, window, |ef| {
                            calls.set(calls.get() + 2);
                            let subject = ef.txid == efs[300].txid;
                            async move {
                                if subject {
                                    Ok(ArcOutcome::Accepted("subject".into()))
                                } else {
                                    Err("ancestor word discarded".into())
                                }
                            }
                        })
                        .await
                    }
                },
            )
            .await;
            eprintln!(
                "300-leg run {run}: cursor={cursor}, paused={paused:?}, calls={}",
                calls.get()
            );
            // Model #571's platform error: a spent budget prevents the cursor write.
            let next = if calls.get() < 1000 { paused } else { None };
            if let Some(next) = next {
                assert!(next > cursor, "a run must advance its persisted cursor");
                cursor = next;
            } else if calls.get() < 1000 && matches!(answer, Ok(ArcOutcome::Accepted(_))) {
                cursor = 300;
                done = true;
            }
            run_calls.push(calls.get());
            if done {
                break;
            }
        }
        assert!(done, "300-leg job ends failed after five nonadvancing runs");
        assert_eq!(cursor, 300);
        assert!(
            run_calls.iter().all(|calls| *calls <= 552),
            "bounded broadcaster subrequests: {run_calls:?}"
        );
    }

    #[tokio::test]
    async fn arcregd_h2_walk_and_registration_share_256_and_exhaustion_is_cached() {
        let efs = arcregd_chain(200);
        let walk_asks = std::cell::Cell::new(0);
        let registered = std::cell::Cell::new(0);
        let (answer, paused) = broadcast_efs_gated_in_window_with(
            efs.len(),
            &efs[200].txid,
            LegWindow {
                from: 0,
                budget: crate::ef_deferred::RUN_CORROBORATION_LEGS,
            },
            |rung, budget| {
                if rung == SubmitRung::FullBatch {
                    registered.set(budget);
                }
                async { Ok(GateStep::AsyncRejected("retry".into())) }
            },
            |kind| {
                if kind == CorroborationKind::WithAncestry {
                    walk_asks.set(walk_asks.get() + 1);
                }
                async { LegWalk::Decided(Err("inconclusive even after priming".into())) }
            },
        )
        .await;
        assert!(answer.is_err());
        assert_eq!(paused, None);
        assert_eq!(walk_asks.get(), 1);
        assert_eq!(registered.get(), 56);
        assert_eq!(200 + registered.get(), 256);
        let source: String = include_str!("routes.rs")
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            source.contains("budget.dual_push_legs(&efs,|e|e.txid==subject_txid)"),
            "consumer wait_until cannot launch an unbounded duplicate walk"
        );
    }

    #[tokio::test]
    async fn arcreg_h1_window_nearest_subject_and_calls() {
        for (n, budget) in [(100usize, 32usize), (80, 32), (300, 256)] {
            let mut efs: Vec<_> = (0..n)
                .map(|i| EfTx {
                    txid: format!("{i:064x}"),
                    lock: crate::door_words::SubjectLock::Final,
                    ef: arcreg_ef(&if i == 0 || (n == 80 && i == 40) {
                        vec![]
                    } else {
                        vec![format!("{:064x}", i - 1)]
                    }),
                })
                .collect();
            efs.push(EfTx {
                txid: "subject".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&if n == 80 {
                    vec![format!("{:064x}", 39), format!("{:064x}", 79)]
                } else {
                    vec![format!("{:064x}", n - 1)]
                }),
            });
            let calls = std::cell::RefCell::new(Vec::new());
            let (out, skipped) = register_full_batch_with(
                &efs,
                "subject",
                LegWindow { from: 0, budget },
                |leg| {
                    calls.borrow_mut().push(format!("GET {}", leg.txid));
                    async { None }
                },
                |leg, register| {
                    assert!(register);
                    calls.borrow_mut().push(format!("POST {}", leg.txid));
                    async {}
                },
                |_| async {},
                |leg| {
                    calls.borrow_mut().push(format!("POST {}", leg.txid));
                    async { Ok(GateStep::SyncAccepted) }
                },
            )
            .await;
            assert!(matches!(out, Ok(GateStep::SyncAccepted)));
            assert_eq!(skipped, n - budget);
            assert_eq!(
                calls.borrow().len(),
                2 * budget + 1,
                "bounded GET + POST + subject"
            );
            assert_eq!(
                calls.borrow()[0],
                format!("GET {:064x}", if n == 80 { 39 } else { n - 1 })
            );
            assert_eq!(
                calls.borrow()[budget - 1],
                format!("GET {:064x}", if n == 80 { 64 } else { n - budget })
            );
            assert_eq!(calls.borrow().last().unwrap(), "POST subject");
        }
    }

    #[tokio::test]
    async fn arcreg_h1_subject_survives_every_ancestor_fault_or_timeout() {
        let ids: Vec<_> = (0..32).map(|i| format!("{i:064x}")).collect();
        let mut efs: Vec<_> = ids
            .iter()
            .map(|id| EfTx {
                txid: id.clone(),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&[]),
            })
            .collect();
        efs.push(EfTx {
            txid: "subject".into(),
            lock: crate::door_words::SubjectLock::Final,
            ef: arcreg_ef(&ids),
        });
        let ancestor_posts = std::cell::Cell::new(0);
        let subject_posts = std::cell::Cell::new(0);
        for timeout in [false, true] {
            let (out, _) = register_full_batch_with(
                &efs,
                "subject",
                LegWindow::in_request(),
                |_| async move {
                    if timeout {
                        overlay_engine::gasp::race_or_deadline(
                            std::future::pending::<Option<ArcadeStatusResponse>>(),
                            async {},
                        )
                        .await
                        .flatten()
                    } else {
                        None
                    }
                },
                |_, _| {
                    ancestor_posts.set(ancestor_posts.get() + 1);
                    async move {
                        if timeout {
                            assert!(overlay_engine::gasp::race_or_deadline(
                                std::future::pending::<()>(),
                                async {},
                            )
                            .await
                            .is_none());
                        } // transport failures / refusals are discarded by the production adapter
                    }
                },
                |_| async {},
                |_| {
                    subject_posts.set(subject_posts.get() + 1);
                    async { Ok(GateStep::SyncAccepted) }
                },
            )
            .await;
            assert!(out.is_ok());
        }
        assert_eq!(subject_posts.get(), 2);
        assert_eq!(ancestor_posts.get(), 64);
    }

    #[tokio::test]
    async fn arcreg_l3_terminal_ancestors_are_not_registered_or_refed() {
        let ids: Vec<_> = (1..=4).map(|i| format!("{i:064x}")).collect();
        let mut efs: Vec<_> = ids
            .iter()
            .map(|id| EfTx {
                txid: id.clone(),
                lock: crate::door_words::SubjectLock::Final,
                ef: arcreg_ef(&[]),
            })
            .collect();
        efs.push(EfTx {
            txid: "subject".into(),
            lock: crate::door_words::SubjectLock::Final,
            ef: arcreg_ef(&ids),
        });
        let posts = std::cell::RefCell::new(Vec::new());
        let (out, skipped) = register_full_batch_with(
            &efs,
            "subject",
            LegWindow::in_request(),
            |leg| {
                let (txid, status) = if leg.txid == ids[0] {
                    (leg.txid.clone(), "REJECTED")
                } else if leg.txid == ids[1] {
                    (leg.txid.clone(), "DOUBLE_SPEND_ATTEMPTED")
                } else if leg.txid == ids[2] {
                    (leg.txid.clone(), "RECEIVED")
                } else {
                    ("wrong-identity".into(), "REJECTED")
                };
                async move {
                    Some(ArcadeStatusResponse {
                        txid,
                        tx_status: status.into(),
                        extra_info: String::new(),
                        timestamp: None,
                    })
                }
            },
            |leg, register| {
                posts.borrow_mut().push((leg.txid.clone(), register));
                async {}
            },
            |_| async {},
            |leg| {
                posts.borrow_mut().push((leg.txid.clone(), true));
                async { Ok(GateStep::SyncAccepted) }
            },
        )
        .await;
        assert!(out.is_ok());
        assert_eq!(skipped, 2);
        assert_eq!(
            *posts.borrow(),
            vec![
                (ids[2].clone(), false),
                (ids[3].clone(), true),
                ("subject".into(), true)
            ]
        );
    }

    fn assert_registering_posts_are_single_tx(src: &str) {
        let prod = &src[..src.find("#[cfg(test)]").unwrap()];
        let f = &prod[prod.find("pub async fn broadcast_efs_gated").unwrap()..];
        let f = &f[..f.find("async fn submit_once_and_gate(").unwrap()];
        let code: String = f
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .flat_map(|l| l.chars().filter(|c| !c.is_whitespace()))
            .collect();
        let batch = &code[code.find("SubmitRung::FullBatch=>{").unwrap()..];
        let batch = &batch[..batch.find("CorroborationKind::SubjectOnly").unwrap()];
        assert!(batch.contains("register_full_batch_with(efs,subject_txid,LegWindow{from:0,budget:registration_budget},"));
        assert!(batch.contains("self.submit_ef(&self.tx_endpoint(),&leg.txid,&leg.ef,register)"));
        assert!(batch.contains("self.submit_once_and_gate(&self.tx_endpoint(),&leg.ef,&leg.txid,1,ARCADE_WAIT_TIMEOUT_MS,register_callback,"));
        assert!(batch.contains("self.tx_status(&leg.txid)"));
        assert_eq!(batch.matches("sleep_ms(2_000)").count(), 2);
        assert!(batch.contains(
            "self.post_ef_raw(&format!(\"{}/txs\",self.base_url),subject_txid,&body,false,"
        ));
        let post = &prod[prod.find("async fn post_ef_raw(").unwrap()..];
        let post: String = post[..post.find("\n    }\n").unwrap()]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .flat_map(|l| l.chars().filter(|c| !c.is_whitespace()))
            .collect();
        // Both callback headers sit inside the `if register_callback {` block
        // and nowhere else: a `false` post sends neither (the lens's LOW-4).
        let open = post.find("ifregister_callback{").expect("the guard");
        let mut depth = 0usize;
        let mut close = None;
        for (i, c) in post[open..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(open + i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let guarded = &post[open..close.expect("the guard's end")];
        for header in ["headers.set(\"X-CallbackToken\",token)", "headers.set(\"X-CallbackUrl\",cb)"] {
            assert_eq!(guarded.matches(header).count(), 1, "{header} under the guard");
            assert_eq!(post.matches(header).count(), 1, "{header} only under the guard");
        }
        assert_eq!(post.matches("X-Callback").count(), 2);
        assert_eq!(batch.matches("self.post_ef_raw(").count(), 1);
        assert_eq!(batch.matches("self.submit_ef(").count(), 1);
        assert_eq!(batch.matches("self.submit_once_and_gate(").count(), 1);
    }

    #[test]
    fn arcreg_full_batch_source_registers_one_body_per_leg() {
        assert_registering_posts_are_single_tx(include_str!("broadcaster.rs"));
    }

    #[test]
    fn arcreg_registering_batch_mutant_is_rejected() {
        let source = include_str!("broadcaster.rs");
        let mutant = source.replacen(
            "&format!(\"{}/txs\", self.base_url), subject_txid, &body, false,",
            "&format!(\"{}/txs\", self.base_url), subject_txid, &body, true,",
            1,
        );
        assert_ne!(source, mutant);
        assert!(std::panic::catch_unwind(|| assert_registering_posts_are_single_tx(&mutant)).is_err());
    }

    /// The W1-OBS lens's LOW-4: a mutant that drops `post_ef_raw`'s
    /// `if register_callback {` (every leg of the `/txs` feed registered under
    /// the subject's token) reds the helper, as does one that sets either
    /// callback header outside the guard.
    #[test]
    fn arc640_fold_l4_callback_headers_only_under_register_callback() {
        let source = include_str!("broadcaster.rs");
        for (from, to) in [
            ("        if register_callback {\n            let _ = headers.set(\"X-CallbackToken\"", "        {\n            let _ = headers.set(\"X-CallbackToken\""),
            ("        if register_callback {\n            let _ = headers.set(\"X-CallbackToken\"", "        if true {\n            let _ = headers.set(\"X-CallbackToken\""),
            ("        let _ = headers.set(\"User-Agent\", OVERLAY_USER_AGENT);\n        // Each leg", "        let _ = headers.set(\"User-Agent\", OVERLAY_USER_AGENT);\n        let _ = headers.set(\"X-CallbackToken\", token);\n        // Each leg"),
        ] {
            let mutant = source.replacen(from, to, 1);
            assert_ne!(source, mutant, "{from}");
            assert!(
                std::panic::catch_unwind(|| assert_registering_posts_are_single_tx(&mutant)).is_err(),
                "the mutant {to:?} passes"
            );
        }
    }

    #[test]
    fn submit_612_corroboration_failure_has_a_fixed_answer_reason() {
        let error = corroborated_accept_claim(Err("provider detail".into()), "subject")
            .unwrap_err();
        assert_eq!(
            crate::submit_counters::Reason::broadcast(&error),
            crate::submit_counters::Reason::CorroboratorUnconfirmed,
        );
    }

    /// SOURCE PIN (#519, the gate's LOW-1): the production ladder's terminal branch judges by the indexers BEFORE any
    /// rung and never through a corroborator — the ordering inside `broadcast_efs_gated`, the branch's own text
    /// free of every corroborator and rung name, and the mined-claim dispatch (an all-proven BEEF) after the return
    /// (no BEEF shape skips the judgement). Comments stripped; a comment cannot satisfy a needle.
    #[test]
    fn the_ladders_terminal_branch_asks_the_indexers_before_any_rung_and_never_a_corroborator() {
        let src = include_str!("broadcaster.rs");
        let prod = &src[..src.find("#[cfg(test)]").unwrap_or(src.len())];
        let f = &prod[prod.find("pub async fn broadcast_efs_gated").unwrap()..];
        let f = &f[..f.find("async fn submit_once_and_gate(").unwrap()];
        let code: String = f
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        let fatal = code
            .find("GateVerdict::Fatal")
            .expect("the fatal probe arm");
        let presence = code
            .find("self.terminal_presence(subject_txid")
            .expect("the presence judgement");
        let young = code.find("subject_young.await").expect("the age floor");
        let reask = code
            .find("self.terminal_presence_fresh(subject_txid")
            .expect("the fresh re-ask before a refusal");
        let remember = code
            .find("self.terminal_remember(subject_txid")
            .expect("the memo written after the age decision");
        let ret = code
            .find("return terminal_at_arcade_by_presence(")
            .expect("the return");
        assert!(
            young < reask && reask < remember && remember < ret,
            "young@{young} reask@{reask} remember@{remember} return@{ret}"
        );
        let register = code
            .find("let register_callback")
            .expect("the register-once rule");
        let rung = code
            .find("broadcast_efs_gated_in_window_with(")
            .expect("the ladder's rungs");
        let mined_claim = code
            .find("CorroborationKind::MinedClaim")
            .expect("the mined-claim dispatch");
        assert!(
            fatal < presence && presence < young && young < ret && ret < register && register < rung && ret < mined_claim,
            "fatal@{fatal} presence@{presence} young@{young} return@{ret} register@{register} rung@{rung} mined@{mined_claim}"
        );
        let branch = &code[fatal..ret];
        assert!(
            !branch.contains("corroborate"),
            "no corroborator in the terminal branch"
        );
        assert!(
            !branch.contains("submit_ef") && !branch.contains("submit_once_and_gate"),
            "no Arcade rung in the terminal branch"
        );
        assert_eq!(
            code.matches("broadcast_terminal_at_arcade_with(").count(),
            0
        );
        assert_eq!(
            code.matches("return terminal_at_arcade_by_presence(")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn wiring_arcade_accept_with_unproven_ancestry_never_admits_uncorroborated() {
        // Arcade echoes SEEN on the very first rung; the subject has an
        // unproven parent. Without a genuine corroborator accept the flow
        // must NOT return Accepted — and the corroboration it runs must be
        // the ancestry-primed batch.
        let kinds = std::cell::RefCell::new(Vec::new());
        let out = broadcast_efs_gated_with(
            2,
            "subject",
            |_rung| async { Ok(GateStep::Accepted) },
            |kind| {
                kinds.borrow_mut().push(kind);
                async { Err::<ArcOutcome, String>("corroborator unavailable".into()) }
            },
        )
        .await;
        assert!(
            out.is_err(),
            "Arcade's word alone must never admit an unproven-parent subject"
        );
        assert_eq!(
            *kinds.borrow(),
            vec![CorroborationKind::WithAncestry],
            "the accept claim must be corroborated WITH ancestry"
        );

        // …and WITH a genuine corroborator accept it admits — under OUR
        // subject txid, never the corroborator's echo.
        let out = broadcast_efs_gated_with(
            2,
            "subject",
            |_rung| async { Ok(GateStep::Accepted) },
            |_kind| async { Ok(ArcOutcome::Accepted("corroborator-echo".into())) },
        )
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::Accepted("subject".into()));
    }

    #[tokio::test]
    async fn wiring_single_leg_accept_corroborates_subject_only_never_admits_uncorroborated() {
        // bsv-low#268: the single-EF fast path is DEAD. "Proven parents" is
        // bump PRESENCE — submitter-asserted, never validated — so a
        // fabricated parent bump made an unproven subject look single-EF and
        // ride an uncorroborated admit. Now a single-leg accept claim must
        // corroborate SUBJECT-ONLY, and without the corroborator's genuine
        // accept it must NOT admit.
        //
        // RED-VERIFY: restore `ArcOutcome::Accepted(_) if
        // !has_unproven_ancestry(efs_len) => Ok(outcome)` in
        // `gate_accept_claim_with` (backup copy) and this test fails.
        let kinds = std::cell::RefCell::new(Vec::new());
        let out = broadcast_efs_gated_with(
            1,
            "subject",
            |_rung| async { Ok(GateStep::Accepted) },
            |kind| {
                kinds.borrow_mut().push(kind);
                async { Err::<ArcOutcome, String>("corroborator unavailable".into()) }
            },
        )
        .await;
        assert!(
            out.is_err(),
            "a single-leg accept claim must never admit uncorroborated (#268)"
        );
        assert_eq!(
            *kinds.borrow(),
            vec![CorroborationKind::SubjectOnly],
            "single-leg accept must corroborate subject-only"
        );

        // …and WITH a genuine corroborator accept it admits — under OUR
        // subject txid, never the corroborator's echo.
        let out = broadcast_efs_gated_with(
            1,
            "subject",
            |_rung| async { Ok(GateStep::Accepted) },
            |_kind| async { Ok(ArcOutcome::Accepted("corroborator-echo".into())) },
        )
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::Accepted("subject".into()));
    }

    #[tokio::test]
    async fn wiring_empty_efs_mined_claim_never_admits_without_corroboration() {
        // bsv-low#268, the worse sibling: a fake bump on the SUBJECT itself
        // made efs empty → "already mined — skipping broadcast" → ADMIT WITH
        // ZERO NETWORK CONTACT. Now the mined-claim must be corroborated; no
        // submit rung ever runs, and anything but a genuine corroborator
        // accept refuses admission (Err → 502, retryable — never a 422 off
        // one provider's word, never an admit-on-unknown).
        //
        // RED-VERIFY: restore the `if efs.is_empty() { return Ok(Accepted) }`
        // shortcut in `broadcast_efs_gated` (backup copy) — the worker path
        // then bypasses this control flow and the routes admit ungated.
        let rungs = std::cell::Cell::new(0usize);
        let kinds = std::cell::RefCell::new(Vec::new());
        // Inconclusive corroborator → refuse.
        let out = broadcast_efs_gated_with(
            0,
            "subject",
            |_rung| {
                rungs.set(rungs.get() + 1);
                async { Ok(GateStep::Accepted) }
            },
            |kind| {
                kinds.borrow_mut().push(kind);
                async { Err::<ArcOutcome, String>("corroborator unavailable".into()) }
            },
        )
        .await;
        let err = out.expect_err("an unconfirmable mined-claim must refuse admission");
        assert!(err.contains("not admitting"), "{err}");
        assert_eq!(rungs.get(), 0, "no submit rung may run for a mined-claim");
        assert_eq!(*kinds.borrow(), vec![CorroborationKind::MinedClaim]);

        // Corroborator REJECTED → still Err (one provider's word, #214) —
        // refuse admission without minting a definitive 422.
        let out = broadcast_efs_gated_with(
            0,
            "subject",
            |_rung| async { Ok(GateStep::Accepted) },
            |_kind| async { Ok(ArcOutcome::Rejected("orphan / missing inputs".into())) },
        )
        .await;
        assert!(
            out.is_err(),
            "a single-provider rejection must be Err/502, never Ok"
        );

        // Genuine corroborator accept (typed) → admit, under
        // OUR subject txid.
        let out = broadcast_efs_gated_with(
            0,
            "subject",
            |_rung| async { Ok(GateStep::Accepted) },
            |_kind| async { Ok(ArcOutcome::Accepted("echo".into())) },
        )
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::Accepted("subject".into()));
    }

    #[test]
    fn refuse_bar_requires_both_providers_for_a_definitive_rejection() {
        // bsv-low#268 gate LOW-M: a definitive corroborator Rejected (which
        // corroborated_exhaustion turns into a terminal 422) now needs BOTH
        // hosts' word — the #214 two-provider bar in the refuse direction.
        let rej = |r: &str| Ok(ArcOutcome::Rejected(r.into()));
        let acc = || Ok(ArcOutcome::Accepted("ab".into()));
        let inc = |e: &str| Err::<ArcOutcome, String>(e.into());

        // Both rejected → definitive.
        assert!(matches!(
            fold_refuse_bar(rej("fee"), rej("fee")),
            Ok(ArcOutcome::Rejected(_))
        ));
        // Either accepted → accepted (a real network-accept always wins).
        assert!(matches!(
            fold_refuse_bar(rej("fee"), acc()),
            Ok(ArcOutcome::Accepted(_))
        ));
        assert!(matches!(
            fold_refuse_bar(inc("down"), acc()),
            Ok(ArcOutcome::Accepted(_))
        ));
        // ONE-SIDED rejection (other host inconclusive) → Err/502, never a
        // single-provider 422 — in BOTH orders.
        let e = fold_refuse_bar(rej("fee"), inc("down")).unwrap_err();
        assert!(e.contains("not definitive"), "{e}");
        let e = fold_refuse_bar(inc("down"), rej("fee")).unwrap_err();
        assert!(e.contains("not definitive"), "{e}");
        // Double inconclusive → Err.
        assert!(fold_refuse_bar(inc("a"), inc("b")).is_err());
    }

    #[test]
    fn mined_claim_fold_semantics() {
        // The pure #268 fold: accept → Accepted(subject); reject → Err
        // (refuse, retryable — never a single-provider 422); inconclusive →
        // Err. A typed MINED is the accept a genuinely mined tx produces on
        // re-broadcast; "already known" in free text is retryable.
        let subject = "2c50a257da80421f8a31c98bedc728b19e437edff0e2e84b74278f4b20d82256";
        let mined = corroborator_verdict(200, r#"{"txid":"ab","txStatus":"MINED"}"#);
        assert_eq!(
            corroborated_mined_claim(mined, subject).unwrap(),
            ArcOutcome::Accepted(subject.to_string())
        );
        let already = corroborator_verdict(422, "txn-already-known (code 257)");
        assert!(corroborated_mined_claim(already, subject).is_err());
        let rejected = corroborator_verdict(461, "unlock invalid");
        let err = corroborated_mined_claim(rejected, subject)
            .expect_err("one provider's rejection must not admit OR mint a 422");
        assert!(err.contains("#268"), "{err}");
        let inconclusive =
            corroborator_verdict(200, r#"{"txid":"ab","txStatus":"SEEN_IN_ORPHAN_MEMPOOL"}"#);
        assert!(corroborated_mined_claim(inconclusive, subject).is_err());
    }

    #[tokio::test]
    async fn wiring_orphan_poll_answer_routes_to_the_ancestry_rungs() {
        // Every Arcade answer is the ORPHAN view. The flow must skip the
        // subject-only resubmit AND the subject-only pre-batch corroborate,
        // go straight to the FULL BATCH, and (still orphan) end at the
        // ancestry-primed exhaustion corroboration — whose genuine accept
        // then admits.
        let rungs = std::cell::RefCell::new(Vec::new());
        let kinds = std::cell::RefCell::new(Vec::new());
        let out = broadcast_efs_gated_with(
            2,
            "subject",
            |rung| {
                rungs.borrow_mut().push(rung);
                let step = GateStep::Orphan("Arcade SEEN_IN_ORPHAN_MEMPOOL subject".into());
                async move { Ok(step) }
            },
            |kind| {
                kinds.borrow_mut().push(kind);
                async { Ok(ArcOutcome::Accepted("subject".into())) }
            },
        )
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::Accepted("subject".into()));
        assert_eq!(
            *rungs.borrow(),
            vec![
                SubmitRung::SubjectOnly { graced: true },
                SubmitRung::FullBatch
            ],
            "orphan must skip the subject-only resubmit (attempt 2)"
        );
        assert_eq!(
            *kinds.borrow(),
            vec![CorroborationKind::WithAncestry],
            "orphan must skip the subject-only pre-batch corroborate"
        );
    }

    #[tokio::test]
    async fn wiring_async_reject_ladder_sequence_is_preserved() {
        // The pre-#267 ladder, untouched: subject-only → subject-only →
        // subject-only pre-batch corroborate (inconclusive) → full batch →
        // ancestry-primed exhaustion corroborate decides (#211/#214/#216).
        let rungs = std::cell::RefCell::new(Vec::new());
        let kinds = std::cell::RefCell::new(Vec::new());
        let out = broadcast_efs_gated_with(
            2,
            "subject",
            |rung| {
                rungs.borrow_mut().push(rung);
                let step = GateStep::AsyncRejected("Arcade REJECTED subject".into());
                async move { Ok(step) }
            },
            |kind| {
                kinds.borrow_mut().push(kind);
                let res = match kind {
                    CorroborationKind::SubjectOnly => {
                        Err("corroborator: missing parent — inconclusive".into())
                    }
                    CorroborationKind::WithAncestry => Ok(ArcOutcome::Accepted("subject".into())),
                    CorroborationKind::MinedClaim => {
                        Err("unreachable: no mined-claim on a 2-leg batch".into())
                    }
                };
                async move { res }
            },
        )
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::Accepted("subject".into()));
        assert_eq!(
            *rungs.borrow(),
            vec![
                SubmitRung::SubjectOnly { graced: true },
                SubmitRung::SubjectOnly { graced: false },
                SubmitRung::FullBatch,
            ]
        );
        assert_eq!(
            *kinds.borrow(),
            vec![
                CorroborationKind::SubjectOnly,
                CorroborationKind::WithAncestry,
            ]
        );
    }

    // ── #397: sync-accepted + lagging tracker — the unseen ladder ──────────

    #[test]
    fn unseen_fold_semantics() {
        let subject = "2c50a257da80421f8a31c98bedc728b19e437edff0e2e84b74278f4b20d82256";
        // Corroborator ACCEPT → Accepted(subject) — the second witness admits.
        assert_eq!(
            corroborated_unseen(Ok(ArcOutcome::Accepted("echo".into())), 1, subject).unwrap(),
            ArcOutcome::Accepted(subject.to_string())
        );
        // Corroborator REJECT while Arcade sync-accepted → provider CONFLICT:
        // retryable Err, NEVER a 422-bound Rejected and NEVER an admit.
        let err = corroborated_unseen(
            Ok(ArcOutcome::Rejected("unlock invalid".into())),
            1,
            subject,
        )
        .expect_err("conflicting providers must not admit or mint a 422");
        assert!(err.contains("CONFLICT"), "{err}");
        // Inconclusive + UNPROVEN ancestry → the #267 two-witness bar refuses
        // (a 0-conf-ancestry subject never enters the index unwitnessed).
        let err = corroborated_unseen(Err("both corroborator hosts down".into()), 2, subject)
            .expect_err("unproven ancestry must never pend");
        assert!(err.contains("#267"), "{err}");
        // Inconclusive + PROVEN single leg → AcceptedPending (#397): admit on
        // the synchronous validation, act on failure later.
        assert_eq!(
            corroborated_unseen(Err("both corroborator hosts down".into()), 1, subject).unwrap(),
            ArcOutcome::AcceptedPending(subject.to_string())
        );
    }

    #[test]
    fn ladder_routes_unseen_to_the_second_witness_never_terminal() {
        // AcceptedUnseen may neither admit (nothing witnessed) nor retry (a
        // resubmit cannot speed a lagging tracker) nor go to ancestry
        // (nothing says parents are missing) — it must ask the corroborator.
        assert!(matches!(
            ladder_step(GateStep::AcceptedUnseen, "subject"),
            Ladder::Unseen
        ));
    }

    #[tokio::test]
    async fn wiring_unseen_first_attempt_asks_corroborator_and_admits_on_its_accept() {
        // Tracker lags on attempt 1 → NO second submit, NO batch: one graced
        // rung, one subject-only corroborate, admit on the second witness.
        let rungs = std::cell::RefCell::new(Vec::new());
        let kinds = std::cell::RefCell::new(Vec::new());
        let out = broadcast_efs_gated_with(
            1,
            "subject",
            |rung| {
                rungs.borrow_mut().push(rung);
                async move { Ok(GateStep::AcceptedUnseen) }
            },
            |kind| {
                kinds.borrow_mut().push(kind);
                async { Ok(ArcOutcome::Accepted("subject".into())) }
            },
        )
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::Accepted("subject".into()));
        assert_eq!(
            *rungs.borrow(),
            vec![SubmitRung::SubjectOnly { graced: true }]
        );
        assert_eq!(*kinds.borrow(), vec![CorroborationKind::SubjectOnly]);
    }

    #[tokio::test]
    async fn wiring_unseen_proven_single_leg_admits_pending_when_corroborator_is_down() {
        // The #397 act-on-failure arm: sync-accept + lagging tracker + both
        // corroborator hosts inconclusive, PROVEN ancestry → AcceptedPending.
        let out = broadcast_efs_gated_with(
            1,
            "subject",
            |_| async { Ok(GateStep::AcceptedUnseen) },
            |_| async { Err("both corroborator hosts down".to_string()) },
        )
        .await;
        assert_eq!(out.unwrap(), ArcOutcome::AcceptedPending("subject".into()));
    }

    #[tokio::test]
    async fn wiring_unseen_unproven_ancestry_refuses_instead_of_pending() {
        // The #267 bar survives #397: a 0-conf-ancestry subject (the JOIN)
        // with a lagging tracker and a down corroborator REFUSES (retryable
        // Err), never admits pending — and the corroborate leg it asked for
        // was the ancestry-primed one (#216).
        let kinds = std::cell::RefCell::new(Vec::new());
        let out = broadcast_efs_gated_with(
            2,
            "subject",
            |_| async { Ok(GateStep::AcceptedUnseen) },
            |kind| {
                kinds.borrow_mut().push(kind);
                async { Err("both corroborator hosts down".to_string()) }
            },
        )
        .await;
        let err = out.expect_err("unproven ancestry must never admit unwitnessed");
        assert!(err.contains("#267"), "{err}");
        assert_eq!(*kinds.borrow(), vec![CorroborationKind::WithAncestry]);
    }

    #[tokio::test]
    async fn wiring_unseen_conflict_stays_retryable_never_422() {
        // Arcade sync-accepted the EF; the corroborator rejects the same
        // bytes → the providers CONFLICT. Err (502/retryable), never
        // Ok(Rejected) — a 422 would terminally refuse a tx one provider
        // already validated and queued.
        let out = broadcast_efs_gated_with(
            1,
            "subject",
            |_| async { Ok(GateStep::AcceptedUnseen) },
            |_| async { Ok(ArcOutcome::Rejected("unlock invalid".to_string())) },
        )
        .await;
        let err = out.expect_err("provider conflict must not mint a 422");
        assert!(err.contains("CONFLICT"), "{err}");
    }

    // ── admit-fast (2026-09-15): the fast answer ─────────────────────────────

    #[test]
    fn ladder_returns_a_pending_admission_on_the_sync_accept() {
        // The sync accept is an ANSWER (pending): never a witnessed accept,
        // never a retry, never a corroboration on the wire.
        assert_eq!(
            ladder_step(GateStep::SyncAccepted, "subject"),
            Ladder::Return(ArcOutcome::AcceptedPending("subject".into()))
        );
    }

    #[tokio::test]
    async fn wiring_fast_answer_admits_pending_after_one_rung_and_zero_corroborations() {
        // Proven (1 leg) AND unproven (2 legs: the JOIN) ancestry alike: one
        // graced subject-only rung, no corroborator on the wire, a pending
        // admission. The witness and the eviction are the background's.
        for efs_len in [1usize, 2] {
            let rungs = std::cell::RefCell::new(Vec::new());
            let kinds = std::cell::RefCell::new(Vec::new());
            let out = broadcast_efs_gated_with(
                efs_len,
                "subject",
                |rung| {
                    rungs.borrow_mut().push(rung);
                    async move { Ok(GateStep::SyncAccepted) }
                },
                |kind| {
                    kinds.borrow_mut().push(kind);
                    async { Ok(ArcOutcome::Accepted("subject".into())) }
                },
            )
            .await;
            assert_eq!(
                out.unwrap(),
                ArcOutcome::AcceptedPending("subject".into()),
                "{efs_len} leg(s)"
            );
            assert_eq!(
                *rungs.borrow(),
                vec![SubmitRung::SubjectOnly { graced: true }]
            );
            assert!(
                kinds.borrow().is_empty(),
                "no corroboration on the wire ({efs_len} leg(s))"
            );
        }
    }

    #[tokio::test]
    async fn arcreg_l1_rung_three_pending_echo_arms_the_watch() {
        let rungs = std::cell::RefCell::new(Vec::new());
        let corroborations = std::cell::Cell::new(0);
        let out = broadcast_efs_gated_with(
            81,
            "subject",
            |rung| {
                rungs.borrow_mut().push(rung);
                async move {
                    match rung {
                        SubmitRung::SubjectOnly { .. } => {
                            Ok(GateStep::Orphan("missing parent".into()))
                        }
                        SubmitRung::FullBatch => {
                            let echo: ArcadeStatusResponse =
                                serde_json::from_str(r#"{"txid":"subject","txStatus":"RECEIVED"}"#)
                                    .unwrap();
                            assert_eq!(
                                classify_arcade_status(&echo.tx_status),
                                GateVerdict::Pending
                            );
                            Ok(GateStep::SyncAccepted)
                        }
                    }
                }
            },
            |_| {
                corroborations.set(corroborations.get() + 1);
                async { Err("must not corroborate".into()) }
            },
        )
        .await
        .unwrap();
        assert_eq!(out, ArcOutcome::AcceptedPending("subject".into()));
        assert_eq!(
            *rungs.borrow(),
            vec![
                SubmitRung::SubjectOnly { graced: true },
                SubmitRung::FullBatch
            ]
        );
        assert_eq!(corroborations.get(), 0);
        // Production linkage: real subject transport carries one transaction;
        // echo Pending fast-returns, then AcceptedPending arms the pending watch.
        let src = include_str!("broadcaster.rs");
        let prod = &src[..src.find("#[cfg(test)]").unwrap()];
        let rung = &prod[prod.find("SubmitRung::FullBatch => {").unwrap()..];
        let rung = &rung[..rung.find("CorroborationKind::SubjectOnly").unwrap()];
        let compact: String = rung.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(compact.contains("&leg.txid,1,ARCADE_WAIT_TIMEOUT_MS,register_callback,"));
        let gate = &prod[prod.find("async fn submit_once_and_gate(").unwrap()..];
        let pending = &gate[gate.find("GateVerdict::Pending =>").unwrap()..];
        let pending = &pending[..pending.find("self.poll_for_status(").unwrap()];
        assert!(
            pending.contains("if self.fast_answer")
                && pending.contains("return Ok(GateStep::SyncAccepted)")
        );
        let routes = include_str!("routes.rs");
        let arm = &routes[routes.find("ArcOutcome::AcceptedPending(pending)").unwrap()..];
        let arm = &arm[..arm.find("ArcOutcome::Rejected").unwrap()];
        assert!(arm.contains("wait_until(crate::admit_fast::pending_watch_job("));
    }

    #[test]
    fn ns2_l1_stored_echo_stamp_is_bounded_by_eviction() {
        let now = crate::proof_fetcher::rfc3339_utc_ms("2026-10-12T18:15:00Z").unwrap();
        assert!(submit_echo_is_fresh(
            Some("2026-10-12T18:14:00Z"),
            now,
            Some(now - 120_000)
        ));
        assert!(!submit_echo_is_fresh(
            Some("2026-10-12T18:14:00Z"),
            now,
            Some(now - 30_000)
        ));
        assert!(!submit_echo_is_fresh(
            Some("2026-10-12T17:00:00Z"),
            now,
            Some(now - 5_000_000)
        ));
        assert!(!submit_echo_is_fresh(Some("bad"), now, Some(now - 1)));
        assert!(submit_echo_is_fresh(None, now, None));
    }

    #[test]
    fn ns2pd_l1_old_echo_without_eviction_is_an_idempotent_ack() {
        let now = crate::proof_fetcher::rfc3339_utc_ms("2026-10-12T18:15:00Z").unwrap();
        assert!(submit_echo_is_fresh(
            Some("2026-10-12T17:00:00Z"),
            now,
            None
        ));
        assert_eq!(
            ladder_step(reached_submit_echo(true), "subject"),
            Ladder::Return(ArcOutcome::AcceptedPending("subject".into()))
        );
    }

    #[test]
    fn ns2pd_m1_stored_echo_under_open_eviction_is_not_fresh() {
        let now = crate::proof_fetcher::rfc3339_utc_ms("2026-10-12T18:15:00Z").unwrap();
        let eviction = now - 30_000;
        let parsed: ArcadeStatusResponse =
            serde_json::from_str(r#"{"txid":"subject","status":202,"txStatus":"SEEN_ON_NETWORK"}"#)
                .unwrap();
        assert!(parsed.timestamp.is_none(), "POST echo has no timestamp");
        assert!(!submit_echo_is_fresh(
            parsed.timestamp.as_deref(),
            now,
            Some(eviction)
        ));
        let route = include_str!("routes.rs");
        let arm = &route[route.find("let admit_fast = matches!(").unwrap()
            ..route.find("let mut arcade =").unwrap()];
        assert!(
            arm.contains("ev.evicted_at_ms"),
            "the real route passes the eviction, not admission"
        );
        assert!(!arm.contains("admission_age_ms"));
        assert!(
            !submit_echo_is_fresh(None, now, Some(eviction)),
            "unstamped echo cannot restore an eviction"
        );
    }

    #[test]
    fn ns2pd2_m1_route_open_eviction_stored_refused_fresh_readmitted() {
        let src = include_str!("broadcaster.rs");
        let submit = &src[src.find("async fn submit_once_and_gate(").unwrap()..];
        let reached = &submit[submit.find("GateVerdict::Reached => {").unwrap()
            ..submit
                .find("return Ok(reached_submit_echo(self.fast_answer))")
                .unwrap()];
        assert!(
            reached.contains("self.evicted_at_ms"),
            "Reached arm must carry the OPEN eviction"
        );
        assert!(reached.contains("parsed.timestamp.as_deref()"));
        assert!(reached.contains("return Err("));
        let pending = &submit[submit.find("GateVerdict::Pending => {").unwrap()
            ..submit.find("// A batch").unwrap_or(submit.len())];
        assert!(pending.contains("return Ok(GateStep::SyncAccepted)"));
        let route = include_str!("routes.rs");
        let fresh = &route[route
            .find("Ok(crate::broadcaster::ArcOutcome::AcceptedPending(pending)) =>")
            .unwrap()
            ..route.find("// push (`readmit_if_evicted`)").unwrap()];
        assert!(fresh.contains("door_open.take()"));
        assert!(fresh.contains("crate::admit_fast::readmit_if_evicted("));
        assert!(fresh.contains("crate::ops::COUNTER_SUBMIT_READMITTED_BY_FRESH_ACCEPT"));
        assert_eq!(
            ladder_step(GateStep::SyncAccepted, "subject"),
            Ladder::Return(ArcOutcome::AcceptedPending("subject".into()))
        );
    }

    /// bsv-low #636: the pre-flight probe's stored SEEN (`GET /tx`, Arcade's stored status at its stamp) neither
    /// latches nor readmits a stale eviction: under an OPEN eviction only a stamp after it, inside the bound, goes on;
    /// every probe that goes on is the pending admission, the pending watch owning the latch.
    #[test]
    fn i636_the_probes_stored_seen_never_latches_and_never_readmits_a_stale_eviction() {
        let now = crate::proof_fetcher::rfc3339_utc_ms("2026-10-23T02:00:00Z").unwrap();
        let evicted = now - 600_000;
        // stored SEEN before the eviction (the issue's shape): not a readmission
        assert_eq!(
            probe_seen(Some("2026-10-23T01:40:00Z"), now, Some(evicted)),
            ProbeSeen::StoredUnderEviction
        );
        // unstamped, or an unreadable stamp, under an eviction: not a readmission
        assert_eq!(probe_seen(None, now, Some(evicted)), ProbeSeen::StoredUnderEviction);
        assert_eq!(probe_seen(Some("bad"), now, Some(evicted)), ProbeSeen::StoredUnderEviction);
        // stamped after the eviction, inside the bound: goes on, pending
        assert_eq!(
            probe_seen(Some("2026-10-23T01:55:00Z"), now, Some(evicted)),
            ProbeSeen::Pending
        );
        // no eviction: the stored SEEN admits pending however old
        assert_eq!(probe_seen(Some("2026-10-22T01:00:00Z"), now, None), ProbeSeen::Pending);
        assert_eq!(probe_seen(None, now, None), ProbeSeen::Pending);

        // the shipped probe arm: judged by `probe_seen` over the open eviction, answering pending or the stored
        // echo's 502, never `Accepted` and never naming a latch
        let src = include_str!("broadcaster.rs");
        let gated = &src[src.find("pub async fn broadcast_efs_gated<Y>(").unwrap()..];
        let arm = &gated[gated.find("let mut probe = self.tx_status(subject_txid).await;").unwrap()
            ..gated.find("// TERMINAL AT ARCADE").unwrap()];
        let decide = &src[src.find("pub(crate) fn probe_answer(").unwrap()..];
        let decide = &decide[..decide.find("\n}\n").unwrap()];
        let step = &src[src.find("pub(crate) fn take_probe(").unwrap()..];
        let step = &step[..step.find("\n    }\n").unwrap()];
        assert!(decide.contains("probe_seen(p.timestamp.as_deref(), now_ms, evicted_at_ms)"));
        assert!(step.contains("probe_answer(probe, subject_txid, now_ms, self.evicted_at_ms)"));
        assert!(decide.contains("Ok(ArcOutcome::AcceptedPending(subject_txid.to_string()))"));
        assert!(decide.contains("Err(STORED_ECHO_UNDER_EVICTION.into())"));
        for text in [arm, decide, step] {
            assert!(!text.contains("note_witness("), "the probe's stored SEEN names no latch");
            assert!(!text.contains("ArcOutcome::Accepted("), "the probe's stored SEEN is never a witnessed accept");
        }
        // the route: a pending answer starts the watch and readmits only through the open eviction it read
        let route = include_str!("routes.rs");
        let pending = &route[route
            .find("Ok(crate::broadcaster::ArcOutcome::AcceptedPending(pending)) =>")
            .unwrap()..];
        let pending = &pending[..pending.find("Ok(crate::broadcaster::ArcOutcome::Rejected(reason))").unwrap()];
        assert!(!pending.contains("latch_network_seen"), "a pending admission latches nothing");
        assert!(pending.contains("pending_watch_job("));
    }

    /// bsv-low #637: the witnessed mode's duplicate stored SEEN echo, its claim's corroborator STORED (inconclusive),
    /// answered 502 while the first admission stood. The duplicate of a STANDING admission is the pending ack; a
    /// conflict, the fast mode, an open eviction or a subject the index does not hold keep today's answer.
    #[tokio::test]
    async fn i637_the_witnessed_duplicate_of_a_standing_admission_is_the_pending_ack() {
        // the issue's shape through the shipped ladder: the stored SEEN echo, the corroborator STORED
        for legs in [1, 2] {
            let out = broadcast_efs_gated_with(
                legs,
                "subject",
                |_| async { Ok(reached_submit_echo(false)) },
                |_| async {
                    corroborator_verdict(200, r#"{"txid":"subject","txStatus":"STORED"}"#)
                },
            )
            .await;
            assert!(out.is_err(), "the ladder's own answer is unchanged: {out:?}");
        }
        // the decision
        assert!(duplicate_of_a_standing_admission(true, true, false, false, true));
        assert!(!duplicate_of_a_standing_admission(true, true, false, false, false), "not standing: the #267 bar");
        assert!(!duplicate_of_a_standing_admission(true, true, false, true, true), "an open eviction: #612");
        assert!(!duplicate_of_a_standing_admission(true, true, true, false, true), "the fast mode");
        assert!(!duplicate_of_a_standing_admission(true, false, false, false, true), "a conflict or no duplicate");
        assert!(!duplicate_of_a_standing_admission(false, true, false, false, true), "an answer that stood");

        let src = include_str!("broadcaster.rs");
        let gated = &src[src.find("pub async fn broadcast_efs_gated<Y>(").unwrap()..];
        let closure = &gated[gated.find("CorroborationKind::MinedClaim => match mined_subject_raw").unwrap()
            ..gated.find("self.legs_paused.set(paused);").unwrap()];
        assert!(
            closure.contains("if self.duplicate_echo.get() && answer.is_err() {")
                && closure.contains("self.claim_unconfirmed.set(true);"),
            "only an inconclusive corroboration after a duplicate echo marks the claim unconfirmed"
        );
        let route = include_str!("routes.rs");
        let arm = &route[route.find("let duplicate_echo = arcade.duplicate_echo();").unwrap()
            ..route.find("corroborate_ms = arcade.corroborate_ms();").unwrap()];
        assert!(arm.contains("crate::broadcaster::standing_duplicate_answer("));
        assert!(arm.contains("duplicate_unconfirmed: arcade.duplicate_echo_unconfirmed(),"));
        assert!(arm.contains("open_eviction: door_open.is_some(),") && arm.contains("fast_answer: admit_fast,"));
        assert!(arm.contains("crate::admit_fast::index_holds_admission(&db, &subject_txid).await"));
        assert!(!arm.contains("latch_network_seen"), "the ack latches nothing");
        // the read is the #413 belt's two statements, a fault being "no"
        let jobs = include_str!("admit_fast.rs");
        assert!(route.contains(crate::admit_fast::STANDING_ADMISSION_SQL[0]));
        assert!(route.contains(crate::admit_fast::STANDING_ADMISSION_SQL[1]));
        let read = &jobs[jobs.find("pub(crate) async fn index_holds_admission(").unwrap()..];
        let read = &read[..read.find("\n}\n").unwrap()];
        assert!(read.contains("Err(_) => return false,"));
    }

    /// B-DOOR-3 fold (the lens's L4, its M1 row and L2): the probe arm's WHOLE answer is `probe_answer` over Arcade's
    /// real `GET /tx` body, and the arm takes it through `take_probe`, which marks the probe a stored Reached echo
    /// (the duplicate flag, so the fast mode counts it `fast-echo`, never a fresh accept).
    #[test]
    fn bdoor3_l4_the_probe_answer_is_the_arms_decision() {
        let now = crate::proof_fetcher::rfc3339_utc_ms("2026-10-23T02:00:00Z").unwrap();
        let evicted = now - 600_000;
        let body = |txid: &str, status: &str, stamp: Option<&str>| -> ArcadeStatusResponse {
            let stamp = stamp.map(|s| format!(r#","timestamp":"{s}""#)).unwrap_or_default();
            serde_json::from_str(&format!(r#"{{"txid":"{txid}","txStatus":"{status}"{stamp}}}"#)).unwrap()
        };
        let stored = Err(STORED_ECHO_UNDER_EVICTION.to_string());
        let pending = Ok(ArcOutcome::AcceptedPending("subject".into()));
        let seen = |stamp| body("subject", "SEEN_ON_NETWORK", stamp);
        // a stored SEEN before the eviction: the stored echo's 502
        assert_eq!(probe_answer(Some(&seen(Some("2026-10-23T01:40:00Z"))), "subject", now, Some(evicted)), Some(stored.clone()));
        // after it, inside the bound: pending
        assert_eq!(probe_answer(Some(&seen(Some("2026-10-23T01:55:00Z"))), "subject", now, Some(evicted)), Some(pending.clone()));
        // the lens's M1 row: after the eviction but past the 30 minute bound is the 502 too
        let early = now - 3_600_000;
        assert_eq!(probe_answer(Some(&seen(Some("2026-10-23T01:20:00Z"))), "subject", now, Some(early)), Some(stored.clone()));
        // no eviction, no stamp: pending; a MINED word: pending; the subject in upper case: its own
        assert_eq!(probe_answer(Some(&seen(None)), "subject", now, None), Some(pending.clone()));
        assert_eq!(probe_answer(Some(&body("subject", "MINED", None)), "subject", now, None), Some(pending.clone()));
        assert_eq!(probe_answer(Some(&body("SUBJECT", "SEEN_ON_NETWORK", None)), "subject", now, None), Some(pending));
        // another txid's echo, a word below SEEN, no probe: not the probe's arm
        assert_eq!(probe_answer(Some(&body("other", "SEEN_ON_NETWORK", None)), "subject", now, None), None);
        assert_eq!(probe_answer(Some(&body("subject", "RECEIVED", None)), "subject", now, None), None);
        assert_eq!(probe_answer(None, "subject", now, None), None);

        // L2: the arm's own step marks the duplicate, in both answers, and nothing when it is not the probe's arm
        for (fast, counter) in [
            (true, crate::ops::COUNTER_SUBMIT_FAST_ADMITTED_ECHO),
            (false, crate::ops::COUNTER_SUBMIT_PENDING_ADMITTED),
        ] {
            let b = ArcadeBroadcaster::new("").with_fast_answer(fast);
            assert_eq!(b.take_probe(Some(&seen(None)), "subject", now), Some(Ok(ArcOutcome::AcceptedPending("subject".into()))));
            assert!(b.duplicate_echo(), "the probe is a stored Reached echo");
            assert!(!b.duplicate_echo_unconfirmed(), "no corroboration ran: #637's shape untouched");
            assert_eq!(crate::ops::pending_admission_counter(fast, b.duplicate_echo()), counter);
        }
        let b = ArcadeBroadcaster::new("").with_evicted_at_ms(Some(evicted));
        assert_eq!(b.take_probe(Some(&seen(None)), "subject", now), Some(stored));
        assert!(b.duplicate_echo());
        let b = ArcadeBroadcaster::new("");
        assert_eq!(b.take_probe(Some(&body("subject", "RECEIVED", None)), "subject", now), None);
        assert!(!b.duplicate_echo());
        assert_ne!(
            pending_admission_words(false, true, false),
            pending_admission_words(false, false, false)
        );

        // the shipped arm returns the step's answer and decides nothing of its own
        let src = include_str!("broadcaster.rs");
        let gated = &src[src.find("pub async fn broadcast_efs_gated<Y>(").unwrap()..];
        let arm = &gated[gated.find("let mut probe = self.tx_status(subject_txid).await;").unwrap()
            ..gated.find("// TERMINAL AT ARCADE").unwrap()];
        assert!(arm.contains("self.take_probe(probe.as_ref(), subject_txid, worker::Date::now().as_millis() as i64)"));
        assert!(arm.contains("return answer;"));
        assert!(!arm.contains("probe_seen("), "the arm decides through `probe_answer` alone");
        assert!(!arm.contains("ArcOutcome::"), "the arm builds no answer of its own");
    }

    /// B-DOOR-3 fold (the lens's L3): only the SUBJECT's own Reached echo is the duplicate #637 reads. The two-leg
    /// shape: the full-batch rung registers an ancestor whose echo is SEEN, the subject's is not: no duplicate, so
    /// no inconclusive corroboration after it is a standing duplicate's claim.
    #[test]
    fn bdoor3_l3_only_the_subjects_own_echo_marks_the_duplicate() {
        let b = ArcadeBroadcaster::new("");
        b.begin_request("subject");
        b.note_reached_echo("ancestor");
        assert!(!b.duplicate_echo(), "an ancestor leg's stored SEEN is not the subject's");
        assert!(!b.duplicate_echo_unconfirmed());
        b.note_reached_echo("SUBJECT");
        assert!(b.duplicate_echo(), "the subject's own echo, any letter case");
        let src = include_str!("broadcaster.rs");
        let submit = &src[src.find("async fn submit_once_and_gate(").unwrap()..];
        let submit = &submit[..submit.find("async fn submit_ef(").unwrap()];
        assert!(submit.contains("self.note_reached_echo(subject_txid);"));
        assert!(!submit.contains("self.duplicate_echo.set(true)"), "the flag is set through the subject's check alone");
        let gated = &src[src.find("pub async fn broadcast_efs_gated<Y>(").unwrap()..];
        let head = &gated[..gated.find("let mut probe = self.tx_status(subject_txid).await;").unwrap()];
        assert!(head.contains("self.begin_request(subject_txid);"));
    }

    /// B-DOOR-3 fold (the lens's L4): the #637 transform is `standing_duplicate_answer` over real `ArcOutcome`
    /// values, and the route calls it.
    #[test]
    fn bdoor3_l4_the_standing_duplicate_answer_is_the_routes_decision() {
        let shape = DuplicateShape { duplicate_unconfirmed: true, fast_answer: false, open_eviction: false };
        let refused: Result<ArcOutcome, String> = Err("inconclusive".into());
        assert!(shape.asks_the_index(&refused));
        assert_eq!(
            standing_duplicate_answer(refused.clone(), "subject", shape, true),
            Ok(ArcOutcome::AcceptedPending("subject".into()))
        );
        assert_eq!(standing_duplicate_answer(refused.clone(), "subject", shape, false), refused, "not standing");
        for other in [
            DuplicateShape { open_eviction: true, ..shape },
            DuplicateShape { fast_answer: true, ..shape },
            DuplicateShape { duplicate_unconfirmed: false, ..shape },
        ] {
            assert!(!other.asks_the_index(&refused));
            assert_eq!(standing_duplicate_answer(refused.clone(), "subject", other, true), refused);
        }
        for stood in [Ok(ArcOutcome::Rejected("conflict".into())), Ok(ArcOutcome::AcceptedPending("subject".into()))] {
            assert!(!shape.asks_the_index(&stood));
            assert_eq!(standing_duplicate_answer(stood.clone(), "subject", shape, true), stood);
        }
        let route = include_str!("routes.rs");
        let arm = &route[route.find("let duplicate_echo = arcade.duplicate_echo();").unwrap()
            ..route.find("corroborate_ms = arcade.corroborate_ms();").unwrap()];
        assert!(arm.contains("if shape.asks_the_index(&arcade_outcome) {"));
        assert!(arm.contains("crate::broadcaster::standing_duplicate_answer(arcade_outcome, &subject_txid, shape, standing)"));
        assert!(!arm.contains("ArcOutcome::AcceptedPending("), "the route builds no answer of its own");
    }

    #[test]
    fn ns2_m2_reached_echo_decision() {
        assert_eq!(reached_submit_echo(false), GateStep::Accepted);
        assert_eq!(reached_submit_echo(true), GateStep::SyncAccepted);
        assert!(matches!(
            ladder_step(reached_submit_echo(true), "subject"),
            Ladder::Return(ArcOutcome::AcceptedPending(_))
        ));
    }

    #[tokio::test]
    async fn ns2_612_stored_seen_decision_admits_pending_without_corroborating() {
        for legs in [1, 2] {
            let out = broadcast_efs_gated_with(
                legs,
                "subject",
                |_| async { Ok(reached_submit_echo(true)) },
                |_| async {
                    corroborator_verdict(200, r#"{"txid":"subject","txStatus":"STORED"}"#)
                },
            )
            .await;
            assert_eq!(out.unwrap(), ArcOutcome::AcceptedPending("subject".into()));
        }
    }

    #[tokio::test]
    async fn ns2_612_independent_first_and_echo_decisions_both_admit_pending() {
        let first = broadcast_efs_gated_with(
            2,
            "subject",
            |_| async { Ok(GateStep::SyncAccepted) },
            |_| async { panic!("first submit must not corroborate") },
        );
        let second = broadcast_efs_gated_with(
            2,
            "subject",
            |_| async { Ok(reached_submit_echo(true)) },
            |_| async { corroborator_verdict(200, r#"{"txid":"subject","txStatus":"STORED"}"#) },
        );
        let (a, b) = tokio::join!(first, second);
        assert_eq!(a.unwrap(), ArcOutcome::AcceptedPending("subject".into()));
        assert_eq!(b.unwrap(), ArcOutcome::AcceptedPending("subject".into()));
    }

    #[test]
    fn the_fast_answer_is_off_by_default_and_sits_after_the_echo_verdict_before_the_poll() {
        assert!(
            !ArcadeBroadcaster::new("").fast_answer,
            "off unless the route turns it on"
        );
        assert!(
            ArcadeBroadcaster::new("")
                .with_fast_answer(true)
                .fast_answer
        );
        // Source pin: inside `submit_once_and_gate` the fast return lives in
        // the echo's PENDING arm — after the Reached/Fatal/Orphan arms (a
        // fatal or orphan or already-SEEN echo still decides) and before the
        // poll, which the fast answer never reaches.
        let src = include_str!("broadcaster.rs");
        let f = &src[src.find("async fn submit_once_and_gate(").unwrap()..];
        let f = &f[..f.find("async fn submit_ef(").unwrap()];
        let reached = f
            .find("GateVerdict::Reached =>")
            .expect("the SEEN echo arm");
        let fatal = f.find("GateVerdict::Fatal =>").expect("the fatal echo arm");
        let arm = &f[reached..fatal];
        assert!(arm.contains("reached_submit_echo(self.fast_answer)"));
        assert!(!arm.contains("GateStep::Accepted"));
        let orphan = f
            .find("GateVerdict::Orphan =>")
            .expect("the orphan echo arm");
        let fast = f.find("if self.fast_answer").expect("the fast return");
        let sync = f
            .find("GateStep::SyncAccepted")
            .expect("returns SyncAccepted");
        let poll = f.find("self.poll_for_status(").expect("the poll");
        assert!(
            reached < fast && fatal < fast && orphan < fast && fast < sync && sync < poll,
            "reached@{reached} fatal@{fatal} orphan@{orphan} fast@{fast} sync@{sync} poll@{poll}"
        );
    }

    // ── #267: SEEN_IN_ORPHAN_MEMPOOL short-circuits to the ancestry rungs ───

    #[test]
    fn orphan_status_classifies_orphan_never_reached_fatal_or_pending() {
        // Before #267 SEEN_IN_ORPHAN_MEMPOOL ranked 0 → Pending → 20s
        // timeout → 502, when the answer ("missing parents") was already in
        // hand. It must classify Orphan — and NEVER Reached, even though the
        // status text contains "SEEN" (the orphan check runs first).
        assert_eq!(
            classify_arcade_status("SEEN_IN_ORPHAN_MEMPOOL"),
            GateVerdict::Orphan
        );
        // The rank stays 0: an orphan view can never satisfy the SEEN gate
        // through the rank comparison either (belt and braces).
        assert_eq!(arcade_status_rank("SEEN_IN_ORPHAN_MEMPOOL"), 0);
        // Healthy and fatal classifications are untouched.
        assert_eq!(
            classify_arcade_status("SEEN_ON_NETWORK"),
            GateVerdict::Reached
        );
        assert_eq!(classify_arcade_status("REJECTED"), GateVerdict::Fatal);
        assert_eq!(classify_arcade_status("RECEIVED"), GateVerdict::Pending);
    }

    #[test]
    fn ladder_routes_orphan_to_the_ancestry_rungs_never_terminal() {
        // An orphan view alone may neither admit nor definitively reject —
        // it routes to the ancestry rungs (full-batch resubmit + the
        // ancestry-primed exhaustion corroboration).
        assert_eq!(
            ladder_step(
                GateStep::Orphan("Arcade SEEN_IN_ORPHAN_MEMPOOL ab".into()),
                "ab"
            ),
            Ladder::Ancestry
        );
    }

    #[test]
    fn arcreg_full_batch_two_ancestors_use_their_own_tokens() {
        use crate::routes::{classify_arc_callback_auth, ArcCallbackAuth};
        let efs = vec![
            EfTx {
                txid: "a".repeat(64),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![3],
            },
            EfTx {
                txid: "b".repeat(64),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![1],
            },
            EfTx {
                txid: "c".repeat(64),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![2],
            },
        ];
        let subject = &efs[0].txid;
        let legs: Vec<_> = full_batch_legs(&efs, subject).collect();
        assert_eq!(
            legs.iter().map(|e| e.ef.as_slice()).collect::<Vec<_>>(),
            vec![&[1][..], &[2][..], &[3][..]],
            "ancestors first, subject last"
        );
        for leg in legs {
            let auth = format!("Bearer {}", leg.txid);
            assert_eq!(
                classify_arc_callback_auth(Some(&auth), None, &leg.txid),
                ArcCallbackAuth::Authorized,
                "each ancestor's own bearer is accepted"
            );
            if leg.txid != *subject {
                assert_eq!(
                    classify_arc_callback_auth(Some(&format!("Bearer {subject}")), None, &leg.txid),
                    ArcCallbackAuth::BadToken,
                    "the old batch token is refused"
                );
            }
        }
    }

    #[test]
    fn arcade_fatal_reason_folds_in_extra_info_when_present() {
        // #209: the captured extraInfo is threaded into the reason text.
        assert_eq!(
            arcade_fatal_reason("ab", "REJECTED", ""),
            "Arcade REJECTED ab"
        );
        assert_eq!(
            arcade_fatal_reason("ab", "REJECTED", "PROCESSING (4): failed to validate"),
            "Arcade REJECTED ab (PROCESSING (4): failed to validate)"
        );
    }

    #[test]
    fn verdict_accepts_2xx_ok_status() {
        let body = r#"{"txid":"ab","txStatus":"SEEN_ON_NETWORK","extraInfo":""}"#;
        assert_eq!(
            arc_verdict(200, body).unwrap(),
            ArcOutcome::Accepted("ab".into())
        );
    }

    #[test]
    fn verdict_rejects_200_with_error_status() {
        for s in ["REJECTED", "DOUBLE_SPEND_ATTEMPTED", "INVALID", "MALFORMED"] {
            let body = format!(r#"{{"txid":"ab","txStatus":"{s}","extraInfo":""}}"#);
            assert!(
                matches!(arc_verdict(200, &body).unwrap(), ArcOutcome::Rejected(_)),
                "{s} must classify as Rejected"
            );
        }
    }

    #[test]
    fn verdict_rejects_orphan_extra_info() {
        let body = r#"{"txid":"ab","txStatus":"SEEN_ON_NETWORK","extraInfo":"tx is an ORPHAN"}"#;
        assert!(matches!(
            arc_verdict(200, body).unwrap(),
            ArcOutcome::Rejected(_)
        ));
    }

    #[test]
    fn verdict_4xx_verdict_class_is_a_definitive_rejection_never_fallback() {
        // The 460–479 class: a REAL per-tx verdict — the gate must refuse,
        // not shop for a second opinion.
        let v = arc_verdict(465, r#"{"detail":"fee too low"}"#).unwrap();
        assert!(matches!(v, ArcOutcome::Rejected(_)));
        assert!(matches!(
            arc_verdict(460, "bad").unwrap(),
            ArcOutcome::Rejected(_)
        ));
        assert!(matches!(
            arc_verdict(473, "policy").unwrap(),
            ArcOutcome::Rejected(_)
        ));
    }

    #[test]
    fn verdict_auth_and_routing_failures_are_transport_never_a_rejection() {
        // Adversarial review 2026-07-17 finding 1 (HIGH): a rotated TAAL key
        // (401/403) or a gateway misroute (404/405) must NEVER read as "the
        // network rejected the tx" — that verdict blocks admission with no
        // fallback. Transport ⇒ the GP fallback + the client's direct path run.
        for status in [400u16, 401, 403, 404, 405, 410] {
            assert!(
                arc_verdict(status, "auth/misroute").is_err(),
                "HTTP {status} must classify as transport trouble"
            );
        }
    }

    #[test]
    fn verdict_already_known_is_a_receipt_in_any_dress() {
        // A redundant re-broadcast of a tx the network already has is neither
        // a refusal nor, in free text, an accept (incl. the literal 257 node
        // code).
        assert!(matches!(
            arc_verdict(422, "txn-already-known (code 257)").unwrap(),
            ArcOutcome::AcceptedPending(_)
        ));
        assert!(matches!(
            arc_verdict(465, "already in block chain").unwrap(),
            ArcOutcome::AcceptedPending(_)
        ));
        let dressed =
            r#"{"txid":"ab","txStatus":"REJECTED","extraInfo":"transaction already mined"}"#;
        assert!(matches!(
            arc_verdict(200, dressed).unwrap(),
            ArcOutcome::AcceptedPending(_)
        ));
        // NEGATED forms are failures, not already-known.
        assert!(arc_verdict(500, "unknown transaction").is_err());
    }

    // ── bsv-low #212: a rejection body echoing the txid is NOT already-known ──

    /// REAL txids from bsv-low's `docs/DECISION-LOG-spite-relay-2026-07.md`
    /// that happen to contain the digits "257" — the collisions that made the
    /// old substring test a ~1-in-26 lottery on every rejected money broadcast.
    const REAL_LEDGER_TXIDS_CONTAINING_257: &[&str] = &[
        "2c50a257da80421f8a31c98bedc728b19e437edff0e2e84b74278f4b20d82256",
        "66cf740bef1e10b549e652cf049ee0257fe2830c733c3aa09d554df73ed6ecab",
        "03925754b46492ca4e9d9072e399d73f0c66479d314ef83a3a5723a3424047b0",
    ];

    #[test]
    fn already_known_never_fires_on_a_real_txid_that_contains_257() {
        for txid in REAL_LEDGER_TXIDS_CONTAINING_257 {
            assert_eq!(txid.len(), 64);
            assert!(txid.contains("257"), "{txid} must exercise the hazard");
            assert!(!already_known(txid), "bare txid {txid}");
            // The REAL producer shapes this function is fed:
            // `broadcaster.rs` Arcade fatal reason …
            for status in ["REJECTED", "DOUBLE_SPEND_ATTEMPTED"] {
                assert!(!already_known(&format!("Arcade {status} {txid}")), "{txid}");
            }
            // … and `routes.rs::json_error("network rejected: {reason}", 422)`,
            // the body the bsv-low client reads back as `gated.detail`.
            let body = format!(
                r#"{{"status":"error","message":"network rejected: Arcade REJECTED {txid}"}}"#
            );
            assert!(!already_known(&body), "{body}");
        }
    }

    #[test]
    fn verdict_460_class_body_echoing_a_257_txid_stays_rejected() {
        // The load-bearing one: ARC's own 461/465 bodies ECHO the txid, and
        // `arc_verdict` runs `already_known(body)` BEFORE the 460–479 verdict
        // class. A false positive there reads a definitive refusal as a
        // receipt.
        for txid in REAL_LEDGER_TXIDS_CONTAINING_257 {
            for status in [460u16, 461, 465, 473] {
                let body = format!(
                    r#"{{"detail":"Transaction is not valid","status":{status},"title":"Unlocking scripts not valid","txid":"{txid}"}}"#
                );
                match arc_verdict(status, &body).unwrap() {
                    ArcOutcome::Rejected(_) => {}
                    other => panic!("HTTP {status} {txid} must stay Rejected, got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn verdict_2xx_error_dress_with_a_257_txid_stays_rejected() {
        for txid in REAL_LEDGER_TXIDS_CONTAINING_257 {
            let body = format!(
                r#"{{"txid":"{txid}","txStatus":"REJECTED","extraInfo":"fee too low for {txid}"}}"#
            );
            match arc_verdict(200, &body).unwrap() {
                ArcOutcome::Rejected(_) => {}
                other => panic!("{txid} must stay Rejected, got {other:?}"),
            }
        }
    }

    #[test]
    fn already_known_property_no_random_txid_ever_matches() {
        // Deterministic LCG (Numerical Recipes), HIGH bits only — an LCG mod
        // 2^32 has near-degenerate low bits, and `% 16` yields a vacuous corpus
        // with ZERO "257" collisions. Seeded, never random: a property cell
        // that can flake is a bug.
        let mut s: u32 = 0x0212_c0de;
        let mut next = || {
            s = s.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            s
        };
        let hex = b"0123456789abcdef";
        let mut collisions = 0usize;
        for _ in 0..2000 {
            let txid: String = (0..64)
                .map(|_| hex[(next() >> 28) as usize] as char)
                .collect();
            if txid.contains("257") {
                collisions += 1;
            }
            let body = format!(
                r#"{{"status":"error","message":"network rejected: Arcade REJECTED {txid}"}}"#
            );
            assert!(!already_known(&body), "{txid}");
            assert!(
                matches!(
                    arc_verdict(
                        461,
                        &format!(r#"{{"detail":"invalid","status":461,"txid":"{txid}"}}"#)
                    )
                    .unwrap(),
                    ArcOutcome::Rejected(_)
                ),
                "{txid}"
            );
        }
        // Guard the guard: the corpus must actually exercise the hazard.
        assert!(
            collisions > 5,
            "vacuous corpus: only {collisions} '257' hits"
        );
    }

    #[test]
    fn already_known_true_positives_survive_the_hardening() {
        // The fix must NOT disable the feature — a redundant re-broadcast is
        // genuinely success.
        for s in [
            "txn-already-known (code 257)",
            "257: txn-already-known",
            // The bare node code, with no alpha needle to carry it — this is
            // what `contains_word("257")` alone must still catch.
            "node returned 257",
            "reject code 257.",
            "already in block chain",
            "transaction already mined",
            "ARC_ALREADY_KNOWN",
            "already_known",
            "SEEN_ON_NETWORK",
            // With the txid alongside it — the words survive the hex strip.
            r#"{"txid":"2c50a257da80421f8a31c98bedc728b19e437edff0e2e84b74278f4b20d82256","txStatus":"REJECTED","extraInfo":"transaction already mined"}"#,
        ] {
            assert!(already_known(s), "true positive lost: {s}");
        }
        // …and the 2xx already-known dress still classifies as a receipt.
        let dressed = r#"{"txid":"2c50a257da80421f8a31c98bedc728b19e437edff0e2e84b74278f4b20d82256","txStatus":"REJECTED","extraInfo":"txn-already-known (code 257)"}"#;
        assert!(matches!(
            arc_verdict(200, dressed).unwrap(),
            ArcOutcome::AcceptedPending(_)
        ));
    }

    // ── #212 RESIDUAL: `257` as a NUMBER in prose vs `257` as a STATUS CODE ──
    //
    // The hex strip closed the txid channel, but a bare `\b257\b` still fired
    // on any standalone decimal 257 — and a rejection body quoting a fee floor,
    // a script op index or an nLockTime height is entirely plausible. Same
    // class: a false positive turns a definitive rejection into a receipt
    // (`AcceptedPending`), which is no refusal and no accept.
    //
    // THIS CORPUS IS SHARED, verbatim, with the client mirror
    // (`bsv-low` `app/src/lib/broadcast.alreadyKnown.test.ts`, `CODE_257_TRUE`
    // / `CODE_257_PROSE_FALSE`). The two implementations must agree on every
    // entry — that equivalence is the whole point of the shared list.

    /// bsv-low #652: bodies that NAME a seen word but say the network does NOT hold the tx (an orphan view, a "not
    /// seen yet"): never already-known, in any dress. Shared with the client mirror as `ALREADY_KNOWN_NOT_HELD_FALSE`.
    const ALREADY_KNOWN_NOT_HELD_FALSE: &[&str] = &[
        "SEEN_IN_ORPHAN_MEMPOOL",
        "not seen yet",
        "transaction not seen yet by the network",
        r#"{"txStatus":"SEEN_IN_ORPHAN_MEMPOOL","extraInfo":"orphan: missing parent"}"#,
        "Orphan transaction: parents not seen",
    ];

    const CODE_257_TRUE: &[&str] = &[
        "txn-already-known",
        "257: txn-already-known",
        "arc error 257",
        "code 257",
        "(code 257)",
        "257", // bare — the whole field
        r#"{"txStatus":"REJECTED","extraInfo":"257"}"#,
        "already in block chain",
        "transaction already mined",
        "ARC_ALREADY_KNOWN",
        "already_known",
        "SEEN_ON_NETWORK",
        "node returned 257",
        "reject code 257.",
        "error: 257",
        r#""code": 257"#,
    ];

    /// Plausible REJECTION prose that quotes 257 as an ordinary number. Every
    /// one of these returned TRUE under the old `contains_word("257")`.
    const CODE_257_PROSE_FALSE: &[&str] = &[
        "minimum expected fee is 257 sat, got 200",
        "script evaluated false at op 257",
        "nLockTime 257 not satisfied",
        // Why `reject`/`rejected` are NOT code markers: `routes.rs` wraps every
        // refusal as `network rejected: {reason}` and `arc_verdict`'s 2xx
        // reason is `REJECTED {extraInfo}`, so an extraInfo merely BEGINNING
        // with a number would otherwise sit right after the word "rejected".
        "257 sat minimum fee required",
        // Longer numbers merely containing 257 are not the code either.
        "expected 2570 sat",
        "nLockTime 1257 not satisfied",
        "block height 257000 reached",
        "fee rate 0.257 sat/byte",
        // The marker must be a WHOLE word with 1–4 non-word chars of
        // separation: `codes` is not `code`, `code257` has no separator, and
        // >4 chars of separation falls off the quantifier. All three land on
        // the RECOVERABLE side (a retry) — the direction this rule is biased
        // toward.
        "codes 257",
        "code257",
        "error:    257",
    ];

    /// ARC's RFC7807-ish non-2xx error body (461 unlock-invalid / 465 fee
    /// floor) — the real producer shape, `txid` field and all.
    fn arc_error_body(status: u16, title: &str, extra_info: &str, txid: &str) -> String {
        format!(
            r#"{{"detail":"Transaction is not valid","status":{status},"title":"{title}","txid":"{txid}","extraInfo":"{extra_info}"}}"#
        )
    }

    /// `routes.rs::json_error(&format!("network rejected: {reason}"), 422)`.
    fn overlay_422(reason: &str) -> String {
        format!(r#"{{"status":"error","message":"network rejected: {reason}"}}"#)
    }

    /// bsv-low #652: the non-2xx arm (ARC's 460-class answer) read `SEEN_IN_ORPHAN_MEMPOOL` and `not seen yet` as
    /// already-known (then an accept; a receipt today). Bare, in ARC's non-2xx body echoing a txid, and in the overlay's 422 wrapper:
    /// never already-known, and each verdict a refusal or an error, never an accept and never a receipt.
    #[test]
    fn i652_an_orphan_or_not_seen_body_is_never_already_known() {
        let txid = REAL_LEDGER_TXIDS_CONTAINING_257[0];
        let refused_or_error =
            |v: &Result<ArcOutcome, String>| matches!(v, Ok(ArcOutcome::Rejected(_)) | Err(_));
        for body in ALREADY_KNOWN_NOT_HELD_FALSE {
            assert!(!already_known(body), "bare: {body}");
            let dressed = [
                arc_error_body(460, "Transaction is not valid", body, txid),
                arc_error_body(465, "Fee too low", body, txid),
                overlay_422(body),
            ];
            for d in dressed {
                assert!(!already_known(&d), "dressed: {d}");
                for status in [460u16, 465, 473, 500] {
                    assert!(
                        refused_or_error(&arc_verdict(status, &d)),
                        "arc_verdict({status}) took {d} for an accept or a receipt"
                    );
                    assert!(
                        refused_or_error(&corroborator_verdict(status, &d)),
                        "corroborator_verdict({status}) took {d} for an accept or a receipt"
                    );
                }
            }
        }
        // the true dresses, `SEEN_ON_NETWORK` among them, still read already-known
        for s in CODE_257_TRUE {
            assert!(already_known(s), "code dress lost: {s}");
        }
    }

    #[test]
    fn code_257_true_dresses_still_read_as_already_known() {
        for s in CODE_257_TRUE {
            assert!(already_known(s), "code dress lost: {s}");
        }
    }

    #[test]
    fn code_257_as_prose_is_never_already_known() {
        let txid = REAL_LEDGER_TXIDS_CONTAINING_257[0];
        for prose in CODE_257_PROSE_FALSE {
            // 1. bare — what `arc_verdict` passes on the 2xx-error path.
            assert!(!already_known(prose), "bare: {prose}");
            // 2. ARC's own non-2xx error body, echoing the txid, and
            // 3. the overlay 422 wrapper the client reads as `gated.detail`.
            for body in [
                arc_error_body(461, "Unlocking scripts not valid", prose, txid),
                arc_error_body(465, "Fee too low", prose, txid),
            ] {
                assert!(!already_known(&body), "arc body: {body}");
                let wrapped = overlay_422(&format!("ARC HTTP 465: {body}"));
                assert!(!already_known(&wrapped), "wrapped: {wrapped}");
                // …and the verdict itself must stay a definitive rejection.
                match arc_verdict(465, &body).unwrap() {
                    ArcOutcome::Rejected(_) => {}
                    other => panic!("{body} must stay Rejected, got {other:?}"),
                }
            }
            // 4. the 2xx-error dress: `{txStatus} {extraInfo}`.
            let two_xx =
                format!(r#"{{"txid":"{txid}","txStatus":"REJECTED","extraInfo":"{prose}"}}"#);
            match arc_verdict(200, &two_xx).unwrap() {
                ArcOutcome::Rejected(_) => {}
                other => panic!("2xx {prose} must stay Rejected, got {other:?}"),
            }
            assert!(
                !already_known(&overlay_422(&format!("REJECTED {prose}"))),
                "overlay 2xx reason: {prose}"
            );
        }
    }

    #[test]
    fn code_257_genuine_verdict_survives_every_wrapper() {
        let known = "txn-already-known (code 257)";
        let txid = REAL_LEDGER_TXIDS_CONTAINING_257[1];
        let body = arc_error_body(465, "Fee too low", known, txid);
        assert!(already_known(&body));
        assert!(already_known(&overlay_422(&format!(
            "ARC HTTP 465: {body}"
        ))));
        assert!(already_known(&overlay_422(&format!("REJECTED {known}"))));
        match arc_verdict(465, &body).unwrap() {
            ArcOutcome::AcceptedPending(_) => {}
            other => panic!("genuine already-known must be a receipt, got {other:?}"),
        }
    }

    #[test]
    fn mined_is_word_bounded_closing_the_ts_rust_divergence() {
        // Rust matched `mined` UNBOUNDED while the client matched `\bmined\b`,
        // so these disagreed. Unbounded is ALSO a false positive in the
        // money-visible direction: a non-2xx body containing
        // `MINED_IN_STALE_BLOCK` returned `Accepted` instead of the transient
        // `Err` finding 6 requires, and any body saying `undetermined` /
        // `examined` was accepted outright.
        for s in [
            "MINED_IN_STALE_BLOCK",
            "status undetermined",
            "script examined and rejected",
            r#"{"txStatus":"MINED_IN_STALE_BLOCK","extraInfo":""}"#,
        ] {
            assert!(!already_known(s), "substring 'mined' read as known: {s}");
        }
        for s in [
            "MINED",
            "transaction already mined",
            "tx was mined in block",
        ] {
            assert!(already_known(s), "real mined dress lost: {s}");
        }
        // The classification consequence: a non-2xx stale-block body is
        // TRANSPORT trouble, never an acceptance.
        assert!(arc_verdict(503, "MINED_IN_STALE_BLOCK, retry").is_err());
    }

    #[test]
    fn already_known_negation_still_holds_with_a_txid_present() {
        for s in [
            "unknown transaction",
            "UNKNOWN",
            "tx unseen by the network",
            "unknown transaction 66cf740bef1e10b549e652cf049ee0257fe2830c733c3aa09d554df73ed6ecab",
            r#"{"status":"error","message":"network rejected: ARC HTTP 404: unknown tx 03925754b46492ca4e9d9072e399d73f0c66479d314ef83a3a5723a3424047b0"}"#,
        ] {
            assert!(!already_known(s), "negated form read as known: {s}");
        }
    }

    #[test]
    fn verdict_mined_in_stale_block_is_transient_not_definitive() {
        // Finding 6: a reorged tx normally re-mines — transport, never a
        // definitive refusal that would wedge a valid settle.
        let body = r#"{"txid":"ab","txStatus":"MINED_IN_STALE_BLOCK","extraInfo":""}"#;
        assert!(arc_verdict(200, body).is_err());
    }

    #[test]
    fn verdict_5xx_and_429_are_transport_trouble() {
        assert!(arc_verdict(502, "bad gateway").is_err());
        assert!(arc_verdict(429, "slow down").is_err());
    }

    #[test]
    fn verdict_unparseable_2xx_body_is_transport_trouble() {
        assert!(arc_verdict(200, "<html>gateway junk</html>").is_err());
    }

    // ── Arcade V2 broadcaster ────────────────────────────────────────────────

    #[test]
    fn arcade_status_rank_is_monotonic() {
        let ladder = [
            "RECEIVED",
            "STORED",
            "ANNOUNCED_TO_NETWORK",
            "REQUESTED_BY_NETWORK",
            "SENT_TO_NETWORK",
            "ACCEPTED_BY_NETWORK",
            "SEEN_ON_NETWORK",
            "SEEN_MULTIPLE_NODES",
            "MINED",
            "IMMUTABLE",
        ];
        for pair in ladder.windows(2) {
            assert!(
                arcade_status_rank(pair[0]) < arcade_status_rank(pair[1]),
                "{} should rank below {}",
                pair[0],
                pair[1]
            );
        }
        assert_eq!(arcade_status_rank("WAT"), 0, "unknown ranks lowest");
    }

    #[test]
    fn arcade_classify_gates_on_seen_and_above() {
        assert_eq!(
            classify_arcade_status("ACCEPTED_BY_NETWORK"),
            GateVerdict::Pending
        );
        assert_eq!(
            classify_arcade_status("SEEN_ON_NETWORK"),
            GateVerdict::Reached
        );
        assert_eq!(classify_arcade_status("MINED"), GateVerdict::Reached);
    }

    #[test]
    fn arcade_classify_rejects_and_double_spend_are_fatal() {
        assert_eq!(classify_arcade_status("REJECTED"), GateVerdict::Fatal);
        assert_eq!(
            classify_arcade_status("DOUBLE_SPEND_ATTEMPTED"),
            GateVerdict::Fatal
        );
    }

    #[test]
    fn arcade_new_normalizes_url_and_defaults_when_empty() {
        assert_eq!(
            ArcadeBroadcaster::new("https://host.example/").tx_endpoint(),
            "https://host.example/tx"
        );
        assert_eq!(
            ArcadeBroadcaster::new("").tx_endpoint(),
            format!("{ARCADE_DEFAULT_URL}/tx")
        );
        let b = ArcadeBroadcaster::new("https://h.example");
        assert_eq!(
            b.status_endpoint("deadbeef"),
            "https://h.example/tx/deadbeef"
        );
    }

    #[test]
    fn arcade_with_callback_ignores_empty() {
        let b = ArcadeBroadcaster::new("https://h.example").with_callback("");
        assert!(b.callback_url.is_none());
        let b = ArcadeBroadcaster::new("https://h.example")
            .with_callback("https://h.example/arc-ingest");
        assert_eq!(
            b.callback_url.as_deref(),
            Some("https://h.example/arc-ingest")
        );
    }

    #[test]
    fn arcade_submit_response_parses_received_below_gate() {
        let json = r#"{"txid":"abc123","status":202,"txStatus":"RECEIVED"}"#;
        let parsed: ArcadeStatusResponse = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.txid, "abc123");
        assert_eq!(
            classify_arcade_status(&parsed.tx_status),
            GateVerdict::Pending
        );
    }

    /// bsv-low #621 (the W2-WORDS-L5 lens, LOW-2; its mutation O2, TAAL's accept named `GorillaPool`, survived every
    /// test on `df03d2e`): each corroborator's accept is attributed to its OWN name, and `corroborate_tx_hex` names
    /// its answer through this one function at both of its returns.
    #[test]
    fn i621_fold_l2_each_corroborators_accept_is_named_its_own() {
        use crate::ops::SeenSource;
        let acc = || -> Result<ArcOutcome, String> { Ok(ArcOutcome::Accepted("ok".into())) };
        let rej = || -> Result<ArcOutcome, String> { Ok(ArcOutcome::Rejected("no".into())) };
        let err = || -> Result<ArcOutcome, String> { Err("down".into()) };
        assert_eq!(accepting_corroborator(&acc(), None), Some(SeenSource::Taal), "TAAL's short-circuit accept");
        assert_eq!(accepting_corroborator(&acc(), Some(&rej())), Some(SeenSource::Taal));
        assert_eq!(accepting_corroborator(&rej(), Some(&acc())), Some(SeenSource::GorillaPool));
        assert_eq!(accepting_corroborator(&err(), Some(&acc())), Some(SeenSource::GorillaPool));
        assert_eq!(accepting_corroborator(&rej(), Some(&rej())), None);
        assert_eq!(accepting_corroborator(&err(), Some(&err())), None);
        assert_eq!(accepting_corroborator(&rej(), None), None);
        assert_eq!(SeenSource::Taal.wire(), "taal");
        assert_eq!(SeenSource::GorillaPool.wire(), "gorillapool");
        // the shipped body names through the function, never a literal source
        let src = include_str!("broadcaster.rs");
        let at = src.find("pub(crate) async fn corroborate_tx_hex(").unwrap();
        let body = &src[at..at + src[at..].find("\n}\n").unwrap()];
        assert_eq!(body.matches("accepting_corroborator(&taal, None)").count(), 1, "the TAAL short-circuit");
        assert_eq!(body.matches("accepting_corroborator(&taal, Some(&gp))").count(), 1, "the GorillaPool return");
        assert!(!body.contains("SeenSource::"), "no literal source in corroborate_tx_hex");
    }

    // ── a broadcaster's free text is a receipt: it names no seen word and latches nothing ──

    /// Every text the belt reads as already-known, and one needle alone.
    fn receipt_texts() -> Vec<String> {
        CODE_257_TRUE
            .iter()
            .map(|s| s.to_string())
            .chain(["already".to_string()])
            .collect()
    }

    /// A non-2xx answer whose free text reads already-known is a receipt whatever its HTTP number, and so is a 2xx
    /// typed refusal whose `extraInfo` does: never an accept, never a refusal, and it names no latch.
    #[test]
    fn free_text_is_a_receipt_and_names_no_latch() {
        let receipt =
            |v: &Result<ArcOutcome, String>| matches!(v, Ok(ArcOutcome::AcceptedPending(_)));
        for text in receipt_texts() {
            let refused =
                serde_json::json!({"txid": "ab", "txStatus": "REJECTED", "extraInfo": text})
                    .to_string();
            let titled = serde_json::json!({"status": 465, "title": "Not valid", "txid": "ab", "extraInfo": text})
                .to_string();
            let mut answers = vec![(200u16, refused.clone())];
            for status in [400u16, 409, 422, 460, 465, 479, 500, 503] {
                answers.push((status, text.clone()));
                answers.push((status, titled.clone()));
                answers.push((status, refused.clone()));
            }
            // a JSON fragment is a body of its own; quoted inside another it is not a text the belt reads
            if text.contains('"') {
                answers.retain(|(_, body)| *body == text);
            }
            for (status, body) in answers {
                let v = corroborator_verdict(status, &body);
                assert!(receipt(&v), "HTTP {status} {body}: {v:?}");
                assert_eq!(
                    accepting_corroborator(&v, None),
                    None,
                    "HTTP {status} {body}"
                );
                assert_eq!(
                    accepting_corroborator(&Err("down".into()), Some(&v)),
                    None,
                    "HTTP {status} {body}"
                );
                let a = arc_verdict(status, &body);
                assert!(receipt(&a), "arc_verdict HTTP {status} {body}: {a:?}");
            }
        }
    }

    /// The latch is named only by a typed status word at SEEN_ON_NETWORK or above in a 2xx answer, whatever the text
    /// beside it; and the route's two broadcaster latches take the name from nowhere else.
    #[test]
    fn only_a_typed_word_at_seen_or_above_names_the_latch() {
        use crate::ops::SeenSource;
        for text in ["", "txn-already-known (code 257)"] {
            for (word, seen) in [
                ("SEEN_ON_NETWORK", true),
                ("SEEN_MULTIPLE_NODES", true),
                ("MINED", true),
                ("IMMUTABLE", true),
                ("RECEIVED", false),
                ("STORED", false),
                ("SENT_TO_NETWORK", false),
                ("ACCEPTED_BY_NETWORK", false),
                ("REJECTED", false),
                ("DOUBLE_SPEND_ATTEMPTED", false),
                ("A_WORD_NOBODY_DEFINES", false),
                ("", false),
            ] {
                let body = serde_json::json!({"txid": "ab", "txStatus": word, "extraInfo": text})
                    .to_string();
                let v = corroborator_verdict(200, &body);
                assert_eq!(
                    accepting_corroborator(&v, None),
                    seen.then_some(SeenSource::Taal),
                    "{body}: {v:?}"
                );
                assert_eq!(
                    accepting_corroborator(&corroborator_verdict(422, &body), None),
                    None,
                    "422 {body}"
                );
            }
        }
        // the dual push latches on the accept and its name together; the accepted arm on the request's witness
        let route: String = include_str!("routes.rs").split_whitespace().collect();
        assert!(route.contains(
            "(Ok(crate::broadcaster::ArcOutcome::Accepted(_)),Some(by))=>{crate::ops::latch_network_seen(&dual_db,&dual_txid,by,None)"
        ));
        assert!(route.contains(
            "ifarcade.admission_is_witnessed(){match(env.d1(\"OVERLAY_DB\"),arcade.witnessed_by()){"
        ));
    }

    /// Where Arcade refused, where Arcade never spoke (the mined claim), or where the other host refused by its typed
    /// word, a receipt decides nothing: the retryable answer, whose words no reader of text takes for a success.
    #[tokio::test]
    async fn a_receipt_never_overrides_a_refusal_and_never_refuses() {
        let receipt = || corroborator_verdict(422, "already");
        let refused = || corroborator_verdict(461, "unlock invalid");
        let mut answers = vec![
            ("exhausted", corroborated_exhaustion(receipt(), "subject")),
            (
                "mined claim",
                corroborated_mined_claim(receipt(), "subject"),
            ),
            ("receipt, refused", fold_refuse_bar(receipt(), refused())),
            ("refused, receipt", fold_refuse_bar(refused(), receipt())),
        ];
        for legs in [0usize, 1, 2] {
            let out = broadcast_efs_gated_with(
                legs,
                "subject",
                |_| async { Ok(GateStep::AsyncRejected("Arcade REJECTED".into())) },
                |_| async { corroborator_verdict(422, "already") },
            )
            .await;
            answers.push(("ladder", out));
        }
        for (road, answer) in answers {
            let e = answer.expect_err(road);
            assert!(!already_known(&e), "{road}: {e}");
        }
        // a receipt beside no answer stays a receipt; a typed accept beside it is the accept
        for other in [receipt(), Err("down".into())] {
            assert!(matches!(
                fold_refuse_bar(receipt(), other.clone()),
                Ok(ArcOutcome::AcceptedPending(_))
            ));
            assert!(matches!(
                fold_refuse_bar(other, receipt()),
                Ok(ArcOutcome::AcceptedPending(_))
            ));
        }
        assert!(matches!(
            fold_refuse_bar(receipt(), corroborator_verdict(200, CORR_SEEN_BODY)),
            Ok(ArcOutcome::Accepted(_))
        ));
        // a receipt from the first host asks the second: no arm of the shipped two-host read panics on it
        let src = include_str!("broadcaster.rs");
        let at = src.find("pub(crate) async fn corroborate_tx_hex(").unwrap();
        let body = &src[at..at + src[at..].find("\n}\n").unwrap()];
        assert_eq!(
            body.matches("unreachable!").count(),
            1,
            "the accept short-circuit's alone"
        );
    }

    /// Each of the three retryable answers a receipt decides counts in the receipt class and in no other, whatever
    /// fold it comes through, and its log names the arm; its words are pinned whole. An answer no receipt decided
    /// keeps its own class and names no arm.
    #[tokio::test]
    async fn the_three_receipt_arms_count_in_their_own_class() {
        use crate::submit_counters::Reason;
        const ALONE: &str = "a broadcaster answered for subject in free text but the corroborating broadcaster could not confirm it by a typed status word — not admitting, not refusing (retryable)";
        const BESIDE: &str = "one-provider rejection is not definitive (one host rejected: ARC HTTP 461: unlock invalid; the other answered in free text)";
        let receipt = || corroborator_answer(422, "already", "subject");
        let refused = || corroborator_answer(461, "unlock invalid", "subject");
        let queued = || {
            corroborator_answer(
                200,
                r#"{"txid":"subject","txStatus":"RECEIVED"}"#,
                "subject",
            )
        };
        // the shipped ladder over one corroborating answer; Arcade refused, or its tracker holds the subject
        let ladder = |legs: usize, arcade_holds: bool, answer: Result<ArcOutcome, String>| async move {
            broadcast_efs_gated_with(
                legs,
                "subject",
                |_| async move {
                    Ok(if arcade_holds {
                        reached_submit_echo(false)
                    } else {
                        GateStep::AsyncRejected("Arcade REJECTED".into())
                    })
                },
                |_| {
                    let answer = answer.clone();
                    async move { answer }
                },
            )
            .await
        };
        const MINED: &str = "on a mined claim";
        const REFUSED: &str = "after Arcade's refusal";
        const HOST: &str = "beside the other host's typed refusal";
        let mut seen = Vec::new();
        for (legs, arm) in [(0usize, MINED), (1, REFUSED), (2, REFUSED)] {
            let e = ladder(legs, false, receipt()).await.unwrap_err();
            assert_eq!(e, ALONE);
            seen.push((e, legs, arm));
        }
        for beside in [
            fold_refuse_bar(receipt(), refused()),
            fold_refuse_bar(refused(), receipt()),
        ] {
            assert_eq!(beside, Err(BESIDE.to_string()));
            // through the mined claim, the exhaustion and the accept claim
            for (legs, holds) in [(0usize, false), (1, false), (2, false), (2, true)] {
                let e = ladder(legs, holds, beside.clone()).await.unwrap_err();
                assert!(e.ends_with(BESIDE), "{e}");
                seen.push((e, legs, HOST));
            }
            let e = corroborated_unseen(beside.clone(), 2, "subject").unwrap_err();
            seen.push((e, 2, HOST));
        }
        for (e, legs, arm) in seen {
            assert_eq!(Reason::broadcast(&e), Reason::CorroboratorReceipt, "{e}");
            assert_eq!(receipt_arm(&e, legs), Some(arm), "{e}");
            assert_eq!(
                receipt_answer_line("subject", &e, legs),
                Some(format!("POST /submit(broadcast-gated): subject answered 502 on a second broadcaster's free text ({arm})"))
            );
        }
        // no receipt: the mined claim and the accept claim keep the unconfirmed class, the exhaustion the fault
        for other in [
            queued(),
            fold_refuse_bar(refused(), queued()),
            fold_refuse_bar(queued(), queued()),
            Err("down".into()),
        ] {
            for (legs, holds, class) in [
                (0usize, false, Reason::CorroboratorUnconfirmed),
                (2, true, Reason::CorroboratorUnconfirmed),
                (1, false, Reason::BroadcastFault),
                (2, false, Reason::BroadcastFault),
            ] {
                let e = ladder(legs, holds, other.clone()).await.unwrap_err();
                assert_eq!(Reason::broadcast(&e), class, "{e}");
                assert_eq!(receipt_answer_line("subject", &e, legs), None, "{e}");
            }
        }
        assert!(crate::submit_counters::all_names().contains(
            &"submit_answer_reason_corroborating_broadcaster_answered_in_free_text_total"
                .to_string()
        ));
    }

    /// One gated submit through the shipped steps: the request's ladder over Arcade's `steps` and the second
    /// broadcaster's `answers` (each in order), the not-final hold's end, and the counters as the route feeds them
    /// (`run`: a deferred job's run). What it answers, and the counters it leaves.
    async fn counted_submit(
        run: bool,
        legs: usize,
        steps: Vec<Result<GateStep, String>>,
        answers: Vec<LegWalk>,
        not_final: Option<&str>,
    ) -> (
        Result<ArcOutcome, String>,
        std::collections::BTreeMap<String, u64>,
    ) {
        use crate::submit_counters::{Reason, SubmitCounters};
        let b = ArcadeBroadcaster::new("");
        b.begin_request("subject");
        if let Some(word) = not_final {
            b.not_final_seen.note(word.to_string());
        }
        let steps = std::cell::RefCell::new(steps.into_iter());
        let answers = std::cell::RefCell::new(answers.into_iter());
        let (answer, paused) = broadcast_efs_gated_in_window_with(
            legs,
            "subject",
            LegWindow::in_request(),
            |_, _| {
                let step = steps.borrow_mut().next().expect("a step for each rung");
                async move { step }
            },
            |_| {
                let walk = answers
                    .borrow_mut()
                    .next()
                    .expect("an answer for each corroboration");
                if let LegWalk::Decided(answer) = &walk {
                    b.note_receipt("subject", answer);
                }
                async move { walk }
            },
        )
        .await;
        let (answer, held) = b.not_final_seen.end(answer);
        let counters = SubmitCounters::new();
        counters.ladder_ended(b.receipt_answered(), &answer);
        let status = match &answer {
            _ if paused.is_some() => {
                counters.reason(Reason::Queued);
                202
            }
            Ok(ArcOutcome::Rejected(_)) => 422,
            Ok(_) => {
                counters.admitted();
                200
            }
            Err(_) if held => {
                counters.reason(Reason::TerminalNotFinal);
                502
            }
            Err(e) => {
                counters.reason(Reason::broadcast(e));
                502
            }
        };
        let counters = if run {
            counters.finish_run(status)
        } else {
            counters.finish_answer(status)
        };
        (answer, counters.take_deltas())
    }

    fn arcade_refused() -> Result<GateStep, String> {
        Ok(GateStep::AsyncRejected("Arcade REJECTED".into()))
    }

    /// A second broadcaster's answer about `subject`, as the shipped reading gives it.
    fn second_host(status: u16, body: &str) -> LegWalk {
        LegWalk::Decided(corroborator_answer(status, body, "subject"))
    }

    const ON_RECEIPT: &str = "submit_not_accepted_on_receipt_total";
    const RECEIPT_REASON: &str =
        "submit_answer_reason_corroborating_broadcaster_answered_in_free_text_total";

    /// The not-final hold puts its own words in a receipt's place: the answer counts as judged not-final, and the
    /// receipt behind it is counted once.
    #[tokio::test]
    async fn a_receipt_under_the_not_final_hold_is_counted_once() {
        let (answer, counted) = counted_submit(
            false,
            1,
            vec![arcade_refused(), arcade_refused()],
            vec![second_host(422, "already")],
            Some("TX_LOCK_TIME, retryable"),
        )
        .await;
        assert_eq!(answer, Err("TX_LOCK_TIME, retryable".into()));
        assert_eq!(
            counted.get("submit_answer_reason_terminal_judged_not_final_total"),
            Some(&1)
        );
        assert_eq!(counted.get(RECEIPT_REASON), None);
        assert_eq!(counted.get(ON_RECEIPT), Some(&1), "{counted:?}");
    }

    /// A receipt before the batch rung, and a later step that fails in other words: the answer keeps its own class
    /// and the receipt is counted once. A walk that pauses instead ends the request in a 202 deferral, or the run in
    /// another: neither settled accepted, and each counts its receipt once. So one submission can count more than
    /// once: at its deferral, and at each run that ends short of accepted.
    #[tokio::test]
    async fn a_receipt_before_the_batch_rung_is_counted_once_whatever_fails_later() {
        let refused = || vec![arcade_refused(), arcade_refused()];
        let mut fault = refused();
        fault.push(Err("Arcade submit HTTP 503".into()));
        let asked_again = || vec![arcade_refused(), arcade_refused(), arcade_refused()];
        for (steps, second) in [
            (fault, None),
            (asked_again(), Some(second_host(503, "unavailable"))),
        ] {
            let answers = std::iter::once(second_host(422, "already"))
                .chain(second)
                .collect();
            let (answer, counted) = counted_submit(false, 2, steps, answers, None).await;
            assert!(!is_receipt_answer(&answer.unwrap_err()));
            assert_eq!(
                counted.get("submit_answer_reason_broadcast_fault_total"),
                Some(&1)
            );
            assert_eq!(counted.get(RECEIPT_REASON), None);
            assert_eq!(counted.get(ON_RECEIPT), Some(&1), "{counted:?}");
        }
        for run in [false, true] {
            let answers = vec![second_host(422, "already"), LegWalk::Paused { reached: 32 }];
            let (_, counted) = counted_submit(run, 41, asked_again(), answers, None).await;
            assert_eq!(counted.get(ON_RECEIPT), Some(&1), "run {run}: {counted:?}");
        }
    }

    /// A receipt inside the ancestry walk itself: the shipped walk, each of its calls noted as `corroborate_tx` notes
    /// it. The subject-first receipt is noted at its call, before any ancestor is posted, and is counted once whether
    /// the walk goes on to an inconclusive last ask or pauses. Ancestors' receipts alone are never noted.
    #[tokio::test]
    async fn a_receipt_inside_the_ancestry_walk_is_noted_at_its_call_and_counted_once() {
        use crate::submit_counters::{Reason, SubmitCounters};
        let budget = LegWindow::in_request().budget;
        for (ancestors, pauses) in [(3, false), (budget + 1, true)] {
            for (first, receipt) in [((422, "already"), true), ((503, "unavailable"), false)] {
                for run in [false, true] {
                    let (efs, subject) = chain_batch(ancestors);
                    let (efs, subject) = (&efs, subject.as_str());
                    let b = &ArcadeBroadcaster::new("");
                    b.begin_request(subject);
                    // each call's transaction, and whether the note was set once it was answered
                    let calls = &std::cell::RefCell::new(Vec::<(String, bool)>::new());
                    let (answer, paused) = broadcast_efs_gated_in_window_with(
                        efs.len(),
                        subject,
                        LegWindow::in_request(),
                        |_, _| async { Ok(GateStep::Orphan("no parents".into())) },
                        |kind| async move {
                            assert_eq!(kind, CorroborationKind::WithAncestry);
                            corroborate_batch_with(efs, subject, LegWindow::in_request(), |ef| {
                                let (status, body) = if ef.txid != subject {
                                    (422, "already")
                                } else if calls.borrow().is_empty() {
                                    first
                                } else {
                                    (503, "unavailable")
                                };
                                async move {
                                    let res = corroborator_answer(status, body, &ef.txid);
                                    b.note_receipt(&ef.txid, &res);
                                    calls
                                        .borrow_mut()
                                        .push((ef.txid.clone(), b.receipt_answered()));
                                    res
                                }
                            })
                            .await
                        },
                    )
                    .await;

                    let mut posted = vec![subject.to_string()];
                    posted.extend((0..ancestors.min(budget)).map(|i| format!("p{i}")));
                    if !pauses {
                        posted.push(subject.to_string());
                    }
                    let noted: Vec<_> = posted.into_iter().map(|txid| (txid, receipt)).collect();
                    assert_eq!(*calls.borrow(), noted);
                    assert_eq!(paused, pauses.then_some(budget));
                    assert!(!is_receipt_answer(answer.as_ref().unwrap_err()));

                    let counters = SubmitCounters::new();
                    counters.ladder_ended(b.receipt_answered(), &answer);
                    let status = if pauses {
                        counters.reason(Reason::Queued);
                        202
                    } else {
                        counters.reason(Reason::broadcast(answer.as_ref().unwrap_err()));
                        502
                    };
                    let counted = if run {
                        counters.finish_run(status)
                    } else {
                        counters.finish_answer(status)
                    }
                    .take_deltas();
                    assert_eq!(
                        counted.get(ON_RECEIPT),
                        receipt.then_some(&1),
                        "pauses {pauses}, run {run}: {counted:?}"
                    );
                }
            }
        }
    }

    /// A deferred job's run counts no answer, and the receipt it ended on once; the run and the request both reach
    /// the count in the route.
    #[tokio::test]
    async fn a_deferred_run_that_ends_on_a_receipt_is_counted_once() {
        let beside = fold_refuse_bar(
            corroborator_answer(422, "already", "subject"),
            corroborator_answer(461, "unlock invalid", "subject"),
        );
        for second in [second_host(422, "already"), LegWalk::Decided(beside)] {
            let (answer, counted) = counted_submit(
                true,
                1,
                vec![arcade_refused(), arcade_refused()],
                vec![second],
                None,
            )
            .await;
            assert!(is_receipt_answer(&answer.unwrap_err()));
            assert_eq!(
                counted,
                std::collections::BTreeMap::from([(ON_RECEIPT.to_string(), 1)])
            );
        }

        // the wiring: one call to the second broadcaster in the ladder, its receipt noted; the route's two ends
        let src = include_str!("broadcaster.rs");
        let prod = &src[..src.find("#[cfg(test)]").unwrap()];
        let imp = &prod[prod.find("impl ArcadeBroadcaster {").unwrap()..];
        assert_eq!(imp.matches(" corroborate_tx_hex(").count(), 1);
        assert!(imp.contains("self.note_receipt(txid, &res);"));
        assert_eq!(imp.matches(".corroborate_tx(").count(), 3);
        let route = include_str!("routes.rs");
        let noted = "counters.ladder_ended(arcade.receipt_answered(), &arcade_outcome);";
        assert_eq!(
            route.matches(noted).count(),
            2,
            "the paused walk and the ladder's end"
        );
        let resumed = &route[route.find("pub(crate) async fn submit_resumed(").unwrap()..];
        let resumed = &resumed[..resumed.find("async fn submit_parts(").unwrap()];
        let (counted, flushed) = (
            resumed.find("counters.finish_run(").unwrap(),
            resumed.find("counters.flush(db)").unwrap(),
        );
        assert!(counted < flushed);
        let ops = include_str!("ops.rs");
        let read = &ops[ops.find("async fn read_counters(").unwrap()..];
        let seeded = &read[..read.find("obj[name] = json!(0);").unwrap()];
        assert!(seeded.contains("COUNTER_SUBMIT_NOT_ACCEPTED_ON_RECEIPT,"));
        assert_eq!(
            crate::ops::COUNTER_SUBMIT_NOT_ACCEPTED_ON_RECEIPT,
            ON_RECEIPT
        );
    }

    /// Not counted: a request or run that ends accepted with a receipt along the way (pending on it, or on a later
    /// typed accept), even where a later step of it fails; an inconclusive answer with no receipt; an ancestor's
    /// receipt.
    #[tokio::test]
    async fn an_accept_after_a_receipt_and_an_answer_with_none_are_not_counted() {
        const SEEN: &str = r#"{"txid":"subject","txStatus":"SEEN_ON_NETWORK"}"#;
        for run in [false, true] {
            for (legs, steps, answers) in [
                (
                    2,
                    vec![Ok(GateStep::Accepted)],
                    vec![second_host(422, "already")],
                ),
                (
                    2,
                    vec![arcade_refused(), arcade_refused(), arcade_refused()],
                    vec![second_host(422, "already"), second_host(200, SEEN)],
                ),
            ] {
                let (answer, counted) = counted_submit(run, legs, steps, answers, None).await;
                assert!(answer.is_ok(), "{answer:?}");
                assert_eq!(counted.get(ON_RECEIPT), None, "{counted:?}");
            }
            for (status, body) in [
                (503, "unavailable"),
                (200, r#"{"txid":"subject","txStatus":"RECEIVED"}"#),
                (461, "unlock invalid"),
            ] {
                let (answer, counted) = counted_submit(
                    run,
                    1,
                    vec![arcade_refused(), arcade_refused()],
                    vec![second_host(status, body)],
                    None,
                )
                .await;
                assert!(!matches!(
                    answer,
                    Ok(ArcOutcome::Accepted(_) | ArcOutcome::AcceptedPending(_))
                ));
                assert_eq!(
                    counted.get(ON_RECEIPT),
                    None,
                    "{status} {body}: {counted:?}"
                );
            }
        }
        // an accepted ladder clears the note: a later fault of the same request is not the receipt's
        let counters = crate::submit_counters::SubmitCounters::new();
        counters.ladder_ended(true, &Err("paused".into()));
        counters.ladder_ended(true, &Ok(ArcOutcome::AcceptedPending("subject".into())));
        assert_eq!(
            counters.finish_answer(500).take_deltas().get(ON_RECEIPT),
            None
        );
        let b = ArcadeBroadcaster::new("");
        b.begin_request("subject");
        b.note_receipt("ancestor", &corroborator_answer(422, "already", "ancestor"));
        assert!(!b.receipt_answered());
        b.note_receipt("SUBJECT", &corroborator_answer(422, "already", "subject"));
        assert!(b.receipt_answered());
    }

    /// The witnessed mode's log of a pending admission says a receipt was a receipt, and an inconclusive answer that.
    #[test]
    fn a_receipts_admission_is_logged_as_a_receipt() {
        let receipt = pending_admission_words(false, false, true);
        assert!(receipt.contains("receipt") && !receipt.contains("inconclusive"));
        assert!(pending_admission_words(false, false, false).contains("inconclusive"));
        for (fast, echo) in [(true, true), (true, false), (false, true)] {
            assert_eq!(
                pending_admission_words(fast, echo, true),
                pending_admission_words(fast, echo, false)
            );
        }
    }

    /// The txid compared is the one the verdict's parse read, and a 2xx body that is JSON but not an object is a
    /// fault: an array of an answer's fields neither accepts nor names a latch, whichever transaction it names.
    #[test]
    fn a_corroborators_2xx_body_that_is_no_object_is_a_fault() {
        for body in [
            r#"["other","SEEN_ON_NETWORK",""]"#,
            r#" ["other","MINED",""]"#,
            r#"["subject","SEEN_ON_NETWORK",""]"#,
            r#"["other","REJECTED","already"]"#,
            "[]",
            "null",
            r#""SEEN_ON_NETWORK""#,
        ] {
            let v = corroborator_answer(200, body, "subject");
            assert!(v.is_err(), "{body}: {v:?}");
            assert_eq!(accepting_corroborator(&v, None), None);
            assert_eq!(accepting_corroborator(&Err("down".into()), Some(&v)), None);
        }
        let spaced = " \r\n\t{\"txid\":\"subject\",\"txStatus\":\"SEEN_ON_NETWORK\"}";
        assert_eq!(
            corroborator_answer(200, spaced, "subject"),
            Ok(ArcOutcome::Accepted("subject".into()))
        );
    }

    /// A corroborator's answer is read as an answer about the transaction that was sent: one naming another txid is a
    /// fault, never an accept, a refusal or a receipt, and it names no latch. Ours (in either case), an empty txid
    /// and none are read as `corroborator_verdict` reads them. Both hosts' answers go through this one reading.
    #[test]
    fn a_corroborators_answer_about_another_transaction_is_a_fault() {
        let (ours, other) = ("ab".repeat(32), "cd".repeat(32));
        for (status, word, text) in [
            (200u16, "SEEN_ON_NETWORK", ""),
            (200, "MINED", ""),
            (200, "REJECTED", "fee too low"),
            (200, "REJECTED", "already"),
            (422, "", "already"),
            (461, "", "unlock invalid"),
        ] {
            let body = |txid: &str| {
                serde_json::json!({"txid": txid, "txStatus": word, "extraInfo": text}).to_string()
            };
            let v = corroborator_answer(status, &body(&other), &ours);
            assert!(v.is_err(), "HTTP {status} {word} {text}: {v:?}");
            assert_eq!(accepting_corroborator(&v, None), None);
            assert_eq!(accepting_corroborator(&Err("down".into()), Some(&v)), None);
            assert!(!already_known(&v.unwrap_err()));
            // a null beside it hides nothing
            let nulled =
                serde_json::json!({"txid": other, "txStatus": word, "extraInfo": null}).to_string();
            assert!(corroborator_answer(status, &nulled, &ours).is_err());
            for same in [ours.clone(), ours.to_uppercase(), String::new()] {
                let v = corroborator_answer(status, &body(&same), &ours);
                assert!(v.is_ok(), "HTTP {status} {word} {text} {same}: {v:?}");
                assert_eq!(v, corroborator_verdict(status, &body(&same)));
            }
        }
        for (status, body) in [
            (200u16, r#"{"txStatus":"SEEN_ON_NETWORK"}"#),
            (422, "already"),
            (461, "unlock invalid"),
            (503, "unavailable"),
        ] {
            assert_eq!(
                corroborator_answer(status, body, &ours),
                corroborator_verdict(status, body)
            );
        }
        let src = include_str!("broadcaster.rs");
        let at = src.find("pub(crate) async fn corroborate_tx_hex(").unwrap();
        let body = &src[at..at + src[at..].find("\n}\n").unwrap()];
        assert_eq!(
            body.matches("corroborator_answer(status, &body, txid)")
                .count(),
            2
        );
        assert!(!body.contains("corroborator_verdict("));
    }

    /// The same transaction submitted again: the second broadcaster's true "already known" is no refusal. Arcade's
    /// stored SEEN and Arcade's silent tracker both end admitted pending, whatever the ancestry.
    #[tokio::test]
    async fn an_honest_second_submit_ends_pending() {
        for text in ["txn-already-known (code 257)", "transaction already mined"] {
            for legs in [1usize, 2, 41] {
                for tracker_silent in [false, true] {
                    assert_eq!(
                        second_submit_answer(legs, "subject", tracker_silent, (422, text)).await,
                        Ok(ArcOutcome::AcceptedPending("subject".into())),
                        "{legs} leg(s), tracker silent {tracker_silent}: {text}"
                    );
                }
            }
        }
    }

    /// PORT-0811 (bsv-low #836 on the gated arm): the not-final hold keeps the ladder. Arcade's `TX_LOCK_TIME`
    /// word on a FIRST presentation (the submit echo or the SEEN poll, both an `AsyncRejected` step to the ladder)
    /// inside the chain's bound: the resubmit and the corroborator run as for any terminal echo, a corroborator's
    /// ACCEPT admits; only the END moves: a refusal (the 422) or an inconclusive answer is the retryable not-final
    /// answer (`ladder_end_under_hold`). Outside the hold (no non-final word noted) the base's answers stand.
    #[tokio::test]
    async fn p0811_h_the_hold_keeps_the_ladder_and_moves_only_its_end() {
        const NOT_FINAL: &str =
            "Arcade REJECTED ab TX_LOCK_TIME (lock height 972185, Arcade's peer at 972172)";
        let run = |corroborator: Result<ArcOutcome, String>, held: bool| {
            let rungs = std::cell::RefCell::new(Vec::new());
            let asked = std::cell::Cell::new(0usize);
            async move {
                let answer = broadcast_efs_gated_with(
                    1,
                    "ab",
                    |rung| {
                        rungs.borrow_mut().push(rung);
                        async {
                            Ok(GateStep::AsyncRejected(
                                "Arcade REJECTED ab (TX_LOCK_TIME (35): lock time (972185))".into(),
                            ))
                        }
                    },
                    |_| {
                        asked.set(asked.get() + 1);
                        let answer = corroborator.clone();
                        async move { answer }
                    },
                )
                .await;
                let rungs = rungs.into_inner();
                let end = ladder_end_under_hold(answer, held.then(|| NOT_FINAL.to_string()));
                (end, rungs, asked.get())
            }
        };
        // Inside the hold: the resubmit ran, the corroborator was asked, and its answer decides the END.
        let (end, rungs, asked) = run(Ok(ArcOutcome::Accepted("ab".into())), true).await;
        assert_eq!(
            rungs,
            vec![
                SubmitRung::SubjectOnly { graced: true },
                SubmitRung::SubjectOnly { graced: false }
            ],
            "the resubmit runs inside the hold"
        );
        assert!(asked >= 1, "the corroborator is asked");
        assert!(
            matches!(end, Ok(ArcOutcome::Accepted(_))),
            "a corroborator's accept admits: {end:?}"
        );
        let (end, _, _) = run(Ok(ArcOutcome::Rejected("TAAL refused".into())), true).await;
        assert_eq!(
            end,
            Err(NOT_FINAL.to_string()),
            "a refusal inside the hold is the retryable answer"
        );
        let (end, _, _) = run(Err("corroborator inconclusive".into()), true).await;
        assert_eq!(
            end,
            Err(NOT_FINAL.to_string()),
            "an inconclusive end is the retryable not-final answer"
        );
        // Outside the hold: the base's answers.
        let (end, _, _) = run(Ok(ArcOutcome::Rejected("TAAL refused".into())), false).await;
        assert!(
            matches!(end, Ok(ArcOutcome::Rejected(_))),
            "the base's 422: {end:?}"
        );
        let (end, _, _) = run(Err("corroborator inconclusive".into()), false).await;
        assert!(
            matches!(&end, Err(e) if e.contains("inconclusive") && !e.contains("TX_LOCK_TIME")),
            "the base's 502: {end:?}"
        );
        let (end, _, _) = run(Ok(ArcOutcome::Accepted("ab".into())), false).await;
        assert!(matches!(end, Ok(ArcOutcome::Accepted(_))));
        // The wiring: the echo and the poll note the word and return the base's step; the ladder's end reads it.
        let src = include_str!("broadcaster.rs");
        let noted = src
            .matches(&["self.not_final_seen", ".fatal_step("].concat())
            .count();
        assert_eq!(noted, 2, "the echo and the poll note the non-final word");
        assert!(!src.contains(&["return Err(lock_time_not_final_answer(", "txid, &resp"].concat()));
        assert!(src.contains(&["self.not_final_seen", ".end(answer)"].concat()));
    }

    /// PORT-0811 (bsv-low #836 on the gated arm), the hold's WIRING run, not read: the gate's fatal step
    /// (`NotFinalHold::fatal_step`, what the submit echo and the SEEN poll call) with Arcade's words in hand and
    /// the subject's own lock bound, the shipped ladder over it, and the ladder's end (`NotFinalHold::end`, what
    /// `broadcast_efs_gated` returns). Inside the bound the word noted by the step reaches the end: a
    /// corroborator's refusal and an inconclusive answer are the retryable not-final answer and the request is
    /// judged not-final; an accept stands. Past the bound, and for a fatal word that names no lock time, nothing
    /// is noted and the ladder's own answer stands.
    #[tokio::test]
    async fn p0811_h_the_noted_word_reaches_the_ladders_end() {
        use crate::door_words::{lock_time_not_final_under, LockBound, SubjectLock};
        const LOCK_TIME: &str =
            "TX_LOCK_TIME (35): lock time (972185) as block height is not less than block height (972172)";
        let bound = |tip: u64| LockBound {
            lock: Some(SubjectLock::Height(972_185)),
            tip: Some(tip),
            now_secs: 0,
        };
        let run =
            |extra: &'static str, bound: LockBound, corroborator: Result<ArcOutcome, String>| {
                let hold = NotFinalHold::default();
                let asked = std::cell::Cell::new(0usize);
                async move {
                    let answer = broadcast_efs_gated_with(
                        1,
                        "ab",
                        |_| {
                            // the gate's fatal arm: the word judged under the subject's bound, then the step
                            let nf = lock_time_not_final_under("REJECTED", extra, &bound);
                            let step = hold.fatal_step("ab", "REJECTED", extra, nf.as_ref());
                            async move { Ok(step) }
                        },
                        |_| {
                            asked.set(asked.get() + 1);
                            let answer = corroborator.clone();
                            async move { answer }
                        },
                    )
                    .await;
                    let (end, held) = hold.end(answer);
                    // the word is read once: a second end changes nothing
                    let again = hold.end(Err("x".into()));
                    assert_eq!(
                        again,
                        (Err("x".to_string()), false),
                        "the noted word is taken once"
                    );
                    (end, held, asked.get())
                }
            };
        let not_final = |end: &Result<ArcOutcome, String>| matches!(end, Err(e) if e.contains("TX_LOCK_TIME") && e.contains("#836") && e.contains("retryable"));
        // Inside the bound (tip 972185, lock 972185).
        let (end, held, asked) = run(
            LOCK_TIME,
            bound(972_185),
            Ok(ArcOutcome::Rejected("TAAL refused".into())),
        )
        .await;
        assert!(asked >= 1, "the corroborator is asked inside the hold");
        assert!(
            not_final(&end) && held,
            "a refusal inside the hold ends as the retryable not-final answer: {end:?} (held {held})"
        );
        let (end, held, _) = run(
            LOCK_TIME,
            bound(972_185),
            Err("corroborator inconclusive".into()),
        )
        .await;
        assert!(
            not_final(&end) && held,
            "an inconclusive end inside the hold is the not-final answer: {end:?} (held {held})"
        );
        let (end, held, _) = run(
            LOCK_TIME,
            bound(972_185),
            Ok(ArcOutcome::Accepted("ab".into())),
        )
        .await;
        assert!(
            matches!(end, Ok(ArcOutcome::Accepted(_))) && !held,
            "a corroborator's accept admits and is not judged not-final: {end:?}"
        );
        // Past the bound (tip + 1 > lock + 24): the word is Arcade's refusal again.
        let (end, held, _) = run(
            LOCK_TIME,
            bound(972_185 + 30),
            Ok(ArcOutcome::Rejected("TAAL refused".into())),
        )
        .await;
        assert!(
            matches!(end, Ok(ArcOutcome::Rejected(_))) && !held,
            "past the bound the two broadcasters' refusal stands: {end:?}"
        );
        // A fatal word that names no lock time: never held.
        let (end, held, _) = run(
            "TX_INVALID (31): script failed",
            bound(972_185),
            Err("corroborator inconclusive".into()),
        )
        .await;
        assert!(
            matches!(&end, Err(e) if !e.contains("TX_LOCK_TIME")) && !held,
            "another fatal word keeps the ladder's own end: {end:?}"
        );
    }

    /// PORT-0811 (bsv-low #836): a RE-PRESENT Arcade holds terminal with its non-final word, inside the chain's
    /// bound and past it (`terminal_at_arcade_by_presence`, the probe's arm): mined admits either way; inside the
    /// hold every other row is the retryable not-final answer; past it the base's rows.
    #[test]
    fn p0811_h_the_re_presents_table() {
        use crate::door_words::{LockBound, SubjectLock};
        use crate::proof_fetcher::NetworkPresence;
        let extra = "TX_LOCK_TIME (35): lock time (972185) as block height is not less than block height (972172)";
        let held = LockBound {
            lock: Some(SubjectLock::Height(972_185)),
            tip: Some(972_185),
            now_secs: 0,
        };
        let past = LockBound {
            lock: Some(SubjectLock::Height(972_185)),
            tip: Some(972_185 + 30),
            now_secs: 0,
        };
        let row = |presence, young, bound: &LockBound| match terminal_at_arcade_by_presence(
            presence, young, "ab", "REJECTED", extra, bound,
        ) {
            Ok(ArcOutcome::Accepted(_)) => "admit",
            Ok(ArcOutcome::Rejected(_)) => "422",
            Err(e) if e.contains("TX_LOCK_TIME") && e.contains("#836") => "502 not-final",
            Err(_) => "502",
            Ok(_) => "other",
        };
        let mined = NetworkPresence::Present {
            height: Some(972_190),
        };
        let mempool = NetworkPresence::Present { height: None };
        let table = [
            ("mined", mined, false, "admit", "admit"),
            (
                "young, absent",
                NetworkPresence::Absent,
                true,
                "502 not-final",
                "502",
            ),
            ("young, mempool", mempool, true, "502 not-final", "502"),
            (
                "aged, absent",
                NetworkPresence::Absent,
                false,
                "502 not-final",
                "422",
            ),
            ("aged, mempool", mempool, false, "502 not-final", "422"),
            (
                "inconclusive",
                NetworkPresence::Inconclusive,
                false,
                "502 not-final",
                "502",
            ),
        ];
        for (name, presence, young, inside, outside) in table {
            assert_eq!(
                row(presence, young, &held),
                inside,
                "{name}, inside the hold"
            );
            assert_eq!(
                row(presence, young, &past),
                outside,
                "{name}, past the bound"
            );
        }
    }

    /// PORT-0811 (bsv-low #836 on the gated arm): a re-present Arcade holds terminal with its non-final word is
    /// re-fed as soon as the verified tip has reached the subject's own lock, once a txid an isolate; before that,
    /// or with no tip, it is not. The decision's inputs are the subject's lock and the tip (the clock for a time
    /// lock): the height Arcade's text names for its peer changes nothing.
    #[test]
    fn p0811_h_a_re_present_is_re_fed_once_its_lock_is_reached() {
        use crate::door_words::{LockBound, SubjectLock, NOT_FINAL_LAG_SECS, NOT_FINAL_MTP_SECS};
        let text = |peer: u64| {
            format!("TX_LOCK_TIME (35): lock time (972185) as block height is not less than block height ({peer})")
        };
        let extra = text(972_172);
        let height = |tip: Option<u64>| LockBound {
            lock: Some(SubjectLock::Height(972_185)),
            tip,
            now_secs: 0,
        };
        let decide = |bound: &LockBound| refeed_decision("REJECTED", &extra, bound);
        // a height lock: not reached a block below it, reached at its own height (final for the next block)
        assert_eq!(decide(&height(Some(972_184))), None, "the lock is not reached: nothing is fed");
        assert_eq!(decide(&height(Some(972_185))), Some(Refeed::LockReached));
        assert_eq!(decide(&height(Some(972_208))), Some(Refeed::LockReached), "the hold's last tip");
        assert_eq!(decide(&height(Some(972_209))), Some(Refeed::PastBound));
        assert_eq!(decide(&height(None)), None, "no tip: nothing is fed");
        // a time lock: the clock past the lock by the median time's hour, and a tip in hand
        let t = 1_761_000_000u32;
        let time = |tip: Option<u64>, now_secs: u64| LockBound {
            lock: Some(SubjectLock::Time(t)),
            tip,
            now_secs,
        };
        let at = u64::from(t) + NOT_FINAL_MTP_SECS;
        assert_eq!(decide(&time(Some(1), at)), None);
        assert_eq!(decide(&time(Some(1), at + 1)), Some(Refeed::LockReached));
        assert_eq!(decide(&time(None, at + 1)), None, "no tip: nothing is fed");
        assert_eq!(
            decide(&time(Some(1), u64::from(t) + NOT_FINAL_LAG_SECS + 1)),
            Some(Refeed::PastBound)
        );
        // the bytes' lock not held: nothing is fed inside the hold
        let absent = LockBound { lock: None, tip: Some(972_190), now_secs: 0 };
        assert_eq!(decide(&absent), None);
        // a terminal word that names no lock time: never
        assert_eq!(
            refeed_decision("REJECTED", "TX_INVALID (31): script failed", &height(Some(972_190))),
            None
        );
        assert_eq!(refeed_decision("DOUBLE_SPEND_ATTEMPTED", &extra, &height(Some(972_190))), None);
        // Arcade's peer's height is no input: behind our tip, level with it or ahead, the decision is the same
        for peer in [972_100, 972_172, 972_185, 972_300] {
            assert_eq!(
                refeed_decision("REJECTED", &text(peer), &height(Some(972_185))),
                Some(Refeed::LockReached)
            );
            assert_eq!(refeed_decision("REJECTED", &text(peer), &height(Some(972_184))), None);
        }
        // once a txid an isolate; a re-present that is not re-fed spends nothing
        let txid = "5a".repeat(32);
        let now = |tip, leg| refeed_now("REJECTED", &extra, &height(Some(tip)), leg, &txid);
        assert_eq!(now(972_184, true), None, "the lock not reached");
        assert_eq!(now(972_185, false), None, "no subject leg");
        assert_eq!(now(972_185, true), Some(Refeed::LockReached), "re-fed");
        assert_eq!(now(972_185, true), None, "only once an isolate");
        assert_eq!(
            refeed_now("REJECTED", &extra, &height(Some(972_190)), true, &txid.to_ascii_uppercase()),
            None
        );
        assert_eq!(now(972_300, true), None, "one memo: not again past the bound here");
        // the wiring: the door's re-feed asks this decision, and what it goes on with is `probe_after_refeed`'s
        let src = include_str!("broadcaster.rs");
        let src = &src[..src.find("#[cfg(test)]").unwrap()];
        assert!(src.contains(
            "refeed_now(&p.tx_status, &p.extra_info, &bound, subject_ef.is_some(), subject_txid)?"
        ));
        assert!(src.contains("probe_after_refeed(why, subject_txid, stored, fresh)"));
        assert!(src.contains(&["self.not_final_seen", ".note(note)"].concat()));
    }

    /// PORT-0811 (bsv-low #836 on the gated arm): after a re-feed inside the hold, a SEEN admits as the pre-flight
    /// probe admits any stored SEEN; every other end is the hold's: Arcade's non-final word again (its peer behind
    /// our tip), another terminal word, no look, or a look below SEEN whose ladder ends in a refusal or
    /// inconclusive, each the retryable not-final answer, never a refusal. Past the bound the fresh look stands.
    #[tokio::test]
    async fn p0811_h_a_re_feed_inside_the_hold_keeps_the_holds_end() {
        use crate::door_words::{LockBound, SubjectLock};
        use crate::proof_fetcher::NetworkPresence;
        const LOCK_TIME: &str =
            "TX_LOCK_TIME (35): lock time (972185) as block height is not less than block height (972172)";
        let look = |status: &str, extra: &str| ArcadeStatusResponse {
            txid: "ab".into(),
            tx_status: status.into(),
            timestamp: None,
            extra_info: extra.into(),
        };
        let stored = look("REJECTED", LOCK_TIME);
        let bound = LockBound {
            lock: Some(SubjectLock::Height(972_185)),
            tip: Some(972_185),
            now_secs: 0,
        };
        assert_eq!(
            refeed_decision(&stored.tx_status, &stored.extra_info, &bound),
            Some(Refeed::LockReached)
        );
        let not_final = |end: &Result<ArcOutcome, String>| matches!(end, Err(e) if e.contains("TX_LOCK_TIME") && e.contains("#836") && e.contains("retryable"));
        // what the door judges when the probe is Arcade's terminal word: every row short of mined
        let judged = |probe: &ArcadeStatusResponse| {
            for (presence, young) in [
                (NetworkPresence::Absent, true),
                (NetworkPresence::Absent, false),
                (NetworkPresence::Present { height: None }, true),
                (NetworkPresence::Present { height: None }, false),
                (NetworkPresence::Inconclusive, false),
            ] {
                let end = terminal_at_arcade_by_presence(
                    presence,
                    young,
                    "ab",
                    &probe.tx_status,
                    &probe.extra_info,
                    &bound,
                );
                assert!(not_final(&end), "{presence:?} young {young}: {end:?}");
                assert_eq!(
                    TerminalJudgement::of_word(
                        presence,
                        young,
                        false,
                        &probe.tx_status,
                        &probe.extra_info,
                        &bound
                    ),
                    TerminalJudgement::NotFinal
                );
            }
        };
        let after = |fresh| probe_after_refeed(Refeed::LockReached, "ab", &stored, fresh);
        // a SEEN after the re-feed: the pre-flight arm admits it pending
        let (probe, note) = after(Some(look("SEEN_ON_NETWORK", LOCK_TIME)));
        assert!(note.is_none());
        assert_eq!(
            probe_answer(probe.as_ref(), "ab", 0, None),
            Some(Ok(ArcOutcome::AcceptedPending("ab".into()))),
            "a SEEN the re-feed earns admits"
        );
        // Arcade's peer still behind our tip: the same non-final word, the same retryable answer
        let behind = "TX_LOCK_TIME (35): lock time (972185) as block height is not less than block height (972180)";
        let (probe, note) = after(Some(look("REJECTED", behind)));
        assert!(note.is_none());
        let probe = probe.expect("the fresh non-final word replaces the stored one");
        assert_eq!(probe.extra_info, behind);
        assert_eq!(probe_answer(Some(&probe), "ab", 0, None), None);
        judged(&probe);
        // another terminal word after the re-feed, no look, a look about another txid: the stored word stays
        for fresh in [
            Some(look("DOUBLE_SPEND_ATTEMPTED", "")),
            Some(look("REJECTED", "TX_INVALID (31): script failed")),
            None,
            Some(ArcadeStatusResponse { txid: "cd".into(), ..look("SEEN_ON_NETWORK", "") }),
        ] {
            let (probe, note) = after(fresh);
            assert!(probe.is_none() && note.is_none(), "the stored word stays: {probe:?}");
        }
        judged(&stored);
        // a look below SEEN: the ladder runs, and its end is the hold's
        for status in ["RECEIVED", "SENT_TO_NETWORK", "ACCEPTED_BY_NETWORK", "SEEN_IN_ORPHAN_MEMPOOL"] {
            let (probe, note) = after(Some(look(status, "")));
            let probe = probe.expect("the fresh look replaces the probe");
            assert!(
                !matches!(classify_arcade_status(&probe.tx_status), GateVerdict::Fatal),
                "{status}: the ladder runs"
            );
            let note = note.expect("the stored word's answer is noted for the ladder's end");
            for (corroborator, admits) in [
                (Ok(ArcOutcome::Rejected("TAAL refused".into())), false),
                (Err("corroborator inconclusive".to_string()), false),
                (Ok(ArcOutcome::Accepted("ab".into())), true),
            ] {
                let hold = NotFinalHold::default();
                hold.note(note.clone());
                let answer = broadcast_efs_gated_with(
                    1,
                    "ab",
                    |_| async { Ok(GateStep::AsyncRejected("Arcade REJECTED ab".into())) },
                    |_| {
                        let answer = corroborator.clone();
                        async move { answer }
                    },
                )
                .await;
                let (end, held) = hold.end(answer);
                if admits {
                    assert!(matches!(end, Ok(ArcOutcome::Accepted(_))) && !held, "{status}: {end:?}");
                } else {
                    assert!(not_final(&end) && held, "{status}: a refusal is the retryable answer: {end:?}");
                }
            }
        }
        // past the bound the fresh look stands, whatever it is, and nothing is noted
        let (probe, note) =
            probe_after_refeed(Refeed::PastBound, "ab", &stored, Some(look("DOUBLE_SPEND_ATTEMPTED", "")));
        assert_eq!(probe.map(|p| p.tx_status), Some("DOUBLE_SPEND_ATTEMPTED".to_string()));
        assert!(note.is_none());
    }
}

// bsv-low #619 (L3): the byte-identity pin over the door's answer table.
#[cfg(test)]
#[path = "door_answer_table.rs"]
mod door_answer_table;
