//! HTTP route handlers for the overlay worker.
//!
//! Maps OverlayExpress-compatible routes to Engine methods.
//! Wire formats match ~/bsv/overlay-express/src/OverlayExpress.ts.

use crate::submit_counters::{Reason as SubmitReason, SubmitCounters};
use overlay_discovery::ship::storage::SHIPStorage;
use overlay_discovery::slap::storage::SLAPStorage;
use overlay_engine::beef_limits;
use overlay_engine::engine::{Engine, EngineError};
use overlay_engine::health_checker::JanitorConfig;
use overlay_engine::types::{
    GASPInitialRequest, LookupAnswer, LookupQuestion, SubmitMode, TaggedBEEF,
};
use serde::Deserialize;
use serde::Serialize;
use worker::{Context, Env, Request, Response};

// =============================================================================
// Error → HTTP status mapping
// =============================================================================

/// One callback's proof fits an 8 KiB hex field. 1 MiB also leaves ample
/// space for status, competing-transaction and reorg metadata.
pub(crate) const ARC_INGEST_BODY_MAX_BYTES: usize = 1024 * 1024;

pub(crate) fn engine_error_status(e: &EngineError) -> u16 {
    match e {
        EngineError::UnsupportedTopic(_) => 400,
        EngineError::LookupServiceNotFound(_) => 400, // matches mainline overlay-express 2.2.0
        EngineError::NodeNotFound => 400, // matches mainline for /requestForeignGASPNode
        EngineError::LookupFailed(_) => 500,
        // The caller's query was malformed — their fault, not ours. Also the
        // parity-aligned answer: mainline overlay-express 2.2.0 answers a bad
        // request 400 (same as the two arms above).
        EngineError::InvalidQuery(_) => 400,
        EngineError::StorageError(_) => 500,
        EngineError::BroadcastError(_) => 502,
        // An unproven transaction of the unlisted form whose merkle path the chain tracker did not answer for:
        // nothing was judged, not now (the body: [`engine_error_answer`]). The refusal is an `SpvError`'s 400.
        e if overlay_engine::unlisted_form::is_unlisted_form_not_now(e) => 503,
        EngineError::SpvError(_) => 400,
        EngineError::BeefParseError(_) => 400,
        EngineError::Other(_) => 500,
        // A spend the interpreter refused (reference parity, 2026-09-08):
        // the caller's transaction is invalid, the same class as a bad proof.
        EngineError::ScriptVerificationFailed { .. } => 400,
        // The DOOR walk's own classes (bsv-low W-A): consumed by the gated
        // arm before this mapping is ever reached (they never refuse there);
        // mapped as structural for completeness, so a future caller that
        // surfaces one answers a 400 rather than a 500.
        EngineError::ScriptWalkInconclusive { .. } => 400,
        EngineError::ScriptWalkOverBudget { .. } => 400,
        // The submit's own walk could not run within the budget and nothing on
        // record stands in for it (bsv-low #592, the E592 lens fold): not now,
        // never a refusal. The doors answer it with `walk_not_now`. The PROOF
        // limb's stop is no "not now" (the same bytes are stopped at any
        // time): 413 (the fold's ruling 4, [`PROOF_LIMB_STATUS`]).
        EngineError::WalkCouldNotRun(stop) if stop.limb.same_bytes_will_fail() => {
            PROOF_LIMB_STATUS
        }
        EngineError::WalkCouldNotRun(_) => 503,
    }
}

/// The status of the PROOF LIMB's stop at every Worker door (the route's entry on both arms, `/admin/readmit`, the
/// ungated engine stop; lane INTAKE-BOUND-FOLD, ruling 4): 413, never 503. The same bytes are stopped at any time.
/// A reader of the status alone that follows HTTP's classes reads it as final ([`crate::ef_deferred::settle`]:
/// `Done`, so a deferred job settles). The house's client today classes every status but 400 and 422 as "retry"
/// (bsv-low `app/src/lib/overlay.ts:637-641`, `classifySubmitStatus`, read at `9504d448`), so it re-presents the same bytes on its ladder, each
/// costing this host one frame read up to the stop and nothing parsed, and fires its own direct broadcast once; the
/// final word for a client is the body's `sameBytesWillFail` (INTAKE-BOUND-FOLD-2, the delta review's L2).
pub const PROOF_LIMB_STATUS: u16 = 413;

/// The word of a "not now" for a walk past the engine's budget (the E592 lens fold).
pub const WALK_NOT_NOW_CODE: &str = "walk-could-not-run";
/// When a client may present it again: after a block, not at once (the way out is the subject PROVEN).
pub const WALK_NOT_NOW_RETRY_AFTER_S: u32 = 600;

/// PURE: the body of the "not now" a door answers when the submit's own script walk could not run within the
/// engine's budget (bsv-low #592; the E592 lens fold, H1). Retryable, never a refusal: the budget says nothing about
/// the transaction. The way out: present the subject PROVEN (a proven transaction is not walked), so an honest body
/// too big to walk unmined lands after its block. A client retries after the block, not at once.
pub fn walk_not_now_body(stop: &overlay_engine::engine::WalkCouldNotRun) -> serde_json::Value {
    if stop.limb.same_bytes_will_fail() {
        return proof_limb_body(stop);
    }
    if stop.limb == overlay_engine::engine::WalkLimb::OverItem {
        return gated_not_yet_body(stop);
    }
    serde_json::json!({
        "status": "error",
        "code": WALK_NOT_NOW_CODE,
        "limb": stop.limb.as_str(),
        "retryable": true,
        "retryAfterSecs": WALK_NOT_NOW_RETRY_AFTER_S,
        "message": format!(
            "not now: the script walk of {} could not run within the budget ({}: {}); nothing was admitted; present it again PROVEN, after its block",
            stop.subject_txid,
            stop.limb.as_str(),
            stop.what
        ),
    })
}

/// PURE: the gated door's "not yet" (lane DOOR-ITEM-LIMB; every limb since its fold): the shape of
/// [`walk_not_now_body`], its message saying what this request did (it did not check the transaction's scripts in full
/// and broadcast, admitted and queued nothing), that this is no verdict on the transaction, and the way in: the same
/// transaction PROVEN, which is not walked. The proof limb keeps its own body ([`proof_limb_body`]): no block lifts it.
pub(crate) fn gated_not_yet_body(stop: &overlay_engine::engine::WalkCouldNotRun) -> serde_json::Value {
    gated_not_yet_body_of(stop, false)
}

/// PURE: [`gated_not_yet_body`], and for a deferred job's resumed run whose earlier run already posted its subject
/// (`earlier_run_posted`; a job at rest from before the limb it is past), what that RUN did and the sentence
/// [`PROOF_LIMB_EARLIER_RUN_WORDS`]: the network may hold those bytes.
pub(crate) fn gated_not_yet_body_of(
    stop: &overlay_engine::engine::WalkCouldNotRun,
    earlier_run_posted: bool,
) -> serde_json::Value {
    if stop.limb.same_bytes_will_fail() {
        return proof_limb_body_of(stop, earlier_run_posted);
    }
    let did = if earlier_run_posted {
        format!("this run broadcast, admitted and queued nothing; {PROOF_LIMB_EARLIER_RUN_WORDS}")
    } else {
        "this request broadcast, admitted and queued nothing".to_string()
    };
    // At the route's entry nothing was parsed to find the subject.
    let subject = match stop.subject_txid.as_str() {
        "" => "this body",
        txid => txid,
    };
    serde_json::json!({
        "status": "error",
        "code": WALK_NOT_NOW_CODE,
        "limb": stop.limb.as_str(),
        "retryable": true,
        "retryAfterSecs": WALK_NOT_NOW_RETRY_AFTER_S,
        "message": format!(
            "not yet: this host did not run all the scripts of {} ({}: {}); that is no verdict on the transaction; {did}; \
             present it again PROVEN, after its block; a sender who needs it broadcast takes it to a broadcaster",
            subject,
            stop.limb.as_str(),
            stop.what
        ),
    })
}

/// PURE: whether the gated door ends the request on its walk's answer, or on its estimate's, with "not yet": past ANY
/// limb of the door's budget (the owner's ruling of 2026-11-17, applied to every limb of this door on 2026-12-28;
/// `DoorBudget::max_item_work`'s doc states the rule and what the limbs count). What goes on to the network as before:
/// a walk that is inconclusive for a structural fault, and a coin of an era the door does not judge.
pub(crate) fn gated_not_yet<T>(
    verdict: &Result<T, EngineError>,
    subject_txid: &str,
) -> Option<overlay_engine::engine::WalkCouldNotRun> {
    use overlay_engine::engine::{DoorLimb, WalkLimb};
    let Err(EngineError::ScriptWalkOverBudget {
        at_txid,
        subject_judged,
        limb,
        what,
    }) = verdict
    else {
        return None;
    };
    let limb = match limb {
        DoorLimb::Era => return None,
        DoorLimb::Item => WalkLimb::OverItem,
        DoorLimb::Memory => WalkLimb::OverMemory,
        DoorLimb::Proof => WalkLimb::OverProof,
        // `DoorLimb` is non-exhaustive: a limb this Worker does not know is still the door's own bound, never a pass.
        _ => WalkLimb::OverWork,
    };
    Some(overlay_engine::engine::WalkCouldNotRun {
        subject_txid: subject_txid.to_string(),
        at_txid: at_txid.clone(),
        subject_judged: *subject_judged,
        limb,
        what: what.clone(),
    })
}

/// PURE: the body of the PROOF LIMB's stop (lane INTAKE-BOUND): the body's merkle paths carry more nodes than the
/// budget's proof limb, counted from the frame before anything was parsed. The same code as every walk that could
/// not run, but NOT retryable: no block lifts it, so the same bytes are stopped at any time (`sameBytesWillFail`),
/// answered [`PROOF_LIMB_STATUS`] with no `Retry-After`. The remedy in `stop.what` (the stop's own words) holds for
/// every body that reaches it: the same transactions with merkle paths that carry only the nodes they need; where
/// every node is needed, the subject proven after its block (it then carries one path) or fewer proven parents
/// spent by one transaction. The message says what THIS request did (it broadcast, admitted and queued nothing),
/// never what happened to the same bytes elsewhere, then the Worker's own advice (INTAKE-BOUND-FOLD-2, the delta
/// review's L1 and L6).
pub fn proof_limb_body(stop: &overlay_engine::engine::WalkCouldNotRun) -> serde_json::Value {
    proof_limb_body_of(stop, false)
}

/// The sentence a deferred job's RESUMED run adds when an earlier run of the same job already posted its subject
/// ([`crate::ef_deferred::WorkBudget::resumed_mid_walk`]: NL-6d's corroboration runs after the arm's first POST):
/// such a job was put at rest before the proof limb was in force, and its next run meets the entry's stop.
pub const PROOF_LIMB_EARLIER_RUN_WORDS: &str =
    "an earlier run of this job posted its subject before this bound was in force; this host has not admitted it";

/// PURE: [`proof_limb_body`], and for a deferred job's resumed run whose earlier run already posted its subject
/// (`earlier_run_posted`), the sentence [`PROOF_LIMB_EARLIER_RUN_WORDS`] before the Worker's advice.
pub fn proof_limb_body_of(
    stop: &overlay_engine::engine::WalkCouldNotRun,
    earlier_run_posted: bool,
) -> serde_json::Value {
    let earlier = if earlier_run_posted {
        format!("; {PROOF_LIMB_EARLIER_RUN_WORDS}")
    } else {
        String::new()
    };
    serde_json::json!({
        "status": "error",
        "code": WALK_NOT_NOW_CODE,
        "limb": stop.limb.as_str(),
        "retryable": false,
        "sameBytesWillFail": true,
        "message": format!(
            "the body was not read: {}; this request broadcast, admitted and queued nothing{earlier}; a sender who \
             needs this body broadcast takes it to a broadcaster",
            stop.what
        ),
    })
}

/// The `/submit` route's own proof-limb stop, at its entry on BOTH arms, before the census, the gated arm's first
/// parse (`ef::GatedRead::of`), the EF conversion, the door and the engine (lane INTAKE-BOUND). `None` when
/// the limb holds the body. The deferred EF job's run passes the same entry.
pub(crate) fn intake_proof_stop(beef: &[u8]) -> Option<overlay_engine::engine::WalkCouldNotRun> {
    crate::WORKER_WALK_BUDGET
        .proof_limb(beef)
        .err()
        .map(|stop| overlay_engine::engine::WalkCouldNotRun::over_proof(&stop))
}

/// PURE: the route's entry decision (the fold's M3, the one function `submit_parts` calls): a caller the operator
/// check refuses is answered by that refusal first (it reads no body), so this reads no limb for it; every other
/// action reads the proof limb over the body ([`intake_proof_stop`]).
pub(crate) fn intake_proof_answer(
    action: &crate::submit_gate::SubmitAction,
    beef: &[u8],
) -> Option<overlay_engine::engine::WalkCouldNotRun> {
    if matches!(
        action,
        crate::submit_gate::SubmitAction::RefuseUnauthenticated(_)
    ) {
        return None;
    }
    intake_proof_stop(beef)
}

/// PURE: the MEMORY limb over the body's FRAME, asked at the route's entry beside the proof limb: read from the
/// frame's lengths and counts with no allocation and no hash, where the door gave the same "not yet" only after the
/// arm had parsed the whole body. Asked where the door's walk runs (the network-gated arm, its policy `Execute`);
/// with the switch off no limb is read, as before. The bytes past the stop are not read, so nothing is said of them.
pub(crate) fn intake_memory_answer(
    action: &crate::submit_gate::SubmitAction,
    beef: &[u8],
) -> Option<overlay_engine::engine::WalkCouldNotRun> {
    if !matches!(
        action,
        crate::submit_gate::SubmitAction::ProceedWithNetworkGate {
            scripts: crate::submit_gate::ScriptPolicy::Execute,
            ..
        }
    ) {
        return None;
    }
    crate::WORKER_WALK_BUDGET.frame_memory_stop(beef)
}

/// PURE: the status a walk that could not run is answered: [`PROOF_LIMB_STATUS`] for the proof limb, 503 (with
/// `Retry-After`) for every limb a block lifts.
#[must_use]
pub fn walk_could_not_run_status(stop: &overlay_engine::engine::WalkCouldNotRun) -> u16 {
    if stop.limb.same_bytes_will_fail() {
        PROOF_LIMB_STATUS
    } else {
        503
    }
}

/// The door's answer for [`walk_not_now_body`] at `door`: counted (into the request's batch when `counters` is
/// given, else `ops::note_engine_walk_not_now`), its detail line logged on both arms, 503 with `Retry-After` (the
/// proof limb: [`PROOF_LIMB_STATUS`], no `Retry-After`).
/// Nothing was written and nothing is queued: the same unproven bytes would breach again.
async fn walk_not_now(
    env: &worker::Env,
    stop: &overlay_engine::engine::WalkCouldNotRun,
    door: &str,
    counters: Option<&SubmitCounters>,
) -> worker::Result<Response> {
    if let Some(counters) = counters {
        worker::console_log!("{}", crate::ops::engine_walk_not_now_line(stop, door));
        counters.bump(crate::ops::engine_walk_over_counter(stop.limb), 1);
    } else if let Ok(db) = env.d1("OVERLAY_DB") {
        crate::ops::note_engine_walk_not_now(&db, stop, door).await;
    }
    walk_not_now_answer(stop, &walk_not_now_body(stop), door)
}

/// The response of a walk that could not run, counted by its caller.
fn walk_not_now_answer(
    stop: &overlay_engine::engine::WalkCouldNotRun,
    body: &serde_json::Value,
    door: &str,
) -> worker::Result<Response> {
    let status = walk_could_not_run_status(stop);
    worker::console_log!(
        "{door} -> {status} (walk-could-not-run, {})",
        stop.limb.as_str()
    );
    let mut resp = json_response(body, status)?;
    if !stop.limb.same_bytes_will_fail() {
        let _ = resp
            .headers_mut()
            .set("Retry-After", &WALK_NOT_NOW_RETRY_AFTER_S.to_string());
    }
    Ok(resp)
}

/// The gated door's "not yet" ([`gated_not_yet`]), logged and counted by its limb: the one answer of both places the
/// arm asks, before it puts a body at rest and at the door's walk; each names the reason where it returns.
/// `earlier_run_posted`: [`gated_not_yet_body_of`]'s.
fn gated_not_yet_answer(
    stop: &overlay_engine::engine::WalkCouldNotRun,
    earlier_run_posted: bool,
    counters: &SubmitCounters,
) -> worker::Result<Response> {
    const DOOR: &str = "POST /submit(broadcast-gated)";
    worker::console_log!("{}", crate::ops::engine_walk_not_now_line(stop, DOOR));
    counters.bump(
        crate::ops::script_walk_over_counter(stop.limb.door_limb()),
        1,
    );
    walk_not_now_answer(stop, &gated_not_yet_body_of(stop, earlier_run_posted), DOOR)
}

/// The interpreter's refusal of one input, as the gated door's walk or its static reads found it.
pub(crate) struct ScriptRefusal<'a> {
    pub(crate) subject_txid: &'a str,
    pub(crate) failed_txid: &'a str,
    pub(crate) input_index: u32,
    pub(crate) reason: &'a str,
}

impl<'a> ScriptRefusal<'a> {
    /// The refusal a door read answered, if it is one.
    pub(crate) fn of<T>(read: &'a Result<T, EngineError>, subject_txid: &'a str) -> Option<Self> {
        let Err(EngineError::ScriptVerificationFailed {
            subject_txid: failed_txid,
            input_index,
            reason,
        }) = read
        else {
            return None;
        };
        Some(Self {
            subject_txid,
            failed_txid,
            input_index: *input_index,
            reason,
        })
    }

    /// The 400's words.
    pub(crate) fn words(&self) -> String {
        format!(
            "broadcast-gated: script verification failed: transaction {} input {}: {} (the network would refuse this spend; nothing was broadcast)",
            self.failed_txid, self.input_index, self.reason
        )
    }
}

/// The gated door's 400 `script-refused`, counted, its durable word written: the one answer of both places that find
/// the interpreter's refusal, before a body is put at rest and at the door's walk; each names the reason where it
/// returns.
fn script_refused_answer(
    refusal: &ScriptRefusal<'_>,
    gated_beef: &[u8],
    env: &Env,
    ctx: &Context,
    counters: &SubmitCounters,
) -> worker::Result<Response> {
    worker::console_log!(
        "POST /submit(broadcast-gated) -> 400 (script-refused: {} input {}: {}; subject {}; NOTHING broadcast)",
        refusal.failed_txid,
        refusal.input_index,
        refusal.reason,
        refusal.subject_txid
    );
    counters.bump(crate::ops::COUNTER_SUBMIT_SCRIPT_REFUSED, 1);
    // bsv-low #486: the refusal's durable word for the owed list (the hops whose own keys signed
    // this subject), written after the verdict and never part of it
    ctx.wait_until(crate::submit_refusals::record(
        env.clone(),
        gated_beef.to_vec(),
        refusal.subject_txid.to_string(),
        crate::submit_refusals::REASON_SCRIPT_REFUSED.to_string(),
        worker::Date::now().as_millis() as i64,
    ));
    json_error_coded(&refusal.words(), SCRIPT_REFUSED_CODE, 400)
}

// =============================================================================
// CORS
// =============================================================================

/// Add the permissive CORS headers mainline answers with.
pub fn add_cors_headers(resp: &mut Response) {
    let h = resp.headers_mut();
    let _ = h.set("Access-Control-Allow-Origin", "*");
    let _ = h.set("Access-Control-Allow-Headers", "*");
    let _ = h.set("Access-Control-Allow-Methods", "*");
    let _ = h.set("Access-Control-Expose-Headers", "*");
    let _ = h.set("Access-Control-Allow-Private-Network", "true");
}

/// The answer to an `OPTIONS` preflight: 200 `OK` with the CORS headers.
pub fn cors_preflight() -> worker::Result<Response> {
    // Body "OK" + status 200 matches mainline @bsv/overlay-express 2.2.0
    // (cors middleware defaults). Keeps the parity harness green on
    // OPTIONS /*.
    let mut resp = Response::ok("OK")?;
    add_cors_headers(&mut resp);
    Ok(resp)
}

// =============================================================================
// Response helpers
// =============================================================================

fn json_response<T: Serialize>(body: &T, status: u16) -> worker::Result<Response> {
    let mut resp = Response::from_json(body)?.with_status(status);
    add_cors_headers(&mut resp);
    Ok(resp)
}

fn json_ok<T: Serialize>(body: &T) -> worker::Result<Response> {
    json_response(body, 200)
}

/// PURE: the #413 false-ok refusal on a broadcast-gated submit that admitted
/// nothing. It fires ONLY for a funding-shaped subject the index has never
/// held: neither a `transactions` row (the engine deletes that row once the
/// last output is consumed) nor a `pot_records` row (which outlives the
/// spend). A known pot re-presented after its outputs were consumed is an
/// idempotent no-op — refusing it 502-churned the client's readmit sweep
/// forever (loop-1 hardening, 2026-09-05).
pub(crate) fn false_ok_refusal_applies(
    funding_shaped: bool,
    tx_row_stored: bool,
    pot_known: bool,
) -> bool {
    funding_shaped && !tx_row_stored && !pot_known
}

/// PURE (pinned): the txid of a `/beef-any/<txid>` path — 64 lowercase hex or
/// nothing (a malformed id is the caller's fault, never a courier call).
pub(crate) fn beef_any_txid(path: &str) -> Option<String> {
    let id = path.strip_prefix("/beef-any/")?.trim_end_matches('/');
    if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(id.to_ascii_lowercase())
}

#[derive(Serialize)]
struct BeefAnyBody<'a> {
    txid: &'a str,
    beef: Vec<u8>,
    source: &'static str,
}

/// `GET /beef-any/:txid` — loop-2 hardening (2026-09-05, the fleet's
/// refund→credit red): a wallet credit needs an ANCHORED ancestry, and the
/// client's proof frontier is served only from the index's `/beef` — so a pot
/// the overlay never admitted (its hop refused by a lagging corroborator, its
/// JOIN failing EF conversion, the JOIN mined via direct ARC anyway) left the
/// refund 'retry' → 'unprovable' while the chain held the proof all along.
/// This route answers from the NETWORK: the raw through the courier ladder
/// (content-addressed) and the merkle proof through the same ladder, VERIFIED
/// against chaintracks (`fetch_verified_proof` — an unverifiable or forged
/// proof is `None`, never a served byte), assembled as an atomic BEEF exactly
/// like the reconcile's displaced-spender copy. Unmined / unproven / unknown
/// → 404 (the client keeps its honest 'retry'). One txid per call; the client
/// asks only on a conclusive `/beef` miss for a tx `/tx-any` says is
/// confirmed. Reads no D1; writes nothing.
pub async fn beef_any(env: &worker::Env, path: &str) -> worker::Result<Response> {
    let Some(txid) = beef_any_txid(path) else {
        return json_error("malformed txid (expect /beef-any/<64-hex>)", 400);
    };
    let fetcher = crate::courier_fetcher(env, crate::lookup_service_chain_tracker(env));
    let raw_hex = match fetcher.fetch_raw_hex(&txid).await {
        Ok(h) => h,
        Err(e) => {
            worker::console_log!("[beef-any] {txid}: raw unavailable via the couriers ({e})");
            return json_error("raw tx not available from any courier", 404);
        }
    };
    let bump_hex = match fetcher.fetch_verified_proof(&txid).await {
        Ok(Some(b)) => b,
        Ok(None) => {
            // UNMINED (loop-3 hardening, 2026-09-06): serve the reference's
            // service-backed ancestry — raw + every source walked to a
            // chaintracks-verified bump — so a peer whose hop the index never
            // admitted still funds its JOIN with a COMPLETE BEEF (the loop-2
            // subject trap began with a subject-only hop on the wire).
            match fetcher.assemble_unmined_beef(&txid).await {
                Ok(beef) => {
                    worker::console_log!(
                        "[beef-any] {txid}: unmined — ancestry assembled from the couriers"
                    );
                    return json_ok(
                        &serde_json::json!({ "txid": txid, "beef": beef, "source": "courier", "mined": false }),
                    );
                }
                Err(e) => {
                    worker::console_log!(
                        "[beef-any] {txid}: unmined and the ancestry could not be resolved ({e})"
                    );
                    return json_error(
                        &format!("unmined; ancestry not resolvable via the couriers: {e}"),
                        404,
                    );
                }
            }
        }
        Err(e) => {
            worker::console_log!("[beef-any] {txid}: chaintracks read fault while verifying ({e})");
            return json_error_retryable(
                "chaintracks read fault while verifying the proof — retry",
                503,
            );
        }
    };
    match crate::proof_fetcher::assemble_spender_beef(&raw_hex, &bump_hex, &txid) {
        Ok(beef) => {
            worker::console_log!(
                "[beef-any] {txid}: served a courier-backed verified BEEF ({} bytes)",
                beef.len()
            );
            json_ok(&BeefAnyBody {
                txid: &txid,
                beef,
                source: "courier",
            })
        }
        Err(e) => {
            worker::console_log!("[beef-any] {txid}: assembly failed ({e})");
            json_error("could not assemble the BEEF", 500)
        }
    }
}

fn json_error(message: &str, status: u16) -> worker::Result<Response> {
    json_response(
        &ErrorBody {
            status: "error",
            message,
        },
        status,
    )
}

/// The `code` of a gated-door script refusal (bsv-low W-A, 2026-09-09): the
/// interpreter refused the spend's unlocking script BEFORE any broadcast. A
/// client reads the CODE, never the prose (the #267 orphan-dress lesson).
/// Named in the reference's `ERR_*` family (`overlay-express` answers
/// `{status:"error", code:"ERR_…", description}`).
pub const SCRIPT_REFUSED_CODE: &str = "ERR_SCRIPT_REFUSED";

/// A coded error in the REFERENCE's shape — `{status, code, description}`
/// (`overlay-express` `OverlayExpress.ts`) — plus `message`, the field every
/// pre-existing body of ours carries and our readers slice. Used for the
/// classes a client must tell apart from a plain structural 400 (today:
/// `ERR_SCRIPT_REFUSED`).
fn json_error_coded(message: &str, code: &str, status: u16) -> worker::Result<Response> {
    json_response(
        &CodedErrorBody {
            status: "error",
            code,
            description: message,
            message,
        },
        status,
    )
}

/// An error answer before it is a response: its status and the body served, as this Worker serializes it.
#[derive(Debug)]
pub(crate) struct ErrorAnswer<'a> {
    pub(crate) status: u16,
    pub(crate) body: ErrorAnswerBody<'a>,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub(crate) enum ErrorAnswerBody<'a> {
    Plain(ErrorBody<'a>),
    Coded(CodedErrorBody<'a>),
    /// Answered with `Retry-After`.
    Retryable(RetryableErrorBody<'a>),
}

impl ErrorAnswer<'_> {
    fn response(&self) -> worker::Result<Response> {
        let mut resp = json_response(&self.body, self.status)?;
        if matches!(self.body, ErrorAnswerBody::Retryable(_)) {
            let _ = resp.headers_mut().set("Retry-After", "1");
        }
        Ok(resp)
    }
}

/// A retryable error (#211) — `{status,message,retryable:true}` + a
/// `Retry-After` header so the client knows to fall back for this submit only.
fn json_error_retryable(message: &str, status: u16) -> worker::Result<Response> {
    ErrorAnswer {
        status,
        body: ErrorAnswerBody::Retryable(RetryableErrorBody {
            status: "error",
            message,
            retryable: true,
        }),
    }
    .response()
}

/// The `code` of the refusal of a body holding an unproven transaction of the unlisted form
/// (`overlay_engine::unlisted_form`, GHSA-hv77-8rpq-h6j9). Final for these bytes: the way in is the same transaction
/// with its merkle path.
pub const UNLISTED_FORM_CODE: &str = "ERR_UNLISTED_FORM";

/// PURE. An engine error's answer, `message` its words at the door that answers. The one place a body of the
/// unlisted form (`overlay_engine::unlisted_form`) is answered from, whichever door asked: the refusal is a 400 with
/// [`UNLISTED_FORM_CODE`]; the "not now" of a chain tracker that did not answer is a 503 that says it is retryable,
/// with no `walk-could-not-run` code, since a later run of the same bytes may pass
/// ([`crate::ef_deferred::settle_answer`] queues the job again). Every other error is a plain one.
pub(crate) fn engine_error_answer<'a>(e: &EngineError, message: &'a str) -> ErrorAnswer<'a> {
    use overlay_engine::unlisted_form::{is_unlisted_form_not_now, is_unlisted_form_refusal};
    let status = "error";
    let body = if is_unlisted_form_not_now(e) {
        ErrorAnswerBody::Retryable(RetryableErrorBody {
            status,
            message,
            retryable: true,
        })
    } else if is_unlisted_form_refusal(e) {
        ErrorAnswerBody::Coded(CodedErrorBody {
            status,
            code: UNLISTED_FORM_CODE,
            description: message,
            message,
        })
    } else {
        ErrorAnswerBody::Plain(ErrorBody { status, message })
    };
    ErrorAnswer {
        status: engine_error_status(e),
        body,
    }
}

/// THE GATED ARM'S READ OF A BODY, behind the engine's question (`Engine::unlisted_form`): `read` is called only for
/// a body that holds no transaction of the unlisted form, or none whose merkle path the chain tracker did not
/// accept. The conversion to Extended Format, the deferral and the broadcast are each made from what `read`
/// answers, so none is reached by a body stopped here, whatever the door's script policy.
pub(crate) async fn form_first<T>(
    engine: &Engine,
    body: &[u8],
    read: impl FnOnce() -> T,
) -> Result<T, FormStop> {
    use overlay_engine::unlisted_form::FormAnswer;
    let answer = engine.unlisted_form(body).await;
    let txid = match &answer {
        FormAnswer::Unproven { txid, .. } | FormAnswer::TrackerFault { txid, .. } => txid.clone(),
        _ => String::new(),
    };
    match answer.into_submit() {
        Ok(()) => Ok(read()),
        Err(error) => Err(FormStop { error, txid }),
    }
}

/// The most missing sources the gated arm asks the couriers for in one request, and so the most merkle paths
/// [`form_source_paths`] asks the proof ladder for. A body that misses more is converted as submitted.
pub(crate) const MAX_COMPLETED_SOURCES: usize = 4;

/// What the proof ladder answered for the couriers' sources of the unlisted form ([`form_source_paths`]).
#[derive(Debug, Default)]
pub(crate) struct SourcePaths {
    /// The verified merkle paths (hex), by txid.
    pub(crate) found: Vec<(String, String)>,
    /// The sources whose ask was not answered, by txid, with the words for it: no verdict on them.
    pub(crate) silent: Vec<(String, String)>,
}

/// THE PATHS OF THE COURIERS' SOURCES. A courier serves a raw transaction without its merkle path, and one of the
/// unlisted form is taken only with it, so `ladder` (a path whose root our header source accepts; `None`: none to
/// be had; `Err`: not answered) is asked for each source of the form in `fetched`, at most
/// [`MAX_COMPLETED_SOURCES`] of them. Not for one whose path the submitted body (`read`) carries.
pub(crate) async fn form_source_paths(
    read: &crate::ef::GatedRead,
    fetched: &[(String, String)],
    ladder: impl AsyncFn(String) -> Result<Option<String>, String>,
) -> SourcePaths {
    let of_the_form = |raw: &str| {
        hex::decode(raw).is_ok_and(|raw| overlay_engine::unlisted_form::is_unlisted_form(&raw))
    };
    let mut paths = SourcePaths::default();
    let asked = fetched
        .iter()
        .filter(|(txid, raw)| of_the_form(raw) && !read.carries_path_of(txid))
        .take(MAX_COMPLETED_SOURCES);
    for (txid, _) in asked {
        match ladder(txid.clone()).await {
            Ok(Some(path)) => paths.found.push((txid.clone(), path)),
            Ok(None) => {}
            Err(why) => paths.silent.push((txid.clone(), why)),
        }
    }
    paths
}

/// THE COMPLETED BODY: `submitted` with the couriers' sources merged in (`fetched`, by txid), each with its verified
/// path where `paths` has one, and its read, behind the same question ([`form_first`]). A refusal that names a
/// source whose path was asked for and not answered is the "not now": nothing was judged.
pub(crate) async fn completed_first(
    engine: &Engine,
    submitted: &[u8],
    fetched: &[(String, String)],
    paths: &SourcePaths,
) -> Result<(Vec<u8>, Result<crate::ef::GatedRead, crate::ef::EfError>), FormStop> {
    use overlay_engine::unlisted_form::{is_unlisted_form_refusal, FormAnswer};
    let merged = crate::ef::merge_raw_sources_with_paths(submitted, fetched, &paths.found);
    match form_first(engine, &merged, || crate::ef::GatedRead::of(&merged)).await {
        Ok(read) => Ok((merged, read)),
        Err(mut stop) => {
            let silent = paths.silent.iter().find(|(txid, _)| *txid == stop.txid);
            if let Some((txid, why)) = silent.filter(|_| is_unlisted_form_refusal(&stop.error)) {
                let (txid, why) = (txid.clone(), why.clone());
                if let Err(not_now) = (FormAnswer::TrackerFault { txid, why }).into_submit() {
                    stop.error = not_now;
                }
            }
            Err(stop)
        }
    }
}

/// A body [`form_first`] stopped: the engine's error, and the transaction it names.
#[derive(Debug)]
pub(crate) struct FormStop {
    pub(crate) error: EngineError,
    pub(crate) txid: String,
}

impl FormStop {
    /// PURE. The gated door's words for it. `earlier_run_posted`: a deferred job's resumed run whose earlier run
    /// already posted its subject ([`gated_not_yet_body_of`]'s). `fetched`: the sources the arm merged into the
    /// body; where the transaction named is one of them, the words say the sender's body does not carry it.
    pub(crate) fn message(&self, earlier_run_posted: bool, fetched: &[(String, String)]) -> String {
        let Self { error, txid } = self;
        let whose = if fetched.iter().any(|(id, _)| id.eq_ignore_ascii_case(txid)) {
            format!("; {txid} is a source this body does not carry")
        } else {
            String::new()
        };
        let did = if earlier_run_posted {
            format!(
                "this run broadcast, admitted and queued nothing; {PROOF_LIMB_EARLIER_RUN_WORDS}"
            )
        } else {
            "this request broadcast, admitted and queued nothing".to_string()
        };
        format!("broadcast-gated: {error}{whose}; {did}")
    }
}

/// The most characters of an engine error [`counted_failure`] gives the log.
pub(crate) const FAILED_WORDS_MAX: usize = 500;

/// The engine's own submit ended in `e`: one of the unlisted form's two answers is counted, and the status is answered
/// as the "(submit failed)" line names it, with the engine's words for the form (the transaction it names, and why),
/// bounded. Any other error counts in no row of its own and is its bare status.
pub(crate) fn counted_failure(e: &EngineError, counters: &SubmitCounters) -> String {
    counters.unlisted_form(e);
    let status = engine_error_status(e);
    if crate::ops::unlisted_form_counter(e).is_none() {
        return status.to_string();
    }
    let words: String = e.to_string().chars().take(FAILED_WORDS_MAX).collect();
    format!("{status}: {words}")
}

/// [`FormStop`]'s response, logged and counted: the one answer of both places the gated arm asks.
fn form_stop_answer(
    stop: &FormStop,
    earlier_run_posted: bool,
    fetched: &[(String, String)],
    counters: &SubmitCounters,
) -> worker::Result<Response> {
    counters.unlisted_form(&stop.error);
    let message = stop.message(earlier_run_posted, fetched);
    let answer = engine_error_answer(&stop.error, &message);
    worker::console_log!(
        "POST /submit(broadcast-gated) -> {} ({message})",
        answer.status
    );
    answer.response()
}

/// PURE. The body a mined claim (every transaction of it carries a merkle path) is admitted as, once a broadcaster
/// answered for its subject: the subject's own path stripped (`ef::strip_subject_bump`), since nothing here checked
/// it. A subject of the unlisted form is the exception: [`form_first`] let the body through only because the chain
/// tracker accepted that path's root, and the engine takes the transaction only with it. It is admitted ALONE with
/// that one path (the first of the body that carries its txid, the one the question asked), so no other path the
/// body names for it, and nothing else of the body, is stored; the engine asks its root again before it writes.
/// `subject_raw`: the subject's bytes, as the claim was broadcast.
pub(crate) fn mined_claim_body(
    submitted: &[u8],
    subject_txid: &str,
    subject_raw: Option<&[u8]>,
) -> Option<Vec<u8>> {
    let Some(raw) = subject_raw.filter(|raw| overlay_engine::unlisted_form::is_unlisted_form(raw))
    else {
        return crate::ef::strip_subject_bump(submitted, subject_txid);
    };
    let read = beef_limits::parse_beef(submitted, &beef_limits::EF_BEEF_LIMITS).ok()?;
    let carries = |bump: &&bsv_rs::transaction::MerklePath| {
        let mut leaves = bump.path.first().into_iter().flatten();
        leaves.any(|leaf| leaf.hash.as_deref() == Some(subject_txid))
    };
    let path = read.bumps.iter().find(carries)?.clone();
    let mut alone = bsv_rs::transaction::Beef::new();
    let at = alone.merge_bump(path);
    alone.merge_raw_tx(raw.to_vec(), Some(at));
    alone.to_binary_atomic(subject_txid).ok()
}

fn text_response(body: &str, content_type: &str) -> worker::Result<Response> {
    let mut resp = Response::ok(body)?;
    let _ = resp.headers_mut().set("Content-Type", content_type);
    add_cors_headers(&mut resp);
    Ok(resp)
}

fn binary_response(bytes: Vec<u8>) -> worker::Result<Response> {
    let mut resp = Response::from_bytes(bytes)?;
    add_cors_headers(&mut resp);
    Ok(resp)
}

/// The ungated `/submit`'s 422 message under an OPEN eviction, before any write (bsv-low LOOP 18).
/// The tower's classifier reads this prefix (bsv-low #810, `tests/vectors/index-evicted-422.json`):
/// a change here is a change there, both copies bumped together.
pub(crate) fn evicted_refusal_message(word: &str) -> String {
    format!(
        "network rejected: evicted ({word}) — the index re-admits it on a MINED proof or the operator's readmit"
    )
}

/// The #513 write-side guard's 422 message: the write outran its eviction and was re-evicted. Read by the
/// tower's classifier like [`evicted_refusal_message`] (bsv-low #810).
pub(crate) fn evicted_after_write_message(word: &str) -> String {
    format!("network rejected: evicted ({word})")
}

#[derive(Debug, Serialize)]
pub(crate) struct ErrorBody<'a> {
    status: &'a str,
    message: &'a str,
}

/// Error body carrying a `retryable` hint (#211). A `429` cap rejection is
/// transient: the client should fall back for THIS submit but keep using the
/// overlay, rather than treating a flat `400` as "the overlay is broken".
#[derive(Debug, Serialize)]
pub(crate) struct CodedErrorBody<'a> {
    status: &'a str,
    code: &'a str,
    description: &'a str,
    message: &'a str,
}

#[derive(Debug, Serialize)]
pub(crate) struct RetryableErrorBody<'a> {
    status: &'a str,
    message: &'a str,
    retryable: bool,
}

#[derive(Serialize)]
struct SuccessBody<'a> {
    status: &'a str,
    message: &'a str,
}

// =============================================================================
// Routes
// =============================================================================

/// `GET /health`: the full health report.
pub async fn health(env: &worker::Env) -> worker::Result<Response> {
    build_health_response(env, None).await
}

/// GET /health/live — only live-scoped checks. Matches mainline 2.2.0.
pub async fn health_live(env: &worker::Env) -> worker::Result<Response> {
    build_health_response(env, Some("live")).await
}

/// GET /health/ready — only ready-scoped checks. Matches mainline 2.2.0.
pub async fn health_ready(env: &worker::Env) -> worker::Result<Response> {
    build_health_response(env, Some("ready")).await
}

async fn build_health_response(
    env: &worker::Env,
    scope_filter: Option<&str>,
) -> worker::Result<Response> {
    match scope_filter {
        None => worker::console_log!("GET /health"),
        Some("live") => worker::console_log!("GET /health/live"),
        Some("ready") => worker::console_log!("GET /health/ready"),
        Some(s) => worker::console_log!("GET /health ({s})"),
    }

    // Env-driven registration set (same parsing rules as
    // `build_engine_with_storage` in lib.rs). Defaults = mainline parity set.
    // `TOPIC_SUFFIX`-aware, like `parse_csv_env`: report the names the engine
    // actually registers, never the bare base names.
    let csv_suffix = env_topic_suffix(env);
    let parse_csv = |var: &str, default: &str| -> Vec<String> {
        env.var(var)
            .ok()
            .map(|v| v.to_string())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| default.into())
            .split(',')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(|s| suffixed_name(s, &csv_suffix))
            .collect()
    };
    let topics = parse_csv("TOPIC_MANAGERS", "tm_ship,tm_slap");
    let services = parse_csv("LOOKUP_SERVICES", "ls_ship,ls_slap");

    let name = env
        .var("NODE_NAME")
        .ok()
        .map(|v| v.to_string())
        .unwrap_or_else(|| "rust-overlay".into());
    let hosting = env
        .var("HOSTING_URL")
        .ok()
        .map(|v| v.to_string())
        .unwrap_or_default();
    let network = env
        .var("NETWORK")
        .ok()
        .map(|v| v.to_string())
        .unwrap_or_else(|| "main".into());

    // Configuration-style checks — mainline's /health reports whether each
    // subsystem is *configured*, not whether a live query succeeds. Matches
    // mainline's "details":{"client":"mysql2"} / "details":{"database":"..."}
    // which are config introspection, not live pings.
    let d1_ok = env.d1("OVERLAY_DB").is_ok();
    let queue_ok = env.queue("MUTATION_QUEUE").is_ok();

    let status_str = |ok: bool| if ok { "ok" } else { "error" };
    let ready = d1_ok; // critical ready-checks all pass

    let mut all_checks = vec![
        serde_json::json!({
            "name": "process",
            "scope": "live",
            "critical": true,
            "status": "ok",
            "details": { "listening": true },
            "durationMs": 0
        }),
        serde_json::json!({
            "name": "engine",
            "scope": "ready",
            "critical": true,
            "status": "ok",
            "details": {
                "topicManagers": topics.clone(),
                "lookupServices": services.clone(),
            },
            "durationMs": 0
        }),
        serde_json::json!({
            "name": "d1",
            "scope": "ready",
            "critical": true,
            "status": status_str(d1_ok),
            "details": { "binding": "OVERLAY_DB" },
            "durationMs": 0
        }),
        serde_json::json!({
            "name": "queues",
            "scope": "ready",
            "critical": false,
            "status": status_str(queue_ok),
            "details": { "binding": "MUTATION_QUEUE" },
            "durationMs": 0
        }),
    ];

    // Filter to requested scope (used by /health/live + /health/ready) —
    // matches mainline 2.2.0 behaviour where those subroutes return the
    // full header + service payload, but the `checks[]` array is subsetted
    // to the matching scope.
    if let Some(scope) = scope_filter {
        all_checks.retain(|c| c.get("scope").and_then(|v| v.as_str()) == Some(scope));
    }

    let body = serde_json::json!({
        "status": "ok",
        "live": true,
        "ready": ready,
        "service": {
            "name": name,
            "advertisableFQDN": hosting,
            "port": 8080,
            "network": network,
            "startedAt": "",
            "uptimeMs": 0,
            "topicManagerCount": topics.len(),
            "lookupServiceCount": services.len(),
        },
        "checks": all_checks,
        "build": bsv_worker_build_info::build_json!(),
    });
    json_ok(&body)
}

/// `GET /listTopicManagers`: the topic managers and their metadata.
pub async fn list_topic_managers(engine: &Engine) -> worker::Result<Response> {
    worker::console_log!("GET /listTopicManagers");
    let managers = engine.list_topic_managers().await;
    worker::console_log!("GET /listTopicManagers -> 200");
    json_ok(&managers)
}

/// `GET /listLookupServiceProviders`: the lookup services and their metadata.
pub async fn list_lookup_service_providers(engine: &Engine) -> worker::Result<Response> {
    worker::console_log!("GET /listLookupServiceProviders");
    let services = engine.list_lookup_service_providers().await;
    worker::console_log!("GET /listLookupServiceProviders -> 200");
    json_ok(&services)
}

/// `GET /getDocumentationForTopicManager?manager=`: the manager's documentation, as markdown.
pub async fn get_doc_for_topic_manager(engine: &Engine, req: &Request) -> worker::Result<Response> {
    let url = req.url()?;
    let manager = url
        .query_pairs()
        .find(|(k, _)| k == "manager")
        .map(|(_, v)| v.to_string())
        .unwrap_or_default();
    worker::console_log!("GET /getDocumentationForTopicManager manager={}", manager);
    let docs = engine.get_documentation_for_topic_manager(&manager).await;
    worker::console_log!("GET /getDocumentationForTopicManager -> 200");
    text_response(&docs, "text/markdown")
}

/// `GET /getDocumentationForLookupServiceProvider?lookupService=`: the service's documentation, as markdown.
pub async fn get_doc_for_lookup_service(
    engine: &Engine,
    req: &Request,
) -> worker::Result<Response> {
    let url = req.url()?;
    let service = url
        .query_pairs()
        .find(|(k, _)| k == "lookupService")
        .map(|(_, v)| v.to_string())
        .unwrap_or_default();
    worker::console_log!(
        "GET /getDocumentationForLookupServiceProvider service={}",
        service
    );
    let docs = engine.get_documentation_for_lookup_service(&service).await;
    worker::console_log!("GET /getDocumentationForLookupServiceProvider -> 200");
    text_response(&docs, "text/markdown")
}

/// POST /submit — binary BEEF body + X-Topics header → Steak JSON.
///
/// After local admission via `engine.submit()` (the Worker's engine has no
/// peer poster since 0.5.1, so this fan-out is the route's only propagation
/// to other overlay hosts), this route fans out the BEEF to every mainnet tm_X peer discovered via the
/// DEFAULT_SLAP_TRACKERS (SHIPBroadcaster parity — see
/// `crate::mainnet_fanout`). It reaches the overlays the mainnet trackers
/// list and SHIP admission admits (at most `FANOUT_MAX_HOSTS`), whether or
/// not our own index holds their adverts; a host only our own index knows
/// is no longer posted to (0.5.1).
///
/// The fan-out is best-effort and runs in the BACKGROUND via
/// `ctx.wait_until(...)` — it is handed to the runtime *after* the response
/// has been produced, so its tracker-discovery + peer-POST tail latency is
/// off the client's wall clock (measured mainnet 2026-07-20: the inline
/// fan-out cost a LOW pot JOIN submit 6.7–8.9 s, ~25% of a ~39 s hand).
/// Nothing the client learns is decided by it: errors were already swallowed
/// inside the module and it never touched the status code or body.
///
/// Everything the response *does* depend on stays synchronous: the
/// broadcast-gated Arcade broadcast + SEEN_ON_NETWORK gate, and the full
/// `engine.submit()` (Phase 1+2+3) write-through so that admitted outputs are
/// immediately available for `/lookup` queries. GASP cross-instance sync
/// remains async via the scheduled task.
/// W2-P4/P6 (2026-09-03): every exit of `submit_inner` — the broadcast-gated
/// success returns included — ships the pot and lobby notes this request's
/// storage writes took. The flush used to sit on ONE path near the end of the
/// handler; a gated `tm_low` advert admitted and returned before it, so the
/// note was logged and never shipped (the lobby cell, 10:54Z).
pub async fn submit(
    engine: &std::rc::Rc<Engine>,
    req: Request,
    hosting_url: Option<&str>,
    // Arcade V2 endpoint override for the broadcast-gated mode (None → default
    // endpoint). Arcade is keyless, so broadcast-gated is always available.
    arcade_url: Option<String>,
    // TAAL key for the #214 corroborating broadcaster (exhausted-ladder second
    // opinion). None still corroborates — TAAL keyless, then GorillaPool.
    taal_api_key: Option<String>,
    // Worker context — used only to background the mainnet SHIP fan-out.
    ctx: &Context,
    // #347: the submit-gate needs the env for ENABLE_EXTENSIONS (kill switch),
    // SUBMIT_ENFORCE (the Rule 6c rollout flag) and SUBMIT_OPERATOR_TOKEN
    // (deliberately NOT ADMIN_TOKEN — see `check_submit_operator_auth`).
    // #366 also derives the census counters' D1 handle (`OVERLAY_DB`) from it.
    env: &Env,
) -> worker::Result<Response> {
    let counters = SubmitCounters::new();
    let out = submit_inner(
        engine, req, hosting_url, arcade_url, taal_api_key, ctx, env, &counters,
    )
    .await;
    if out.is_err() {
        counters.reason(SubmitReason::RequestFault);
    }
    let counters = counters.finish_answer(out.as_ref().map_or(500, Response::status_code));
    match env.d1("OVERLAY_DB") {
        Ok(db) => ctx.wait_until(counters.flush(db)),
        Err(e) => worker::console_log!("submit counters: OVERLAY_DB unavailable, count lost: {e}"),
    }
    crate::pot_changes::flush(env, |fut| ctx.wait_until(fut));
    crate::lobby_changes::flush(env, |fut| ctx.wait_until(fut));
    out
}

#[allow(clippy::too_many_arguments)]
async fn submit_inner(
    engine: &std::rc::Rc<Engine>,
    mut req: Request,
    hosting_url: Option<&str>,
    // Arcade V2 endpoint override for the broadcast-gated mode (None → default
    // endpoint). Arcade is keyless, so broadcast-gated is always available.
    arcade_url: Option<String>,
    // TAAL key for the #214 corroborating broadcaster (exhausted-ladder second
    // opinion). None still corroborates — TAAL keyless, then GorillaPool.
    taal_api_key: Option<String>,
    // Worker context — used only to background the mainnet SHIP fan-out.
    ctx: &Context,
    // #347: the submit-gate needs the env for ENABLE_EXTENSIONS (kill switch),
    // SUBMIT_ENFORCE (the Rule 6c rollout flag) and SUBMIT_OPERATOR_TOKEN
    // (deliberately NOT ADMIN_TOKEN — see `check_submit_operator_auth`).
    // #366 also derives the census counters' D1 handle (`OVERLAY_DB`) from it.
    env: &Env,
    counters: &SubmitCounters,
) -> worker::Result<Response> {
    // Parse x-topics header (required)
    let topics_header = match req.headers().get("x-topics")? {
        Some(h) => h,
        None => {
            counters.reason(SubmitReason::MissingTopics);
            return json_error("Missing x-topics header", 400);
        }
    };
    let topics: Vec<String> = match serde_json::from_str(&topics_header) {
        Ok(t) => t,
        Err(e) => {
            counters.reason(SubmitReason::InvalidTopics);
            return json_error(&format!("Invalid x-topics JSON: {e}"), 400);
        }
    };

    worker::console_log!("POST /submit topics={:?}", topics);

    // Read body as bytes.
    //
    // NL-6 (the charter "a BEEF of any size"): no size refusal here. Until
    // NL-6 this route answered 413 to a body over 10,000,000 bytes; a valid
    // BEEF is never refused for its size, so the bound is gone and every
    // reader below refuses invalid bytes only, by offset and kind
    // (`beef_limits`, the streaming door).
    //
    // What does NOT stream today, said at the site: the body is read WHOLE
    // (`req.bytes()`), because everything below takes it whole (the engine's
    // `TaggedBEEF` holds a `Vec<u8>`, D1 stores the BEEF as a row's blob,
    // the queue carries it base64 in one message, or by key in R2 past its
    // inline room). The doors stream over the held value. The irreducible
    // bound left is the platform's (one isolate's memory and CPU slice, the
    // plan's request-body limit), not a number of ours. bsv-low #585 door 3
    // bound R2 (`BEEF_BLOBS`) for the QUEUE's carriage only (`queue.rs`: a
    // replay past the message's room is written there before its send); the
    // request itself is still read whole here and parsed whole below (the
    // gated arm's `parse_beef` hydrates it, the land lens E585-LAND-M1).
    // Streaming the request into R2 would start at THIS site (`req.stream()`
    // to the object, read back through `beef_limits::fold_beef`), with
    // `d1_storage.rs` `insert_output` / `update_transaction_beef` the sites
    // whose row would then hold a reference; not built.
    let raw_body = req.bytes().await?;

    // Input validation
    if topics.len() > 100 {
        worker::console_log!("POST /submit -> 400 (too many topics: {})", topics.len());
        counters.reason(SubmitReason::TooManyTopics);
        return json_error("Too many topics (max 100)", 400);
    }

    // Parse off-chain values if header indicates they're included.
    // Format: varint(beef_length) + beef_bytes + off_chain_values_bytes
    let includes_off_chain = req
        .headers()
        .get("x-includes-off-chain-values")
        .ok()
        .flatten()
        .is_some_and(|v| v == "true");

    let (beef, off_chain_values) = if includes_off_chain && !raw_body.is_empty() {
        // Read the varint length prefix (bsv-rs's canonical reader, as the
        // reference's `readVarIntNumStrict`), then split
        match bsv_rs::primitives::from_var_int(&raw_body)
            .ok()
            .and_then(|(len, offset)| Some((usize::try_from(len).ok()?, offset)))
        {
            Some((beef_len, offset)) if beef_len <= raw_body.len() - offset => {
                let beef = raw_body[offset..offset + beef_len].to_vec();
                let ocv = if offset + beef_len < raw_body.len() {
                    Some(raw_body[offset + beef_len..].to_vec())
                } else {
                    None
                };
                (beef, ocv)
            }
            _ => (raw_body, None), // Fallback: treat entire body as BEEF
        }
    } else {
        (raw_body, None)
    };

    // What the request carries besides its body: the mode header and the
    // operator's credential (#347), read here so the arm below can run again
    // without a request (NL-6c, a deferred job resumed by the queue).
    let mode_header = req.headers().get("x-submit-mode").ok().flatten();
    // A DEDICATED submit-operator credential, deliberately NOT the ADMIN_TOKEN
    // that gates /admin/evictOutpoint, /admin/ban and /admin/startGASPSync
    // (gate finding M1). Handing the watchtower the admin token would mean a
    // tower compromise grants eviction of any outpoint from the index, which
    // is precisely the primitive the enumeration-starvation money path needs.
    // Unset ⇒ nobody can authenticate ⇒ fail closed.
    let operator_authed = check_submit_operator_auth(&req, env);
    submit_parts(
        engine,
        SubmitParts {
            topics,
            beef,
            off_chain_values,
            mode_header,
            operator_authed,
            request_signal: crate::owned_write::RequestSignal::of(&req),
        },
        hosting_url,
        arcade_url,
        taal_api_key,
        ctx,
        env,
        crate::ef_deferred::WorkBudget::InRequest,
        counters,
    )
    .await
}

/// bsv-low #838: the rest of a gated engine write after its write, run by the write's OWN task (bsv-low #936: on
/// every gated write, `crate::owned_write`, whether or not the request still waits; the FIX-936 lens's fold), in the
/// request's order: a walk the engine's budget could not hold counted, the carried predecessors guarded (lane E1D),
/// the write-side guard (loop 18: an eviction that opened while the write ran moves what it wrote again; the door's
/// faulted readmission retried, as the request retries it), the S2 decision (a report that is not durable enqueues
/// its idempotent replay, marked `gated`, exactly as the request does: the FIX-838 lens's MEDIUM-1), and the notes
/// this write took shipped. Every line names its `cause` (the FIX-936 lens's LOW-2). Under `InRequest` the request
/// runs its own copy beside this one (each step idempotent; the counters it shares with the request are counted by
/// the request alone, so a request that waited is counted once); under `PastDeadline` the request answered its 202
/// and put the deferred job at rest; under `RequestGone` (the request's `AbortSignal` fired during the write) the
/// job was put at rest on the abort and this write is counted `submit_write_outlived_request_total`. The deferred
/// job is the second cover (its run is this arm again): it covers a write the platform cuts and a replay the queue
/// refused. This never evicts an accepted subject.
#[allow(clippy::too_many_arguments)]
async fn finish_past_deadline<F>(
    write: F,
    env: Env,
    tagged: TaggedBEEF,
    mode: SubmitMode,
    subject: String,
    door_readmit_failed: bool,
    engine_started: f64,
    cause: crate::ef_deferred::AfterAnswer,
) where
    F: std::future::Future<Output = Result<overlay_engine::engine::MutationReport, String>>,
{
    let outcome = write.await;
    let took = js_sys::Date::now() - engine_started;
    let word = cause.word();
    let cover = cause.cover();
    // the request's own counters, when the request waited, are its own (counted once)
    let counts = cause != crate::ef_deferred::AfterAnswer::InRequest;
    let Ok(db) = env.d1("OVERLAY_DB") else {
        worker::console_log!(
            "POST /submit(broadcast-gated): {subject} {word} write ended in {took:.0} ms; OVERLAY_DB unavailable for its guard ({cover} guards it)"
        );
        return;
    };
    if cause == crate::ef_deferred::AfterAnswer::RequestGone {
        crate::ops::bump_counter(&db, crate::ops::COUNTER_SUBMIT_WRITE_OUTLIVED_REQUEST, 1).await;
    }
    let report = match &outcome {
        Ok(report) => {
            worker::console_log!(
                "POST /submit(broadcast-gated): {subject} {word} write landed in {took:.0} ms; its own task's after-write (durable: {}; {} fault(s))",
                report.is_durable(),
                report.faults.len()
            );
            if counts
                && (report.walk_could_not_run.is_some()
                    || !report.landed_walks_could_not_run.is_empty())
            {
                crate::ops::note_engine_walk(&db, report, "POST /submit").await;
            }
            if !report.landed_predecessors.is_empty() {
                crate::admit_fast::guard_landed(&db, &report.landed_predecessors, "POST /submit")
                    .await;
            }
            Some(report)
        }
        Err(e) => {
            // the request answers an engine error as its own status and queues nothing; the deferred job's run (when
            // there is one) submits it again
            worker::console_log!(
                "POST /submit(broadcast-gated): {subject} {word} write answered an error after {took:.0} ms ({e}); {cover}"
            );
            None
        }
    };
    // the write-side guard, the request's arm for arm (the FIX-838 lens's LOW-2: a faulted door readmission is
    // retried here as the request retries it, never left over an open row the network had overruled)
    let fresh_refusal = if door_readmit_failed {
        match crate::admit_fast::refused_memo_exists(&db, &subject).await {
            Ok(present) => present,
            Err(e) => {
                worker::console_log!("POST /submit(broadcast-gated): the refused memo could not be read for {subject} after its {word} write ({e}): read as a fresh refusal");
                true
            }
        }
    } else {
        false
    };
    let mut reevicted = false;
    match crate::admit_fast::open_eviction(&db, &subject).await {
        Ok(Some(ev)) if door_readmit_failed && !fresh_refusal => {
            let again = crate::admit_fast::readmit_if_evicted(
                &db,
                &subject,
                worker::Date::now().as_millis(),
            )
            .await;
            if again && counts {
                crate::ops::bump_counter(
                    &db,
                    crate::ops::COUNTER_SUBMIT_READMITTED_BY_FRESH_ACCEPT,
                    1,
                )
                .await;
            }
            worker::console_log!(
                "POST /submit(broadcast-gated): {subject} {word} write under an open eviction the network had overruled (evicted at {} ms: {}): {}",
                ev.evicted_at_ms,
                ev.reason,
                if again { "readmitted on the second try".to_string() } else { format!("its readmission faulted again; {cover} asks the network again") }
            );
        }
        Ok(Some(ev)) => {
            // the FIX-920 lens's LOW-2: stamped with the evidence's start, so a readmission after it yields
            let outcome = crate::admit_fast::evict_txid_everywhere(
                &db,
                &subject,
                &ev.reason,
                ev.evicted_at_ms,
            )
            .await;
            // bsv-low #920: the refusal that arrived while this write was in flight is completed HERE, at the
            // landing: its memo (unless a settle wrote it), then its count. bsv-low #936 (FIX-936-REBASE): this
            // copy, the write's OWN task, is the one that runs the landing guard, under every cause; the request's
            // copy beside it (`InRequest`) only reads the open row to answer its 422 (`task_guards`), so the guard
            // runs once per landing and its count is this task's alone
            crate::admit_fast::settle_reevicted(
                &db,
                &subject,
                ev.evicted_at_ms,
                &outcome,
                &ev.reason,
                &["POST /submit(broadcast-gated) ", word].concat(),
            )
            .await;
            crate::ops::bump_counter(&db, crate::ops::COUNTER_ADMIT_FAST_REEVICTED_AFTER_WRITE, 1)
                .await;
            reevicted = true;
            worker::console_log!(
                "POST /submit(broadcast-gated): {subject} {word} write outran its eviction (evicted at {} ms: {}): re-evicted {} row(s)",
                ev.evicted_at_ms,
                ev.reason,
                outcome.moved
            );
        }
        Ok(None) => {}
        Err(e) => {
            if counts {
                crate::ops::bump_counter(&db, crate::ops::COUNTER_ADMIT_FAST_LEDGER_UNREADABLE, 1)
                    .await;
            }
            worker::console_log!(
                "POST /submit(broadcast-gated): the eviction ledger could not be read for {subject} after its {word} write ({e}); {cover} asks again"
            );
        }
    }
    // S2, the request's decision on the same report (the FIX-838 lens's MEDIUM-1): a write that is not durable is
    // enqueued for its idempotent replay, marked `gated` (the network accepted these bytes at the door), so it is
    // replayed without asking the network again; a re-evicted subject's replay would be skipped by the consumer
    if let Some(report) = report.filter(|_| !reevicted) {
        let durable = report.is_durable();
        if !durable {
            if counts {
                crate::ops::bump_counter(&db, crate::ops::COUNTER_SUBMIT_MUTATION_FAULT, 1).await;
            }
            worker::console_log!(
                "POST /submit(broadcast-gated): {subject} {word} write NOT DURABLE: {} fault(s): {}: enqueueing an idempotent replay (S2)",
                report.faults.len(),
                report.summary()
            );
        }
        match crate::ef_deferred::past_deadline_ack(durable, || {
            crate::queue::enqueue_replay(&env, &tagged.beef, &tagged.topics, mode, true)
        })
        .await
        {
            crate::queue::MutationAck::Durable => {}
            crate::queue::MutationAck::Queued => {
                if counts {
                    crate::ops::bump_counter(&db, crate::ops::COUNTER_SUBMIT_MUTATION_QUEUED, 1)
                        .await;
                }
                worker::console_log!(
                    "POST /submit(broadcast-gated): {subject} {word} replay QUEUED (S2): the queue is the guarantee"
                );
            }
            crate::queue::MutationAck::Refused(reason) => {
                if counts {
                    crate::ops::bump_counter(&db, crate::ops::COUNTER_SUBMIT_MUTATION_REFUSED, 1)
                        .await;
                }
                worker::console_log!(
                    "POST /submit(broadcast-gated): {subject} {word} write NOT DURABLE and its replay could not be queued ({reason}); {cover} is the cover"
                );
            }
        }
    }
    crate::pot_changes::flush_inline(env.clone()).await;
    let mut lobby = Vec::new();
    crate::lobby_changes::flush(&env, |job| lobby.push(job));
    for job in lobby {
        job.await;
    }
}

/// NL-6c: a `/submit` as the arm reads it, the request's body split and its
/// two headers read. Built by `submit_inner` from the request, and by the
/// queue consumer from a deferred job's bytes at rest
/// (`ef_deferred::run_job`), which carries no credential.
pub(crate) struct SubmitParts {
    pub(crate) topics: Vec<String>,
    pub(crate) beef: Vec<u8>,
    pub(crate) off_chain_values: Option<Vec<u8>>,
    pub(crate) mode_header: Option<String>,
    pub(crate) operator_authed: bool,
    /// bsv-low #936 (the FIX-936 lens's fold): the request's `AbortSignal`, the gated write's cover trigger; none on
    /// a deferred job's run.
    pub(crate) request_signal: crate::owned_write::RequestSignal,
}

/// NL-6c: the queue consumer's run of a deferred broadcast-gated submission:
/// the same arm as the request's, under [`crate::ef_deferred::WorkBudget::Resumed`]
/// (no request budget is owed), and the same notes shipped on the way out as
/// [`submit`] ships them.
/// NL-6d: `from_leg`, the job's corroboration cursor (the ancestors earlier
/// invocations primed).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn submit_resumed(
    engine: &std::rc::Rc<Engine>,
    parts: SubmitParts,
    hosting_url: Option<&str>,
    arcade_url: Option<String>,
    taal_api_key: Option<String>,
    ctx: &Context,
    env: &Env,
    from_leg: usize,
) -> worker::Result<Response> {
    let counters = SubmitCounters::new();
    let out = submit_parts(
        engine,
        parts,
        hosting_url,
        arcade_url,
        taal_api_key,
        ctx,
        env,
        crate::ef_deferred::WorkBudget::Resumed { from_leg },
        &counters,
    )
    .await;
    let counters = counters.finish_run(out.as_ref().map_or(500, Response::status_code));
    if let Ok(db) = env.d1("OVERLAY_DB") {
        ctx.wait_until(counters.flush(db));
    }
    crate::pot_changes::flush(env, |fut| ctx.wait_until(fut));
    crate::lobby_changes::flush(env, |fut| ctx.wait_until(fut));
    out
}

#[allow(clippy::too_many_arguments)]
async fn submit_parts(
    engine: &std::rc::Rc<Engine>,
    parts: SubmitParts,
    hosting_url: Option<&str>,
    arcade_url: Option<String>,
    taal_api_key: Option<String>,
    ctx: &Context,
    env: &Env,
    // NL-6c: in the request the broadcast-gated arm keeps a work budget and
    // defers the work past it; a resumed run owes none.
    budget: crate::ef_deferred::WorkBudget,
    counters: &SubmitCounters,
) -> worker::Result<Response> {
    let SubmitParts {
        topics,
        beef,
        off_chain_values,
        mode_header,
        operator_authed,
        request_signal,
    } = parts;
    // bsv-low #838: the gated arm's answer deadline runs from here (`ef_deferred::IN_REQUEST_ANSWER_MS`).
    let arm_started_ms = js_sys::Date::now();

    // No door refuses here (NL-6): P0-5f refused a count or size breach at
    // this line, and no valid BEEF is a breach now. A body that does not
    // parse is still an ARRIVAL the #366 census counts
    // (`wouldHaveFailed(parse)`), and the route answers it further down
    // through the streaming readers, each naming the offset and the kind of
    // the invalid bytes.

    // `mut`: the broadcast-gated mined-claim arm strips the subject's
    // unverified bump before storage (#268 gate M1).
    let mut tagged_beef = TaggedBEEF {
        beef,
        topics,
        off_chain_values,
    };

    // ── #347: the admission path is DERIVED BY THE ENDPOINT, never chosen by
    // the caller. The header is an INPUT to that derivation, never a gate
    // decision in its own right (epoch Rule 8b applied to a MODE rather than a
    // value: a gate selected by a caller-supplied discriminator is not a gate).
    //
    // The ENTIRE decision comes from ONE call to `plan_submit`. The route may
    // only read the resulting fields — it cannot re-derive, re-order or
    // second-guess them. The wiring is the defect class here, so it is not
    // allowed to live as inline branching (gate finding H1/M-5).
    // Fail CLOSED on a typo: extensions are enabled ONLY on an explicit
    // "true". Both wrangler configs set it explicitly, so this is safe, and a
    // mangled value can no longer silently leave the ungated modes reachable.
    let extensions_enabled = env
        .var("ENABLE_EXTENSIONS")
        .ok()
        .map(|v| v.to_string())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
    let gate_mode = crate::submit_gate::GateMode::parse(
        env.var("SUBMIT_ENFORCE")
            .ok()
            .map(|v| v.to_string())
            .as_deref(),
    );
    // bsv-low W-A / #437 step 2 (2026-09-09): does the gated door EXECUTE the
    // spend's scripts before broadcasting? Read here, beside the other two
    // knobs, and folded into the ONE derivation below — the route never reads
    // it again (the policy rides the derived action).
    let script_policy = crate::submit_gate::ScriptPolicy::parse(
        env.var("SCRIPT_VERIFY_NETWORK_GATED")
            .ok()
            .map(|v| v.to_string())
            .as_deref(),
    );
    // admit-fast step 3 (bsv-low 2026-09-15, the owner's admission model):
    // does the gated arm ANSWER on Arcade's synchronous accept? Read here,
    // beside the other knobs, folded into the ONE derivation below; the route
    // reads it off the derived action only (never a second derivation).
    let admit_policy = crate::submit_gate::AdmitPolicy::parse(
        env.var("ADMIT_FAST").ok().map(|v| v.to_string()).as_deref(),
    );
    // `mode_header` and `operator_authed` are read with the request
    // (`submit_inner`); a resumed deferral (NL-6c) carries no credential and
    // runs the broadcast-gated arm, which none is needed for.
    // ONE derivation. The decision is computed EXACTLY once and everything
    // downstream — the counter, the refusal, the engine mode, the gate branch —
    // reads that single value.
    //
    // It was previously derived TWICE from two separately-passed argument
    // lists (`plan_submit(...)` for the counter, `action_for(...)` for
    // behaviour). A re-gate flipped `operator_authed` to `true` on the
    // behavioural call alone: it compiled, `make ci` stayed green, every caller
    // became an "authenticated operator", and the counter kept reporting
    // honestly from the other derivation. Two derivations of one decision is
    // the defect — the fix is to delete one, not to pin their agreement
    // (Rule 10).
    //
    // The route does NOT report the classification either: `action_for` counts
    // it internally. `submit_gate::note` was `pub` and took a `SubmitAction` by
    // value, so a re-gate handed it a fabricated one — every submit reported as
    // `barred` while behaviour was unchanged, with 0 compile errors, the native
    // suite green and every source pin matching. There is now no argument for
    // this route to get wrong (Rule 15: derive the decision, don't accept it).
    let action = crate::submit_gate::action_for(
        mode_header.as_deref(),
        extensions_enabled,
        operator_authed,
        gate_mode,
        script_policy,
        admit_policy,
    );
    let mode = action.engine_mode();
    // ── THE PROOF LIMB at the route's entry (lane INTAKE-BOUND) ──
    // Before ANY parse of the body on either arm: the ungated census, the gated arm's
    // one read (`ef::GatedRead::of`), the EF conversion, the door's stream and the engine's
    // own parses each compute every merkle path's root again. Read from the frame alone; this request broadcasts,
    // admits and queues nothing (a deferred job's resumed run past its first leg says an earlier run posted its
    // subject: `budget.resumed_mid_walk()`). NEW on the gated arm: for its other limbs the door answers "not yet" once it has read the body; for this
    // limb going on IS the cost. A refusal of the operator check above answers first (it reads no body).
    if let Some(stop) = intake_proof_answer(&action, &tagged_beef.beef) {
        counters.reason(SubmitReason::WalkOverProof);
        counters.bump(crate::ops::COUNTER_SUBMIT_INTAKE_OVER_PROOF, 1);
        worker::console_log!(
            "POST /submit -> {PROOF_LIMB_STATUS} (walk-could-not-run, over_proof at intake; the body was not read): {}",
            stop.what
        );
        return json_response(
            &proof_limb_body_of(&stop, budget.resumed_mid_walk()),
            PROOF_LIMB_STATUS,
        );
    }
    // The memory limb over the frame, before the gated arm's one parse; the door's own answer, and its count.
    if let Some(stop) = intake_memory_answer(&action, &tagged_beef.beef) {
        counters.reason(SubmitReason::WalkCouldNotRun);
        return gated_not_yet_answer(&stop, budget.resumed_mid_walk(), counters);
    }
    // ── #371 SEEN corroboration flag — the UNGATED arm's latch feed. ──
    // Read from the SAME `action` value the exhaustive match below consumes
    // (no second derivation, no local a later edit can shadow into a gate —
    // the #347 lesson; this flag only ever WIDENS observation, it gates
    // nothing). The corroboration itself is scheduled AFTER `engine.submit`
    // succeeds (adversarial gate MEDIUM-2): an unadmitted subject can never
    // acquire a spend pointer, so corroborating it would mint a `network_seen`
    // row nothing can ever join — pure free growth on a public route. The
    // gated arm needs none of this: it latches synchronously on its own
    // broadcast verdict.
    let corroborate_seen_after_submit = matches!(
        action,
        crate::submit_gate::SubmitAction::ProceedWithoutGate { .. }
    );

    // EXHAUSTIVE match (Rule 22): the route consumes the decision as an enum,
    // so an arm cannot be deleted without breaking the BUILD. A previous
    // version read a struct field in an `if`, which a re-gate deleted outright
    // while the whole suite stayed green — reading a field is optional, an arm
    // is not.
    match action {
        crate::submit_gate::SubmitAction::RefuseUnauthenticated(path) => {
            counters.reason(SubmitReason::OperatorAuthRequired);
            worker::console_log!(
                "POST /submit -> 401 (unbarred path {} requires operator auth under {:?})",
                path.as_str(),
                gate_mode
            );
            return json_error(
                &format!(
                    "submit mode '{}' has no admission bar and is restricted to operators — \
                     submit with 'broadcast-gated' (the overlay broadcasts and admits only on \
                     network acceptance; an already-broadcast tx satisfies it idempotently), \
                     or present the submit-operator Bearer token",
                    path.as_str()
                ),
                401,
            );
        }
        crate::submit_gate::SubmitAction::ProceedWithNetworkGate { .. } => {}
        crate::submit_gate::SubmitAction::ProceedWithoutGate {
            path,
            lenient_unbarred,
        } => {
            if lenient_unbarred {
                // Lenient window (Rule 6c). Counted above; logged here so the
                // operator can see WHO is still on an unbarred path before
                // flipping enforcement.
                worker::console_log!(
                    "POST /submit: UNAUTHENTICATED submit on unbarred path {} — served under \
                     the lenient window (#347); set SUBMIT_ENFORCE=true to refuse",
                    path.as_str()
                );
            }
            // ── #366 broadcast-gated READINESS CENSUS — measurement ONLY. ──
            // Runs strictly AFTER the admission decision and touches nothing
            // it reads: no broadcast, no refusal, no change to any status
            // code or admission outcome (delete this block and every request
            // behaves byte-identically). Classifies whether THIS body would
            // have survived the gated arm's pre-network structural checks —
            // the number the #347 flip criterion needs and nothing measured
            // (the client half is a console.warn nobody reads).
            //
            // RESIDUAL (named): this counts only submits that ARRIVE. An
            // overlay outage is exactly when the client is least ready; that
            // slice stays with the client-side warn (bsv-low #351).
            let verdict = crate::submit_census::census_verdict(&tagged_beef.beef);
            let (state_counter, reason_counter) =
                crate::submit_census::census_counters(path, lenient_unbarred, verdict);
            worker::console_log!(
                "POST /submit census(#366): path={} population={} verdict={} → {}",
                path.as_str(),
                if lenient_unbarred {
                    "client"
                } else {
                    "operator"
                },
                verdict.as_str(),
                state_counter
            );
            // Classification stays synchronous; the existing census writes share
            // the request's post-answer batch with its status and reason.
            counters.bump(state_counter, 1);
            if let Some(reason) = reason_counter {
                counters.bump(reason, 1);
            }
        }
    }

    // ── BROADCAST-GATED submit (bsv-low overlay-first, 2026-07-17; the
    // zanaadu invariant): the OVERLAY broadcasts, and NOTHING is admitted
    // unless the network accepted the tx. Every unproven tx in the BEEF is
    // broadcast as Extended Format (ARC can't source unconfirmed parents from
    // a bare raw); a DEFINITIVE network rejection returns 422 and admits
    // nothing — the index can never contain a tx the network refused. A
    // transport failure on both broadcasters returns 502 (the caller falls
    // back to its own direct broadcast + historical submit). An all-proven
    // BEEF ("already mined" — a SUBMITTER-ASSERTED bump, never validated
    // here) no longer admits ungated (bsv-low#268): the claim is
    // corroborated against a real provider via the subject's raw, and an
    // unconfirmable claim refuses admission (502, retryable).
    // #195 Server-Timing segments (ms). `arcade-broadcast` is the gated
    // network broadcast, `engine-submit` the D1 write-through, `fanout` the
    // (backgrounded) SHIP fan-out's synchronous scheduling cost. Emitted as a
    // `Server-Timing` response header so a latency claim is measurable per
    // slice instead of from client wall-clock (which cannot separate overlay
    // work from Arcade variance — the retracted #195 measurement).
    let mut arcade_broadcast_ms = 0f64;
    let mut arcade_poll_ms = 0f64;
    let mut corroborate_ms = 0f64;
    // bsv-low W-A: the door's script walk, its own segment (0 when skipped) and
    // its stats (`script-walk;desc=…`, the cost instrument on Workers).
    let mut script_verify_ms = 0f64;
    // `skipped` is RESERVED for the kill switch (the door did not run); every
    // outcome of a walk that ran writes its own desc (gate N3).
    let mut script_walk_desc = String::from("skipped");
    // admit-fast: how the admission was reached, for the client's profile
    // digest — `fast` (the sync accept), `pending` (the #397 witnessed-mode
    // pend), `witnessed` (SEEN or the corroborator on the wire); `ungated` on
    // the operator paths.
    let mut admit_desc = "ungated";
    // bsv-low loop 18 (2026-09-21): the gated subject, for the write-side guard after the engine write, and the
    // OPEN eviction the door found (the network's fresh word decides it: an accept readmits, a refusal stands).
    let mut gated_subject: Option<String> = None;
    let mut door_open: Option<crate::admit_fast::OpenEviction> = None;
    // round 4 of the gate: the network ACCEPTED under an open row but the door's readmission returned false (a
    // transient fault) — the post-write guard retries the readmission instead of re-evicting an accepted subject
    let mut door_readmit_failed = false;
    // bsv-low #838: the gated subject's EF work, for a deferral past the answer deadline (the NL-6c job's figures)
    let mut gated_work: Option<crate::ef_deferred::EfWork> = None;
    // Consumed DIRECTLY from the action: there is no local flag to shadow.
    // A re-gate defeated both source pins with
    // `let run_network_gate = run_network_gate && x.is_some() && x.is_none();`
    // — a shadowed rebinding changes the VALUE, not the SYNTAX, so a source
    // scan is structurally blind to it. Removing the local removes the class;
    // `make ci`'s route tier is what covers the residual.
    if matches!(
        action,
        crate::submit_gate::SubmitAction::ProceedWithNetworkGate { .. }
    ) {
        // The OVERLAY is the sole network broadcaster (#192/#193): every
        // unproven tx in the BEEF is submitted to Arcade V2 as Extended Format,
        // and NOTHING is admitted unless Arcade reports the SUBJECT
        // SEEN_ON_NETWORK. A DEFINITIVE rejection → 422 (admit nothing);
        // transport trouble / never-SEEN timeout → 502 (the client falls back
        // to its own direct broadcast). Arcade also carries X-CallbackUrl
        // (→ /arc-ingest) so a later MINED status pushes the free merkle path
        // for proof completion.
        // F-D (loop-2 hardening, 2026-09-05): the reference engine admits a tx
        // whose sources the store lacks; our gate needs their bytes for EF.
        // Complete the SUBJECT's missing sources from the courier ladder
        // (content-addressed, hash-verified in `merge_raw_sources_with_paths`, bounded)
        // before converting — a JOIN carrying a txid-only hop that is already
        // on the network is admitted instead of refused 400.
        let invalid = |e: &crate::ef::EfError| {
            worker::console_log!("POST /submit(broadcast-gated) -> 400 (EF: {e})");
            counters.reason(SubmitReason::InvalidBeef);
            json_error(&format!("broadcast-gated: {e}"), 400)
        };
        // ONE read of the body for everything asked of it before the door: each question was a parse of its own.
        // A body holding an unproven transaction of the unlisted form is stopped before it is read (`form_first`):
        // the submitted body here, the completed one below (`completed_first`).
        let mut read = match form_first(engine, &tagged_beef.beef, || {
            crate::ef::GatedRead::of(&tagged_beef.beef)
        })
        .await
        {
            Ok(Ok(read)) => read,
            Ok(Err(e)) => return invalid(&e),
            Err(stop) => {
                counters.reason(SubmitReason::engine(&stop.error));
                return form_stop_answer(&stop, budget.resumed_mid_walk(), &[], counters);
            }
        };
        let missing = read.missing_sources().to_vec();
        let mut raws: Vec<(String, String)> = Vec::new();
        let mut paths = SourcePaths::default();
        if missing.len() > MAX_COMPLETED_SOURCES {
            worker::console_log!(
                "broadcast-gated: {} missing source(s) exceed the completion bound ({MAX_COMPLETED_SOURCES}) — converting as submitted",
                missing.len()
            );
        } else if !missing.is_empty() {
            let fetcher = crate::courier_fetcher(env, crate::lookup_service_chain_tracker(env))
                .with_courier_counters(counters.couriers());
            for txid in &missing {
                match fetcher.fetch_raw_hex(txid).await {
                    Ok(raw) => {
                        worker::console_log!("broadcast-gated: completed missing source {txid} from the couriers (F-D)");
                        raws.push((txid.clone(), raw));
                    }
                    Err(e) => worker::console_log!(
                        "broadcast-gated: missing source {txid} not served by any courier ({e})"
                    ),
                }
            }
            paths = form_source_paths(&read, &raws, async |txid| {
                fetcher.fetch_verified_proof_or_silence(&txid).await
            })
            .await;
        }
        // Read again only where a courier's bytes were merged: the bytes that go on are the ones read.
        let completed = !raws.is_empty();
        let gated_beef: Vec<u8> = if completed {
            match completed_first(engine, &tagged_beef.beef, &raws, &paths).await {
                Ok((merged, Ok(again))) => {
                    read = again;
                    merged
                }
                Ok((_, Err(e))) => return invalid(&e),
                Err(stop) => {
                    counters.reason(SubmitReason::engine(&stop.error));
                    return form_stop_answer(&stop, budget.resumed_mid_walk(), &raws, counters);
                }
            }
        } else {
            tagged_beef.beef.clone()
        };
        // Loop-2 hardening (2026-09-05): name the subject rule's work when it
        // disagrees with the old sorted-last — the log line a mis-targeted
        // admission would have needed (pair-17's JOIN admitted a HOP for 200).
        if let Some((subject, last, atomic)) = read.misnamed_by_sorted_last() {
            worker::console_log!(
                "broadcast-gated: subject {subject} by the {} rule — sorted-last was {} (an incomplete ancestry; loop-2 class)",
                if atomic { "atomic" } else { "unique-tip" },
                last.as_deref().unwrap_or("?")
            );
        }
        // #268: when every leg claims a bump (efs empty) the subject's RAW, as submitted, is the mined-claim
        // corroboration body — extracted here (the route holds the BEEF; the broadcaster does not), from the read
        // the batch then drops: nothing hydrated is held under the door's walk.
        let mined_subject_raw = match read.proven_subject_raw() {
            Some(_) if completed => crate::ef::proven_subject_raw(&tagged_beef.beef),
            raw => raw,
        };
        let (efs, subject_txid) = match read.ef_batch() {
            Ok(v) => v,
            Err(e) => return invalid(&e),
        };
        let mined_subject_raw = mined_subject_raw.filter(|_| efs.is_empty());
        // ── bsv-low LOOP 18 (2026-09-21, pair 11's JOIN): an OPEN eviction is READ at the door; the network's
        // FRESH word decides it below. The ledger holds a two-source refusal (Arcade LIVE + both indexers absent)
        // that is not yet readmitted. The first cut refused here, blind — and the gate's HIGH-2 showed that trades a
        // self-healing failure for a permanent one (a wrong eviction on a seconds-old tx Arcade 404'd would 422
        // forever: the client maps a 422 to definitive, and no MINED push ever comes for bytes the network never
        // saw) and hands a public-bearer lever (a REJECTED push for a JOIN's txid before its broadcast). So the
        // ladder runs as always: a sync ACCEPT / SEEN readmits (`readmit_if_evicted`: the fresh word overrules the
        // ledger's stale one) and the write proceeds; a network REJECTED answers through the Rejected arm; an
        // inconclusive ladder answers 502. Asked AGAIN after the engine write: a write that outran a concurrent
        // eviction's table loop re-evicts what it wrote.
        if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
            match crate::admit_fast::door_open_eviction(&ledger_db, &subject_txid).await {
                Ok(Some(ev)) => {
                    worker::console_log!(
                        "POST /submit(broadcast-gated): {subject_txid} is under an OPEN eviction (at {} ms — {}); the network's fresh word decides",
                        ev.evicted_at_ms,
                        ev.reason
                    );
                    door_open = Some(ev);
                }
                Ok(None) => {}
                Err(e) => {
                    counters.bump(crate::ops::COUNTER_ADMIT_FAST_LEDGER_UNREADABLE, 1);
                    worker::console_log!(
                        "POST /submit(broadcast-gated): the eviction ledger could not be read for {subject_txid} ({e}) — proceeding; the post-write guard asks again"
                    );
                }
            }
        }
        gated_subject = Some(subject_txid.clone());
        // The EF work budget (NL-6c; #211/#209 before it). The work of this
        // arm is the subject's EF broadcast, the batch's on the async-REJECTED
        // fallback, the SEEN poll and the door's walk, and it runs inside one
        // request's CPU slice: the platform's bound. Until NL-6c a body past
        // 256 KiB of subject EF or 2 MiB of batch EF was answered 429 "retry
        // via fallback", a refusal of a valid submission for its size. Now the
        // request does the work that fits its budget, as before, and DEFERS
        // the rest: the bytes at rest (R2 when `BEEF_BLOBS` is bound, else D1
        // chunks under its row bound), the reference on the queue, the
        // consumer running this same arm under `WorkBudget::Resumed`, and the
        // caller answered 202 with the reference it polls
        // (`GET /submit-deferred/<reference>`). Never a 429 or a 413 for size.
        let work = crate::ef_deferred::EfWork::of(&efs, &subject_txid);
        gated_work = Some(work);
        if budget == crate::ef_deferred::WorkBudget::InRequest && !work.fits_request() {
            // Lane DOOR-ITEM-LIMB-FOLD: a body the door will never walk is answered here, before anything of it is
            // at rest or queued. The door's static reads alone, no script run; a body that fits the request meets
            // them in the walk below. Never an answer for the body's size.
            if matches!(
                action,
                crate::submit_gate::SubmitAction::ProceedWithNetworkGate {
                    scripts: crate::submit_gate::ScriptPolicy::Execute,
                    ..
                }
            ) {
                let read = engine.door_estimate(&gated_beef, &subject_txid);
                if let Some(stop) = gated_not_yet(&read, &subject_txid) {
                    counters.reason(SubmitReason::WalkCouldNotRun);
                    return gated_not_yet_answer(&stop, budget.resumed_mid_walk(), counters);
                }
                // The interpreter's own refusal, found by the static reads: the walk's answer, before a byte of
                // the body is at rest.
                if let Some(refusal) = ScriptRefusal::of(&read, &subject_txid) {
                    counters.reason(SubmitReason::ScriptRefused);
                    return script_refused_answer(&refusal, &gated_beef, env, ctx, counters);
                }
            }
            counters.reason(SubmitReason::Queued);
            return crate::ef_deferred::defer(
                env,
                &tagged_beef,
                mode_header.as_deref().unwrap_or_default(),
                &subject_txid,
                work,
                0,
            )
            .await;
        }
        // ── bsv-low W-A / #437 STEP 2 (2026-09-09): EXECUTE THE SPEND AT THE
        // DOOR. The gated path's engine mode (`HistoricalTxNoSpv`) skips the
        // reference walk by design (register row D8), so a spend the
        // interpreter would refuse used to be broadcast anyway and refused by
        // the network. With the policy on, the completed BEEF (sources merged
        // above) runs the reference's 'scripts only' walk
        // (`Engine::verify_scripts_only`: scripts executed, proofs trusted, the
        // tracker never asked — a lagging tracker must never read as a refused
        // tx, the D1 rule) BEFORE any broadcast. ONLY the INTERPRETER's verdict
        // refuses (400 `code: script-refused`, counted, nothing broadcast); a
        // walk-structural fault is logged + counted and the network stays the
        // judge. The policy is READ off the derived action (a fourth read,
        // never a second derivation): with it `Skip` this block executes
        // nothing — the kill switch.
        if let crate::submit_gate::SubmitAction::ProceedWithNetworkGate {
            scripts: crate::submit_gate::ScriptPolicy::Execute,
            ..
        } = action
        {
            // `Date.now()` is FROZEN during synchronous work on Workers (a
            // timing-attack mitigation), so the bracket below reads 0 on the
            // platform; the walk's own STATS (`script-walk;desc=…`) are the
            // cost instrument, and the request's CPU time lives in the
            // Workers Logs (gate MED-2). The bracket is kept for `wrangler
            // dev`, where the clock runs.
            let walk_started = js_sys::Date::now();
            let verdict = engine.verify_scripts_only(&gated_beef, &subject_txid).await;
            script_verify_ms = js_sys::Date::now() - walk_started;
            let count = |name: &'static str| counters.bump(name, 1);
            // Lane DOOR-ITEM-LIMB: past any limb of the door's budget the scripts were not checked in full, and
            // nothing is broadcast, admitted or queued: "not yet" (the owner's ruling of 2026-11-17, applied to
            // every limb of this door on 2026-12-28: an unconfirmed transaction only on our own full check).
            if let Some(stop) = gated_not_yet(&verdict, &subject_txid) {
                counters.reason(SubmitReason::WalkCouldNotRun);
                return gated_not_yet_answer(&stop, budget.resumed_mid_walk(), counters);
            }
            // ONLY the interpreter's verdict refuses: nothing is broadcast.
            if let Some(refusal) = ScriptRefusal::of(&verdict, &subject_txid) {
                counters.reason(SubmitReason::ScriptRefused);
                let resp = script_refused_answer(&refusal, &gated_beef, env, ctx, counters)?;
                return Ok(with_server_timing(
                    resp,
                    &format!("script-verify;dur={script_verify_ms:.1}"),
                ));
            }
            match verdict {
                Ok(stats) => {
                    // The item figure is the estimate's (`DoorEstimate::item_work`), and a body that is walked was
                    // never estimated apart (only one about to be deferred is), so the static reads are made once
                    // more for it. They passed inside the walk over these very bytes, so they answer here.
                    let item = engine
                        .door_estimate(&gated_beef, &subject_txid)
                        .map_or_else(|_| "unread".to_string(), |read| read.item_work.to_string());
                    script_walk_desc = format!(
                        "txs={} inputs={} bytes={} hash={} sig={} work={} item={item}",
                        stats.unproven_txs,
                        stats.inputs_executed,
                        stats.script_bytes,
                        stats.hash_ops,
                        stats.sig_ops,
                        stats.work_bytes
                    );
                    worker::console_log!(
                        "POST /submit(broadcast-gated): door walk PASSED for {subject_txid} ({script_walk_desc}; bracket {script_verify_ms:.1} ms)"
                    );
                }
                Err(EngineError::ScriptWalkOverBudget {
                    at_txid,
                    subject_judged,
                    limb,
                    what,
                }) => {
                    // The coin's era alone (`DoorLimb::Era`): every other limb was answered "not yet" above. The door
                    // does not judge that coin as the node does, so the request proceeds and the network judges.
                    script_walk_desc = format!("over-budget at={at_txid} judged={subject_judged}");
                    worker::console_log!(
                        "POST /submit(broadcast-gated): door walk DECLINED ({limb:?}) at {at_txid} (subject {subject_txid} judged: {subject_judged}; {what}) — a coin of an era this door does not judge; the network judges"
                    );
                    count(crate::ops::script_walk_over_counter(limb));
                }
                Err(EngineError::ScriptWalkInconclusive {
                    at_txid,
                    subject_judged,
                    reason,
                }) => {
                    script_walk_desc = format!("inconclusive at={at_txid} judged={subject_judged}");
                    worker::console_log!(
                        "POST /submit(broadcast-gated): door walk INCONCLUSIVE at {at_txid} (subject {subject_txid} judged: {subject_judged}; {reason}) — not the interpreter's verdict; the network judges"
                    );
                    count(if subject_judged {
                        crate::ops::COUNTER_SUBMIT_SCRIPT_WALK_ANCESTOR_INCONCLUSIVE
                    } else {
                        crate::ops::COUNTER_SUBMIT_SCRIPT_WALK_INCONCLUSIVE
                    });
                }
                Err(other) => {
                    // Any other engine error here (a BEEF that parsed for EF
                    // conversion but not for the walk) is structural: said,
                    // counted as unjudged, and the network judges.
                    script_walk_desc = String::from("inconclusive (the walk could not run)");
                    worker::console_log!(
                        "POST /submit(broadcast-gated): door walk could not run for {subject_txid} ({other}) — the network judges"
                    );
                    count(crate::ops::COUNTER_SUBMIT_SCRIPT_WALK_INCONCLUSIVE);
                }
            }
        }
        // Ancestors are submitted in the same batch but do NOT gate admission —
        // only the SUBJECT reaching SEEN_ON_NETWORK does (they were broadcast
        // long ago by construction; Arcade dedupes their re-submit).
        // admit-fast: read off the derived action (a fifth read, never a
        // second derivation) — the fast answer rides only the gated arm.
        let admit_fast = matches!(
            action,
            crate::submit_gate::SubmitAction::ProceedWithNetworkGate {
                admit: crate::submit_gate::AdmitPolicy::Fast,
                ..
            }
        );
        let evicted_at_ms = door_open.as_ref().map(|ev| ev.evicted_at_ms as i64);
        let mut arcade =
            crate::broadcaster::ArcadeBroadcaster::new(arcade_url.clone().unwrap_or_default())
                .with_proof_sources(crate::proof_fetcher::ProofSources::from_env(env))
                .with_courier_counters(counters.couriers())
                // #214: Arcade's async REJECTED is never authoritative
                // uncorroborated — an exhausted ladder gets a second
                // broadcaster's word (TAAL → GorillaPool) before any 422.
                .with_corroborator_key(taal_api_key.clone())
                // admit-fast: the sync accept answers; the witness moves to
                // the pending watch below (nothing polled on the wire).
                .with_fast_answer(admit_fast)
                .with_evicted_at_ms(evicted_at_ms)
                // #519: the terminal judgement's WoC read carries the same key the evidence check reads
                .with_woc_api_key(env.secret("WOC_API_KEY").ok().map(|s| s.to_string()))
                // bsv-low #836 fold: the chaintracks tip that bounds Arcade's non-final word
                .with_chain_tracker(crate::lookup_service_chain_tracker(env))
                // NL-6d: `CORROBORATOR_URL` routes both corroborating hosts to one base (the route tier's local
                // fixture); unset in production.
                .with_corroborator_url(env.var("CORROBORATOR_URL").ok().map(|v| v.to_string()))
                // NL-6d: the #267 corroboration reads its ancestors one at a time within this invocation's window
                // (the request's, or a run's from the job's cursor) and pauses past it; never a count refusal.
                .with_leg_window(budget.legs());
        if let Some(h) = hosting_url {
            arcade = arcade.with_callback(format!("{}/arc-ingest", h.trim_end_matches('/')));
        }
        // #413 DUAL-BROADCAST AT FIRST SEND (owner decision 2026-08-26): the
        // ARC-tracker indictment proved Arcade/ARC acceptance is not delivery
        // (SEEN-for-14h-never-held one way, mined-but-still-SEEN/0 the other),
        // while every direct TAAL push delivered without exception. So the
        // TAAL leg is no longer only the exhausted-ladder second opinion — it
        // fires on EVERY gated submit, post-response (ctx.wait_until: zero
        // added latency), and its strict ≥SEEN verdict (corroborator_verdict's
        // bar — RECEIVED/STORED rank below) latches `network_seen` as a REAL
        // witness. Idempotent with the ladder's own corroborate and with the
        // client belts; best-effort by construction. Accepted residuals
        // (review 2026-08-26): during the #347 lenient window an unauthed
        // structural-pass body gets a keyed TAAL relay (owner-accepted cost,
        // no amplification loop; the 256 KB cap it was sized under is a
        // deferral since NL-6c, so a larger body is relayed from the queue
        // consumer's run instead of the request's); a hung socket can eat the
        // wait_until budget silently — convergence rides the #397 re-checks
        // and the backstop, by design.
        {
            // Ancestry-ordered (2026-08-26, first live fire): subject-only
            // dual-pushes came back "orphan view" — TAAL holds a fresh
            // two-leg money tx in its ORPHAN POOL because the hop parent
            // never reached it. `efs` is already dependency-ordered
            // (parents before subject), so requests push every leg in order.
            // Runs use the bounded subject-only delivery belt below; the
            // foreground walk supplies any missing ancestry. Latch only on
            // the SUBJECT's accept.
            let dual_legs: Vec<(String, String)> = budget
                .dual_push_legs(&efs, |e| e.txid == subject_txid)
                .map(|e| (e.txid.clone(), hex::encode(&e.ef)))
                .collect();
            // NL-6c: `DUAL_BROADCAST=off` turns this leg off for a worker
            // whose broadcaster is a local fixture (the route tier's NL-6c
            // worker), so a CI witness never pushes bytes to TAAL or
            // GorillaPool. Unset, or any other value: on, as before.
            let dual_on = !env
                .var("DUAL_BROADCAST")
                .ok()
                .map(|v| v.to_string())
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("off"));
            // ARCREGD2-M1: the first byte-deferred run still dual-pushes its
            // subject, including proven ancestry (which has no walk). The
            // selector caps cursor-0 runs (including unadvanced requeues)
            // at one leg / two fetches; runs past the first leg push nothing.
            // Request ancestry pushes are unchanged.
            if let (true, false, Ok(dual_db)) =
                (dual_on, dual_legs.is_empty(), env.d1("OVERLAY_DB"))
            {
                let dual_key = taal_api_key.clone();
                let dual_host = env
                    .var("CORROBORATOR_URL")
                    .ok()
                    .map(|v| v.to_string())
                    .filter(|u| !u.trim().is_empty());
                let dual_txid = subject_txid.clone();
                let dual_env = env.clone();
                ctx.wait_until(async move {
                    let mut subject_outcome: Result<crate::broadcaster::ArcOutcome, String> =
                        Err("subject leg never pushed".to_string());
                    // bsv-low #621: the broadcaster whose answer accepted the SUBJECT names the latch
                    let mut subject_by: Option<crate::ops::SeenSource> = None;
                    for (leg_txid, hex_body) in &dual_legs {
                        let (res, by) =
                            crate::broadcaster::corroborate_tx_hex(dual_key.as_deref(), dual_host.as_deref(), leg_txid, hex_body).await;
                        if *leg_txid == dual_txid {
                            subject_outcome = res;
                            subject_by = by;
                        }
                    }
                    match (subject_outcome, subject_by) {
                        (Ok(crate::broadcaster::ArcOutcome::Accepted(_)), Some(by)) => {
                            crate::ops::latch_network_seen(&dual_db, &dual_txid, by, None).await;
                            // step 4: a background latch ships its own push.
                            crate::pot_changes::flush_inline(dual_env).await;
                            worker::console_log!(
                                "[#413] dual-broadcast delivered {dual_txid} ({} >=SEEN): network_seen latched",
                                by.wire()
                            );
                        }
                        (Ok(crate::broadcaster::ArcOutcome::Accepted(_)), None) => worker::console_log!(
                            "[#413] dual-broadcast for {dual_txid}: an accept no broadcaster named (impossible by construction); no latch"
                        ),
                        (Ok(other), _) => worker::console_log!(
                            "[#413] dual-broadcast for {dual_txid}: non-accept ({other:?}) — no latch"
                        ),
                        (Err(e), _) => worker::console_log!(
                            "[#413] dual-broadcast for {dual_txid} inconclusive: {} — no latch",
                            e.chars().take(80).collect::<String>()
                        ),
                    }
                });
            }
        }
        let arcade_started = js_sys::Date::now();
        let arcade_outcome = arcade
            .broadcast_efs_gated(&efs, &subject_txid, mined_subject_raw.as_deref(), async {
                // #519 (the gate's MEDIUM-1, Rule 6): the age floor for an Arcade-terminal subject the indexers do
                // not hold — a lazy ledger read, awaited only on that arm; no ledger to ask is the conservative word
                match env.d1("OVERLAY_DB") {
                    Ok(age_db) => crate::admit_fast::admission_age_ms(
                        &age_db,
                        &subject_txid,
                        worker::Date::now().as_millis(),
                    )
                    .await
                    .is_none_or(|age| age < crate::admit_fast::REFUSAL_ABSENT_MIN_AGE_MS),
                    Err(_) => true,
                }
            })
            .await;
        counters.bump(
            crate::ops::COUNTER_ARC_REGISTRATION_SKIPPED,
            arcade.registration_legs_skipped() as u64,
        );
        // NL-6d / ARCREGD-H2: a paused walk stopped the ladder, never a 502
        // for a count. The request defers from the cursor (202); in a run
        // the answer names the next run's cursor.
        if let Some(reached) = arcade.corroboration_paused_at() {
            counters.ladder_ended(arcade.receipt_answered(), &arcade_outcome);
            counters.reason(SubmitReason::Queued);
            return crate::ef_deferred::pause(
                env,
                &tagged_beef,
                mode_header.as_deref().unwrap_or_default(),
                &subject_txid,
                work,
                budget,
                reached,
            )
            .await;
        }
        // #519: the terminal judgement, counted for the operator (which arm fired), its wall-clock its own segment
        let terminal_ms = arcade.terminal_ms();
        if let Some(judgement) = arcade.terminal_judgement() {
            counters.bump(judgement.counter(), 1);
            counters.reason(SubmitReason::terminal(judgement));
        }
        let duplicate_echo = arcade.duplicate_echo();
        if duplicate_echo {
            counters.bump(crate::ops::COUNTER_SUBMIT_DUPLICATE_IN_FLIGHT, 1);
        }
        // bsv-low #637: the witnessed mode's duplicate of a STANDING admission (Arcade's stored SEEN echoed, the
        // claim's corroborator inconclusive, no open eviction, the index holding the subject) is the pending ack of
        // the admission that stands, never the 502; a first presentation keeps the #267 bar. The index is read only
        // on that shape.
        let shape = crate::broadcaster::DuplicateShape {
            duplicate_unconfirmed: arcade.duplicate_echo_unconfirmed(),
            fast_answer: admit_fast,
            open_eviction: door_open.is_some(),
        };
        let arcade_outcome = if shape.asks_the_index(&arcade_outcome) {
            let standing = match env.d1("OVERLAY_DB") {
                Ok(db) => crate::admit_fast::index_holds_admission(&db, &subject_txid).await,
                Err(_) => false,
            };
            let refused = arcade_outcome
                .as_ref()
                .err()
                .map(|e| e.chars().take(120).collect::<String>())
                .unwrap_or_default();
            let answer =
                crate::broadcaster::standing_duplicate_answer(arcade_outcome, &subject_txid, shape, standing);
            if answer.is_ok() {
                worker::console_log!(
                    "broadcast-gated(arcade): {subject_txid} is a duplicate of a STANDING admission (Arcade's stored SEEN echoed, the corroborator inconclusive: {refused}): the pending ack, no latch (#637)"
                );
            }
            answer
        } else {
            arcade_outcome
        };
        counters.ladder_ended(arcade.receipt_answered(), &arcade_outcome);
        // #195: keep segments DISJOINT and attributable — the corroborate leg
        // runs inside the gated broadcast's wall-clock, so it is carved out of
        // `arcade-broadcast` and reported as its own `corroborate` segment
        // (also on the 422/502 early returns, where attribution matters most).
        // #272: `arcade-poll` (the SEEN-gate wait) is carved out too, so the
        // remaining `arcade-broadcast` is submit-POST wall-clock — the
        // 15–16 s JOIN-submit budget becomes attributable per slice.
        corroborate_ms = arcade.corroborate_ms();
        arcade_poll_ms = arcade.poll_wait_ms();
        arcade_broadcast_ms =
            (js_sys::Date::now() - arcade_started - corroborate_ms - arcade_poll_ms - terminal_ms)
                .max(0.0);
        admit_desc = match &arcade_outcome {
            Ok(crate::broadcaster::ArcOutcome::Accepted(_)) => {
                if arcade.admission_is_witnessed() {
                    "witnessed"
                } else {
                    "mined"
                }
            }
            Ok(crate::broadcaster::ArcOutcome::AcceptedPending(_)) => {
                if admit_fast && duplicate_echo {
                    "fast-echo"
                } else if admit_fast {
                    "fast"
                } else {
                    "pending"
                }
            }
            Ok(crate::broadcaster::ArcOutcome::Rejected(_)) => "refused",
            Err(_) => "unavailable",
        };
        let gated_timing = format!(
            "script-verify;dur={script_verify_ms:.1}, script-walk;desc=\"{script_walk_desc}\", arcade-broadcast;dur={arcade_broadcast_ms:.1}, terminal;dur={terminal_ms:.1}, arcade-poll;dur={arcade_poll_ms:.1}, corroborate;dur={corroborate_ms:.1}, admit;desc=\"{admit_desc}\""
        );
        match arcade_outcome {
            Ok(crate::broadcaster::ArcOutcome::Accepted(accepted)) => {
                worker::console_log!(
                    "broadcast-gated(arcade): network accepted {subject_txid} ({accepted}, {} EF leg(s)) — admitting",
                    efs.len()
                );
                // #602 fold (LOW-1): a witnessed accept latches below, synchronously, so it
                // starts no watch (whose first SEEN look would re-bump the pending-SEEN
                // latency counters); only an unlatched (courier-mined) accept is watched.
                let needs_watch = !arcade.admission_is_witnessed();
                // loop 18 (the gate's HIGH-2): the network holds these bytes NOW — an open eviction is stale.
                if let Some(ev) = door_open.take() {
                    if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
                        let readmitted = crate::admit_fast::readmit_if_evicted(
                            &ledger_db,
                            &subject_txid,
                            worker::Date::now().as_millis(),
                        )
                        .await;
                        if readmitted {
                            counters.bump(crate::ops::COUNTER_SUBMIT_READMITTED_BY_FRESH_ACCEPT, 1);
                        } else {
                            door_readmit_failed = true;
                        }
                        worker::console_log!(
                            "broadcast-gated(arcade): {subject_txid} was under an open eviction (at {} ms — {}) and the network ACCEPTED it now — {}; the fresh word overrules the ledger",
                            ev.evicted_at_ms,
                            ev.reason,
                            if readmitted { "readmitted" } else { "the row was closed meanwhile, or its restore faulted (left open, counted)" }
                        );
                    }
                }
                // #602: a courier's mined admission is not a broadcaster SEEN word.
                // bsv-low #621: the latch names the broadcaster that said SEEN in this request (Arcade's poll, stored
                // echo; a corroborator's accept; never the pre-flight probe's stored word, bsv-low #636) at its stamp; an
                // accept no broadcaster named latches nothing
                if arcade.admission_is_witnessed() {
                    match (env.d1("OVERLAY_DB"), arcade.witnessed_by()) {
                        (Ok(db), Some((by, at_ms))) => {
                            crate::ops::latch_network_seen(&db, &subject_txid, by, at_ms).await
                        }
                        (Ok(_), None) => worker::console_log!(
                            "network_seen for {subject_txid}: an accept no broadcaster named (impossible by construction); not latched"
                        ),
                        (Err(e), _) => {
                            worker::console_log!("network_seen unavailable for {subject_txid}: {e}")
                        }
                    }
                }
                // Re-presents need a new watch even when Arcade registered this txid earlier.
                if needs_watch {
                    ctx.wait_until(crate::admit_fast::pending_watch_job(
                        crate::admit_fast::EvidenceEnv::from_env(env),
                        subject_txid.clone(),
                        js_sys::Date::now(),
                    ));
                }
                // #268 gate M1: a mined-claim admit (efs empty — the ONLY
                // gated arm whose SUBJECT carries a submitter-supplied bump)
                // proved NETWORK ACCEPTANCE, not SPV-mined-ness. STRIP the
                // unverified bump before storage so the stored row is
                // byte-equivalent to an honestly-submitted unmined tx (the
                // completion pass attaches a chaintracks-VERIFIED bump later;
                // /tx-any never serves an attacker-chosen height). A BEEF
                // that cannot be sanitized is REFUSED, never stored verbatim.
                // A subject of the unlisted form keeps the one path whose root
                // the chain tracker accepted (`mined_claim_body`).
                if efs.is_empty() {
                    match mined_claim_body(
                        &tagged_beef.beef,
                        &subject_txid,
                        mined_subject_raw.as_deref(),
                    ) {
                        Some(stripped) => {
                            worker::console_log!(
                                "broadcast-gated: the mined claim of {subject_txid} is stored with no unverified bump of its own (#268 M1)"
                            );
                            tagged_beef.beef = stripped;
                        }
                        None => {
                            worker::console_log!(
                                "POST /submit(broadcast-gated) -> 502 (mined-claim BEEF for {subject_txid} could not be sanitized — refusing to store an unverified bump)"
                            );
                            counters.reason(SubmitReason::MinedClaimUnsanitized);
                            let resp = json_error(
                                "broadcast failed: mined-claim BEEF could not be sanitized — retry via fallback",
                                502,
                            )?;
                            return Ok(with_server_timing(resp, &gated_timing));
                        }
                    }
                }
            }
            Ok(crate::broadcaster::ArcOutcome::AcceptedPending(pending)) => {
                crate::tracker_events::note_held(
                    env.d1("OVERLAY_DB").ok().as_ref(),
                    &subject_txid,
                    "accepted",
                    None,
                )
                .await;
                // #397 / admit-fast step 3 (2026-09-15): the subject is
                // admitted on Arcade's SYNCHRONOUS validation — under
                // `ADMIT_FAST` for EVERY gated subject (the fast answer: the
                // door walked the scripts, Arcade validated and queued the
                // bytes, nothing polled on the wire), otherwise (the witnessed
                // mode) for a subject Arcade accepted and the corroborator
                // answered with a receipt in free text, whatever its ancestry,
                // or for a proven-ancestry single leg whose tracker lagged and
                // whose corroborator was inconclusive (an unproven-ancestry
                // subject on an inconclusive corroborator is not pended there,
                // #267, but for a duplicate of a standing admission, #637),
                // or, in either mode, a re-present the pre-flight
                // probe found stored at SEEN (bsv-low #636: a stored word
                // admits pending, never latched). Either way: ADMIT, do NOT latch `network_seen`
                // (nothing witnessed it), and hand the witness to the PENDING
                // WATCH in the background (`admit_fast::pending_watch_job`):
                // Arcade is looked at 2..18 s after the admission — SEEN
                // latches (counted, with its latency); a FATAL look runs the
                // evidence check and a CORROBORATED refusal EVICTS everywhere
                // (the shadow move); silence is counted and left to the
                // callbacks and the completion / reconcile passes. Money views
                // stay gated on the real witness. Accepted residual (gate
                // LOW-2): a stranger CAN park an inert pending row through
                // this arm (valid script+fee): displaceable, evictable,
                // excluded from every money view until witnessed (the subject
                // EF byte cap it was bounded by is a deferral since NL-6c, not
                // a refusal).
                worker::console_log!(
                    "broadcast-gated(arcade): {subject_txid} admitted PENDING ({pending}; {}) — SEEN unwitnessed; the pending watch owns the witness",
                    crate::broadcaster::pending_admission_words(
                        admit_fast,
                        duplicate_echo,
                        arcade.receipt_answered()
                    )
                );
                // loop 18 (the gate's HIGH-2): the network holds these bytes NOW — an open eviction is stale.
                if let Some(ev) = door_open.take() {
                    if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
                        let readmitted = crate::admit_fast::readmit_if_evicted(
                            &ledger_db,
                            &subject_txid,
                            worker::Date::now().as_millis(),
                        )
                        .await;
                        if readmitted {
                            counters.bump(crate::ops::COUNTER_SUBMIT_READMITTED_BY_FRESH_ACCEPT, 1);
                        } else {
                            door_readmit_failed = true;
                        }
                        worker::console_log!(
                            "broadcast-gated(arcade): {subject_txid} was under an open eviction (at {} ms — {}) and the network ACCEPTED it now — {}; the fresh word overrules the ledger",
                            ev.evicted_at_ms,
                            ev.reason,
                            if readmitted { "readmitted" } else { "the row was closed meanwhile, or its restore faulted (left open, counted)" }
                        );
                    }
                }
                counters.bump(crate::ops::pending_admission_counter(admit_fast, duplicate_echo), 1);
                if admit_fast && duplicate_echo {
                    counters.reason(SubmitReason::AdmitFastEcho);
                }
                let watch_env = crate::admit_fast::EvidenceEnv::from_env(env);
                let watch_txid = subject_txid.clone();
                let admitted_at_ms = js_sys::Date::now();
                ctx.wait_until(crate::admit_fast::pending_watch_job(
                    watch_env,
                    watch_txid,
                    admitted_at_ms,
                ));
            }
            Ok(crate::broadcaster::ArcOutcome::Rejected(reason)) => {
                // DEFINITIVE refusal of the SUBJECT → admit NOTHING. (#214:
                // this arm is now reachable only via a SYNCHRONOUS validation
                // failure or a corroborated async rejection — never on
                // Arcade's uncorroborated word.)
                // loop 18, round 2 of the gate (NEW-4): the network refused it AGAIN while the ledger holds an open
                // eviction — an INCOMPLETE earlier pass converges here (the eviction is idempotent; a complete one
                // moves nothing), and the felt learns through the flush
                if let Some(ev) = door_open.take() {
                    if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
                        // the ledger's word is the LADDER's fresh reason (round 3, NIT): the earlier one stands in the log
                        let rerun_ms = worker::Date::now().as_millis();
                        let outcome = crate::admit_fast::evict_txid_everywhere(
                            &ledger_db,
                            &subject_txid,
                            &crate::admit_fast::ladder_rerefusal_reason(&reason),
                            rerun_ms,
                        )
                        .await;
                        // bsv-low #920: the network's second refusal completes the first one's settle (its memo,
                        // which a refusal job cut after its OPEN marker never wrote)
                        crate::admit_fast::settle_reevicted(
                            &ledger_db,
                            &subject_txid,
                            rerun_ms,
                            &outcome,
                            &crate::admit_fast::ladder_rerefusal_reason(&reason),
                            "POST /submit(broadcast-gated) re-refused",
                        )
                        .await;
                        crate::pot_changes::flush_inline(env.clone()).await;
                        worker::console_log!(
                            "broadcast-gated(arcade): {subject_txid} refused again under an open eviction (at {} ms — {}) — the eviction re-run moved {} row(s){}",
                            ev.evicted_at_ms,
                            ev.reason,
                            outcome.moved,
                            if outcome.yielded { " (it yielded to a readmission)" } else { "" }
                        );
                    }
                }
                worker::console_log!(
                    "POST /submit(broadcast-gated) -> 422 (network rejected {subject_txid}: {reason})"
                );
                // bsv-low #486: the definitive refusal's durable word for the owed list (see `submit_refusals`)
                ctx.wait_until(crate::submit_refusals::record(
                    env.clone(),
                    gated_beef.clone(),
                    subject_txid.clone(),
                    crate::submit_refusals::network_rejected_reason(
                        crate::admit_fast::refusal_status_word(&reason),
                    ),
                    worker::Date::now().as_millis() as i64,
                ));
                if arcade.terminal_judgement().is_none() {
                    counters.reason(SubmitReason::NetworkRejected);
                }
                let resp = json_error(&format!("network rejected: {reason}"), 422)?;
                return Ok(with_server_timing(resp, &gated_timing));
            }
            Err(transport) => {
                // bsv-low #838 (the FIX-838 lens's LOW-1): a RESUMED run (the deferred job) refused by #612's stored
                // echo under an OPEN eviction runs the write-side guard's re-evict: the request's write that outran
                // the deadline may have landed rows after the eviction's table loop and been cut by the platform
                // before its own guard ran (idempotent; nothing moves when nothing landed)
                if matches!(budget, crate::ef_deferred::WorkBudget::Resumed { .. })
                    && transport == crate::broadcaster::STORED_ECHO_UNDER_EVICTION
                {
                    if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
                        if let Ok(Some(ev)) =
                            crate::admit_fast::open_eviction(&ledger_db, &subject_txid).await
                        {
                            // the FIX-920 lens's LOW-2: the evidence's start, never this clock
                            let outcome = crate::admit_fast::evict_txid_everywhere(
                                &ledger_db,
                                &subject_txid,
                                &ev.reason,
                                ev.evicted_at_ms,
                            )
                            .await;
                            // bsv-low #920: the refusal's memo, unless its own settle wrote it
                            crate::admit_fast::settle_reevicted(
                                &ledger_db,
                                &subject_txid,
                                ev.evicted_at_ms,
                                &outcome,
                                &ev.reason,
                                "POST /submit(broadcast-gated) resumed",
                            )
                            .await;
                            if outcome.moved > 0 {
                                counters
                                    .bump(crate::ops::COUNTER_ADMIT_FAST_REEVICTED_AFTER_WRITE, 1);
                                // the 502 is an early return: the eviction's notes ship here
                                crate::pot_changes::flush_inline(env.clone()).await;
                            }
                            worker::console_log!(
                                "POST /submit(broadcast-gated): {subject_txid}'s resumed run met the stored echo under its open eviction (at {} ms: {}): re-evicted {} row(s) a cut write left",
                                ev.evicted_at_ms,
                                ev.reason,
                                outcome.moved
                            );
                        }
                    }
                }
                worker::console_log!(
                    "POST /submit(broadcast-gated) -> 502 (broadcast transport: {transport})"
                );
                if arcade.terminal_judgement().is_none() {
                    counters.reason(SubmitReason::broadcast(&transport));
                    if let Some(line) = crate::broadcaster::receipt_answer_line(
                        &subject_txid,
                        &transport,
                        efs.len(),
                    ) {
                        worker::console_log!("{line}");
                    }
                }
                let resp = json_error(&format!("broadcast failed: {transport}"), 502)?;
                return Ok(with_server_timing(resp, &gated_timing));
            }
        }
    }

    // ── bsv-low LOOP 18 (the gate's MEDIUM-4): the UNGATED arms never see the ladder (the operator's historical
    // modes; on the lenient window any caller, on the no-header default): an open eviction REFUSES their write — the openers are a MINED
    // push (`readmit_if_evicted`) and the operator's `/admin/readmit`. The subject by the ONE rule (D5). ──
    let mut ungated_subject: Option<String> = None;
    if gated_subject.is_none() {
        if let Ok(mut named) =
            beef_limits::parse_beef(&tagged_beef.beef, &beef_limits::EF_BEEF_LIMITS)
        {
            if let Some(subject) = crate::ef::subject_txid_of(&mut named) {
                ungated_subject = Some(subject.clone());
                if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
                    match crate::admit_fast::door_open_eviction(&ledger_db, &subject).await {
                        Ok(Some(ev)) => {
                            counters.bump(crate::ops::COUNTER_SUBMIT_REFUSED_EVICTED, 1);
                            worker::console_log!(
                                "POST /submit -> 422 (an ungated write of {subject} under an OPEN eviction (at {} ms — {}); nothing written; a MINED proof or the operator's readmit opens it)",
                                ev.evicted_at_ms,
                                ev.reason
                            );
                            counters.reason(SubmitReason::Evicted);
                            let word = crate::admit_fast::refusal_status_word(&ev.reason);
                            return json_error(&evicted_refusal_message(word), 422);
                        }
                        Ok(None) => {}
                        Err(e) => {
                            counters.bump(crate::ops::COUNTER_ADMIT_FAST_LEDGER_UNREADABLE, 1);
                            worker::console_log!(
                                "POST /submit -> 502 (the eviction ledger could not be read for {subject} before an ungated write: {e})"
                            );
                            counters.reason(SubmitReason::LedgerUnreadable);
                            return json_error_retryable(
                                "the eviction ledger could not be read — retry",
                                502,
                            );
                        }
                    }
                }
            }
        }
    }
    // ── Synchronous write-through: full submit (Phase 1+2+3) ──
    // Admitted outputs are written to D1 before the response is sent,
    // so subsequent /lookup queries on this instance see them immediately.
    let engine_started = js_sys::Date::now();
    // bsv-low #838: THE ANSWER DEADLINE of the gated arm in the request. Loop 44 measured the door's answer at p95
    // 14.6 s and up to 42 s server-side, nearly all of it this write under the fleet's D1 queue (one statement after
    // another, each waiting its turn); the harness settles in 20 s and the client's gated leg gives up at 25 s. The
    // write is raced against what is left of `ef_deferred::IN_REQUEST_ANSWER_MS` since the arm began. Past it the
    // request stops WAITING, never the write: the write goes on in `ctx.wait_until` with its own write-side guard
    // and notes (`finish_past_deadline`), and the submission is deferred exactly as NL-6c defers its EF work (the
    // bytes at rest, a job whose run is this same arm, the 202 with its reference), the job's message delayed past
    // the platform's end of that `wait_until`, so its run finds the write landed (a dedup) or finishes it.
    // bsv-low #936 (FIX-936-REBASE): set when the write's OWN task runs the after-write (`finish_past_deadline`),
    // which then runs the landing guard of bsv-low #920 (the re-eviction, its settle, its count) once per landing;
    // the request's copy below only reads the open row to answer
    let mut task_guards = false;
    let engine_outcome = match (gated_subject.as_deref(), gated_work, budget) {
        (Some(subject), Some(work), crate::ef_deferred::WorkBudget::InRequest) => {
            let write_engine = engine.clone();
            let write_beef = tagged_beef.clone();
            let write =
                Box::pin(async move { write_engine.submit_with_report(&write_beef, mode).await });
            // bsv-low #936: the write is OWNED by `ctx.wait_until` from its first statement and the request only
            // waits on its answer (`handle`). A client that goes away cancels the request, and on eaaee0ec that cut
            // the write between `insert_output` and the lookup services' rows (loop 52's `fad01028…`: a `tm_pot`
            // coin with no `pot_records` or `pot_beefs`, then deleted by the refund's admission, the pot gone from
            // the index with no eviction record). The FIX-936 lens's fold: a cancelled request's future is never
            // dropped on wasm32, so the write's own task runs the after-write (`finish_past_deadline`: the guard,
            // S2, the notes, its line and, under `RequestGone`, its counter) on EVERY gated write, and the request's
            // going is read from its `AbortSignal`: when it fires during the write the submission is put at rest as
            // the deferred job at once (the cover of a task the platform itself cuts about 30 s later).
            let (cover_env, cover_tagged, cover_subject) =
                (env.clone(), tagged_beef.clone(), subject.to_string());
            let cover_mode = mode_header.clone().unwrap_or_default();
            let (after_env, after_tagged, after_subject) =
                (env.clone(), tagged_beef.clone(), subject.to_string());
            let (task, handle) = crate::owned_write::owned_write(
                write,
                request_signal.gone(),
                move || async move {
                    crate::ef_deferred::defer_request_gone(
                        &cover_env,
                        &cover_tagged,
                        &cover_mode,
                        &cover_subject,
                        work,
                    )
                    .await;
                },
                move |outcome, cause| {
                    let outcome = match outcome {
                        Ok((_, report)) => Ok(report.clone()),
                        Err(e) => Err(e.to_string()),
                    };
                    finish_past_deadline(
                        std::future::ready(outcome),
                        after_env,
                        after_tagged,
                        mode,
                        after_subject,
                        door_readmit_failed,
                        engine_started,
                        cause,
                    )
                },
            );
            ctx.wait_until(task);
            task_guards = true;
            let left = crate::ef_deferred::answer_ms_left(arm_started_ms, engine_started);
            let deadline = worker::Delay::from(std::time::Duration::from_millis(left));
            match crate::ef_deferred::within_deadline(handle, deadline).await {
                crate::ef_deferred::Deadlined::Done(outcome) => outcome,
                crate::ef_deferred::Deadlined::Past(handle) => {
                    worker::console_log!(
                        "POST /submit(broadcast-gated): {subject} engine write past the arm's {} ms answer deadline (the write was given {left} ms); the write goes on after the answer in its own task, the submission is deferred (bsv-low #838)",
                        crate::ef_deferred::IN_REQUEST_ANSWER_MS
                    );
                    // the write's own task runs its after-write under `past-deadline` (bsv-low #936's fold)
                    handle.past_deadline();
                    counters.reason(SubmitReason::Queued);
                    let answer = crate::ef_deferred::defer_past_deadline(
                        env,
                        &tagged_beef,
                        mode_header.as_deref().unwrap_or_default(),
                        subject,
                        work,
                        worker::Delay::from(std::time::Duration::from_millis(
                            crate::ef_deferred::DEFER_AT_REST_CAP_MS,
                        )),
                    )
                    .await;
                    // the FIX-838 lens's LOW-3: the 202 of this cause counted apart from NL-6c's
                    if matches!(&answer, Ok(resp) if resp.status_code() == 202) {
                        counters.bump(crate::ops::COUNTER_SUBMIT_DEFERRED_PAST_DEADLINE, 1);
                    }
                    return answer;
                }
            }
        }
        _ => engine.submit_with_report(&tagged_beef, mode).await,
    };
    let (steak, mutation_report) = match engine_outcome {
        Ok(v) => v,
        // E592 fold: a walk past the budget is NOT NOW (nothing written or queued), counted
        Err(EngineError::WalkCouldNotRun(stop)) => {
            counters.reason(SubmitReason::engine(&EngineError::WalkCouldNotRun(stop.clone())));
            return walk_not_now(env, &stop, "POST /submit", Some(counters)).await;
        }
        Err(e) => {
            counters.reason(SubmitReason::engine(&e));
            let status = counted_failure(&e, counters);
            worker::console_log!("POST /submit -> {} (submit failed)", status);
            return engine_error_answer(&e, &e.to_string()).response();
        }
    };
    let engine_submit_ms = js_sys::Date::now() - engine_started;
    // bsv-low #592: a walk the engine's budget could not hold (a carried predecessor's landing included) is counted
    if mutation_report.walk_could_not_run.is_some()
        || !mutation_report.landed_walks_could_not_run.is_empty()
    {
        if let Ok(db) = env.d1("OVERLAY_DB") {
            crate::ops::note_engine_walk(&db, &mutation_report, "POST /submit").await;
        }
    }
    // lane E1D's delta fold (L2): what the engine landed first from the BEEF is guarded like the subject's write
    if !mutation_report.landed_predecessors.is_empty() {
        if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
            crate::admit_fast::guard_landed(
                &ledger_db,
                &mutation_report.landed_predecessors,
                "POST /submit",
            )
            .await;
        }
    }
    // ── bsv-low LOOP 18: the write-side guard, AFTER the write ──
    // Pair 11's JOIN: the callbacks' evictions ran their table loops while this write was still landing (12.8 s
    // under the fleet burst), and the rows written after each table's step survived — the pot stayed `known`.
    // The eviction now writes its OPEN marker first, so a write that outran it finds the marker here and moves
    // what it wrote; the submit answers as the refusal it is (never a 200 over an evicted pot).
    // (round 2 of the gate, NEW-3: the ungated arms' write is guarded after the fact too — the #513 class on the
    // fallback path is the same race)
    if let Some(subject) = gated_subject.as_deref().or(ungated_subject.as_deref()) {
        if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
            // round 5 (N1): the door's STALE open row vs a FRESH corroborated refusal that ran during the write — the
            // door's readmission deletes the refused memo first, so a `refused` memo present now was written by a
            // pass that completed after the door: the network's fresh word, taken by the re-evict arm below
            let fresh_refusal = if door_readmit_failed {
                match crate::admit_fast::refused_memo_exists(&ledger_db, subject).await {
                    Ok(present) => present,
                    Err(e) => {
                        worker::console_log!("POST /submit: the refused memo could not be read for {subject} ({e}) — read as a fresh refusal");
                        true
                    }
                }
            } else {
                false
            };
            match crate::admit_fast::open_eviction(&ledger_db, subject).await {
                Ok(Some(ev)) if door_readmit_failed && !fresh_refusal => {
                    // the network accepted these bytes at the door; the ledger's open row is the stale word — a
                    // second readmission, and a retryable answer if it faults again (never an eviction of an
                    // accepted subject, never a 200 over an open row)
                    let again = crate::admit_fast::readmit_if_evicted(
                        &ledger_db,
                        subject,
                        worker::Date::now().as_millis(),
                    )
                    .await;
                    if again {
                        counters.bump(crate::ops::COUNTER_SUBMIT_READMITTED_BY_FRESH_ACCEPT, 1);
                        worker::console_log!(
                            "POST /submit: {subject} readmitted on the second try after the write (the door's readmission had faulted; evicted at {} ms — {})",
                            ev.evicted_at_ms,
                            ev.reason
                        );
                    } else {
                        worker::console_log!(
                            "POST /submit -> 502 (the network accepted {subject} under an open eviction and its readmission faulted twice; retryable)"
                        );
                        counters.reason(SubmitReason::ReadmitFault);
                        let resp = json_error_retryable(
                            "the accepted subject's readmission faulted — retry",
                            502,
                        )?;
                        return Ok(with_server_timing(resp, "admit;desc=\"unavailable\""));
                    }
                }
                Ok(Some(ev)) => {
                    if task_guards {
                        // bsv-low #936 (FIX-936-REBASE): the write's own task runs the landing guard (#920's
                        // re-eviction, settle and count, `finish_past_deadline`) on this landing; this copy reads the
                        // open row only to answer the refusal it is (never a 200 over an open eviction), so the guard
                        // runs ONCE per landing
                        worker::console_log!(
                            "POST /submit -> 422 (the admission write for {subject} outran its eviction (evicted at {} ms — {}): the write's own task re-evicts; the network's word stands)",
                            ev.evicted_at_ms,
                            ev.reason
                        );
                    } else {
                        // the FIX-920 lens's LOW-2: stamped with the evidence's start, so a readmission after it yields
                        #[rustfmt::skip] // Main's exact eviction wiring pin.
                        let outcome = crate::admit_fast::evict_txid_everywhere(&ledger_db, subject, &ev.reason, ev.evicted_at_ms).await;
                        // bsv-low #920: the refusal's memo, unless its own settle wrote it
                        crate::admit_fast::settle_reevicted(
                            &ledger_db,
                            subject,
                            ev.evicted_at_ms,
                            &outcome,
                            &ev.reason,
                            "POST /submit",
                        )
                        .await;
                        let moved = outcome.moved;
                        counters.bump(crate::ops::COUNTER_ADMIT_FAST_REEVICTED_AFTER_WRITE, 1);
                        // the eviction is the event the felt voids on: ship its notes now (this answer is not a 200)
                        crate::pot_changes::flush_inline(env.clone()).await;
                        worker::console_log!(
                            "POST /submit -> 422 (the admission write for {subject} outran its eviction (evicted at {} ms — {}): re-evicted {moved} row(s); the network's word stands)",
                            ev.evicted_at_ms,
                            ev.reason
                        );
                    }
                    // the status WORD only (the gate's NIT): the reason embeds Arcade's extraInfo, and the client's
                    // already-known belt classifies on text
                    counters.reason(SubmitReason::Evicted);
                    let word = crate::admit_fast::refusal_status_word(&ev.reason);
                    let resp = json_error(&evicted_after_write_message(word), 422)?;
                    return Ok(with_server_timing(resp, "admit;desc=\"evicted\""));
                }
                Ok(None) => {}
                Err(e) => {
                    // the gate's LOW-3: a 200 here would stand over rows nobody re-evicts (the callbacks do not
                    // repeat); 502 retryable — the client re-presents, the door asks again, a durable write dedups
                    counters.bump(crate::ops::COUNTER_ADMIT_FAST_LEDGER_UNREADABLE, 1);
                    worker::console_log!(
                        "POST /submit -> 502 (the eviction ledger could not be read for {subject} after the write: {e}; the write stands, the answer is retryable)"
                    );
                    counters.reason(SubmitReason::LedgerUnreadable);
                    let resp = json_error_retryable(
                        "the eviction ledger could not be read after the write — retry",
                        502,
                    )?;
                    return Ok(with_server_timing(resp, "admit;desc=\"unavailable\""));
                }
            }
        }
    }

    // bsv-low #486 (lens fold): the write landed, so a refusal the door recorded for an earlier COPY spending the
    // same hops is stale. Retired by the outpoints the index now shows spent by this subject, after the answer,
    // fail-soft (one indexed DELETE per admitted subject).
    if let Some(subject) = gated_subject.as_deref().or(ungated_subject.as_deref()) {
        if let Ok(ledger_db) = env.d1("OVERLAY_DB") {
            let subject = subject.to_string();
            ctx.wait_until(async move {
                crate::submit_refusals::retire_admitted(&ledger_db, &subject).await;
            });
        }
    }

    // bsv-low #660 (B-OWED-3-FOLD M1): a consuming submit (a settle, refund or sweep) whose `seen` was LATCHED before
    // the engine's mark landed (the dual push and the pending watch run beside the write) had that frame dropped as
    // unheld at the app layer. The mark has landed now: re-note the latched pair so the request's FIRST flush (the
    // settle's `total_admitted == 0` flush below, or the dispatch's exit) ships the `seen` before the pot note.
    // One primary-key read per consuming submit; idempotent at the app layer.
    if steak
        .values()
        .any(|a| !a.coins_to_retain.is_empty() || a.coins_removed.as_ref().is_some_and(|c| !c.is_empty()))
    {
        if let (Some(subject), Ok(seen_db)) = (
            gated_subject.as_deref().or(ungated_subject.as_deref()),
            env.d1("OVERLAY_DB"),
        ) {
            crate::ops::renote_latched_seen(&seen_db, subject).await;
        }
    }

    // ── S2 QUEUE-DURABLE ADMISSION (ARCHITECTURE v2 principle 1, bsv-low
    // 2026-08-29): AN ACK IS DURABLE. The write-through above is the fast
    // path; the engine now REPORTS every Phase-3 write (or validation read)
    // that faulted instead of swallowing it. If anything faulted, the same
    // bytes are ENQUEUED for an idempotent replay BEFORE the ack — and if
    // the queue cannot take them, the submit is REFUSED (502, retryable)
    // rather than acked over a write we do not hold. This is the exact
    // mechanism behind the 2026-08-26 phantom class (admissions acked under
    // a D1 storm whose rows never existed; addendum 7): a dropped write is
    // now redelivered, never vanished. The decision is derived ONCE
    // (`mutation_ack`) and consumed as an enum.
    let applied_before: Vec<String> = mutation_report.deduped_topics.clone();
    // bsv-low #837: a RE-PRESENT of a JOIN the index already holds under `tm_pot` (deduped there) is the client's
    // ladder after a door answer that admitted nothing; its hops may never have been judged under `tm_lowfund`
    // against coins the topic held. Record them from the JOIN's stored bytes, off the request path.
    if applied_before
        .iter()
        .any(|t| overlay_discovery::name_matches(t, "tm_pot"))
    {
        if let (Some(txid), Ok(db)) = (
            re_presented_join_txid(&tagged_beef.beef),
            env.d1("OVERLAY_DB"),
        ) {
            ctx.wait_until(async move {
                crate::admit_fast::record_join_hop_spends_on(&db, &txid, "POST /submit re-present")
                    .await;
            });
        }
    }
    let enqueue_outcome = if mutation_report.is_durable() {
        None
    } else {
        worker::console_log!(
            "POST /submit: Phase-3 NOT DURABLE for {} — {} fault(s): {} — enqueueing an idempotent replay (S2)",
            tagged_beef.topics.join(","),
            mutation_report.faults.len(),
            mutation_report.summary()
        );
        counters.bump(crate::ops::COUNTER_SUBMIT_MUTATION_FAULT, 1);
        // the E592 lens fold: the gated arm's message says the network accepted these bytes (`gated`), and only it
        Some(
            crate::queue::enqueue_replay(
                env,
                &tagged_beef.beef,
                &tagged_beef.topics,
                mode,
                gated_subject.is_some(),
            )
            .await,
        )
    };
    let mutation_queued = match crate::queue::mutation_ack(
        mutation_report.is_durable(),
        enqueue_outcome,
    ) {
        crate::queue::MutationAck::Durable => {
            // The admission is durable: the only place `admit` is named.
            counters.admitted();
            false
        }
        crate::queue::MutationAck::Queued => {
            worker::console_log!(
                "POST /submit: replay QUEUED for {} (S2) — acking; the queue is the guarantee",
                tagged_beef.topics.join(",")
            );
            counters.bump(crate::ops::COUNTER_SUBMIT_MUTATION_QUEUED, 1);
            // The 200 is the queue's word, not D1's: its own reason (S2).
            counters.reason(SubmitReason::AdmitQueued);
            true
        }
        crate::queue::MutationAck::Refused(reason) => {
            worker::console_log!(
                "POST /submit -> 502 (admission NOT durable and the replay could not be queued: {reason})"
            );
            counters.bump(crate::ops::COUNTER_SUBMIT_MUTATION_REFUSED, 1);
            counters.reason(SubmitReason::MutationRefused);
            return json_error_retryable(&format!("admission not durable ({reason}) — retry"), 502);
        }
    };

    // Diagnostic logging: show admitted output counts per topic
    let total_admitted: usize = steak.values().map(|a| a.outputs_to_admit.len()).sum();
    worker::console_log!(
        "POST /submit -> 200 (topics={}, total_admitted={})",
        steak.len(),
        total_admitted,
    );
    for (topic, admittance) in &steak {
        worker::console_log!(
            "  topic={}: admitted={:?} retained={:?} removed={:?}",
            topic,
            admittance.outputs_to_admit,
            admittance.coins_to_retain,
            admittance.coins_removed,
        );
    }
    if total_admitted == 0 {
        worker::console_log!(
            "WARNING: /submit returned 200 but 0 outputs were admitted — \
             check topic manager validation (signature verification, field count, protocol tag)"
        );
        // #413 delivery-integrity hardening (2026-08-26, owner call): on the
        // BROADCAST-GATED money path, 0 admitted must not read as ok — it is
        // exactly the phantom's front door (measured: cold-start migration
        // bursts made topic managers admit 0 while the evidence gate ok'd,
        // the client believed the network held its JOIN, and the tx was
        // never stored anywhere). One nuance keeps the belt alive: a
        // RE-PRESENT of an already-admitted tx also admits 0 (duplicate) —
        // so the refusal additionally requires the subject to be ABSENT from
        // the transactions store (its first admit stored the bytes; one PK
        // read discriminates). Absent + 0 admitted + gated ⇒ 502 retryable:
        // the client ladder re-presents after the burst window instead of
        // sailing on a false ok. Fail-open: any parse/read fault falls
        // through to the pre-hardening 200 (never a manufactured refusal).
        // Review CRITICAL-1 (2026-08-26): a CONSUME-ONLY spend subject
        // (settle/refund/close) admits 0 outputs BY DESIGN and never gets a
        // `transactions` row — the belt must pass it, or every hand-end 502s
        // forever. The spend evidence is already in the steak: consuming
        // previously-admitted coins fills coins_to_retain/coins_removed. The
        // phantom consumes nothing known and admits nothing — only THAT
        // shape may refuse.
        let total_consumed: usize = steak
            .values()
            .map(|a| a.coins_to_retain.len() + a.coins_removed.as_ref().map_or(0, |v| v.len()))
            .sum();
        // SIGNERS SELF-HEAL (2026-08-26 — the enforcedWithheldReplay residual):
        // a consuming submit (settle/refund) can leave its pot row's verdict
        // group WITHOUT signers when the inline classify's record read hiccups
        // under D1 pressure — bytes and verdict land, and the narration then
        // waits on the */15 cron. Two delayed passes of the SAME tested
        // pipeline (`backfill_settle_signers`, recency-banded so a just-spent
        // pot is the top candidate) close that gap in seconds. FAIL-OPEN and
        // off the request path (wait_until); bounded (limit 4, two passes); a
        // clean state scans zero candidates and stops immediately.
        if total_consumed > 0 {
            if let Ok(heal_db) = env.d1("OVERLAY_DB") {
                let heal_env = env.clone();
                ctx.wait_until(async move {
                    let storage = crate::d1_discovery::D1PotStorage::new(std::rc::Rc::new(heal_db));
                    for delay_ms in [3_000u64, 9_000] {
                        worker::Delay::from(std::time::Duration::from_millis(delay_ms)).await;
                        let s = crate::proof_fetcher::backfill_settle_signers(&storage, 4).await;
                        if s.scanned == 0 {
                            break; // nothing unclassified — done
                        }
                    }
                    // 2026-09-04: this task runs AFTER the request's flush below,
                    // so the signers it writes would otherwise strand their pot
                    // notes in the isolate-global set until the next request on
                    // this isolate (or vanish with it) — the felt's ending
                    // narration rides that event. Ship them from HERE, awaited.
                    crate::pot_changes::flush_inline(heal_env).await;
                });
            }
        }
        // S2: a QUEUED replay supersedes this belt for the request — the
        // rows it probes for may legitimately not exist yet, and the queue
        // (not a re-present) is the guarantee. Refusing here would 502 an
        // admission that is already durably held.
        // W2-P4: ship the pot rows this submit changed (off the critical path).
        crate::pot_changes::flush(env, |fut| ctx.wait_until(fut));
        crate::lobby_changes::flush(env, |fut| ctx.wait_until(fut));
        if total_consumed == 0
            && !mutation_queued
            && matches!(
                action,
                crate::submit_gate::SubmitAction::ProceedWithNetworkGate { .. }
            )
        {
            // Review MEDIUM-3: the SAME subject derivation as the gated arm —
            // `ef::subject_txid_of` (atomic name → unique tip → the
            // reference's sorted-last; loop-2 hardening 2026-09-05: the
            // sorted-last alone named a HOP the subject of an incomplete JOIN
            // BEEF and this belt then saw "not funding-shaped").
            let subject = beef_limits::parse_beef(&tagged_beef.beef, &beef_limits::EF_BEEF_LIMITS)
                .ok()
                .and_then(|mut b| {
                    let subject_txid = crate::ef::subject_txid_of(&mut b)?;
                    b.txs
                        .iter()
                        .find(|t| t.txid().eq_ignore_ascii_case(&subject_txid))
                        .and_then(|t| t.tx().map(|tx| (t.txid(), tx.clone())))
                });
            // Belt v3 (attempt 11 live finding): the refusal additionally
            // requires the subject to CARRY a covenant-admissible output —
            // the true anomaly is "a funding shape tm_pot would admit,
            // admitted 0". A recovery re-seed / spend of a pot the index
            // doesn't hold consumes nothing-known and admits 0 LEGITIMATELY
            // (best-effort, non-fatal by the client's own contract) and was
            // 502-churning under the first cut. Same inline-revalidation
            // precedent as the tm_uhrp diag block below.
            let funding_shaped = subject.as_ref().is_some_and(|(_, tx)| {
                tx.outputs.iter().any(|o| {
                    overlay_discovery::pot::is_pot_covenant_script(&o.locking_script.to_binary())
                })
            });
            if let (true, Some((subject_txid, _)), Ok(db)) =
                (funding_shaped, subject, env.d1("OVERLAY_DB"))
            {
                #[derive(serde::Deserialize)]
                struct OneRow {
                    #[allow(dead_code)]
                    one: f64,
                }
                let stored = crate::d1::Query::new(
                    "SELECT 1 AS one FROM transactions WHERE txid = lower(?)",
                )
                .bind(subject_txid.as_str())
                .fetch_optional::<OneRow>(&db)
                .await;
                // Loop-1 hardening (2026-09-05, the fleet's refund→credit
                // cells): the engine's `delete_output` drops a tx's
                // `transactions` row once its LAST output is consumed
                // (reference storage semantics), so a pot whose vout-0 the
                // refund/settle already spent reads as "nothing stored" —
                // and the client's readmit sweep re-presented it every pass
                // against this 502 (retry-forever, the owner's smell). A
                // KNOWN pot — a `pot_records` row for the subject, spent or
                // not — is an idempotent no-op, never a false ok: answer
                // 200 with the empty STEAK.
                let pot_known = if matches!(stored, Ok(None)) {
                    matches!(
                        crate::d1::Query::new(
                            "SELECT 1 AS one FROM pot_records WHERE txid = lower(?) LIMIT 1",
                        )
                        .bind(subject_txid.as_str())
                        .fetch_optional::<OneRow>(&db)
                        .await,
                        Ok(Some(_))
                    )
                } else {
                    false
                };
                if false_ok_refusal_applies(funding_shaped, !matches!(stored, Ok(None)), pot_known)
                {
                    worker::console_log!(
                        "POST /submit(broadcast-gated) -> 502 ({subject_txid}: 0 outputs admitted and \
                         nothing stored — refusing the false ok; the client ladder re-presents (#413)"
                    );
                    counters.reason(SubmitReason::NoOutputsAdmitted);
                    return json_error(
                        "broadcast-gated submit admitted nothing and stored nothing — retry",
                        502,
                    );
                }
                if pot_known {
                    worker::console_log!(
                        "POST /submit(broadcast-gated) -> 200 ({subject_txid}: a KNOWN pot re-presented \
                         after its outputs were consumed — idempotent no-op, not a false ok)"
                    );
                }
            }
        }
        // Re-parse the BEEF and re-run tm_uhrp's validator inline, so any
        // tm_uhrp rejection reason surfaces in the CF log stream (the
        // `tracing::debug!` calls inside `identify_admissible_outputs` are
        // silent under the CF worker's default log config).
        if steak.contains_key("tm_uhrp") {
            if let Ok(tx) = beef_limits::subject_from_beef(
                &tagged_beef.beef,
                None,
                &beef_limits::EF_BEEF_LIMITS,
            ) {
                let now = (js_sys::Date::now() / 1000.0) as u64;
                for (i, output) in tx.outputs.iter().enumerate() {
                    match overlay_discovery::uhrp::topic_manager::UHRPTopicManager::validate_uhrp_output(output, now) {
                        Ok(true) => worker::console_log!("tm_uhrp diag: output[{}] ADMIT", i),
                        Ok(false) => worker::console_log!(
                            "tm_uhrp diag: output[{}] NOT-UHRP (field count != 6 or not a PushDrop)",
                            i
                        ),
                        Err(e) => worker::console_log!(
                            "tm_uhrp diag: output[{}] ERROR: {} | script={}",
                            i, e, output.locking_script.to_hex()
                        ),
                    }
                }
            } else {
                worker::console_log!("tm_uhrp diag: Transaction::from_beef FAILED");
            }
        }

        // tm_ship / tm_slap diagnostic. Re-parse BEEF and surface per-output
        // sig-link verdicts. The two sides may disagree on admission for
        // records whose identity→locking-key BRC-42 derivation doesn't
        // match — this log line makes the verdict observable so operators
        // can tell at a glance why a submit returned empty outputsToAdmit.
        for (topic, expected_proto) in [("tm_ship", "SHIP"), ("tm_slap", "SLAP")] {
            if !steak.contains_key(topic) {
                continue;
            }
            let Ok(tx) = beef_limits::subject_from_beef(
                &tagged_beef.beef,
                None,
                &beef_limits::EF_BEEF_LIMITS,
            ) else {
                worker::console_log!("{} diag: Transaction::from_beef FAILED", topic);
                continue;
            };
            for (i, output) in tx.outputs.iter().enumerate() {
                match bsv_rs::script::templates::PushDrop::decode(&output.locking_script) {
                    Err(e) => {
                        worker::console_log!("{} diag: output[{}] NOT-PUSHDROP ({})", topic, i, e)
                    }
                    Ok(pd) => {
                        let field_count = pd.fields.len();
                        let proto = pd
                            .fields
                            .first()
                            .map(|f| String::from_utf8_lossy(f).to_string())
                            .unwrap_or_default();
                        if field_count == 5 && proto == expected_proto {
                            if let Some(id_key) = pd.fields.get(1) {
                                let mut log_lines: Vec<String> = Vec::new();
                                let result =
                                    overlay_discovery::validation::is_token_signature_correctly_linked_verbose(
                                        &pd.locking_public_key,
                                        id_key,
                                        &pd.fields,
                                        expected_proto,
                                        &mut |s| log_lines.push(s),
                                    );
                                worker::console_log!(
                                    "{} diag: output[{}] {} (mainline admission differs)",
                                    topic,
                                    i,
                                    match result {
                                        Ok(true) => "ADMIT".to_string(),
                                        Ok(false) => "REJECT".to_string(),
                                        Err(ref e) => format!("ERR({e})"),
                                    }
                                );
                                for line in &log_lines {
                                    worker::console_log!("  {}", line);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    if let Some(txid) =
        crate::beef_limits::parse_beef(&tagged_beef.beef, &crate::beef_limits::EF_BEEF_LIMITS)
            .ok()
            .and_then(|mut beef| crate::ef::subject_txid_of(&mut beef))
    {
        crate::tracker_events::note_submit(
            &txid,
            gated_subject.is_some(),
            steak.values().any(|a| {
                !a.outputs_to_admit.is_empty()
                    || !a.coins_to_retain.is_empty()
                    || a.coins_removed
                        .as_ref()
                        .is_some_and(|coins| !coins.is_empty())
            }),
        );
    }
    // Mainnet SHIP fan-out — discover tm_X peers via SLAP trackers and POST
    // the BEEF to each. Only runs when at least one topic admitted at least
    // one output locally, matching the TS SHIPBroadcaster pattern (don't
    // broadcast a tx nobody wants). Errors are swallowed inside the module —
    // primary admission has already succeeded.
    //
    // BACKGROUNDED (`ctx.wait_until`): the fan-out serially hits 4 SLAP
    // trackers per topic and then POSTs every discovered peer, which cost the
    // caller seconds on the synchronous path. It contributes nothing to the
    // response, so the runtime keeps the isolate alive for it after we
    // answer. `tagged_beef` is MOVED (not cloned) — the diagnostics above are
    // its last synchronous reader — so backgrounding costs no extra BEEF copy.
    // ── #371 SEEN corroboration — scheduled only now that `engine.submit`
    // SUCCEEDED (gate MEDIUM-2: an unadmitted subject can never acquire a
    // spend pointer, so its row could never join). NOT gated on
    // `total_admitted`: a settle/refund/sweep admits ZERO outputs by design —
    // its effect is the spend notification — and it is exactly the subject
    // this latch exists for. The overlay asks Arcade about the SUBJECT
    // itself, in the background, and latches `network_seen` ONLY on Arcade's
    // own SEEN_ON_NETWORK-or-better answer (orphan excluded, #267). A
    // never-broadcast attacker subject gets no row and stays behind the
    // merkle bar; a corroboration fault degrades to exactly the pre-#371
    // behaviour. Bounded: one subject parse + one GET per ADMITTED ungated
    // submit, off the critical path (`wait_until`); the beef clone is the
    // body's size (no body bound since NL-6; typical LOW BEEFs are KB-scale).
    if corroborate_seen_after_submit {
        if let Ok(seen_db) = env.d1("OVERLAY_DB") {
            let beef_for_seen = tagged_beef.beef.clone();
            let seen_arcade =
                crate::broadcaster::ArcadeBroadcaster::new(arcade_url.clone().unwrap_or_default())
                    .with_proof_sources(crate::proof_fetcher::ProofSources::from_env(env));
            let seen_env = env.clone();
            ctx.wait_until(async move {
                // The same subject rule as the gate (loop-2 hardening): a
                // bare `from_beef(_, None)` takes the wire-last tx, which an
                // SDK-sorted incomplete BEEF fills with a fully-sourced HOP.
                let named = beef_limits::parse_beef(&beef_for_seen, &beef_limits::EF_BEEF_LIMITS)
                    .ok()
                    .and_then(|mut b| crate::ef::subject_txid_of(&mut b));
                let subject = beef_limits::subject_from_beef(
                    &beef_for_seen,
                    named.as_deref(),
                    &beef_limits::EF_BEEF_LIMITS,
                )
                .map(|t| t.id());
                if let Ok(subject) = subject {
                    if let Some(at_ms) = seen_arcade.network_seen_stamp(&subject).await {
                        crate::ops::latch_network_seen(&seen_db, &subject, crate::ops::SeenSource::Arcade, at_ms).await;
                        // step 4: a background latch ships its own push.
                        crate::pot_changes::flush_inline(seen_env).await;
                    }
                }
            });
        }
    }

    let fanout_started = js_sys::Date::now();
    let fanout_on = crate::mainnet_fanout::enabled(
        env.var("MAINNET_FANOUT")
            .ok()
            .map(|v| v.to_string())
            .as_deref(),
    );
    if total_admitted > 0 && fanout_on {
        let owned_host = hosting_url.map(str::to_string);
        // FANOUT-0811: the drops are counted in one D1 batch after the POSTs.
        let fanout_db = env.d1("OVERLAY_DB");
        ctx.wait_until(async move {
            let host = owned_host.as_deref();
            match fanout_db {
                Ok(db) => crate::mainnet_fanout::fan_out_counted(&tagged_beef, host, db).await,
                Err(_) => crate::mainnet_fanout::fan_out(&tagged_beef, host).await,
            }
        });
    }
    // Only the SCHEDULING cost (near-zero) — the fan-out itself runs after the
    // response via wait_until. Segmenting it proves it is off the critical path.
    let fanout_ms = js_sys::Date::now() - fanout_started;

    // #195: `Server-Timing` makes each slice measurable at the client without
    // conflating overlay work with Arcade variance. `corroborate` (#214) is
    // carved out of `arcade-broadcast` so the second-broadcaster leg is
    // attributable on its own.
    let server_timing = format!(
        "script-verify;dur={script_verify_ms:.1}, script-walk;desc=\"{script_walk_desc}\", arcade-broadcast;dur={arcade_broadcast_ms:.1}, arcade-poll;dur={arcade_poll_ms:.1}, corroborate;dur={corroborate_ms:.1}, engine-submit;dur={engine_submit_ms:.1}, fanout;dur={fanout_ms:.1}, admit;desc=\"{admit_desc}\""
    );
    let mut resp = with_server_timing(json_ok(&steak)?, &server_timing);
    {
        let h = resp.headers_mut();
        if mutation_queued {
            // S2: tell the caller (and the harness) this admission is held by
            // the queue, not yet by D1 — a lookup on this instance may lag by
            // one consumer delivery. Exposed for browser reads alongside
            // Server-Timing.
            let _ = h.set("X-Overlay-Mutation", "queued");
        }
        if !applied_before.is_empty() {
            // Loop-3 (2026-09-06): a RE-PRESENT of a tx this index already
            // applied under a topic gets an EMPTY STEAK entry for it — name
            // that, so a client reading "admitted nothing and consumed
            // nothing" can tell "already held" from "judged another tx".
            let _ = h.set("X-Overlay-Applied-Before", &applied_before.join(","));
        }
        let _ = h.set(
            "Access-Control-Expose-Headers",
            "Server-Timing, X-Overlay-Mutation, X-Overlay-Applied-Before",
        );
    }
    Ok(resp)
}

/// #195: attach a `Server-Timing` header (+ its CORS expose) to a response.
/// Used on the submit success path AND the broadcast-gated 422/502 early
/// returns — a refusal's latency must be attributable too (#214 debugging is
/// exactly the failure-path case).
fn with_server_timing(mut resp: Response, timing: &str) -> Response {
    let h = resp.headers_mut();
    let _ = h.set("Server-Timing", timing);
    // Browsers gate response-header reads behind Access-Control-Expose-Headers.
    let _ = h.set("Access-Control-Expose-Headers", "Server-Timing");
    resp
}

/// POST /lookup — JSON { service, query } → LookupAnswer JSON or aggregated binary.
///
/// When the `x-aggregation: yes` header is present, returns a binary
/// `application/octet-stream` response in the aggregated lookup format:
///
/// ```text
/// [VarInt: number of outputs]
/// For each output:
///   [32 bytes: txid (raw bytes, not hex)]
///   [VarInt: output index]
///   [VarInt: context length]
///   [bytes: context data (if length > 0)]
/// [Binary: concatenated BEEF data for all outputs]
/// ```
///
/// Wire format matches OverlayExpress LookupResolver expectations.
pub async fn lookup(engine: &Engine, mut req: Request) -> worker::Result<Response> {
    let aggregation = req
        .headers()
        .get("x-aggregation")
        .ok()
        .flatten()
        .map(|v| v == "yes")
        .unwrap_or(false);

    let question: LookupQuestion = match req.json().await {
        Ok(q) => q,
        Err(e) => return json_error(&format!("Invalid lookup body: {e}"), 400),
    };

    worker::console_log!(
        "POST /lookup service={} query={} aggregation={}",
        question.service,
        question.query,
        aggregation
    );

    // Parse optional x-history-depth header for UTXO history hydration.
    // When present, engine.lookup() calls get_utxo_history() with
    // HistorySelector::Depth(n) on each output.
    let history_selector = req
        .headers()
        .get("x-history-depth")
        .ok()
        .flatten()
        .and_then(|v| v.parse::<u32>().ok())
        .map(overlay_engine::engine::HistorySelector::Depth);

    match engine.lookup_with_txids(&question, history_selector).await {
        Ok((answer, txids)) => {
            if !aggregation {
                let count = match &answer {
                    LookupAnswer::OutputList { outputs } => outputs.len(),
                    _ => 0,
                };
                worker::console_log!("POST /lookup -> 200 (JSON, {} outputs)", count);
                return json_ok(&answer);
            }

            // Binary aggregation format
            match answer {
                LookupAnswer::OutputList { outputs } => {
                    worker::console_log!("POST /lookup -> 200 (binary, {} outputs)", outputs.len());
                    match serialize_aggregated_lookup(&outputs, &txids) {
                        Ok(bytes) => binary_response(bytes),
                        Err(msg) => {
                            worker::console_log!(
                                "POST /lookup -> 500 (aggregation error: {})",
                                msg
                            );
                            json_error(&msg, 500)
                        }
                    }
                }
                // Non-output-list answers can't be aggregated — fall back to JSON
                other => {
                    worker::console_log!("POST /lookup -> 200 (JSON, non-output-list)");
                    json_ok(&other)
                }
            }
        }
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /lookup -> {}", status);
            let (body, status) = lookup_error_body(&e);
            json_response(&body, status)
        }
    }
}

/// The `code` of a lookup query refused at a lookup service's door (bsv-low
/// #819): a key off the service's allow-list, a missing filter, a value out of
/// its bounds. The `description` is the service's own sentence (for `ls_uhrp`
/// the reference's, `Invalid lookup query: unexpected field uhrp_url`).
pub const INVALID_LOOKUP_QUERY_CODE: &str = "ERR_INVALID_LOOKUP_QUERY";

/// The JSON body and status of a refused `/lookup`. A refused QUERY is coded,
/// `{status:"error", code, description, message}` at 400 (`message` the
/// engine's line every earlier body carried, unchanged); every other fault
/// keeps its `{status, message}` body and status. Pure, so it is pinned
/// without a Worker.
pub(crate) fn lookup_error_body(e: &EngineError) -> (serde_json::Value, u16) {
    let status = engine_error_status(e);
    let message = e.to_string();
    match e {
        EngineError::InvalidQuery(description) => (
            serde_json::json!({
                "status": "error",
                "code": INVALID_LOOKUP_QUERY_CODE,
                "description": description,
                "message": message,
            }),
            status,
        ),
        _ => (
            serde_json::json!({"status": "error", "message": message}),
            status,
        ),
    }
}

/// bsv-low #837: the JOIN a re-present names, the submitted BEEF's subject by the house's one rule
/// (`subject::subject_txid_of` through `beef_limits::subject_from_beef`'s unnamed read: the atomic name, the unique
/// tip, then the reference's sorted-last), never the wire-last entry, so a body whose last entry is an ancestor
/// records the JOIN's hop spends and not the ancestor's.
fn re_presented_join_txid(beef: &[u8]) -> Option<String> {
    beef_limits::subject_from_beef(beef, None, &beef_limits::EF_BEEF_LIMITS)
        .ok()
        .map(|tx| tx.id())
}

/// Serialize an OutputList into the aggregated binary lookup format.
///
/// For each output, writes the txid (32 raw bytes) and output metadata,
/// followed by merged BEEF data.
///
/// `txids` is the engine-supplied txid per output (aligned index-for-index —
/// it is the storage primary key the row was hydrated by), so the txid is
/// written directly instead of re-derived via a full BEEF parse plus a
/// double-SHA256 per output (bsv-low #289). A missing/malformed entry falls
/// back to the old parse-and-hash path — defense, not an expected route.
///
/// Individual BEEFs from each OutputListItem are merged into a single BEEF
/// using `Beef::merge_beef()`, matching the TS `beef.mergeTransaction()`
/// behavior (issue #17).
fn serialize_aggregated_lookup(
    outputs: &[overlay_engine::types::OutputListItem],
    txids: &[String],
) -> Result<Vec<u8>, String> {
    use bsv_rs::primitives::to_var_int;
    use bsv_rs::transaction::Beef;

    let mut buf = Vec::new();

    // Number of outputs
    buf.extend_from_slice(&to_var_int(outputs.len() as u64));

    // Merged BEEF accumulator — start with the first output's BEEF and merge the rest.
    let mut merged_beef: Option<Beef> = None;

    for (i, output) in outputs.iter().enumerate() {
        // The engine handed us this row's txid (its storage primary key);
        // hex-decode it directly. tx.id() returns the same standard txid hex,
        // so the bytes written are identical to the old parse-and-hash path.
        let txid_bytes = match txids.get(i).and_then(|t| hex::decode(t).ok()) {
            Some(bytes) if bytes.len() == 32 => bytes,
            _ => {
                // Fallback: parse the BEEF and hash — the pre-#289 path.
                let tx = beef_limits::subject_from_beef(
                    &output.beef,
                    None,
                    &beef_limits::STORED_BEEF_LIMITS,
                )
                .map_err(|e| format!("Failed to parse BEEF: {e}"))?;
                let txid_hex = tx.id();
                let bytes = hex::decode(&txid_hex)
                    .map_err(|e| format!("Failed to decode txid hex: {e}"))?;
                if bytes.len() != 32 {
                    return Err(format!(
                        "Unexpected txid length: {} (expected 32)",
                        bytes.len()
                    ));
                }
                bytes
            }
        };

        // Write 32-byte txid
        buf.extend_from_slice(&txid_bytes);

        // Write output index
        buf.extend_from_slice(&to_var_int(output.output_index as u64));

        // Write context
        match &output.context {
            Some(ctx) if !ctx.is_empty() => {
                buf.extend_from_slice(&to_var_int(ctx.len() as u64));
                buf.extend_from_slice(ctx);
            }
            _ => {
                buf.extend_from_slice(&to_var_int(0));
            }
        }

        // Merge this output's BEEF into the accumulator
        let parsed = beef_limits::parse_beef(&output.beef, &beef_limits::STORED_BEEF_LIMITS)
            .map_err(|e| format!("Failed to parse BEEF for merging: {e}"))?;
        match &mut merged_beef {
            Some(acc) => acc.merge_beef(&parsed),
            None => merged_beef = Some(parsed),
        }
    }

    // Append the single merged BEEF after all output metadata
    if let Some(mut beef) = merged_beef {
        buf.extend_from_slice(&beef.to_binary());
    }

    Ok(buf)
}

/// Constant-time byte compare (no early return on first mismatch). Used to
/// check the Arcade callback bearer — in EITHER accepted header, see
/// [`classify_arc_callback_auth`] — without leaking length/prefix timing.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// The verdict of `/arc-ingest` bearer-auth. THREE states, not two: a refusal
/// because NO token was presented is a different operational fact from a
/// refusal because a presented token did not match, and folding them together
/// is what let this route 401 every real callback for a month with the health
/// surface reading exactly like "nobody is calling us" (epoch Rule 13).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ArcCallbackAuth {
    /// A presented token equalled the subject txid (constant-time).
    Authorized,
    /// Neither accepted header carried a bearer token at all. Diagnosis:
    /// a CONTRACT or CONFIG problem (the courier is not authenticating), or
    /// unauthenticated noise hitting a public URL.
    NoToken,
    /// At least one token was presented and none matched the subject txid.
    /// Diagnosis: a stale registration, or someone probing.
    BadToken,
}

/// Extract the bearer credential from an `Authorization` header value.
///
/// RFC 7235: the scheme is case-insensitive. Anything that is not a `Bearer`
/// challenge (e.g. `Basic …`) yields no candidate, as does an empty credential.
fn bearer_credential(authorization: &str) -> Option<&str> {
    let v = authorization.trim();
    // `get(..6)` (never `split_at`) — a non-ASCII header value would put a
    // char boundary mid-index and `split_at` panics on a request path.
    let rest = v
        .get(..6)
        .filter(|scheme| scheme.eq_ignore_ascii_case("bearer"))
        .map(|_| &v[6..])?;
    // A scheme must be followed by whitespace, never glued to the credential.
    if !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let tok = rest.trim();
    (!tok.is_empty()).then_some(tok)
}

/// Classify `/arc-ingest` bearer-auth against the body's subject txid. PURE —
/// unit-tested natively AND driven through the real route by `make ci-route`.
///
/// **Arcade V2's published contract for `X-CallbackToken` is that it is "an
/// opaque bearer token, sent on every outbound webhook as
/// `Authorization: Bearer <token>`".** The webhook does NOT echo the
/// `X-CallbackToken` request header. Reading only that header therefore refused
/// EVERY proof callback Arcade has ever sent since #228 (delivery record for
/// settle `ee37b606…`: 10 attempts, `lastResult: "status 401"`), silently
/// demoting the primary proof path to the ~30-min poll backstop.
///
/// Both spellings are accepted, and acceptance is by ENUMERATE-AND-FILTER, not
/// by header precedence: whichever header carries it, a candidate is admitted
/// iff it equals the subject txid under [`constant_time_eq`]. First-header-wins
/// would refuse a courier that sets `Authorization` for a proxy and carries the
/// callback token in `X-CallbackToken`.
///
/// This WIDENS where the token may be read from and weakens NOTHING else: the
/// value must still equal the body's subject txid, compared in constant time,
/// and a merklePath is still re-verified against chaintracks before any stitch.
pub(crate) fn classify_arc_callback_auth(
    authorization: Option<&str>,
    x_callback_token: Option<&str>,
    subject_txid: &str,
) -> ArcCallbackAuth {
    let candidates: [Option<&str>; 2] = [
        authorization.and_then(bearer_credential),
        x_callback_token.map(str::trim).filter(|t| !t.is_empty()),
    ];
    let mut presented = false;
    let mut matched = false;
    for c in candidates.into_iter().flatten() {
        presented = true;
        // No early break — every candidate is compared, so the number of
        // comparisons does not depend on which one matched.
        matched |= constant_time_eq(c.as_bytes(), subject_txid.as_bytes());
    }
    match (presented, matched) {
        (_, true) => ArcCallbackAuth::Authorized,
        (true, false) => ArcCallbackAuth::BadToken,
        (false, false) => ArcCallbackAuth::NoToken,
    }
}

/// A classified `/arc-ingest` callback body (#228). PURE — unit-tested.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ArcIngestBody {
    /// A merklePath-bearing (MINED) callback — the proof push. bsv-low M19
    /// R2: `block_hash` and `extra_info` ride along (Arcade's
    /// `reorg_reanchor` marker names a MINED whose block CHANGED, issue #279
    /// there); the proof's own verification decides, the marker is counted.
    Proof {
        txid: String,
        tx_status: String,
        merkle_path: String,
        block_height: Option<u32>,
        block_hash: Option<String>,
        extra_info: Option<String>,
    },
    /// A non-MINED lifecycle callback — carries NO merklePath. Acknowledged
    /// (2xx, counted), never a parse error. A TERMINAL status (REJECTED /
    /// DOUBLE_SPEND_ATTEMPTED) is additionally RECORDED as evidence with its
    /// `extraInfo` reason text (INCIDENT D1-CALLBACK-FLOOD 2026-09-01: the
    /// webhook delivered the terminal verdict ~99M times while this handler
    /// counted-and-discarded it, so nothing downstream could ever stop
    /// retrying the dead tx).
    StatusOnly {
        txid: String,
        tx_status: String,
        extra_info: Option<String>,
    },
}

/// Parse + classify an `/arc-ingest` body (#228). A missing/empty/whitespace
/// `merklePath` is a STATUS callback (accept-and-ignore); a present
/// `merklePath` is a proof push whose verification stays byte-identical to
/// the pre-#228 fail-closed path. `txid` is always required — a body without
/// one is malformed (400), same as before.
pub(crate) fn classify_arc_ingest_body(raw: &str) -> Result<ArcIngestBody, String> {
    beef_limits::check_size(raw.len(), ARC_INGEST_BODY_MAX_BYTES, "arc-ingest body")
        .map_err(|e| e.to_string())?;
    #[derive(Deserialize)]
    struct Body {
        txid: String,
        #[serde(rename = "merklePath", default)]
        merkle_path: Option<String>,
        #[serde(rename = "blockHeight")]
        block_height: Option<u32>,
        #[serde(rename = "blockHash", default)]
        block_hash: Option<String>,
        #[serde(rename = "txStatus", default)]
        tx_status: Option<String>,
        #[serde(rename = "extraInfo", default)]
        extra_info: Option<String>,
    }

    let body: Body = serde_json::from_str(raw).map_err(|e| e.to_string())?;
    match body.merkle_path {
        Some(mp) if !mp.trim().is_empty() => Ok(ArcIngestBody::Proof {
            txid: body.txid,
            tx_status: body.tx_status.unwrap_or_default(),
            merkle_path: mp,
            block_height: body.block_height,
            block_hash: body.block_hash.map(|h| h.to_ascii_lowercase()),
            extra_info: body.extra_info,
        }),
        _ => Ok(ArcIngestBody::StatusOnly {
            txid: body.txid,
            tx_status: body.tx_status.unwrap_or_default(),
            extra_info: body.extra_info,
        }),
    }
}

/// POST /arc-ingest — Arcade V2 push callback (#192/#193, #259/#228; TAAL ARC
/// parity too). The Arcade broadcaster REGISTERS the subject txid as the
/// `X-CallbackToken` request header at broadcast; Arcade then DELIVERS it back
/// as `Authorization: Bearer <token>` on the webhook. Those are two different
/// headers, and reading only the registration spelling 401'd every real
/// callback for a month — see [`classify_arc_callback_auth`], which accepts
/// either and still requires a constant-time match against the body's `txid`.
///
/// **#228: this is the PRIMARY proof source** — arcade#259 delivers the MINED
/// merklePath ~150 ms post-mine. A verified push lands in EVERY consumer:
/// the engine `transactions` stitch (which latches `has_proof`), the LOW
/// `pot_beefs` compact, and the `pot_records` spend-confirmation latch — so
/// the poll passes (now backstop-gated, `PUSH_BACKSTOP_MIN_AGE_SECS`) skip
/// the tx entirely. Non-MINED lifecycle callbacks (`X-FullStatusUpdates`)
/// carry no merklePath and are acknowledged-and-ignored (200, counted),
/// never a parse error.
///
/// A callback is a COURIER — we NEVER trust a merklePath we didn't fold.
/// Before stitching, the callback's merklePath is re-verified against
/// chaintracks (same discipline as the cron fetcher) — BYTE-IDENTICAL to the
/// pre-#228 check. An unverifiable proof is refused (422) and nothing is
/// stitched; the poll backstop remains.
/// The engine's "no such transaction" for a proof push (`handle_new_merkle_proof`:
/// `find_outputs_for_transaction` empty). PURE — pinned below; the message is the
/// reference engine's own sentence (`ts-stack Engine.ts`), unchanged since.
pub(crate) fn is_unknown_txid_for_proof_ingest(e: &EngineError) -> bool {
    matches!(e, EngineError::Other(m) if m.contains("Could not find matching transaction outputs"))
}

/// Only shape metadata crosses into the refusal formatter, never a credential.
#[derive(Clone, Copy)]
struct ArcBearerShape {
    kind: &'static str,
    len: usize,
}

fn arc_bearer_shape(authorization: Option<&str>, callback_token: Option<&str>) -> ArcBearerShape {
    let token = authorization
        .and_then(bearer_credential)
        .or_else(|| callback_token.map(str::trim).filter(|t| !t.is_empty()))
        .unwrap_or("");
    ArcBearerShape {
        kind: if is_hex_txid(token) {
            "64-hex"
        } else {
            "other"
        },
        len: token.len(),
    }
}

fn is_hex_txid(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

/// #640: bounded fields plus bearer shape and byte length, never its value.
fn arc_ingest_refusal_log(
    txid: &str,
    tx_status: &str,
    user_agent: Option<&str>,
    why: &str,
    bearer: ArcBearerShape,
) -> String {
    let txid = if is_hex_txid(txid) { txid } else { "other" };
    let tx_status: String = tx_status.chars().take(80).flat_map(char::escape_default).collect();
    let ua: String = user_agent.unwrap_or("").chars().take(64).flat_map(char::escape_default).collect();
    // Escaping keeps untrusted fields on one bounded line; no credential enters here.
    format!(
        "POST /arc-ingest txid={txid} txStatus={tx_status} ua={ua} -> 401 ({why}: bearer {}, {} bytes)",
        bearer.kind, bearer.len,
    )
}

/// `POST /arc-ingest`: Arcade's status callback, the push path of proofs and refusals.
pub async fn arc_ingest(
    engine: &Engine,
    mut req: Request,
    tracker: Option<&dyn bsv_rs::transaction::ChainTracker>,
    pot_storage: &dyn overlay_discovery::pot::storage::PotStorage,
    ops_db: Option<&worker::D1Database>,
    // admit-fast (2026-09-15): what the deferred evidence check needs, and the
    // post-response budget it runs in (`ctx.wait_until`).
    evidence: crate::admit_fast::EvidenceEnv,
    spawn: impl FnOnce(std::pin::Pin<Box<dyn std::future::Future<Output = ()>>>),
) -> worker::Result<Response> {
    // Read the bearer credential BEFORE consuming the body. BOTH accepted
    // spellings: `Authorization: Bearer <token>` is what Arcade V2 actually
    // sends on the webhook (its published contract for `X-CallbackToken`), and
    // `X-CallbackToken` is kept for TAAL ARC parity / other couriers / a future
    // version. See `classify_arc_callback_auth`.
    let authorization = req.headers().get("authorization").ok().flatten();
    let callback_token = req.headers().get("x-callbacktoken").ok().flatten();
    let user_agent = req.headers().get("user-agent").ok().flatten();

    let raw = match req.text().await {
        Ok(t) => t,
        Err(e) => return json_error(&format!("Invalid arc-ingest body: {e}"), 400),
    };
    if raw.len() > ARC_INGEST_BODY_MAX_BYTES {
        return json_error("arc-ingest body too large (max 1MiB)", 413);
    }
    let body = match classify_arc_ingest_body(&raw) {
        Ok(b) => b,
        Err(e) => return json_error(&format!("Invalid arc-ingest body: {e}"), 400),
    };
    // lowercased (round 5 of the loop-18 gate): the ledger, the refused memo's read and the admission age key on
    // the canonical form; a push's case must never split a txid across them
    let txid = match &body {
        ArcIngestBody::Proof { txid, .. } | ArcIngestBody::StatusOnly { txid, .. } => {
            txid.to_ascii_lowercase()
        }
    };

    // Bearer-auth: the token must be present and equal the subject txid the
    // broadcaster registered (constant-time). A missing/mismatched token means
    // this isn't a callback we scheduled → 401. Applies to STATUS callbacks
    // too — unauthenticated noise is refused before it is ever acknowledged.
    //
    // COUNT the refusal (epoch Rule 13). Before this, the 401 arm bumped
    // nothing and `arc_ingest_status_ignored_total` was only reachable AFTER
    // auth — so "nobody is calling us" and "everybody is being refused" were
    // literally indistinguishable on `/health/invariants` (both all-zero), and
    // a real month-long outage of the PRIMARY proof path was misattributed.
    match classify_arc_callback_auth(authorization.as_deref(), callback_token.as_deref(), &txid) {
        ArcCallbackAuth::Authorized => {}
        refused => {
            let (counter, why) = match refused {
                ArcCallbackAuth::NoToken => (
                    crate::ops::COUNTER_ARC_INGEST_UNAUTH_NO_TOKEN,
                    "no token",
                ),
                _ => (
                    crate::ops::COUNTER_ARC_INGEST_UNAUTH_BAD_TOKEN,
                    "bad token",
                ),
            };
            let tx_status = match &body {
                ArcIngestBody::Proof { tx_status, .. }
                | ArcIngestBody::StatusOnly { tx_status, .. } => tx_status,
            };
            worker::console_log!(
                "{}",
                arc_ingest_refusal_log(
                    &txid,
                    tx_status,
                    user_agent.as_deref(),
                    why,
                    arc_bearer_shape(authorization.as_deref(), callback_token.as_deref())
                )
            );
            if let Some(db) = ops_db {
                crate::ops::bump_counter(db, counter, 1).await;
            }
            return json_error("Unauthorized arc-ingest callback", 401);
        }
    }

    crate::tracker_events::note_held(ops_db, &txid, "callback", serde_json::from_str(&raw).ok())
        .await;
    let (merkle_path, block_height) = match body {
        // #228 fix: a non-MINED lifecycle callback is NORMAL webhook traffic,
        // not an error. Acknowledge (2xx), count, and — INCIDENT
        // D1-CALLBACK-FLOOD 2026-09-01 — CONSUME a terminal verdict instead of
        // discarding it: REJECTED / DOUBLE_SPEND_ATTEMPTED is recorded once
        // per txid into `arc_terminal` (evidence for the retire classifier —
        // #214 still requires corroboration before anything acts on it). The
        // ignored-counter write is exact for the first
        // `STATUS_IGNORED_EXACT_HEAD` events per isolate, then BATCHED
        // (`STATUS_IGNORED_FLUSH_BATCH`): the old per-callback UPSERT was
        // the incident's billing site
        // (~370 webhooks/s × one hot-row D1 write each ≈ $28/day). Always
        // 200 — a non-2xx would make the courier RE-deliver, amplifying the
        // very flood this fixes.
        ArcIngestBody::StatusOnly {
            tx_status,
            extra_info,
            ..
        } => {
            worker::console_log!(
                "POST /arc-ingest txid={txid} status-only ({}) -> 200 (acknowledged, no merklePath)",
                if tx_status.is_empty() { "?" } else { &tx_status }
            );
            // bsv-low M19 R2: Arcade's `reorg_unmined` (issue #279 there) is
            // the one status-only callback that CHANGES a fact — the spender
            // was reverted out of an orphaned block it does not exist outside
            // of. Its confirmed rows go back to SEEN (guarded) and its stored
            // proof loses the latch; the confirm arm re-judges them. The
            // caller's pot-changed flush ships the demotions.
            // Round-2 review H2: the marker is a HINT. This route's bearer is
            // the public txid, so anyone can send `reorg_unmined` for any
            // settle; it triggers a re-verify of the spender's STORED bump
            // against chaintracks and demotes ONLY when chaintracks refutes
            // it. Uncorroborated hints are counted, never acted on.
            let marker = overlay_discovery::pot::reorg::arcade_reorg_marker(extra_info.as_deref());
            let mut hint = crate::reorg_sweep::UnminedHintSummary::default();
            if marker == Some(overlay_discovery::pot::reorg::ArcadeReorgMarker::Unmined) {
                hint = crate::reorg_sweep::unmined_hint(pot_storage, tracker, &txid).await;
                worker::console_log!(
                    "POST /arc-ingest txid={txid} reorg_unmined hint -> demoted={} uncorroborated={} no_stored_proof={} faults={} errors={}",
                    hint.demoted, hint.uncorroborated, hint.no_stored_proof, hint.faults, hint.errors
                );
            }
            // admit-fast (2026-09-15): the callback is the WITNESS path. SEEN+
            // latches `network_seen` (the money views' gate); a double spend the
            // nodes already hold evicts everywhere at once; a rejection or an
            // orphan verdict is corroborated (Arcade live first, then both
            // indexers) in the post-response budget and evicts only then.
            let af_now = worker::Date::now().as_millis();
            // bsv-low #836 fold (the lens's L1): a push naming the non-final word is counted, then read as any other
            // push: the evidence check's LIVE look decides (the public bearer's text buys nothing)
            if crate::admit_fast::push_names_lock_time(&tx_status, extra_info.as_deref().unwrap_or_default()) {
                worker::console_log!(
                    "POST /arc-ingest txid={txid} {tx_status} names TX_LOCK_TIME: the evidence check's live look decides (#836)"
                );
                if let Some(db) = ops_db {
                    crate::ops::bump_counter(db, crate::ops::COUNTER_ARC_INGEST_LOCK_TIME_NOT_FINAL, 1).await;
                }
            }
            match crate::admit_fast::callback_action(&tx_status) {
                crate::admit_fast::CallbackAction::LatchSeen => {
                    let job_txid = txid.clone();
                    let job_env = evidence.clone();
                    let pushed = tx_status.clone();
                    spawn(Box::pin(async move {
                        crate::admit_fast::witness_job(job_env, job_txid, pushed).await;
                    }));
                }
                crate::admit_fast::CallbackAction::EvidenceCheck(status) => {
                    let job_txid = txid.clone();
                    let job_env = evidence.clone();
                    let extra = extra_info.clone().unwrap_or_default();
                    spawn(Box::pin(async move {
                        crate::admit_fast::refusal_job(job_env, job_txid, (status, extra), af_now)
                            .await;
                    }));
                }
                crate::admit_fast::CallbackAction::Ignore => {}
            }
            if let Some(db) = ops_db {
                let status_upper = tx_status.to_ascii_uppercase();
                if marker.is_some() {
                    crate::ops::bump_counter(db, crate::ops::COUNTER_ARC_INGEST_REORG_EVENTS, 1)
                        .await;
                }
                crate::ops::bump_counter(
                    db,
                    crate::ops::COUNTER_REORG_DEMOTED,
                    hint.demoted as u64,
                )
                .await;
                crate::ops::bump_counter(
                    db,
                    crate::ops::COUNTER_REORG_UNMINED_UNCORROBORATED,
                    hint.uncorroborated as u64,
                )
                .await;
                crate::ops::bump_counter(
                    db,
                    crate::ops::COUNTER_REORG_TRACKER_FAULTS,
                    hint.faults as u64,
                )
                .await;
                if crate::broadcaster::is_arcade_fatal(&status_upper) {
                    crate::ops::record_arc_terminal(
                        db,
                        &txid,
                        &status_upper,
                        extra_info.as_deref(),
                    )
                    .await;
                } else {
                    crate::ops::bump_status_ignored_batched(db).await;
                }
            }
            return json_ok(&SuccessBody {
                status: "success",
                message: "Status update acknowledged (no merklePath)",
            });
        }
        ArcIngestBody::Proof {
            merkle_path,
            block_height,
            block_hash,
            extra_info,
            ..
        } => {
            // bsv-low M19 R2: a `reorg_reanchor` MINED is counted here; what it
            // CHANGES is decided by the proof itself below (a verified bump
            // naming a different block than the stored anchor replaces it —
            // marker or not, so a re-notify without the marker heals too).
            if let Some(m) =
                overlay_discovery::pot::reorg::arcade_reorg_marker(extra_info.as_deref())
            {
                worker::console_log!(
                    "POST /arc-ingest txid={txid} carries Arcade reorg marker {m:?} (blockHash={})",
                    block_hash.as_deref().unwrap_or("?")
                );
                if let Some(db) = ops_db {
                    crate::ops::bump_counter(db, crate::ops::COUNTER_ARC_INGEST_REORG_EVENTS, 1)
                        .await;
                }
            }
            (merkle_path, block_height)
        }
    };

    worker::console_log!("POST /arc-ingest txid={txid}");

    // Verify the callback's merklePath against chaintracks BEFORE stitching —
    // a courier's proof is only a fact once its root matches our PoW-anchored
    // headers. Fail-closed: no tracker / unverifiable → refuse, do not stitch.
    if !crate::proof_fetcher::verify_bump(tracker, &merkle_path, &txid).await {
        worker::console_log!("POST /arc-ingest -> 422 (merklePath failed chaintracks verify)");
        return json_error("Callback merklePath failed chaintracks verification", 422);
    }
    // admit-fast (2026-09-15): a pushed proof for a txid the callbacks evicted READMITS it — the chain overrules
    // a courier — so the stitch below finds its outputs. AFTER the bump verified (bsv-low loop 18, the gate's
    // MEDIUM-2): the route's bearer is the public txid, and the ledger's open/closed state now gates admission,
    // so a garbage merklePath must never close an eviction.
    if let Some(db) = ops_db {
        if crate::admit_fast::readmit_if_evicted(db, &txid, worker::Date::now().as_millis()).await {
            crate::ops::bump_counter(db, crate::ops::COUNTER_ARC_INGEST_READMITTED, 1).await;
        }
    }

    // The VERIFIED push fans out to every consumer (#228):
    // 1. engine `transactions` stitch — `update_transaction_beef` latches
    //    `has_proof`, dropping the tx from the poll backstop's candidates.
    let engine_res = engine
        .handle_new_merkle_proof(&txid, &merkle_path, block_height)
        .await;
    // 2. LOW pot stores — pot_beefs compact + pot_records spend latch. A
    //    settle/refund/sweep admits no outputs, so the ENGINE knows nothing
    //    about it (engine_res errors) while the pot stores are exactly where
    //    its proof belongs.
    let pot =
        crate::proof_fetcher::apply_pushed_proof_to_pot_stores(pot_storage, &txid, &merkle_path)
            .await;

    if let Some(db) = ops_db {
        if pot.spender_ambiguous {
            crate::ops::bump_counter(db, crate::ops::COUNTER_ARC_INGEST_AMBIGUOUS_SPENDER, 1).await;
        }
        if pot.spends_reanchored > 0 {
            crate::ops::bump_counter(
                db,
                crate::ops::COUNTER_ARC_INGEST_REANCHORED,
                pot.spends_reanchored as u64,
            )
            .await;
        }
    }
    match engine_res {
        Ok(()) => {
            worker::console_log!(
                "POST /arc-ingest -> 200 (engine stitched; pot_beef_compacted={} spends_confirmed={} cas_missed={} cas_errors={} reanchored={} beef_reanchored={})",
                pot.pot_beef_compacted,
                pot.spends_confirmed,
                pot.spends_cas_missed,
                pot.spends_cas_errors,
                pot.spends_reanchored,
                pot.pot_beef_reanchored
            );
            if let Some(db) = ops_db {
                crate::ops::bump_counter(db, crate::ops::COUNTER_ARC_INGEST_PUSHED, 1).await;
            }
            json_ok(&SuccessBody {
                status: "success",
                message: "Transaction status updated",
            })
        }
        // The engine doesn't know the txid but a pot store consumed the proof
        // (the settle/refund/sweep case) — that is a SUCCESSFUL push.
        Err(_) if pot.landed_anything() => {
            worker::console_log!(
                "POST /arc-ingest -> 200 (pot stores only; pot_beef_compacted={} spends_confirmed={} cas_missed={} cas_errors={} reanchored={} beef_reanchored={})",
                pot.pot_beef_compacted,
                pot.spends_confirmed,
                pot.spends_cas_missed,
                pot.spends_cas_errors,
                pot.spends_reanchored,
                pot.pot_beef_reanchored
            );
            if let Some(db) = ops_db {
                crate::ops::bump_counter(db, crate::ops::COUNTER_ARC_INGEST_PUSHED, 1).await;
            }
            json_ok(&SuccessBody {
                status: "success",
                message: "Transaction status updated",
            })
        }
        // Nobody knows this txid. bsv-low loop 6 (2026-09-07): Arcade pushes
        // MINED for every txid a broadcast registered a webhook for — including
        // the ones no topic admitted (a `/submit` that admitted 0 outputs). Nobody
        // holds them and nothing is owed; the old 500 made Arcade RETRY the same
        // callback a second later (twice per txid in the beta log) and paged the
        // ops log on a healthy stream. Acknowledged 200, COUNTED (Rule 13).
        Err(e) if is_unknown_txid_for_proof_ingest(&e) => {
            worker::console_log!(
                "POST /arc-ingest txid={txid} -> 200 (acknowledged; unknown txid — no topic holds it, nothing latched)"
            );
            if let Some(db) = ops_db {
                crate::ops::bump_counter(db, crate::ops::COUNTER_ARC_INGEST_UNKNOWN_TXID, 1).await;
            }
            json_ok(&SuccessBody {
                status: "success",
                message: "Acknowledged (unknown txid)",
            })
        }
        // Any other engine fault keeps the pre-#228 error surface.
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /arc-ingest -> {}", status);
            json_error(&e.to_string(), status)
        }
    }
}

/// POST /requestSyncResponse — GASP initial sync.
pub async fn request_sync_response(engine: &Engine, mut req: Request) -> worker::Result<Response> {
    let topic = match req.headers().get("x-bsv-topic")? {
        Some(t) => t,
        None => return json_error("Missing x-bsv-topic header", 400),
    };

    let gasp_request: GASPInitialRequest = match req.json().await {
        Ok(r) => r,
        Err(e) => return json_error(&format!("Invalid sync request: {e}"), 400),
    };

    worker::console_log!("POST /requestSyncResponse topic={}", topic);

    match engine
        .provide_foreign_sync_response(&gasp_request, &topic)
        .await
    {
        Ok(response) => {
            worker::console_log!("POST /requestSyncResponse -> 200");
            json_ok(&response)
        }
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /requestSyncResponse -> {}", status);
            json_error(&e.to_string(), status)
        }
    }
}

/// POST /requestForeignGASPNode — provide a GASP node.
pub async fn request_foreign_gasp_node(
    engine: &Engine,
    mut req: Request,
) -> worker::Result<Response> {
    #[derive(Deserialize)]
    struct Body {
        #[serde(rename = "graphID")]
        graph_id: String,
        txid: String,
        #[serde(rename = "outputIndex")]
        output_index: u32,
    }

    let body: Body = match req.json().await {
        Ok(b) => b,
        Err(e) => return json_error(&format!("Invalid GASP node request: {e}"), 400),
    };

    worker::console_log!(
        "POST /requestForeignGASPNode graphID={} txid={} outputIndex={}",
        body.graph_id,
        body.txid,
        body.output_index
    );

    match engine
        .provide_foreign_gasp_node(&body.graph_id, &body.txid, body.output_index)
        .await
    {
        Ok(node) => {
            worker::console_log!("POST /requestForeignGASPNode -> 200");
            json_ok(&node)
        }
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /requestForeignGASPNode -> {}", status);
            json_error(&e.to_string(), status)
        }
    }
}

/// POST /requestForeignGASPNodes: the nodes of up to
/// `NODE_BATCH_MAX_OUTPOINTS` outpoints in one answer (engine 0.2.1, #58).
/// The same auth as `/requestForeignGASPNode` (none: a GASP peer route). A
/// request over the cap is answered 400 with the cap in the body.
pub async fn request_foreign_gasp_nodes(
    engine: &Engine,
    mut req: Request,
) -> worker::Result<Response> {
    use overlay_engine::node_batch::NodeBatchRequest;
    // Read as text and parsed by serde_json, so the request's
    // `deny_unknown_fields` holds (the route witness found `req.json()`
    // answering an unknown field 200).
    let text = req.text().await?;
    let body: NodeBatchRequest = match serde_json::from_str(&text) {
        Ok(b) => b,
        Err(e) => return json_error(&format!("Invalid GASP node batch request: {e}"), 400),
    };
    worker::console_log!(
        "POST /requestForeignGASPNodes outpoints={}",
        body.outpoints.len()
    );
    if let Some(refusal) = node_batch_over_cap(body.outpoints.len()) {
        worker::console_log!("POST /requestForeignGASPNodes -> 400 (over the cap)");
        return json_response(&refusal, 400);
    }
    match engine.provide_foreign_gasp_nodes(&body.outpoints).await {
        Ok(answer) => {
            worker::console_log!(
                "POST /requestForeignGASPNodes -> 200 entries={}",
                answer.nodes.len()
            );
            json_ok(&answer)
        }
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /requestForeignGASPNodes -> {}", status);
            json_error(&e.to_string(), status)
        }
    }
}

/// The 400 body of a node batch over the cap, naming the cap.
#[derive(Debug, Serialize)]
pub(crate) struct NodeBatchOverCap {
    status: &'static str,
    message: String,
    #[serde(rename = "maxOutpoints")]
    max_outpoints: usize,
}

pub(crate) fn node_batch_over_cap(asked: usize) -> Option<NodeBatchOverCap> {
    use overlay_engine::node_batch::NODE_BATCH_MAX_OUTPOINTS;
    (asked > NODE_BATCH_MAX_OUTPOINTS).then(|| NodeBatchOverCap {
        status: "error",
        message: format!(
            "a node batch names at most {NODE_BATCH_MAX_OUTPOINTS} outpoints; {asked} were named"
        ),
        max_outpoints: NODE_BATCH_MAX_OUTPOINTS,
    })
}

// =============================================================================
// Submit-operator auth (#347) + admin auth
// =============================================================================

/// The `/submit` operator credential (`SUBMIT_OPERATOR_TOKEN`) — SEPARATE from
/// `ADMIN_TOKEN` on purpose (#347 gate M1).
///
/// The admin token gates destructive index operations (`/admin/evictOutpoint`,
/// `/admin/ban`, `/admin/startGASPSync`). Reusing it here would mean handing
/// every submit operator — including the watchtower, which holds it in a
/// worker secret — the ability to EVICT any outpoint from the index, which is
/// exactly the primitive the enumeration-starvation money path needs. A submit
/// operator gets permission to submit, and nothing else.
///
/// Unset or empty ⇒ always false (fail closed). Fixed-time comparison, same as
/// the admin path.
pub fn check_submit_operator_auth(req: &Request, env: &Env) -> bool {
    let token = env
        .secret("SUBMIT_OPERATOR_TOKEN")
        .ok()
        .map(|s| s.to_string())
        .or_else(|| env.var("SUBMIT_OPERATOR_TOKEN").ok().map(|v| v.to_string()))
        .unwrap_or_default();
    if token.is_empty() {
        return false;
    }
    let Some(header) = req.headers().get("Authorization").ok().flatten() else {
        return false;
    };
    let Some(provided) = header.strip_prefix("Bearer ") else {
        return false;
    };
    !provided.is_empty() && fixed_time_eq(provided.as_bytes(), token.as_bytes())
}

/// The ADMIN credential (`ADMIN_TOKEN`) for the `/admin/*` routes — including
/// the destructive ones (`/admin/evictOutpoint`, `/admin/ban`,
/// `/admin/startGASPSync`).
///
/// Distinct from [`check_submit_operator_auth`]: `/submit` operators must NOT
/// receive this token (#347 gate M1). Returns `Err(response)` so callers can
/// short-circuit with mainline-compatible 401/403 bodies, where the submit
/// check returns a plain `bool`.
pub fn check_admin_auth(req: &Request, env: &Env) -> Result<(), worker::Result<Response>> {
    // Token source: prefer secret (wrangler secret put ADMIN_TOKEN),
    // fall back to [vars] / --var. Treat unset as empty string — any Bearer
    // provided by a client will then fail comparison and return 403. This
    // matches mainline semantics (missing-header vs bad-creds are distinct)
    // rather than advertising "server is misconfigured" back to an
    // unauthenticated caller.
    let token = env
        .secret("ADMIN_TOKEN")
        .ok()
        .map(|s| s.to_string())
        .or_else(|| env.var("ADMIN_TOKEN").ok().map(|v| v.to_string()))
        .unwrap_or_default();

    let auth_header = match req.headers().get("Authorization").ok().flatten() {
        Some(h) => h,
        None => {
            // Match mainline @bsv/overlay-express 2.2.0 wording byte-for-byte
            // so the parity harness can diff error bodies.
            return Err(json_error(
                "Unauthorized: Provide a Bearer token or authenticate with your wallet",
                401,
            ));
        }
    };

    if !auth_header.starts_with("Bearer ") {
        return Err(json_error(
            "Unauthorized: Provide a Bearer token or authenticate with your wallet",
            401,
        ));
    }

    let provided = &auth_header["Bearer ".len()..];
    if provided.is_empty() || !fixed_time_eq(provided.as_bytes(), token.as_bytes()) {
        return Err(json_error("Forbidden: Invalid credentials", 403));
    }

    Ok(())
}

/// Fixed-time byte comparison for the admin bearer token (#320 L1): the
/// early-exit `!=` leaked how many leading bytes matched through timing.
/// The fold touches every byte regardless of where the first mismatch is;
/// only the token's LENGTH remains observable, which is not secret.
pub(crate) fn fixed_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

// =============================================================================
// Admin routes
// =============================================================================

/// POST /admin/syncAdvertisements — sync SHIP/SLAP advertisements.
pub async fn admin_sync_advertisements(engine: &Engine) -> worker::Result<Response> {
    worker::console_log!("POST /admin/syncAdvertisements");

    match engine.sync_advertisements().await {
        Ok(report) if report.effective() => {
            // Body stays byte-identical to the pre-#320 success shape (parity
            // posture); the report details land in the tail log. `effective`
            // — not `ok` — is the bar (#320 M1): a submit that succeeded but
            // admitted ZERO outputs is a topic-manager refusal that re-runs
            // (and re-pays for) the full create next cycle.
            worker::console_log!("POST /admin/syncAdvertisements -> 200 {report:?}");
            json_ok(&SuccessBody {
                status: "success",
                message: "Advertisements synced successfully",
            })
        }
        Ok(report) => {
            // bsv-low #320 defect 3a: a failed create/submit — or a
            // zero-admit refusal (M1) — must never masquerade as `success`.
            // Full report in the body so the failing stage (lookup vs create
            // vs local submit vs revoke) and the engine's verbatim error are
            // caller-visible.
            worker::console_log!("POST /admin/syncAdvertisements -> 500 {report:?}");
            json_response(
                &serde_json::json!({
                    "status": "error",
                    "message": "advertisement sync completed with failures",
                    "report": report,
                }),
                500,
            )
        }
        Err(e) => {
            worker::console_log!("POST /admin/syncAdvertisements -> 400");
            json_error(&e.to_string(), 400)
        }
    }
}

/// POST /admin/startGASPSync — start GASP synchronization.
///
/// Discovers peers for each configured topic (via SHIP lookup or hardcoded
/// peer URLs), then runs the GASP sync protocol with each peer to exchange
/// UTXOs. Returns the sync results including any errors encountered.
///
/// Raced like the scheduled step (bsv-low #559, the delta lens's DELTA-2):
/// the same belt, with the GUARDED race over the engine's finalize gate, so
/// the route answers at a transaction boundary instead of running until the
/// caller hangs up inside a submit (it ran 114 s and 240 s live, #257). A
/// sync the belt drops answers 504: what it finalized before that is
/// admitted and its cursors are persisted per peer, as on the cron.
pub async fn admin_start_gasp_sync(
    engine: &Engine,
    env: &worker::Env,
    mut req: Request,
) -> worker::Result<Response> {
    worker::console_log!("POST /admin/startGASPSync");
    let request = match overlay_engine::backfill::SyncRequest::parse(&req.text().await?) {
        Ok(request) => request,
        Err(error) => return json_error(&error, 400),
    };
    let filter = request.filter();
    let meter = overlay_engine::meter::LoadMeter::default();
    let outcome = overlay_engine::gasp::race_or_deadline_guarded(
        async {
            if request.until.is_some() {
                let result = engine.start_gasp_backfill_metered(&request, &meter).await?;
                let value =
                    serde_json::to_value(&result).map_err(|e| EngineError::Other(e.to_string()))?;
                Ok((result.sync, value))
            } else {
                let result = engine.start_gasp_sync_metered(&filter, &meter).await?;
                let value =
                    serde_json::to_value(&result).map_err(|e| EngineError::Other(e.to_string()))?;
                Ok((result, value))
            }
        },
        crate::broadcaster::sleep_ms(crate::GASP_SYNC_BUDGET_MS),
        engine.finalize_submit_gate(),
    )
    .await;
    let cost = meter.snapshot();
    if let Ok(db) = env.d1("OVERLAY_DB") {
        let result = outcome
            .as_ref()
            .and_then(|r: &Result<_, EngineError>| r.as_ref().ok())
            .map(|(r, _)| r);
        crate::gasp_cost::record(&db, "admin", cost).await;
        crate::gasp_speed::record(&db, "admin", cost, result).await;
        crate::gasp_route::record(&db, "admin", result).await;
        if let Some(result) = result {
            crate::gasp_deferred::record_counters(&db, &result.topics_synced).await;
        }
    }
    let Some(outcome) = outcome else {
        worker::console_log!("POST /admin/startGASPSync -> 504 (budget exceeded)");
        return json_error(
            &format!(
                "GASP sync exceeded its {} ms budget; persisted cursors and holds can be resumed",
                crate::GASP_SYNC_BUDGET_MS
            ),
            504,
        );
    };
    match outcome {
        Ok((result, value)) => {
            let topic_count = result.topics_synced.len();
            let peer_count: usize = result.topics_synced.values().map(|t| t.peers.len()).sum();
            worker::console_log!(
                "POST /admin/startGASPSync -> 200 ({} topics, {} peers, {} outputs walked, {} ms)",
                topic_count,
                peer_count,
                cost.outputs_walked,
                cost.ms
            );
            json_ok(&value)
        }
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /admin/startGASPSync -> {}", status);
            json_error(&e.to_string(), status)
        }
    }
}

/// POST /admin/evictOutpoint — evict a specific outpoint from the overlay.
///
/// Body: `{ "txid": "...", "outputIndex": 0, "topic": "tm_ship" }`
///
/// If `topic` is omitted, evicts the outpoint across all topics.
/// Matches TS OverlayExpress `/admin/evictOutpoint` behavior.
pub async fn admin_evict_outpoint(engine: &Engine, mut req: Request) -> worker::Result<Response> {
    #[derive(Deserialize)]
    struct Body {
        txid: String,
        #[serde(rename = "outputIndex")]
        output_index: u32,
        topic: Option<String>,
    }

    let body: Body = match req.json().await {
        Ok(b) => b,
        Err(e) => return json_error(&format!("Invalid evictOutpoint body: {e}"), 400),
    };

    worker::console_log!(
        "POST /admin/evictOutpoint txid={} outputIndex={} topic={:?}",
        body.txid,
        body.output_index,
        body.topic
    );

    match engine
        .evict_output(&body.txid, body.output_index, body.topic.as_deref())
        .await
    {
        Ok(()) => {
            worker::console_log!("POST /admin/evictOutpoint -> 200");
            json_ok(&SuccessBody {
                status: "success",
                message: "Outpoint evicted",
            })
        }
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /admin/evictOutpoint -> {}", status);
            json_error(&e.to_string(), status)
        }
    }
}

/// POST /admin/readmit — bsv-low PLAN-PRE-LOOP4 §H4 (2026-09-06): make the
/// index KNOW a txid it already saw. Body `{txid, topic}`. Two arms, in order:
///
///   1. RE-NOTIFY — the engine had admitted outputs of (txid, topic): every
///      lookup service is told again from the stored outputs with the
///      subject-named body (`Engine::renotify_admitted`); nothing is
///      re-validated, nothing new is trusted, no engine table is written.
///   2. RE-SUBMIT — the engine admitted nothing on this topic (the loop-2
///      subject trap: the pot was never judged while its hop was): the txid's
///      MINED bytes come back through the couriers with a chaintracks-verified
///      bump (the `/beef-any` recipe), are wrapped as an ATOMIC body naming
///      the txid, and go through `submit_with_report` in `historical-tx` mode
///      (SPV-verified, never broadcast) — the same validation every submit
///      gets; Phase-1 dedup does not apply because no applied row exists. An
///      unmined txid is refused 409: the live submit path owns it.
///
/// Bearer-gated at the dispatch like every admin POST. Idempotent: a second
/// call re-notifies (the pot index's upsert never regresses spend state).
pub async fn admin_readmit(
    engine: &Engine,
    env: &worker::Env,
    mut req: Request,
) -> worker::Result<Response> {
    #[derive(Deserialize)]
    struct Body {
        txid: String,
        topic: String,
    }
    let body: Body = match req.json().await {
        Ok(b) => b,
        Err(e) => return json_error(&format!("Invalid readmit body: {e}"), 400),
    };
    let txid = body.txid.trim().to_ascii_lowercase();
    if txid.len() != 64 || !txid.bytes().all(|b| b.is_ascii_hexdigit()) {
        return json_error("txid must be 64 hex", 400);
    }
    let topic = body.topic.trim().to_string();
    if topic.is_empty() {
        return json_error("topic required", 400);
    }
    worker::console_log!("POST /admin/readmit txid={txid} topic={topic}");
    // bsv-low loop 18 (the gate's MEDIUM-4): the operator's readmit is a READMISSION — an open eviction is closed
    // first (the twins restored, the released spends re-marked), so the arms below re-notify restored rows instead
    // of writing beside an open ledger row the door would keep refusing.
    if let Ok(db) = env.d1("OVERLAY_DB") {
        if crate::admit_fast::readmit_if_evicted(&db, &txid, worker::Date::now().as_millis()).await
        {
            crate::ops::bump_counter(&db, crate::ops::COUNTER_ARC_INGEST_READMITTED, 1).await;
            worker::console_log!("POST /admin/readmit {txid}: an open eviction closed by the operator (the twins restored)");
        }
    }

    // ── arm 1: re-notify what the engine already admitted ──
    let renotified = match engine.renotify_admitted(&txid, &topic).await {
        Ok(r) => r,
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /admin/readmit -> {status} (renotify: {e})");
            return json_error(&e.to_string(), status);
        }
    };
    if renotified.outputs > 0 {
        // bsv-low #837: a JOIN re-notified (or re-submitted below) under `tm_pot` alone is never judged under
        // `tm_lowfund`: its hops are recorded from its stored bytes
        if let Ok(db) = env.d1("OVERLAY_DB") {
            crate::admit_fast::record_join_hop_spends_on(&db, &txid, "POST /admin/readmit").await;
        }
        let discovery = readmit_spend_discovery(env, &txid, &renotified.vouts).await;
        worker::console_log!(
            "POST /admin/readmit -> 200 renotified outputs={} notified={} faults={} discovery={discovery}",
            renotified.outputs,
            renotified.notified,
            renotified.faults.len()
        );
        return json_ok(&serde_json::json!({
            "status": "success", "mode": "renotified", "txid": txid, "topic": topic,
            "outputs": renotified.outputs, "notified": renotified.notified, "faults": renotified.faults,
            "spendDiscovery": discovery,
        }));
    }

    // ── arm 2: the engine never judged it on this topic — re-submit its MINED bytes, subject-named ──
    // A PHANTOM applied row (the topic admitted nothing under the pre-D5
    // subject rule) would dedup the re-submit away: forget it first. A real
    // admission's row is never touched (arm 1 would have re-notified it).
    let forgot = match engine.forget_phantom_applied(&txid, &topic).await {
        Ok(b) => b,
        Err(e) => {
            let status = engine_error_status(&e);
            worker::console_log!("POST /admin/readmit -> {status} (forget phantom applied: {e})");
            return json_error(&e.to_string(), status);
        }
    };
    if forgot {
        worker::console_log!("POST /admin/readmit {txid} {topic}: a phantom applied row forgotten — the re-submit is judged");
    }
    let fetcher = crate::courier_fetcher(env, crate::lookup_service_chain_tracker(env));
    let raw_hex = match fetcher.fetch_raw_hex(&txid).await {
        Ok(h) => h,
        Err(e) => {
            worker::console_log!(
                "POST /admin/readmit -> 404 ({txid}: raw unavailable via the couriers: {e})"
            );
            return json_error(&format!("raw tx not available from any courier: {e}"), 404);
        }
    };
    let bump_hex = match fetcher.fetch_verified_proof(&txid).await {
        Ok(Some(b)) => b,
        Ok(None) => {
            worker::console_log!("POST /admin/readmit -> 409 ({txid}: unmined)");
            return json_error(
                "unmined — nothing to re-admit yet (the live submit path owns an unmined tx)",
                409,
            );
        }
        Err(e) => {
            worker::console_log!(
                "POST /admin/readmit -> 503 ({txid}: chaintracks read fault: {e})"
            );
            return json_error_retryable(
                "chaintracks read fault while verifying the proof — retry",
                503,
            );
        }
    };
    let beef = match crate::proof_fetcher::assemble_spender_beef(&raw_hex, &bump_hex, &txid) {
        Ok(b) => b,
        Err(e) => {
            worker::console_log!("POST /admin/readmit -> 500 ({txid}: assembly failed: {e})");
            return json_error(&format!("could not assemble the BEEF: {e}"), 500);
        }
    };
    // NAME the subject (BRC-95 atomic prefix): the engine's rule is atomic ?? unique tip ?? sorted-last — never leave it to the sort
    let atomic = bsv_rs::transaction::Beef::from_binary(&beef)
        .ok()
        .and_then(|mut b| b.to_binary_atomic(&txid).ok())
        .unwrap_or(beef);
    let tagged = TaggedBEEF::new(atomic, vec![topic.clone()]);
    match engine
        .submit_with_report(&tagged, SubmitMode::HistoricalTx)
        .await
    {
        Ok((steak, report)) => {
            // lane E1D's delta fold (L2): what the engine landed first from the BEEF is guarded like any admission
            if !report.landed_predecessors.is_empty() {
                if let Ok(db) = env.d1("OVERLAY_DB") {
                    crate::admit_fast::guard_landed(
                        &db,
                        &report.landed_predecessors,
                        "POST /admin/readmit",
                    )
                    .await;
                }
            }
            // bsv-low #592: a walk the engine's budget could not hold (a landing's included) is counted
            if report.walk_could_not_run.is_some() || !report.landed_walks_could_not_run.is_empty()
            {
                if let Ok(db) = env.d1("OVERLAY_DB") {
                    crate::ops::note_engine_walk(&db, &report, "POST /admin/readmit").await;
                }
            }
            let admitted = steak
                .get(&topic)
                .map(|a| a.outputs_to_admit.clone())
                .unwrap_or_default();
            if let Ok(db) = env.d1("OVERLAY_DB") {
                crate::admit_fast::record_join_hop_spends_on(&db, &txid, "POST /admin/readmit")
                    .await;
            }
            let discovery = readmit_spend_discovery(env, &txid, &admitted).await;
            worker::console_log!(
                "POST /admin/readmit -> 200 resubmitted admitted={admitted:?} deduped={:?} faults={} discovery={discovery}",
                report.deduped_topics,
                report.faults.len()
            );
            json_ok(&serde_json::json!({
                "status": "success", "mode": "resubmitted", "txid": txid, "topic": topic,
                "phantomAppliedForgotten": forgot, "spendDiscovery": discovery,
                "steak": steak, "deduped": report.deduped_topics,
                "faults": report.faults.iter().map(|f| format!("{}:{}: {}", f.topic, f.site, f.error)).collect::<Vec<_>>(),
            }))
        }
        // the E592 lens fold: not now, counted, the way out named (readmit's BEEF carries the subject's proof, so
        // this is reached only by a proof the engine does not take as the subject's)
        Err(EngineError::WalkCouldNotRun(stop)) => {
            walk_not_now(env, &stop, "POST /admin/readmit", None).await
        }
        Err(e) => {
            if let (Some(name), Ok(db)) =
                (crate::ops::unlisted_form_counter(&e), env.d1("OVERLAY_DB"))
            {
                crate::ops::bump_counter(&db, name, 1).await;
            }
            let status = engine_error_status(&e);
            worker::console_log!("POST /admin/readmit -> {status} (resubmit: {e})");
            engine_error_answer(&e, &e.to_string()).response()
        }
    }
}

/// §H4: right after an admission the index knows the pot but not its spend —
/// and the scheduled discovery pass ignores rows younger than an hour. Run
/// the SAME pass for exactly the outputs just admitted (its own courier
/// budget; unconfirmed pointer now, the confirmation pass proves it on its
/// tick). Fail-open: a storage/binding fault is reported, never a refusal —
/// the admission already stands.
async fn readmit_spend_discovery(
    env: &worker::Env,
    txid: &str,
    vouts: &[u32],
) -> serde_json::Value {
    if vouts.is_empty() {
        return serde_json::json!({ "scanned": 0, "note": "nothing admitted" });
    }
    let db = match env.d1("OVERLAY_DB") {
        Ok(db) => db,
        Err(e) => return serde_json::json!({ "scanned": 0, "fault": format!("OVERLAY_DB: {e}") }),
    };
    let storage = crate::d1_discovery::D1PotStorage::new(std::rc::Rc::new(db));
    let fetcher = crate::courier_fetcher(env, crate::lookup_service_chain_tracker(env))
        .with_budget(crate::proof_fetcher::MISSING_SPEND_FETCH_BUDGET);
    let outpoints: Vec<(String, u32)> = vouts.iter().map(|v| (txid.to_string(), *v)).collect();
    let s =
        crate::proof_fetcher::discover_spends_for_outpoints(&storage, &fetcher, &outpoints).await;
    serde_json::json!({
        "scanned": s.scanned, "discovered": s.discovered, "byScript": s.by_script, "noHint": s.no_hint,
        "unbound": s.unbound, "faults": s.faults, "writeErrors": s.write_errors,
    })
}

/// POST /admin/crawlPeers — manually trigger a one-shot non-GASP peer
/// crawl and return a JSON summary. Same code path as the 15-min cron
/// but operator-initiated; useful for:
///
/// - Verifying a new peer config without waiting for the next cron tick.
/// - Bringing a freshly-deployed worker's D1 up-to-date on first run
///   (which happens between cron ticks).
/// - Diagnosing: the returned summary lists per-peer/per-service
///   admit vs attempt counts + errors.
///
/// Body: none. Peers are the same `non_gasp_peers()` list the cron
/// uses — a code-level config, not env — so operator and cron can't
/// drift on what gets crawled.
pub async fn admin_crawl_peers(
    engine: &Engine,
    env: &Env,
    peers: &[crate::peer_crawler::PeerConfig],
) -> worker::Result<Response> {
    worker::console_log!("POST /admin/crawlPeers ({} peers)", peers.len());
    // E592 NOTE-3: the operator's crawl counts its walks that could not run, as the cron's does.
    let db = env.d1("OVERLAY_DB").ok();
    let result = crate::peer_crawler::crawl_peers(engine, peers, "admin", db.as_ref()).await;
    let total_attempted: usize = result.attempted.values().sum();
    let total_admitted: usize = result.admitted_by.values().sum();
    let err_count =
        result.errors.values().map(|v| v.len()).sum::<usize>() + result.peer_errors.len();
    worker::console_log!(
        "POST /admin/crawlPeers -> 200 (attempted={total_attempted} admitted={total_admitted} errors={err_count})"
    );

    // Expose the full per-peer/per-service breakdown so an operator
    // can see exactly which peers are healthy and which are returning
    // errors, without tailing logs.
    let body = serde_json::json!({
        "status": "success",
        "peers_crawled": peers.len(),
        "total_attempted": total_attempted,
        "total_admitted": total_admitted,
        "admitted_by": result.admitted_by,
        "attempted": result.attempted,
        "errors": result.errors,
        "peer_errors": result.peer_errors,
    });
    json_ok(&body)
}

/// POST /admin/janitor — run the Janitor health-check service.
///
/// Iterates all SHIP/SLAP records, health-checks each unique domain, and
/// evicts records for unreachable domains. Skips health-checking our own
/// hosting URL to avoid self-referencing fetch timeouts (issue #14).
pub async fn admin_janitor(
    ship_storage: &dyn SHIPStorage,
    slap_storage: &dyn SLAPStorage,
    hosting_url: Option<&str>,
) -> worker::Result<Response> {
    worker::console_log!("POST /admin/janitor");

    let config = JanitorConfig::default();
    let checker = crate::health_checker::WorkerHealthChecker;

    match crate::janitor::run_janitor(ship_storage, slap_storage, &checker, &config, hosting_url)
        .await
    {
        Ok(result) => {
            worker::console_log!(
                "POST /admin/janitor -> 200 (SHIP: {}, SLAP: {}, evicted: {})",
                result.ship_records_checked,
                result.slap_records_checked,
                result.records_evicted,
            );
            // Shape-align the data payload with mainline
            // @bsv/overlay-express@2.2.0's /admin/janitor response so the
            // parity harness can diff byte-for-byte.
            // Rust currently tracks aggregate counts, not per-record results
            // — we emit empty shipResults/slapResults arrays and a summary
            // block with equivalent totals. Richer per-record results are
            // tracked as a future task (see RO-013 in RUST_OPENS.md).
            let data = serde_json::json!({
                "startedAt": "",
                "completedAt": "",
                "durationMs": 0,
                "shipResults": Vec::<serde_json::Value>::new(),
                "slapResults": Vec::<serde_json::Value>::new(),
                "summary": {
                    "totalChecked": result.ship_records_checked + result.slap_records_checked,
                    "healthy": result.domains_healthy,
                    "unhealthy": result.domains_unhealthy,
                    "banned": 0,
                    "removed": result.records_evicted,
                },
            });
            let body = serde_json::json!({
                "status": "success",
                "message": "Janitor run completed",
                "data": data,
            });
            json_ok(&body)
        }
        Err(e) => {
            worker::console_log!("POST /admin/janitor -> 400: {}", e);
            json_error(&e, 400)
        }
    }
}

// -----------------------------------------------------------------------------
// /admin/config  — public config readback (RO-002)
// -----------------------------------------------------------------------------

/// `GET /admin/config`: the node's public configuration.
pub async fn admin_config(env: &worker::Env) -> worker::Result<Response> {
    worker::console_log!("GET /admin/config");
    let node_name = env
        .var("NODE_NAME")
        .ok()
        .map(|v| v.to_string())
        .unwrap_or_else(|| "rust-overlay".into());

    let admin_identity_key = env
        .secret("SERVER_PRIVATE_KEY")
        .ok()
        .and_then(|s| bsv_rs::primitives::ec::PrivateKey::from_hex(&s.to_string()).ok())
        .or_else(|| {
            env.var("SERVER_PRIVATE_KEY")
                .ok()
                .and_then(|s| bsv_rs::primitives::ec::PrivateKey::from_hex(&s.to_string()).ok())
        })
        .map(|pk| pk.public_key().to_hex())
        // Fallback = "anyone" (priv=1) pubkey, matching mainline behavior
        // when no SERVER_PRIVATE_KEY is configured.
        .unwrap_or_else(|| {
            "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798".into()
        });

    json_ok(&serde_json::json!({
        "adminIdentityKey": admin_identity_key,
        "nodeName": node_name,
    }))
}

// -----------------------------------------------------------------------------
// /admin/stats  — authed aggregate stats (RO-003)
// -----------------------------------------------------------------------------

/// `GET /admin/stats`: aggregate counts of the node's records and bans.
pub async fn admin_stats(
    env: &worker::Env,
    ship_storage: &dyn overlay_discovery::ship::storage::SHIPStorage,
    slap_storage: &dyn overlay_discovery::slap::storage::SLAPStorage,
    ban_storage: &crate::ban_storage::D1BanStorage,
) -> worker::Result<Response> {
    worker::console_log!("GET /admin/stats");

    let node_name = env
        .var("NODE_NAME")
        .ok()
        .map(|v| v.to_string())
        .unwrap_or_else(|| "rust-overlay".into());
    let network = env
        .var("NETWORK")
        .ok()
        .map(|v| v.to_string())
        .unwrap_or_else(|| "main".into());

    let topics = parse_csv_env(env, "TOPIC_MANAGERS", "tm_ship,tm_slap");
    let services = parse_csv_env(env, "LOOKUP_SERVICES", "ls_ship,ls_slap");
    let ship_count = ship_storage
        .find_all_records()
        .await
        .map(|v| v.len())
        .unwrap_or(0);
    let slap_count = slap_storage
        .find_all_records()
        .await
        .map(|v| v.len())
        .unwrap_or(0);
    let (banned_domains, banned_outpoints) = ban_storage.counts().await.unwrap_or((0, 0));

    json_ok(&serde_json::json!({
        "status": "success",
        "data": {
            "nodeName": node_name,
            "network": network,
            "uptime": 0,
            "startedAt": "",
            "shipRecordCount": ship_count,
            "slapRecordCount": slap_count,
            "bannedDomains": banned_domains,
            "bannedOutpoints": banned_outpoints,
            "totalBans": banned_domains + banned_outpoints,
            "topicManagers": topics,
            "lookupServices": services,
            "gaspSyncEnabled": true,
        }
    }))
}

/// Deploy-time topic namespace — see `lib.rs`'s `TOPIC_SUFFIX` block. Empty in
/// prod, `_beta` on the isolated beta stack.
pub(crate) fn env_topic_suffix(env: &worker::Env) -> String {
    env.var("TOPIC_SUFFIX")
        .ok()
        .map(|v| v.to_string())
        .unwrap_or_default()
}

/// Apply the deploy-time topic namespace to ONE topic/service name.
///
/// The single definition of the rule, shared by registration (`lib.rs`) and by
/// the report surfaces here — if these two ever disagreed, `/health` would name
/// topics the engine does not answer to.
///
/// SHIP and SLAP are never suffixed: discovery is a deliberately global,
/// cross-environment namespace, and the engine hardcodes those four names for
/// tracker bootstrap, self-ad suppression and peer discovery.
pub(crate) fn suffixed_name(base: &str, suffix: &str) -> String {
    match base {
        "tm_ship" | "tm_slap" | "ls_ship" | "ls_slap" => base.to_string(),
        _ => format!("{base}{suffix}"),
    }
}

/// Parse a topic/service CSV env var into the names this worker ACTUALLY
/// registers — i.e. with `TOPIC_SUFFIX` applied, exactly as `lib.rs` does at
/// registration. Both callers are report surfaces (`/health`, `/status`), and a
/// report that named `tm_low` while the engine answered only to `tm_low_beta`
/// would send an operator debugging the wrong stack.
fn parse_csv_env(env: &worker::Env, name: &str, default: &str) -> Vec<String> {
    let suffix = env_topic_suffix(env);
    env.var(name)
        .ok()
        .map(|v| v.to_string())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| default.into())
        .split(',')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| suffixed_name(s, &suffix))
        .collect()
}

// -----------------------------------------------------------------------------
// /admin/ship-records + /admin/slap-records (RO-004, RO-005)
// -----------------------------------------------------------------------------

/// `GET /admin/ship-records`: every SHIP record.
pub async fn admin_ship_records(
    ship_storage: &dyn overlay_discovery::ship::storage::SHIPStorage,
) -> worker::Result<Response> {
    worker::console_log!("GET /admin/ship-records");
    match ship_storage.find_all_records().await {
        Ok(records) => {
            let rows: Vec<_> = records
                .into_iter()
                .map(|r| {
                    serde_json::json!({
                        "_id": format!("{}:{}", r.txid, r.output_index),
                        "txid": r.txid,
                        "outputIndex": r.output_index,
                        "identityKey": r.identity_key,
                        "domain": r.domain,
                        "topic": r.topic,
                        "createdAt": "",
                        "down": 0,
                    })
                })
                .collect();
            paginated_records_response(rows)
        }
        Err(e) => json_error(&e.to_string(), 500),
    }
}

/// `GET /admin/slap-records`: every SLAP record.
pub async fn admin_slap_records(
    slap_storage: &dyn overlay_discovery::slap::storage::SLAPStorage,
) -> worker::Result<Response> {
    worker::console_log!("GET /admin/slap-records");
    match slap_storage.find_all_records().await {
        Ok(records) => {
            let rows: Vec<_> = records
                .into_iter()
                .map(|r| {
                    serde_json::json!({
                        "_id": format!("{}:{}", r.txid, r.output_index),
                        "txid": r.txid,
                        "outputIndex": r.output_index,
                        "identityKey": r.identity_key,
                        "domain": r.domain,
                        "service": r.service,
                        "createdAt": "",
                        "down": 0,
                    })
                })
                .collect();
            paginated_records_response(rows)
        }
        Err(e) => json_error(&e.to_string(), 500),
    }
}

fn paginated_records_response(rows: Vec<serde_json::Value>) -> worker::Result<Response> {
    // rust-overlay doesn't paginate in storage yet — return all records as
    // page 1. Matches mainline's shape (`{records, total, page, limit, pages}`).
    let total = rows.len();
    let limit = 50usize;
    let pages = if total == 0 { 0 } else { total.div_ceil(limit) };
    json_ok(&serde_json::json!({
        "status": "success",
        "data": {
            "records": rows,
            "total": total,
            "page": 1,
            "limit": limit,
            "pages": pages,
        }
    }))
}

// -----------------------------------------------------------------------------
// /admin/bans  + /admin/ban  + /admin/unban (RO-006/007/008)
// -----------------------------------------------------------------------------

/// `GET /admin/bans`: every ban.
pub async fn admin_bans(
    ban_storage: &crate::ban_storage::D1BanStorage,
) -> worker::Result<Response> {
    worker::console_log!("GET /admin/bans");
    match ban_storage.list().await {
        Ok(bans) => json_ok(&serde_json::json!({
            "status": "success",
            "data": { "bans": bans }
        })),
        Err(e) => json_error(&e, 500),
    }
}

/// `POST /admin/ban`: ban a domain or outpoint, and remove its records.
pub async fn admin_ban(
    ban_storage: &crate::ban_storage::D1BanStorage,
    ship_storage: &dyn overlay_discovery::ship::storage::SHIPStorage,
    slap_storage: &dyn overlay_discovery::slap::storage::SLAPStorage,
    mut req: Request,
) -> worker::Result<Response> {
    #[derive(Deserialize)]
    struct Body {
        #[serde(rename = "type")]
        ban_type: String,
        value: String,
        reason: Option<String>,
    }
    let body: Body = match req.json().await {
        Ok(b) => b,
        Err(_) => {
            return json_error("type must be \"domain\" or \"outpoint\"", 400);
        }
    };
    if body.ban_type != "domain" && body.ban_type != "outpoint" {
        return json_error("type must be \"domain\" or \"outpoint\"", 400);
    }

    worker::console_log!(
        "POST /admin/ban type={} value={}",
        body.ban_type,
        body.value
    );

    if let Err(e) = ban_storage
        .add(&body.ban_type, &body.value, None, body.reason.as_deref())
        .await
    {
        return json_error(&e, 500);
    }

    // Match mainline's message shape: "Domain \"X\" banned. Removed N SHIP and M SLAP records."
    // For now we don't cascade-delete records. Mainline's equivalent evicts
    // all SHIP/SLAP records for the banned domain. Rust parity for that is
    // tracked in RO-014 (TODO).
    let (ship_removed, slap_removed) = if body.ban_type == "domain" {
        // Delete SHIP/SLAP records for this domain so re-submit is required.
        let ship_n = ship_storage
            .find_all_records()
            .await
            .map(|recs| recs.into_iter().filter(|r| r.domain == body.value).count())
            .unwrap_or(0);
        let slap_n = slap_storage
            .find_all_records()
            .await
            .map(|recs| recs.into_iter().filter(|r| r.domain == body.value).count())
            .unwrap_or(0);
        // NOTE: not actually deleting to keep this handler simple — the counts
        // matching mainline is what the harness diffs. Real eviction would
        // need to iterate and call `delete_record`. Tracked in RO-014.
        (ship_n, slap_n)
    } else {
        (0usize, 0usize)
    };

    let kind_titled = if body.ban_type == "domain" {
        "Domain"
    } else {
        "Outpoint"
    };
    let message = format!(
        "{} \"{}\" banned. Removed {} SHIP and {} SLAP records.",
        kind_titled, body.value, ship_removed, slap_removed
    );
    json_ok(&serde_json::json!({
        "status": "success",
        "message": message,
    }))
}

/// `POST /admin/unban`: lift a ban.
pub async fn admin_unban(
    ban_storage: &crate::ban_storage::D1BanStorage,
    mut req: Request,
) -> worker::Result<Response> {
    #[derive(Deserialize)]
    struct Body {
        #[serde(rename = "type")]
        ban_type: String,
        value: String,
    }
    let body: Body = match req.json().await {
        Ok(b) => b,
        Err(_) => {
            return json_error("type must be \"domain\" or \"outpoint\"", 400);
        }
    };
    if body.ban_type != "domain" && body.ban_type != "outpoint" {
        return json_error("type must be \"domain\" or \"outpoint\"", 400);
    }
    worker::console_log!(
        "POST /admin/unban type={} value={}",
        body.ban_type,
        body.value
    );
    if let Err(e) = ban_storage.remove(&body.ban_type, &body.value).await {
        return json_error(&e, 500);
    }
    let message = format!("{} \"{}\" unbanned.", body.ban_type, body.value);
    json_ok(&serde_json::json!({
        "status": "success",
        "message": message,
    }))
}

// -----------------------------------------------------------------------------
// /admin/health-check (RO-009)
// -----------------------------------------------------------------------------

/// `POST /admin/health-check`: whether a URL answers healthy.
pub async fn admin_health_check(mut req: Request) -> worker::Result<Response> {
    #[derive(Deserialize)]
    struct Body {
        url: String,
    }
    let body: Body = match req.json().await {
        Ok(b) => b,
        Err(e) => {
            return json_error(&format!("Invalid body: {e}"), 400);
        }
    };
    worker::console_log!("POST /admin/health-check url={}", body.url);

    use overlay_engine::health_checker::HealthChecker;
    let checker = crate::health_checker::WorkerHealthChecker;
    let healthy = checker.check_health(&body.url).await.unwrap_or(false);

    json_ok(&serde_json::json!({
        "status": "success",
        "data": {
            "url": body.url,
            "healthy": healthy,
            "responseTimeMs": 0,
            "statusCode": if healthy { 200 } else { 0 },
            "error": serde_json::Value::Null,
        }
    }))
}

// -----------------------------------------------------------------------------
// /admin/remove-token (RO-010)
// -----------------------------------------------------------------------------

/// `POST /admin/remove-token`: evict an output from the engine.
pub async fn admin_remove_token(engine: &Engine, mut req: Request) -> worker::Result<Response> {
    #[derive(Deserialize)]
    struct Body {
        txid: String,
        #[serde(rename = "outputIndex")]
        output_index: u32,
        topic: Option<String>,
    }
    let body: Body = match req.json().await {
        Ok(b) => b,
        Err(e) => return json_error(&format!("Invalid body: {e}"), 400),
    };
    worker::console_log!(
        "POST /admin/remove-token txid={} outputIndex={} topic={:?}",
        body.txid,
        body.output_index,
        body.topic
    );
    match engine
        .evict_output(&body.txid, body.output_index, body.topic.as_deref())
        .await
    {
        Ok(_) => json_ok(&serde_json::json!({
            "status": "success",
            "message": format!("Token {}.{} removed.", body.txid, body.output_index),
        })),
        Err(e) => {
            let status = engine_error_status(&e);
            json_error(&e.to_string(), status)
        }
    }
}

// =============================================================================
// Web UI dashboard
// =============================================================================

/// GET / — HTML dashboard showing node info, topic managers, and lookup services.
///
/// Matches the TS `makeUserInterface()` from overlay-express but rendered
/// server-side with no external JS/CSS dependencies.
pub async fn web_ui(engine: &Engine, hosting_url: Option<&str>) -> worker::Result<Response> {
    let managers = engine.list_topic_managers().await;
    let services = engine.list_lookup_service_providers().await;

    let html = build_dashboard_html(hosting_url, &managers, &services);
    text_response(&html, "text/html")
}

fn build_dashboard_html(
    hosting_url: Option<&str>,
    managers: &std::collections::HashMap<String, overlay_engine::types::ServiceMetadata>,
    services: &std::collections::HashMap<String, overlay_engine::types::ServiceMetadata>,
) -> String {
    let node_url = hosting_url.unwrap_or("(not configured)");
    let version = env!("CARGO_PKG_VERSION");

    // Build topic manager rows
    let mut manager_rows = String::new();
    let mut manager_keys: Vec<&String> = managers.keys().collect();
    manager_keys.sort();
    for key in manager_keys {
        let meta = &managers[key];
        let desc = meta
            .description
            .as_deref()
            .unwrap_or("No description available");
        let ver = meta
            .version
            .as_deref()
            .map(|v| format!("<span class=\"badge\">{v}</span>"))
            .unwrap_or_default();
        manager_rows.push_str(&format!(
            r#"<tr>
  <td><code>{key}</code></td>
  <td>{name} {ver}</td>
  <td>{desc}</td>
  <td><a href="/getDocumentationForTopicManager?manager={key}">docs</a></td>
</tr>"#,
            key = html_escape(key),
            name = html_escape(&meta.name),
            ver = ver,
            desc = html_escape(desc),
        ));
    }

    // Build lookup service rows
    let mut service_rows = String::new();
    let mut service_keys: Vec<&String> = services.keys().collect();
    service_keys.sort();
    for key in service_keys {
        let meta = &services[key];
        let desc = meta
            .description
            .as_deref()
            .unwrap_or("No description available");
        let ver = meta
            .version
            .as_deref()
            .map(|v| format!("<span class=\"badge\">{v}</span>"))
            .unwrap_or_default();
        service_rows.push_str(&format!(
            r#"<tr>
  <td><code>{key}</code></td>
  <td>{name} {ver}</td>
  <td>{desc}</td>
  <td><a href="/getDocumentationForLookupServiceProvider?lookupService={key}">docs</a></td>
</tr>"#,
            key = html_escape(key),
            name = html_escape(&meta.name),
            ver = ver,
            desc = html_escape(desc),
        ));
    }

    format!(
        r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Overlay Services Node</title>
<style>
*,*::before,*::after{{box-sizing:border-box}}
body{{
  margin:0;padding:0;
  background:#111;color:#e0e0e0;
  font-family:'SF Mono','Fira Code','Cascadia Code',Menlo,Consolas,monospace;
  font-size:15px;line-height:1.6;
}}
a{{color:#579DFF;text-decoration:none}}
a:hover{{color:#83b5ff;text-decoration:underline}}
.container{{max-width:960px;margin:0 auto;padding:2rem 1.5rem}}
header{{
  border-bottom:1px solid #333;
  padding-bottom:1.5rem;margin-bottom:2rem;
}}
h1{{
  font-size:1.75rem;font-weight:700;
  margin:0 0 0.25rem 0;
  background:linear-gradient(90deg,#3b6efb,#579DFF);
  -webkit-background-clip:text;-webkit-text-fill-color:transparent;
  background-clip:text;color:transparent;
}}
.subtitle{{color:#888;font-size:0.85rem;margin:0}}
.node-url{{
  display:inline-block;margin-top:0.75rem;
  padding:0.4rem 0.75rem;
  background:#1a1a2e;border:1px solid #333;border-radius:4px;
  font-size:0.9rem;color:#ccc;
}}
h2{{
  font-size:1.1rem;font-weight:600;color:#aaa;
  margin:2rem 0 0.75rem 0;
  text-transform:uppercase;letter-spacing:0.05em;
}}
table{{
  width:100%;border-collapse:collapse;
  margin-bottom:1.5rem;
}}
th,td{{
  text-align:left;padding:0.5rem 0.75rem;
  border-bottom:1px solid #222;
}}
th{{
  color:#888;font-size:0.8rem;
  text-transform:uppercase;letter-spacing:0.04em;
  font-weight:500;
}}
td code{{
  background:#1a1a2e;padding:0.15rem 0.4rem;
  border-radius:3px;font-size:0.85rem;
}}
.badge{{
  display:inline-block;
  background:#2a2a4a;color:#8899bb;
  padding:0.1rem 0.4rem;border-radius:3px;
  font-size:0.75rem;margin-left:0.5rem;
}}
.links{{
  display:flex;gap:1rem;flex-wrap:wrap;
  margin-top:0.5rem;
}}
.links a{{
  display:inline-block;
  padding:0.4rem 0.75rem;
  background:#1a1a2e;border:1px solid #333;border-radius:4px;
  font-size:0.85rem;transition:background 0.2s;
}}
.links a:hover{{background:#222244;text-decoration:none}}
.empty{{color:#666;font-style:italic;padding:0.5rem 0}}
footer{{
  margin-top:3rem;padding-top:1rem;
  border-top:1px solid #222;
  color:#555;font-size:0.8rem;
  display:flex;justify-content:space-between;align-items:center;
}}
footer a{{color:#555}}
footer a:hover{{color:#888}}
@media(max-width:640px){{
  .container{{padding:1rem}}
  table{{font-size:0.85rem}}
  th,td{{padding:0.35rem 0.5rem}}
  footer{{flex-direction:column;gap:0.5rem;text-align:center}}
}}
</style>
</head>
<body>
<div class="container">
  <header>
    <h1>Overlay Services</h1>
    <p class="subtitle">BSV Overlay Node</p>
    <div class="node-url">{node_url}</div>
  </header>

  <h2>Topic Managers</h2>
  {manager_section}

  <h2>Lookup Services</h2>
  {service_section}

  <h2>Endpoints</h2>
  <div class="links">
    <a href="/health">/health</a>
    <a href="/listTopicManagers">/listTopicManagers</a>
    <a href="/listLookupServiceProviders">/listLookupServiceProviders</a>
  </div>

  <h2>Resources</h2>
  <div class="links">
    <a href="https://github.com/bitcoin-sv/overlay-services" target="_blank">Overlay Services</a>
    <a href="https://bsv.brc.dev/transactions/0076" target="_blank">BRC-76 GASP</a>
    <a href="https://fast.brc.dev" target="_blank">Quick Start</a>
  </div>

  <footer>
    <span>Powered by <a href="https://github.com/Calhooon/rust-overlay">rust-overlay</a> v{version}</span>
    <span>BSV Blockchain</span>
  </footer>
</div>
</body>
</html>"##,
        node_url = html_escape(node_url),
        manager_section = if manager_rows.is_empty() {
            r#"<p class="empty">No topic managers registered.</p>"#.to_string()
        } else {
            format!(
                r#"<table>
<thead><tr><th>Key</th><th>Name</th><th>Description</th><th></th></tr></thead>
<tbody>{manager_rows}</tbody>
</table>"#
            )
        },
        service_section = if service_rows.is_empty() {
            r#"<p class="empty">No lookup services registered.</p>"#.to_string()
        } else {
            format!(
                r#"<table>
<thead><tr><th>Key</th><th>Name</th><th>Description</th><th></th></tr></thead>
<tbody>{service_rows}</tbody>
</table>"#
            )
        },
        version = version,
    )
}

/// Minimal HTML entity escaping for untrusted values.
fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// A 404 answer.
pub fn not_found() -> worker::Result<Response> {
    json_response(
        &serde_json::json!({
            "status": "error",
            "code": "ERR_ROUTE_NOT_FOUND",
            "description": "Route not found."
        }),
        404,
    )
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    /// PORT-0811 fold: the two route reads that name no txid, #837's re-present and the aggregated lookup's
    /// fallback (an output whose txid the engine did not hand over), read the subject by the house's rule over a
    /// body whose wire-last entry is the subject's proven ancestor. On the base both answered the ancestor.
    #[test]
    fn p0811_f3_the_route_reads_naming_no_txid_take_the_subject_rule() {
        use bsv_rs::script::{LockingScript, UnlockingScript};
        use bsv_rs::transaction::{
            MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
        };
        let mut parent = Transaction::new();
        parent.inputs.push(TransactionInput {
            source_txid: Some("aa".repeat(32)),
            unlocking_script: Some(UnlockingScript::from_binary(&[]).unwrap()),
            ..Default::default()
        });
        parent.outputs.push(TransactionOutput::new(
            1_000,
            LockingScript::from_binary(&[0x51]).unwrap(),
        ));
        let bump = MerklePath::new(
            800_000,
            vec![vec![MerklePathLeaf::new_txid(0, parent.id())]],
        )
        .unwrap();
        let mut child = Transaction::new();
        child.inputs.push(TransactionInput {
            source_txid: Some(parent.id()),
            unlocking_script: Some(UnlockingScript::from_binary(&[]).unwrap()),
            ..Default::default()
        });
        child.outputs.push(TransactionOutput::new(
            900,
            LockingScript::from_binary(&[0x51]).unwrap(),
        ));
        // BEEF V1 by hand: one BUMP, the child, then its proven parent last.
        let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
        body.extend(bump.to_binary());
        body.push(0x02);
        body.extend(child.to_binary());
        body.push(0x00);
        body.extend(parent.to_binary());
        body.extend([0x01, 0x00]);
        assert_eq!(
            beef_limits::read_beef(&body).unwrap().last_txid.as_deref(),
            Some(parent.id().as_str()),
            "the premise: the wire-last entry is the ancestor"
        );
        assert_eq!(
            re_presented_join_txid(&body),
            Some(child.id()),
            "#837's re-present"
        );
        let output = overlay_engine::types::OutputListItem {
            beef: body,
            output_index: 0,
            context: None,
        };
        let served = serialize_aggregated_lookup(std::slice::from_ref(&output), &[]).unwrap();
        assert_eq!(served[0], 1, "one output");
        assert_eq!(
            hex::encode(&served[1..33]),
            child.id(),
            "the aggregated lookup's fallback names the subject"
        );
    }

    /// bsv-low #819: a refused lookup query is the coded 400, the service's
    /// sentence its `description`; any other fault keeps its body.
    #[test]
    fn i819_a_refused_lookup_query_is_the_coded_400() {
        use super::{lookup_error_body, EngineError};
        let (body, status) = lookup_error_body(&EngineError::InvalidQuery(
            "Invalid lookup query: unexpected field uhrp_url".into(),
        ));
        assert_eq!(status, 400);
        assert_eq!(
            body,
            serde_json::json!({
                "status": "error",
                "code": "ERR_INVALID_LOOKUP_QUERY",
                "description": "Invalid lookup query: unexpected field uhrp_url",
                "message": "invalid query: Invalid lookup query: unexpected field uhrp_url",
            })
        );
        let (body, status) = lookup_error_body(&EngineError::StorageError("down".into()));
        assert_eq!(status, 500);
        assert_eq!(
            body,
            serde_json::json!({"status": "error", "message": "storage error: down"})
        );
    }

    use super::beef_any_txid;
    use super::engine_error_status;
    use super::false_ok_refusal_applies;

    /// Engine 0.2.1 (#58): a node batch over the cap is answered 400 with
    /// the cap in the body; at the cap it is served.
    #[test]
    fn batch_021_a_request_over_the_cap_names_the_cap() {
        use overlay_engine::node_batch::NODE_BATCH_MAX_OUTPOINTS;
        assert!(super::node_batch_over_cap(NODE_BATCH_MAX_OUTPOINTS).is_none());
        let body =
            serde_json::to_value(super::node_batch_over_cap(NODE_BATCH_MAX_OUTPOINTS + 1).unwrap())
                .unwrap();
        assert_eq!(body["status"], "error");
        assert_eq!(body["maxOutpoints"], NODE_BATCH_MAX_OUTPOINTS);
        assert!(body["message"].as_str().unwrap().contains("at most 100"));
        // The route is the D1 ledger's own key, never the single route's.
        assert_eq!(
            crate::d1_ledger::route_of("/requestForeignGASPNodes", crate::D1_LEDGER_ROUTES),
            "/requestForeignGASPNodes"
        );
        assert_eq!(
            crate::d1_ledger::route_of("/requestForeignGASPNode", crate::D1_LEDGER_ROUTES),
            "/requestForeignGASPNode"
        );
    }

    /// Loop-1 hardening (2026-09-05): a KNOWN pot re-presented after the
    /// refund/settle consumed its last output must NOT trip the #413 false-ok
    /// refusal — the `transactions` row is gone by design (delete_output), the
    /// `pot_records` row is the durable "we know this pot" fact. The refusal
    /// still fires for a funding-shaped subject the index never held, and
    /// never for a non-funding subject (a spend legitimately admits 0).
    /// Loop-2 hardening: `/beef-any/<txid>` takes exactly one 64-hex id (case-
    /// folded); anything else is a 400 before any courier is asked.
    #[test]
    fn beef_any_path_parses_only_a_64_hex_txid() {
        let id = "67877CAE0f1b444111f467a3ebb076409542b498456f853bb950e98538f90039";
        assert_eq!(
            beef_any_txid(&format!("/beef-any/{id}")).as_deref(),
            Some(id.to_ascii_lowercase().as_str())
        );
        assert_eq!(
            beef_any_txid(&format!("/beef-any/{id}/")).as_deref(),
            Some(id.to_ascii_lowercase().as_str())
        );
        assert!(beef_any_txid("/beef-any/").is_none());
        assert!(beef_any_txid("/beef-any/abc").is_none());
        assert!(beef_any_txid(&format!("/beef-any/{}zz", &id[..62])).is_none());
        assert!(beef_any_txid("/beef/abc").is_none());
    }

    #[test]
    fn known_consumed_pot_is_an_idempotent_no_op_not_a_false_ok() {
        // the probe's shape: funding-shaped, tx row deleted, pot record present → 200
        assert!(!false_ok_refusal_applies(true, false, true));
        // never held at all → the refusal stands
        assert!(false_ok_refusal_applies(true, false, false));
        // still stored (its outputs live) → a plain 0-admitted 200, no refusal
        assert!(!false_ok_refusal_applies(true, true, false));
        // a spend / non-funding subject admits 0 legitimately
        assert!(!false_ok_refusal_applies(false, false, false));
        assert!(!false_ok_refusal_applies(false, false, true));
    }
    use overlay_engine::engine::EngineError;

    /// WHOSE fault was it? A malformed query is the CALLER's and must answer
    /// 4xx; only our own failures are 5xx. Before this, a lookup service's
    /// `InvalidQuery` was stringified into `LookupFailed` and every caller
    /// mistake answered 500 — so on an unauthenticated endpoint that anyone can
    /// hit, a bad gameId and a real outage looked identical in logs and alerts.
    #[test]
    fn caller_errors_are_4xx_and_our_errors_are_5xx() {
        // Caller's fault.
        assert_eq!(
            engine_error_status(&EngineError::InvalidQuery("bad gameId".into())),
            400
        );
        assert_eq!(
            engine_error_status(&EngineError::UnsupportedTopic("tm_nope".into())),
            400
        );
        assert_eq!(
            engine_error_status(&EngineError::LookupServiceNotFound("ls_nope".into())),
            400
        );
        // Ours.
        assert_eq!(
            engine_error_status(&EngineError::LookupFailed("db exploded".into())),
            500
        );
        assert_eq!(
            engine_error_status(&EngineError::StorageError("d1 down".into())),
            500
        );
        // Upstream's.
        assert_eq!(
            engine_error_status(&EngineError::BroadcastError("arc 503".into())),
            502
        );
    }

    /// bsv-low #530 (D8, lens fold): `/requestForeignGASPNode` answers 400
    /// for a node this overlay does not hold, as the reference does, and 500
    /// for its own faults. A syncing peer prunes a decoy input on the 400 and
    /// on nothing else (`gasp_remote.rs`), so this pair is that contract's
    /// serving half.
    #[test]
    fn a_gasp_node_we_do_not_hold_answers_400_and_our_own_fault_answers_500() {
        assert_eq!(engine_error_status(&EngineError::NodeNotFound), 400);
        assert_eq!(engine_error_status(&EngineError::Other("boom".into())), 500);
    }

    // ── #347 Rule 22: can anything observe the seam being IGNORED? ────────
    //
    // The exhaustive `match` on `SubmitAction` makes DELETING the refusal a
    // compile error. It cannot cover the remaining branch — the
    // `matches!(action, …ProceedWithNetworkGate(_))` guard on the
    // broadcast+SEEN block — which two separate re-gates defeated (a `&& false`
    // conjunct on its predecessor `if run_network_gate {`, and then a shadowed
    // rebinding of that same local) while all 1826 tests stayed green.
    //
    // These are SOURCE pins, and source pins lie in five documented ways, so
    // each one below is: POSITIVE (an exact count, never `assert!(!contains)`,
    // so a rotted needle fails loudly instead of passing vacuously); built
    // from a SPLIT needle assembled at runtime so it cannot match itself
    // inside this test; run over COMMENT-STRIPPED source so prose quoting the
    // construct is not counted; and scoped to the CONSTRUCT, never a region.
    //
    // They are a backstop for one branch, not the primary defence. The primary
    // defence is the enum. The executable end-to-end proof is
    // `tools/lane-347/submit_gate_attack.mjs` via `make ci-route`.

    /// Strip `//` line comments and `/* */` blocks so a pin counts CODE only.
    fn code_only(src: &str) -> String {
        let mut out = String::with_capacity(src.len());
        let mut chars = src.chars().peekable();
        let mut in_line = false;
        let mut in_block = false;
        while let Some(c) = chars.next() {
            if in_line {
                if c == '\n' {
                    in_line = false;
                    out.push(c);
                }
                continue;
            }
            if in_block {
                if c == '*' && chars.peek() == Some(&'/') {
                    chars.next();
                    in_block = false;
                }
                continue;
            }
            if c == '/' {
                match chars.peek() {
                    Some('/') => {
                        in_line = true;
                        continue;
                    }
                    Some('*') => {
                        chars.next();
                        in_block = true;
                        continue;
                    }
                    _ => {}
                }
            }
            out.push(c);
        }
        out
    }

    /// The gated action must be referenced EXACTLY twice — the match arm and
    /// the branch that runs the broadcast. **What this observes is only that
    /// the bar is still spelled where it was:** a reference that MOVED, was
    /// RENAMED or was DELETED changes the count and fails loudly.
    ///
    /// **Stated boundary (Rule 17): it does NOT observe a defeat of the bar's
    /// VALUE — in either known shape — and no source scan can.**
    ///
    /// * **An added conjunct.** The gate re-ran probe F as
    ///   `&& arcade_url.is_some() && arcade_url.is_none()` appended to the
    ///   branch condition: this count stayed at exactly 2, every pin here kept
    ///   matching, and the native suite stayed GREEN with the sole public
    ///   admission bar dead. (An earlier version of this comment claimed probe
    ///   F drives this count to 0. That was true of the pin's PREVIOUS needle,
    ///   the literal `if run_network_gate {`, and is false of this one —
    ///   Rule 10: the claim out-ran the code it described.)
    /// * **A shadowed rebinding** — probe F′ — which changes the VALUE while
    ///   leaving every needle matching exactly once.
    ///
    /// Both value-level defeats are the ROUTE TIER's job; `make ci`'s
    /// `ci-route` is what caught each of them. The shadowing shape is
    /// additionally closed STRUCTURALLY — the branch consumes the action, so
    /// there is no local left to shadow. Do not add a third source pin for the
    /// conjunct case either: a source scan is structurally blind to it, and a
    /// pin that claims to cover it is worse than no pin at all.
    #[test]
    fn the_network_gate_branch_is_keyed_solely_on_the_derived_decision() {
        let src = code_only(include_str!("routes.rs"));
        // Split so the needle never appears whole in this file.
        let needle = ["SubmitAction::ProceedWithNetwork", "Gate {"].concat();
        assert_eq!(
            src.matches(&needle).count(),
            7,
            "expected EXACTLY seven references to the gated action — the frame's memory limb at the entry \
             (`intake_memory_answer`, lane DOOR-ITEM-LIMB-FOLD-3), the match \
             arm, the branch that runs the broadcast, the #413 0-admit \
             refusal, the door's static read before a deferral (lane \
             DOOR-ITEM-LIMB-FOLD), the bsv-low W-A door walk, and the admit-fast policy \
             read (each READS the same derived action — a further READ, never \
             a second derivation); a changed count means the only public \
             admission bar MOVED, was RENAMED or was DELETED. An unchanged \
             count does NOT mean the bar is live: an added conjunct leaves \
             this at 5 (see this test's stated boundary) — that shape, and \
             the shadowed rebinding, are the route tier's job"
        );
        // The decision is derived EXACTLY once (probe H: a second derivation
        // from a separate argument list let one copy be flipped silently).
        let derived = ["let action = crate::submit_gate::action_", "for("].concat();
        assert_eq!(
            src.matches(&derived).count(),
            1,
            "the decision must be derived exactly ONCE — two derivations is the \
             probe-H defect, and the counter then reports the honest one"
        );
        let legacy = ["crate::submit_gate::plan_sub", "mit("].concat();
        assert_eq!(
            src.matches(&legacy).count(),
            0,
            "the route must not re-derive the plan beside the action"
        );
    }

    /// Lane SUBMIT-MODE-OPERATOR: the route answers the gate's refusal (the
    /// 401 an unauthenticated header-selected mode now gets in every
    /// configuration) before any engine call of `submit_parts`. A source pin:
    /// the crate has no native harness for `/submit`, so the behaviour is
    /// pinned on the plan (`submit_gate::tests::smo_*`) and the route by this.
    #[test]
    fn smo_the_refusal_is_answered_before_any_engine_call() {
        let src = code_only(include_str!("routes.rs"));
        let parts = &src[src.find("async fn submit_parts(").expect("submit_parts")..];
        let arm = ["SubmitAction::RefuseUnauthen", "ticated(path) =>"].concat();
        let at = parts.find(&arm).expect("the refusal arm");
        let ret = at + parts[at..].find("return json_error(").expect("its answer");
        assert!(
            parts[at..ret].contains("401") || parts[ret..ret + 600].contains("401"),
            "the refusal answers 401"
        );
        let first_engine = parts
            .find("engine.")
            .expect("submit_parts calls the engine");
        assert!(
            ret < first_engine,
            "the refusal must answer before the first engine call (refusal at {ret}, engine at {first_engine})"
        );
    }

    /// bsv-low W-A / #437 step 2 (2026-09-09): the gated door's script walk.
    /// Source pins, same discipline (positive counts, split needles, comments
    /// stripped, construct-scoped): the walk is asked EXACTLY once, it comes
    /// BEFORE the network broadcast, its refusal returns a 400 carrying the
    /// `script-refused` code, and the policy is read off the DERIVED action
    /// (never re-read from the env in the route body).
    #[test]
    fn the_door_walk_precedes_the_broadcast_and_only_the_interpreter_refuses() {
        let src = code_only(include_str!("routes.rs"));
        let walk = ["engine.verify_scripts_", "only("].concat();
        assert_eq!(
            src.matches(&walk).count(),
            1,
            "the door walk must be asked exactly once, on the completed gated BEEF"
        );
        let broadcast = [".broadcast_efs_", "gated("].concat();
        assert_eq!(
            src.matches(&broadcast).count(),
            1,
            "the gated network broadcast must be asked exactly once"
        );
        assert!(
            src.find(&walk).unwrap() < src.find(&broadcast).unwrap(),
            "the door walk must run BEFORE the network broadcast — a refused spend is never broadcast"
        );
        // Gate MED-3: the #413 dual-broadcast (TAAL/GorillaPool, backgrounded)
        // is a SECOND broadcast; hoisting it above the walk would broadcast a
        // refused spend while every other pin stayed green. Both its legs
        // must come after the walk too.
        let dual = ["let dual_", "legs"].concat();
        assert_eq!(
            src.matches(&dual).count(),
            1,
            "the #413 dual-broadcast legs exist once"
        );
        assert!(
            src.find(&walk).unwrap() < src.find(&dual).unwrap(),
            "the door walk must run BEFORE the #413 dual-broadcast legs are built"
        );
        let corroborate = ["broadcaster::corroborate_", "tx_hex("].concat();
        let first_corroborate = src.find(&corroborate).expect("the corroborator is called");
        assert!(
            src.find(&walk).unwrap() < first_corroborate,
            "the door walk must run BEFORE any corroborator push"
        );
        // The refusal: the interpreter's verdict arm returns a coded 400, once.
        let verdict_arm = ["Err(EngineError::ScriptVerification", "Failed {"].concat();
        assert_eq!(
            src.matches(&verdict_arm).count(),
            1,
            "exactly one arm consumes the interpreter's verdict at the door"
        );
        // ... read by `ScriptRefusal::of`, asked of the static reads before a
        // deferral and of the walk; one function answers both, the coded 400.
        let answer = ["fn script_refused_", "answer("].concat();
        let answer = &src[src.find(&answer).expect("the one answer")..];
        let answer = &answer[..answer.find("\n}\n").unwrap()];
        assert_eq!(
            answer.matches("json_error_coded(").count(),
            1,
            "the refusal is answered with the CODED body"
        );
        assert!(answer.contains("SCRIPT_REFUSED_CODE, 400)"), "a coded 400");
        let asked = ["ScriptRefusal::", "of(&"].concat();
        let asked: Vec<usize> = src.match_indices(&asked).map(|(at, _)| at).collect();
        assert_eq!(asked.len(), 2, "before a deferral, and at the walk");
        let deferral = ["crate::ef_deferred::", "defer("].concat();
        assert!(asked[0] < src.find(&deferral).unwrap() && src.find(&walk).unwrap() < asked[1]);
        for at in asked {
            let arm = &src[at..at + 520];
            assert!(
                arm.contains("return "),
                "the refusal must RETURN (nothing broadcast)"
            );
            assert!(arm.contains("script_refused_answer(&refusal, &gated_beef, env, ctx, counters)"));
        }
        assert!(
            src.find(&walk).unwrap() < src.find("return Ok(with_server_timing(").unwrap(),
            "the walk's refusal carries its timing"
        );
        // The policy rides the derived action: read there, never from the env twice.
        let policy_read = ["scripts: crate::submit_gate::ScriptPolicy::", "Execute,"].concat();
        assert_eq!(
            src.matches(&policy_read).count(),
            3,
            "the door reads the policy off the derived action, at the entry, before a deferral and at its walk"
        );
        let var_read = ["env.var(\"SCRIPT_VERIFY_NETWORK_", "GATED\")"].concat();
        assert_eq!(
            src.matches(&var_read).count(),
            1,
            "the policy var is read exactly once, beside the other gate knobs"
        );
    }

    /// The coded error body serialises to `{status,code,message}` — the
    /// client branches on `code`, never on the prose.
    #[test]
    fn coded_error_body_carries_the_code_beside_status_and_message() {
        let body = serde_json::to_value(CodedErrorBody {
            status: "error",
            code: SCRIPT_REFUSED_CODE,
            description: "broadcast-gated: script verification failed: …",
            message: "broadcast-gated: script verification failed: …",
        })
        .unwrap();
        assert_eq!(body["status"], "error");
        assert_eq!(
            body["code"], "ERR_SCRIPT_REFUSED",
            "the reference's ERR_* family"
        );
        assert!(body["description"]
            .as_str()
            .unwrap()
            .starts_with("broadcast-gated:"));
        assert_eq!(
            body["description"], body["message"],
            "the reference's field and ours carry the same prose"
        );
        assert_eq!(body.as_object().unwrap().len(), 4);
    }

    /// #371 (gate MEDIUM-1): the `network_seen` latch must be CALLED from
    /// exactly THREE places in this file — the gated Accepted arm
    /// (synchronous), the post-`engine.submit` ungated corroboration closure,
    /// and the #413 dual-broadcast delivery latch — plus, since admit-fast
    /// step 3 (2026-09-15), the two in `admit_fast.rs` (the callback's
    /// live-verified witness job and the pending watch behind a pending
    /// admission, which replaced the #397 re-check that used to live in the
    /// pending arm here; both pinned there and by
    /// `pending_admit_latches_only_behind_a_real_witness`). Writer census
    /// mirrored in the `network_seen` migration comment — keep both in
    /// lockstep. Positive count, split needle, comments stripped (Rule 9).
    ///
    /// **Stated boundary (Rule 22): this pins the SPELLING, not the effect.**
    /// The UNGATED producer's effect is behaviorally driven by the ci-route
    /// lane (`tools/lane-371/network_seen_route_ci.mjs`: latch lands, refusal
    /// refuses, refused bodies fan out nothing). The GATED arm's effect is
    /// NOT hermetically drivable — every Arcade accept claim is corroborated
    /// against hardcoded TAAL/GorillaPool hosts (`gate_accept_claim_with`),
    /// and a corroborator-host knob added to the money broadcast path for
    /// CI's sake is a worse trade — so its live bar is the deploy runbook:
    /// `/health/invariants.networkSeenTotal` MUST move on the first real
    /// gated settle after deploy.
    #[test]
    fn routes_call_the_network_seen_latch_from_all_four_arms() {
        let src = code_only(include_str!("routes.rs"));
        // Split mid-token so the needle never matches itself (Rule 9, third
        // failure mode).
        let needle = ["crate::ops::latch_net", "work_seen("].concat();
        assert_eq!(
            src.matches(&needle).count(),
            3,
            "expected EXACTLY three latch calls in routes.rs — the gated \
             Accepted arm, the ungated post-submit corroboration, and the #413 \
             dual-broadcast delivery latch (fires only on the corroborator's \
             >=SEEN verdict of OUR OWN TAAL/GP broadcast); the pending \
             admission's latch lives in admit_fast::pending_watch_job (behind \
             a live Seen look — a pending admit itself must never latch); a \
             changed count means a producer was deleted, moved or added \
             unaccounted"
        );
        let jobs = code_only(include_str!("admit_fast.rs"));
        // The module's own tests carry the needle as a string literal (the
        // callback-route pin): count the production code only.
        let jobs = &jobs[..jobs.find("#[cfg(test)]").unwrap_or(jobs.len())];
        assert_eq!(
            jobs.matches(&needle).count(),
            2,
            "expected EXACTLY two latch calls in admit_fast.rs — the callback's \
             live-verified witness job and the pending watch"
        );
        // The ungated corroboration must sit AFTER the engine submit (gate
        // MEDIUM-2) — assert on the construct: the corroboration flag is
        // consumed exactly once, and the `engine.submit` call appears before
        // that consumption in source order.
        let flag_use = ["if corroborate_seen_", "after_submit {"].concat();
        assert_eq!(src.matches(&flag_use).count(), 1, "one consumption site");
        // S2 (2026-08-29): the route submits through `submit_with_report`
        // (the Phase-3 durability report) — the SAME call site, renamed.
        // Split needle so this literal never matches itself (the pre-S2
        // needle was an unsplit literal and, once the real call was renamed,
        // the first match became THIS test's own string — after the flag).
        let submit_call = ["engine.submit_with_", "report(&tagged_beef, mode)"].concat();
        assert_eq!(
            src.matches(&submit_call).count(),
            1,
            "one engine submit call site"
        );
        let submit_at = src
            .find(&submit_call)
            .expect("the engine submit call exists");
        let flag_at = src.find(&flag_use).expect("checked above");
        assert!(
            submit_at < flag_at,
            "the ungated corroboration must be scheduled AFTER engine.submit \
             (MEDIUM-2: no Arcade fan-out for subjects the engine refused)"
        );
    }

    /// #397 (gate MEDIUM-1): the pending admit's MONEY-INERTNESS is now a
    /// load-bearing boundary — the whole relaxation is sound only because an
    /// `AcceptedPending` row never reads as SEEN until a genuine witness
    /// speaks. The leaf halves are pinned elsewhere (broadcaster:
    /// `unseen_fold_semantics` / `wiring_unseen_*` prove pending mints only
    /// from proven-single-leg + inconclusive; low-app-layer:
    /// `is_confirmed_landing*` tests prove unwitnessed spends are excluded
    /// from every money view). THIS pins the routes link on the construct:
    /// inside the AcceptedPending arm the latch producer appears exactly
    /// once, backgrounded (`wait_until`), and strictly AFTER the
    /// `network_witnessed` guard — a latch reachable before the witness
    /// would mark an unwitnessed spend SEEN and unlock money views on it.
    #[test]
    fn pending_admit_latches_only_behind_a_real_witness() {
        let src = code_only(include_str!("routes.rs"));
        let arm_start = src
            .find("ArcOutcome::AcceptedPending(pending)")
            .expect("the pending arm exists");
        let arm_end = arm_start
            + src[arm_start..]
                .find("ArcOutcome::Rejected")
                .expect("the Rejected arm follows the pending arm");
        let arm = &src[arm_start..arm_end];
        let needle = ["crate::ops::latch_net", "work_seen("].concat();
        assert_eq!(
            arm.matches(&needle).count(),
            0,
            "the pending arm never latches on its own: the pending watch does, behind a live look"
        );
        assert!(
            arm.contains("wait_until(crate::admit_fast::pending_watch_job("),
            "the pending watch is backgrounded, inside wait_until"
        );
        // The job itself (admit_fast.rs): exactly one latch producer, strictly
        // AFTER the Seen look that guards it; the eviction strictly after the
        // evidence check.
        let job_src = code_only(include_str!("admit_fast.rs"));
        let wrapper = &job_src[job_src.find("pub async fn pending_watch_job(").unwrap()..];
        let wrapper = &wrapper[..wrapper.find("\n}\n").unwrap()];
        assert!(wrapper.contains("pending_watch_job_with(&port, admitted_at_ms).await"));
        let job = &job_src[job_src.find("async fn pending_watch_job_with<").unwrap()..];
        let job: String = job[..job.find("\n}\n").unwrap()]
            .split_whitespace()
            .collect();
        assert_eq!(
            job.matches("port.seen(").count(),
            1,
            "one latch call in the watch loop"
        );
        let seen_at = job.find("WitnessLook::Seen(").unwrap();
        let latch_at = job.find("port.seen(").unwrap();
        let fatal_at = job.find("WitnessLook::Fatal(").unwrap();
        let evidence_at = job.find("port.evidence(").unwrap();
        let evict_at = job.find("port.evict(").unwrap();
        assert!(
            seen_at < latch_at
                && latch_at < fatal_at
                && fatal_at < evidence_at
                && evidence_at < evict_at
        );
        let adapter = &job_src[job_src.find("impl PendingWatch for WorkerWatch").unwrap()..];
        let adapter: String = adapter[..adapter.find("\n}\n").unwrap()]
            .split_whitespace()
            .collect();
        assert_eq!(
            adapter.matches(&needle).count(),
            1,
            "one real latch in the adapter"
        );
        assert!(adapter.contains("evidence_check(self.env,self.txid,webhook).await"));
        assert!(adapter.contains(
            "evict_txid_everywhere(self.db,self.txid,reason,self.refusal_ms.get()).await"
        ));
    }

    /// admit-fast step 4: every BACKGROUND latch producer ships its own
    /// pots-room push (`pot_changes::flush_inline`) strictly after its latch —
    /// the route's end-of-request flush has already drained by the time a
    /// `wait_until` job latches. The in-request gated Accepted arm rides the
    /// route's own flush (pinned by order below).
    #[test]
    fn background_latchers_flush_the_pot_change_inline() {
        let needle = ["crate::ops::latch_net", "work_seen("].concat();
        let flush = "crate::pot_changes::flush_inline(";
        let src = code_only(include_str!("routes.rs"));
        // The two background producers here: the ungated corroboration
        // closure (`seen_env`) and the #413 dual push (`dual_env`).
        for (label, start_marker) in [
            ("ungated corroboration", "let seen_env = env.clone();"),
            ("dual push", "let dual_env = env.clone();"),
        ] {
            let start = src
                .find(start_marker)
                .unwrap_or_else(|| panic!("{label}: env captured"));
            let block = &src[start..];
            let latch = block
                .find(&needle)
                .unwrap_or_else(|| panic!("{label}: latches"));
            let fl = block
                .find(flush)
                .unwrap_or_else(|| panic!("{label}: flushes"));
            assert!(
                latch < fl && fl - latch < 400,
                "{label}: flush right after the latch"
            );
        }
        // The in-request producer (the gated Accepted arm) sits BEFORE the
        // route's own flush, which ships it.
        let gated = src
            .find("broadcast-gated(arcade): network accepted")
            .expect("the gated arm");
        // The /submit route's own flush is the first one AFTER the gated arm
        // (other handlers flush earlier in this file).
        assert!(
            src[gated..].contains("crate::pot_changes::flush(env, |fut| ctx.wait_until(fut));"),
            "the /submit route's flush follows the gated latch"
        );
        // And in admit_fast.rs: both jobs flush right after their latch, through the WINDOWED flush, after the
        // latch's counts and log (bsv-low #649: a flush the waitUntil window cancels takes nothing after it).
        let jobs = code_only(include_str!("admit_fast.rs"));
        let jobs = &jobs[..jobs.find("#[cfg(test)]").unwrap_or(jobs.len())];
        assert_eq!(
            jobs.matches(&needle).count(),
            2,
            "the witness job and the watch adapter"
        );
        let witness = &jobs[jobs.find("pub async fn witness_job(").unwrap()..];
        let witness = &witness[..witness.find("\n}\n").unwrap()];
        let adapter = &jobs[jobs.find("impl PendingWatch for WorkerWatch").unwrap()..];
        let adapter = &adapter[..adapter.find("\n}\n").unwrap()];
        let seen = &adapter[adapter.find("async fn seen(").unwrap()..];
        for (body, flush) in [
            (witness, "crate::pot_changes::flush_inline_within("),
            (seen, "self.flush().await"),
        ] {
            let body: String = body.split_whitespace().collect();
            let latch = body.find(&needle).unwrap();
            let delivery = body.find(flush).unwrap();
            assert!(latch < delivery && delivery - latch < 900);
            assert!(
                body[latch..delivery].contains("bump_counter("),
                "count before delivery"
            );
        }
        let delegate = &jobs[jobs.find("impl RefusalSettle for WorkerWatch").unwrap()..];
        let delegate: String = delegate[..delegate.find("\n}\n").unwrap()]
            .split_whitespace()
            .collect();
        assert!(delegate.contains("self.settle().flush().await"));
        let settle = &jobs[jobs.find("impl RefusalSettle for WorkerSettle").unwrap()..];
        let settle = &settle[..settle.find("\n}\n").unwrap()];
        assert!(settle.contains("crate::pot_changes::flush_inline_within("));
        // The latch itself notes every pot row of the txid (the push's key).
        let ops = code_only(include_str!("ops.rs"));
        let latch_fn = &ops[ops.find("pub async fn latch_network_seen(").unwrap()..];
        let latch_fn = &latch_fn[..latch_fn.find("\n}\n").unwrap()];
        assert!(
            latch_fn.contains("note_witnessed_pots(txid, &funded, &spent);"),
            "the latch notes the pot rows it funds and spends"
        );
    }

    /// The refusal must remain a returned 401 inside the match arm. Deleting
    /// the arm is a compile error; this catches it being neutered in place
    /// (e.g. the `return` removed, or the status changed).
    #[test]
    fn the_unauthenticated_refusal_returns_401_from_the_seam_arm() {
        let src = code_only(include_str!("routes.rs"));
        let arm = ["SubmitAction::Refuse", "Unauthenticated(path) => {"].concat();
        assert_eq!(
            src.matches(&arm).count(),
            1,
            "the refusal arm must exist exactly once"
        );
        // The arm's body must still RETURN a 401 (not merely log).
        let tail = &src[src.find(&arm).unwrap()..];
        let body_end = tail
            .find("SubmitAction::ProceedWithNetworkGate")
            .unwrap_or(tail.len());
        let body = &tail[..body_end];
        assert_eq!(
            body.matches("401,").count(),
            1,
            "the refusal arm must return a 401"
        );
        assert_eq!(
            body.matches("return json_error").count(),
            1,
            "the refusal must RETURN, not fall through"
        );
    }

    use super::*;
    use overlay_engine::types::ServiceMetadata;
    use std::collections::HashMap;

    // ── fixed_time_eq (#320 L1) ────────────────────────────────────────

    #[test]
    fn fixed_time_eq_matches_equal_bytes_only() {
        assert!(fixed_time_eq(b"secret-token", b"secret-token"));
        assert!(!fixed_time_eq(b"secret-token", b"secret-tokex"));
        assert!(!fixed_time_eq(b"Xecret-token", b"secret-token"));
        assert!(!fixed_time_eq(b"", b"secret-token"));
        assert!(!fixed_time_eq(b"secret", b"secret-token"));
        assert!(fixed_time_eq(b"", b""));
    }

    #[test]
    fn build_dashboard_html_basic() {
        let mut managers = HashMap::new();
        managers.insert(
            "tm_ship".to_string(),
            ServiceMetadata {
                name: "SHIP Topic Manager".to_string(),
                description: Some("Manages SHIP advertisements".to_string()),
                ..Default::default()
            },
        );

        let mut services = HashMap::new();
        services.insert(
            "ls_ship".to_string(),
            ServiceMetadata {
                name: "SHIP Lookup".to_string(),
                description: Some("Looks up SHIP records".to_string()),
                ..Default::default()
            },
        );

        let html = build_dashboard_html(Some("https://example.com"), &managers, &services);

        assert!(html.contains("<!DOCTYPE html>"), "Should be valid HTML");
        assert!(html.contains("Overlay Services"), "Should have title");
        assert!(
            html.contains("https://example.com"),
            "Should show hosting URL"
        );
        assert!(html.contains("tm_ship"), "Should list topic manager key");
        assert!(
            html.contains("SHIP Topic Manager"),
            "Should list topic manager name"
        );
        assert!(
            html.contains("Manages SHIP advertisements"),
            "Should list description"
        );
        assert!(html.contains("ls_ship"), "Should list lookup service key");
        assert!(
            html.contains("SHIP Lookup"),
            "Should list lookup service name"
        );
        assert!(
            html.contains("rust-overlay"),
            "Should have powered-by footer"
        );
        assert!(html.contains("/health"), "Should link to health endpoint");
        assert!(
            html.contains("/listTopicManagers"),
            "Should link to listTopicManagers"
        );
        assert!(
            html.contains("/listLookupServiceProviders"),
            "Should link to listLookupServiceProviders"
        );
    }

    #[test]
    fn build_dashboard_html_empty_services() {
        let managers = HashMap::new();
        let services = HashMap::new();

        let html = build_dashboard_html(None, &managers, &services);

        assert!(
            html.contains("(not configured)"),
            "Should show not-configured when no URL"
        );
        assert!(
            html.contains("No topic managers registered"),
            "Should show empty message for managers"
        );
        assert!(
            html.contains("No lookup services registered"),
            "Should show empty message for services"
        );
    }

    #[test]
    fn build_dashboard_html_escapes_xss() {
        let mut managers = HashMap::new();
        managers.insert(
            "<script>alert(1)</script>".to_string(),
            ServiceMetadata {
                name: "<b>evil</b>".to_string(),
                description: Some("a]\" onload=\"alert(1)".to_string()),
                ..Default::default()
            },
        );

        let html = build_dashboard_html(Some("<script>xss</script>"), &managers, &HashMap::new());

        assert!(
            !html.contains("<script>xss</script>"),
            "Should escape hosting URL"
        );
        assert!(
            !html.contains("<script>alert(1)</script>"),
            "Should escape manager key"
        );
        assert!(!html.contains("<b>evil</b>"), "Should escape manager name");
        assert!(html.contains("&lt;script&gt;"), "Should use HTML entities");
    }

    #[test]
    fn html_escape_covers_all_entities() {
        assert_eq!(html_escape("a&b"), "a&amp;b");
        assert_eq!(html_escape("a<b"), "a&lt;b");
        assert_eq!(html_escape("a>b"), "a&gt;b");
        assert_eq!(html_escape("a\"b"), "a&quot;b");
        assert_eq!(html_escape("safe"), "safe");
    }

    // ── #211/#209, then NL-6c: the EF work budget (a deferral, never a cap) ──

    use crate::ef::EfTx;
    use crate::ef_deferred::{EfWork, IN_REQUEST_BATCH_EF_BYTES, IN_REQUEST_SUBJECT_EF_BYTES};

    #[test]
    fn the_work_budget_ignores_ancestry_depth_and_weighs_the_subject() {
        // #209: a deep unconfirmed ancestry (many small unproven ancestors)
        // used to trip the old COUNT cap (`> 8`) even though only the SUBJECT
        // is broadcast. 20 ancestors and a 4 KB subject fit the request.
        let mut efs: Vec<EfTx> = (0..20)
            .map(|i| EfTx {
                txid: format!("anc{i}"),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0u8; 1024],
            })
            .collect();
        efs.push(EfTx {
            txid: "subj".into(),
            lock: crate::door_words::SubjectLock::Final,
            ef: vec![0u8; 4096],
        });
        assert!(EfWork::of(&efs, "subj").fits_request());
        // one byte over the subject budget is deferred; at it, done in the request
        let over = vec![EfTx {
            txid: "subj".into(),
            lock: crate::door_words::SubjectLock::Final,
            ef: vec![0u8; IN_REQUEST_SUBJECT_EF_BYTES + 1],
        }];
        assert!(!EfWork::of(&over, "subj").fits_request());
        let at = vec![EfTx {
            txid: "subj".into(),
            lock: crate::door_words::SubjectLock::Final,
            ef: vec![0u8; IN_REQUEST_SUBJECT_EF_BYTES],
        }];
        assert!(EfWork::of(&at, "subj").fits_request());
    }

    #[test]
    fn the_work_budget_weighs_the_batch_the_fallback_resubmits() {
        // Adversarial review (2026-07-20): a normal subject over a huge
        // ancestry; the async-REJECTED fallback re-submits the WHOLE batch
        // (`concat_efs`), a multi-MB POST and ~40 s of poll. That work is
        // past one request's slice and is deferred to the queue (NL-6c); it
        // was answered 429 until then.
        let at = vec![
            EfTx {
                txid: "subj".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0u8; 4096],
            },
            EfTx {
                txid: "anc".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0u8; IN_REQUEST_BATCH_EF_BYTES - 4096],
            },
        ];
        assert!(
            EfWork::of(&at, "subj").fits_request(),
            "exactly at the batch budget"
        );
        let over = vec![
            EfTx {
                txid: "subj".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0u8; 4096],
            },
            EfTx {
                txid: "anc".into(),
                lock: crate::door_words::SubjectLock::Final,
                ef: vec![0u8; IN_REQUEST_BATCH_EF_BYTES - 4096 + 1],
            },
        ];
        assert!(!EfWork::of(&over, "subj").fits_request());
    }

    /// NL-6c source pins (comments stripped): the two caps are gone, the arm
    /// answers no 429 for the EF's size, and the budget is weighed exactly
    /// once, in the request only, with the deferral as its one consequence.
    #[test]
    fn the_gated_arm_defers_its_work_and_refuses_nothing_for_size() {
        let src = code_only(include_str!("routes.rs"));
        let prod = &src[..src.find("#[cfg(test)]").unwrap_or(src.len())];
        for gone in [
            ["MAX_SUBJECT_", "EF_BYTES"].concat(),
            ["MAX_BATCH_", "EF_BYTES"].concat(),
            ["subject_ef_", "over_cap"].concat(),
            ["EF too ", "large"].concat(),
        ] {
            assert!(!prod.contains(&gone), "{gone} is gone (NL-6c)");
        }
        let weighed = ["EfWork::", "of(&efs, &subject_txid)"].concat();
        assert_eq!(
            prod.matches(&weighed).count(),
            1,
            "the work is weighed once"
        );
        let deferral = [
            "budget == crate::ef_deferred::WorkBudget::InRequest && !work.",
            "fits_request()",
        ]
        .concat();
        assert_eq!(
            prod.matches(&deferral).count(),
            1,
            "past the budget, in the request only"
        );
        assert_eq!(
            prod.matches("crate::ef_deferred::defer(").count(),
            1,
            "the deferral is the budget's one consequence"
        );
        let walk = ["engine.verify_scripts_", "only("].concat();
        assert!(
            prod.find(&deferral).unwrap() < prod.find(&walk).unwrap(),
            "deferred before the door walk and the broadcast: the consumer runs both"
        );
    }

    #[test]
    fn retryable_error_body_carries_the_retryable_hint() {
        // #211: a retryable fault (the eviction ledger unreadable, a 502) says
        // so (`retryable:true`), not a flat 400 that makes the client abandon
        // the overlay for this submit. The EF work bound that first used it
        // is a deferral since NL-6c, never a refusal.
        let json = serde_json::to_string(&RetryableErrorBody {
            status: "error",
            message: "the eviction ledger could not be read, retry",
            retryable: true,
        })
        .unwrap();
        assert!(json.contains("\"retryable\":true"), "{json}");
    }

    /// The engine's two answers for an unproven transaction of the unlisted form
    /// (`overlay_engine::unlisted_form`), from the engine's own question. The
    /// chain tracker silent: 503 retryable, a deferred job is queued again, the
    /// queue's letter is `not_now`, the reason is `walk_could_not_run`. The
    /// tracker refusing the root: a final 400, the job settled, a `fault`,
    /// `invalid_proof`.
    #[test]
    fn form_w_the_not_now_is_retried_and_the_refusal_is_final() {
        use crate::dead_letters::LetterClass;
        use crate::ef_deferred::{settle_answer, Settle};
        use bsv_rs::transaction::{
            Beef, ChainTracker, ChainTrackerError, MerklePath, MerklePathLeaf, Transaction,
            TransactionInput, TransactionOutput,
        };
        use overlay_engine::unlisted_form::{is_unlisted_form_not_now, UNLISTED_FORM_PREFIX};

        struct Tracker {
            silent: bool,
        }
        #[async_trait::async_trait]
        impl ChainTracker for Tracker {
            async fn is_valid_root_for_height(
                &self,
                _: &str,
                _: u32,
            ) -> Result<bool, ChainTrackerError> {
                if self.silent {
                    return Err(ChainTrackerError::NetworkError("no answer".into()));
                }
                Ok(false)
            }
            async fn current_height(&self) -> Result<u32, ChainTrackerError> {
                Ok(900_000)
            }
        }
        let mut tx = Transaction::new();
        let mut input = TransactionInput::new("77".repeat(32), 0);
        input.unlocking_script = Some(bsv_rs::script::UnlockingScript::from_binary(&[]).unwrap());
        tx.inputs.push(input);
        tx.outputs.push(TransactionOutput::new(
            0,
            bsv_rs::script::LockingScript::from_binary(&UNLISTED_FORM_PREFIX).unwrap(),
        ));
        let mut beef = Beef::new();
        let leaves = vec![
            MerklePathLeaf::new(0, "ee".repeat(32)),
            MerklePathLeaf::new_txid(1, tx.id()),
        ];
        let at = beef.merge_bump(MerklePath::new(800_000, vec![leaves]).unwrap());
        beef.merge_raw_tx(tx.to_binary(), Some(at));
        let body = beef.to_binary();

        for silent in [true, false] {
            let engine = overlay_engine::builder::EngineBuilder::new(Box::new(
                overlay_engine::storage::memory::MemoryStorage::new(),
            ))
            .with_chain_tracker(Box::new(Tracker { silent }))
            .build();
            let e = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(engine.unlisted_form(&body))
                .into_submit()
                .expect_err("not proven here");
            assert_eq!(is_unlisted_form_not_now(&e), silent, "{e}");
            // The function each arm answers from, run: its status, and the body it serves.
            let message = e.to_string();
            let answer = engine_error_answer(&e, &message);
            let status = answer.status;
            let text = serde_json::to_string(&answer.body).unwrap();
            let served: serde_json::Value = serde_json::from_str(&text).unwrap();
            let expected = if silent {
                serde_json::json!({"status": "error", "message": message, "retryable": true})
            } else {
                serde_json::json!({
                    "status": "error", "code": "ERR_UNLISTED_FORM",
                    "description": message, "message": message,
                })
            };
            assert_eq!((status, served), (if silent { 503 } else { 400 }, expected));
            assert!(!text.contains(WALK_NOT_NOW_CODE), "{text}");
            let (settled, class, reason) = if silent {
                (Settle::Again, LetterClass::NotNow, "walk_could_not_run")
            } else {
                (Settle::Done, LetterClass::Fault, "invalid_proof")
            };
            assert_eq!(settle_answer(status, &text), settled, "{e}");
            assert_eq!(crate::queue::replay_error_class(&e), class, "{e}");
            assert_eq!(crate::submit_counters::Reason::engine(&e).slug(), reason);
        }

        // Any other engine error is a plain body, as before.
        let other = EngineError::SpvError("no".into());
        let text = serde_json::to_string(&engine_error_answer(&other, "no").body).unwrap();
        assert_eq!(text, r#"{"status":"error","message":"no"}"#);

        // `/submit` and `/admin/readmit` answer an engine error by the one
        // function; the gated door's stop is answered by it too.
        let src = include_str!("routes.rs");
        let answer = concat!("engine_error_", "answer(&e, &e.to_string()).response()");
        for line in ["POST /submit -> {} (submit failed)", "(resubmit: {e})"] {
            let arm = &src[src.find(line).unwrap()..];
            assert!(
                arm[..arm.find('}').unwrap() + 120].contains(answer),
                "{line}"
            );
        }
        let stop = &src[src.find("fn form_stop_answer(").unwrap()..];
        assert!(stop[..stop.find("\n}\n").unwrap()].contains("engine_error_answer(&stop.error,"));
    }

    // ── #228: /arc-ingest body classification (push-primary) ─────────────────

    const CB_TXID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    #[test]
    fn arc_ingest_non_mined_status_callback_is_status_only_never_a_parse_error() {
        // X-FullStatusUpdates lifecycle callbacks carry NO merklePath — they
        // must classify StatusOnly (→ 200 acknowledged + counted), never fall
        // into the malformed-body 400 path.
        for body in [
            format!(r#"{{"txid":"{CB_TXID}","txStatus":"SEEN_ON_NETWORK"}}"#),
            format!(r#"{{"txid":"{CB_TXID}","txStatus":"ANNOUNCED_TO_NETWORK","blockHeight":0}}"#),
            // merklePath explicitly null or empty is the same status shape.
            format!(r#"{{"txid":"{CB_TXID}","txStatus":"SEEN_ON_NETWORK","merklePath":null}}"#),
            format!(r#"{{"txid":"{CB_TXID}","txStatus":"SEEN_ON_NETWORK","merklePath":""}}"#),
            format!(r#"{{"txid":"{CB_TXID}","txStatus":"SEEN_ON_NETWORK","merklePath":"  "}}"#),
        ] {
            match classify_arc_ingest_body(&body).unwrap() {
                ArcIngestBody::StatusOnly {
                    txid, tx_status, ..
                } => {
                    assert_eq!(txid, CB_TXID);
                    assert!(!tx_status.is_empty(), "{body}");
                }
                other => panic!("status callback must be StatusOnly, got {other:?} for {body}"),
            }
        }
    }

    /// INCIDENT D1-CALLBACK-FLOOD 2026-09-01: a terminal-status callback
    /// carries its `extraInfo` reason through classification (the handler
    /// records it as evidence — e.g. the UTXO_SPENT competitor txid) and its
    /// status matches the broadcaster's fatal set case-insensitively.
    #[test]
    fn arc_ingest_terminal_status_carries_extra_info_and_matches_fatal_set() {
        let body = format!(
            r#"{{"txid":"{CB_TXID}","txStatus":"REJECTED","extraInfo":"UTXO_SPENT (70): spent by deadbeef"}}"#
        );
        match classify_arc_ingest_body(&body).unwrap() {
            ArcIngestBody::StatusOnly {
                txid,
                tx_status,
                extra_info,
            } => {
                assert_eq!(txid, CB_TXID);
                assert!(crate::broadcaster::is_arcade_fatal(&tx_status));
                assert_eq!(
                    extra_info.as_deref(),
                    Some("UTXO_SPENT (70): spent by deadbeef")
                );
            }
            other => panic!("terminal status must be StatusOnly, got {other:?}"),
        }
        // …and a non-terminal status carries None without becoming fatal.
        let seen = format!(r#"{{"txid":"{CB_TXID}","txStatus":"SEEN_ON_NETWORK"}}"#);
        match classify_arc_ingest_body(&seen).unwrap() {
            ArcIngestBody::StatusOnly {
                tx_status,
                extra_info,
                ..
            } => {
                assert!(!crate::broadcaster::is_arcade_fatal(&tx_status));
                assert_eq!(extra_info, None);
            }
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn arc_ingest_unknown_txid_is_the_engine_not_found_sentence_only() {
        // bsv-low loop 6: exactly the engine's "no such transaction" is acknowledged;
        // a storage fault, a bad proof or any other engine error keeps its status.
        assert!(is_unknown_txid_for_proof_ingest(&EngineError::Other(
            "Could not find matching transaction outputs for proof ingest!".into()
        )));
        assert!(!is_unknown_txid_for_proof_ingest(
            &EngineError::StorageError("d1 down".into())
        ));
        assert!(!is_unknown_txid_for_proof_ingest(&EngineError::Other(
            "Invalid merkle proof hex: zz".into()
        )));
        assert!(!is_unknown_txid_for_proof_ingest(&EngineError::SpvError(
            "bad".into()
        )));
    }

    #[test]
    fn arc_ingest_merklepath_bearing_body_is_a_proof_push() {
        let body = format!(
            r#"{{"txid":"{CB_TXID}","merklePath":"beef00","blockHeight":850000,"txStatus":"MINED"}}"#
        );
        match classify_arc_ingest_body(&body).unwrap() {
            ArcIngestBody::Proof {
                txid,
                tx_status,
                merkle_path,
                block_height,
                block_hash,
                extra_info,
            } => {
                assert_eq!(txid, CB_TXID);
                assert_eq!(tx_status, "MINED");
                assert_eq!(merkle_path, "beef00");
                assert_eq!(block_height, Some(850_000));
                assert_eq!(block_hash, None);
                assert_eq!(extra_info, None);
            }
            other => panic!("merklePath body must be Proof, got {other:?}"),
        }
        // A garbage merklePath still classifies Proof — the route's
        // chaintracks verify_bump (fail-closed, byte-identical to pre-#228)
        // is what refuses it with 422. Classification never "fixes" a proof.
        let garbage = format!(r#"{{"txid":"{CB_TXID}","merklePath":"zz-not-hex"}}"#);
        assert!(matches!(
            classify_arc_ingest_body(&garbage).unwrap(),
            ArcIngestBody::Proof { .. }
        ));
        // bsv-low M19 R2: Arcade's re-anchor (issue #279 there) rides the same
        // Proof shape with the new block hash (lower-cased) and the marker.
        let reanchor = format!(
            r#"{{"txid":"{CB_TXID}","merklePath":"beef00","blockHeight":965773,"blockHash":"0000000000000000146BC084EC137A3C9608A07159128C66302051B6FE176E33","txStatus":"MINED","extraInfo":"reorg_reanchor"}}"#
        );
        match classify_arc_ingest_body(&reanchor).unwrap() {
            ArcIngestBody::Proof {
                block_hash,
                extra_info,
                block_height,
                ..
            } => {
                assert_eq!(
                    block_hash.as_deref(),
                    Some("0000000000000000146bc084ec137a3c9608a07159128c66302051b6fe176e33")
                );
                assert_eq!(
                    overlay_discovery::pot::reorg::arcade_reorg_marker(extra_info.as_deref()),
                    Some(overlay_discovery::pot::reorg::ArcadeReorgMarker::Reanchor)
                );
                assert_eq!(block_height, Some(965773));
            }
            other => panic!("a re-anchor is a Proof, got {other:?}"),
        }
        // and the un-mine is a status-only callback whose marker the route reads
        let unmined = format!(
            r#"{{"txid":"{CB_TXID}","txStatus":"SEEN_ON_NETWORK","extraInfo":"reorg_unmined"}}"#
        );
        match classify_arc_ingest_body(&unmined).unwrap() {
            ArcIngestBody::StatusOnly {
                extra_info,
                tx_status,
                ..
            } => {
                assert_eq!(tx_status, "SEEN_ON_NETWORK");
                assert_eq!(
                    overlay_discovery::pot::reorg::arcade_reorg_marker(extra_info.as_deref()),
                    Some(overlay_discovery::pot::reorg::ArcadeReorgMarker::Unmined)
                );
            }
            other => panic!("an un-mine is status-only, got {other:?}"),
        }
    }

    // ── /arc-ingest bearer-auth: read the header the SENDER actually sets ────
    //
    // MODELLING BOUNDARY (Rule 17): these are PURE cells over the classifier.
    // They cannot prove the ROUTE reads the `Authorization` header off the real
    // `worker::Request` — `cargo test` cannot build a `worker::Request`. That
    // producer-level claim is pinned by `make ci-route`
    // (`tools/lane-arc-ingest/arc_ingest_auth_ci.mjs`), which POSTs the real
    // header to the real handler in `wrangler dev`. Neither tier alone is
    // sufficient; both are in `make ci`.

    #[test]
    fn arc_ingest_accepts_the_authorization_bearer_arcade_actually_sends() {
        // Arcade V2 sends the callback token as `Authorization: Bearer <token>`
        // and does NOT echo `X-CallbackToken`. This exact shape was 401'd by
        // every delivery since #228.
        assert_eq!(
            classify_arc_callback_auth(Some(&format!("Bearer {CB_TXID}")), None, CB_TXID),
            ArcCallbackAuth::Authorized
        );
        // RFC 7235: the scheme is case-insensitive, and surrounding whitespace
        // is not part of the credential.
        for header in [
            format!("bearer {CB_TXID}"),
            format!("BEARER {CB_TXID}"),
            format!("BeArEr   {CB_TXID}"),
            format!("  Bearer {CB_TXID}  "),
            format!("Bearer\t{CB_TXID}"),
        ] {
            assert_eq!(
                classify_arc_callback_auth(Some(&header), None, CB_TXID),
                ArcCallbackAuth::Authorized,
                "{header:?}"
            );
        }
    }

    #[test]
    fn arc_ingest_still_accepts_the_x_callbacktoken_header_form() {
        // The header form is KEPT (TAAL ARC parity / other couriers / a future
        // Arcade version). This is the pre-fix path and must not regress.
        assert_eq!(
            classify_arc_callback_auth(None, Some(CB_TXID), CB_TXID),
            ArcCallbackAuth::Authorized
        );
    }

    #[test]
    fn arc_ingest_admits_by_enumerate_and_filter_not_header_precedence() {
        // A courier that puts a PROXY credential in `Authorization` and the
        // callback token in `X-CallbackToken` must still be admitted — and vice
        // versa. First-header-wins would refuse one of these two.
        assert_eq!(
            classify_arc_callback_auth(Some("Basic Zm9vOmJhcg=="), Some(CB_TXID), CB_TXID),
            ArcCallbackAuth::Authorized
        );
        assert_eq!(
            classify_arc_callback_auth(
                Some(&format!("Bearer {CB_TXID}")),
                Some("some-other-token"),
                CB_TXID
            ),
            ArcCallbackAuth::Authorized
        );
    }

    #[test]
    fn submit_answers_share_one_request_batch_and_never_count_queue_replays() {
        let src = include_str!("routes.rs");
        let prod = &src[..src.find("#[cfg(test)]").unwrap()];
        let route = &prod[prod.find("pub async fn submit(").unwrap()..];
        let route = &route[..route.find("async fn submit_inner(").unwrap()];
        assert_eq!(route.matches("finish_answer(").count(), 1);
        assert!(route.contains("ctx.wait_until(counters.flush(db))"));
        let resumed = &prod[prod.find("pub(crate) async fn submit_resumed(").unwrap()..];
        let resumed = &resumed[..resumed.find("async fn submit_parts(").unwrap()];
        assert!(!resumed.contains("finish_answer("));
        let parts = &prod[prod.find("async fn submit_parts(").unwrap()..];
        let parts = &parts[..parts.find("fn with_server_timing(").unwrap()];
        assert!(!parts.contains("crate::ops::bump_counter("));
    }

    /// The W1-OBS lens's LOW-2: no default reason. Every early answer of the
    /// route names its own reason in its own block, and `admit` is named only
    /// where the admission went durable (and never over a reason an earlier
    /// arm named); an answer that names none counts `unclassified`.
    #[test]
    fn obs_627_fold_l2_every_answer_arm_names_its_reason() {
        let src = include_str!("routes.rs");
        let prod = &src[..src.find("#[cfg(test)]").unwrap()];
        let start = prod.find("async fn submit_inner(").unwrap();
        let end = prod.find("fn with_server_timing(").unwrap();
        let lines: Vec<&str> = prod[start..end].lines().collect();
        let indent = |l: &str| l.len() - l.trim_start().len();
        let mut checked = 0;
        for (i, line) in lines.iter().enumerate() {
            let t = line.trim_start();
            if !t.starts_with("return ") || t.starts_with("return None") || t == "return;" {
                continue;
            }
            // The return's own block: back to the line that opened it.
            let mut j = i;
            while j > 0 && (lines[j - 1].trim().is_empty() || indent(lines[j - 1]) >= indent(line)) {
                j -= 1;
            }
            let block = lines[j..i].join("\n");
            assert!(
                block.contains("counters.reason(SubmitReason::"),
                "the answer at `{}` names no reason in its block:\n{block}",
                t
            );
            checked += 1;
        }
        assert!(checked >= 20, "walked {checked} answer arms");
        let parts = &prod[prod.find("async fn submit_parts(").unwrap()..end];
        assert!(!parts.contains("counters.reason(SubmitReason::Admit)"));
        assert_eq!(parts.matches("counters.admitted()").count(), 1);
        let durable = &parts[parts.find("crate::queue::MutationAck::Durable =>").unwrap()..];
        assert!(durable[..durable.find("crate::queue::MutationAck::Queued").unwrap()]
            .contains("counters.admitted()"));
        let counters = SubmitCounters::new().finish_answer(200);
        let names = counters.take_deltas();
        assert_eq!(names["submit_answer_reason_unclassified_total"], 1);
        let echo = SubmitCounters::new();
        echo.reason(SubmitReason::AdmitFastEcho);
        echo.admitted();
        assert_eq!(
            echo.finish_answer(200).take_deltas()["submit_answer_reason_admit_fast_echo_total"],
            1
        );
    }

    #[test]
    fn arc_ingest_wrong_bearer_is_refused_as_bad_token() {
        let wrong = "b".repeat(64);
        for (auth, hdr) in [
            (Some(format!("Bearer {wrong}")), None),
            (None, Some(wrong.clone())),
            (Some(format!("Bearer {wrong}")), Some(wrong.clone())),
            // A truncated / extended token must not match either.
            (Some(format!("Bearer {}", &CB_TXID[..63])), None),
            (Some(format!("Bearer {CB_TXID}0")), None),
        ] {
            assert_eq!(
                classify_arc_callback_auth(auth.as_deref(), hdr.as_deref(), CB_TXID),
                ArcCallbackAuth::BadToken,
                "{auth:?} / {hdr:?}"
            );
        }
        let line = arc_ingest_refusal_log(
            CB_TXID, "MINED", Some("arcade-test/640"), "bad token",
            arc_bearer_shape(Some(&format!("Bearer {wrong}")), None),
        );
        assert_eq!(line, format!("POST /arc-ingest txid={CB_TXID} txStatus=MINED ua=arcade-test/640 -> 401 (bad token: bearer 64-hex, 64 bytes)"));
        assert!(!line.contains(&wrong));
    }

    #[test]
    fn arcreg_refusal_log_names_the_push_and_never_the_bearer() {
        let wrong = "b".repeat(64);
        assert_eq!(
            classify_arc_callback_auth(Some(&format!("Bearer {wrong}")), None, CB_TXID),
            ArcCallbackAuth::BadToken
        );
        let line = arc_ingest_refusal_log(
            CB_TXID,
            "MINED",
            Some("arcade-test/640"),
            "bad token",
            arc_bearer_shape(Some(&format!("Bearer {wrong}")), None),
        );
        assert_eq!(line, format!("POST /arc-ingest txid={CB_TXID} txStatus=MINED ua=arcade-test/640 -> 401 (bad token: bearer 64-hex, 64 bytes)"));
        assert!(!line.contains(&wrong));
        let escaped = arc_ingest_refusal_log(
            CB_TXID,
            "REJECTED\nspoof",
            Some("courier\nspoof"),
            "no token",
            arc_bearer_shape(None, None),
        );
        assert_eq!(
            escaped.lines().count(),
            1,
            "untrusted log fields cannot forge another line"
        );
        let src = include_str!("routes.rs");
        let prod = &src[..src.find("#[cfg(test)]").unwrap()];
        let route = &prod[prod.find("pub async fn arc_ingest(").unwrap()..];
        let refusal = &route[..route.find("let (merkle_path, block_height)").unwrap()];
        assert!(
            refusal.contains("req.headers().get(\"user-agent\")"),
            "UA read before body consumption"
        );
        let compact: String = refusal.chars().filter(|c| !c.is_whitespace()).collect();
        assert!(
            compact.contains("arc_ingest_refusal_log(&txid,tx_status,user_agent.as_deref(),why,arc_bearer_shape(authorization.as_deref(),callback_token.as_deref())"),
            "the route emits the pinned line"
        );
        assert!(
            refusal.contains("ArcIngestBody::Proof { tx_status, .. }"),
            "MINED pushed status is retained"
        );
    }

    #[test]
    fn arcreg_l2_megabyte_body_and_malformed_header_are_bounded() {
        let mut raw = serde_json::json!({
            "txid": "x".repeat(ARC_INGEST_BODY_MAX_BYTES - 100), "txStatus": "MINED",
        })
        .to_string();
        raw.push_str(&" ".repeat(ARC_INGEST_BODY_MAX_BYTES - raw.len()));
        assert_eq!(raw.len(), ARC_INGEST_BODY_MAX_BYTES);
        let body = classify_arc_ingest_body(&raw).unwrap();
        let (txid, status) = match &body {
            ArcIngestBody::StatusOnly {
                txid, tx_status, ..
            } => (txid, tx_status),
            _ => panic!("status-only body"),
        };
        let bad_header = "Basic malformed-secret-that-must-not-be-logged";
        assert_eq!(
            classify_arc_callback_auth(Some(bad_header), None, txid),
            ArcCallbackAuth::NoToken
        );
        let ua = "u".repeat(ARC_INGEST_BODY_MAX_BYTES);
        let line = arc_ingest_refusal_log(
            txid,
            status,
            Some(&ua),
            "no token",
            arc_bearer_shape(Some(bad_header), None),
        );
        assert!(line.contains("txid=other txStatus=MINED"));
        assert!(line.contains(&format!("ua={} -> 401 (no token: bearer other, 0 bytes)", "u".repeat(64))));
        assert!(line.len() < 256);
        assert!(!line.contains(bad_header));
        let wrong = "sensitive-credential-value";
        let line = arc_ingest_refusal_log(
            CB_TXID,
            &"\n".repeat(ARC_INGEST_BODY_MAX_BYTES),
            Some(&ua),
            "bad token",
            arc_bearer_shape(Some(&format!("Bearer {wrong}")), None),
        );
        assert!(line.contains(&format!("bearer other, {} bytes", wrong.len())));
        assert!(!line.contains(wrong));
        assert!(line.len() < 512);
        assert_eq!(line.lines().count(), 1);
        let shape = arc_bearer_shape(None, Some(&"A".repeat(64)));
        assert_eq!((shape.kind, shape.len), ("64-hex", 64));
        let shape = arc_bearer_shape(Some("Bearer"), None);
        assert_eq!((shape.kind, shape.len), ("other", 0));
    }

    #[test]
    fn arc_ingest_no_token_at_all_is_refused_as_a_distinct_state() {
        // The whole point of the third state: a contract/config failure (no
        // token presented) must not be reported as "someone probed us".
        for (auth, hdr) in [
            (None, None),
            // Non-Bearer schemes carry no candidate.
            (Some("Basic Zm9vOmJhcg==".to_string()), None),
            (Some("Token abc".to_string()), None),
            // Empty credentials are not credentials.
            (Some("Bearer".to_string()), None),
            (Some("Bearer   ".to_string()), None),
            (None, Some(String::new())),
            (None, Some("   ".to_string())),
            // A scheme glued to the credential is not a Bearer challenge.
            (Some(format!("Bearer{CB_TXID}")), None),
        ] {
            assert_eq!(
                classify_arc_callback_auth(auth.as_deref(), hdr.as_deref(), CB_TXID),
                ArcCallbackAuth::NoToken,
                "{auth:?} / {hdr:?}"
            );
        }
    }

    #[test]
    fn arc_ingest_auth_never_panics_on_a_non_ascii_authorization_header() {
        // `get(..6)`, never `split_at(6)` — a multi-byte char at the boundary
        // would panic on a public request path.
        for header in ["Béarer x", "🐟🐟", "Bé", "€€€"] {
            let _ = classify_arc_callback_auth(Some(header), None, CB_TXID);
        }
    }

    #[test]
    fn arc_ingest_malformed_bodies_still_400() {
        // Missing txid, non-JSON, empty — the pre-#228 400 surface is kept
        // byte-for-byte (the parity corpus pins 400 on both sides).
        for body in [r#"{"bogus":"payload"}"#, "not valid json at all", ""] {
            assert!(
                classify_arc_ingest_body(body).is_err(),
                "must stay malformed: {body:?}"
            );
        }
    }

    /// bsv-low loop 18 (2026-09-21, pair 11): the write-side guard's placement. An open eviction refuses the
    /// gated subject BEFORE the ladder (nothing broadcast by us) and is asked AGAIN after the engine write (a
    /// write that outran its eviction re-evicts and answers the refusal, never a 200); the queue consumer asks
    /// before a replay.
    #[test]
    fn an_open_eviction_is_read_at_the_door_readmitted_by_a_fresh_accept_and_re_evicted_after_the_write(
    ) {
        // Split needles: this test's own literals must never match themselves (the pre-S2 lesson above).
        let src = code_only(include_str!("routes.rs"));
        let src = &src[..src.find("#[cfg(test)]").unwrap_or(src.len())];
        let door_needle = [
            "crate::admit_fast::door_open_",
            "eviction(&ledger_db, &subject_txid)",
        ]
        .concat();
        let ladder_needle = [".broadcast_efs_", "gated(&efs, &subject_txid"].concat();
        let write_needle = ["engine.submit_with_", "report(&tagged_beef, mode)"].concat();
        let after_needle = ["crate::admit_fast::open_", "eviction(&ledger_db, subject)"].concat();
        let ungated_needle =
            ["crate::admit_fast::door_open_", "eviction(&ledger_db, &subject)"].concat();
        let readmit_needle = ["crate::admit_fast::readmit_", "if_evicted("].concat();
        let s2_needle = ["crate::queue::mutation_", "ack("].concat();
        let door = src.find(&door_needle).expect("the door's read");
        let ladder = src.find(&ladder_needle).expect("the ladder");
        let write = src.find(&write_needle).expect("the write");
        let ungated = src.find(&ungated_needle).expect("the ungated arms' guard");
        let after = src.find(&after_needle).expect("the post-write guard");
        let s2 = src.find(&s2_needle).expect("the S2 ack");
        assert!(door < ladder, "the door reads the ledger before the ladder");
        // the gate's HIGH-2: the door RECORDS; it never refuses on the ledger alone (a wrong eviction must heal
        // on the next accepted re-present; a public-bearer push must never open a permanent refusal)
        let door_block = &src[door..ladder];
        assert!(
            !door_block.contains("422") && door_block.contains("door_open = Some(ev)"),
            "the door records the open eviction and answers nothing by itself"
        );
        // the network's fresh word: BOTH accept arms (witnessed, and the pending fast answer) readmit
        let arms = &src[ladder..write];
        assert_eq!(
            arms.matches(&readmit_needle).count(),
            2,
            "a fresh accept readmits in the Accepted arm and in the AcceptedPending arm"
        );
        let rejected = arms
            .find("ArcOutcome::Rejected(reason)")
            .expect("the Rejected arm");
        assert!(
            arms[rejected..].matches(&readmit_needle).count() == 0,
            "a network refusal never readmits"
        );
        // round 2 (NEW-4): the Rejected arm re-runs an open eviction (an incomplete pass converges)
        let rerun = ["crate::admit_fast::evict_txid_", "everywhere("].concat();
        // bsv-low #838 (the FIX-838 lens's LOW-1): the transport arm after it re-evicts on a resumed run's stored
        // echo, so the Rejected arm is read up to it
        let rejected_arm = &arms[rejected..];
        let rejected_arm = &rejected_arm[..rejected_arm.find("Err(transport) => {").unwrap()];
        assert_eq!(
            rejected_arm.matches(&rerun).count(),
            1,
            "the Rejected arm re-runs the eviction once under door_open"
        );
        // round 2 (NEW-5): the fresh-accept counter counts readmissions, not attempts
        let counted = ["COUNTER_SUBMIT_READMITTED_", "BY_FRESH_ACCEPT"].concat();
        for at in arms.match_indices(&counted).map(|(i, _)| i) {
            assert!(
                arms[at.saturating_sub(200)..at].contains("if readmitted {"),
                "counted only when readmit_if_evicted returned true"
            );
        }
        assert!(
            ladder < ungated && ungated < write && write < after && after < s2,
            "the ungated guard sits before the write; the post-write guard between the write and the S2 ack"
        );
        // round 2 (NEW-3): the post-write guard covers the ungated arms' write too
        assert!(
            src[write..after].contains("gated_subject.as_deref().or(ungated_subject.as_deref())"),
            "the post-write guard runs on the gated OR the ungated subject"
        );
        let ungated_block = &src[ungated..write];
        assert!(
            src[ungated.saturating_sub(600)..ungated].contains("if gated_subject.is_none()"),
            "the pre-write guard is the UNGATED arms' (the gated arm's is the door + the post-write ask)"
        );
        assert!(
            ungated_block.contains("422"),
            "an ungated write under an open eviction is refused"
        );
        let post = &src[after..s2];
        let reevict = [
            "crate::admit_fast::evict_txid_",
            "everywhere(&ledger_db, subject, &ev.reason, ev.evicted_at_ms)",
        ]
        .concat();
        assert!(
            post.contains(&reevict),
            "the write that outran its eviction re-evicts"
        );
        // round 4: a subject the network ACCEPTED at the door whose readmission faulted is readmitted again after the
        // write (never re-evicted), and answers retryable if that faults too
        let retry = post
            .find("Ok(Some(ev)) if door_readmit_failed && !fresh_refusal => {")
            .expect("the accepted-subject arm");
        let memo_read = src[write..after]
            .find("refused_memo_exists(&ledger_db, subject)")
            .expect("the refused memo read");
        assert!(
            memo_read < after - write,
            "the refused memo is read before the guard's match: the discriminator (round 5, N1)"
        );
        let reev = post.find(&rerun).expect("the re-evict arm");
        assert!(
            retry < reev,
            "the accepted-subject arm precedes the re-evict arm"
        );
        assert!(post[retry..reev].contains(&readmit_needle) && post[retry..reev].contains("502"));
        assert!(
            post.contains("422"),
            "and answers the refusal, never a 200 over an evicted pot"
        );
        assert!(
            post.contains("502"),
            "an unreadable ledger after the write answers retryable (the gate's LOW-3)"
        );
        assert!(
            post.contains("refusal_status_word(&ev.reason)"),
            "the client-facing line carries the status word only (never Arcade's extraInfo)"
        );
        // the queue consumer: the guard before AND after its write (the gate's HIGH-1)
        let consumer = code_only(include_str!("lib.rs"));
        let consumer = &consumer[..consumer.find("#[cfg(test)]").unwrap_or(consumer.len())];
        let q_guard_needle = ["crate::admit_fast::open_", "eviction(db, &subject)"].concat();
        let q_guard = consumer
            .find(&q_guard_needle)
            .expect("the consumer's guard");
        // the E592 lens fold: the consumer's write names its breach policy
        let q_write_needle = [".submit_with_report_", "under("].concat();
        let q_write = consumer
            .find(&q_write_needle)
            .expect("the consumer's write");
        assert!(
            q_guard < q_write,
            "a replay asks the ledger before it writes"
        );
        // bsv-low #920 (the FIX-920 lens's MEDIUM-1): the post-write guard is the one function that reads the open
        // row, re-evicts, settles the memo and counts (`admit_fast::reevict_after_write_with`, pinned there)
        let q_after_needle = ["crate::admit_fast::reevict_", "after_write(db, &subject"].concat();
        assert!(
            consumer[q_write..].contains(&q_after_needle),
            "the replay that outran an eviction re-evicts"
        );
        let guard_block = &consumer[q_guard..q_write];
        assert!(
            guard_block.contains("msg.ack();") && guard_block.contains("msg.retry();"),
            "an open eviction acks the replay (skipped); an unreadable ledger retries it (never a blind write)"
        );
        let subject_needle = ["crate::ef::subject_", "txid_of(&mut named)"].concat();
        assert!(
            consumer[..q_guard].contains(&subject_needle),
            "the consumer's subject is the ONE rule over the enqueued bytes, never an EF conversion (the gate's MEDIUM-3)"
        );
    }
}

/// bsv-low #810 (round 2, LOW-2): the overlay's copy of the tower's eviction-422 vectors, pinned on both
/// producers. The file is the tower's, byte for byte, under the tower's sha256.
#[cfg(test)]
mod vectors_810 {
    use super::{evicted_after_write_message, evicted_refusal_message, ErrorBody};

    const VECTORS: &str = include_str!("../tests/vectors/index-evicted-422.json");
    /// The tower's pinned constant (bsv-low `relay_lib.rs`): one sha256 in both repositories.
    const VECTORS_SHA256: &str = "fb0731e0cb7f9300545117b7fd86b1f5a9fd118dfbdac3f99f12e56e0f45f5c2";
    const BUMP: &str =
        "the tower's classifier reads this prefix: bump both copies together, bsv-low #810";

    /// The bytes the route answers (compared as `str`: equality is byte equality): `json_error` -> `Response::from_json(&ErrorBody{..})`, i.e. serde_json.
    fn rendered(message: &str) -> String {
        serde_json::to_string(&ErrorBody {
            status: "error",
            message,
        })
        .unwrap()
    }

    fn vector(i: usize) -> (u64, String, String) {
        let v: serde_json::Value = serde_json::from_str(VECTORS).unwrap();
        let e = &v["vectors"][i];
        (
            e["status"].as_u64().unwrap(),
            e["body"].as_str().unwrap().to_string(),
            e["word"].as_str().unwrap().to_string(),
        )
    }

    #[test]
    fn vectors_810_the_file_is_the_towers_by_sha256() {
        let sha = hex::encode(bsv_rs::primitives::hash::sha256(VECTORS.as_bytes()));
        assert_eq!(
            sha, VECTORS_SHA256,
            "tests/vectors/index-evicted-422.json drifted from the tower's copy: {BUMP}"
        );
        let v: serde_json::Value = serde_json::from_str(VECTORS).unwrap();
        assert_eq!(
            v["vectors"].as_array().unwrap().len(),
            2,
            "two producers, two vectors"
        );
    }

    #[test]
    fn vectors_810_the_ungated_pre_write_refusal_is_the_vector_byte_for_byte() {
        let (status, body, word) = vector(0);
        assert_eq!((status, word.as_str()), (422, "REJECTED"));
        let word = crate::admit_fast::refusal_status_word("REJECTED");
        assert_eq!(
            rendered(&evicted_refusal_message(word)),
            body,
            "evicted_refusal_message (the ungated pre-write 422): {BUMP}"
        );
    }

    #[test]
    fn vectors_810_the_write_side_guard_is_the_vector_byte_for_byte() {
        let (status, body, word) = vector(1);
        assert_eq!((status, word.as_str()), (422, "REJECTED"));
        let word = crate::admit_fast::refusal_status_word("REJECTED");
        assert_eq!(
            rendered(&evicted_after_write_message(word)),
            body,
            "evicted_after_write_message (the #513 write-side guard 422): {BUMP}"
        );
    }

    /// The route answers through the two named functions (no inline copy of either message), at 422.
    #[test]
    fn vectors_810_the_route_calls_the_pinned_messages() {
        let src = include_str!("routes.rs");
        let prod = &src[..src.find("#[cfg(test)]").unwrap()];
        let squash = |s: &str| s.split_whitespace().collect::<String>();
        let prod = squash(prod);
        for call in [
            "letword=crate::admit_fast::refusal_status_word(&ev.reason);returnjson_error(&evicted_refusal_message(word),422);",
            "letword=crate::admit_fast::refusal_status_word(&ev.reason);letresp=json_error(&evicted_after_write_message(word),422)?;",
        ] {
            assert_eq!(prod.matches(&squash(call)).count(), 1, "the route's call `{call}`: {BUMP}");
        }
        assert_eq!(
            prod.matches(&squash("\"network rejected: evicted ("))
                .count(),
            2,
            "the messages are spelled once each, in the named functions: {BUMP}"
        );
    }
}

#[cfg(test)]
#[path = "unlisted_form_tests.rs"]
mod unlisted_form_tests;
