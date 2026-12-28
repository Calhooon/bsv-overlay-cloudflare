//! Queue message types for the onSteakReady pattern — and, since S2
//! (ARCHITECTURE v2 principle 1, bsv-low 2026-08-29), the QUEUE-DURABLE
//! ADMISSION replay.
//!
//! Mutations are enqueued as `MutationMessage` and processed by the
//! `#[event(queue)]` consumer. The BEEF + topics are serialized as JSON: the
//! BEEF base64-encoded INLINE while the message fits [`QUEUE_MESSAGE_ROOM`]
//! (under CF Queue's 128 KB message limit), and past it written to R2 FIRST
//! (`BEEF_BLOBS`) with the message carrying its key ([`BeefRef`]; bsv-low
//! #585, door 3: a queued submission has no size cap of the queue's making).
//!
//! ## S2 — an ack is durable
//!
//! `/submit` writes through synchronously (so a `/lookup` on this instance
//! sees the admission immediately). Until S2 every Phase-3 write failure
//! was swallowed inside `engine.submit` and the route acked 200 — under
//! the 2026-08-26 D1-overload storm the overlay acked admissions whose
//! rows never existed (the phantom class). Now `engine.submit_with_report`
//! names every fault, and the route ENQUEUES the same bytes for an
//! idempotent replay before it acks; if the queue cannot take them the
//! route refuses (502, retryable) instead of acking a write it does not
//! hold. The consumer replays through the same engine (every backend write
//! is `INSERT OR IGNORE`/`OR REPLACE`/`UPDATE`; a faulted topic is never
//! recorded as applied, so the replay is re-validated, not deduplicated
//! away), retries with the platform's backoff, and dead-letters after
//! `max_retries` — a dropped write is REDELIVERED, not vanished.
//!
//! ## The R2 object (bsv-low #585, door 3)
//!
//! * THE KEY: [`r2_key`], `mutations/<sha256 of the BEEF>/<32 hex of
//!   sha256(sorted topics, "\n", mode)>`: one object per (bytes, topics,
//!   mode), so an ack of one message never deletes the bytes of another
//!   topic set's.
//! * THE WRITE comes before the enqueue; a write that faults (or a missing
//!   binding) is the producer's 502, as a failed send is. No body is refused
//!   for its size (the d3 fold-2, E585-D3-M1): the consumer's policy is the
//!   engine's own (`QUEUE_BEEF_LIMITS`), so whatever `/submit` admitted rides.
//!   Every write stamps the object's `customMetadata.touched` ([`TOUCHED_META`],
//!   ms): the orphan sweep judges age by the later of it and R2's `uploaded`. A send that faults
//!   after the write leaves the object (the client's re-presentation writes
//!   the same key again): never deleted here, a twin's message may name it.
//! * THE READ: the consumer fetches the object, checks its length and sha256
//!   against the message's (and the key's), then replays it exactly as an
//!   inline body. A read fault and a mismatch are each the replay's FAULT
//!   (class `fault`, never "not now"): handed back, dead-lettered, parked
//!   with the key.
//! * THE TWIN (the d3 fold): two messages of the same bytes, topics and mode
//!   (a client re-presenting a large JOIN) name ONE object, and the first
//!   ack deletes it. A message whose object is MISSING is therefore judged
//!   by its SUBJECT ([`missing_verdict`]): under an open eviction it is
//!   acked as the replay with bytes would be; with an applied row in every
//!   topic it names it is a DUPE (the engine's own dedup rule: the replay
//!   with bytes would write nothing), acked, no letter; otherwise it is the
//!   replay's FAULT, as before. The rule holds no reference count: the
//!   object's writers are the door and the lever, in two stores (R2 and D1)
//!   with no transaction across them, so a count could be wrong in both
//!   directions; the applied rows are the fact the count would stand for.
//! * THE DELETION RULE: an object is deleted on the consumer's ACK (at the
//!   end of its batch), when its dead letter is LOST on a DEFERRAL (the DLQ's
//!   last delivery, a clean read said no row holds it; a park that FAULTED
//!   leaves it to the sweep, E585-D3-L2) or dropped as the lighter copy of a
//!   parked key, and on the operator's discard. Never by a bucket expiry rule.
//!   One ack LEAVES it (E585-D3-L1 and DELTA-L2, [`landed_ack`]): a durable
//!   replay with a named topic that FAILED (its manager erred: no applied
//!   row, no fault), whatever the others did, since a twin in flight would
//!   read it MISSING and be judged unlanded in the failed topic; the twin
//!   replays the bytes as the first did. An object so left that nothing
//!   names is the sweep's (8 days).
//!   `dead_letters.rs` holds the last three.

use overlay_engine::beef_limits;
use overlay_engine::types::SubmitMode;
use serde::{Deserialize, Serialize};

/// The R2 bucket binding of every overlay wrangler config (bsv-low #585, door 3).
pub const BEEF_BLOBS_BINDING: &str = "BEEF_BLOBS";

/// The room of an INLINE message: the JSON of its WORST form (re-driven: the
/// reason `redrive` and the letter's key added, [`inline_worst_len`]) in bytes.
/// CF Queues refuse a message past 128 KB; 124,000 leaves 4,000 under the
/// decimal reading of that. Before #585 the cap was 90,000 raw BEEF bytes,
/// 120,000 of base64 plus an envelope of a few hundred: every body that rode
/// the queue then is inline now, byte for byte.
pub const QUEUE_MESSAGE_ROOM: usize = 124_000;
const _: () = assert!(
    QUEUE_MESSAGE_ROOM < 128_000,
    "Cloudflare Queues limits: message size 128 KB"
);
/// The var that LOWERS the room (a decimal integer, clamped to
/// [`QUEUE_MESSAGE_ROOM_MIN`] ..= [`QUEUE_MESSAGE_ROOM`]; unset, empty or not a
/// number is the default). Lower sends more bodies through R2 and nothing
/// else; the route tier sets it to drive the R2 path with small bodies.
pub const QUEUE_MESSAGE_ROOM_VAR: &str = "MUTATION_QUEUE_INLINE_ROOM";
/// The least inline room the var may set.
pub const QUEUE_MESSAGE_ROOM_MIN: usize = 1024;

/// PURE: the inline room in force ([`QUEUE_MESSAGE_ROOM_VAR`]).
#[must_use]
pub fn inline_room(var: Option<&str>) -> usize {
    var.and_then(|v| v.trim().parse::<usize>().ok())
        .map_or(QUEUE_MESSAGE_ROOM, |r| {
            r.clamp(QUEUE_MESSAGE_ROOM_MIN, QUEUE_MESSAGE_ROOM)
        })
}

/// Decode a queue/letter's BEEF and read it through the streaming door
/// before returning it to any subject reader or admission path: invalid
/// bytes are refused with their offset and kind, and a valid BEEF is read
/// whatever its length (NL-6; the CONSUMER never bounds what it was handed).
/// A replay failure keeps the consumer's existing retry/dead-letter
/// lifecycle. `_door` names where the reader stands; nothing of it is read.
///
/// An inline body arrives whole, base64 in one message, under the platform's
/// 128 KB message; a body past that room rides by key in R2 (bsv-low #585
/// door 3) and its object's bytes are read through the same door by
/// [`check_replay_blob`]. Neither the producer nor the replay refuses a body
/// for its size.
pub(crate) fn decode_beef_b64(
    encoded: &str,
    _door: &overlay_engine::beef_limits::BeefLimits,
) -> Result<Vec<u8>, String> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let bytes = STANDARD.decode(encoded).map_err(|e| e.to_string())?;
    // No proof limb here (the fold's M2): this decode is also the dead letters' subject read and the lever's, of
    // bytes this service queued; the consumer reads the limb itself, before this decode, for a message WITHOUT the
    // gated mark ([`read_for_replay`], [`replay_reads_the_limb`]).
    beef_limits::read_beef(&bytes).map_err(|refusal| refusal.to_string())?;
    Ok(bytes)
}

/// The engine's word for a replay's bytes the proof limb stopped (`WalkCouldNotRun`, limb `OverProof`), so the
/// consumer classes it by the engine's one rule ([`replay_error_class`]).
pub(crate) fn over_proof_error(what: &str) -> overlay_engine::engine::EngineError {
    overlay_engine::engine::EngineError::WalkCouldNotRun(overlay_engine::engine::WalkCouldNotRun {
        subject_txid: String::new(),
        at_txid: String::new(),
        subject_judged: false,
        limb: overlay_engine::engine::WalkLimb::OverProof,
        what: what.to_string(),
    })
}

/// The consumer's note of a message whose bytes the proof limb stopped ([`ReadStep::OverProof`]): its words and its
/// dead letter class, by the engine's one rule ([`replay_error_class`] over [`over_proof_error`]: `not_now`). The
/// ONE function the consumer's arm calls (the fold's M3: the class is run by the pins, never read off the source).
pub(crate) fn over_proof_failing(fault: &str) -> (String, crate::dead_letters::LetterClass) {
    let e = over_proof_error(fault);
    (format!("failed: {e}"), replay_error_class(&e))
}

/// The proof limb over a replay's bytes (lane INTAKE-BOUND), before the consumer's first parse of them: the stop's
/// words, or `None` when the limb holds them. The limb is the Worker's (`WORKER_WALK_BUDGET`), the one the route's
/// entry read before it enqueued them, so it stops only a message written under another budget or before it. Read
/// only for a message WITHOUT the gated mark ([`replay_reads_the_limb`]).
pub(crate) fn replay_proof_stop(bytes: &[u8]) -> Option<String> {
    crate::WORKER_WALK_BUDGET
        .proof_limb(bytes)
        .err()
        .map(|stop| stop.to_string())
}

pub(crate) fn decode_replay_beef(encoded: &str) -> Result<Vec<u8>, String> {
    decode_beef_b64(encoded, &beef_limits::QUEUE_BEEF_LIMITS)
}

/// A BEEF held in R2 in place of a message's inline body (bsv-low #585, door 3).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct BeefRef {
    /// The object's key ([`r2_key`]).
    #[serde(rename = "beefR2Key")]
    pub key: String,
    /// The sha256 of the BEEF bytes, hex: checked against the object read back.
    pub sha256: String,
    /// The BEEF's length.
    pub bytes: u64,
    /// The subject txid by the ONE rule (D5), as the producer derived it from the bytes: the LETTER's key in both
    /// consumers, so neither needs the object to name its row (a missing object's note lands on the letter's row,
    /// and the DLQ consumer parks without a read). `None`: the letter is keyed `unparsed:` and the sha256.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub txid: Option<String>,
}

/// PURE: the key of the object holding `sha256_hex`'s bytes for this topic set and wire mode.
#[must_use]
pub fn r2_key(sha256_hex: &str, topics: &[String], mode_wire: &str) -> String {
    let scope = format!("{}\n{mode_wire}", crate::dead_letters::topics_key(topics));
    let h = bsv_rs::primitives::hash::sha256(scope.as_bytes());
    format!("mutations/{sha256_hex}/{}", hex::encode(&h[..16]))
}

/// PURE: the object read back for `r` is the bytes the producer wrote: the length, the sha256, and the key naming
/// that same sha256 (a message whose key and hash disagree is refused, whatever the object holds).
pub fn check_blob(r: &BeefRef, bytes: &[u8]) -> Result<(), String> {
    if r.key.split('/').nth(1) != Some(r.sha256.as_str()) {
        return Err(format!(
            "the key {} does not name the message's sha256 {}",
            r.key, r.sha256
        ));
    }
    if bytes.len() as u64 != r.bytes {
        return Err(format!(
            "the object {} holds {} B, the message says {} B",
            r.key,
            bytes.len(),
            r.bytes
        ));
    }
    let got = hex::encode(bsv_rs::primitives::hash::sha256(bytes));
    if got != r.sha256 {
        return Err(format!(
            "the object {} hashes to {got}, the message says {}",
            r.key, r.sha256
        ));
    }
    Ok(())
}

/// The replay's bytes read from R2, validated under the consumer's own policy exactly as an inline body's are
/// after its base64 (`decode_replay_beef`): no cap of this path's own.
pub(crate) fn check_replay_blob(r: &BeefRef, bytes: &[u8]) -> Result<(), String> {
    check_blob(r, bytes)?;
    beef_limits::parse_beef(bytes, &beef_limits::QUEUE_BEEF_LIMITS).map_err(|e| e.to_string())?;
    Ok(())
}

/// A mutation message enqueued for reliable processing.
///
/// Sent by the /submit route after returning the Steak to the client.
/// Consumed by the queue handler to apply Phase 3 mutations.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct MutationMessage {
    /// Base64-encoded BEEF bytes. Empty (and absent on the wire) when [`Self::r2`] holds them.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub beef_b64: String,
    /// bsv-low #585 (door 3): the BEEF in R2, for a body whose inline message would pass the room. Absent on every
    /// message that fits (its bytes on the wire are what they were).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r2: Option<BeefRef>,
    /// Topic names this transaction targets.
    pub topics: Vec<String>,
    /// Submit mode the ORIGINAL submit ran under: "current-tx",
    /// "historical-tx", or "historical-tx-no-spv". The consumer maps it
    /// through [`replay_submit_mode`] — a replay never re-broadcasts.
    pub mode: String,
    /// Why this message exists (diagnostics): `"phase3-fault"` for an S2
    /// replay. Serde-defaulted so a message from a pre-S2 producer still
    /// parses.
    #[serde(default)]
    pub reason: String,
    /// bsv-low #576: set on a message the operator re-drove from the parked dead letters (its letter's key and the
    /// re-drive's number), so a re-death parks the SAME row. Absent on every S2 replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redrive: Option<crate::dead_letters::RedriveTag>,
    /// NL-6c: set on a DEFERRED EF JOB's message, the job's reference
    /// (`ef_deferred`); its bytes rest in D1 or R2 and the message carries
    /// none (`beef_b64` is empty). Absent on every replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ef_job: Option<String>,
    /// The E592 lens fold (bsv-low #592): set by the BROADCAST-GATED arm's producer alone (`/submit` under
    /// `ProceedWithNetworkGate`: `enqueue_replay(.., gated)` with `gated_subject.is_some()`): the network accepted these bytes before the
    /// message was sent. Its consumer replays under `WalkBreachPolicy::NetworkAccepted` ([`replay_breach_policy`]):
    /// a walk past the engine's budget goes on as `historical-tx-no-spv`. A message without it is NOT gated (its
    /// walk past the budget is "not now"), whatever its mode: an ungated `historical-tx` fault replays under the
    /// same mode. Absent on the wire when false, so every other message is byte for byte what it was.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub gated: bool,
}

/// The engine's breach policy for the replay of `msg` (the E592 lens fold, H1): `NetworkAccepted` only for a message
/// the gated arm's producer marked, `NotNow` for every other (never inferred from the mode).
#[must_use]
pub fn replay_breach_policy(msg: &MutationMessage) -> overlay_engine::engine::WalkBreachPolicy {
    if msg.gated {
        overlay_engine::engine::WalkBreachPolicy::NetworkAccepted
    } else {
        overlay_engine::engine::WalkBreachPolicy::NotNow
    }
}

/// Whether the consumer reads the proof limb over a message's bytes before its parse (the fold's M1, ruling 2): only
/// for a message WITHOUT the gated mark, by the ONE reading of the mark ([`replay_breach_policy`]). A marked message
/// carries bytes the network accepted, which the route's entry read under the limb before it broadcast them
/// (`gated_bytes_within_the_limb` holds that for what it enqueues): it goes through to the engine, which goes on
/// past the proof limb under `NetworkAccepted` and reports it.
#[must_use]
pub fn replay_reads_the_limb(msg: &MutationMessage) -> bool {
    replay_breach_policy(msg) == overlay_engine::engine::WalkBreachPolicy::NotNow
}

/// The gated arm's invariant, made true where it enqueues (the fold's M1): a message MARKED gated, its keyed object
/// and its deferred job are never bytes past the Worker's proof limb. Unreachable from the route (its entry stops
/// such a body first, and neither the completion of missing sources, which merges raw transactions alone, nor the
/// subject's bump strip adds a merkle path: the pin `ibf_w_m1_the_gated_arm_never_marks_bytes_past_the_limb`);
/// a refusal here is the enqueue's `Err` (S2's refused answer), never a mark.
pub(crate) fn gated_bytes_within_the_limb(beef: &[u8]) -> Result<(), String> {
    match replay_proof_stop(beef) {
        Some(what) => Err(format!(
            "the gated arm marks no bytes past the proof limb (not enqueued): {what}"
        )),
        None => Ok(()),
    }
}

/// The dead letter class of a replay the engine answered with an error (the E592 lens fold): a walk past the budget
/// is "not now" (the same bytes breach again until they arrive proven), parked under #576's `not_now` class (one per
/// txid, 200 a day), and so is a merkle path the chain tracker did not answer for (`overlay_engine::unlisted_form`:
/// nothing was judged); any other error is a `fault`.
#[must_use]
pub fn replay_error_class(
    e: &overlay_engine::engine::EngineError,
) -> crate::dead_letters::LetterClass {
    match e {
        overlay_engine::engine::EngineError::WalkCouldNotRun(_) => {
            crate::dead_letters::LetterClass::NotNow
        }
        e if overlay_engine::unlisted_form::is_unlisted_form_not_now(e) => {
            crate::dead_letters::LetterClass::NotNow
        }
        _ => crate::dead_letters::LetterClass::Fault,
    }
}

/// NL-6c: the message that hands a deferred EF job to the consumer: its
/// reference, never its bytes, so the queue's 128 KB message is no bound.
#[must_use]
pub fn ef_job_message(reference: &str) -> MutationMessage {
    MutationMessage {
        beef_b64: String::new(),
        r2: None,
        topics: Vec::new(),
        mode: String::new(),
        reason: EF_JOB_REASON.to_string(),
        redrive: None,
        ef_job: Some(reference.to_string()),
        gated: false,
    }
}

/// The reason stamped on a deferred EF job's message.
pub const EF_JOB_REASON: &str = "ef-deferred";

/// The reason stamped on an S2 replay message.
pub const REPLAY_REASON_PHASE3_FAULT: &str = "phase3-fault";

/// Wire name of an engine submit mode (the inverse of the consumer's map).
#[must_use]
pub fn mode_wire(mode: SubmitMode) -> &'static str {
    match mode {
        SubmitMode::CurrentTx => "current-tx",
        SubmitMode::HistoricalTx => "historical-tx",
        SubmitMode::HistoricalTxNoSpv => "historical-tx-no-spv",
    }
}

/// The engine mode a REPLAY runs under.
///
/// Phase 2 (the engine's ARC broadcast + SHIP propagation) already ran at
/// the route for the original submit; a replay needs Phase 1 (validation,
/// dedup) + Phase 3 (the writes) only. So `current-tx` becomes
/// `historical-tx` — SPV kept, broadcast skipped. The two historical modes
/// are already broadcast-free and pass through. An unrecognised string is
/// treated as `historical-tx` (never a broadcast on a replay — the
/// pre-S2 consumer defaulted to `current-tx`, which would have re-pushed
/// bytes to ARC on every redelivery).
#[must_use]
pub fn replay_submit_mode(mode_wire: &str) -> SubmitMode {
    match mode_wire {
        "historical-tx-no-spv" => SubmitMode::HistoricalTxNoSpv,
        _ => SubmitMode::HistoricalTx,
    }
}

/// PURE: the length of the base64 of `n` bytes (padded, as `STANDARD` writes it).
#[must_use]
pub fn b64_len(n: usize) -> usize {
    n.div_ceil(3).saturating_mul(4)
}

/// PURE: the JSON length of the inline message of a `beef_len`-byte BEEF in its WORST form: as produced, or as the
/// lever re-drives it (`dead_letters::redrive_message`: the reason `redrive`, the letter's key, a 64-hex txid, and
/// its number at its longest), whichever is longer. No base64 is built to measure it.
#[must_use]
pub fn inline_worst_len(
    beef_len: usize,
    topics: &[String],
    mode: SubmitMode,
    reason: &str,
) -> usize {
    let envelope = |reason: &str, redrive: Option<crate::dead_letters::RedriveTag>| {
        let m = MutationMessage {
            beef_b64: "=".to_string(),
            r2: None,
            topics: topics.to_vec(),
            mode: mode_wire(mode).to_string(),
            reason: reason.to_string(),
            redrive,
            ef_job: None,
            gated: false,
        };
        serde_json::to_string(&m).map_or(usize::MAX, |j| j.len() - 1)
    };
    let tag = crate::dead_letters::RedriveTag {
        txid: "0".repeat(64),
        topics: crate::dead_letters::topics_key(topics),
        n: u64::MAX,
    };
    envelope(reason, None)
        .max(envelope(crate::dead_letters::REASON_REDRIVE, Some(tag)))
        .saturating_add(b64_len(beef_len))
}

/// How a replay rides the queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Carriage {
    /// The message fits the room: the BEEF inline, as before #585.
    Inline(MutationMessage),
    /// The message would pass the room: the BEEF goes to R2 FIRST under the message's key ([`BeefRef`]).
    R2(MutationMessage),
}

impl Carriage {
    /// The message, however it rides.
    #[must_use]
    pub fn message(&self) -> &MutationMessage {
        match self {
            Self::Inline(m) | Self::R2(m) => m,
        }
    }
}

fn inline_message(
    beef: &[u8],
    topics: &[String],
    mode: SubmitMode,
    reason: &str,
) -> MutationMessage {
    use base64::{engine::general_purpose::STANDARD, Engine as B64Engine};
    MutationMessage {
        beef_b64: STANDARD.encode(beef),
        r2: None,
        topics: topics.to_vec(),
        mode: mode_wire(mode).to_string(),
        reason: reason.to_string(),
        redrive: None,
        ef_job: None,
        gated: false,
    }
}

/// PURE: the replay message for an admission whose Phase-3 writes did not all land, and how it rides (bsv-low
/// #585, door 3). Inline while its worst form fits `room` (no change below it); past it, by key. It refuses
/// NOTHING for its size (the d3 fold-2, E585-D3-M1: the base refused a body past the consumer's 90,000 bytes
/// here, so no object was ever written and a "not now" over a large BEEF answered 502 on every presentation,
/// #568): the consumer parses under `beef_limits::QUEUE_BEEF_LIMITS`, the engine's own, which is what `/submit`
/// admitted. The subject is read under that policy too; a body it does not name is keyed by its hash.
#[must_use]
pub fn plan_replay(
    beef: &[u8],
    topics: &[String],
    mode: SubmitMode,
    reason: &str,
    room: usize,
) -> Carriage {
    plan_replay_gated(beef, topics, mode, reason, room, false)
}

/// [`plan_replay`] for a message marked [`MutationMessage::gated`] when `gated` (the E592 lens fold). The room is
/// measured on the marked envelope; an unmarked message is planned byte for byte as before.
#[must_use]
pub fn plan_replay_gated(
    beef: &[u8],
    topics: &[String],
    mode: SubmitMode,
    reason: &str,
    room: usize,
    gated: bool,
) -> Carriage {
    let mark = |mut carriage: Carriage| {
        match &mut carriage {
            Carriage::Inline(m) | Carriage::R2(m) => m.gated = gated,
        }
        carriage
    };
    let gated_extra = if gated { ",\"gated\":true".len() } else { 0 };
    if inline_worst_len(beef.len(), topics, mode, reason).saturating_add(gated_extra) <= room {
        return mark(Carriage::Inline(inline_message(beef, topics, mode, reason)));
    }
    mark(plan_keyed(beef, topics, mode, reason))
}

fn plan_keyed(beef: &[u8], topics: &[String], mode: SubmitMode, reason: &str) -> Carriage {
    let sha256 = hex::encode(bsv_rs::primitives::hash::sha256(beef));
    let txid = beef_limits::parse_beef(beef, &beef_limits::QUEUE_BEEF_LIMITS)
        .ok()
        .and_then(|mut named| crate::ef::subject_txid_of(&mut named))
        .map(|t| t.to_ascii_lowercase());
    Carriage::R2(MutationMessage {
        beef_b64: String::new(),
        r2: Some(BeefRef {
            key: r2_key(&sha256, topics, mode_wire(mode)),
            sha256,
            bytes: beef.len() as u64,
            txid,
        }),
        topics: topics.to_vec(),
        mode: mode_wire(mode).to_string(),
        reason: reason.to_string(),
        redrive: None,
        ef_job: None,
        gated: false,
    })
}

/// The ack decision for a submit whose Phase 3 reported `durable` (S2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MutationAck {
    /// Every write landed — the ordinary 200.
    Durable,
    /// Some write faulted but the replay is QUEUED — 200, the queue is the
    /// guarantee (`X-Overlay-Mutation: queued`).
    Queued,
    /// Some write faulted AND the replay could not be queued — the route
    /// must refuse (502, retryable) rather than ack a write it does not
    /// hold; the client ladder re-presents.
    Refused(String),
}

/// ONE derivation of the S2 ack (the #347 lesson: a decision computed twice
/// drifts). `enqueue` is `None` when no enqueue was attempted (the caller
/// attempts one exactly when `!durable`).
#[must_use]
pub fn mutation_ack(durable: bool, enqueue: Option<Result<(), String>>) -> MutationAck {
    if durable {
        return MutationAck::Durable;
    }
    match enqueue {
        Some(Ok(())) => MutationAck::Queued,
        Some(Err(e)) => MutationAck::Refused(e),
        None => MutationAck::Refused("no replay was queued".to_string()),
    }
}

/// Why a replay's bytes could not be read from R2. Each is the replay's FAULT (class `fault`), never "not now".
/// NON-EXHAUSTIVE: a later release may add a fault; a `match` outside this crate carries a wildcard arm, and a fault
/// it does not know is the replay's fault ([`BlobFault::says`]), never bytes to replay.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlobFault {
    /// The bucket holds no object under the key.
    Missing(String),
    /// The binding, the read or the body faulted.
    Read(String),
    /// The object is not the bytes the message names ([`check_blob`]), or the replay's policy refuses them.
    Refused(String),
    /// The object's merkle paths carry more nodes than the proof limb (lane INTAKE-BOUND): not parsed.
    OverProof(String),
}

impl BlobFault {
    /// The fault text of the note and of the log line.
    #[must_use]
    pub fn says(&self) -> String {
        match self {
            Self::Missing(key) => {
                format!("the R2 object {key} is MISSING: the replay has no bytes")
            }
            Self::Read(e) => format!("the R2 read faulted ({e})"),
            Self::Refused(e) => format!("the R2 object was refused ({e})"),
            Self::OverProof(what) => format!("the R2 object was not read ({what})"),
        }
    }
}

/// The applied rows of one subject (the d3 fold's twin verdict). Bind: the txid. One read, by `idx_applied`.
pub const TWIN_APPLIED_SQL: &str = "SELECT topic FROM applied_transactions WHERE txid = ?1";

/// What the consumer does with a keyed message whose R2 object is MISSING (the d3 fold).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingVerdict {
    /// Every topic the message names holds an applied row of its subject: a twin's replay (or the subject's own
    /// earlier submit) landed these bytes. A DUPE: acked, no letter.
    Twin,
    /// The subject is under an OPEN eviction: acked, exactly as the replay with its bytes would be (that check
    /// reads the subject alone).
    Evicted,
    /// Not shown landed: the replay's FAULT (class `fault`), as every missing object was before the fold. The
    /// text is appended to [`BlobFault::says`].
    Fault(String),
}

/// PURE: the verdict over a MISSING object. `subject` is the message's ([`BeefRef::txid`]); `evicted` the
/// eviction ledger's answer for it; `applied` the topics holding an applied row of it ([`TWIN_APPLIED_SQL`]). A
/// read that faulted is never "landed": the message is handed back and asked again at its next delivery.
#[must_use]
pub fn missing_verdict(
    subject: Option<&str>,
    topics: &[String],
    evicted: &Result<bool, String>,
    applied: &Result<Vec<String>, String>,
) -> MissingVerdict {
    let Some(subject) = subject else {
        return MissingVerdict::Fault(
            "the message names no subject, so nothing shows its bytes landed".to_string(),
        );
    };
    match evicted {
        Ok(true) => return MissingVerdict::Evicted,
        Ok(false) => {}
        Err(e) => {
            return MissingVerdict::Fault(format!(
                "the eviction ledger could not be read for {subject} ({e})"
            ))
        }
    }
    let applied = match applied {
        Ok(a) => a,
        Err(e) => {
            return MissingVerdict::Fault(format!(
                "the applied rows of {subject} could not be read ({e})"
            ))
        }
    };
    let unlanded: Vec<&str> = topics
        .iter()
        .map(String::as_str)
        .filter(|t| !applied.iter().any(|a| a == t))
        .collect();
    if topics.is_empty() || !unlanded.is_empty() {
        return MissingVerdict::Fault(format!(
            "{subject} holds no applied row in [{}]: its bytes did not land",
            unlanded.join(",")
        ));
    }
    MissingVerdict::Twin
}

/// The consumer's judgement of a keyed message whose object is MISSING: two D1 reads at most (the eviction
/// ledger, then the subject's applied rows), then [`missing_verdict`].
pub async fn judge_missing(
    db: &worker::D1Database,
    topics: &[String],
    r: &BeefRef,
) -> MissingVerdict {
    #[derive(Deserialize)]
    struct Applied {
        topic: String,
    }
    let Some(subject) = r.txid.as_deref() else {
        return missing_verdict(None, topics, &Ok(false), &Ok(Vec::new()));
    };
    let evicted = crate::admit_fast::open_eviction(db, subject)
        .await
        .map(|e| e.is_some());
    let applied = if evicted == Ok(false) {
        crate::d1::Query::new(TWIN_APPLIED_SQL)
            .bind(subject.to_ascii_lowercase().as_str())
            .fetch_all::<Applied>(db)
            .await
            .map(|rows| rows.into_iter().map(|a| a.topic).collect())
            .map_err(|e| e.to_string())
    } else {
        Ok(Vec::new())
    };
    missing_verdict(Some(subject), topics, &evicted, &applied)
}

/// What the main consumer's read of a message's bytes needs of the platform (the d3 fold-2, E585-D3-L3): the
/// object, and the verdict over a MISSING one. The worker's ([`WorkerBytes`]) is R2 and D1; a native test gives
/// its own, so the consumer's use of the verdict ([`read_for_replay`]) runs in the lib's tests.
pub(crate) trait ReplayBytes {
    /// The object under `r`, checked; `limbed`: the proof limb read before its parse ([`replay_object`]).
    async fn read_beef(&self, r: &BeefRef, limbed: bool) -> Result<Vec<u8>, BlobFault>;
    async fn judge_missing(&self, topics: &[String], r: &BeefRef) -> MissingVerdict;
}

/// The worker's [`ReplayBytes`]: `BEEF_BLOBS` and `OVERLAY_DB` (absent: a MISSING object is a fault).
pub(crate) struct WorkerBytes<'a> {
    pub env: &'a worker::Env,
    pub db: Option<&'a worker::D1Database>,
}

impl ReplayBytes for WorkerBytes<'_> {
    async fn read_beef(&self, r: &BeefRef, limbed: bool) -> Result<Vec<u8>, BlobFault> {
        read_beef(self.env, r, limbed).await
    }

    async fn judge_missing(&self, topics: &[String], r: &BeefRef) -> MissingVerdict {
        match self.db {
            Some(db) => judge_missing(db, topics, r).await,
            None => MissingVerdict::Fault("OVERLAY_DB binding unavailable".to_string()),
        }
    }
}

/// What the main consumer does with a message before its replay.
/// NON-EXHAUSTIVE: a later release may add a step; a `match` outside this crate carries a wildcard arm, and a step
/// it does not know is never bytes to replay.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadStep {
    /// The bytes to replay (inline, or the R2 object read and checked).
    Bytes(Vec<u8>),
    /// The object is MISSING and the verdict ACKS it ([`MissingVerdict::Twin`] or [`MissingVerdict::Evicted`]):
    /// no replay, no note, nothing of the message's to delete.
    Acked(MissingVerdict),
    /// The bytes' merkle paths carry more nodes than the proof limb (lane INTAKE-BOUND): nothing of them was
    /// parsed. Noted as a `not_now` fault (the engine's own class for a walk that could not run) and handed back,
    /// so it parks under #576's bounds; never an admission.
    OverProof {
        /// The stop's words.
        fault: String,
    },
    /// The replay's fault: noted and handed back. `missing`: the object was MISSING and the verdict did not show it
    /// landed; that note KEEPS the letter's class (E585-D3-L4: a missing object never promotes a "not now" letter).
    Fault {
        /// The fault noted.
        fault: String,
        /// Whether the object was missing.
        missing: bool,
    },
}

/// The consumer's read of a message's bytes, and its use of the verdict over a MISSING object: a
/// [`MissingVerdict::Fault`] is the replay's fault and NEVER an ack (the lens's mutant C1 acked every missing
/// object). `queue_handler` runs exactly this.
pub(crate) async fn read_for_replay<P: ReplayBytes>(p: &P, body: &MutationMessage) -> ReadStep {
    let limbed = replay_reads_the_limb(body);
    let Some(r) = &body.r2 else {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        // The base64 first, then the proof limb (a message without the gated mark), then the parse (lane
        // INTAKE-BOUND; the fold's M1).
        if limbed {
            let decoded = STANDARD.decode(&body.beef_b64);
            if let Some(what) = decoded.as_deref().ok().and_then(replay_proof_stop) {
                return ReadStep::OverProof { fault: what };
            }
        }
        return match decode_replay_beef(&body.beef_b64) {
            Ok(b) => ReadStep::Bytes(b),
            Err(e) => ReadStep::Fault {
                fault: format!("invalid base64 BEEF ({e})"),
                missing: false,
            },
        };
    };
    match p.read_beef(r, limbed).await {
        Ok(b) => ReadStep::Bytes(b),
        Err(BlobFault::OverProof(what)) => ReadStep::OverProof { fault: what },
        Err(f @ BlobFault::Missing(_)) => match p.judge_missing(&body.topics, r).await {
            MissingVerdict::Fault(e) => ReadStep::Fault {
                fault: format!("{}; {e}", f.says()),
                missing: true,
            },
            acked => ReadStep::Acked(acked),
        },
        Err(f) => ReadStep::Fault {
            fault: f.says(),
            missing: false,
        },
    }
}

/// PURE (the d3 fold-2, E585-D3-L1; widened by the d3 fold-3, E585-D3-DELTA-L2): does the `Landed` ack of a keyed
/// message LEAVE its object? Yes when a topic it names FAILED (neither applied nor `deduped`: its manager erred, a
/// durable report with no fault and no applied row), whatever the other topics did. A twin of it in flight would
/// find the object MISSING and no applied row in the failed topic: a fault letter for good, where its replay with
/// the bytes acks (the failed topic failing again: durable, nothing written). Left, the twin reads them and acks as
/// the first did. An ack whose every topic is applied or deduped DELETES: a twin then finds the applied rows in
/// every topic and is a dupe without the bytes (`judge_missing`). The fold-2 rule also needed a topic APPLIED, so
/// an ack whose every topic failed deleted and its twin was a fault letter (DELTA-L2 (1)); "a failed-only ack must
/// delete, or no twin ever would" does not hold: a left object nothing names is the sweep's after 8 days, and a
/// deleting ack bought only a fault letter that holds a place until the operator's discard. The rule reads
/// `applied` and `deduped` alike (a topic in neither failed), so the two cannot be swapped wrongly.
#[must_use]
pub fn landed_ack_leaves_object(topics: &[String], applied: &[String], deduped: &[String]) -> bool {
    topics
        .iter()
        .any(|t| !applied.contains(t) && !deduped.contains(t))
}

/// What a `Landed` ack does with R2 (the d3 fold-3, E585-D3-DELTA-L1): `leaves` whether it leaves the message's
/// object ([`landed_ack_leaves_object`]), `delete` the objects it deletes at the end of the batch (the message's own
/// and `row_object`, the object of the parked letter row the ack resolved; both left when `leaves`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandedAck {
    /// Whether the ack leaves the message's object in R2.
    pub leaves: bool,
    /// The objects the ack deletes at the end of the batch.
    pub delete: Vec<String>,
}

/// PURE (the d3 fold-3, E585-D3-DELTA-L1): the ONE decision of a `Landed` ack over R2, which `queue_handler`
/// calls as is with the replay's own report (an inline message deletes only a resolved row's object, and leaves
/// nothing). The fold-2 rule was called inline in the handler with two slices of the report, and neither its call
/// nor its argument order was pinned (the delta lens's mutants G and G2, green at 647/0).
#[must_use]
pub fn landed_ack(
    m: &MutationMessage,
    report: &overlay_engine::engine::MutationReport,
    row_object: Option<String>,
) -> LandedAck {
    let leaves = m.r2.is_some()
        && landed_ack_leaves_object(&m.topics, &report.applied_topics, &report.deduped_topics);
    if leaves {
        return LandedAck {
            leaves,
            delete: Vec::new(),
        };
    }
    LandedAck {
        leaves,
        delete: row_object
            .into_iter()
            .chain(m.r2.as_ref().map(|r| r.key.clone()))
            .collect(),
    }
}

/// The consumer's read of a keyed message's bytes: the object, checked (`check_replay_blob`).
pub async fn read_beef(env: &worker::Env, r: &BeefRef, limbed: bool) -> Result<Vec<u8>, BlobFault> {
    let bucket = env
        .bucket(BEEF_BLOBS_BINDING)
        .map_err(|e| BlobFault::Read(format!("{BEEF_BLOBS_BINDING} binding unavailable: {e}")))?;
    let Some(object) = bucket
        .get(r.key.as_str())
        .execute()
        .await
        .map_err(|e| BlobFault::Read(e.to_string()))?
    else {
        return replay_object(r, None, limbed);
    };
    let body = object
        .body()
        .ok_or_else(|| BlobFault::Read(format!("the object {} has no body", r.key)))?;
    let bytes = body
        .bytes()
        .await
        .map_err(|e| BlobFault::Read(e.to_string()))?;
    replay_object(r, Some(bytes), limbed)
}

/// What the replay makes of the object a store gave for `r` (`None`: no object under the key): MISSING, the bytes
/// [`check_replay_blob`] refuses, or the bytes. ONE function, called by the worker's R2 read ([`read_beef`]) and by
/// the stored-rows reader's (`stored_rows`, the land lens E585-LAND-L3), so the reader can neither accept an object
/// the replay refuses nor refuse one it accepts.
pub(crate) fn replay_object(
    r: &BeefRef,
    got: Option<Vec<u8>>,
    limbed: bool,
) -> Result<Vec<u8>, BlobFault> {
    let bytes = got.ok_or_else(|| BlobFault::Missing(r.key.clone()))?;
    // The object's own check first (no parse), then the proof limb for a message without the gated mark, then the
    // parse (lane INTAKE-BOUND; the fold's M1).
    check_blob(r, &bytes).map_err(BlobFault::Refused)?;
    if limbed {
        if let Some(what) = replay_proof_stop(&bytes) {
            return Err(BlobFault::OverProof(what));
        }
    }
    check_replay_blob(r, &bytes).map_err(BlobFault::Refused)?;
    Ok(bytes)
}

/// The object's own write stamp (the d3 fold-2, E585-D3-L3 and N2 (b)): `customMetadata.touched`, the writer's
/// clock in ms, written by EVERY put. The orphan sweep reads the later of it and R2's `uploaded`, so whether the
/// platform renews `uploaded` when a key is written again no longer decides an orphan's age.
pub const TOUCHED_META: &str = "touched";

/// PURE: the custom metadata of a put at `now_ms`.
#[must_use]
pub fn touched_meta(now_ms: i64) -> std::collections::HashMap<String, String> {
    std::collections::HashMap::from([(TOUCHED_META.to_string(), now_ms.to_string())])
}

/// The producer's write, BEFORE the enqueue. R2 checks the sha256 it is given against what it stored.
async fn put_beef(env: &worker::Env, r: &BeefRef, beef: &[u8]) -> Result<(), String> {
    let bucket = env
        .bucket(BEEF_BLOBS_BINDING)
        .map_err(|e| format!("{BEEF_BLOBS_BINDING} binding unavailable: {e}"))?;
    let digest = bsv_rs::primitives::hash::sha256(beef).to_vec();
    let now_ms = worker::Date::now().as_millis() as i64;
    match bucket
        .put(r.key.as_str(), beef.to_vec())
        .sha256(digest)
        .custom_metadata(touched_meta(now_ms))
        .execute()
        .await
    {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(format!("the R2 write of {} answered no object", r.key)),
        Err(e) => Err(format!("the R2 write of {} failed: {e}", r.key)),
    }
}

/// THE DELETION RULE's one delete (see the module doc for when): each key once, fail-soft. A delete that faults
/// leaves an object nothing names (logged with its key, counted `beef_blobs_delete_faults_total`); the faults are
/// returned for a caller that answers them (the discard lever).
pub async fn delete_beefs(env: &worker::Env, keys: &[String], why: &str) -> Vec<(String, String)> {
    let mut keys: Vec<&String> = keys.iter().collect();
    keys.sort_unstable();
    keys.dedup();
    if keys.is_empty() {
        return Vec::new();
    }
    let db = env.d1("OVERLAY_DB").ok();
    let mut faults = Vec::new();
    let mut deleted = 0u64;
    match env.bucket(BEEF_BLOBS_BINDING) {
        Ok(bucket) => {
            for key in keys {
                match bucket.delete(key.as_str()).await {
                    Ok(()) => {
                        deleted += 1;
                        worker::console_log!("[beef-blobs] DELETED {key} ({why})");
                    }
                    Err(e) => faults.push((key.clone(), e.to_string())),
                }
            }
        }
        Err(e) => {
            let e = format!("{BEEF_BLOBS_BINDING} binding unavailable: {e}");
            faults.extend(keys.into_iter().map(|k| (k.clone(), e.clone())));
        }
    }
    for (key, e) in &faults {
        worker::console_log!("[beef-blobs] the delete of {key} ({why}) faulted ({e}): the object stays, nothing names it");
    }
    if let Some(db) = &db {
        if deleted > 0 {
            crate::ops::bump_counter(db, crate::ops::COUNTER_BEEF_BLOBS_DELETED, deleted).await;
        }
        if !faults.is_empty() {
            crate::ops::bump_counter(
                db,
                crate::ops::COUNTER_BEEF_BLOBS_DELETE_FAULTS,
                faults.len() as u64,
            )
            .await;
        }
    }
    faults
}

/// PURE: what [`enqueue_replay`] puts and sends (INTAKE-BOUND-FOLD-2, the delta review's L3: the gated invariant's
/// belt pinned by behaviour). A MARKED message is planned only for bytes the Worker's proof limb holds
/// ([`gated_bytes_within_the_limb`]): the gated arm never marks bytes past it (the route's entry stops such a body
/// before the arm runs, so this is a belt); an unmarked message is planned as before.
pub(crate) fn plan_enqueue(
    beef: &[u8],
    topics: &[String],
    mode: SubmitMode,
    room: usize,
    gated: bool,
) -> Result<Carriage, String> {
    if gated {
        gated_bytes_within_the_limb(beef)?;
    }
    Ok(plan_replay_gated(
        beef,
        topics,
        mode,
        REPLAY_REASON_PHASE3_FAULT,
        room,
        gated,
    ))
}

/// Enqueue the S2 replay for an undurable admission. `Err` names why the
/// bytes are NOT in the queue (a missing binding, an R2 write or a send that
/// faulted) so the route can refuse with the reason; never the body's size. A
/// body past the inline room is written to R2 BEFORE the send.
///
/// `gated` marks the message [`MutationMessage::gated`]: the broadcast-gated arm's producer alone sets it (the E592
/// lens fold), the network having accepted these bytes.
pub async fn enqueue_replay(
    env: &worker::Env,
    beef: &[u8],
    topics: &[String],
    mode: SubmitMode,
    gated: bool,
) -> Result<(), String> {
    let room = inline_room(
        env.var(QUEUE_MESSAGE_ROOM_VAR)
            .ok()
            .map(|v| v.to_string())
            .as_deref(),
    );
    let carriage = plan_enqueue(beef, topics, mode, room, gated)?;
    if let Carriage::R2(msg) = &carriage {
        if let Some(r) = &msg.r2 {
            put_beef(env, r, beef).await?;
            if let Ok(db) = env.d1("OVERLAY_DB") {
                crate::ops::bump_counter(&db, crate::ops::COUNTER_BEEF_BLOBS_WRITTEN, 1).await;
            }
        }
    }
    let queue = env
        .queue("MUTATION_QUEUE")
        .map_err(|e| format!("MUTATION_QUEUE binding unavailable: {e}"))?;
    queue
        .send(carriage.message().clone())
        .await
        .map_err(|e| format!("mutation queue send failed: {e}"))
}

/// bsv-low #1098 (FIX-D1-LAUNCH): is a replay's fault D1's overload? `D1 DB is overloaded` (any case) or `Too many
/// resources consumed`.
pub fn is_d1_overload(fault: &str) -> bool {
    let f = fault.to_ascii_lowercase();
    f.contains("overloaded") || f.contains("too many resources consumed")
}

/// The first delayed hand-back of an overloaded replay, in seconds.
pub const OVERLOAD_RETRY_BASE_S: u32 = 5;
/// The ceiling of the doubling delay, before the jitter.
pub const OVERLOAD_RETRY_CAP_S: u32 = 60;

/// PURE (bsv-low #1098): the delay of an overloaded replay's hand-back: 5 s on the first attempt, doubling to 60 s,
/// plus a jitter of 0 to 25 percent (`jitter` in `[0, 1)`, clamped), so the batch's replays spread out instead of
/// meeting the same overloaded window again. `attempts` is the platform's count (1 on the first delivery; 0 or
/// unknown reads as 1).
pub fn overload_retry_delay_s(attempts: u32, jitter: f64) -> u32 {
    let n = attempts.clamp(1, 16) - 1;
    let base = OVERLOAD_RETRY_BASE_S
        .saturating_mul(1u32 << n)
        .min(OVERLOAD_RETRY_CAP_S);
    let j = if jitter.is_finite() {
        jitter.clamp(0.0, 1.0)
    } else {
        0.0
    };
    base + (f64::from(base) * 0.25 * j).floor() as u32
}

/// Each message's `attempts` by its id, read off the platform's own objects (workers-rs's `Message` hides it).
pub fn attempts_by_id(
    batch: &worker::worker_sys::MessageBatch,
) -> std::collections::HashMap<String, u32> {
    use worker::wasm_bindgen::JsCast;
    let mut out = std::collections::HashMap::new();
    if let Ok(messages) = batch.messages() {
        for el in messages.iter() {
            let m: worker::worker_sys::Message = el.unchecked_into();
            let attempts = worker::js_sys::Reflect::get(&m, &"attempts".into())
                .ok()
                .and_then(|v| v.as_f64())
                .map(|a| a.max(0.0) as u32);
            if let (Some(a), Ok(id)) = (attempts, m.id()) {
                out.insert(String::from(id), a);
            }
        }
    }
    out
}

/// bsv-low #1098: hand an OVERLOADED replay back with [`overload_retry_delay_s`]'s delay and answer `true`; any
/// other fault answers `false` and the caller keeps its immediate `retry()`. The counters, the dead-letter notes and
/// the DLQ are the caller's, unchanged.
pub fn retry_if_overloaded(
    msg: &impl worker::MessageExt,
    attempts: &std::collections::HashMap<String, u32>,
    fault: &str,
) -> bool {
    if !is_d1_overload(fault) {
        return false;
    }
    let n = attempts.get(&msg.id()).copied().unwrap_or(1);
    let d = overload_retry_delay_s(n, worker::js_sys::Math::random());
    worker::console_log!("Queue: attempt {n} - retrying in {d} s (D1 overloaded)");
    msg.retry_with_options(
        &worker::QueueRetryOptionsBuilder::new()
            .with_delay_seconds(d)
            .build(),
    );
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// bsv-low #1098 (FIX-D1-LAUNCH): an overloaded replay waits 5 s doubling to 60 s, plus 0 to 25 percent.
    #[test]
    fn fix_d1_launch_the_overload_delay_doubles_to_a_minute_with_jitter() {
        let ladder: Vec<u32> = (1..=6).map(|a| overload_retry_delay_s(a, 0.0)).collect();
        assert_eq!(ladder, [5, 10, 20, 40, 60, 60]);
        assert_eq!(
            overload_retry_delay_s(0, 0.0),
            5,
            "an unknown count reads as the first"
        );
        assert_eq!(overload_retry_delay_s(1, 0.999_999), 6);
        assert_eq!(overload_retry_delay_s(6, 0.999_999), 74);
        assert_eq!(overload_retry_delay_s(6, 1.0), 75, "at most 25 percent");
        assert_eq!(overload_retry_delay_s(6, 7.0), 75, "clamped");
        assert_eq!(overload_retry_delay_s(6, -1.0), 60);
        assert_eq!(overload_retry_delay_s(u32::MAX, f64::NAN), 60);
        assert!(is_d1_overload(
            "D1_ERROR: D1 DB is overloaded. Requests queued for too long."
        ));
        assert!(is_d1_overload("D1_ERROR: Too many resources consumed"));
        assert!(!is_d1_overload("predecessor_not_landed"));
        assert!(!is_d1_overload("no such table: outputs"));
    }

    /// bsv-low #1098: the replay's fault arms (the R2 read, both ledger reads, not durable, an error) hand an
    /// overload back with the delay; the bad body and the underivable subject keep their immediate retry.
    #[test]
    fn fix_d1_launch_the_fault_arms_delay_an_overload() {
        let lib = include_str!("lib.rs");
        let start = lib.find("async fn queue_handler(").unwrap();
        let h = &lib[start..start + lib[start..].find("\n}\n").unwrap()];
        assert_eq!(
            h.matches("crate::queue::retry_if_overloaded(&msg, attempts,")
                .count(),
            5
        );
        let undecodable = h.find("failed to deserialize message").unwrap();
        let first_retry = undecodable + h[undecodable..].find("msg.retry();").unwrap();
        assert!(!h[undecodable..first_retry].contains("retry_if_overloaded"));
        let subject = h.find("the replay's subject could not be derived").unwrap();
        let next_retry = subject + h[subject..].find("msg.retry();").unwrap();
        assert!(!h[subject..next_retry].contains("retry_if_overloaded"));
    }

    #[test]
    fn replay_never_runs_under_current_tx() {
        // A replay must not re-run Phase 2 (ARC + SHIP): current-tx maps to
        // historical-tx (SPV kept, broadcast skipped); the historical modes
        // pass through; junk defaults to the broadcast-free mode.
        assert_eq!(replay_submit_mode("current-tx"), SubmitMode::HistoricalTx);
        assert_eq!(
            replay_submit_mode("historical-tx"),
            SubmitMode::HistoricalTx
        );
        assert_eq!(
            replay_submit_mode("historical-tx-no-spv"),
            SubmitMode::HistoricalTxNoSpv
        );
        assert_eq!(replay_submit_mode("garbage"), SubmitMode::HistoricalTx);
    }

    #[test]
    fn mode_wire_round_trips_through_the_replay_map() {
        for m in [SubmitMode::HistoricalTx, SubmitMode::HistoricalTxNoSpv] {
            assert_eq!(replay_submit_mode(mode_wire(m)), m);
        }
        // The one deliberate non-identity.
        assert_eq!(
            replay_submit_mode(mode_wire(SubmitMode::CurrentTx)),
            SubmitMode::HistoricalTx
        );
    }

    fn pattern(n: usize) -> Vec<u8> {
        (0..n)
            .map(|i| (i.wrapping_mul(31).wrapping_add(7) & 0xff) as u8)
            .collect()
    }

    /// bsv-low #585 (door 3): a body under the room is INLINE and its message is byte for byte what the producer
    /// wrote before the door: the hand-written JSON of the old shape, and the frozen sha256 of the 90,000-byte case
    /// (the old cap's own maximum; computed outside this crate over that JSON).
    #[test]
    fn e585_d3_a_body_under_the_room_is_inline_and_byte_identical() {
        use base64::{engine::general_purpose::STANDARD, Engine as B64Engine};
        let topics = vec!["tm_pot".to_string(), "tm_lowfund".to_string()];
        for n in [10usize, 1_000, 90_000] {
            let beef = pattern(n);
            let plan = plan_replay(
                &beef,
                &topics,
                SubmitMode::HistoricalTxNoSpv,
                REPLAY_REASON_PHASE3_FAULT,
                QUEUE_MESSAGE_ROOM,
            );
            let Carriage::Inline(msg) = &plan else {
                panic!("{n} B rides inline, got {plan:?}")
            };
            assert_eq!(STANDARD.decode(&msg.beef_b64).unwrap(), beef);
            let json = serde_json::to_string(msg).unwrap();
            assert_eq!(
                json,
                format!(
                    r#"{{"beef_b64":"{}","topics":["tm_pot","tm_lowfund"],"mode":"historical-tx-no-spv","reason":"phase3-fault"}}"#,
                    STANDARD.encode(&beef)
                ),
                "no field of the door's shows on an inline message"
            );
            if n == 90_000 {
                assert_eq!(json.len(), 120_102);
                assert_eq!(
                    hex::encode(bsv_rs::primitives::hash::sha256(json.as_bytes())),
                    "1def8c284a4ff776041edbb3a5e5f274efaec79e713ba05a1a2c19d1c1463c24"
                );
            }
        }
        // everything the old 90,000-byte cap let through is inline
        assert!(matches!(
            plan_replay(
                &pattern(90_000),
                &topics,
                SubmitMode::HistoricalTx,
                "x",
                QUEUE_MESSAGE_ROOM,
            ),
            Carriage::Inline(_)
        ));
    }

    /// Door 3: the room is measured on the real envelope in its WORST form (the lever's re-driven message), with no
    /// base64 built; the first body past it rides by key; LOW's 13 topics at the old cap still fit.
    #[test]
    fn e585_d3_the_room_is_the_real_envelope() {
        let topics = vec!["tm_pot".to_string(), "tm_lowfund".to_string()];
        let mode = SubmitMode::HistoricalTx;
        for n in [1usize, 2, 3, 4, 1000, 90_000] {
            let produced = inline_message(&pattern(n), &topics, mode, REPLAY_REASON_PHASE3_FAULT);
            let row = crate::dead_letters::ParkedRow {
                txid: "f".repeat(64),
                topics: crate::dead_letters::topics_key(&topics),
                fault: None,
                redrives: 0.0,
                redriven_at: None,
            };
            let redriven = crate::dead_letters::redrive_message(
                &row,
                &serde_json::to_string(&produced).unwrap(),
                u64::MAX,
            )
            .unwrap();
            let real = serde_json::to_string(&produced)
                .unwrap()
                .len()
                .max(serde_json::to_string(&redriven).unwrap().len());
            assert_eq!(
                inline_worst_len(n, &topics, mode, REPLAY_REASON_PHASE3_FAULT),
                real,
                "{n} B"
            );
        }
        // the boundary, to the byte
        let fits = |n: usize| {
            inline_worst_len(n, &topics, mode, REPLAY_REASON_PHASE3_FAULT) <= QUEUE_MESSAGE_ROOM
        };
        let last = (0..200_000usize).rev().find(|n| fits(*n)).unwrap();
        assert!(
            last > 90_000 && last < 96_000,
            "the room in raw bytes at two topics: {last}"
        );
        assert!(matches!(
            plan_replay(
                &pattern(last),
                &topics,
                mode,
                REPLAY_REASON_PHASE3_FAULT,
                QUEUE_MESSAGE_ROOM,
            ),
            Carriage::Inline(_)
        ));
        assert!(matches!(
            plan_replay(
                &pattern(last + 1),
                &topics,
                mode,
                REPLAY_REASON_PHASE3_FAULT,
                QUEUE_MESSAGE_ROOM,
            ),
            Carriage::R2(_)
        ));
        let low: Vec<String> = (0..13).map(|i| format!("tm_low_topic_{i:02}")).collect();
        assert!(
            inline_worst_len(
                90_000,
                &low,
                SubmitMode::HistoricalTxNoSpv,
                REPLAY_REASON_PHASE3_FAULT
            ) <= QUEUE_MESSAGE_ROOM,
            "13 topics at the old cap are inline"
        );
        // the var only lowers the room
        assert_eq!(inline_room(None), QUEUE_MESSAGE_ROOM);
        assert_eq!(inline_room(Some("")), QUEUE_MESSAGE_ROOM);
        assert_eq!(inline_room(Some("lots")), QUEUE_MESSAGE_ROOM);
        assert_eq!(inline_room(Some(" 4096 ")), 4096);
        assert_eq!(inline_room(Some("1")), QUEUE_MESSAGE_ROOM_MIN);
        assert_eq!(inline_room(Some("999999999")), QUEUE_MESSAGE_ROOM);
    }

    /// Door 3: a 500 KB body is carried BY KEY (the base refused it: `replay_message` answered `None` past 90,000
    /// bytes and the route 502). The message is small and holds no body; the object read back is checked by length
    /// and sha256 and is the bytes, to the byte; anything else is refused.
    #[test]
    fn e585_d3_a_500kb_body_rides_by_key_and_reads_back_byte_for_byte() {
        let topics = vec!["tm_pot".to_string()];
        let beef = pattern(500_000);
        let plan = plan_replay(
            &beef,
            &topics,
            SubmitMode::CurrentTx,
            REPLAY_REASON_PHASE3_FAULT,
            QUEUE_MESSAGE_ROOM,
        );
        let Carriage::R2(msg) = &plan else {
            panic!("500 KB rides by key, got inline")
        };
        let r = msg.r2.as_ref().unwrap();
        assert!(msg.beef_b64.is_empty());
        assert_eq!(r.bytes, 500_000);
        assert_eq!(
            r.sha256,
            hex::encode(bsv_rs::primitives::hash::sha256(&beef))
        );
        assert_eq!(r.key, r2_key(&r.sha256, &topics, "current-tx"));
        assert_eq!(
            r.txid, None,
            "bytes that are no BEEF name no subject (the letter is keyed by their hash)"
        );
        let json = serde_json::to_string(msg).unwrap();
        assert!(json.len() < 400, "{json}");
        assert!(!json.contains("beef_b64"));
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["r2"]["beefR2Key"], r.key.as_str());
        assert_eq!(v["r2"]["sha256"], r.sha256.as_str());
        assert_eq!(v["r2"]["bytes"], 500_000);
        assert_eq!(
            serde_json::from_str::<MutationMessage>(&json).unwrap(),
            *msg
        );
        // the bucket, as the producer writes it and the consumer reads it
        let mut bucket = std::collections::HashMap::new();
        bucket.insert(r.key.clone(), beef.clone());
        let read = bucket.get(&r.key).unwrap();
        check_blob(r, read).unwrap();
        assert_eq!(read, &beef);
        let mut flipped = beef.clone();
        flipped[250_000] ^= 1;
        assert!(check_blob(r, &flipped).unwrap_err().contains("hashes to"));
        assert!(check_blob(r, &beef[..499_999])
            .unwrap_err()
            .contains("holds 499999 B"));
        let other = BeefRef {
            key: r2_key(&"0".repeat(64), &topics, "current-tx"),
            ..r.clone()
        };
        assert!(check_blob(&other, &beef)
            .unwrap_err()
            .contains("does not name"));
    }

    /// Door 3: one object per (bytes, topics, mode): the topic ORDER does not matter, another topic set or mode is
    /// another object (an ack of one never deletes another's), and the key names the bytes' sha256.
    #[test]
    fn e585_d3_the_key_is_per_bytes_topics_and_mode() {
        let sha = "ab".repeat(32);
        let t = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let k = r2_key(&sha, &t(&["tm_a", "tm_b"]), "historical-tx");
        assert_eq!(
            k,
            r2_key(&sha, &t(&["tm_b", "tm_a", "tm_a"]), "historical-tx")
        );
        assert_ne!(k, r2_key(&sha, &t(&["tm_a"]), "historical-tx"));
        assert_ne!(k, r2_key(&sha, &t(&["tm_a", "tm_b"]), "current-tx"));
        assert_ne!(
            k,
            r2_key(&"cd".repeat(32), &t(&["tm_a", "tm_b"]), "historical-tx")
        );
        let parts: Vec<&str> = k.split('/').collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(
            (parts[0], parts[1], parts[2].len()),
            ("mutations", sha.as_str(), 32)
        );
    }

    /// Door 3: what each read fault says (the note's text), and the source shape of the rule: the write before the
    /// send, a missing object noted as a FAULT, the acked objects deleted after the batch's loop.
    #[test]
    fn e585_d3_the_write_precedes_the_send_and_the_ack_deletes() {
        assert!(BlobFault::Missing("k".into()).says().contains("MISSING"));
        assert!(BlobFault::Read("x".into()).says().contains("read faulted"));
        assert!(BlobFault::Refused("x".into()).says().contains("refused"));
        let code = |s: &str| {
            s.lines()
                .map(|l| l.split("//").next().unwrap_or(""))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let src = code(include_str!("queue.rs"));
        let start = src.find("pub async fn enqueue_replay(").unwrap();
        let f = &src[start..start + src[start..].find("\n}\n").unwrap()];
        let (put, send) = (
            f.find("put_beef(env, r, beef).await?").unwrap(),
            f.find(".send(").unwrap(),
        );
        assert!(
            put < send,
            "the R2 write, propagated by `?` (the route's 502), comes before the enqueue"
        );
        assert!(
            !f.contains("delete_beefs"),
            "a failed send deletes nothing: a twin's message may name the object"
        );
        let lib = code(include_str!("lib.rs"));
        let start = lib.find("async fn queue_handler(").unwrap();
        let h = &lib[start..start + lib[start..].find("\n}\n").unwrap()];
        assert!(h.contains("crate::queue::read_for_replay(&ports, body).await"));
        assert_eq!(
            h.matches("acked_objects.extend(body.r2.as_ref().map(|r| r.key.clone()));")
                .count()
                + 3,
            h.matches("msg.ack();").count(),
            "every ack deletes its object, but the one of a message whose object was MISSING (the d3 fold), a \
             deferred EF job's (NL-6c: its message names a job, never an object), and the Landed one, which deletes \
             what `landed_ack` says (a failed topic leaves it for a twin; the d3 fold-2, L1, and fold-3, DELTA-L1)"
        );
        assert_eq!(h.matches("acked_objects.extend(ack.delete);").count(), 1);
        let (last_ack, delete) = (
            h.rfind("msg.ack();").unwrap(),
            h.find("crate::queue::delete_beefs(&env, &acked_objects")
                .unwrap(),
        );
        assert!(last_ack < delete, "after the loop");
        assert!(
            h.matches("msg.retry();").count() >= 6 && !h[..last_ack].contains("delete_beefs"),
            "a replay handed back deletes nothing"
        );
    }

    /// Door 3: all three deployable overlay configs bind the bucket, each its own.
    #[test]
    fn e585_d3_every_config_binds_the_bucket() {
        let low = include_str!("../wrangler.low.toml");
        let generic = include_str!("../wrangler.toml");
        for (cfg, header, bucket) in [
            (generic, "[[r2_buckets]]", "overlay-beefs"),
            (low, "[[r2_buckets]]", "low-overlay-beefs"),
            (low, "[[env.beta.r2_buckets]]", "low-overlay-beefs-beta"),
        ] {
            let want = format!(
                "{header}\nbinding = \"{BEEF_BLOBS_BINDING}\"\nbucket_name = \"{bucket}\"\n"
            );
            assert_eq!(cfg.matches(&want).count(), 1, "{header} -> {bucket}");
        }
        assert_eq!(low.matches("r2_buckets]]").count(), 2);
        assert_eq!(generic.matches("r2_buckets]]").count(), 1);
    }

    #[test]
    fn mutation_ack_is_durable_queued_or_refused_never_a_silent_ok() {
        assert_eq!(mutation_ack(true, None), MutationAck::Durable);
        // Durable wins even if a caller (wrongly) attempted an enqueue.
        assert_eq!(
            mutation_ack(true, Some(Err("x".into()))),
            MutationAck::Durable
        );
        assert_eq!(mutation_ack(false, Some(Ok(()))), MutationAck::Queued);
        assert_eq!(
            mutation_ack(false, Some(Err("queue send failed".into()))),
            MutationAck::Refused("queue send failed".into())
        );
        assert!(matches!(mutation_ack(false, None), MutationAck::Refused(_)));
    }

    #[test]
    fn pre_s2_message_without_reason_still_parses() {
        let v: MutationMessage = serde_json::from_str(
            r#"{"beef_b64":"AA==","topics":["tm_pot"],"mode":"historical-tx-no-spv"}"#,
        )
        .unwrap();
        assert_eq!(v.reason, "");
        assert_eq!(
            v.redrive, None,
            "bsv-low #576: a message from before the lever parses too"
        );
        assert_eq!(v.r2, None, "bsv-low #585: and one from before door 3");
        assert_eq!(v.topics, vec!["tm_pot".to_string()]);
    }
}
