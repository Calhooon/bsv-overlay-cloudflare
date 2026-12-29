//! The script door's walk over the STREAM (bsv-low #585, door 1).
//!
//! [`crate::engine::Engine::verify_scripts_only`] is the reference's
//! `tx.verify('scripts only')` run before a broadcast: every unproven
//! transaction the subject reaches has its inputs executed, a proven one is
//! trusted as it stands. Until #585 it parsed the whole BEEF into a `Beef`
//! and stopped at four bounds on the BODY (unproven transactions, inputs per
//! transaction, bytes per transaction, and the parse's own size and counts).
//! A valid BEEF is never refused, or left unjudged, for its size or its
//! counts: those bounds are gone.
//!
//! The walk is three reads of the bytes the caller already holds:
//!
//! 0. THE SIZING ([`crate::stream_sizing`], the doors lens E585-D12-L3). The
//!    frame's lengths and counts, read with no allocation and no hash, give
//!    what the two reads below will hold ([`DOOR_CHARGES`]). Past the
//!    budget's memory limb the stream is not opened: the walk is not made.
//! 1. THE INDEX. bsv-rs 0.4.0's `BeefStream` cuts the body into its elements
//!    one at a time. Of each raw transaction the door keeps its txid, the
//!    offset of its bytes and their length; of each BUMP, the txids its level
//!    0 carries. Nothing else of an element outlives its step.
//! 2. THE WALK, from the subject, the order of the walk before #585 (a stack:
//!    an input's source is walked after the transaction that spends it). A
//!    transaction is read where the index says it lies, in the caller's
//!    bytes: no transaction is copied out of the body, and a source's output
//!    is read in place by the offset of that output.
//!
//! The door does not use `BeefIndex`: it serves no lookup and no offset, and
//! its fold refuses a body the door has always walked (an input that names no
//! EARLIER element, a transaction no later one spends). The door asks less:
//! which bytes are a transaction, and which txids a BUMP carries.
//!
//! THREE LIMBS ([`crate::engine::DoorBudget`]) over the scripts, each a budget
//! whose breach is never a refusal and never a pass: past any of them the
//! gated door answers "not yet" and the request forwards nothing (lane
//! DOOR-ITEM-LIMB-FOLD). They count what the door walks.
//!
//! THE WORK: the estimate of what the interpreter will hash, push and verify,
//! charged per input before anything runs. A signature check is charged its
//! transaction's bytes or the budget's floor, whichever is more (the doors
//! lens E585-D12-M1: the digest follows the transaction, the EC verification
//! does not, and the counts #585 removed were what bounded the verifications
//! of small transactions). Every other cost of the walk is linear in the
//! body: each element is cut once, each judged transaction is laid out once,
//! each source's outputs are located once, and an input that checks no
//! signature is run with no copy of its transaction (the interpreter reads
//! the other inputs and the outputs only to build a signature's digest; the
//! copy of them per input was what the inputs bound held down, and an input
//! that DOES check a signature is charged at least its transaction's bytes
//! per check, which covers the copy).
//!
//! THE MEMORY: what the door holds beside the body follows the body's element
//! COUNT and a BUMP's LEAVES, not its bytes (an index entry per transaction,
//! a `Leaf` and four table entries per leaf while the stream computes a
//! root). It is estimated by the sizing read and never spent past the limb.
//! And per input, what the SCRIPTS cost once parsed (the delta lens
//! E585-D12-DELTA-M1): bsv-rs cuts a script into one 32 byte record per
//! chunk, several times over, and the interpreter can push up to three
//! stack entries per opcode, so a script of one-byte opcodes is about 32 to
//! 230 bytes of heap a byte. That is charged from the script's chunk count
//! ([`script_parse_charge`]), beside the frame's estimate, BEFORE the input's
//! scripts are parsed.
//!
//! THE ITEM WORK ([`crate::item_census`]): what the opcodes that touch an
//! item's bytes whole, or shift the stack, can cost. Summed over every input
//! the walk can reach before anything runs, up to the first limb passed
//! ([`reachable_estimate`]).

use std::collections::{hash_map::Entry, HashMap, HashSet};
use std::ops::Range;

use bsv_rs::primitives::bsv::sighash::{TxInput, TxOutput};
use bsv_rs::script::{LockingScript, Script, Spend, SpendParams, UnlockingScript};
use bsv_rs::transaction::beef_stream::{display_hex, BeefStream, Element, Hash32};

use crate::engine::{script_census, DoorBudget, DoorEstimate, DoorLimb, EngineError, WalkStats};
use crate::item_census::{digest_charge, item_charge, ItemCensus, WorkCounts};
use crate::stream_sizing::{self, Admission, StreamCharges, StreamEstimate};

/// What the door holds per thing of a BEEF, for the sizing read: the stream's
/// own element ([`StreamCharges::STREAM`]) and the door's.
///
/// KEPT, per raw transaction: its entry in the index (a bucket of 49 bytes in
/// a table that doubles: three tables' worth at the fullest load, 168), and,
/// charged to every transaction though only a walked one pays them, its mark
/// in the walk's `seen` (114) and its entry in the walk's `sources` (168):
/// 450. Per input: the walk's queue (32 bytes, a growing buffer: 96). Per
/// output: a source's output offsets (a word, a growing buffer: 24). Per txid
/// a BUMP proves: its bucket in the proven set (33 bytes, as the index: 114),
/// and a second such bucket in the set of txids proven below the Genesis
/// height when its BUMP is below it (114).
///
/// IN HAND, a raw transaction: the heavier of the stream's element (3 bytes a
/// byte, 192 an input, 96 an output) and the walk's own view of it, which is
/// the layout (an input's place 56 bytes and an output's 24, growing buffers:
/// 168 and 72) beside the digest view of an input that checks a signature
/// (the scripts copied once for the view and twice for the interpreter, and a
/// record of 64 bytes an input and 32 an output three times: 3 bytes a byte,
/// 192 an input, 96 an output), and one more copy for the interpreter's own
/// serialization of the outputs: 4 bytes a byte, 360 an input, 168 an output.
/// A BUMP leaf is the stream's. What an input's scripts hold once PARSED is
/// not a frame charge: it is charged per input ([`script_parse_charge`]).
pub(crate) const DOOR_CHARGES: StreamCharges = StreamCharges {
    kept_tx: 450,
    kept_input: 96,
    kept_output: 24,
    kept_proven: 114,
    kept_pre_genesis_proven: 114,
    tx_byte: 4,
    tx_input: 360,
    tx_output: 168,
    bump_leaf: StreamCharges::STREAM.bump_leaf,
};

/// What one input's two scripts hold once parsed and run, per CHUNK of each
/// (the delta lens E585-D12-DELTA-M1). bsv-rs 0.4.0 cuts a script into one
/// `ScriptChunk` of 32 bytes per chunk (natively; 16 on wasm32): the census
/// parses and clones both scripts, `Spend::new` parses and clones them again
/// and holds them, a reached signature check clones the script and its chunks
/// once more for the subscript, and the interpreter pushes up to three stack
/// entries of 24 bytes per opcode (`OP_3DUP`), which its memory limit does
/// not count when they are empty. Measured (`tests/script_door_parse.rs`,
/// the peak of the live heap of a walk over one input whose lock is 262,145
/// chunks, one past a power of two so every growing buffer is at its
/// slackest; bytes a chunk, the frame's own 4 a byte included): `OP_NOP`
/// 98.0, `OP_0` 169.0, `OP_NOP`s then a reached `OP_CHECKSIG` 162.0,
/// `OP_3DUP` 241.0, and 258.0 with a reached `OP_CHECKSIG` after them. The
/// WORST known is an error path (the doors delta-2 lens E585-D12-DELTA2-L1):
/// bsv-rs's `Spend::error` clones the stack into the error, so `OP_3DUP`s
/// over empty entries to a stack just past a power of two (1,048,581
/// entries) and then a refused `OP_VERIFY` is 297.0 a byte. Pushes cost less
/// a byte (`0x01 xx OP_DROP` 66.7, `0x01 xx` unlocking 62.5). The charge is
/// 512 a chunk (520 with the byte's 8, 524 with the frame's 4): 1.76 times
/// the worst known natively, and about 3.5 times on wasm32 by arithmetic (a
/// chunk 16 bytes and a `Vec` 12 there, about 150 a byte; not run). The
/// interpreter's own 128 KB limit covers the element BYTES; this charge
/// covers what it does not count: the records and their clones, the
/// subscript, the stack ENTRIES (24 bytes natively, at most three net per
/// opcode, in a buffer that doubles) and the error's clone of them.
pub(crate) const SCRIPT_CHARGE_PER_CHUNK: u64 = 512;

/// What one input's two scripts hold once parsed and run, per BYTE of each,
/// past the frame's own charge of the transaction in hand (the delta lens
/// E585-D12-DELTA-M1): a pushed byte's copies in the chunk records, their
/// clone and the subscript's. Measured: ten 100,000 byte pushes dropped, then
/// a reached `OP_CHECKSIG`, 6.7 bytes a byte of peak, the frame's 4 included
/// (2.7 past it). Charged 8. The frame (`DOOR_CHARGES.tx_byte`) already
/// counts the transaction in hand, the interpreter's raw copies of the
/// unlocking script among them; this counts what the PARSE adds.
pub(crate) const SCRIPT_CHARGE_PER_BYTE: u64 = 8;

/// The chunks bsv-rs 0.4.0's `Script::parse_chunks` cuts `script` into,
/// counted with no allocation: a push (`0x01..=0x4b`, `OP_PUSHDATA1/2/4`) is
/// one chunk with its data, cut short at the script's end as the SDK cuts it;
/// an `OP_RETURN` outside a conditional is one chunk with everything after it;
/// any other byte is one chunk. Pinned against the SDK's own parse
/// (`e585f2_m1_the_chunk_count_is_the_sdks`): re-proven at every bsv-rs bump.
pub(crate) fn chunk_count(script: &[u8]) -> u64 {
    Chunks::new(script).count() as u64
}

/// The chunks [`chunk_count`] counts, one at a time: each chunk's opcode and
/// the bytes it pushes (0 for one that pushes no data of its own).
pub(crate) struct Chunks<'a> {
    script: &'a [u8],
    at: usize,
    depth: usize,
}

impl<'a> Chunks<'a> {
    pub(crate) fn new(script: &'a [u8]) -> Self {
        Self {
            script,
            at: 0,
            depth: 0,
        }
    }
}

impl Iterator for Chunks<'_> {
    type Item = (u8, usize);

    fn next(&mut self) -> Option<Self::Item> {
        use bsv_rs::script::op::{
            OP_ENDIF, OP_IF, OP_NOTIF, OP_PUSHDATA1, OP_PUSHDATA2, OP_PUSHDATA4, OP_RETURN,
            OP_VERIF, OP_VERNOTIF,
        };
        let len = self.script.len();
        let op = *self.script.get(self.at)?;
        self.at += 1;
        if op == OP_RETURN && self.depth == 0 {
            self.at = len;
            return Some((op, 0));
        }
        if matches!(op, OP_IF | OP_NOTIF | OP_VERIF | OP_VERNOTIF) {
            self.depth += 1;
        } else if op == OP_ENDIF {
            self.depth = self.depth.saturating_sub(1);
        }
        let header = match op {
            OP_PUSHDATA1 => 1,
            OP_PUSHDATA2 => 2,
            OP_PUSHDATA4 => 4,
            _ => 0,
        };
        let pushed = if op > 0 && op < OP_PUSHDATA1 {
            usize::from(op)
        } else {
            (0..header).fold(0usize, |acc, i| {
                acc | usize::from(self.script.get(self.at + i).copied().unwrap_or(0)) << (8 * i)
            })
        };
        let start = (self.at + header).min(len);
        self.at = start.saturating_add(pushed).min(len);
        Some((op, self.at - start))
    }
}

/// bsv-rs's own words for an unlocking script that is not push-only
/// (`Spend::validate`).
pub(crate) const NOT_PUSH_ONLY: &str =
    "Unlocking scripts can only contain push operations, and no other opcodes.";

/// Whether `script` is push-only as bsv-rs 0.4.3's `Script::is_push_only`
/// reads it (every chunk's opcode at most `OP_16`), with no allocation: the
/// chunks are cut as [`chunk_count`] cuts them (a push cut short at the end
/// is one push chunk, as the SDK cuts it). Pinned against the SDK
/// (`e592f_h1_push_only_is_the_sdks`): re-proven at every bsv-rs bump.
pub(crate) fn push_only(script: &[u8]) -> bool {
    use bsv_rs::script::op::{OP_16, OP_PUSHDATA1, OP_PUSHDATA2, OP_PUSHDATA4};
    let len = script.len();
    let mut at = 0usize;
    let width = |at: usize, n: usize| {
        (0..n).fold(0usize, |acc, i| {
            acc | usize::from(script.get(at + i).copied().unwrap_or(0)) << (8 * i)
        })
    };
    while at < len {
        let op = script[at];
        at += 1;
        if op > OP_16 {
            return false;
        }
        let header = match op {
            OP_PUSHDATA1 => 1,
            OP_PUSHDATA2 => 2,
            OP_PUSHDATA4 => 4,
            _ => 0,
        };
        let pushed = if op > 0 && op < OP_PUSHDATA1 {
            usize::from(op)
        } else if header > 0 {
            let n = width(at, header);
            at = (at + header).min(len);
            n
        } else {
            0
        };
        at = at.saturating_add(pushed).min(len);
    }
    true
}

/// The mainnet Genesis height (bsv-rs's `ProtocolEra::MAINNET_GENESIS_HEIGHT`,
/// 620,538): a coin a BUMP proves below it is from before Genesis.
pub(crate) const GENESIS_HEIGHT: u64 = bsv_rs::script::ProtocolEra::MAINNET_GENESIS_HEIGHT as u64;

/// Whether `lock` is exactly the pay-to-script-hash shape `a9 14 <20 bytes> 87`
/// (GHSA-fr33-7jw7-mwwh): the node spends such a coin only after running the
/// unlocking script's last push as a script, a step `Spend` does not run; and
/// once Genesis is active the node refuses a transaction that creates one, so
/// the shape stands for a coin from before Genesis whatever proves it.
pub(crate) fn is_p2sh_shape(lock: &[u8]) -> bool {
    lock.len() == 23 && lock[0] == 0xa9 && lock[1] == 0x14 && lock[22] == 0x87
}

/// The pushes of a push-only `script` as `(count, largest)`, with no
/// allocation; `None` for a script that is not push-only or whose push runs
/// past its end (bsv-rs refuses that at parse).
fn pushes(script: &[u8]) -> Option<(usize, usize)> {
    use bsv_rs::script::op::{OP_16, OP_PUSHDATA1, OP_PUSHDATA2, OP_PUSHDATA4};
    let (len, mut at, mut count, mut largest) = (script.len(), 0usize, 0usize, 0usize);
    while at < len {
        let op = script[at];
        at += 1;
        if op > OP_16 {
            return None;
        }
        let header = match op {
            OP_PUSHDATA1 => 1,
            OP_PUSHDATA2 => 2,
            OP_PUSHDATA4 => 4,
            _ => 0,
        };
        let pushed = if op > 0 && op < OP_PUSHDATA1 {
            usize::from(op)
        } else if header > 0 {
            let bytes = script.get(at..at.checked_add(header)?)?;
            at += header;
            bytes
                .iter()
                .rev()
                .fold(0usize, |acc, b| (acc << 8) | usize::from(*b))
        } else {
            0
        };
        at = at.checked_add(pushed).filter(|end| *end <= len)?;
        count += 1;
        largest = largest.max(pushed);
    }
    Some((count, largest))
}

/// Whether a spend of `lock` by the push-only `unlock` is one the rules of a
/// coin from before Genesis judge exactly as the post-Genesis rules `Spend`
/// runs (bsv-rs 0.8.10, GHSA-h4m7-c6p8-725m: those rules add refusals of
/// sizes, counts and opcodes). True only where no added refusal can apply:
/// each script at most 10,000 bytes, every push at most 520 bytes, a lock that
/// is push-only, pay-to-public-key-hash, pay-to-public-key or bare multisig
/// (none executes an opcode those rules disable or bound; the multisig's keys
/// are at most 16), and the stack's peak at most 1,000 elements: the unlock's
/// pushes plus the lock's own growth (a push-only lock its pushes, P2PKH 2,
/// P2PK 1, an `n`-key multisig `n + 2`: `OP_m`, the keys and `OP_n` are on
/// the stack together before `OP_CHECKMULTISIG`). Held against bsv-rs's own
/// verifier under the coin's era by `p0811_c_c` (`tests/p0811_bsv_rs_0811.rs`).
pub(crate) fn era_neutral(unlock: &[u8], lock: &[u8]) -> bool {
    const MAX_SCRIPT: usize = 10_000;
    const MAX_PUSH: usize = 520;
    const MAX_STACK: usize = 1_000;
    if unlock.len() > MAX_SCRIPT || lock.len() > MAX_SCRIPT {
        return false;
    }
    let Some((unlock_pushes, unlock_largest)) = pushes(unlock) else {
        return false;
    };
    if unlock_largest > MAX_PUSH {
        return false;
    }
    let p2pkh = lock.len() == 25 && lock[..3] == [0x76, 0xa9, 0x14] && lock[23..] == [0x88, 0xac];
    let p2pk = (lock.len() == 35 && lock[0] == 0x21 || lock.len() == 67 && lock[0] == 0x41)
        && lock[lock.len() - 1] == 0xac;
    let multisig = || {
        // OP_m <33 or 65 byte keys> OP_n OP_CHECKMULTISIG, 1 <= m <= n <= 16.
        let (&first, &last) = (lock.first()?, lock.last()?);
        let n_op = *lock.get(lock.len().checked_sub(2)?)?;
        if last != 0xae || !(0x51..=0x60).contains(&first) || !(0x51..=0x60).contains(&n_op) {
            return None;
        }
        let (m, n) = (first - 0x50, n_op - 0x50);
        let keys = &lock[1..lock.len() - 2];
        let (mut at, mut found) = (0usize, 0u8);
        while at < keys.len() {
            let width = usize::from(keys[at]);
            if width != 33 && width != 65 {
                return None;
            }
            at = at.checked_add(1 + width).filter(|end| *end <= keys.len())?;
            found += 1;
        }
        (m <= n && found == n).then_some(usize::from(n) + 2)
    };
    let lock_peak = if p2pkh {
        Some(2)
    } else if p2pk {
        Some(1)
    } else if let Some(peak) = multisig() {
        Some(peak)
    } else {
        pushes(lock)
            .filter(|(_, largest)| *largest <= MAX_PUSH)
            .map(|(n, _)| n)
    };
    lock_peak.is_some_and(|lock_peak| unlock_pushes + lock_peak <= MAX_STACK)
}

/// The door's screen of an input by its coin's era (bsv-rs 0.8.10, its
/// migration steps 7 and 8 for a direct caller of `Spend`): `Some(why)` when
/// the walk declines the input, the network judging. A lock of the
/// pay-to-script-hash shape is declined always ([`is_p2sh_shape`]); a coin
/// proven by a BUMP below the Genesis height (`pre_genesis`: the first BUMP of
/// the BEEF that carries its txid at level 0, the one bsv-rs's link attaches)
/// is declined unless its spend is [`era_neutral`]. A coin whose creating transaction is unproven carries no
/// era: it is judged by the post-Genesis rules, as bsv-rs's own doors judge it
/// until its 0.9.0 cut.
pub(crate) fn era_decline(
    unlock: &[u8],
    lock: &[u8],
    source_proven: bool,
    pre_genesis: bool,
) -> Option<&'static str> {
    if is_p2sh_shape(lock) {
        return Some(
            "the coin is locked by the pay-to-script-hash shape, whose redeem step the door's interpreter does not run",
        );
    }
    if source_proven && pre_genesis && !era_neutral(unlock, lock) {
        return Some(
            "the coin is proven below the Genesis height and its spend is not one both eras judge alike",
        );
    }
    None
}

/// What one input's scripts hold once parsed and run, beside the frame's
/// estimate: [`SCRIPT_CHARGE_PER_CHUNK`] a chunk and
/// [`SCRIPT_CHARGE_PER_BYTE`] a byte of both scripts.
pub(crate) fn script_parse_charge(unlocking: &[u8], locking: &[u8]) -> u64 {
    (chunk_count(unlocking) + chunk_count(locking))
        .saturating_mul(SCRIPT_CHARGE_PER_CHUNK)
        .saturating_add(
            ((unlocking.len() + locking.len()) as u64).saturating_mul(SCRIPT_CHARGE_PER_BYTE),
        )
}

/// The serialized length at which a transaction cannot be told from an
/// inner node of a block's merkle tree (two 32-byte child hashes, hashed the
/// way a txid is): 64 bytes (CVE-2017-12842; bsv-rs 0.8.15,
/// GHSA-jjhc-7hvh-c3hm). Public through
/// [`crate::beef_limits::AMBIGUOUS_MERKLE_LEAF_LEN`].
pub const AMBIGUOUS_MERKLE_LEAF_LEN: usize = 64;

/// THE 64-BYTE RULE, the one predicate of this repository (public through
/// [`crate::beef_limits::is_ambiguous_merkle_leaf`], which the workers call):
/// a merkle path proves that a 32-byte hash is in a block, and a transaction
/// of exactly this length has the size of an inner node, so a path over a
/// tree of another depth can carry its txid. Such a transaction is never
/// TRUSTED, served or latched as proven by a path: where this code reads
/// its bytes it is judged as an unproven transaction (the rule of
/// `Transaction::verify` in bsv-rs 0.8.15, the advisory's). Not a refusal of
/// the length: an honest holder of such a transaction supplies its input's
/// source, as for any unproven transaction.
pub fn is_ambiguous_merkle_leaf(serialized_len: usize) -> bool {
    serialized_len == AMBIGUOUS_MERKLE_LEAF_LEN
}

/// [`is_ambiguous_merkle_leaf`] of a parsed transaction. Only a transaction
/// of one input and one output can be 64 bytes (60 bytes of frame and four
/// of scripts; a second input or output passes 64), so no other is
/// serialized to be measured.
pub fn tx_is_ambiguous_merkle_leaf(tx: &bsv_rs::transaction::Transaction) -> bool {
    tx.inputs.len() == 1 && tx.outputs.len() == 1 && is_ambiguous_merkle_leaf(tx.to_binary().len())
}

/// [`is_ambiguous_merkle_leaf`] of a BEEF entry: its raw bytes where the
/// BEEF holds them, else its parse; a txid-only entry has no bytes to
/// measure and is never one.
pub fn entry_is_ambiguous_merkle_leaf(entry: &bsv_rs::transaction::BeefTx) -> bool {
    match entry.raw_tx() {
        Some(raw) => is_ambiguous_merkle_leaf(raw.len()),
        None => entry.tx().is_some_and(tx_is_ambiguous_merkle_leaf),
    }
}

/// The words of a FALSE PROOF CLAIM: an entry that names BUMP `named` while
/// that BUMP does not carry its txid at level 0 (or is not in the BEEF). One
/// spelling for the walk, the roots check and the structural hatch: the
/// bad-proof refusal, whatever the entry's length and before the 64-byte
/// rule is asked.
pub(crate) fn false_proof_claim_words(txid: &str, named: u64) -> String {
    format!(
        "invalid merkle path for transaction {txid}: its entry names BUMP {named}, which does \
         not carry its txid"
    )
}

/// THE CLAIM AS THE BYTES CARRY IT: the BUMP index a raw transaction's own
/// entry names in the frame, whatever the transaction's length. bsv-rs's
/// stream element answers `bump_index: None` for an entry of exactly
/// [`AMBIGUOUS_MERKLE_LEAF_LEN`] bytes, whatever that entry names (since
/// 0.8.16: the 64-byte rule applied at the element); this repository judges
/// the CLAIM before the length rule (a false claim is refused whatever the
/// length), so every reader of a claim in a stream reads it here. For every
/// other entry the element's index is the index as written and is answered
/// as it is. For a 64-byte entry the index is read from the frame at the
/// element's place: in V1 the flag after the raw transaction, then its
/// varint; in V2 the format byte at the end of the element before it (after
/// the header and the transaction count for the first entry), then its
/// varint, which end where the raw transaction begins. The one reader of the
/// frame is still bsv-rs's decoder: this places two fields of an entry it
/// read, and the place is checked against the element's own offset. A place
/// that does not check answers [`CLAIM_NOT_PLACED`], an index no BEEF holds,
/// so every caller reads it as a false claim (fail closed); no frame the
/// decoder reads reaches it (pin `lock0816_the_claim_as_written_is_the_sdks`).
#[derive(Debug, Default)]
pub struct ClaimAsWritten {
    entries: u64,
}

/// The index [`ClaimAsWritten`] answers for a 64-byte entry whose frame it
/// cannot place: no BEEF holds that many BUMPs, so it is a false claim.
pub const CLAIM_NOT_PLACED: u64 = u64::MAX;

impl ClaimAsWritten {
    /// A reader for one pass over one body, from its first element.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The index `element`'s own entry names as the bytes carry it. `bytes`
    /// is the whole body, `version` the frame's version word as the decoder
    /// read it, `before` the decoder's offset before it read `element`.
    /// Every element of the pass is handed here, in order (a txid-only entry
    /// and a BUMP answer `None`).
    pub fn of(
        &mut self,
        bytes: &[u8],
        version: Option<u32>,
        before: u64,
        element: &Element,
    ) -> Option<u64> {
        match element {
            Element::Bump(_) => None,
            Element::TxidOnly { .. } => {
                self.entries += 1;
                None
            }
            Element::Tx {
                offset,
                bump_index,
                body,
                ..
            } => {
                let first = self.entries == 0;
                self.entries += 1;
                if bump_index.is_some() || !is_ambiguous_merkle_leaf(body.raw.len()) {
                    return *bump_index;
                }
                match placed_claim(bytes, version, before, first, *offset, body.raw.len()) {
                    Some(Placed::Unclaimed) => None,
                    Some(Placed::Names(index)) => Some(index),
                    None => Some(CLAIM_NOT_PLACED),
                }
            }
        }
    }
}

/// A canonical varint at `at`: its value and its length.
fn varint_at(bytes: &[u8], at: usize) -> Option<(u64, usize)> {
    let lead = *bytes.get(at)?;
    let n = match lead {
        0xFD => 3,
        0xFE => 5,
        0xFF => 9,
        _ => return Some((u64::from(lead), 1)),
    };
    let tail = bytes.get(at + 1..at + n)?;
    let value = tail
        .iter()
        .rev()
        .fold(0u64, |acc, b| (acc << 8) | u64::from(*b));
    Some((value, n))
}

/// What a placed entry's frame names.
enum Placed {
    /// No BUMP.
    Unclaimed,
    /// BUMP `i`.
    Names(u64),
}

/// The claim a raw transaction at `offset` (of `len` bytes) names in the
/// frame; `None`: not placed.
fn placed_claim(
    bytes: &[u8],
    version: Option<u32>,
    before: u64,
    first: bool,
    offset: u64,
    len: usize,
) -> Option<Placed> {
    let offset = usize::try_from(offset).ok()?;
    if version == Some(bsv_rs::transaction::BEEF_V1) {
        let at = offset.checked_add(len)?;
        return match *bytes.get(at)? {
            0 => Some(Placed::Unclaimed),
            1 => Some(Placed::Names(varint_at(bytes, at + 1)?.0)),
            _ => None,
        };
    }
    let mut start = usize::try_from(before).ok()?;
    if first {
        if start == 0 {
            // No BUMP came before: the decoder's first call read the header.
            let word = u32::from_le_bytes(bytes.get(0..4)?.try_into().ok()?);
            if word == bsv_rs::transaction::ATOMIC_BEEF {
                start = 36;
            }
            start += 4;
            start += varint_at(bytes, start)?.1;
        }
        start += varint_at(bytes, start)?.1;
    }
    match *bytes.get(start)? {
        0 if start + 1 == offset => Some(Placed::Unclaimed),
        1 => {
            let (index, n) = varint_at(bytes, start + 1)?;
            (start + 1 + n == offset).then_some(Placed::Names(index))
        }
        _ => None,
    }
}

/// Takes out of `claims` (a txid, the BUMP its entry names) every claim that
/// holds: the BUMP named carries the txid at level 0. ONE pass over the
/// body's BUMPs, whatever the number of claims, and no root computed: the
/// stream just read these BUMPs whole ([`DoorIndex::read`]), so what is asked
/// here is only which BUMP holds which leaf. `None`: the frame was not
/// followed (no body the stream reads does this), and every claim not yet
/// taken out stays a false one (fail closed).
fn take_true_claims(beef_bytes: &[u8], claims: &mut HashMap<Hash32, u64>) -> Option<()> {
    note_pass();
    let mut f = Fields {
        raw: beef_bytes,
        at: 0,
    };
    if f.u32()? == bsv_rs::transaction::ATOMIC_BEEF {
        f.take(36)?;
    }
    for position in 0..f.varint()? {
        f.varint()?;
        for level in 0..*f.take(1)?.first()? {
            for _ in 0..f.varint()? {
                f.varint()?;
                // Bit 0: a duplicate, no hash of its own.
                if *f.take(1)?.first()? & 1 == 0 {
                    let hash: Hash32 = f.take(32)?.try_into().ok()?;
                    if level == 0 && claims.get(&hash) == Some(&position) {
                        claims.remove(&hash);
                    }
                }
            }
        }
    }
    Some(())
}

#[cfg(test)]
thread_local! {
    /// The passes over a body's elements this thread's walks made.
    static PASSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The inputs this thread's static passes charged, and the locks they read.
    static CHARGED: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// One pass over a body's elements starts (counted for the pins alone).
fn note_pass() {
    #[cfg(test)]
    PASSES.with(|n| n.set(n.get() + 1));
}

/// The static pass charges an input (counted for the pins alone).
fn note_input() {
    #[cfg(test)]
    CHARGED.with(|n| n.set((n.get().0 + 1, n.get().1)));
}

/// The static pass reads a lock whole (counted for the pins alone).
fn note_lock() {
    #[cfg(test)]
    CHARGED.with(|n| n.set((n.get().0, n.get().1 + 1)));
}

/// The FALSE PROOF CLAIM the walk's own read of these bytes refuses the body
/// for, in the claim's words (the walk's index read: an entry, reached or not,
/// that names a BUMP the BEEF does not hold, or a BUMP index while no BUMP of
/// the BEEF carries its txid). `None`: the read finds none, or the bytes do
/// not read (that is the parse's refusal, not this one). For a reader of
/// bytes at rest: a stored body this names answers the bad-proof refusal
/// when it is replayed through a walking door.
#[must_use]
pub fn false_proof_claim_of(beef_bytes: &[u8]) -> Option<String> {
    let (id, named) = DoorIndex::read(beef_bytes).ok()?.false_claim?;
    Some(false_proof_claim_words(&display_hex(&id), named))
}

/// The words a walk's fault carries when the transaction it stopped at
/// carries a merkle path that was not used because of its length
/// ([`is_ambiguous_merkle_leaf`]). One spelling: the walk writes them, the
/// roots check writes them, the GASP anchor reads nothing from them (the
/// fault is a refusal there like any structural one).
pub(crate) fn ambiguous_leaf_words(txid: &str) -> String {
    format!(
        "transaction {txid} serializes to exactly {AMBIGUOUS_MERKLE_LEAF_LEN} bytes, the size \
         of a merkle inner node, so its merkle path is not taken as proof (CVE-2017-12842)"
    )
}

/// Where a raw transaction lies in the body.
#[derive(Debug, Clone, Copy)]
struct Place {
    offset: usize,
    len: usize,
}

/// What the door keeps of a BEEF: one entry per raw transaction and one per
/// txid a BUMP carries at level 0. A txid-only entry carries no bytes and is
/// not kept (the walk before #585 did not find one either).
#[derive(Debug, Default)]
struct DoorIndex {
    txs: HashMap<Hash32, Place>,
    proven: HashSet<Hash32>,
    /// The txids whose first BUMP in the BEEF is below the Genesis height
    /// ([`era_decline`]); charged by the sizing read as
    /// `kept_pre_genesis_proven`.
    pre_genesis: HashSet<Hash32>,
    /// The first FALSE PROOF CLAIM of the body, the entry and the BUMP it
    /// names. Kept, not returned: the walk refuses the body for it, but only
    /// once the static limbs were read ([`static_part`]).
    false_claim: Option<(Hash32, u64)>,
    /// The 64-byte transactions whose own entry names a BUMP that does NOT
    /// carry them, and that BUMP: the walk refuses one it reaches. Answered
    /// for every entry at once, so the walk asks nothing of the body again.
    /// Its memory is inside the frame's charge: while the index is read the
    /// claims of the 64-byte entries stand where the walk's `seen` and
    /// `sources` are not yet, and what stays are the false ones.
    misnamed: HashMap<Hash32, u64>,
}

impl DoorIndex {
    fn read(beef_bytes: &[u8]) -> Result<Self, EngineError> {
        let mut index = Self::default();
        let mut bumps: u64 = 0;
        let mut claims = ClaimAsWritten::new();
        note_pass();
        let mut stream = BeefStream::new(beef_bytes);
        loop {
            let before = stream.offset();
            let Some(element) = stream
                .next_element()
                .map_err(|e| EngineError::BeefParseError(e.to_string()))?
            else {
                break;
            };
            // The claim as the bytes carry it: bsv-rs's element answers none
            // for a 64-byte entry whatever it names (`ClaimAsWritten`).
            let claim = claims.of(beef_bytes, stream.version(), before, &element);
            match element {
                Element::Bump(bump) => {
                    bumps += 1;
                    let old = bump.block_height < GENESIS_HEIGHT;
                    for txid in bump.proven() {
                        if index.proven.insert(*txid) && old {
                            index.pre_genesis.insert(*txid);
                        }
                    }
                }
                Element::Tx {
                    offset, txid, body, ..
                } => {
                    // A FALSE PROOF CLAIM, refused before the length rule and
                    // whatever the length: an entry that names a BUMP which
                    // is not in the BEEF, or a BUMP index while no BUMP of
                    // the BEEF carries its txid, names a proof that does not
                    // prove it.
                    // A BUMP index naming another BUMP than the one that
                    // carries the txid is refused where the path would be
                    // used: the roots check, and the walk for a 64-byte entry
                    // ([`DoorIndex::misnamed`]).
                    if let Some(named) = claim {
                        if named >= bumps || !index.proven.contains(&txid) {
                            index.false_claim.get_or_insert((txid, named));
                        }
                    }
                    if is_ambiguous_merkle_leaf(body.raw.len()) {
                        // A txid entered twice is judged by its last entry.
                        match claim {
                            Some(named) => index.misnamed.insert(txid, named),
                            None => index.misnamed.remove(&txid),
                        };
                    }
                    if let Ok(offset) = usize::try_from(offset) {
                        index.txs.entry(txid).or_insert(Place {
                            offset,
                            len: body.raw.len(),
                        });
                    }
                }
                Element::TxidOnly { .. } => {}
            }
        }
        if !index.misnamed.is_empty() {
            let _ = take_true_claims(beef_bytes, &mut index.misnamed);
            index.misnamed.shrink_to_fit();
        }
        Ok(index)
    }

    /// The heap the two tables hold, by their capacity (a bucket is its
    /// entry and one control byte).
    #[cfg(test)]
    fn heap_bytes(&self) -> usize {
        self.txs.capacity() * (std::mem::size_of::<(Hash32, Place)>() + 1)
            + self.proven.capacity() * (std::mem::size_of::<Hash32>() + 1)
    }

    /// Whether a BUMP of the BEEF carries `txid` AND that path is taken as
    /// proof. A transaction that serializes to exactly
    /// [`AMBIGUOUS_MERKLE_LEAF_LEN`] bytes is never proven by a path
    /// ([`DoorIndex::ambiguous`]): the walk judges it as an unproven
    /// transaction, its inputs' sources required and its scripts run.
    fn path_trusted(&self, txid: &Hash32) -> bool {
        self.proven.contains(txid) && !self.ambiguous(txid)
    }

    /// A transaction a BUMP carries whose raw bytes are exactly
    /// [`AMBIGUOUS_MERKLE_LEAF_LEN`] long: its path is not used.
    fn ambiguous(&self, txid: &Hash32) -> bool {
        self.proven.contains(txid)
            && self
                .txs
                .get(txid)
                .is_some_and(|place| is_ambiguous_merkle_leaf(place.len))
    }

    fn raw<'a>(&self, beef_bytes: &'a [u8], txid: &Hash32) -> Option<&'a [u8]> {
        let place = self.txs.get(txid)?;
        beef_bytes.get(place.offset..place.offset.checked_add(place.len)?)
    }
}

/// A reader over one raw transaction (BRC-12), or over a frame's fields.
pub(crate) struct Fields<'a> {
    pub(crate) raw: &'a [u8],
    pub(crate) at: usize,
}

impl<'a> Fields<'a> {
    pub(crate) fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.at.checked_add(n)?;
        let bytes = self.raw.get(self.at..end)?;
        self.at = end;
        Some(bytes)
    }

    pub(crate) fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    /// A varint, read by bsv-rs's canonical reader (0.6.0): a short read or
    /// a wider-than-necessary encoding is `None`, as the node refuses it.
    pub(crate) fn varint(&mut self) -> Option<u64> {
        let (value, width) = bsv_rs::primitives::from_var_int(self.raw.get(self.at..)?).ok()?;
        self.at += width;
        Some(value)
    }

    /// A script: its length, then its place in the raw bytes.
    pub(crate) fn script(&mut self) -> Option<Range<usize>> {
        let len = usize::try_from(self.varint()?).ok()?;
        let start = self.at;
        self.take(len)?;
        Some(start..self.at)
    }

    /// Past the version and the inputs: at the output count.
    fn skip_to_outputs(&mut self) -> Option<()> {
        self.take(4)?;
        for _ in 0..self.varint()? {
            self.take(36)?;
            self.script()?;
            self.take(4)?;
        }
        Some(())
    }
}

struct InputAt {
    prev: Hash32,
    vout: u32,
    script: Range<usize>,
    sequence: u32,
}

struct OutputAt {
    satoshis: u64,
    script: Range<usize>,
}

/// Where the fields of one transaction lie in its raw bytes. No script is
/// copied: the layout of a 2 MB transaction is its inputs' and outputs'
/// places, not its bytes.
struct Layout {
    version: u32,
    inputs: Vec<InputAt>,
    outputs: Vec<OutputAt>,
    lock_time: u32,
}

impl Layout {
    fn of(raw: &[u8]) -> Option<Self> {
        let mut f = Fields { raw, at: 0 };
        let version = f.u32()?;
        // A count read from the bytes reserves nothing.
        let mut inputs = Vec::new();
        for _ in 0..f.varint()? {
            let prev: Hash32 = f.take(32)?.try_into().ok()?;
            let vout = f.u32()?;
            let script = f.script()?;
            let sequence = f.u32()?;
            inputs.push(InputAt {
                prev,
                vout,
                script,
                sequence,
            });
        }
        let mut outputs = Vec::new();
        for _ in 0..f.varint()? {
            let satoshis = f.u64()?;
            let script = f.script()?;
            outputs.push(OutputAt { satoshis, script });
        }
        let lock_time = f.u32()?;
        (f.at == raw.len()).then_some(Self {
            version,
            inputs,
            outputs,
            lock_time,
        })
    }
}

/// The offset of each output of a raw transaction (one word per output): what
/// the walk keeps of a SOURCE, so that an input finds the output it spends
/// without the source being laid out again.
fn output_offsets(raw: &[u8]) -> Option<Box<[usize]>> {
    let mut f = Fields { raw, at: 0 };
    f.skip_to_outputs()?;
    let mut offsets = Vec::new();
    for _ in 0..f.varint()? {
        offsets.push(f.at);
        f.take(8)?;
        f.script()?;
    }
    Some(offsets.into_boxed_slice())
}

/// The output at `at` of a raw transaction: its satoshis and its script.
fn output_at(raw: &[u8], at: usize) -> Option<(u64, &[u8])> {
    let mut f = Fields { raw, at };
    let satoshis = f.u64()?;
    let script = f.script()?;
    Some((satoshis, raw.get(script)?))
}

/// The door's walk: `'scripts only'` from `subject_txid` over `beef_bytes`,
/// under the budget. It checks no root, so it takes no trace.
pub(crate) fn walk(
    beef_bytes: &[u8],
    subject_txid: &str,
    budget: DoorBudget,
) -> Result<DoorEstimate, EngineError> {
    walk_trusting(beef_bytes, subject_txid, budget, &HashSet::new(), None)
}

/// What a walk saw beside its statistics, for the engine's submit (bsv-low
/// #592): the PROVEN transactions it reached, in the order it reached them
/// (the submit asks the chain tracker for their roots once the scripts
/// passed; the door asks nothing), and whether a breach of the work limb was
/// the interpreter's own memory limit tripping (the door's error says `Work`
/// for both).
///
/// A CALLER TAKES ONE ONLY IF IT CHECKS ROOTS: the engine's own walk, for a
/// submit under either policy and for the GASP anchor, with a tracker or with
/// none (the roots are computed then). For it alone the static pass reads on
/// past an item breach, to where a walk in order stops. [`walk`] and
/// [`estimate`], the gated door's, take none: their pass ends at the first
/// static breach.
///
/// `proven_sources` (the E592 lens fold, H1): every PROVEN source whose
/// output an input read, in that order, recorded when it is read and before
/// that input is charged. A walk that breaches at an input over a proven
/// source has read its lock but not yet reached it as a transaction (it is
/// queued only once the input ran); the submit checks its root all the same,
/// so a breach never skips the root of a proof the walk relied on. After a
/// STATIC limb, which is passed before the walk begins, both `proven` and
/// `proven_sources` are what [`OverLimb`] leaves: a walk in order up to its
/// stop (the work, the memory or a coin's era), and all of it when nothing but
/// the item limb was passed.
#[derive(Debug, Default)]
pub(crate) struct WalkTrace {
    pub(crate) proven: Vec<String>,
    pub(crate) proven_sources: Vec<String>,
    pub(crate) interpreter_tripped: bool,
}

/// What the door reads of a body before anything runs ([`static_part`]).
struct StaticPart {
    /// The frame's estimated memory ([`WalkStats::memory_bytes`]).
    memory_bytes: u64,
    index: DoorIndex,
    subject: Hash32,
    /// The trusted txids, as the walk's `seen` starts.
    trusted: HashSet<Hash32>,
    /// Every limb's estimate over the inputs the walk can reach, each inside
    /// its limb.
    estimate: DoorEstimate,
}

/// The words of a FRAME past the memory limb; `None`: inside it.
fn frame_past_memory(sized: &StreamEstimate, budget: DoorBudget) -> Option<String> {
    (sized.admission() == Admission::Over).then(|| {
        format!(
            "estimated memory {} bytes exceeds the door memory budget of {} (the element at \
             byte {} of the BEEF)",
            sized.bytes,
            budget.max_memory_bytes,
            sized.over_at.unwrap_or_default()
        )
    })
}

/// The memory limb over the FRAME alone, step 1 of [`static_part`], for a
/// caller that has not parsed the body yet: no allocation and no hash. The
/// stop names the subject an atomic prefix names, else none.
pub(crate) fn frame_memory_stop(
    beef_bytes: &[u8],
    budget: DoorBudget,
) -> Option<crate::engine::WalkCouldNotRun> {
    let sized = stream_sizing::estimate(beef_bytes, &DOOR_CHARGES, budget.max_memory_bytes);
    let what = frame_past_memory(&sized, budget)?;
    let txid = stream_sizing::atomic_subject(beef_bytes).unwrap_or_default();
    Some(crate::engine::WalkCouldNotRun {
        subject_txid: txid.clone(),
        at_txid: txid,
        subject_judged: false,
        limb: crate::engine::WalkLimb::OverMemory,
        what,
    })
}

/// THE STATIC PART of the walk: everything it reads from the bytes before a
/// script runs, in the order whose first answer stands.
///
/// 1. The memory limb over the FRAME, then the proof limb: past either, no
///    index is built, so no script can be found and none is counted.
/// 2. The index. Bytes the stream refuses, and a subject that is not a txid,
///    end here: there is nothing to walk.
/// 3. An unlocking script that is not push-only, the interpreter's refusal.
/// 4. THE STATIC LIMBS over every input the walk can reach, judged HERE and
///    nowhere else: the item limb, the work and each input's script memory,
///    the limb NAMED being the first one passed in the walk's order. Before
///    every fault and before any script runs, so that nothing hides one: not a
///    false proof claim, a missing source, a coin's era, nor an input that is
///    dear to run.
/// 5. What the index found wrong on the way: a false proof claim (which is
///    answered before 3, as it always was, but not before 4), and a frame the
///    sizing read did not follow.
fn static_part(
    beef_bytes: &[u8],
    subject_txid: &str,
    budget: DoorBudget,
    trusted: &HashSet<String>,
    trace: Option<&mut WalkTrace>,
) -> Result<StaticPart, EngineError> {
    // The memory limb, from the frame alone: nothing is allocated before it.
    let sized = stream_sizing::estimate(beef_bytes, &DOOR_CHARGES, budget.max_memory_bytes);
    let over = |limb: DoorLimb, what: String| EngineError::ScriptWalkOverBudget {
        at_txid: subject_txid.to_string(),
        subject_judged: false,
        limb,
        what,
    };
    let admission = sized.admission();
    if let Some(what) = frame_past_memory(&sized, budget) {
        return Err(over(DoorLimb::Memory, what));
    }
    // The proof limb, from the frame (lane INTAKE-BOUND), before the stream
    // computes any merkle path's root. Read after the memory limb so a body
    // past both names the memory limb, as it did before this limb existed;
    // both are read from the frame and nothing is parsed before either.
    if let Err(stop) = budget.proof_limb(beef_bytes) {
        return Err(over(DoorLimb::Proof, stop.to_string()));
    }
    let index = DoorIndex::read(beef_bytes)?;
    let subject: Option<Hash32> = bsv_rs::primitives::from_hex(subject_txid)
        .ok()
        .and_then(|bytes| Hash32::try_from(bytes).ok())
        .map(|mut wire| {
            wire.reverse();
            wire
        });
    // A name that is no txid finds nothing to walk or to count.
    let Some(subject) = subject else {
        let (at_txid, reason) = index.false_claim.map_or_else(
            || {
                (
                    subject_txid.to_string(),
                    format!("transaction {subject_txid} is not in the BEEF"),
                )
            },
            |(id, named)| {
                let id = display_hex(&id);
                (id.clone(), false_proof_claim_words(&id, named))
            },
        );
        return Err(EngineError::ScriptWalkInconclusive {
            at_txid,
            subject_judged: false,
            reason,
        });
    };
    let trusted: HashSet<Hash32> = trusted
        .iter()
        .filter_map(|txid| {
            let mut wire = Hash32::try_from(bsv_rs::primitives::from_hex(txid).ok()?).ok()?;
            wire.reverse();
            Some(wire)
        })
        .collect();
    // THE STATIC PRE-PASS (the E592 delta lens, D1-L1): before any charge,
    // every unlocking script of every transaction this walk can reach is read
    // for push-only. The walk's per-input check made "a static refusal is a
    // refusal, never a breach" true per input only: a non-push unlocking
    // script on input 1 (or on an ancestor) was never read when input 0's
    // lock breached the census first, and the answer was "the walk could not
    // run". Now the interpreter's refusal is answered whatever a lock costs.
    if index.false_claim.is_none() {
        if let Some(refused) = first_not_push_only(beef_bytes, &index, subject, &trusted) {
            return Err(refused);
        }
    }
    // THE STATIC LIMBS, over every input this walk can reach, before any
    // fault and before anything runs. What a walk IN ORDER had reached at its
    // stop goes to the trace: a submit checks those roots and no other (the
    // E592 fold's H1, read with the keeper's 2026-12-28 condition that a
    // breach of a static limb asks no more of the tracker than the base did,
    // and no fewer).
    let estimate = reachable_estimate(
        beef_bytes,
        &index,
        subject,
        &trusted,
        budget,
        sized.bytes,
        trace.is_some(),
    )
    .map_err(|passed| {
        if let Some(trace) = trace {
            trace.proven = passed.proven;
            trace.proven_sources = passed.proven_sources;
        }
        EngineError::ScriptWalkOverBudget {
            at_txid: display_hex(&passed.at),
            subject_judged: false,
            limb: passed.limb,
            what: passed.what,
        }
    })?;
    if let Some((id, named)) = index.false_claim {
        let id = display_hex(&id);
        return Err(EngineError::ScriptWalkInconclusive {
            reason: false_proof_claim_words(&id, named),
            at_txid: id,
            subject_judged: false,
        });
    }
    if admission == Admission::Unfollowed {
        // The stream read a frame the sizing read did not follow, so what was
        // just held was never estimated (`Admission::Unfollowed`, the rule
        // the census follows too). No body is known to do this; if a later
        // SDK reads a frame this reader does not, the walk stops here.
        return Err(over(
            DoorLimb::Memory,
            "the sizing read did not follow a BEEF the stream read: memory not estimated".into(),
        ));
    }
    Ok(StaticPart {
        memory_bytes: sized.bytes,
        index,
        subject,
        trusted,
        estimate,
    })
}

/// [`static_part`] alone, nothing run, and every static limb judged: what a
/// walk of `subject_txid` would be charged (`script_bytes`, `hash_ops`,
/// `sig_ops`, `work_bytes`, `memory_bytes`, `item_work`; nothing executed), or
/// the answer it would give for its bytes alone. It checks no root, so it takes
/// no trace.
pub(crate) fn estimate(
    beef_bytes: &[u8],
    subject_txid: &str,
    budget: DoorBudget,
) -> Result<DoorEstimate, EngineError> {
    static_part(beef_bytes, subject_txid, budget, &HashSet::new(), None).map(|read| read.estimate)
}

/// [`walk`] trusting `trusted` (display txids an earlier walk of the same
/// submit passed over: neither checked nor descended), and recording what it
/// reached in `trace` for a caller that checks roots. The door trusts nothing; the engine's submit trusts
/// what a carried predecessor's landing already walked (the E1D delta fold,
/// L4). One walker for both (bsv-low #592). It answers the walk's own
/// statistics and the item figure its one [`static_part`] was judged by.
pub(crate) fn walk_trusting(
    beef_bytes: &[u8],
    subject_txid: &str,
    budget: DoorBudget,
    trusted: &HashSet<String>,
    mut trace: Option<&mut WalkTrace>,
) -> Result<DoorEstimate, EngineError> {
    let StaticPart {
        memory_bytes: frame_bytes,
        index,
        subject,
        trusted: mut seen,
        estimate: DoorEstimate { item_work, .. },
    } = static_part(
        beef_bytes,
        subject_txid,
        budget,
        trusted,
        trace.as_deref_mut(),
    )?;
    let mut stats = WalkStats {
        memory_bytes: frame_bytes,
        ..WalkStats::default()
    };

    let fault =
        |at_txid: &str, subject_judged: bool, reason: String| EngineError::ScriptWalkInconclusive {
            at_txid: at_txid.to_string(),
            subject_judged,
            reason,
        };
    let over =
        |at_txid: &str, subject_judged: bool, what: String| EngineError::ScriptWalkOverBudget {
            at_txid: at_txid.to_string(),
            subject_judged,
            limb: DoorLimb::Work,
            what,
        };

    // The outputs of each source the walk spent from, by offset.
    let mut sources: HashMap<Hash32, Box<[usize]>> = HashMap::new();
    let mut queue: Vec<Hash32> = vec![subject];
    while let Some(wire_txid) = queue.pop() {
        if !seen.insert(wire_txid) {
            continue;
        }
        let judged = stats.subject_judged;
        let txid = display_hex(&wire_txid);
        let Some(raw) = index.raw(beef_bytes, &wire_txid) else {
            return Err(fault(
                &txid,
                judged,
                format!("transaction {txid} is not in the BEEF"),
            ));
        };
        if index.path_trusted(&wire_txid) {
            // 'scripts only': a proven transaction is trusted as-is, no root
            // computed, no tracker asked. The caller's bar is the network's
            // acceptance, never this proof. The engine's submit asks the
            // tracker for its root once the walk passed (bsv-low #592).
            if let Some(trace) = trace.as_deref_mut() {
                trace.proven.push(txid);
            }
            continue;
        }
        // A transaction of exactly 64 bytes that a BUMP carries: its path is
        // not used ([`is_ambiguous_merkle_leaf`]); it is judged below as
        // unproven, and a fault at it says why its path did not stand.
        let ambiguous = index.ambiguous(&wire_txid);
        // The false proof claim before the length rule: a 64-byte entry
        // whose named BUMP does not carry it is the bad-proof refusal, not an
        // unproven transaction to be judged by its sources.
        if let Some(named) = index.misnamed.get(&wire_txid).filter(|_| ambiguous) {
            return Err(fault(&txid, judged, false_proof_claim_words(&txid, *named)));
        }

        // Unproven: the value rule and every input's script, sources by txid.
        let Some(tx) = Layout::of(raw) else {
            return Err(fault(
                &txid,
                judged,
                format!("transaction {txid} does not parse"),
            ));
        };
        let tx_bytes = raw.len();
        stats.unproven_txs += 1;
        // The other inputs and the outputs, as a signature's digest reads
        // them: built at the first input that checks one.
        let mut digest_view: Option<(Vec<TxInput>, Vec<TxOutput>)> = None;
        let mut input_total: u64 = 0;
        for (vin, input) in tx.inputs.iter().enumerate() {
            let Some(source_raw) = index.raw(beef_bytes, &input.prev) else {
                let mut reason =
                    format!("input {vin} of transaction {txid} has no source transaction");
                if ambiguous {
                    reason = format!("{reason}: {}", ambiguous_leaf_words(&txid));
                }
                return Err(fault(&txid, judged, reason));
            };
            let source_output = if let Some(offsets) = sources.get(&input.prev) {
                offsets.get(input.vout as usize).copied()
            } else {
                let Some(offsets) = output_offsets(source_raw) else {
                    return Err(fault(
                        &txid,
                        judged,
                        format!(
                            "input {vin} of transaction {txid}: source transaction does not parse"
                        ),
                    ));
                };
                let at = offsets.get(input.vout as usize).copied();
                sources.insert(input.prev, offsets);
                at
            };
            let Some((source_sats, locking_bytes)) =
                source_output.and_then(|at| output_at(source_raw, at))
            else {
                return Err(fault(
                    &txid,
                    judged,
                    format!("input {vin} of transaction {txid}: source output index out of bounds"),
                ));
            };
            input_total = input_total.checked_add(source_sats).ok_or_else(|| {
                fault(
                    &txid,
                    judged,
                    format!("satoshi total overflows in transaction {txid}"),
                )
            })?;
            if let Some(trace) = trace.as_deref_mut() {
                if index.path_trusted(&input.prev) {
                    trace.proven_sources.push(display_hex(&input.prev));
                }
            }
            let unlocking_bytes = &raw[input.script.clone()];
            // A STATIC refusal is the interpreter's own, before any charge
            // (the E592 lens fold, H1; the pre-pass above already read every
            // reachable one, so this is the belt): an unlocking script that is not
            // push-only is refused by bsv-rs's `Spend::validate` before it
            // runs a byte, at every transaction version (its
            // `REQUIRE_PUSH_ONLY_UNLOCKING`, the reference's rule), in these
            // words. Charged first, a one-byte `OP_CHECKMULTISIG` unlock was
            // estimated 260 MB of work and the walk "could not run".
            if !push_only(unlocking_bytes) {
                return Err(EngineError::ScriptVerificationFailed {
                    subject_txid: txid.clone(),
                    input_index: vin as u32,
                    reason: NOT_PUSH_ONLY.into(),
                });
            }
            // The coin's era (bsv-rs 0.8.10, GHSA-fr33-7jw7-mwwh and
            // GHSA-h4m7-c6p8-725m): `Spend` judges every coin by the
            // post-Genesis rules and runs no pay-to-script-hash step, so an
            // input it cannot judge as the node does is declined before any
            // charge: never a refusal, the network judges.
            if let Some(why) = era_decline(
                unlocking_bytes,
                locking_bytes,
                index.path_trusted(&input.prev),
                index.pre_genesis.contains(&input.prev),
            ) {
                return Err(EngineError::ScriptWalkOverBudget {
                    at_txid: txid.clone(),
                    subject_judged: judged,
                    limb: DoorLimb::Era,
                    what: format!(
                        "input {vin} of {txid} spends output {} of {}: {why}",
                        input.vout,
                        display_hex(&input.prev)
                    ),
                });
            }
            // The memory of this input's scripts once parsed and run, beside
            // the frame's estimate, charged BEFORE either is parsed (the
            // delta lens E585-D12-DELTA-M1). It is held for this input only.
            // This limb and the work's below were judged for every input
            // before the walk began ([`static_part`]); here they are the
            // belt over the walk's own sums.
            let held =
                frame_bytes.saturating_add(script_parse_charge(unlocking_bytes, locking_bytes));
            if held > budget.max_memory_bytes {
                return Err(EngineError::ScriptWalkOverBudget {
                    at_txid: txid.clone(),
                    subject_judged: judged,
                    limb: DoorLimb::Memory,
                    what: format!(
                        "estimated memory {held} bytes exceeds the door memory budget of {} \
                         (the scripts of input {vin} of {txid}, before their parse)",
                        budget.max_memory_bytes
                    ),
                });
            }
            stats.memory_bytes = stats.memory_bytes.max(held);
            // The door's static charge for this input (nothing has run yet).
            let (bytes, hash_ops, sig_ops) =
                script_census(unlocking_bytes, locking_bytes, budget.memory_limit).map_err(
                    |e| {
                        fault(
                            &txid,
                            judged,
                            format!("input {vin} of transaction {txid}: {e}"),
                        )
                    },
                )?;
            stats.script_bytes = stats.script_bytes.saturating_add(bytes);
            stats.hash_ops = stats.hash_ops.saturating_add(hash_ops);
            stats.sig_ops = stats.sig_ops.saturating_add(sig_ops);
            stats.work_bytes = stats
                .work_bytes
                .saturating_add(bytes as u64)
                .saturating_add((hash_ops as u64).saturating_mul(budget.memory_limit as u64))
                .saturating_add(
                    (sig_ops as u64).saturating_mul((tx_bytes as u64).max(budget.sig_check_floor)),
                );
            if stats.work_bytes > budget.max_work_bytes {
                return Err(over(
                    &txid,
                    judged,
                    format!(
                        "estimated work {} bytes exceeds the door budget of {} (input {vin} of {txid})",
                        stats.work_bytes, budget.max_work_bytes
                    ),
                ));
            }
            // The interpreter reads the other inputs and the outputs for one
            // thing, a signature's digest. An input whose scripts hold no
            // signature check is run without them; one that does was just
            // charged at least this transaction's bytes per check.
            let (other_inputs, outputs) = if sig_ops == 0 {
                (Vec::new(), Vec::new())
            } else {
                let (inputs, outputs) = digest_view.get_or_insert_with(|| {
                    (
                        tx.inputs
                            .iter()
                            .map(|i| TxInput {
                                txid: i.prev,
                                output_index: i.vout,
                                script: raw[i.script.clone()].to_vec(),
                                sequence: i.sequence,
                            })
                            .collect(),
                        tx.outputs
                            .iter()
                            .map(|o| TxOutput {
                                satoshis: o.satoshis,
                                script: raw[o.script.clone()].to_vec(),
                            })
                            .collect(),
                    )
                });
                (
                    inputs
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| *i != vin)
                        .map(|(_, other)| other.clone())
                        .collect(),
                    outputs.clone(),
                )
            };
            let locking_script =
                LockingScript::from_script(Script::from_binary(locking_bytes).map_err(|e| {
                    fault(
                        &txid,
                        judged,
                        format!("locking script of {}: {e}", display_hex(&input.prev)),
                    )
                })?);
            let unlocking_script =
                UnlockingScript::from_script(Script::from_binary(unlocking_bytes).map_err(
                    |e| fault(&txid, judged, format!("unlocking script of {txid}: {e}")),
                )?);
            let mut spend = Spend::new(SpendParams {
                source_txid: input.prev,
                source_output_index: input.vout,
                source_satoshis: source_sats,
                locking_script,
                transaction_version: tx.version.cast_signed(),
                other_inputs,
                outputs,
                input_index: vin,
                unlocking_script,
                input_sequence: input.sequence,
                lock_time: tx.lock_time,
                memory_limit: Some(budget.memory_limit),
                work_limit: None,
            });
            stats.inputs_executed += 1;
            match spend.validate() {
                Ok(true) => {}
                Ok(false) => {
                    return Err(EngineError::ScriptVerificationFailed {
                        subject_txid: txid.clone(),
                        input_index: vin as u32,
                        reason: "script evaluated to false".into(),
                    });
                }
                // The door's OWN limit tripping inside the interpreter (the
                // stack memory limit is the unit of the work estimate) is the
                // door's verdict, never the network's: over budget, not
                // refused. bsv-rs reports it as its own class
                // (`resource_limit`, the ts-sdk's `ScriptResourceLimitError`:
                // the stack budget, the alt stack, NUM2BIN's element-size
                // pre-check), so no wording is matched.
                Err(e) if e.is_resource_limit() => {
                    if let Some(trace) = trace {
                        trace.interpreter_tripped = true;
                    }
                    return Err(over(
                        &txid,
                        judged,
                        format!("input {vin} of transaction {txid}: {}", e.message),
                    ));
                }
                Err(e) => {
                    return Err(EngineError::ScriptVerificationFailed {
                        subject_txid: txid.clone(),
                        input_index: vin as u32,
                        reason: e.message.clone(),
                    });
                }
            }
            queue.push(input.prev);
        }
        if wire_txid == subject {
            stats.subject_judged = true;
        }
        let mut output_total: u64 = 0;
        for output in &tx.outputs {
            output_total = output_total.checked_add(output.satoshis).ok_or_else(|| {
                fault(
                    &txid,
                    stats.subject_judged,
                    format!("satoshi total overflows in transaction {txid}"),
                )
            })?;
        }
        if output_total > input_total {
            return Err(fault(
                &txid,
                stats.subject_judged,
                format!(
                    "transaction {txid} creates {output_total} sats from {input_total} sats of inputs"
                ),
            ));
        }
    }
    Ok(DoorEstimate { stats, item_work })
}

/// The first unlocking script that is not push-only among the transactions
/// a walk from `subject` can reach, in the walk's own order (the subject's
/// inputs first to last, then its unproven sources depth first, the last
/// input's first), as the interpreter's refusal. O(script bytes): no charge,
/// no parse of a script, one layout of a transaction at a time. A proven
/// transaction is not descended (the walk trusts it), nor one in `trusted`;
/// a transaction the BEEF lacks or that does not lay out ends that branch
/// (the walk answers its own fault there). It reads only the unlocking
/// scripts, so it can answer a refusal where the walk would have stopped at a
/// structural fault EARLIER in its order (a source output out of bounds, the
/// value rule): both are a body the network refuses; the refusal names the
/// input the interpreter refuses.
fn first_not_push_only(
    beef_bytes: &[u8],
    index: &DoorIndex,
    subject: Hash32,
    trusted: &HashSet<Hash32>,
) -> Option<EngineError> {
    let mut seen = trusted.clone();
    let mut queue: Vec<Hash32> = vec![subject];
    while let Some(wire_txid) = queue.pop() {
        if !seen.insert(wire_txid) || index.path_trusted(&wire_txid) {
            continue;
        }
        let tx = index.raw(beef_bytes, &wire_txid).and_then(|raw| {
            let tx = Layout::of(raw)?;
            Some((raw, tx))
        });
        let Some((raw, tx)) = tx else { continue };
        for (vin, input) in tx.inputs.iter().enumerate() {
            if !push_only(&raw[input.script.clone()]) {
                return Some(EngineError::ScriptVerificationFailed {
                    subject_txid: display_hex(&wire_txid),
                    input_index: vin as u32,
                    reason: NOT_PUSH_ONLY.into(),
                });
            }
        }
        queue.extend(
            tx.inputs
                .iter()
                .map(|input| input.prev)
                .filter(|prev| index.raw(beef_bytes, prev).is_some()),
        );
    }
    None
}

/// The shortest lock whose census the estimate keeps, up to a breach, for its
/// next spender. A
/// kept census is some 200 bytes, so what is kept is under half a byte for
/// each byte of the body.
const LONG_LOCK: usize = 1024;

/// The first static limb passed in the walk's order ([`reachable_estimate`]).
struct OverLimb {
    limb: DoorLimb,
    at: Hash32,
    what: String,
    /// [`WalkTrace::proven`] and [`WalkTrace::proven_sources`] as a walk with
    /// no item limb leaves them for these bytes, their scripts taken as true:
    /// the roots a submit checks after the breach, and no other (both empty for
    /// a caller that checks none). Every proof
    /// the base's walk reached before the input that stopped it, that input's
    /// own source included: the first past the WORK or the MEMORY limb, or the
    /// first whose coin's ERA the door does not judge ([`era_decline`]); and
    /// every one it reached when none did, for a walk without the item limb ran
    /// such a body to its end.
    ///
    /// THE STATED EXCEPTION, what no static limb waits for: that walk REFUSED
    /// a body, no root asked, for a structural fault (a missing source, a false
    /// proof claim, the value rule) or a script the interpreter refuses, and at the interpreter's own
    /// memory limit it stopped with only the roots up to there. Such a body,
    /// past a static limb too, is answered by its limb, and the roots above
    /// ARE asked: were they not, a submit under the network's word would go on
    /// over proofs nobody checked.
    proven: Vec<String>,
    proven_sources: Vec<String>,
}

/// A source the static pass reads outputs of.
struct Source {
    /// Where each output lies in the body; none for one that does not lay out.
    outputs: Box<[usize]>,
    /// Past the item limb, what each output's lock counts, in the same order;
    /// not allocated before.
    kept: Box<[LockCounts]>,
    /// [`DoorIndex::path_trusted`], and whether that proof is below Genesis.
    proven: bool,
    pre_genesis: bool,
    /// Its root is on the list already.
    named: bool,
}

impl Source {
    /// `None`: the body does not hold it.
    fn read(beef_bytes: &[u8], index: &DoorIndex, txid: &Hash32) -> Option<Self> {
        let raw = index.raw(beef_bytes, txid)?;
        let start = index.txs.get(txid)?.offset;
        let mut outputs = output_offsets(raw).unwrap_or_default();
        for at in &mut outputs {
            *at += start;
        }
        Some(Self {
            outputs,
            kept: Box::default(),
            proven: index.path_trusted(txid),
            pre_genesis: index.pre_genesis.contains(txid),
            named: false,
        })
    }

    /// What `lock`, that of output `vout`, counts for the work limb and the
    /// script memory: read whole for its first spender past the item limb and
    /// kept for the others, whatever its length. The place IS the lock's (one
    /// array a source, one entry an output), so no lock is given another's.
    fn counts(&mut self, vout: usize, lock: &[u8], memory_limit: usize) -> WorkCounts {
        let bytes = lock.len() as u64;
        if self.kept.is_empty() {
            self.kept = vec![LockCounts::default(); self.outputs.len()].into();
        }
        if let Some(kept) = self.kept.get(vout).filter(|kept| kept.chunks > 0) {
            return WorkCounts {
                bytes,
                chunks: u64::from(kept.chunks),
                hashes: u64::from(kept.hashes),
                checks: u64::from(kept.checks),
            };
        }
        note_lock();
        let read = ItemCensus::of(lock, memory_limit).work();
        if let (Some(kept), Ok(chunks), Ok(hashes), Ok(checks)) = (
            self.kept.get_mut(vout),
            u32::try_from(read.chunks),
            u32::try_from(read.hashes),
            u32::try_from(read.checks),
        ) {
            *kept = LockCounts {
                chunks,
                hashes,
                checks,
            };
        }
        read
    }
}

/// A lock's [`WorkCounts`] as [`Source::counts`] keeps them. No chunks: not
/// read yet (or an empty lock, which costs nothing to read again). A count past
/// a word is not kept, and such a lock is read for each spender.
#[derive(Clone, Copy, Default)]
struct LockCounts {
    chunks: u32,
    hashes: u32,
    checks: u32,
}

/// What the kept counts hold is inside the frame's charge of an output, which
/// is three words for one: the offset and the counts beside it.
const _: () = assert!(
    std::mem::size_of::<usize>() + std::mem::size_of::<LockCounts>()
        <= DOOR_CHARGES.kept_output as usize
);

/// What the static pass has charged so far, over every reachable input.
struct Estimate {
    stats: WalkStats,
    frame_bytes: u64,
}

impl Estimate {
    /// One input's work and script memory, as the walk charges them before it
    /// parses either script; and the limb of the two this input is past.
    fn add(
        &mut self,
        unlocking: WorkCounts,
        locking: WorkCounts,
        tx_bytes: usize,
        budget: DoorBudget,
        input: impl Fn() -> String,
    ) -> Option<(DoorLimb, String)> {
        let stats = &mut self.stats;
        let bytes = unlocking.bytes.saturating_add(locking.bytes);
        let chunks = unlocking.chunks.saturating_add(locking.chunks);
        let hashes = unlocking.hashes.saturating_add(locking.hashes);
        let checks = unlocking.checks.saturating_add(locking.checks);
        let count = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        stats.script_bytes = stats.script_bytes.saturating_add(count(bytes));
        stats.hash_ops = stats.hash_ops.saturating_add(count(hashes));
        stats.sig_ops = stats.sig_ops.saturating_add(count(checks));
        stats.work_bytes = stats
            .work_bytes
            .saturating_add(bytes)
            .saturating_add(hashes.saturating_mul(budget.memory_limit as u64))
            .saturating_add(checks.saturating_mul((tx_bytes as u64).max(budget.sig_check_floor)));
        let held = self
            .frame_bytes
            .saturating_add(chunks.saturating_mul(SCRIPT_CHARGE_PER_CHUNK))
            .saturating_add(bytes.saturating_mul(SCRIPT_CHARGE_PER_BYTE));
        stats.memory_bytes = stats.memory_bytes.max(held);
        if held > budget.max_memory_bytes {
            Some((
                DoorLimb::Memory,
                format!(
                    "estimated memory {held} bytes exceeds the door memory budget of {} (the \
                     scripts of {}, before their parse)",
                    budget.max_memory_bytes,
                    input()
                ),
            ))
        } else if stats.work_bytes > budget.max_work_bytes {
            Some((
                DoorLimb::Work,
                format!(
                    "estimated work {} bytes exceeds the door budget of {} ({})",
                    stats.work_bytes,
                    budget.max_work_bytes,
                    input()
                ),
            ))
        } else {
            None
        }
    }
}

/// The item limb's charge ([`item_charge`]) of every input a walk from
/// `subject` can reach, summed in the walk's own order, against
/// [`DoorBudget::max_item_work`]. Beside it the work's charge and each input's
/// script memory, from the same census.
///
/// THE LIMB NAMED is the first one passed in that order, whoever asks (at one
/// input past more than one: the item limb, then the memory, then the work).
/// A coin's era is no static limb: it is never named here, and never ends the
/// pass.
///
/// WHERE THE PASS ENDS. `roots` false, for a caller that checks no root
/// ([`WalkTrace`] says which): at that first breach, and no list is made.
/// `roots` true: past the work or the memory limb there too, for a walk in
/// order stops there; past the item limb alone it reads on until such a walk
/// has stopped or every input was read, to learn which roots it asks.
///
/// THE PROOFS A BREACH LEAVES TO CHECK ([`OverLimb`]) are those a walk in this
/// order reaches before the first input past the WORK or the MEMORY limb, or
/// the first whose coin's ERA the door does not judge, that input's own source
/// included; and every one it reaches when no input is. The item limb adds none
/// and takes none away: no header is asked for because this pass read further
/// than a walk would, and no proof goes unasked because it stopped sooner (the
/// E592 fold's H1, read with the keeper's 2026-12-28 condition).
///
/// A PASS OF ITS OWN, before the walk and not beside `script_census`, so that
/// no fault hides a limb: a body past one ANYWHERE in the reachable walk is
/// answered by it, whatever the coin's era or a structural fault would have
/// stopped earlier. [`static_part`] says what is read before it.
///
/// Its own load: one step a chunk of each reachable script, no parse and no
/// copy. Up to a breach a lock of [`LONG_LOCK`] bytes or more is read once
/// however many inputs spend it, a shorter one each time, and each reading is
/// charged by the item limb. Past the item limb every lock is read once
/// ([`Source::counts`]). A source it cannot find or lay out is left to the
/// walk, which answers its own fault there.
fn reachable_estimate(
    beef_bytes: &[u8],
    index: &DoorIndex,
    subject: Hash32,
    trusted: &HashSet<Hash32>,
    budget: DoorBudget,
    frame_bytes: u64,
    roots: bool,
) -> Result<DoorEstimate, OverLimb> {
    let mut work = 0u64;
    let mut estimate = Estimate {
        stats: WalkStats {
            memory_bytes: frame_bytes,
            ..WalkStats::default()
        },
        frame_bytes,
    };
    let mut breach: Option<(DoorLimb, Hash32, String)> = None;
    let (mut proven, mut proven_sources) = (Vec::new(), Vec::new());
    // A walk in order has stopped: at the work or the memory limb, or at a
    // coin whose era the door does not judge. Neither list grows after it; and
    // neither is made at all for a caller that checks no root.
    let mut stopped = !roots;
    let mut sources: HashMap<Hash32, Source> = HashMap::new();
    let mut long_locks: HashMap<(Hash32, u32), ItemCensus> = HashMap::new();
    let mut seen = trusted.clone();
    let mut queue: Vec<Hash32> = vec![subject];
    'reach: while let Some(wire_txid) = queue.pop() {
        if !seen.insert(wire_txid) {
            continue;
        }
        // A proven transaction the walk reaches as a transaction: its root is
        // checked, but only one a walk in order met before its stop.
        if index.path_trusted(&wire_txid) {
            if !stopped {
                proven.push(display_hex(&wire_txid));
            }
            continue;
        }
        let Some(raw) = index.raw(beef_bytes, &wire_txid) else {
            continue;
        };
        let Some(tx) = Layout::of(raw) else { continue };
        for (vin, input) in tx.inputs.iter().enumerate() {
            let source = match sources.entry(input.prev) {
                Entry::Occupied(known) => known.into_mut(),
                Entry::Vacant(new) => match Source::read(beef_bytes, index, &input.prev) {
                    Some(source) => new.insert(source),
                    None => continue,
                },
            };
            queue.push(input.prev);
            let vout = input.vout as usize;
            let lock = source.outputs.get(vout);
            let Some((_, lock)) = lock.and_then(|at| output_at(beef_bytes, *at)) else {
                continue;
            };
            let unlocking = &raw[input.script.clone()];
            // The source's own root, the stopping input's included; then the
            // era, which the walk asks before any charge of the input.
            if !stopped {
                if source.proven && !source.named {
                    source.named = true;
                    proven_sources.push(display_hex(&input.prev));
                }
                stopped = era_decline(unlocking, lock, source.proven, source.pre_genesis).is_some();
            }
            note_input();
            let named = || format!("input {vin} of {}", display_hex(&wire_txid));
            let unlocking = ItemCensus::of(unlocking, budget.memory_limit);
            // The item limb is the answer already: what is left to learn is
            // where a walk in order stops.
            if breach.is_some() {
                let locking = source.counts(vout, lock, budget.memory_limit);
                let passed = estimate.add(unlocking.work(), locking, raw.len(), budget, named);
                stopped |= passed.is_some();
                if stopped {
                    break 'reach;
                }
                continue;
            }
            let read = || {
                note_lock();
                ItemCensus::of(lock, budget.memory_limit)
            };
            let locking = if lock.len() < LONG_LOCK {
                read()
            } else {
                *long_locks
                    .entry((input.prev, input.vout))
                    .or_insert_with(read)
            };
            let older = estimate.add(unlocking.work(), locking.work(), raw.len(), budget, named);
            stopped |= older.is_some();
            work = work
                .saturating_add(item_charge(&unlocking, &locking, budget.memory_limit))
                .saturating_add(digest_charge(
                    &unlocking,
                    &locking,
                    tx.inputs.len() + tx.outputs.len(),
                ));
            let passed = if work > budget.max_item_work {
                Some((
                    DoorLimb::Item,
                    format!(
                        "estimated item work {work} exceeds the door item budget of {} ({}: the \
                         opcodes that touch an item's bytes or the stack's depth)",
                        budget.max_item_work,
                        named()
                    ),
                ))
            } else {
                older
            };
            breach = passed.map(|(limb, what)| (limb, wire_txid, what));
            if breach.is_some() && stopped {
                break 'reach;
            }
        }
    }
    // A walk that ran to its end answers for what it reached AS A TRANSACTION
    // (`proven`): every non-trusted proven source was popped and named there,
    // and a source among `trusted` an earlier walk of the same submit answered
    // for. Only a walk that stopped leaves a proven source unreached as a
    // transaction, and names it by `proven_sources`.
    if !stopped {
        proven_sources.clear();
    }
    if let Some((limb, at, what)) = breach {
        return Err(OverLimb {
            limb,
            at,
            what,
            proven,
            proven_sources,
        });
    }
    Ok(DoorEstimate {
        stats: estimate.stats,
        item_work: work,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One raw transaction: `inputs` empty-script inputs, then outputs with
    /// the given scripts. Amended for bsv-rs 0.6.0 (lane L2-migrate-engine):
    /// a script's length was always the 3-byte `0xfd` form, which 0.6.0's
    /// parser and the door now refuse below 253 as the node does
    /// (`NonCanonicalVarInt`); it is written canonical, and the 300-byte
    /// script below still takes the 3-byte form.
    fn raw_tx(inputs: usize, scripts: &[&[u8]]) -> Vec<u8> {
        let mut raw = 1u32.to_le_bytes().to_vec();
        raw.push(inputs as u8);
        for i in 0..inputs {
            raw.extend_from_slice(&[i as u8; 32]);
            raw.extend_from_slice(&(i as u32).to_le_bytes());
            raw.push(0);
            raw.extend_from_slice(&u32::MAX.to_le_bytes());
        }
        raw.push(scripts.len() as u8);
        for (i, script) in scripts.iter().enumerate() {
            raw.extend_from_slice(&(1000 + i as u64).to_le_bytes());
            raw.extend(bsv_rs::primitives::to_var_int(script.len() as u64));
            raw.extend_from_slice(script);
        }
        raw.extend_from_slice(&7u32.to_le_bytes());
        raw
    }

    /// The door's own reading of a raw transaction agrees with the SDK's, and
    /// a source's output is found by its offset.
    #[test]
    fn e585_d1_the_layout_reads_what_the_sdk_parses() {
        let big = vec![0x6a; 300];
        let raw = raw_tx(3, &[&[0x51], &big, &[]]);
        let sdk = bsv_rs::transaction::Transaction::from_binary(&raw).expect("the SDK parses it");
        let layout = Layout::of(&raw).expect("the door lays it out");
        assert_eq!(layout.version, sdk.version);
        assert_eq!(layout.lock_time, sdk.lock_time);
        assert_eq!(layout.inputs.len(), sdk.inputs.len());
        for (ours, theirs) in layout.inputs.iter().zip(&sdk.inputs) {
            assert_eq!(Some(display_hex(&ours.prev)), theirs.source_txid);
            assert_eq!(ours.vout, theirs.source_output_index);
            assert_eq!(ours.sequence, theirs.sequence);
        }
        let offsets = output_offsets(&raw).expect("the outputs are located");
        assert_eq!(offsets.len(), sdk.outputs.len());
        for ((ours, theirs), at) in layout.outputs.iter().zip(&sdk.outputs).zip(offsets.iter()) {
            assert_eq!(Some(ours.satoshis), theirs.satoshis);
            assert_eq!(raw[ours.script.clone()], theirs.locking_script.to_binary());
            let (satoshis, script) = output_at(&raw, *at).expect("the output is read in place");
            assert_eq!(satoshis, ours.satoshis);
            assert_eq!(script, &raw[ours.script.clone()]);
        }
        // Bytes cut short or carrying more than a transaction are no layout.
        assert!(Layout::of(&raw[..raw.len() - 1]).is_none());
        let mut longer = raw.clone();
        longer.push(0);
        assert!(Layout::of(&longer).is_none());
    }

    /// `n` transactions of exactly 64 bytes in a chain, each carried by a BUMP
    /// its entry does not name (`named`: the last names that BUMP), under an
    /// unproven subject.
    fn chain_of_64s(n: usize, named: Option<u8>) -> (Vec<u8>, String) {
        use bsv_rs::primitives::{sha256d, to_var_int};
        let one = |prev: Hash32, lock: &[u8]| {
            let mut raw = 2u32.to_le_bytes().to_vec();
            raw.push(1);
            raw.extend_from_slice(&prev);
            raw.extend_from_slice(&[0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 1]);
            raw.extend_from_slice(&1_000u64.to_le_bytes());
            raw.push(lock.len() as u8);
            raw.extend_from_slice(lock);
            raw.extend_from_slice(&[0; 4]);
            raw
        };
        let mut txs = vec![one([0xaa; 32], &[0x51])];
        for _ in 0..n {
            txs.push(one(sha256d(txs.last().expect("one")), &[0x51; 4]));
        }
        assert_eq!(txs[1].len(), AMBIGUOUS_MERKLE_LEAF_LEN);
        let subject = one(sha256d(txs.last().expect("one")), &[0x51]);
        let mut body = vec![0x01, 0x00, 0xbe, 0xef];
        body.extend(to_var_int(txs.len() as u64));
        for tx in &txs {
            body.extend(to_var_int(800_000));
            body.extend_from_slice(&[1, 1, 0, 2]);
            body.extend_from_slice(&sha256d(tx));
        }
        body.extend(to_var_int(txs.len() as u64 + 1));
        for (i, tx) in txs.iter().enumerate() {
            body.extend_from_slice(tx);
            match named {
                Some(at) if i == n => body.extend_from_slice(&[1, at]),
                _ if i == 0 => body.extend_from_slice(&[1, 0]),
                _ => body.push(0),
            }
        }
        body.extend_from_slice(&subject);
        body.push(0);
        (body, display_hex(&sha256d(&subject)))
    }

    /// A subject over `locks`, one proven source an entry, and over the same
    /// coins again by `again` waiting acts that each spend them all.
    fn over_locks(sources: &[&[&[u8]]], again: usize) -> (Vec<u8>, String) {
        use bsv_rs::primitives::{sha256d, to_var_int};
        let raw = |tag: u32, prevs: &[(Hash32, u32)], locks: &[&[u8]]| {
            let mut raw = 2u32.to_le_bytes().to_vec();
            raw.extend(to_var_int(prevs.len() as u64));
            for (prev, vout) in prevs {
                raw.extend_from_slice(prev);
                raw.extend_from_slice(&vout.to_le_bytes());
                raw.extend_from_slice(&[0, 0xff, 0xff, 0xff, 0xff]);
            }
            raw.extend(to_var_int(locks.len() as u64));
            for lock in locks {
                raw.extend_from_slice(&1_000u64.to_le_bytes());
                raw.extend(to_var_int(lock.len() as u64));
                raw.extend_from_slice(lock);
            }
            raw.extend_from_slice(&tag.to_le_bytes());
            raw
        };
        let proven: Vec<_> = sources
            .iter()
            .zip(0u32..)
            .map(|(locks, tag)| raw(tag, &[([0xaa; 32], tag)], locks))
            .collect();
        let coins: Vec<(Hash32, u32)> = proven
            .iter()
            .zip(sources)
            .flat_map(|(tx, locks)| {
                let id = sha256d(tx);
                (0..locks.len() as u32).map(move |vout| (id, vout))
            })
            .collect();
        let acts: Vec<_> = (0..again as u32)
            .map(|tag| raw(tag, &coins, &[&[0x51]]))
            .collect();
        let prevs: Vec<_> = coins
            .iter()
            .copied()
            .chain(acts.iter().map(|act| (sha256d(act), 0)))
            .collect();
        let subject = raw(0, &prevs, &[&[0x51]]);
        let mut body = vec![0x01, 0x00, 0xbe, 0xef];
        body.extend(to_var_int(proven.len() as u64));
        for tx in &proven {
            body.extend(to_var_int(800_000));
            body.extend_from_slice(&[1, 1, 0, 2]);
            body.extend_from_slice(&sha256d(tx));
        }
        body.extend(to_var_int((proven.len() + acts.len() + 1) as u64));
        for (tx, at) in proven.iter().zip(0u8..) {
            body.extend_from_slice(tx);
            body.extend_from_slice(&[1, at]);
        }
        for tx in acts.iter().chain([&subject]) {
            body.extend_from_slice(tx);
            body.push(0);
        }
        (body, display_hex(&sha256d(&subject)))
    }

    /// A lock past the item limb by itself, inside the others.
    fn item_lock() -> Vec<u8> {
        use bsv_rs::script::op::{OP_0, OP_1, OP_CAT, OP_DROP, OP_NOT};
        [vec![OP_0, OP_CAT], [OP_1, OP_NOT, OP_DROP].repeat(3_000)].concat()
    }

    /// `(inputs charged, locks read)` by the static passes `run` makes.
    fn charged(run: impl FnOnce()) -> (usize, usize) {
        CHARGED.with(|n| n.set((0, 0)));
        run();
        CHARGED.with(std::cell::Cell::get)
    }

    /// THE DOOR A STRANGER REACHES PAYS ONLY FOR WHAT IT USES: with no trace
    /// taken, no input is read past the first static breach, whichever limb it
    /// is; a caller that checks roots reads on past an item breach alone.
    #[test]
    fn item_the_pass_of_a_caller_that_checks_no_root_ends_at_the_first_breach() {
        use bsv_rs::script::op::{OP_1, OP_NOP, OP_SHA256};
        let work = vec![OP_SHA256; 600];
        let memory = vec![OP_NOP; 120_000];
        let one: &[u8] = &[OP_1];
        for (name, first, limb, long) in [
            ("item", item_lock(), DoorLimb::Item, 13),
            ("work", work, DoorLimb::Work, 1),
            ("memory", memory, DoorLimb::Memory, 1),
        ] {
            let (body, subject) = over_locks(&[&[&first], &[one; 12]], 0);
            let past = |answer: Result<DoorEstimate, EngineError>| match answer {
                Err(EngineError::ScriptWalkOverBudget { limb: named, .. }) => {
                    assert_eq!(named, limb, "{name}");
                }
                other => panic!("{name}: {other:?}"),
            };
            let budget = DoorBudget::DEFAULT;
            let read = charged(|| past(estimate(&body, &subject, budget)));
            assert_eq!(read, (1, 1), "{name}: the estimate before a deferral");
            let read = charged(|| past(walk(&body, &subject, budget)));
            assert_eq!(read, (1, 1), "{name}: the gated door's walk");
            let mut trace = WalkTrace::default();
            let trusted = HashSet::new();
            let read = charged(|| {
                past(walk_trusting(
                    &body,
                    &subject,
                    budget,
                    &trusted,
                    Some(&mut trace),
                ));
            });
            assert_eq!(read.0, long, "{name}: a caller that checks roots");
            assert!(!trace.proven_sources.is_empty() || !trace.proven.is_empty());
        }
    }

    /// ONE STATIC PART A CALL: a walk to its end that answers its item figure
    /// reads and charges what the estimate alone does, once.
    #[cfg(feature = "memory-storage")]
    #[test]
    fn item_a_walk_answers_its_item_figure_from_its_one_static_part() {
        use bsv_rs::script::op::OP_1;
        let one: &[u8] = &[OP_1];
        let (body, subject) = over_locks(&[&[one; 3]], 0);
        let engine = crate::builder::EngineBuilder::new(Box::new(
            crate::storage::memory::MemoryStorage::new(),
        ))
        .build();
        let mut figures = Vec::new();
        let read = charged(|| {
            figures.push(engine.door_estimate(&body, &subject).expect("inside"));
        });
        assert_eq!(read, (3, 3), "the static part alone");
        let walked = charged(|| {
            figures.push(
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .expect("a runtime")
                    .block_on(engine.verify_scripts_only_with_estimate(&body, &subject))
                    .expect("walked"),
            );
        });
        assert_eq!(walked, read, "the walk's");
        assert!(figures[1].stats.subject_judged);
        assert_eq!(figures[1].item_work, figures[0].item_work);
    }

    /// PAST THE ITEM LIMB EACH LOCK IS READ ONCE, whatever its length and
    /// however many inputs spend it.
    #[test]
    fn item_past_the_item_limb_a_lock_is_read_once_for_all_its_spenders() {
        use bsv_rs::script::op::{OP_1, OP_NOP};
        let item = item_lock();
        let short = vec![OP_NOP; 200];
        for acts in [1usize, 5, 25] {
            let (body, subject) =
                over_locks(&[&[&item], &[&short, &[OP_1]], &[&[OP_1], &short]], acts);
            let mut trace = WalkTrace::default();
            let read = charged(|| {
                let answer = walk_trusting(
                    &body,
                    &subject,
                    DoorBudget::DEFAULT,
                    &HashSet::new(),
                    Some(&mut trace),
                );
                assert!(answer.is_err(), "past the item limb");
            });
            // Every input: the subject's five coins and its acts, the acts' five
            // each. The first is the breach; then its lock once more, the four
            // others, and the acts' own outputs.
            assert_eq!(read, (5 + acts + 5 * acts, 1 + 5 + acts), "{acts} acts");
        }
    }

    /// A KEPT COUNT IS THE LOCK'S IT WAS READ FROM: different locks at one
    /// output of two sources, and at two outputs of one, each answer their own
    /// census, the first time and every other; an empty lock and one whose
    /// checks are past what is kept too.
    #[test]
    fn item_a_kept_count_is_never_another_locks() {
        use bsv_rs::script::op::{OP_CHECKMULTISIG, OP_CHECKSIG, OP_NOP, OP_SHA256};
        let locks: [[Vec<u8>; 3]; 2] = [
            [vec![OP_SHA256; 3], vec![], vec![OP_CHECKSIG; 70]],
            [vec![OP_NOP; 40], vec![OP_CHECKMULTISIG], vec![OP_SHA256; 9]],
        ];
        for limit in [DoorBudget::DEFAULT.memory_limit, usize::MAX] {
            let slices: Vec<Vec<&[u8]>> = locks
                .iter()
                .map(|of| of.iter().map(Vec::as_slice).collect())
                .collect();
            let (body, _) = over_locks(&[&slices[0], &slices[1]], 0);
            let index = DoorIndex::read(&body).expect("the body reads");
            let mut sources: Vec<(Source, &[Vec<u8>; 3])> = index
                .txs
                .keys()
                .filter(|txid| index.path_trusted(txid))
                .map(|txid| {
                    let source = Source::read(&body, &index, txid).expect("held");
                    let first = output_at(&body, source.outputs[0]).expect("in place").1;
                    let of = locks.iter().find(|of| of[0] == first).expect("its locks");
                    (source, of)
                })
                .collect();
            assert_eq!(sources.len(), 2);
            for _ in 0..3 {
                for vout in 0..3 {
                    for (source, of) in &mut sources {
                        let lock = output_at(&body, source.outputs[vout]).expect("in place").1;
                        assert_eq!(lock, of[vout]);
                        assert_eq!(
                            source.counts(vout, lock, limit),
                            ItemCensus::of(lock, limit).work()
                        );
                    }
                }
            }
        }
    }

    /// THE CLAIM QUESTION IS ANSWERED ONCE A WALK (lane DOOR-ITEM-LIMB-FOLD-2):
    /// each 64-byte transaction a BUMP carries made the walk read the whole
    /// body again. The passes over the body are counted, and do not grow with
    /// the number of such transactions, whether an entry names a BUMP or not.
    #[test]
    fn item_the_walk_reads_the_body_once_whatever_its_64_byte_transactions() {
        let passes = |n: usize, named: Option<u8>| {
            let (body, subject) = chain_of_64s(n, named);
            PASSES.with(|p| p.set(0));
            let verdict = walk(&body, &subject, DoorBudget::DEFAULT);
            (PASSES.with(std::cell::Cell::get), verdict)
        };
        for n in [50, 100, 200] {
            let (read, verdict) = passes(n, None);
            assert_eq!(verdict.expect("valid").stats.inputs_executed, n + 1);
            assert_eq!(read, 1, "{n}: no entry names a BUMP");
            // The last names its own BUMP: judged as unproven, as before.
            let (read, verdict) = passes(n, Some(n as u8));
            assert_eq!(verdict.expect("valid").stats.inputs_executed, n + 1);
            assert_eq!(read, 2, "{n}: one names its own");
            // It names another's: the bad proof claim, in its words.
            let (read, verdict) = passes(n, Some(3));
            match verdict {
                Err(EngineError::ScriptWalkInconclusive { reason, .. }) => {
                    assert!(reason.contains("its entry names BUMP 3, which"), "{reason}");
                }
                other => panic!("{other:?}"),
            }
            assert_eq!(read, 2, "{n}: one names another's");
        }
        let started = std::time::Instant::now();
        let (read, verdict) = passes(4_000, None);
        let took = started.elapsed();
        assert!(verdict.is_ok() && read == 1);
        println!("4,000 of 64 bytes: {took:?}");
        assert!(took.as_secs() < 1, "{took:?}");
    }

    /// [`take_true_claims`] against bsv-rs's own stream, asked once a claim as
    /// the walk asked it before: bodies in each frame whose 64-byte entries
    /// name any BUMP, with a BUMP of several leaves, a duplicate leaf, a hash
    /// at a higher level, and a transaction two BUMPs carry.
    #[test]
    fn item_the_one_pass_answers_each_claim_as_the_stream_does() {
        use bsv_rs::primitives::{sha256d, to_var_int};
        fn asked(body: &[u8], txid: &Hash32) -> Option<u64> {
            let (mut carrying, mut position, mut named) = (Vec::new(), 0u64, None);
            let mut claims = ClaimAsWritten::new();
            let mut stream = BeefStream::new(body);
            loop {
                let before = stream.offset();
                let Ok(Some(element)) = stream.next_element() else {
                    break;
                };
                let claim = claims.of(body, stream.version(), before, &element);
                match element {
                    Element::Bump(bump) => {
                        if bump.proven().any(|h| h == txid) {
                            carrying.push(position);
                        }
                        position += 1;
                    }
                    Element::Tx { txid: id, .. } if id == *txid => named = claim,
                    _ => {}
                }
            }
            named.filter(|n| !carrying.contains(n))
        }
        let mut seed = 0x5eed_u64;
        let mut roll = |n: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) % n
        };
        let (mut kept, mut cleared) = (0, 0);
        for round in 0..400u32 {
            let txs: Vec<Vec<u8>> = (0..4u32)
                .map(|i| {
                    let mut raw = raw_tx(1, &[&[0x51; 4]]);
                    raw[5..9].copy_from_slice(&(round * 4 + i).to_le_bytes());
                    raw
                })
                .collect();
            let ids: Vec<Hash32> = txs.iter().map(|raw| sha256d(raw)).collect();
            assert_eq!(txs[0].len(), AMBIGUOUS_MERKLE_LEAF_LEN);
            // BUMP 0 carries 0 and 1; BUMP 1 carries 1 (again) beside a
            // duplicate; BUMP 2 carries 2 and holds 3 at level 1 alone; BUMP 3
            // carries 3.
            let mut bumps = Vec::new();
            let mut bump = |levels: &[Vec<(u8, u8, Option<&Hash32>)>]| {
                bumps.extend(to_var_int(800_000));
                bumps.push(levels.len() as u8);
                for level in levels {
                    bumps.push(level.len() as u8);
                    for (offset, flag, hash) in level {
                        bumps.extend_from_slice(&[*offset, *flag]);
                        bumps.extend_from_slice(hash.map_or(&[][..], |h| &h[..]));
                    }
                }
            };
            bump(&[vec![(0, 2, Some(&ids[0])), (1, 2, Some(&ids[1]))]]);
            bump(&[vec![(0, 2, Some(&ids[1])), (1, 1, None)]]);
            bump(&[
                vec![(0, 2, Some(&ids[2])), (1, 0, Some(&[7; 32]))],
                vec![(1, 0, Some(&ids[3]))],
            ]);
            bump(&[vec![(0, 2, Some(&ids[3]))]]);
            let v1 = roll(2) == 0;
            let mut body = Vec::new();
            if roll(2) == 0 {
                body.extend_from_slice(&[1, 1, 1, 1]);
                body.extend_from_slice(&ids[3]);
            }
            body.extend_from_slice(if v1 {
                &[0x01, 0x00, 0xbe, 0xef]
            } else {
                &[0x02, 0x00, 0xbe, 0xef]
            });
            body.push(4);
            body.append(&mut bumps);
            body.push(4);
            for raw in &txs {
                let claim = match roll(5) {
                    4 => vec![0],
                    named => vec![1, named as u8],
                };
                if v1 {
                    body.extend_from_slice(raw);
                    body.extend(claim);
                } else {
                    body.extend(claim);
                    body.extend_from_slice(raw);
                }
            }
            let index = DoorIndex::read(&body).expect("the stream reads it");
            for id in &ids {
                let one = asked(&body, id);
                assert_eq!(index.misnamed.get(id).copied(), one, "round {round}");
                kept += usize::from(one.is_some());
                cleared += usize::from(one.is_none());
            }
        }
        assert!(kept > 400 && cleared > 400, "{kept} false, {cleared} not");
    }

    /// THE VARINT IS BSV-RS'S (0.6.0, lane L2-migrate-engine): the door
    /// reads a length as the node does (bitcoin-sv@6504a3af
    /// `src/serialize.h:315-340`, through bsv-rs's `from_var_int`), so a
    /// length written wider than it needs is no layout, as it is no
    /// transaction to the SDK.
    #[test]
    fn migrate_060_a_wide_length_is_no_layout() {
        let raw = raw_tx(1, &[&[0x51]]);
        assert!(Layout::of(&raw).is_some());
        // The one output's script length, `01`, sits just before its byte.
        let at = raw.len() - 4 - 2;
        assert_eq!(&raw[at..at + 2], &[0x01, 0x51]);
        let mut wide = raw[..at].to_vec();
        wide.extend_from_slice(&[0xfd, 0x01, 0x00, 0x51]);
        wide.extend_from_slice(&raw[raw.len() - 4..]);
        assert!(bsv_rs::transaction::Transaction::from_binary(&wide).is_err());
        assert!(Layout::of(&wide).is_none());
        assert!(output_offsets(&wide).is_none());
    }

    /// THE INDEX: an entry per raw transaction and one per txid a BUMP
    /// carries, whatever the transactions weigh; and each transaction is
    /// found again where the index says, in the caller's bytes.
    #[test]
    fn e585_d1_the_index_is_an_entry_per_element() {
        use bsv_rs::transaction::{Beef, MerklePath, MerklePathLeaf};
        let fat = vec![0x6a; 60_000];
        let mut beef = Beef::new();
        let mut txids = Vec::new();
        for i in 0..1000u32 {
            let mut script = i.to_le_bytes().to_vec();
            if i % 100 == 0 {
                script.extend_from_slice(&fat);
            }
            let raw = raw_tx(1, &[&script]);
            let txid = bsv_rs::transaction::Transaction::from_binary(&raw)
                .expect("a transaction")
                .id();
            if i % 2 == 0 {
                let bump = MerklePath::new(
                    800_000 + i,
                    vec![vec![MerklePathLeaf::new_txid(0, txid.clone())]],
                )
                .expect("a one-leaf BUMP");
                let at = beef.merge_bump(bump);
                beef.merge_raw_tx(raw, Some(at));
            } else {
                beef.merge_raw_tx(raw, None);
            }
            txids.push(txid);
        }
        let body = beef.to_binary();
        let index = DoorIndex::read(&body).expect("the stream reads it");
        assert_eq!(index.txs.len(), 1000);
        assert_eq!(index.proven.len(), 500);
        for txid in &txids {
            let mut wire: Hash32 = bsv_rs::primitives::from_hex(txid)
                .expect("hex")
                .try_into()
                .expect("32 bytes");
            wire.reverse();
            let raw = index.raw(&body, &wire).expect("the transaction is indexed");
            let found = bsv_rs::transaction::Transaction::from_binary(raw)
                .expect("the bytes at the index's place are the transaction")
                .id();
            assert_eq!(&found, txid);
        }
        let elements = 1500;
        let held = index.heap_bytes();
        println!(
            "e585_d1 index: body {} bytes, {elements} elements (1000 transactions, 500 BUMPs), \
             the index {held} bytes = {} per element",
            body.len(),
            held / elements
        );
        assert!(
            held <= elements * 128,
            "the index holds {held} bytes for {elements} elements"
        );
    }

    /// THE SIZING READ FOLLOWS EVERY FRAME THE STREAM READS (the doors lens
    /// E585-D12-L3). The memory limb is charged by a second reader of the
    /// frame; a frame the stream reads and that reader does not would be
    /// walked unestimated. Over a body in its three frames (V1, V2 with a
    /// txid-only entry, atomic), every cut of it and three changes of every
    /// byte: whenever the stream reads the bytes, the sizing read followed
    /// them to their end.
    #[test]
    fn e585f_l3_the_sizing_follows_every_frame_the_stream_reads() {
        use bsv_rs::transaction::{Beef, MerklePath, MerklePathLeaf, Transaction, BEEF_V1};
        let build = |version: Option<u32>| {
            let mut beef = version.map_or_else(Beef::new, Beef::with_version);
            let proven = raw_tx(1, &[&[0x51], &[0x52, 0x53]]);
            let proven_txid = Transaction::from_binary(&proven).expect("a tx").id();
            let bump = MerklePath::new(
                800_000,
                vec![
                    vec![
                        MerklePathLeaf::new_txid(2, proven_txid.clone()),
                        MerklePathLeaf::new_duplicate(3),
                    ],
                    vec![MerklePathLeaf::new(0, "11".repeat(32))],
                ],
            )
            .expect("a BUMP of two levels");
            let at = beef.merge_bump(bump);
            beef.merge_raw_tx(proven, Some(at));
            beef.merge_raw_tx(raw_tx(2, &[&[0x6a; 70], &[]]), None);
            let last = raw_tx(3, &[&[0x51]]);
            let last_txid = Transaction::from_binary(&last).expect("a tx").id();
            beef.merge_raw_tx(last, None);
            (beef, proven_txid, last_txid)
        };
        let (mut v2, proven_txid, last_txid) = build(None);
        let atomic = v2.to_binary_atomic(&last_txid).expect("atomic");
        let plain = v2.to_binary();
        v2.make_txid_only(&proven_txid);
        let with_stub = v2.to_binary();
        let v1 = build(Some(BEEF_V1)).0.to_binary();

        let (mut read, mut refused) = (0usize, 0usize);
        let mut check = |bytes: &[u8]| {
            let followed = stream_sizing::estimate(bytes, &DOOR_CHARGES, u64::MAX);
            assert_eq!(followed.over_at, None);
            if DoorIndex::read(bytes).is_ok() {
                read += 1;
                assert!(
                    followed.read && followed.bytes > 0,
                    "the stream reads {} and the sizing read does not: {followed:?}",
                    bsv_rs::primitives::to_hex(bytes)
                );
            } else {
                refused += 1;
            }
        };
        for body in [&plain, &with_stub, &atomic, &v1] {
            check(body);
            for cut in 0..body.len() {
                check(&body[..cut]);
            }
            for at in 0..body.len() {
                for flip in [0x01u8, 0x80, 0xff] {
                    let mut changed = body.clone();
                    changed[at] ^= flip;
                    check(&changed);
                }
            }
        }
        println!("e585f_l3 sizing: {read} bodies the stream reads, {refused} it refuses");
        assert!(
            read >= 500 && refused >= 500,
            "{read} read, {refused} refused"
        );
    }

    /// ONE ADMISSION RULE (the delta lens E585-D12-DELTA-N1), the door's and
    /// the census's: a frame followed within the limit is `Open`, one past it
    /// `Over`, one the sizing read did not follow `Unfollowed`.
    #[test]
    fn e585f2_n1_the_admission_rule() {
        use stream_sizing::Admission;
        let body = {
            let mut beef = bsv_rs::transaction::Beef::new();
            beef.merge_raw_tx(raw_tx(1, &[&[0x51]]), None);
            beef.to_binary()
        };
        let at = |bytes: &[u8], limit| stream_sizing::estimate(bytes, &DOOR_CHARGES, limit);
        assert_eq!(at(&body, u64::MAX).admission(), Admission::Open);
        assert_eq!(at(&body, 1).admission(), Admission::Over);
        assert_eq!(
            at(&body[..body.len() - 1], u64::MAX).admission(),
            Admission::Unfollowed
        );
        // The door answers an unfollowed frame the stream refuses with the
        // stream's own refusal, as before the rule.
        assert!(matches!(
            walk(&body[..body.len() - 1], "00", DoorBudget::DEFAULT),
            Err(EngineError::BeefParseError(_))
        ));
    }

    /// THE CHUNK COUNT IS THE SDK'S (the delta lens E585-D12-DELTA-M1). The
    /// memory limb charges an input's scripts by their chunk count before
    /// either is parsed; the count is a second reader of the script, so it is
    /// held equal to bsv-rs's own parse over every edge the parser has (each
    /// push width cut short, an `OP_RETURN` inside and outside a conditional,
    /// an `OP_ENDIF` with no `OP_IF`) and 20,000 random scripts biased toward
    /// those bytes. Re-run at every bsv-rs bump.
    /// The E592 lens fold, H1: the door's static push-only read is the SDK's
    /// own (`Script::is_push_only`, which `Spend::validate` asks first), over
    /// every one- and two-byte script and pseudo-random scripts with cut-short
    /// pushes. Re-proven at every bsv-rs bump.
    #[test]
    fn e592f_h1_push_only_is_the_sdks() {
        let mut scripts: Vec<Vec<u8>> = Vec::new();
        for a in 0..=255u8 {
            scripts.push(vec![a]);
            for b in 0..=255u8 {
                scripts.push(vec![a, b]);
            }
        }
        // A declared push length far past the script's end (LOCK-0815).
        scripts.push(vec![0x4e, 0xff, 0xff, 0xff, 0xff]);
        scripts.push(vec![0x4e, 0xff, 0xff, 0xff, 0xff, 0x51, 0xac]);
        scripts.push(vec![0x51, 0x4e, 0xfe, 0xff, 0xff, 0xff, 0x6a, 0x51]);
        scripts.push(vec![0x4d, 0xff, 0xff, 0xac]);
        scripts.push(vec![0x4c, 0xff, 0xac]);
        let mut seed: u64 = 0x5eed_e592;
        for _ in 0..20_000 {
            let mut script = Vec::new();
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            for _ in 0..(seed >> 58) as usize {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                // mostly pushes, sometimes an opcode past OP_16
                let byte = if seed.is_multiple_of(7) {
                    (seed >> 40) as u8
                } else {
                    ((seed >> 40) % 0x61) as u8
                };
                script.push(byte);
            }
            scripts.push(script);
        }
        for script in &scripts {
            let sdk = Script::from_binary(script).map(|s| s.is_push_only());
            if let Ok(sdk) = sdk {
                assert_eq!(push_only(script), sdk, "{}", hex::encode(script));
            }
        }
    }

    #[test]
    fn e585f2_m1_the_chunk_count_is_the_sdks() {
        use bsv_rs::script::op::*;
        let sdk = |bytes: &[u8]| {
            Script::from_binary(bytes)
                .expect("any bytes are a script")
                .chunks()
                .len() as u64
        };
        let mut edges: Vec<Vec<u8>> = vec![
            vec![],
            vec![OP_NOP; 10],
            vec![0x4b],
            vec![0x05, 1, 2],
            vec![OP_PUSHDATA1],
            vec![OP_PUSHDATA1, 9, 1],
            vec![OP_PUSHDATA2, 0x01],
            vec![OP_PUSHDATA2, 0x02, 0x00, 7, 7, OP_1],
            vec![OP_PUSHDATA4, 1, 0, 0],
            vec![OP_PUSHDATA4, 1, 0, 0, 0, 9, OP_2],
            vec![OP_1, OP_RETURN, OP_1, 0x05, OP_2],
            vec![OP_RETURN],
            vec![OP_IF, OP_RETURN, OP_ENDIF, OP_1],
            vec![
                OP_NOTIF, OP_VERIF, OP_ENDIF, OP_RETURN, OP_1, OP_ENDIF, OP_RETURN, 1, 2,
            ],
            vec![OP_ENDIF, OP_ENDIF, OP_RETURN, 0x01],
            vec![OP_VERNOTIF, OP_ENDIF, OP_RETURN],
            // A declared push length far past the script's end (LOCK-0815):
            // one chunk holding what is there, as the SDK cuts it.
            vec![OP_PUSHDATA4, 0xff, 0xff, 0xff, 0xff],
            vec![OP_PUSHDATA4, 0xff, 0xff, 0xff, 0xff, OP_1, OP_2],
            vec![OP_PUSHDATA4, 0xff, 0xff, 0xff, 0x7f, OP_1],
            vec![OP_1, OP_PUSHDATA4, 0xfe, 0xff, 0xff, 0xff, OP_RETURN, OP_1],
            vec![OP_PUSHDATA2, 0xff, 0xff, OP_1],
            vec![OP_PUSHDATA1, 0xff, OP_1],
        ];
        let interesting = [
            0x00,
            0x01,
            0x02,
            0x4b,
            OP_PUSHDATA1,
            OP_PUSHDATA2,
            OP_PUSHDATA4,
            OP_RETURN,
            OP_IF,
            OP_NOTIF,
            OP_VERIF,
            OP_VERNOTIF,
            OP_ENDIF,
            OP_NOP,
            OP_1,
            0xff,
        ];
        let mut seed: u64 = 0x5eed_e585;
        let mut next = || {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) as usize
        };
        for _ in 0..20_000 {
            let len = next() % 40;
            let script: Vec<u8> = (0..len)
                .map(|_| {
                    let r = next();
                    if r % 3 == 0 {
                        (r >> 8) as u8
                    } else {
                        interesting[(r >> 8) % interesting.len()]
                    }
                })
                .collect();
            edges.push(script);
        }
        for script in &edges {
            assert_eq!(
                chunk_count(script),
                sdk(script),
                "{}",
                bsv_rs::primitives::to_hex(script)
            );
        }
        // The charge: a chunk and a byte of each script, both scripts.
        assert_eq!(
            script_parse_charge(&[OP_1], &[OP_NOP, OP_NOP]),
            3 * SCRIPT_CHARGE_PER_CHUNK + 3 * SCRIPT_CHARGE_PER_BYTE
        );
    }

    /// The door's charges, against the sizes they are derived from: a change
    /// of the SDK's element or of the door's own records is seen here.
    #[test]
    fn e585f_l3_the_charges_are_derived_from_the_sizes() {
        use bsv_rs::transaction::beef_stream::{InputRef, Leaf, OutputRef};
        use std::mem::size_of;
        // A growing buffer holds its old and its new allocation while it
        // moves (3x its contents); a table of buckets of `b` bytes and a
        // control byte holds up to 16/7 buckets an entry, and three such
        // tables' worth while it doubles.
        let grown = |bytes: usize| 3 * bytes as u64;
        let table = |bucket: usize| (3 * 8 * (bucket + 1)).div_ceil(7) as u64;
        assert_eq!(size_of::<Leaf>(), 56);
        assert_eq!(grown(size_of::<InputRef>()), StreamCharges::STREAM.tx_input);
        assert_eq!(
            grown(size_of::<OutputRef>()),
            StreamCharges::STREAM.tx_output
        );
        assert_eq!(table(size_of::<(Hash32, Place)>()), 168);
        assert_eq!(table(size_of::<Hash32>()), 114);
        assert_eq!(table(size_of::<(Hash32, Box<[usize]>)>()), 168);
        assert_eq!(DOOR_CHARGES.kept_tx, 168 + 114 + 168);
        // The static pass holds a wider bucket a source ([`Source`]) while the
        // index has long done growing, and its `seen` and its sources do not
        // grow at one moment: inside the same charge.
        let settled = |bucket: usize| (16 * (bucket + 1)).div_ceil(7) as u64;
        let index = settled(size_of::<(Hash32, Place)>());
        let (seen, source) = (size_of::<Hash32>(), size_of::<(Hash32, Source)>());
        assert!(index + settled(seen) + table(source) <= DOOR_CHARGES.kept_tx);
        assert!(index + table(seen) + settled(source) <= DOOR_CHARGES.kept_tx);
        assert_eq!(DOOR_CHARGES.kept_proven, 114);
        assert_eq!(DOOR_CHARGES.kept_pre_genesis_proven, 114);
        assert_eq!(DOOR_CHARGES.kept_input, grown(size_of::<Hash32>()));
        assert_eq!(DOOR_CHARGES.kept_output, grown(size_of::<usize>()));
        assert_eq!(
            DOOR_CHARGES.tx_input,
            grown(size_of::<InputAt>()) + grown(size_of::<TxInput>())
        );
        assert_eq!(
            DOOR_CHARGES.tx_output,
            grown(size_of::<OutputAt>()) + grown(size_of::<TxOutput>())
        );
    }

    /// THE CLAIM AS WRITTEN IS THE SDK'S (bsv-rs 0.8.16): over bodies in the
    /// three frames (V1, V2 with txid-only entries, atomic), with none, one or
    /// two BUMPs, entries of 64, 65 and 69 bytes and every kind of claim (none,
    /// the BUMP that carries it, one that does not, an index past the list,
    /// one written in a three-byte varint), the index [`ClaimAsWritten`]
    /// reads for every raw entry, through the held-bytes fold and through the
    /// stream, is `BeefTx::bump_index_as_written` of the SDK's parse of the
    /// same bytes, and never [`CLAIM_NOT_PLACED`].
    #[test]
    fn lock0816_the_claim_as_written_is_the_sdks() {
        use bsv_rs::transaction::{Beef, MerklePath, MerklePathLeaf, Transaction, BEEF_V1};
        let raw = |tag: u8, lock_len: usize, outputs: usize| -> Vec<u8> {
            let mut raw = 1u32.to_le_bytes().to_vec();
            raw.push(1);
            raw.extend_from_slice(&[tag; 32]);
            raw.extend_from_slice(&0u32.to_le_bytes());
            raw.push(0);
            raw.extend_from_slice(&u32::MAX.to_le_bytes());
            raw.push(outputs as u8);
            for _ in 0..outputs {
                raw.extend_from_slice(&5u64.to_le_bytes());
                raw.push(lock_len as u8);
                raw.extend(std::iter::repeat_n(0x51, lock_len));
            }
            raw.extend_from_slice(&0u32.to_le_bytes());
            raw
        };
        let path = |txid: &str, height: u32| {
            MerklePath::new(
                height,
                vec![vec![
                    MerklePathLeaf::new(0, "ee".repeat(32)),
                    MerklePathLeaf::new_txid(1, txid.to_string()),
                ]],
            )
            .expect("a two-leaf BUMP")
        };
        let mut bodies = 0usize;
        let mut sixty_four = 0usize;
        for version in [Some(BEEF_V1), None] {
            for atomic in [false, true] {
                if atomic && version.is_some() {
                    continue;
                }
                for bumps in 0..3usize {
                    for claim in 0..5usize {
                        for (len, outputs) in [(64usize, 1usize), (65, 1), (69, 1), (64, 2)] {
                            let lock_len = if outputs == 1 { len - 60 } else { 1 };
                            let subject = raw(9, lock_len, outputs);
                            let subject_id = Transaction::from_binary(&subject).unwrap().id();
                            let carried = raw(7, 5, 1);
                            let carried_id = Transaction::from_binary(&carried).unwrap().id();
                            let mut beef = version.map_or_else(Beef::new, Beef::with_version);
                            for b in 0..bumps {
                                let at = if b == 0 { &subject_id } else { &carried_id };
                                beef.bumps.push(path(at, 900_000 + b as u32));
                            }
                            let named = match claim {
                                0 => None,
                                1 if bumps > 0 => Some(0),
                                2 if bumps > 1 => Some(1),
                                3 => Some(bumps + 2),
                                4 => Some(300),
                                _ => Some(0),
                            };
                            if version.is_none() {
                                beef.merge_txid_only("ab".repeat(32));
                            }
                            beef.merge_raw_tx(carried.clone(), (bumps > 1).then_some(1));
                            beef.merge_raw_tx(subject.clone(), named);
                            // The atomic frame by hand (bsv-rs's atomic writer refuses
                            // an index past the list): the prefix, the subject, the body.
                            let bytes = if atomic {
                                let mut out =
                                    bsv_rs::transaction::ATOMIC_BEEF.to_le_bytes().to_vec();
                                let mut id = bsv_rs::primitives::from_hex(&subject_id).unwrap();
                                id.reverse();
                                out.extend(id);
                                out.extend(beef.to_binary());
                                out
                            } else {
                                beef.to_binary()
                            };
                            let sdk = Beef::from_binary(&bytes).expect("the SDK parses it");
                            let want = |id: &str| {
                                sdk.find_txid(id)
                                    .and_then(bsv_rs::transaction::BeefTx::bump_index_as_written)
                                    .map(|i| i as u64)
                            };
                            let mut folded = Vec::new();
                            crate::beef_limits::fold_held_claimed(&bytes, |element, claim| {
                                if let Element::Tx { txid, body, .. } = &element {
                                    folded.push((display_hex(txid), body.raw.len(), claim));
                                }
                            })
                            .expect("the fold reads it");
                            let mut streamed = Vec::new();
                            let mut claims = ClaimAsWritten::new();
                            let mut stream = BeefStream::new(bytes.as_slice());
                            loop {
                                let before = stream.offset();
                                let Some(element) = stream.next_element().expect("streams") else {
                                    break;
                                };
                                let claim = claims.of(&bytes, stream.version(), before, &element);
                                if let Element::Tx { txid, body, .. } = &element {
                                    streamed.push((display_hex(txid), body.raw.len(), claim));
                                }
                            }
                            assert_eq!(folded, streamed);
                            assert_eq!(folded.len(), 2);
                            for (id, raw_len, claim) in folded {
                                let what = format!(
                                    "{version:?} atomic {atomic}, {bumps} BUMPs, claim {claim:?} \
                                     ({named:?}), {raw_len} bytes"
                                );
                                assert_ne!(claim, Some(CLAIM_NOT_PLACED), "{what}");
                                assert_eq!(claim, want(&id), "{what}");
                                if raw_len == 64 && claim.is_some() {
                                    sixty_four += 1;
                                }
                            }
                            bodies += 1;
                        }
                    }
                }
            }
        }
        println!("lock0816: {bodies} bodies, {sixty_four} 64-byte entries naming a BUMP");
        assert!(sixty_four >= 40, "{sixty_four}");
    }
}
