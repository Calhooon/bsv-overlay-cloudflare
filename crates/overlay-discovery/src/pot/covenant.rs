//! `Poc5TemplatePot` covenant PARAM DECODER + spend-template CLASSIFIER
//! (bsv-low #284 — moved here from `low-app-layer/src/results.rs` so the
//! overlay can decode covenant params ONCE at admission and classify a spend
//! verdict ONCE at spend-detection, instead of the app-layer re-parsing the
//! stored BLOBs on every read).
//!
//! # Doctrine boundary — what this module is and is NOT
//!
//! Everything here is a PURE FUNCTION of hash-bound chain bytes: the
//! committed params are read out of the funding lock itself (the exact bytes
//! the pot's money sat under), and the verdict is an exact output-set match
//! of a spend against the four templates those params mandate in-script.
//! Nothing here verifies a signature, reads a marker, or chooses between
//! competing claims — that stays the app-layer's job (the overlay is raw
//! admitted truth, byte-format-only). In particular the BARE-pot refund
//! rule (`classify_bare_refund`) did NOT move: it depends on an unverified
//! `ls_potparty` marker hint, so it remains app-layer-only.
//!
//! # Template math provenance
//!
//! The template derivation is byte-identical to the authoritative pair
//! `pot.ts::settleOutputs` ≡ `cosign.rs::mandated_outputs` and
//! `settle.rs::refund_outputs` (bsv-low `crates/low-spend/src/tower_settle.rs`
//! `template_settle_outputs` / `template_refund_outputs`). The classification
//! conservatism contract (exact one-template match, observed refund height
//! gate, degenerate-pot refusal) is documented on [`classify_covenant`] and
//! pinned by the golden-vector tests in
//! `low-app-layer/tests/classifier_real_txs.rs` (which exercise these very
//! functions through the app-layer's re-export).

use overlay_engine::engine::DoorBudget;
use overlay_engine::unlisted_form::is_unlisted_form;

use super::pot_covenant_param_region;

// ── minimal raw-tx model ────────────────────────────────────────────────────

/// One parsed input of a raw tx: the outpoint it spends + its sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawInput {
    /// Previous txid, lowercase hex (display order).
    pub prev_txid: String,
    /// The output index the input spends.
    pub prev_vout: u32,
    /// The input's sequence number.
    pub sequence: u32,
}

/// A parsed raw tx — just the fields classification needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawTx {
    /// The inputs, in order.
    pub inputs: Vec<RawInput>,
    /// `(satoshis, locking_script)` in output order.
    pub outputs: Vec<(u64, Vec<u8>)>,
    /// The transaction's lock time.
    pub lock_time: u32,
}

impl RawTx {
    /// Project an already-parsed `bsv_rs` transaction into the minimal model.
    /// `None` when any input lacks a source txid or any output lacks a satoshi
    /// amount (impossible on a mined tx, but the type allows it) — the caller
    /// must degrade to "unresolved", never feed the classifier partial bytes.
    pub fn from_transaction(tx: &bsv_rs::transaction::Transaction) -> Option<RawTx> {
        let mut inputs = Vec::with_capacity(tx.inputs.len());
        for i in &tx.inputs {
            inputs.push(RawInput {
                prev_txid: i.source_txid.clone()?.to_ascii_lowercase(),
                prev_vout: i.source_output_index,
                sequence: i.sequence,
            });
        }
        let mut outputs = Vec::with_capacity(tx.outputs.len());
        for o in &tx.outputs {
            outputs.push((o.satoshis?, o.locking_script.to_binary()));
        }
        Some(RawTx {
            inputs,
            outputs,
            lock_time: tx.lock_time,
        })
    }
}

// ── covenant param extraction ───────────────────────────────────────────────

/// The 10 committed params of a `Poc5TemplatePot` lock, as funded on-chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CovenantParams {
    /// Seat A's public key, compressed.
    pub pub_a: [u8; 33],
    /// Seat B's public key, compressed.
    pub pub_b: [u8; 33],
    /// The tower's public key, compressed.
    pub pub_tower: [u8; 33],
    /// The hash of the key seat A is paid to (P2PKH).
    pub pay_pkh_a: [u8; 20],
    /// The hash of the key seat B is paid to (P2PKH).
    pub pay_pkh_b: [u8; 20],
    /// The hash of the key the rake is paid to (P2PKH).
    pub rake_pkh: [u8; 20],
    /// Seat A's stake, in satoshis.
    pub stake_a: u64,
    /// Seat B's stake, in satoshis.
    pub stake_b: u64,
    /// The fee each exit takes from the pot, in satoshis.
    pub fee_sats: u64,
    /// The recovery height committed in the lock.
    pub recovery_height: u64,
}

/// One push read out of the covenant param region: raw data or a minimal
/// script number (the builder emits `push_data` for keys/hashes and
/// `push_minimal_int` for amounts/height — `covenant.rs::push_minimal_int`).
enum ParamPush {
    Data(Vec<u8>),
    Num(u64),
}

/// Walk the param region as the builder wrote it: direct data pushes
/// (opcode 1..=75) plus the minimal-int encodings OP_0 and OP_1..=OP_16.
/// Anything else (OP_PUSHDATA*, non-push opcodes, truncation) is `None` —
/// the frozen template's fills never use them, so their presence means this
/// is not a well-formed param region. All offset math is checked (wasm32
/// usize=u32 lesson — see `potparty::read_pushes`).
fn read_param_pushes(bytes: &[u8]) -> Option<Vec<ParamPush>> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let op = bytes[i];
        i = i.checked_add(1)?;
        match op {
            0x00 => out.push(ParamPush::Num(0)),
            0x51..=0x60 => out.push(ParamPush::Num(u64::from(op - 0x50))),
            1..=0x4b => {
                let end = i.checked_add(op as usize)?;
                if end > bytes.len() {
                    return None;
                }
                out.push(ParamPush::Data(bytes[i..end].to_vec()));
                i = end;
            }
            _ => return None,
        }
    }
    Some(out)
}

/// Decode a minimal, NON-NEGATIVE Bitcoin script number push (≤ 8 value
/// bytes; an optional 0x00 sign-guard byte allowed — `push_minimal_int`
/// appends one when the top bit is set). A sign bit (negative) refuses:
/// no committed param is ever negative.
fn script_num_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || bytes.len() > 9 {
        return None;
    }
    let last = *bytes.last()?;
    if last & 0x80 != 0 {
        return None; // negative — never a valid committed param
    }
    let mut v: u64 = 0;
    for (i, &b) in bytes.iter().enumerate() {
        if i >= 8 {
            // 9th byte is only ever the 0x00 sign guard.
            if b != 0 {
                return None;
            }
            continue;
        }
        v |= u64::from(b) << (8 * i);
    }
    Some(v)
}

/// Extract the COMMITTED params from a covenant funding lock, or `None` when
/// `lock` is not a `Poc5TemplatePot` script / its param region is malformed.
/// The recognizer + region split come from this crate's frozen template (the
/// SAME bytes `tm_pot` admits with, drift-pinned in `pot/mod.rs`).
pub fn extract_covenant_params(lock: &[u8]) -> Option<CovenantParams> {
    let region = pot_covenant_param_region(lock)?;
    let pushes = read_param_pushes(region)?;
    if pushes.len() != 10 {
        return None;
    }
    fn data<const N: usize>(p: &ParamPush) -> Option<[u8; N]> {
        match p {
            ParamPush::Data(d) if d.len() == N => {
                let mut a = [0u8; N];
                a.copy_from_slice(d);
                Some(a)
            }
            _ => None,
        }
    }
    fn num(p: &ParamPush) -> Option<u64> {
        match p {
            ParamPush::Num(n) => Some(*n),
            ParamPush::Data(d) => script_num_u64(d),
        }
    }
    Some(CovenantParams {
        pub_a: data(&pushes[0])?,
        pub_b: data(&pushes[1])?,
        pub_tower: data(&pushes[2])?,
        pay_pkh_a: data(&pushes[3])?,
        pay_pkh_b: data(&pushes[4])?,
        rake_pkh: data(&pushes[5])?,
        stake_a: num(&pushes[6])?,
        stake_b: num(&pushes[7])?,
        fee_sats: num(&pushes[8])?,
        recovery_height: num(&pushes[9])?,
    })
}

/// Rebuild [`CovenantParams`] from stored HEX column values (the #284
/// decoded-column read path). STRICT: every field must be present, decodable
/// hex of the exact committed length (33-byte keys, 20-byte hashes) — a
/// malformed stored value yields `None` so the caller falls back to the BEEF
/// parse (never a trust-shortcut, never a panic).
#[allow(clippy::too_many_arguments)] // mirrors the 10-param committed ABI
pub fn covenant_params_from_hex(
    pub_a: &str,
    pub_b: &str,
    pub_tower: &str,
    pay_pkh_a: &str,
    pay_pkh_b: &str,
    rake_pkh: &str,
    stake_a: u64,
    stake_b: u64,
    fee_sats: u64,
    recovery_height: u64,
) -> Option<CovenantParams> {
    fn arr<const N: usize>(h: &str) -> Option<[u8; N]> {
        let d = hex::decode(h).ok()?;
        if d.len() != N {
            return None;
        }
        let mut a = [0u8; N];
        a.copy_from_slice(&d);
        Some(a)
    }
    Some(CovenantParams {
        pub_a: arr(pub_a)?,
        pub_b: arr(pub_b)?,
        pub_tower: arr(pub_tower)?,
        pay_pkh_a: arr(pay_pkh_a)?,
        pay_pkh_b: arr(pay_pkh_b)?,
        rake_pkh: arr(rake_pkh)?,
        stake_a,
        stake_b,
        fee_sats,
        recovery_height,
    })
}

/// Encode the 10 committed params as the client builder's param-region
/// pushes (`push_data` for keys/hashes, `push_minimal_int` for
/// amounts/height) — the exact inverse of [`extract_covenant_params`] over a
/// well-formed region. Exists so tests across crates can build byte-faithful
/// covenant locks (HEAD ‖ this ‖ TAIL) without hand-copying the push rules;
/// the round-trip is pinned below.
pub fn encode_covenant_param_pushes(p: &CovenantParams) -> Vec<u8> {
    fn push_data(out: &mut Vec<u8>, d: &[u8]) {
        debug_assert!(d.len() <= 0x4b);
        out.push(d.len() as u8);
        out.extend_from_slice(d);
    }
    fn push_minimal_int(out: &mut Vec<u8>, n: u64) {
        if n == 0 {
            out.push(0x00);
            return;
        }
        if n <= 16 {
            out.push(0x50 + n as u8);
            return;
        }
        let mut bytes = Vec::new();
        let mut v = n;
        while v > 0 {
            bytes.push((v & 0xff) as u8);
            v >>= 8;
        }
        if bytes.last().is_some_and(|b| b & 0x80 != 0) {
            bytes.push(0x00); // sign guard
        }
        out.push(bytes.len() as u8);
        out.extend_from_slice(&bytes);
    }
    let mut out = Vec::new();
    push_data(&mut out, &p.pub_a);
    push_data(&mut out, &p.pub_b);
    push_data(&mut out, &p.pub_tower);
    push_data(&mut out, &p.pay_pkh_a);
    push_data(&mut out, &p.pay_pkh_b);
    push_data(&mut out, &p.rake_pkh);
    push_minimal_int(&mut out, p.stake_a);
    push_minimal_int(&mut out, p.stake_b);
    push_minimal_int(&mut out, p.fee_sats);
    push_minimal_int(&mut out, p.recovery_height);
    out
}

/// The canonical 25-byte P2PKH locking script for a 20-byte hash160.
pub fn p2pkh_lock(pkh: &[u8; 20]) -> Vec<u8> {
    let mut s = Vec::with_capacity(25);
    s.extend_from_slice(&[0x76, 0xa9, 0x14]);
    s.extend_from_slice(pkh);
    s.extend_from_slice(&[0x88, 0xac]);
    s
}

/// True iff `s` is the canonical 25-byte P2PKH locking script.
pub fn is_p2pkh_lock(s: &[u8]) -> bool {
    s.len() == 25 && s[0] == 0x76 && s[1] == 0xa9 && s[2] == 0x14 && s[23] == 0x88 && s[24] == 0xac
}

/// An unlocking script longer than this is never executed by [`p2pkh_input_signed`] (a P2PKH unlock is about 107 bytes).
pub const P2PKH_UNLOCK_MAX_BYTES: usize = 512;

/// PURE (bsv-low #485 / #486): does input `vin` of `tx` carry an unlocking script that VERIFIES against the P2PKH
/// lock `lock` holding `sats`? The interpreter runs here (`bsv_rs::script::Spend`, the engine's own walk) over the
/// sighash of the bytes given, so a `true` is the lock's KEY signing THIS transaction: unforgeable by whoever
/// carried the bytes, and independent of whether the transaction is mined, admitted or refused elsewhere. Anything
/// that is not a canonical P2PKH lock, an oversized or absent unlocking script, one that is not push-only (at every
/// transaction version), or a script that does not verify is `false`. So is every input of a `tx` of the unlisted
/// form ([`is_unlisted_form`] over the bytes `tx` serializes to): this function is handed no merkle path, so it does
/// not judge one. One signature check: the cost is bounded by construction.
///
/// `tx` is the transaction as parsed. The key library keeps a transaction's bytes beside its fields; a caller that
/// changes a field first calls `Transaction::invalidate_caches`.
pub fn p2pkh_input_signed(
    tx: &bsv_rs::transaction::Transaction,
    vin: usize,
    lock: &[u8],
    sats: u64,
) -> bool {
    p2pkh_spend_params(tx, vin, lock, sats)
        .is_some_and(|params| matches!(bsv_rs::script::Spend::new(params).validate(), Ok(true)))
}

/// The unlocking script `bytes` holds, where [`p2pkh_input_signed`] admits it: 1 to [`P2PKH_UNLOCK_MAX_BYTES`] bytes
/// and push-only (every opcode at most `OP_16`), whatever the transaction's version. This is the house's own rule,
/// asked before the interpreter is built, so the answer does not rest on which versions the interpreter asks it at.
fn p2pkh_unlock(bytes: &[u8]) -> Option<bsv_rs::script::Script> {
    use bsv_rs::script::{op::OP_16, Script};
    if bytes.is_empty() || bytes.len() > P2PKH_UNLOCK_MAX_BYTES {
        return None;
    }
    let script = Script::from_binary(bytes).ok()?;
    let push_only = script.chunks().iter().all(|chunk| chunk.op <= OP_16);
    push_only.then_some(script)
}

/// What [`p2pkh_input_signed`] runs the interpreter over, under the engine's interpreter memory limit
/// ([`DoorBudget::DEFAULT`]); `None` where it answers `false` without running it.
fn p2pkh_spend_params(
    tx: &bsv_rs::transaction::Transaction,
    vin: usize,
    lock: &[u8],
    sats: u64,
) -> Option<bsv_rs::script::SpendParams> {
    use bsv_rs::primitives::bsv::sighash::{TxInput, TxOutput};
    use bsv_rs::script::{LockingScript, Script, SpendParams, UnlockingScript};
    if !is_p2pkh_lock(lock) {
        return None;
    }
    let input = tx.inputs.get(vin)?;
    let unlocking_bytes = input
        .unlocking_script
        .as_ref()
        .map(bsv_rs::UnlockingScript::to_binary)?;
    let unlock = p2pkh_unlock(&unlocking_bytes)?;
    if is_unlisted_form(&tx.to_binary()) {
        return None;
    }
    let source_txid = input.get_source_txid_bytes().ok()?;
    let lock = Script::from_binary(lock).ok()?;
    let other_inputs: Vec<TxInput> = tx
        .inputs
        .iter()
        .enumerate()
        .filter(|(n, _)| *n != vin)
        .map(|(_, inp)| TxInput {
            txid: inp.get_source_txid_bytes().unwrap_or([0u8; 32]),
            output_index: inp.source_output_index,
            script: inp
                .unlocking_script
                .as_ref()
                .map(bsv_rs::UnlockingScript::to_binary)
                .unwrap_or_default(),
            sequence: inp.sequence,
        })
        .collect();
    let outputs: Vec<TxOutput> = tx
        .outputs
        .iter()
        .map(|o| TxOutput {
            satoshis: o.satoshis.unwrap_or(0),
            script: o.locking_script.to_binary(),
        })
        .collect();
    Some(SpendParams {
        source_txid,
        source_output_index: input.source_output_index,
        source_satoshis: sats,
        locking_script: LockingScript::from_script(lock),
        transaction_version: tx.version.cast_signed(),
        other_inputs,
        outputs,
        input_index: vin,
        unlocking_script: UnlockingScript::from_script(unlock),
        input_sequence: input.sequence,
        lock_time: tx.lock_time,
        memory_limit: Some(DoorBudget::DEFAULT.memory_limit),
        work_limit: None,
    })
}

/// True iff `s` is a bare 2-of-3 multisig lock (`build_2of3_lock` shape):
/// `OP_2 <33> <33> <33> OP_3 OP_CHECKMULTISIG` — the pre-covenant pot lock.
pub fn is_bare_2of3_lock(s: &[u8]) -> bool {
    s.len() == 105
        && s[0] == 0x52
        && s[1] == 33
        && s[35] == 33
        && s[69] == 33
        && s[103] == 0x53
        && s[104] == 0xae
}

// ── template derivation (mirrors low-spend tower_settle byte-for-byte) ──────

/// The rake divisor the covenant hardcodes: `rake = floor(pot / 100)` (1%).
/// MUST stay equal to `tower_settle.rs::TEMPLATE_RAKE_DIVISOR` /
/// `pot.ts::POT_RAKE_DIVISOR` / `case.rs::POT_RAKE_DIVISOR`.
pub const TEMPLATE_RAKE_DIVISOR: u64 = 100;

/// nLockTime values ≥ this are unix-time, < this are block heights.
pub const LOCKTIME_THRESHOLD: u32 = 500_000_000;

/// One derived output template: `(satoshis, locking_script)` in tx order.
type OutputSet = Vec<(u64, Vec<u8>)>;

/// Derive the winner-A / winner-B / tie output sets from the committed
/// params — `tower_settle.rs::template_settle_outputs` verbatim (fee from
/// pot, absolute rake `floor(pot/100)`, tie odd sat → rake, rake output
/// first, omitted when 0). `None` when the params could never build a lock
/// (fee ≥ pot / rake ≥ net — refused at funding time, so on-chain pots never
/// hit this; conservative anyway).
fn settle_templates(p: &CovenantParams) -> Option<[OutputSet; 3]> {
    let pot = p.stake_a.checked_add(p.stake_b)?;
    if p.fee_sats >= pot {
        return None;
    }
    let net = pot - p.fee_sats;
    let rake = pot / TEMPLATE_RAKE_DIVISOR;
    if rake >= net {
        return None;
    }
    let winner = |pkh: &[u8; 20]| -> OutputSet {
        let mut outs = Vec::with_capacity(2);
        if rake > 0 {
            outs.push((rake, p2pkh_lock(&p.rake_pkh)));
        }
        outs.push((net - rake, p2pkh_lock(pkh)));
        outs
    };
    // Tie: the odd sat joins the rake so the halves stay equal.
    let mut tie_rake = rake;
    if (net - tie_rake.min(net)) % 2 == 1 {
        tie_rake += 1;
    }
    if tie_rake >= net {
        return None;
    }
    let half = (net - tie_rake) / 2;
    let mut tie = Vec::with_capacity(3);
    if tie_rake > 0 {
        tie.push((tie_rake, p2pkh_lock(&p.rake_pkh)));
    }
    tie.push((half, p2pkh_lock(&p.pay_pkh_a)));
    tie.push((half, p2pkh_lock(&p.pay_pkh_b)));
    Some([winner(&p.pay_pkh_a), winner(&p.pay_pkh_b), tie])
}

/// Derive the refund output set — `settle.rs::refund_outputs` verbatim over
/// the committed pay homes: un-raked, seat A absorbs the odd fee sat
/// (`feeA = fee − fee/2`, `feeB = fee/2`). `None` if a fee share exceeds its
/// stake (an unbuildable lock).
fn refund_template(p: &CovenantParams) -> Option<OutputSet> {
    let (a, b) = refund_shares(p.stake_a, p.stake_b, p.fee_sats)?;
    Some(vec![
        (a, p2pkh_lock(&p.pay_pkh_a)),
        (b, p2pkh_lock(&p.pay_pkh_b)),
    ])
}

/// The refund template's two payouts `(seat A, seat B)` from the committed stakes and fee: each stake less its
/// fee share, seat A absorbing the odd sat (`feeA = fee - fee/2`, `feeB = fee/2`). `None` if a fee share exceeds
/// its stake (an unbuildable lock). The ONE rule `refund_template` builds its outputs from, so a reader that
/// names a seat's refund share (bsv-low #1145, the owed list's marker-bound seat) never re-spells it.
pub fn refund_shares(stake_a: u64, stake_b: u64, fee_sats: u64) -> Option<(u64, u64)> {
    let fee_b = fee_sats / 2;
    let fee_a = fee_sats - fee_b;
    if fee_a > stake_a || fee_b > stake_b {
        return None;
    }
    Some((stake_a - fee_a, stake_b - fee_b))
}

// ── classification ──────────────────────────────────────────────────────────

/// Which mandated exit a pot spend fired. Seat-lettered, NOT identity-mapped
/// (seat → identity is not derivable server-side — the app-layer's job).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PotVerdict {
    /// Seat A won the pot.
    WinnerA,
    /// Seat B won the pot.
    WinnerB,
    /// The hand tied.
    Tie,
    /// The stakes were refunded.
    Refund,
}

impl PotVerdict {
    /// The wire string for JSON bodies — ALSO the exact value stored in the
    /// #284 `pot_records.verdict` column (`from_wire` is its inverse).
    pub fn as_str(self) -> &'static str {
        match self {
            PotVerdict::WinnerA => "winner-a",
            PotVerdict::WinnerB => "winner-b",
            PotVerdict::Tie => "tie",
            PotVerdict::Refund => "refund",
        }
    }

    /// Parse a stored/wire verdict string. Anything unrecognized is `None`
    /// (an unknown stored value degrades to unresolved, never a guess).
    pub fn from_wire(s: &str) -> Option<PotVerdict> {
        match s {
            "winner-a" => Some(PotVerdict::WinnerA),
            "winner-b" => Some(PotVerdict::WinnerB),
            "tie" => Some(PotVerdict::Tie),
            "refund" => Some(PotVerdict::Refund),
            _ => None,
        }
    }
}

/// Covenant classification: exact output-set match against the four derived
/// templates, refund height-gate observed, collisions resolved only when
/// money-identical. `pot_sequence` is the sequence of the SPENDING tx's input
/// that spends the pot outpoint (the caller locates it — this function does
/// not re-check the input match).
///
/// A verdict is emitted ONLY when the classification is unambiguous:
/// - the outputs must equal EXACTLY ONE template (value + script, in order);
/// - the refund template additionally requires its in-script height gate
///   observed on the wire (`nLockTime ≥` the committed `recoveryHeight`,
///   block-height semantics, non-final sequence) — except the known
///   T_tie == T_refund byte-collision (rakeless equal-stakes pot,
///   unreachable at prod stakes), where the output sets are identical and
///   the wire locktime picks the money-identical label;
/// - a degenerate pot committing `payPkhA == payPkhB` can never distinguish
///   winner-A from winner-B → no verdict.
///
/// NOTE for callers: the covenant asserts `ctx.utxo.value == stakeA + stakeB`
/// in-script, so a caller holding the funded output value MUST refuse to
/// classify when it disagrees with the committed stakes (the app-layer's
/// `classify_pot_spend` and the overlay's spend hook both enforce this
/// before calling here).
pub fn classify_covenant(
    p: &CovenantParams,
    spender: &RawTx,
    pot_sequence: u32,
) -> Option<PotVerdict> {
    // A degenerate pot committing the same pay home for both seats can never
    // distinguish winner-A from winner-B — no verdict.
    if p.pay_pkh_a == p.pay_pkh_b {
        return None;
    }
    let [t_a, t_b, t_tie] = settle_templates(p)?;
    let t_refund = refund_template(p)?;

    let matches_a = spender.outputs == t_a;
    let matches_b = spender.outputs == t_b;
    let matches_tie = spender.outputs == t_tie;
    let matches_refund = spender.outputs == t_refund;

    // The refund's in-script height gate, observed on the wire: nLockTime is
    // a BLOCK HEIGHT ≥ the committed recoveryHeight and the pot input's
    // sequence is non-final (a final sequence disables nLockTime entirely).
    let refund_gate_ok = u64::from(spender.lock_time) >= p.recovery_height
        && spender.lock_time < LOCKTIME_THRESHOLD
        && spender.lock_time > 0
        && pot_sequence != 0xffff_ffff;

    match (matches_a, matches_b, matches_tie, matches_refund) {
        (true, false, false, false) => Some(PotVerdict::WinnerA),
        (false, true, false, false) => Some(PotVerdict::WinnerB),
        (false, false, true, false) => Some(PotVerdict::Tie),
        (false, false, false, true) => {
            // Pure refund shape: the covenant enforces the gate in-script, so
            // an on-chain spend always satisfies it — but classification is
            // conservative: no observed gate, no refund verdict.
            if refund_gate_ok {
                Some(PotVerdict::Refund)
            } else {
                None
            }
        }
        (false, false, true, true) => {
            // The known T_tie == T_refund byte-collision (rakeless
            // equal-stakes pot — unreachable at prod stakes, pinned in the
            // covenant's own tests). The output sets are IDENTICAL, so the
            // money outcome is the same either way; the wire locktime picks
            // the honest label.
            if refund_gate_ok {
                Some(PotVerdict::Refund)
            } else {
                Some(PotVerdict::Tie)
            }
        }
        _ => None, // no match, or an impossible multi-match — unresolved
    }
}

// ============================================================================
// Tests (the pure-decoder pins moved here with the code — bsv-low #284)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pot::POC5_TEMPLATE_HEX;

    /// One input spending `key`'s P2PKH coin of 20,000 sats, signed by `signer` at transaction version `version`.
    async fn p2pkh_spend(
        key: &bsv_rs::primitives::PrivateKey,
        signer: &bsv_rs::primitives::PrivateKey,
        version: u32,
    ) -> bsv_rs::transaction::Transaction {
        p2pkh_spend_paying(key, signer, version, &p2pkh_lock(&[0x11; 20])).await
    }

    /// [`p2pkh_spend`] with `first_output` as its first (and only) output's script, signed over it.
    async fn p2pkh_spend_paying(
        key: &bsv_rs::primitives::PrivateKey,
        signer: &bsv_rs::primitives::PrivateKey,
        version: u32,
        first_output: &[u8],
    ) -> bsv_rs::transaction::Transaction {
        use bsv_rs::script::{templates::P2PKH, LockingScript, SignOutputs};
        use bsv_rs::transaction::{Transaction, TransactionOutput};
        let lock = |script: &[u8]| LockingScript::from_binary(script).unwrap();
        let mut coin = Transaction::new();
        coin.outputs.push(TransactionOutput::new(
            20_000,
            lock(&p2pkh_lock(&key.public_key().hash160())),
        ));
        let mut tx = Transaction::new();
        tx.version = version;
        tx.add_input_from_tx(coin, 0, P2PKH::unlock(signer, SignOutputs::All, false))
            .unwrap();
        tx.outputs
            .push(TransactionOutput::new(19_000, lock(first_output)));
        tx.sign().await.unwrap();
        tx
    }

    #[tokio::test]
    async fn p2pkh_input_signed_accepts_the_locks_key_alone() {
        let key = bsv_rs::primitives::PrivateKey::random();
        let other = bsv_rs::primitives::PrivateKey::random();
        let lock = p2pkh_lock(&key.public_key().hash160());
        let signed = p2pkh_spend(&key, &key, 1).await;
        assert!(p2pkh_input_signed(&signed, 0, &lock, 20_000));
        assert!(!p2pkh_input_signed(&signed, 0, &lock, 20_001));
        let forged = p2pkh_spend(&key, &other, 1).await;
        assert!(!p2pkh_input_signed(&forged, 0, &lock, 20_000));
    }

    /// The signature verifies in both transactions (the parameters differ in the outputs it signs, nothing else): the
    /// form alone makes the first `false`.
    #[tokio::test]
    async fn form_e3_a_signed_input_of_a_transaction_of_the_form_is_not_judged() {
        use bsv_rs::transaction::Transaction;
        use overlay_engine::unlisted_form::UNLISTED_FORM_PREFIX;
        let key = bsv_rs::primitives::PrivateKey::random();
        let lock = p2pkh_lock(&key.public_key().hash160());
        let mut near = UNLISTED_FORM_PREFIX;
        near[6] ^= 1;
        for (name, first_output, signed) in [
            (
                "of the form",
                [&UNLISTED_FORM_PREFIX[..], &[0x01, 0x02]].concat(),
                false,
            ),
            (
                "one byte off the form",
                [&near[..], &[0x01, 0x02]].concat(),
                true,
            ),
            ("ordinary", p2pkh_lock(&[0x11; 20]), true),
        ] {
            let raw = p2pkh_spend_paying(&key, &key, 1, &first_output)
                .await
                .to_binary();
            assert_eq!(is_unlisted_form(&raw), !signed, "{name}: the fixture");
            // as both callers hand it: parsed from its bytes
            let tx = Transaction::from_binary(&raw).unwrap();
            assert_eq!(p2pkh_input_signed(&tx, 0, &lock, 20_000), signed, "{name}");
        }
    }

    /// Read from the parameters: an unlocking script is push-only and at most [`P2PKH_UNLOCK_MAX_BYTES`], so no
    /// input the function runs can reach the limit.
    #[tokio::test]
    async fn p2pkh_input_signed_runs_under_the_engines_memory_limit() {
        let key = bsv_rs::primitives::PrivateKey::random();
        let lock = p2pkh_lock(&key.public_key().hash160());
        let tx = p2pkh_spend(&key, &key, 1).await;
        let params = p2pkh_spend_params(&tx, 0, &lock, 20_000).expect("a signed P2PKH input runs");
        assert_eq!(
            params.memory_limit,
            Some(DoorBudget::DEFAULT.memory_limit),
            "the P2PKH check passes the engine's interpreter memory limit"
        );
    }

    /// The bytes of input 0's unlocking script.
    fn unlock_of(tx: &bsv_rs::transaction::Transaction) -> Vec<u8> {
        tx.inputs[0].unlocking_script.as_ref().unwrap().to_binary()
    }

    #[tokio::test]
    async fn p2pkh_unlock_admits_a_bounded_push_only_script_alone() {
        use bsv_rs::script::op::{OP_16, OP_NOP, OP_PUSHDATA2};
        let key = bsv_rs::primitives::PrivateKey::random();
        let signed = unlock_of(&p2pkh_spend(&key, &key, 1).await);
        let and_nop = [signed.as_slice(), &[OP_NOP]].concat();
        // One push whose script is `total` bytes: the opcode, its two length bytes, the data.
        let push = |total: usize| {
            let data = total - 3;
            let mut s = vec![OP_PUSHDATA2, (data & 0xff) as u8, (data >> 8) as u8];
            s.resize(total, 0x01);
            s
        };
        for (name, unlock, admitted) in [
            ("a signature and its key", signed, true),
            ("the same and one non-push opcode", and_nop, false),
            ("one non-push opcode alone", vec![OP_NOP], false),
            ("the highest push opcode alone", vec![OP_16], true),
            ("an empty unlock", vec![], false),
            ("a push at the bound", push(P2PKH_UNLOCK_MAX_BYTES), true),
            (
                "a push past the bound",
                push(P2PKH_UNLOCK_MAX_BYTES + 1),
                false,
            ),
        ] {
            assert_eq!(p2pkh_unlock(&unlock).is_some(), admitted, "{name}");
        }
    }

    /// The answers here are also the interpreter's own on today's key library, which refuses a non-push unlock at
    /// every version; [`p2pkh_unlock`] keeps them on a later line of the key library.
    #[tokio::test]
    async fn p2pkh_input_signed_refuses_a_non_push_unlock_at_every_version() {
        use bsv_rs::script::{op::OP_NOP, UnlockingScript};
        let key = bsv_rs::primitives::PrivateKey::random();
        let lock = p2pkh_lock(&key.public_key().hash160());
        for version in [1, 2] {
            let mut tx = p2pkh_spend(&key, &key, version).await;
            assert_eq!(tx.version, version);
            assert!(p2pkh_input_signed(&tx, 0, &lock, 20_000), "v{version}");
            let and_nop = [unlock_of(&tx).as_slice(), &[OP_NOP]].concat();
            tx.inputs[0].unlocking_script = Some(UnlockingScript::from_binary(&and_nop).unwrap());
            assert!(
                !p2pkh_input_signed(&tx, 0, &lock, 20_000),
                "v{version} and one non-push opcode"
            );
        }
    }

    #[test]
    fn script_num_decoding_is_minimal_and_non_negative() {
        assert_eq!(script_num_u64(&[0x90, 0x01]), Some(400));
        assert_eq!(script_num_u64(&[0xd0, 0x07]), Some(2000));
        // Sign-guard byte accepted (top bit of the value byte set).
        assert_eq!(script_num_u64(&[0x80, 0x00]), Some(128));
        // Negative refused.
        assert_eq!(script_num_u64(&[0x90]), None);
        // Empty / oversized refused.
        assert_eq!(script_num_u64(&[]), None);
        assert_eq!(script_num_u64(&[1; 10]), None);
    }

    #[test]
    fn bare_lock_recognizer_is_exact() {
        let mut s = vec![0x52];
        for seed in [0x02u8, 0x03, 0x04] {
            s.push(33);
            s.extend_from_slice(&[seed; 33]);
        }
        s.push(0x53);
        s.push(0xae);
        assert!(is_bare_2of3_lock(&s));
        // Any perturbation refuses.
        assert!(!is_bare_2of3_lock(&s[..104]));
        let mut t = s.clone();
        t[0] = 0x51; // OP_1-of-3 is not the pot lock
        assert!(!is_bare_2of3_lock(&t));
        assert!(!is_bare_2of3_lock(&[0x76, 0xa9]));
    }

    fn sample_params() -> CovenantParams {
        CovenantParams {
            pub_a: [0x02; 33],
            pub_b: [0x03; 33],
            pub_tower: [0x04; 33],
            pay_pkh_a: [0xAA; 20],
            pay_pkh_b: [0xBB; 20],
            rake_pkh: [0xCC; 20],
            stake_a: 2000,
            stake_b: 2000,
            fee_sats: 400,
            recovery_height: 956_656,
        }
    }

    /// A full covenant lock: frozen HEAD ‖ encoded params ‖ frozen TAIL.
    fn lock_of(p: &CovenantParams) -> Vec<u8> {
        let t = POC5_TEMPLATE_HEX;
        let mut s = hex::decode(&t[..t.find('<').unwrap()]).unwrap();
        s.extend(encode_covenant_param_pushes(p));
        s.extend(hex::decode(&t[t.rfind('>').unwrap() + 1..]).unwrap());
        s
    }

    #[test]
    fn encode_extract_roundtrip_is_identity() {
        // The encoder is the exact inverse of the extractor over the frozen
        // template — the pin that lets tests across crates build locks.
        let p = sample_params();
        assert_eq!(extract_covenant_params(&lock_of(&p)), Some(p));
        // Edge encodings: zero, small-int (OP_N) and sign-guarded values.
        let p = CovenantParams {
            stake_a: 0,
            stake_b: 16,
            fee_sats: 128, // needs the 0x00 sign guard
            recovery_height: 900_000,
            ..sample_params()
        };
        assert_eq!(extract_covenant_params(&lock_of(&p)), Some(p));
    }

    #[test]
    fn hex_reconstruction_matches_extraction_and_refuses_malformed() {
        let p = sample_params();
        let rebuilt = covenant_params_from_hex(
            &hex::encode(p.pub_a),
            &hex::encode(p.pub_b),
            &hex::encode(p.pub_tower),
            &hex::encode(p.pay_pkh_a),
            &hex::encode(p.pay_pkh_b),
            &hex::encode(p.rake_pkh),
            p.stake_a,
            p.stake_b,
            p.fee_sats,
            p.recovery_height,
        );
        assert_eq!(rebuilt, Some(p.clone()));
        // Wrong length / non-hex → None (fall back to the BEEF parse).
        assert_eq!(
            covenant_params_from_hex(
                "02aa", // truncated key
                &hex::encode(p.pub_b),
                &hex::encode(p.pub_tower),
                &hex::encode(p.pay_pkh_a),
                &hex::encode(p.pay_pkh_b),
                &hex::encode(p.rake_pkh),
                p.stake_a,
                p.stake_b,
                p.fee_sats,
                p.recovery_height,
            ),
            None
        );
        assert_eq!(
            covenant_params_from_hex(
                &"zz".repeat(33),
                &hex::encode(p.pub_b),
                &hex::encode(p.pub_tower),
                &hex::encode(p.pay_pkh_a),
                &hex::encode(p.pay_pkh_b),
                &hex::encode(p.rake_pkh),
                p.stake_a,
                p.stake_b,
                p.fee_sats,
                p.recovery_height,
            ),
            None
        );
    }

    #[test]
    fn verdict_wire_strings_roundtrip() {
        for v in [
            PotVerdict::WinnerA,
            PotVerdict::WinnerB,
            PotVerdict::Tie,
            PotVerdict::Refund,
        ] {
            assert_eq!(PotVerdict::from_wire(v.as_str()), Some(v));
        }
        assert_eq!(PotVerdict::from_wire("winner-c"), None);
        assert_eq!(PotVerdict::from_wire(""), None);
    }

    #[test]
    fn classify_covenant_matches_templates_exactly() {
        // pot 4000, fee 400 → net 3600, rake 40: winner gets 3560.
        let p = sample_params();
        let winner_a = RawTx {
            inputs: vec![],
            outputs: vec![
                (40, p2pkh_lock(&p.rake_pkh)),
                (3560, p2pkh_lock(&p.pay_pkh_a)),
            ],
            lock_time: 0,
        };
        assert_eq!(
            classify_covenant(&p, &winner_a, 0xffff_ffff),
            Some(PotVerdict::WinnerA)
        );
        // A redirect (right values, wrong home) never classifies.
        let redirect = RawTx {
            outputs: vec![
                (40, p2pkh_lock(&p.rake_pkh)),
                (3560, p2pkh_lock(&[0xEE; 20])),
            ],
            ..winner_a.clone()
        };
        assert_eq!(classify_covenant(&p, &redirect, 0xffff_ffff), None);
        // The refund shape needs the observed height gate.
        let refund_outs = vec![
            (1800, p2pkh_lock(&p.pay_pkh_a)),
            (1800, p2pkh_lock(&p.pay_pkh_b)),
        ];
        let gated = RawTx {
            inputs: vec![],
            outputs: refund_outs.clone(),
            lock_time: 956_656,
        };
        assert_eq!(
            classify_covenant(&p, &gated, 0xffff_fffe),
            Some(PotVerdict::Refund)
        );
        let ungated = RawTx {
            lock_time: 0,
            ..gated
        };
        assert_eq!(classify_covenant(&p, &ungated, 0xffff_ffff), None);
    }
}

/// #288 (bsv-low) — this crate's template derivation asserted against the
/// FROZEN cross-language money-template vectors, vendored at
/// `crates/overlay-discovery/vectors/money-templates-v1.json` (generated from
/// the bsv-low Rust SSOT `tower_settle.rs::template_settle_outputs` /
/// `template_refund_outputs` by `low-conformance/tests/money_template_vectors.rs`).
/// A failure here is cross-repo money-template drift — fix the derivation or
/// re-vendor a deliberately regenerated vector file (adversarial gate), never
/// loosen the assertion.
#[cfg(test)]
mod money_vector_tests {
    use super::*;
    use serde_json::Value;

    const LOCAL: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/vectors/money-templates-v1.json"
    );
    /// The canonical file in the bsv-low checkout (sibling repo on the dev
    /// machine). The byte-compare guard runs whenever it is present.
    const CANONICAL: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../bsv-low/crates/low-conformance/vectors/money-templates-v1.json"
    );

    fn vectors() -> Value {
        serde_json::from_str(&std::fs::read_to_string(LOCAL).expect("read vendored vectors"))
            .expect("parse money-templates-v1.json")
    }

    fn pkh20(v: &Value) -> [u8; 20] {
        let mut out = [0u8; 20];
        out.copy_from_slice(&hex::decode(v.as_str().expect("pkh")).expect("pkh hex"));
        out
    }

    fn pub33(v: &Value) -> [u8; 33] {
        let mut out = [0u8; 33];
        out.copy_from_slice(&hex::decode(v.as_str().expect("pub")).expect("pub hex"));
        out
    }

    /// `None` = the exit is refused; `Some` = the exact ordered output set.
    fn expected(case: &Value, exit: &str) -> Option<OutputSet> {
        case[exit].as_array().map(|outs| {
            outs.iter()
                .map(|o| {
                    (
                        o[0].as_u64().expect("satoshis"),
                        hex::decode(o[1].as_str().expect("scriptHex")).expect("script hex"),
                    )
                })
                .collect()
        })
    }

    /// Vendored copy == the canonical bsv-low file, byte-for-byte (guard
    /// against the two repos drifting apart on a regeneration). Skips quietly
    /// when the sibling checkout is absent (e.g. a standalone clone) — the
    /// derivation assertions below still run against the vendored bytes.
    #[test]
    fn vendored_vectors_match_canonical() {
        let Ok(canonical) = std::fs::read(CANONICAL) else {
            eprintln!("note: {CANONICAL} not present — byte-compare guard skipped");
            return;
        };
        let local = std::fs::read(LOCAL).expect("read vendored vectors");
        assert_eq!(
            local, canonical,
            "vendored money-template vectors drifted from the canonical bsv-low file — re-vendor the regenerated file (a money-template change; adversarial gate)"
        );
    }

    #[test]
    fn templates_match_frozen_vectors() {
        let v = vectors();
        assert_eq!(
            v["constants"]["rakeDivisor"].as_u64().unwrap(),
            TEMPLATE_RAKE_DIVISOR
        );
        assert_eq!(
            v["constants"]["locktimeThreshold"].as_u64().unwrap(),
            u64::from(LOCKTIME_THRESHOLD)
        );
        let fx = &v["fixtures"];
        let mut asserted = 0usize;
        for case in v["cases"].as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let p = CovenantParams {
                pub_a: pub33(&fx["pubA"]),
                pub_b: pub33(&fx["pubB"]),
                pub_tower: pub33(&fx["pubTower"]),
                pay_pkh_a: pkh20(&case["payPkhA"]),
                pay_pkh_b: pkh20(&case["payPkhB"]),
                rake_pkh: pkh20(&case["rakePkh"]),
                stake_a: case["stakeA"].as_u64().unwrap(),
                stake_b: case["stakeB"].as_u64().unwrap(),
                fee_sats: case["feeSats"].as_u64().unwrap(),
                recovery_height: case["recoveryHeight"].as_u64().unwrap(),
            };
            let got = settle_templates(&p);
            match (
                expected(case, "winnerA"),
                expected(case, "winnerB"),
                expected(case, "tie"),
            ) {
                // Classifier semantics: all-or-nothing — this site derives NO
                // templates when ANY settle exit is unbuildable; the tie is
                // the weakest exit (winner refused implies tie refused), so
                // "tie == null" is exactly the refusal condition.
                (_, _, None) => assert!(
                    got.is_none(),
                    "{name}: SSOT refuses the tie but settle_templates derived {got:?}"
                ),
                (Some(a), Some(b), Some(tie)) => {
                    let [t_a, t_b, t_tie] = got.unwrap_or_else(|| panic!("{name}: refused"));
                    assert_eq!(t_a, a, "{name}/winnerA drifted");
                    assert_eq!(t_b, b, "{name}/winnerB drifted");
                    assert_eq!(t_tie, tie, "{name}/tie drifted");
                }
                other => panic!("{name}: vectors carry a winner without a tie: {other:?}"),
            }
            // The refund pin: this site implements the WEAK boundary (refuses
            // only fee_share > stake; the SSOT refuses at >=). At the
            // divergence point the vectors carry the pinned weak expectation
            // (`refundWeakBoundary`); everywhere else it must equal the SSOT.
            let want_refund = if case.get("refundWeakBoundary").is_some() {
                expected(case, "refundWeakBoundary")
            } else {
                expected(case, "refund")
            };
            assert_eq!(refund_template(&p), want_refund, "{name}/refund drifted");
            // OWED-1145 (bsv-low #1145): the seat shares the owed list serves are the template's own outputs
            assert_eq!(
                refund_shares(p.stake_a, p.stake_b, p.fee_sats).map(|(a, b)| vec![a, b]),
                want_refund
                    .as_ref()
                    .map(|w| w.iter().map(|(sats, _)| *sats).collect::<Vec<_>>()),
                "{name}/refund shares drifted from the template"
            );
            asserted += 4;
        }
        assert!(asserted >= 24 * 4, "vector file unexpectedly small");
    }
}
