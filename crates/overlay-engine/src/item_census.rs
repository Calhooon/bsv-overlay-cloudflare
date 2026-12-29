//! THE ITEM LIMB's static census (lane DOOR-ITEM-LIMB): what one input's two
//! scripts can make the interpreter do to the BYTES of a stack item and to
//! the DEPTH of the stack, read from the scripts' bytes with no allocation
//! and nothing parsed.
//!
//! The door's work estimate charges an opcode that copies, compares, reads
//! as a number or builds an item its one script byte. bsv-rs 0.8.17's
//! interpreter does work that follows the item, the stack or the script, and
//! this census charges that.
//!
//! THE UNIT. A unit is a share of [`crate::engine::DoorBudget::max_item_work`],
//! and the rates weigh the classes against each other. Each rate is at least the
//! dearest opcode of its class measured on `wasm32`, where the Workers run it,
//! and at least twice the dearest measured natively (release profile,
//! aarch64). The measurements are the lane's private record,
//! not this file's; `tests/script_door_item.rs` `item_a*` prints the native
//! ones again.
//!
//! Every opcode of `Spend::execute_opcode` (`src/script/spend.rs`) falls in
//! one class, by what its handler does. T is the bytes an opcode can touch
//! ([`item_charge`]); every opcode of a class is charged [`OPCODE_FLOOR`]
//! beside its bytes:
//!
//! - COPY, T / 8: `OP_DUP`, `2DUP`, `3DUP`, `OVER`, `2OVER`, `TUCK`, `CAT`; and
//!   `PICK`, `ROLL`, `SPLIT`, `LEFT`, `RIGHT` (`OP_NOP5`, `OP_NOP6`) whose
//!   index is STATED: the chunk before is a push of at most 8 bytes, so it is
//!   the operand on top (no jump lands between two chunks, both run or
//!   neither does; QUOTIENT below says which copies keep it stated).
//! - SCAN, T / 2: `INVERT`, `AND`, `OR`, `XOR`, `EQUAL`, `EQUALVERIFY`, which
//!   go byte by byte where the platform does not do them wide.
//! - TRUTH, 3 T: `IF`, `NOTIF`, `VERIFY`, `IFDUP`.
//! - NUMBER, 3 T: every script number read or written, `NUM2BIN`,
//!   `BIN2NUM`, the arithmetic and its comparisons, `WITHIN`, `LSHIFT`,
//!   `RSHIFT` and the numeric shifts `OP_NOP7`, `OP_NOP8`; the indexed copies
//!   above when the index is computed (it is read as a number of any length);
//!   `OP_NOP4` (`SUBSTR`) always; and a `CHECKMULTISIG`, whose two counts are
//!   numbers of any length, beside its checks.
//! - PRODUCT, 128 T: `MUL`.
//! - QUOTIENT, 8 T plus the schoolbook product `b * (a - b)`: `DIV`, `MOD`,
//!   `2MUL` and `2DIV`. A stated divisor of `b` bytes is charged `T * b / 6`
//!   more; a computed one the most any two operands of the bound can cost,
//!   `T * T / 56`. A divisor is STATED when the chunks before the opcode are a
//!   push and then any number of `OP_DUP` and `OP_2DUP`: each leaves a copy of
//!   the top item on top, so the operand on top is the pushed one whatever
//!   stands under it (the same rule names a stated index).
//! - OWN: `SIZE`, `DEPTH` and `VER` build a number of their own and push it:
//!   the floor alone.
//! - DEPTH: `ROLL` shifts every entry above the one it takes
//!   ([`SHIFTED_ENTRY`]); and every opcode asks whether any OPEN CONDITIONAL
//!   is false, so each chunk is charged the conditionals open at it
//!   ([`OPEN_CONDITIONAL`]).
//! - THE SCRIPT: a signature check rebuilds its scriptCode from the locking
//!   script's BYTES, and for a signature without FORKID (an empty one is one)
//!   or with CHRONICLE steps through them an opcode at a time, those after a
//!   top-level `OP_RETURN` included, which are one chunk to every parse. So
//!   each check is charged every byte of both scripts ([`CHECKED_BYTE`]).
//! - THE TRANSACTION: an input that checks a signature is given its own copy
//!   of every other input and of every output, and each check writes them again
//!   into its digest, so each CHECK is charged their count ([`DIGEST_ENTRY`],
//!   [`digest_charge`]). The work limb charges the bytes a check hashes.
//!
//! A chunk that pushes data is cloned and copied several times between the
//! parse and the stack ([`DATA_PUSH`]); any other is [`CHUNK`]. Moves
//! (`SWAP`, `ROT`, `2ROT`, `2SWAP`, `TOALTSTACK`, `FROMALTSTACK`, `NIP`, the
//! drops) touch no item's bytes. The hash opcodes are the work limb's, at the
//! memory limit each.
//!
//! `OP_NOP4` to `OP_NOP8`, `2MUL` and `2DIV` have their effect only at
//! transaction versions above 1; they are charged at every version.

use bsv_rs::script::op::*;

use crate::script_door::Chunks;

/// What an opcode of a class is charged beside its item's bytes: at least
/// twice the dearest measured natively over items of a few bytes.
const OPCODE_FLOOR: u64 = 512;
/// The charge of a chunk whatever it is: at least twice the dearest that
/// pushes no data. It also bounds the census itself, one step a chunk.
const CHUNK: u64 = 128;
/// The charge of a chunk that pushes data of its own (`0x01` to
/// `OP_PUSHDATA4`): at least twice the dearest measured.
const DATA_PUSH: u64 = 512;
/// A stack entry a `ROLL` may shift, 24 bytes.
const SHIFTED_ENTRY: u64 = 3;
/// A conditional open at a chunk.
const OPEN_CONDITIONAL: u64 = 4;
/// A byte of the scripts at a signature check: at least twice the dearest
/// measured, a one-byte opcode after `OP_RETURN` under an empty signature.
const CHECKED_BYTE: u64 = 12;
/// An input or an output of the transaction, for each signature check: at
/// least twice the dearest measured, the copy an input's first check is given
/// of a one-byte script (a further check of the input writes it again, at
/// under a quarter of that).
const DIGEST_ENTRY: u64 = 64;
/// The slack over the largest push where no opcode grows an item: what the
/// interpreter pushes of its own accord is a hash (32 bytes), a version or a
/// count (at most 5).
const OWN_PUSH: u64 = 32;

/// What one script holds that the item limb charges.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ItemCensus {
    bytes: u64,
    chunks: u64,
    /// The hash opcodes: the WORK limb's, counted here for the door's
    /// estimate and charged nothing by this limb.
    hashes: u64,
    data_pushes: u64,
    copies: u64,
    scans: u64,
    truths: u64,
    numbers: u64,
    /// `SIZE`, `DEPTH`, `VER`.
    owns: u64,
    products: u64,
    /// `DIV` and `MOD` whose divisor is computed.
    quotients: u64,
    /// `DIV` and `MOD` over a stated divisor, `2MUL` and `2DIV`; and the
    /// stated divisors' bytes.
    short_quotients: u64,
    divisor_bytes: u64,
    rolls: u64,
    /// Signature checks, weighted as the work limb weighs them.
    checks: u64,
    /// The most entries the script can add to the stack.
    entries: u64,
    /// The open conditionals, summed over the chunks.
    conditionals: u64,
    largest_push: u64,
    /// An opcode that can build an item longer than its operands by more than
    /// a carry: `CAT`, `NUM2BIN`, `MUL`, the numeric left shift.
    grows: bool,
    /// The opcodes whose result can be ONE byte longer than their longest
    /// operand (`ADD`, `SUB`, `1ADD`, `1SUB`, `2MUL`).
    carries: u64,
}

/// What the WORK limb and the script memory read of one script.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WorkCounts {
    pub(crate) bytes: u64,
    pub(crate) chunks: u64,
    pub(crate) hashes: u64,
    pub(crate) checks: u64,
}

impl ItemCensus {
    /// The older limbs' part of the census.
    pub(crate) fn work(&self) -> WorkCounts {
        WorkCounts {
            bytes: self.bytes,
            chunks: self.chunks,
            hashes: self.hashes,
            checks: self.checks,
        }
    }

    pub(crate) fn of(script: &[u8], memory_limit: usize) -> Self {
        let mut census = Self {
            bytes: script.len() as u64,
            ..Self::default()
        };
        let mut open = 0u64;
        // The bytes of the item on top, when the chunks before are a push and
        // copies of the top alone.
        let mut stated: Option<u64> = None;
        let mut before = OP_NOP;
        for (op, pushed) in Chunks::new(script) {
            let pushed = pushed as u64;
            // One step a chunk of the script, so no count here can pass its
            // length; the sums that can are saturating.
            census.chunks += 1;
            census.conditionals = census.conditionals.saturating_add(open);
            if op <= OP_16 {
                census.entries += 1;
                census.data_pushes += u64::from((1..=OP_PUSHDATA4).contains(&op));
                census.largest_push = census.largest_push.max(pushed);
                stated = Some(if op <= OP_PUSHDATA4 { pushed } else { 1 });
                before = op;
                continue;
            }
            let short = stated.is_some_and(|len| len <= 8);
            match op {
                OP_IF | OP_NOTIF => {
                    census.truths += 1;
                    open += 1;
                }
                OP_VERIF | OP_VERNOTIF => open += 1,
                OP_ENDIF => open = open.saturating_sub(1),
                OP_VERIFY => census.truths += 1,
                OP_IFDUP => {
                    census.truths += 1;
                    census.entries += 1;
                }
                OP_DUP | OP_OVER | OP_TUCK => {
                    census.copies += 1;
                    census.entries += 1;
                }
                OP_2DUP | OP_2OVER => {
                    census.copies += 1;
                    census.entries += 2;
                }
                OP_3DUP => {
                    census.copies += 1;
                    census.entries += 3;
                }
                OP_VER | OP_SIZE | OP_DEPTH => {
                    census.owns += 1;
                    census.entries += 1;
                }
                OP_FROMALTSTACK => census.entries += 1,
                OP_PICK | OP_SPLIT | OP_NOP5 | OP_NOP6 | OP_ROLL => {
                    if short {
                        census.copies += 1;
                    } else {
                        census.numbers += 1;
                    }
                    if op == OP_ROLL {
                        census.rolls += 1;
                    }
                }
                OP_CAT => {
                    census.copies += 1;
                    census.grows = true;
                }
                OP_INVERT | OP_AND | OP_OR | OP_XOR | OP_EQUAL | OP_EQUALVERIFY => {
                    census.scans += 1;
                }
                OP_NUM2BIN | OP_NOP7 => {
                    census.numbers += 1;
                    census.grows = true;
                }
                OP_ADD | OP_SUB | OP_1ADD | OP_1SUB => {
                    census.numbers += 1;
                    census.carries += 1;
                }
                OP_BIN2NUM
                | OP_LSHIFT
                | OP_RSHIFT
                | OP_NEGATE
                | OP_ABS
                | OP_NOT
                | OP_0NOTEQUAL
                | OP_BOOLAND
                | OP_BOOLOR
                | OP_NUMEQUAL
                | OP_NUMEQUALVERIFY
                | OP_NUMNOTEQUAL
                | OP_LESSTHAN
                | OP_GREATERTHAN
                | OP_LESSTHANOREQUAL
                | OP_GREATERTHANOREQUAL
                | OP_MIN
                | OP_MAX
                | OP_WITHIN
                | OP_NOP4
                | OP_NOP8 => {
                    census.numbers += 1;
                }
                OP_MUL => {
                    census.products += 1;
                    census.grows = true;
                }
                OP_DIV | OP_MOD => match stated {
                    Some(len) => {
                        census.short_quotients += 1;
                        census.divisor_bytes = census.divisor_bytes.saturating_add(len);
                    }
                    None => census.quotients += 1,
                },
                OP_2MUL | OP_2DIV => {
                    census.short_quotients += 1;
                    census.carries += 1;
                }
                OP_RIPEMD160 | OP_SHA1 | OP_SHA256 | OP_HASH160 | OP_HASH256 => census.hashes += 1,
                OP_CHECKSIG | OP_CHECKSIGVERIFY => {
                    census.checks = census.checks.saturating_add(1);
                }
                // Each signature rebuilds the scriptCode, and there are at
                // most as many as keys: the work census's own weights.
                OP_CHECKMULTISIG | OP_CHECKMULTISIGVERIFY => {
                    census.checks = census.checks.saturating_add(match before {
                        OP_1..=OP_16 => u64::from(before - OP_1 + 1),
                        _ => (memory_limit as u64 / 33).max(1),
                    });
                    census.numbers += 1;
                }
                _ => {}
            }
            // Neither can end or enter a branch, and each leaves a copy of the
            // top item on top.
            if !matches!(op, OP_DUP | OP_2DUP) {
                stated = None;
            }
            before = op;
        }
        census
    }
}

/// The item limb's charge of one input, from the census of its two scripts.
///
/// THE ITEM'S BOUND: `memory_limit` when an opcode can grow an item past its
/// operands (the interpreter refuses a longer one before it is pushed, and
/// holds the main stack's items together under that limit), else the largest
/// push of the two scripts (or a hash, [`OWN_PUSH`]) and a byte for each
/// opcode that can carry: no other opcode's result is longer than its longest
/// operand. An opcode touches at most three items, which stand on the main
/// stack together: three times the bound, at most `memory_limit`.
///
/// THE DEPTH'S BOUND: every entry the two scripts can push. It is NOT capped
/// by the memory limit, which counts an item's bytes and so never counts an
/// EMPTY item: 96,003 of them stand on 32,003 opcodes (measured).
pub(crate) fn item_charge(unlocking: &ItemCensus, locking: &ItemCensus, limit: usize) -> u64 {
    let limit = limit as u64;
    let sum = |field: fn(&ItemCensus) -> u64| field(unlocking).saturating_add(field(locking));
    let item = if unlocking.grows || locking.grows {
        limit
    } else {
        unlocking
            .largest_push
            .max(locking.largest_push)
            .max(OWN_PUSH)
            .saturating_add(sum(|c| c.carries))
            .min(limit)
    };
    let touched = item.saturating_mul(3).min(limit);
    let each = |units: u64| units.saturating_add(OPCODE_FLOOR);
    let linear = touched.saturating_mul(8);
    let data_pushes = sum(|c| c.data_pushes);
    [
        sum(|c| c.chunks)
            .saturating_sub(data_pushes)
            .saturating_mul(CHUNK),
        data_pushes.saturating_mul(DATA_PUSH),
        sum(|c| c.copies).saturating_mul(each(touched / 8)),
        sum(|c| c.scans).saturating_mul(each(touched / 2)),
        sum(|c| c.truths).saturating_mul(each(touched.saturating_mul(3))),
        sum(|c| c.numbers).saturating_mul(each(touched.saturating_mul(3))),
        sum(|c| c.owns).saturating_mul(OPCODE_FLOOR),
        sum(|c| c.products).saturating_mul(each(touched.saturating_mul(128))),
        sum(|c| c.quotients).saturating_mul(each(
            linear.saturating_add(touched.saturating_mul(touched) / 56),
        )),
        sum(|c| c.short_quotients).saturating_mul(each(linear)),
        sum(|c| c.divisor_bytes).saturating_mul(touched) / 6,
        sum(|c| c.rolls)
            .saturating_mul(sum(|c| c.entries))
            .saturating_mul(SHIFTED_ENTRY),
        sum(|c| c.conditionals).saturating_mul(OPEN_CONDITIONAL),
        sum(|c| c.checks)
            .saturating_mul(sum(|c| c.bytes))
            .saturating_mul(CHECKED_BYTE),
    ]
    .into_iter()
    .fold(0u64, u64::saturating_add)
}

/// The item limb's charge of what one input's signature checks read of its
/// transaction, whose inputs and outputs are `entries` together, once for each
/// check: none for an input that checks no signature, which the walk runs
/// without them.
pub(crate) fn digest_charge(unlocking: &ItemCensus, locking: &ItemCensus, entries: usize) -> u64 {
    unlocking
        .checks
        .saturating_add(locking.checks)
        .saturating_mul(entries as u64)
        .saturating_mul(DIGEST_ENTRY)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: usize = 128 * 1024;

    fn charge(unlock: &[u8], lock: &[u8]) -> u64 {
        item_charge(
            &ItemCensus::of(unlock, LIMIT),
            &ItemCensus::of(lock, LIMIT),
            LIMIT,
        )
    }

    fn push(len: usize) -> Vec<u8> {
        let mut s = vec![OP_PUSHDATA4];
        s.extend_from_slice(&(len as u32).to_le_bytes());
        s.extend(vec![0u8; len]);
        s
    }

    /// Each class's charge over an item of 30,000 bytes (90,000 touched), by
    /// the formula written out; and the bound of a script that grows items.
    #[test]
    fn item_the_charge_of_each_class() {
        let item = push(30_000);
        let t = 90_000u64;
        // The item's push, `chunks` bare chunks and `ops` opcodes of a class.
        let base = |chunks: u64, ops: u64| DATA_PUSH + chunks * CHUNK + ops * OPCODE_FLOOR;
        assert_eq!(charge(&item, &[OP_DUP]), base(1, 1) + t / 8);
        assert_eq!(charge(&item, &[OP_XOR]), base(1, 1) + t / 2);
        assert_eq!(charge(&item, &[OP_IFDUP]), base(1, 1) + 3 * t);
        assert_eq!(charge(&item, &[OP_NOT]), base(1, 1) + 3 * t);
        // A stated index is a copy, a computed one is read as a number.
        assert_eq!(charge(&item, &[OP_2, OP_PICK]), base(2, 1) + t / 8);
        assert_eq!(charge(&item, &[OP_PICK]), base(1, 1) + 3 * t);
        // A stated divisor, a computed one.
        assert_eq!(charge(&item, &[OP_2, OP_MOD]), base(2, 1) + 8 * t + t / 6);
        assert_eq!(charge(&item, &[OP_MOD]), base(1, 1) + 8 * t + t * t / 56);
        // MUL grows: the memory limit is the bound.
        assert_eq!(charge(&item, &[OP_MUL]), base(1, 1) + 128 * LIMIT as u64);
        assert_eq!(
            charge(&item, &[OP_CAT, OP_DUP]),
            base(2, 2) + 2 * (LIMIT as u64 / 8)
        );
        // Depth: the pushes of both scripts, for each ROLL; the open
        // conditionals, at each chunk under them.
        assert_eq!(
            charge(&[], &[OP_1, OP_1, OP_1, OP_1, OP_ROLL]),
            5 * CHUNK + OPCODE_FLOOR + 3 * OWN_PUSH / 8 + 4 * SHIFTED_ENTRY
        );
        assert_eq!(
            charge(&[], &[OP_1, OP_IF, OP_NOP, OP_NOP, OP_ENDIF]),
            5 * CHUNK + OPCODE_FLOOR + 9 * OWN_PUSH + 3 * OPEN_CONDITIONAL
        );
        // A number of the interpreter's own.
        for op in [OP_SIZE, OP_DEPTH, OP_VER] {
            assert_eq!(charge(&[], &[op]), CHUNK + OPCODE_FLOOR);
        }
    }

    /// A divisor or an index is STATED through copies of the top, and through
    /// nothing else: every other opcode between the push and the division
    /// leaves the computed charge, though it might keep the item on top.
    #[test]
    fn item_a_stated_divisor_survives_copies_of_the_top_alone() {
        let divided = |between: &[u8]| {
            let mut lock = push(33);
            lock.extend_from_slice(between);
            lock.push(OP_MOD);
            let census = ItemCensus::of(&lock, LIMIT);
            (
                census.quotients,
                census.short_quotients,
                census.divisor_bytes,
            )
        };
        for copies in [&[][..], &[OP_DUP], &[OP_2DUP, OP_2DUP], &[OP_2DUP, OP_DUP]] {
            assert_eq!(divided(copies), (0, 1, 33), "{copies:?}");
        }
        // (What follows a top-level OP_RETURN is no opcode.)
        for op in (OP_NOP..=OP_NOP10).filter(|op| ![OP_DUP, OP_2DUP, OP_RETURN].contains(op)) {
            for between in [vec![op], vec![op, OP_DUP], vec![OP_2DUP, op]] {
                assert_eq!(divided(&between).0, 1, "{between:?}");
            }
        }
        // A copy with no push before it states nothing.
        assert_eq!(ItemCensus::of(&[OP_2DUP, OP_MOD], LIMIT).quotients, 1);
    }

    /// THE STATED SIZE IS THE ITEM'S, for every script: over random scripts
    /// (pushes of many sizes, every opcode that moves or copies an item,
    /// branches taken and not), wherever the census calls the operand on top
    /// stated the INTERPRETER finds an item of exactly that size there.
    #[test]
    fn item_the_interpreter_holds_what_the_census_calls_stated() {
        use bsv_rs::script::{LockingScript, Script, Spend, SpendParams, UnlockingScript};
        const OPS: [u8; 24] = [
            OP_DUP,
            OP_DUP,
            OP_2DUP,
            OP_2DUP,
            OP_2DUP,
            OP_3DUP,
            OP_OVER,
            OP_2OVER,
            OP_TUCK,
            OP_SWAP,
            OP_ROT,
            OP_DROP,
            OP_NIP,
            OP_2SWAP,
            OP_2ROT,
            OP_CAT,
            OP_SIZE,
            OP_IFDUP,
            OP_TOALTSTACK,
            OP_NOP,
            OP_IF,
            OP_NOTIF,
            OP_ELSE,
            OP_ENDIF,
        ];
        let mut rng = 0x5eed_1234_9876_4321_u64;
        let mut next = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        let mut held = 0;
        for round in 0..6_000u32 {
            let mut lock = vec![];
            for i in 0..14 {
                lock.extend(push(100 + i));
            }
            let mut open = 0i32;
            for _ in 0..2 + next() % 10 {
                if next().is_multiple_of(3) {
                    lock.extend(push(2 + (next() % 40) as usize));
                    continue;
                }
                match OPS[(next() % OPS.len() as u64) as usize] {
                    op @ (OP_IF | OP_NOTIF) => {
                        lock.push(OP_0 + (next() % 2) as u8 * OP_1);
                        lock.push(op);
                        open += 1;
                    }
                    OP_ELSE | OP_ENDIF if open == 0 => {}
                    OP_ENDIF => {
                        lock.push(OP_ENDIF);
                        open -= 1;
                    }
                    op => lock.push(op),
                }
            }
            // What the census reads the next opcode's top operand as.
            let bytes = |script: &[u8]| ItemCensus::of(script, LIMIT).divisor_bytes;
            let mut divided = lock.clone();
            divided.push(OP_MOD);
            if ItemCensus::of(&divided, LIMIT).quotients > ItemCensus::of(&lock, LIMIT).quotients {
                continue;
            }
            let stated = bytes(&divided) - bytes(&lock);
            lock.extend([OP_SIZE, 1, stated as u8, OP_EQUALVERIFY]);
            lock.extend(std::iter::repeat_n(OP_ENDIF, open.max(0) as usize));
            lock.push(OP_1);
            let ran = Spend::new(SpendParams {
                source_txid: [0; 32],
                source_output_index: 0,
                source_satoshis: 1,
                locking_script: LockingScript::from_script(Script::from_binary(&lock).unwrap()),
                transaction_version: 2,
                other_inputs: vec![],
                outputs: vec![],
                input_index: 0,
                unlocking_script: UnlockingScript::from_script(Script::from_binary(&[]).unwrap()),
                input_sequence: u32::MAX,
                lock_time: 0,
                memory_limit: Some(LIMIT),
                work_limit: None,
            })
            .validate();
            match ran {
                Ok(true) => held += 1,
                other => {
                    let words = format!("{other:?}");
                    assert!(
                        !words.contains("EQUALVERIFY"),
                        "round {round}, {stated} bytes stated: {words}: {lock:?}"
                    );
                }
            }
        }
        println!("the item on top was the stated one in {held} scripts");
        assert!(held > 1_000, "{held}");
    }

    /// A chunk that pushes data is dearer than a bare one, a small number is
    /// a bare one; and a check is charged every byte of the scripts, the ones
    /// after a top-level `OP_RETURN` too, which are one chunk.
    #[test]
    fn item_a_data_push_and_the_bytes_a_check_steps_through() {
        assert_eq!(charge(&[], &[1, 0x42]), DATA_PUSH);
        assert_eq!(charge(&[], &[OP_PUSHDATA1, 1, 0x42]), DATA_PUSH);
        assert_eq!(charge(&[], &[OP_0, OP_1NEGATE, OP_16]), 3 * CHUNK);
        assert_eq!(
            charge(&[], &[OP_NOP, OP_CHECKSIG]),
            2 * CHUNK + 2 * CHECKED_BYTE
        );
        assert_eq!(
            charge(&[], &[OP_3, OP_CHECKMULTISIG]),
            2 * CHUNK + 3 * 2 * CHECKED_BYTE + OPCODE_FLOOR + 9 * OWN_PUSH
        );
        let mut tail = vec![OP_CHECKSIG, OP_RETURN];
        tail.extend([OP_NOP; 1_000]);
        assert_eq!(charge(&[], &tail), 2 * CHUNK + 1_002 * CHECKED_BYTE);
    }

    /// The copies of the transaction: each input and output is charged once for
    /// each signature check an input makes; an input that checks none is
    /// charged none.
    #[test]
    fn item_the_copies_a_signed_input_is_given() {
        let of = |lock: &[u8]| ItemCensus::of(lock, LIMIT);
        let none = of(&[]);
        assert_eq!(digest_charge(&none, &of(&[OP_SHA256]), 1_000), 0);
        for lock in [
            vec![OP_CHECKSIG],
            vec![OP_CHECKSIGVERIFY; 9],
            vec![OP_1, OP_CHECKMULTISIG],
        ] {
            let charged = digest_charge(&none, &of(&lock), 1_000);
            let checks = of(&lock).checks;
            assert_eq!(charged, checks * 1_000 * DIGEST_ENTRY);
        }
        assert_eq!(digest_charge(&none, &of(&[OP_CHECKSIG]), 0), 0);
    }

    /// Every sum saturates: a caller's memory limit as wide as the platform's
    /// counts a computed key count at its most, many times over.
    #[test]
    fn item_no_count_wraps_under_any_memory_limit() {
        let lock = [OP_CHECKMULTISIG; 40];
        let census = ItemCensus::of(&lock, usize::MAX);
        assert!(census.checks >= usize::MAX as u64 / 33 * 33);
        assert_eq!(item_charge(&census, &census, usize::MAX), u64::MAX);
        let numbers = ItemCensus::of(&[OP_CAT, OP_MUL, OP_DIV, OP_ROLL], usize::MAX);
        assert_eq!(item_charge(&numbers, &numbers, usize::MAX), u64::MAX);
    }

    /// The carry: without an opcode that grows an item, each addition may
    /// lengthen it by a byte, and the bound counts it.
    #[test]
    fn item_a_carry_is_a_byte_of_the_bound() {
        let item = push(1_000);
        let one = charge(&item, &[OP_1ADD]);
        let two = charge(&item, &[OP_1ADD, OP_1ADD]);
        let number = |len: u64| OPCODE_FLOOR + 3 * len * 3;
        assert_eq!(one, DATA_PUSH + CHUNK + number(1_001));
        assert_eq!(two, DATA_PUSH + 2 * CHUNK + 2 * number(1_002));
    }

    /// EVERY OPCODE HAS ITS CLASS: the ones the census charges nothing past
    /// their chunk are exactly these. An opcode a later SDK gives an effect
    /// to is looked at here at that bump.
    #[test]
    fn item_the_opcodes_charged_as_a_chunk_alone() {
        let item = push(30_000);
        let nop = charge(&item, &[OP_NOP]);
        let free: Vec<u8> = (OP_NOP..=OP_NOP10)
            .filter(|op| charge(&item, &[*op]) == nop)
            .collect();
        assert_eq!(
            free,
            vec![
                OP_NOP,
                OP_VERIF,
                OP_VERNOTIF,
                OP_ELSE,
                OP_ENDIF,
                OP_RETURN,
                OP_TOALTSTACK,
                OP_FROMALTSTACK,
                OP_2DROP,
                OP_2ROT,
                OP_2SWAP,
                OP_DROP,
                OP_NIP,
                OP_ROT,
                OP_SWAP,
                0x89, // reserved: refused when executed
                0x8a,
                OP_RIPEMD160,
                OP_SHA1,
                OP_SHA256,
                OP_HASH160,
                OP_HASH256,
                OP_CODESEPARATOR,
                OP_NOP1,
                OP_NOP2,
                OP_NOP3,
                OP_NOP9,
                OP_NOP10,
            ]
        );
    }
}
