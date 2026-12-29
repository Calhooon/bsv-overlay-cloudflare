//! Lane DOOR-ITEM-LIMB: what an opcode costs by the BYTES of the item it
//! touches, and by the DEPTH of the stack it shifts.
//!
//! THE PINS (`item_d*`, `item_h*`): each shape whose walk follows its items'
//! bytes or its depth is past the item limb, by the door's own answer and not by a clock,
//! and an ungated submit of it broadcasts, asks and writes nothing; the
//! honest scripts of the repository's fixtures are inside it with room.
//!
//! PART A, the measurements (`item_a*`, `#[ignore]`: they print, they pin
//! nothing). Valid scripts of our own, run by our own engine in memory: one
//! transaction whose single input spends output 0 of a carried UNPROVEN
//! parent, whose lock is the shape under test. Run them in the release
//! profile:
//!
//! `cargo test --release -p bsv-overlay-engine --features memory-storage
//! --test script_door_item item_a -- --ignored --nocapture --test-threads=1`
// bsv-stack-lean #134: test code
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bsv_overlay_engine::broadcaster::ArcBroadcaster;
use bsv_overlay_engine::builder::EngineBuilder;
use bsv_overlay_engine::engine::{
    DoorBudget, DoorEstimate, DoorLimb, Engine, EngineError, WalkCouldNotRun, WalkLimb, WalkStats,
};
use bsv_overlay_engine::storage::memory::MemoryStorage;
use bsv_overlay_engine::topic_manager::{TopicManager, TopicManagerError};
use bsv_overlay_engine::types::{
    AdmittanceInstructions, ServiceMetadata, SubmitMode, TaggedBEEF, TopicAdmittanceContext,
};
use bsv_rs::primitives::{sha256d, to_var_int};
use bsv_rs::script::op::*;
use bsv_rs::script::Script;
use bsv_rs::transaction::{Beef, MerklePath, MerklePathLeaf, Transaction};

#[path = "support/door_walk.rs"]
mod door_walk;

type Hash32 = [u8; 32];

// ── Bodies written byte by byte (as `script_door_fold.rs`) ──────────────

fn raw_tx(prevs: &[(Hash32, u32)], unlock: &[u8], locks: &[Vec<u8>]) -> Vec<u8> {
    // Version 2: script numbers need not be minimal, so an item of zeros is
    // a number, and the post-Chronicle opcodes are live.
    let mut raw = 2u32.to_le_bytes().to_vec();
    raw.extend(to_var_int(prevs.len() as u64));
    for (prev, vout) in prevs {
        raw.extend_from_slice(prev);
        raw.extend_from_slice(&vout.to_le_bytes());
        raw.extend(to_var_int(unlock.len() as u64));
        raw.extend_from_slice(unlock);
        raw.extend_from_slice(&u32::MAX.to_le_bytes());
    }
    raw.extend(to_var_int(locks.len() as u64));
    for lock in locks {
        raw.extend_from_slice(&1_000u64.to_le_bytes());
        raw.extend(to_var_int(lock.len() as u64));
        raw.extend_from_slice(lock);
    }
    raw.extend_from_slice(&0u32.to_le_bytes());
    raw
}

fn display(wire: &Hash32) -> String {
    let mut bytes = *wire;
    bytes.reverse();
    hex::encode(bytes)
}

/// A proven funding paying `OP_1`s, an unproven parent locked by `lock` in
/// each of its `inputs` outputs, and the subject spending them all, each with
/// `unlock`.
fn body_of_inputs(unlock: &[u8], lock: &[u8], inputs: usize) -> (Vec<u8>, String) {
    let funding = raw_tx(&[([0xaa; 32], 0)], &[], &vec![vec![OP_1]; inputs]);
    let funding_txid = sha256d(&funding);
    let all = |txid: Hash32| (0..inputs as u32).map(|v| (txid, v)).collect::<Vec<_>>();
    let parent = raw_tx(&all(funding_txid), &[], &vec![lock.to_vec(); inputs]);
    let subject = raw_tx(&all(sha256d(&parent)), unlock, &[vec![OP_1]]);
    let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
    body.extend(to_var_int(800_000));
    body.extend_from_slice(&[0x01, 0x01, 0x00, 0x02]);
    body.extend_from_slice(&funding_txid);
    body.push(3);
    body.extend_from_slice(&funding);
    body.extend_from_slice(&[0x01, 0x00]);
    body.extend_from_slice(&parent);
    body.push(0x00);
    body.extend_from_slice(&subject);
    body.push(0x00);
    (body, display(&sha256d(&subject)))
}

/// One lock spent by `spenders` unproven transactions, each its own (a lock
/// time apart), and the subject spending those: one outpoint, many spenders.
fn body_of_spenders(unlock: &[u8], lock: &[u8], spenders: usize) -> (Vec<u8>, String) {
    let funding = raw_tx(&[([0xaa; 32], 0)], &[], &[vec![OP_1]]);
    let parent = raw_tx(&[(sha256d(&funding), 0)], &[], &[lock.to_vec()]);
    let mut spends = vec![];
    for i in 0..spenders as u32 {
        let mut spend = raw_tx(&[(sha256d(&parent), 0)], unlock, &[vec![OP_1]]);
        let end = spend.len() - 4;
        spend[end..].copy_from_slice(&(i + 1).to_le_bytes());
        spends.push(spend);
    }
    let prevs: Vec<_> = spends.iter().map(|s| (sha256d(s), 0)).collect();
    let subject = raw_tx(&prevs, &[], &[vec![OP_1]]);
    let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
    body.extend(to_var_int(800_000));
    body.extend_from_slice(&[0x01, 0x01, 0x00, 0x02]);
    body.extend_from_slice(&sha256d(&funding));
    body.extend(to_var_int(spenders as u64 + 3));
    body.extend_from_slice(&funding);
    body.extend_from_slice(&[0x01, 0x00]);
    for tx in std::iter::once(&parent).chain(&spends).chain([&subject]) {
        body.extend_from_slice(tx);
        body.push(0x00);
    }
    (body, display(&sha256d(&subject)))
}

fn body_of(unlock: &[u8], lock: &[u8]) -> (Vec<u8>, String) {
    body_of_inputs(unlock, lock, 1)
}

fn push(data: &[u8]) -> Vec<u8> {
    let mut script = match data.len() {
        0..=0x4b => vec![data.len() as u8],
        0x4c..=0xff => vec![OP_PUSHDATA1, data.len() as u8],
        0x100..=0xffff => {
            let mut s = vec![OP_PUSHDATA2];
            s.extend_from_slice(&(data.len() as u16).to_le_bytes());
            s
        }
        _ => {
            let mut s = vec![OP_PUSHDATA4];
            s.extend_from_slice(&(data.len() as u32).to_le_bytes());
            s
        }
    };
    script.extend_from_slice(data);
    script
}

/// A non-negative script number.
fn num(n: u32) -> Vec<u8> {
    let mut bytes = n.to_le_bytes().to_vec();
    while bytes.last() == Some(&0) {
        bytes.pop();
    }
    if bytes.last().is_some_and(|b| b & 0x80 != 0) {
        bytes.push(0);
    }
    push(&bytes)
}

fn cat(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

fn engine() -> Engine {
    EngineBuilder::new(Box::new(MemoryStorage::new())).build()
}

/// The engine with the item limb lifted: what the walk was before it.
fn unlimited() -> Engine {
    EngineBuilder::new(Box::new(MemoryStorage::new()))
        .with_walk_budget(DoorBudget::DEFAULT.with_max_item_work(u64::MAX))
        .build()
}

/// A walk to its end, and the item figure the door's estimate reads from the
/// same bytes: a walk's statistics name none ([`DoorEstimate::item_work`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Walked {
    stats: WalkStats,
    item_work: u64,
}

impl std::ops::Deref for Walked {
    type Target = WalkStats;
    fn deref(&self) -> &WalkStats {
        &self.stats
    }
}

/// `verdict`, `engine`'s walk of `body`, with its item figure.
fn with_item(
    engine: &Engine,
    body: &[u8],
    subject: &str,
    verdict: Result<WalkStats, EngineError>,
) -> Result<Walked, EngineError> {
    let stats = verdict?;
    let read: DoorEstimate = engine
        .door_estimate(body, subject)
        .expect("walked, so inside every static limb");
    Ok(Walked {
        stats,
        item_work: read.item_work,
    })
}

fn walk(engine: &Engine, unlock: &[u8], lock: &[u8]) -> (Result<Walked, EngineError>, Duration) {
    let (body, subject) = body_of(unlock, lock);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let started = Instant::now();
    let verdict = runtime.block_on(engine.verify_scripts_only(&body, &subject));
    let took = started.elapsed();
    (with_item(engine, &body, &subject, verdict), took)
}

fn say(verdict: &Result<Walked, EngineError>) -> String {
    match verdict {
        Ok(stats) => format!(
            "walked, valid, work {} ({:.2} %), memory {} ({:.2} %), item {} ({:.2} %)",
            stats.work_bytes,
            stats.work_bytes as f64 * 100.0 / DoorBudget::DEFAULT.max_work_bytes as f64,
            stats.memory_bytes,
            stats.memory_bytes as f64 * 100.0 / DoorBudget::DEFAULT.max_memory_bytes as f64,
            stats.item_work,
            stats.item_work as f64 * 100.0 / DoorBudget::DEFAULT.max_item_work as f64
        ),
        Err(e) => {
            let words = e.to_string();
            words.chars().take(230).collect()
        }
    }
}

/// `setup`, then `round` `n` times, then `tail`, over `unlock`.
struct Shape {
    name: String,
    unlock: Vec<u8>,
    setup: Vec<u8>,
    round: Vec<u8>,
    tail: Vec<u8>,
}

fn shape(name: &str, unlock: Vec<u8>, setup: &[u8], round: &[u8], tail: &[u8]) -> Shape {
    Shape {
        name: name.into(),
        unlock,
        setup: setup.to_vec(),
        round: round.to_vec(),
        tail: tail.to_vec(),
    }
}

impl Shape {
    fn lock(&self, n: usize) -> Vec<u8> {
        cat(&[&self.setup, &self.round.repeat(n), &self.tail])
    }
}

fn run(engine: &Engine, shape: &Shape, n: usize) -> Duration {
    let lock = shape.lock(n);
    let (verdict, took) = walk(engine, &shape.unlock, &lock);
    println!(
        "| {} | {n} | {} | {:.3} s | {} |",
        shape.name,
        shape.unlock.len() + lock.len(),
        took.as_secs_f64(),
        say(&verdict)
    );
    took
}

/// A1 to A4 as the brief names them, at N = 1,000, 10,000 and 100,000, and at
/// the most rounds the memory limb lets through.
#[test]
#[ignore = "a measurement (Part A): run in the release profile"]
fn item_a1_to_a4_the_shapes() {
    let engine = unlimited();
    println!("| shape | N | script bytes | wall | door |\n|---|---|---|---|---|");
    let z = |len: usize| push(&vec![0u8; len]);
    let drop1 = [OP_DROP, OP_1];
    let shapes = [
        (
            shape(
                "A1 IFDUP over 100,000 zeros",
                z(100_000),
                &[],
                &[OP_IFDUP],
                &drop1,
            ),
            90_000,
        ),
        (
            shape(
                "A2 DUP DROP over 100,000",
                z(100_000),
                &[],
                &[OP_DUP, OP_DROP],
                &drop1,
            ),
            45_000,
        ),
        (
            shape(
                "A2 DUP DROP over 65,000",
                z(65_000),
                &[],
                &[OP_DUP, OP_DROP],
                &drop1,
            ),
            45_000,
        ),
        (
            shape(
                "A3 DUP NOT DROP over 65,000",
                z(65_000),
                &[],
                &[OP_DUP, OP_NOT, OP_DROP],
                &drop1,
            ),
            30_000,
        ),
        (
            shape(
                "A3 DUP DUP EQUALVERIFY over 43,000",
                z(43_000),
                &[],
                &[OP_DUP, OP_DUP, OP_EQUALVERIFY],
                &drop1,
            ),
            30_000,
        ),
    ];
    for (s, most) in &shapes {
        for n in [1_000, 10_000, 100_000, *most] {
            run(&engine, s, n);
        }
    }
    for k in [10_000usize, 48_000, 100_000] {
        let deep = num(k as u32 - 1);
        for (name, index, round) in [
            ("ROLL the deepest", &deep, vec![OP_ROLL]),
            ("ROLL index 3", &num(3), vec![OP_ROLL]),
            ("PICK DROP the deepest", &deep, vec![OP_PICK, OP_DROP]),
            ("PICK DROP index 3", &num(3), vec![OP_PICK, OP_DROP]),
        ] {
            // The one-byte items in the lock: K chunks.
            let s = shape(
                &format!("A4 {k} items, {name}"),
                vec![],
                &vec![OP_1; k],
                &cat(&[index, &round]),
                &[],
            );
            for n in [1_000, 10_000, 22_000] {
                run(&engine, &s, n);
            }
        }
    }
    // The empty items three an opcode: a depth the memory limit never counts.
    let depth = 3 + 3 * 32_000u32;
    let s = shape(
        "A4 96,003 EMPTY items by 3DUP, ROLL the deepest",
        vec![],
        &cat(&[&[OP_0; 3], &vec![OP_3DUP; 32_000]]),
        &cat(&[&num(depth - 1), &[OP_ROLL]]),
        &[OP_1],
    );
    run(&engine, &s, 30_000);
}

/// Every opcode whose handler reads, copies, compares or builds an item
/// whole: the wall time of a round over an item of `Z` bytes, in ns a byte
/// (the round's supporting copies measured apart and taken off).
#[test]
#[ignore = "a measurement (Part A): run in the release profile"]
fn item_a3b_every_opcode_kind_by_the_byte() {
    let engine = unlimited();
    // A number with no zero byte: a truth test ends at its first byte, a
    // comparison or an arithmetic step reads it whole.
    let full = |len: usize| push(&vec![0x5a_u8; len]);
    let zeros = |len: usize| push(&vec![0u8; len]);
    let truthy_last = |len: usize| {
        let mut v = vec![0u8; len];
        v[len - 1] = 1;
        push(&v)
    };
    let size = 40_000usize;
    let per = |s: &Shape, n: usize| {
        let (verdict, took) = walk(&engine, &s.unlock, &s.lock(n));
        assert!(verdict.is_ok(), "{}: {}", s.name, say(&verdict));
        took.as_secs_f64() * 1e9 / n as f64
    };
    let drop1 = [OP_DROP, OP_1];
    let copy = per(
        &shape("dup", full(size), &[], &[OP_DUP, OP_DROP], &drop1),
        5_000,
    );
    println!(
        "DUP DROP: {copy:.0} ns a round, {:.4} ns a byte",
        copy / size as f64
    );
    println!("| opcode | copies taken off | ns a byte of the item ({size}) |\n|---|---|---|");
    let half = num(size as u32 / 2);
    let whole = num(size as u32);
    let rows: Vec<(&str, Vec<u8>, usize, Vec<u8>)> = vec![
        ("OP_IFDUP (zeros)", zeros(size), 0, vec![OP_IFDUP]),
        (
            "OP_VERIFY (last byte set)",
            truthy_last(size),
            1,
            vec![OP_DUP, OP_VERIFY],
        ),
        (
            "OP_IF (zeros)",
            zeros(size),
            1,
            vec![OP_DUP, OP_IF, OP_ENDIF],
        ),
        (
            "OP_NOTIF (zeros)",
            zeros(size),
            1,
            vec![OP_DUP, OP_NOTIF, OP_ENDIF],
        ),
        (
            "OP_OVER",
            cat(&[&full(size), &[OP_1]]),
            0,
            vec![OP_OVER, OP_DROP],
        ),
        (
            "OP_TUCK",
            cat(&[&[OP_1], &full(size)]),
            0,
            vec![OP_TUCK, OP_DROP, OP_SWAP],
        ),
        (
            "OP_2DUP",
            cat(&[&[OP_1], &full(size)]),
            0,
            vec![OP_2DUP, OP_2DROP],
        ),
        ("OP_PICK", full(size), 0, vec![OP_0, OP_PICK, OP_DROP]),
        ("OP_ROLL", full(size), 0, vec![OP_0, OP_ROLL]),
        (
            "OP_TOALTSTACK, FROMALTSTACK",
            full(size),
            0,
            vec![OP_TOALTSTACK, OP_FROMALTSTACK],
        ),
        ("OP_SWAP", cat(&[&[OP_1], &full(size)]), 0, vec![OP_SWAP]),
        ("OP_SIZE", full(size), 0, vec![OP_SIZE, OP_DROP]),
        (
            "OP_CAT (with an empty one)",
            full(size),
            0,
            vec![OP_0, OP_CAT],
        ),
        (
            "OP_CAT (item + item)",
            full(size),
            2,
            vec![OP_DUP, OP_DUP, OP_CAT, OP_DROP],
        ),
        (
            "OP_SPLIT",
            full(size),
            1,
            cat(&[&[OP_DUP], &half, &[OP_SPLIT, OP_2DROP]]),
        ),
        (
            "OP_NUM2BIN (same size)",
            full(size),
            1,
            cat(&[&[OP_DUP], &whole, &[OP_NUM2BIN, OP_DROP]]),
        ),
        (
            "OP_NUM2BIN (1 to size)",
            full(size),
            0,
            cat(&[&[OP_1], &whole, &[OP_NUM2BIN, OP_DROP]]),
        ),
        (
            "OP_BIN2NUM",
            full(size),
            1,
            vec![OP_DUP, OP_BIN2NUM, OP_DROP],
        ),
        ("OP_INVERT", full(size), 0, vec![OP_INVERT]),
        (
            "OP_AND",
            full(size),
            2,
            vec![OP_DUP, OP_DUP, OP_AND, OP_DROP],
        ),
        (
            "OP_EQUAL",
            full(size),
            2,
            vec![OP_DUP, OP_DUP, OP_EQUAL, OP_DROP],
        ),
        ("OP_LSHIFT (3 bits)", full(size), 0, vec![OP_3, OP_LSHIFT]),
        ("OP_RSHIFT (3 bits)", full(size), 0, vec![OP_3, OP_RSHIFT]),
        ("OP_LSHIFTNUM (0 bits)", full(size), 0, vec![OP_0, OP_NOP7]),
        (
            "OP_RSHIFTNUM (3 bits)",
            full(size),
            1,
            vec![OP_DUP, OP_3, OP_NOP8, OP_DROP],
        ),
        (
            "OP_SUBSTR",
            full(size),
            1,
            cat(&[&[OP_DUP, OP_0], &whole, &[OP_NOP4, OP_DROP]]),
        ),
        ("OP_LEFT", full(size), 0, cat(&[&whole, &[OP_NOP5]])),
        ("OP_NEGATE", full(size), 0, vec![OP_NEGATE]),
        ("OP_ABS", full(size), 0, vec![OP_ABS]),
        ("OP_1ADD", full(size), 0, vec![OP_1ADD]),
        ("OP_NOT", full(size), 1, vec![OP_DUP, OP_NOT, OP_DROP]),
        (
            "OP_0NOTEQUAL",
            full(size),
            1,
            vec![OP_DUP, OP_0NOTEQUAL, OP_DROP],
        ),
        (
            "OP_ADD (item + item)",
            full(size),
            2,
            vec![OP_DUP, OP_DUP, OP_ADD, OP_DROP],
        ),
        (
            "OP_SUB",
            full(size),
            2,
            vec![OP_DUP, OP_DUP, OP_SUB, OP_DROP],
        ),
        (
            "OP_NUMEQUAL",
            full(size),
            2,
            vec![OP_DUP, OP_DUP, OP_NUMEQUAL, OP_DROP],
        ),
        (
            "OP_BOOLAND",
            full(size),
            2,
            vec![OP_DUP, OP_DUP, OP_BOOLAND, OP_DROP],
        ),
        (
            "OP_MAX",
            full(size),
            2,
            vec![OP_DUP, OP_DUP, OP_MAX, OP_DROP],
        ),
        (
            "OP_WITHIN (one long)",
            full(size),
            1,
            vec![OP_DUP, OP_0, OP_1, OP_WITHIN, OP_DROP],
        ),
        ("OP_2MUL, OP_2DIV", full(size), 0, vec![OP_2MUL, OP_2DIV]),
    ];
    for (name, unlock, copies, round) in rows {
        let tail =
            if name == "OP_TUCK" || name == "OP_2DUP" || name == "OP_SWAP" || name == "OP_OVER" {
                vec![OP_2DROP, OP_1]
            } else {
                drop1.to_vec()
            };
        let ns = per(&shape(name, unlock, &[], &round, &tail), 2_000);
        let own = ns - copies as f64 * copy;
        println!("| {name} | {copies} | {:.4} |", own / size as f64);
    }
}

/// `OP_MUL`, `OP_DIV`, `OP_MOD`: past linear in their operands.
#[test]
#[ignore = "a measurement (Part A): run in the release profile"]
fn item_a3c_the_multiplications() {
    let engine = unlimited();
    println!("| opcode | operands (bytes) | ms an opcode | ns a byte of both |\n|---|---|---|---|");
    for (name, op) in [("OP_MUL", OP_MUL), ("OP_DIV", OP_DIV), ("OP_MOD", OP_MOD)] {
        for (a, b) in [
            (32usize, 32usize),
            (500, 500),
            (4_000, 4_000),
            (16_000, 16_000),
            (30_000, 30_000),
            (43_000, 43_000),
            (64_000, 64_000),
            (43_000, 21_500),
            (80_000, 40_000),
            (87_000, 43_000),
            (100_000, 30_000),
            (120_000, 10_000),
            (120_000, 1_000),
            (120_000, 100),
            (120_000, 8),
        ] {
            // The operands are pushed once and copied each round where the
            // stack's 131,072 bytes allow; else pushed each round.
            let n = if a + b > 60_000 { 6 } else { 60 };
            let mut x = vec![0xd7_u8; a];
            x[a - 1] = 0x7f;
            let mut y = vec![0x93_u8; b];
            y[b - 1] = 0x7f;
            let round = cat(&[&push(&x), &push(&y), &[op, OP_DROP]]);
            let s = shape(name, vec![], &[], &round, &[OP_1]);
            let (verdict, took) = walk(&engine, &s.unlock, &s.lock(n));
            if verdict.is_err() {
                println!("| {name} | {a}, {b} | - | {} |", say(&verdict));
                continue;
            }
            let ms = took.as_secs_f64() * 1e3 / n as f64;
            println!(
                "| {name} | {a}, {b} | {ms:.4} | {:.2} |",
                ms * 1e6 / (a + b) as f64
            );
        }
    }
}

/// Two more costs the estimate does not see, found reading the interpreter:
/// the OPEN CONDITIONALS every opcode scans, and the lock's bytes a
/// signature check copies for its scriptCode.
#[test]
#[ignore = "a measurement (Part A): run in the release profile"]
fn item_a6_conditionals_and_subscripts() {
    let engine = unlimited();
    println!("| shape | N | script bytes | wall | door |\n|---|---|---|---|---|");
    for d in [1_000usize, 10_000, 24_000] {
        // d open conditionals, all true, then 90,000 - 3 d NOPs under them.
        let mut lock = [OP_1, OP_IF].repeat(d);
        lock.extend(vec![OP_NOP; 90_000 - 3 * d]);
        lock.extend(vec![OP_ENDIF; d]);
        lock.push(OP_1);
        run(
            &engine,
            &shape(
                &format!("A6 {d} open conditionals under NOPs"),
                vec![],
                &lock,
                &[],
                &[],
            ),
            0,
        );
    }
    let generator =
        hex::decode("0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798").unwrap();
    // `<DER r = 1, s = 1, hash type>`: well formed, verifies nothing.
    let signature =
        |hash_type: u8| push(&[0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01, hash_type]);
    for (name, sig) in [
        ("empty", vec![OP_0]),
        ("failing, FORKID", signature(0x41)),
        ("failing, no FORKID", signature(0x01)),
    ] {
        for kb in [0usize, 100, 1_000, 4_000] {
            let filler = cat(&[&push(&vec![0x11; 100_000]), &[OP_DROP]]).repeat(kb / 100);
            let s = shape(
                &format!("A6 {name} signatures over a {kb} KB lock"),
                vec![],
                &filler,
                &cat(&[&sig, &push(&generator), &[OP_CHECKSIG, OP_DROP]]),
                &[OP_1],
            );
            run(&engine, &s, 900);
        }
    }
}

/// What an item-wide opcode costs whatever its item holds: the floor.
#[test]
#[ignore = "a measurement (Part A): run in the release profile"]
fn item_a7_the_least_an_opcode_costs() {
    let engine = unlimited();
    println!("| round over one-byte items | ns a round |\n|---|---|");
    for (name, round) in [
        ("OP_NOP", vec![OP_NOP]),
        ("OP_2 OP_DROP", vec![OP_2, OP_DROP]),
        ("OP_DUP OP_DROP", vec![OP_DUP, OP_DROP]),
        ("OP_3DUP OP_2DROP OP_DROP", vec![OP_3DUP, OP_2DROP, OP_DROP]),
        ("OP_1ADD", vec![OP_1ADD]),
        ("OP_2 OP_ADD", vec![OP_2, OP_ADD]),
        ("OP_2 OP_NUM2BIN", vec![OP_2, OP_NUM2BIN]),
        ("OP_3 OP_MUL OP_3 OP_DIV", vec![OP_3, OP_MUL, OP_3, OP_DIV]),
        ("OP_0 OP_7 OP_WITHIN", vec![OP_0, OP_7, OP_WITHIN]),
        (
            "OP_2 OP_CAT OP_1 OP_SPLIT OP_DROP",
            vec![OP_2, OP_CAT, OP_1, OP_SPLIT, OP_DROP],
        ),
        ("OP_0 OP_PICK OP_DROP", vec![OP_0, OP_PICK, OP_DROP]),
    ] {
        let s = shape(
            name,
            vec![],
            &[OP_5, OP_5, OP_5],
            &round,
            &[OP_2DROP, OP_DROP, OP_1],
        );
        let n = 18_000;
        let (verdict, took) = walk(&engine, &s.unlock, &s.lock(n));
        assert!(verdict.is_ok(), "{name}: {}", say(&verdict));
        println!("| {name} | {:.0} |", took.as_secs_f64() * 1e9 / n as f64);
    }
    // Division over operands copied, not pushed, each round: the cheapest
    // bytes for the division's own time.
    let (mut x, mut y) = (vec![0xd7_u8; 43_000], vec![0x93_u8; 21_500]);
    x[42_999] = 0x7f;
    y[21_499] = 0x7f;
    let s = shape(
        "2DUP DIV DROP over 43,000 and 21,500",
        cat(&[&push(&x), &push(&y)]),
        &[],
        &[OP_2DUP, OP_DIV, OP_DROP],
        &[OP_2DROP, OP_1],
    );
    println!("| shape | N | script bytes | wall | door |\n|---|---|---|---|---|");
    for n in [10, 100, 300] {
        run(&engine, &s, n);
    }
}

/// THE WORST WALK THAT STILL FITS: each class filled to the item budget's
/// edge (or to another limb's, when that comes first), under the default.
#[test]
#[ignore = "a measurement (Part B): run in the release profile"]
fn item_b_the_worst_walk_that_fits() {
    let engine = engine();
    let full = |len: usize| {
        let mut v = vec![0xd7_u8; len];
        v[len - 1] = 0x7f;
        push(&v)
    };
    let zeros = |len: usize| push(&vec![0u8; len]);
    let generator =
        hex::decode("0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798").unwrap();
    let check = cat(&[
        &push(&[0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01, 0x41]),
        &push(&generator),
        &[OP_CHECKSIG, OP_DROP],
    ]);
    let d1 = [OP_DROP, OP_1];
    let d2 = [OP_2DROP, OP_1];
    let sized = |n: usize, name: &str, unlock: Vec<u8>, setup: &[u8], round: &[u8], tail: &[u8]| {
        (n, shape(name, unlock, setup, round, tail))
    };
    let shapes = vec![
        sized(
            1,
            "DIV, pushed operands of 98,000 and 32,000",
            vec![],
            &[],
            &cat(&[&full(98_000), &full(32_000), &[OP_DIV, OP_DROP]]),
            &[OP_1],
        ),
        sized(
            1,
            "2DUP DIV, copied operands",
            cat(&[&full(43_000), &full(21_500)]),
            &[],
            &[OP_2DUP, OP_DIV, OP_DROP],
            &d2,
        ),
        sized(
            1,
            "2DUP MUL, copied operands",
            cat(&[&full(32_000), &full(32_000)]),
            &[],
            &[OP_2DUP, OP_MUL, OP_DROP],
            &d2,
        ),
        sized(
            1,
            "MUL, pushed operands of 64,000",
            vec![],
            &[],
            &cat(&[&full(64_000), &full(64_000), &[OP_MUL, OP_DROP]]),
            &[OP_1],
        ),
        sized(1, "IFDUP over zeros", zeros(131_000), &[], &[OP_IFDUP], &d1),
        sized(1, "1ADD", full(131_000), &[], &[OP_1ADD], &d1),
        sized(1, "2MUL 2DIV", full(131_000), &[], &[OP_2MUL, OP_2DIV], &d1),
        sized(1, "RSHIFT 3", full(131_000), &[], &[OP_3, OP_RSHIFT], &d1),
        sized(
            1,
            "2DUP ADD",
            cat(&[&full(43_000), &full(43_000)]),
            &[],
            &[OP_OVER, OP_ADD],
            &d2,
        ),
        sized(1, "DUP DROP", full(65_000), &[], &[OP_DUP, OP_DROP], &d1),
        sized(
            1,
            "ROLL 96,003 entries",
            vec![],
            &cat(&[&[OP_0; 3], &vec![OP_3DUP; 32_000]]),
            &cat(&[&num(96_002), &[OP_ROLL]]),
            &[OP_1],
        ),
        sized(1, "open conditionals", vec![], &[], &[OP_1, OP_IF], &[OP_1]),
        sized(
            1,
            "signatures over a 3 MB lock",
            vec![],
            &cat(&[&push(&vec![0x11; 100_000]), &[OP_DROP]]).repeat(30),
            &check,
            &[OP_1],
        ),
        sized(
            200,
            "small arithmetic, 200 inputs",
            vec![],
            &[OP_5],
            &[OP_3, OP_MUL, OP_3, OP_DIV],
            &d1,
        ),
        sized(200, "NOPs, 200 inputs", vec![], &[], &[OP_NOP], &[OP_1]),
        sized(
            200,
            "3DUP, 200 inputs",
            vec![],
            &[OP_5, OP_5, OP_5],
            &[OP_3DUP, OP_2DROP, OP_DROP],
            &d2,
        ),
    ];
    println!("| shape | rounds an input | body bytes | wall | estimate |\n|---|---|---|---|---|");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    for (inputs, s) in &shapes {
        let lock_of = |n: usize| {
            let mut lock = s.lock(n);
            if s.name == "open conditionals" {
                lock.pop();
                lock.extend(vec![OP_ENDIF; n]);
                lock.push(OP_1);
            }
            lock
        };
        let walk = |n: usize| {
            let (body, subject) = body_of_inputs(&s.unlock, &lock_of(n), *inputs);
            let started = Instant::now();
            let verdict = runtime.block_on(engine.verify_scripts_only(&body, &subject));
            let took = started.elapsed();
            (
                body.len(),
                with_item(&engine, &body, &subject, verdict),
                took,
            )
        };
        // The most rounds that walk, by bisection from the estimate alone: a
        // probe over a limb runs nothing, one that walks is the measure.
        let (mut low, mut high, mut best) = (0usize, 100_000usize, None);
        while high - low > 1 + low / 16 {
            let n = (low + high) / 2;
            let (len, verdict, took) = walk(n);
            match verdict {
                Ok(stats) => {
                    low = n;
                    best = Some((n, len, took, say(&Ok(stats))));
                }
                Err(EngineError::ScriptWalkOverBudget { .. }) => high = n,
                Err(e) => panic!("{}: {e}", s.name),
            }
        }
        if let Some((n, len, took, words)) = best {
            println!(
                "| {} | {n} | {len} | {:.3} s | {words} |",
                s.name,
                took.as_secs_f64()
            );
        }
    }
}

// ── A5: the honest scripts ──────────────────────────────────────────────

/// Opcodes that build an item longer than any of their operands.
const GROWS: [u8; 9] = [
    OP_CAT, OP_NUM2BIN, OP_MUL, OP_ADD, OP_SUB, OP_1ADD, OP_1SUB, OP_2MUL, OP_NOP7,
];

const NUMBERS: [u8; 24] = [
    OP_BIN2NUM,
    OP_1ADD,
    OP_1SUB,
    OP_2MUL,
    OP_2DIV,
    OP_NEGATE,
    OP_ABS,
    OP_NOT,
    OP_0NOTEQUAL,
    OP_ADD,
    OP_SUB,
    OP_BOOLAND,
    OP_BOOLOR,
    OP_NUMEQUAL,
    OP_NUMEQUALVERIFY,
    OP_NUMNOTEQUAL,
    OP_LESSTHAN,
    OP_GREATERTHAN,
    OP_LESSTHANOREQUAL,
    OP_GREATERTHANOREQUAL,
    OP_MIN,
    OP_MAX,
    OP_WITHIN,
    OP_NUM2BIN,
];

const COPIES: [u8; 23] = [
    OP_IF,
    OP_NOTIF,
    OP_VERIFY,
    OP_2DUP,
    OP_3DUP,
    OP_2OVER,
    OP_IFDUP,
    OP_DUP,
    OP_OVER,
    OP_PICK,
    OP_ROLL,
    OP_TUCK,
    OP_CAT,
    OP_SPLIT,
    OP_INVERT,
    OP_AND,
    OP_OR,
    OP_XOR,
    OP_EQUAL,
    OP_EQUALVERIFY,
    OP_LSHIFT,
    OP_RSHIFT,
    OP_NOP4,
];

/// Every transaction in the repository's fixtures, by txid: each file's
/// bytes, and each run of hex in it, read as a transaction or a BEEF.
fn fixture_transactions() -> BTreeMap<String, (Transaction, String)> {
    fn files(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                if name != "target" && name != "node_modules" && !name.starts_with('.') {
                    files(&path, out);
                }
            } else if ["hex", "json", "beef", "rawhex", "rs", "txt", "mjs", "js"]
                .iter()
                .any(|e| name.ends_with(e))
            {
                out.push(path);
            }
        }
    }
    fn take(bytes: &[u8], from: &str, out: &mut BTreeMap<String, (Transaction, String)>) {
        if let Ok(tx) = Transaction::from_binary(bytes) {
            out.entry(tx.id()).or_insert((tx, from.into()));
        } else if let Ok(beef) = Beef::from_binary(bytes) {
            for entry in &beef.txs {
                if let Some(raw) = entry.raw_tx() {
                    if let Ok(tx) = Transaction::from_binary(raw) {
                        out.entry(tx.id()).or_insert((tx, from.into()));
                    }
                }
            }
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut paths = Vec::new();
    for dir in ["crates", "tools", "tests", "parity-harness", "docs"] {
        files(&root.join(dir), &mut paths);
    }
    let mut out = BTreeMap::new();
    for path in paths {
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        let from = path.file_name().unwrap().to_string_lossy().into_owned();
        take(&bytes, &from, &mut out);
        for run in bytes.split(|b| !b.is_ascii_hexdigit()) {
            if run.len() >= 120 && run.len() % 2 == 0 {
                if let Ok(raw) = hex::decode(run) {
                    take(&raw, &from, &mut out);
                }
            }
        }
    }
    out
}

fn chunks(bytes: &[u8]) -> Vec<(u8, usize)> {
    Script::from_binary(bytes)
        .expect("a script")
        .chunks()
        .iter()
        .map(|c| (c.op, c.data.as_ref().map_or(0, Vec::len)))
        .collect()
}

/// A5: per input whose source the fixtures hold.
#[test]
#[ignore = "a measurement (Part A)"]
fn item_a5_the_honest_scripts() {
    let txs = fixture_transactions();
    println!("{} transactions in the fixtures", txs.len());
    println!("| spend input | file | script bytes | chunks | copies | numbers | MUL/DIV/MOD | ROLL | IF | checks | grows | largest push |");
    println!("|---|---|---|---|---|---|---|---|---|---|---|---|");
    let mut rows: BTreeSet<(usize, String)> = BTreeSet::new();
    let mut shapes: HashMap<String, usize> = HashMap::new();
    for (txid, (tx, from)) in &txs {
        for (vin, input) in tx.inputs.iter().enumerate() {
            let (Some(source), Some(unlock)) = (&input.source_txid, &input.unlocking_script) else {
                continue;
            };
            let Some((parent, _)) = txs.get(source) else {
                continue;
            };
            let Some(output) = parent.outputs.get(input.source_output_index as usize) else {
                continue;
            };
            let (unlock, lock) = (unlock.to_binary(), output.locking_script.to_binary());
            let all: Vec<(u8, usize)> = chunks(&unlock).into_iter().chain(chunks(&lock)).collect();
            let count = |ops: &[u8]| all.iter().filter(|(op, _)| ops.contains(op)).count();
            let line = format!(
                "{} | {} | {} | {} | {} | {} | {} | {} | {} | {}",
                unlock.len() + lock.len(),
                all.len(),
                count(&COPIES),
                count(&NUMBERS),
                count(&[OP_MUL, OP_DIV, OP_MOD]),
                count(&[OP_ROLL]),
                count(&[OP_IF, OP_NOTIF]),
                count(&[
                    OP_CHECKSIG,
                    OP_CHECKSIGVERIFY,
                    OP_CHECKMULTISIG,
                    OP_CHECKMULTISIGVERIFY
                ]),
                all.iter().any(|(op, _)| GROWS.contains(op)),
                all.iter().map(|(_, len)| *len).max().unwrap_or(0),
            );
            *shapes.entry(line.clone()).or_default() += 1;
            if shapes[&line] == 1 {
                rows.insert((
                    all.len(),
                    format!("| {}..:{vin} | {from} | {line} |", &txid[..8]),
                ));
            }
        }
    }
    for (_, row) in rows.iter().rev() {
        println!("{row}");
    }
    println!(
        "{} inputs, {} distinct rows",
        shapes.values().sum::<usize>(),
        rows.len()
    );
}

/// One honest spend: its txid, its file, its body, the door's answer and the
/// walk's time.
struct Honest {
    txid: String,
    from: String,
    body: Vec<u8>,
    verdict: Result<Walked, EngineError>,
    took: Duration,
}

/// Every spend of the fixtures all of whose sources the fixtures hold, over
/// its real sources (each given a one-leaf BUMP): the door's walk of it.
fn honest_walks(engine: &Engine) -> Vec<Honest> {
    let txs = fixture_transactions();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let mut walks = Vec::new();
    for (txid, (tx, from)) in &txs {
        let mut spend = tx.clone();
        let whole = !spend.inputs.is_empty()
            && spend.inputs.iter_mut().all(|input| {
                let Some((source, _)) = input.source_txid.as_ref().and_then(|s| txs.get(s)) else {
                    return false;
                };
                let mut source = source.clone();
                source.merkle_path = Some(
                    MerklePath::new(
                        800_000,
                        vec![vec![MerklePathLeaf::new_txid(0, source.id())]],
                    )
                    .expect("a one-leaf BUMP"),
                );
                input.source_transaction = Some(Box::new(source));
                true
            });
        if !whole {
            continue;
        }
        let Ok(body) = spend.to_beef(false) else {
            continue;
        };
        let started = Instant::now();
        let verdict = runtime.block_on(engine.verify_scripts_only(&body, txid));
        let took = started.elapsed();
        let verdict = with_item(engine, &body, txid, verdict);
        walks.push(Honest {
            took,
            txid: txid.clone(),
            from: from.clone(),
            body,
            verdict,
        });
    }
    walks
}

/// A5, the estimate: each honest spend's share of the item budget.
#[test]
#[ignore = "a measurement (Part A5 and B)"]
fn item_a5b_the_honest_estimates() {
    println!("| spend | file | wall | door |\n|---|---|---|---|");
    // The work limb lifted: one Zanaadu head is past it already.
    let budget = DoorBudget::DEFAULT.with_max_work_bytes(u64::MAX);
    let engine = EngineBuilder::new(Box::new(MemoryStorage::new()))
        .with_walk_budget(budget)
        .build();
    for Honest {
        txid,
        from,
        verdict,
        took,
        ..
    } in honest_walks(&engine)
    {
        println!(
            "| {}.. | {from} | {:.4} s | {} |",
            &txid[..8],
            took.as_secs_f64(),
            say(&verdict)
        );
    }
}

// ── The pins ────────────────────────────────────────────────────────────

/// Counts what it is asked, and answers as a network that takes everything.
#[derive(Default, Clone)]
struct Counted(std::rc::Rc<std::cell::Cell<usize>>);

#[async_trait(?Send)]
impl ArcBroadcaster for Counted {
    async fn broadcast(&self, _raw_tx_hex: &str) -> Result<String, String> {
        self.0.set(self.0.get() + 1);
        Ok("accepted".into())
    }
}

#[async_trait(?Send)]
impl TopicManager for Counted {
    async fn identify_admissible_outputs(
        &self,
        _: &Transaction,
        _: &[u8],
        _: Option<&[u8]>,
        _: SubmitMode,
        _: &TopicAdmittanceContext,
    ) -> Result<AdmittanceInstructions, TopicManagerError> {
        self.0.set(self.0.get() + 1);
        Ok(AdmittanceInstructions {
            outputs_to_admit: vec![0],
            coins_to_retain: vec![],
            coins_removed: None,
        })
    }
    async fn get_documentation(&self) -> String {
        "admits output 0".into()
    }
    async fn get_metadata(&self) -> ServiceMetadata {
        ServiceMetadata::default()
    }
}

/// The default submit of `body` on a fresh engine: its answer, the calls its
/// broadcaster and its topic manager had, and the outputs it admitted.
fn submit(body: &[u8]) -> (Result<usize, EngineError>, usize, usize) {
    let (network, manager) = (Counted::default(), Counted::default());
    let engine = EngineBuilder::new(Box::new(MemoryStorage::new()))
        .with_topic("tm_test", Box::new(manager.clone()))
        .with_arc_broadcaster(Box::new(network.clone()))
        .build();
    let tagged = TaggedBEEF::new(body.to_vec(), vec!["tm_test".into()]);
    let answer = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime")
        .block_on(engine.submit_with_report(&tagged, SubmitMode::CurrentTx))
        .map(|(steak, _)| steak["tm_test"].outputs_to_admit.len());
    (answer, network.0.get(), manager.0.get())
}

fn limb_of(engine: &Engine, body: &[u8], subject: &str) -> Result<Walked, DoorLimb> {
    let verdict = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime")
        .block_on(engine.verify_scripts_only(body, subject));
    match with_item(engine, body, subject, verdict) {
        Ok(stats) => Ok(stats),
        Err(EngineError::ScriptWalkOverBudget {
            limb,
            subject_judged: false,
            ..
        }) => Err(limb),
        Err(other) => panic!("{other}"),
    }
}

/// The body is past the item limb at the door, and an ungated submit of it is
/// "not now" with no broadcast, no manager asked and nothing admitted.
fn is_not_yet(name: &str, body: &[u8], subject: &str) {
    is_not_yet_for(DoorLimb::Item, name, body, subject);
}

/// The same, `limb` being the one named at the door and by the submit.
fn is_not_yet_for(limb: DoorLimb, name: &str, body: &[u8], subject: &str) {
    assert_eq!(limb_of(&engine(), body, subject), Err(limb), "{name}");
    let (answer, broadcasts, asked) = submit(body);
    match answer {
        Err(EngineError::WalkCouldNotRun(WalkCouldNotRun {
            limb: named,
            subject_judged: false,
            subject_txid,
            ..
        })) => assert_eq!(
            (named.door_limb(), subject_txid.as_str()),
            (limb, subject),
            "{name}"
        ),
        other => panic!("{name}: {other:?}"),
    }
    assert_eq!((broadcasts, asked), (0, 0), "{name}");
}

/// The shapes of Part A, valid, at a size the item limb is there to stop
/// (`item_a8` times them with it lifted):
/// `(name, unlock, lock, inputs)`.
fn slow_shapes() -> Vec<(&'static str, Vec<u8>, Vec<u8>, usize)> {
    let z = |len: usize| push(&vec![0u8; len]);
    let over =
        |setup: &[u8], round: &[u8], n: usize, tail: &[u8]| cat(&[setup, &round.repeat(n), tail]);
    let drop1 = [OP_DROP, OP_1];
    let mut dividend = vec![0xd7_u8; 43_000];
    dividend[42_999] = 0x7f;
    let mut divisor = vec![0x93_u8; 21_500];
    divisor[21_499] = 0x7f;
    vec![
        (
            "A1 truth tests that copy",
            z(100_000),
            over(&[], &[OP_IFDUP], 90_000, &drop1),
            1,
        ),
        (
            "A2 copies",
            z(65_000),
            over(&[], &[OP_DUP, OP_DROP], 20_000, &drop1),
            60,
        ),
        (
            "A3 numbers",
            z(65_000),
            over(&[], &[OP_DUP, OP_NOT, OP_DROP], 30_000, &drop1),
            2,
        ),
        (
            "A3 comparisons",
            z(43_000),
            over(&[], &[OP_DUP, OP_DUP, OP_EQUALVERIFY], 15_000, &drop1),
            30,
        ),
        (
            "A3 divisions",
            cat(&[&push(&dividend), &push(&divisor)]),
            over(&[], &[OP_2DUP, OP_DIV, OP_DROP], 300, &[OP_2DROP, OP_1]),
            1,
        ),
        (
            "A4 depth, one-byte items",
            vec![],
            over(
                &[OP_1; 48_000],
                &cat(&[&num(47_999), &[OP_ROLL]]),
                22_000,
                &[],
            ),
            3,
        ),
        (
            "A4 depth, empty items",
            vec![],
            over(
                &cat(&[&[OP_0; 3], &[OP_3DUP; 32_000]]),
                &cat(&[&num(96_002), &[OP_ROLL]]),
                30_000,
                &[OP_1],
            ),
            1,
        ),
        (
            "A6 open conditionals",
            vec![],
            cat(&[
                &[OP_1, OP_IF].repeat(24_000),
                &[OP_NOP; 18_000],
                &[OP_ENDIF; 24_000],
                &[OP_1],
            ]),
            2,
        ),
    ]
}

/// The pinned bodies: [`slow_shapes`], and the shapes the first reads of the
/// limb found inside every limb of the budget as it first stood (lane
/// DOOR-ITEM-LIMB-FOLD): signature checks that step through the locking
/// script, and one lock of cheap chunks spent many times.
fn slow_bodies() -> Vec<(String, Vec<u8>, String)> {
    let mut bodies: Vec<_> = slow_shapes()
        .into_iter()
        .map(|(name, unlock, lock, inputs)| {
            let (body, subject) = body_of_inputs(&unlock, &lock, inputs);
            (name.to_string(), body, subject)
        })
        .collect();
    let key =
        hex::decode("0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798").unwrap();
    let chronicle = push(&[0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01, 0x61]);
    let single = cat(&[&[OP_0], &push(&key), &[OP_CHECKSIG, OP_DROP]]);
    let multi = cat(&[
        &[OP_0, OP_0, OP_1],
        &push(&key),
        &[OP_1, OP_CHECKMULTISIG, OP_DROP],
    ]);
    let twice = cat(&[&chronicle, &push(&key), &[OP_CHECKSIG, OP_DROP]]);
    for (name, check, tail) in [
        ("an empty signature over bare opcodes", &single, OP_NOP),
        ("an empty signature over its own push", &single, OP_0),
        ("an empty signature of one key", &multi, OP_NOP),
        ("a signature that walks the script twice", &twice, OP_0),
    ] {
        let lock = cat(&[
            &check.repeat(1_000),
            &[OP_1, OP_RETURN],
            &vec![tail; 1_000_000],
        ]);
        let (body, subject) = body_of(&[], &lock);
        bodies.push((name.into(), body, subject));
    }
    for (name, unlock, lock, spenders) in [
        ("data pushes", vec![], [0x01, 0x42].repeat(91_000), 180),
        ("OP_SIZE", vec![OP_1], vec![OP_SIZE; 88_000], 189),
        ("OP_DEPTH", vec![], vec![OP_DEPTH; 45_000], 370),
        ("OP_VER", vec![], vec![OP_VER; 32_000], 500),
    ] {
        let (body, subject) = body_of_spenders(&unlock, &lock, spenders);
        bodies.push((format!("one lock of {name}"), body, subject));
    }
    // The second reads' bodies: one dear input beside many signature checks
    // over a transaction of many small outputs, the work limb filled too.
    let mut full = vec![0x30, 0x44, 0x02, 0x20, 0x7f];
    full.extend([0x55; 30]);
    full.extend([0x01, 0x02, 0x20, 0x3f]);
    full.extend([0x33; 30]);
    full.extend([0x01, 0x61]);
    let trivial = [0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01, 0x41];
    let check = |sig: &[u8]| cat(&[&push(sig), &push(&key), &[OP_CHECKSIG, OP_DROP, OP_1]]);
    let open = |branch: u8, n: usize, nops: usize| {
        cat(&[
            &[OP_1, branch].repeat(n),
            &vec![OP_NOP; nops],
            &vec![OP_ENDIF; n],
            &[OP_1],
        ])
    };
    let mut dividend = vec![0xd7_u8; 128_000];
    dividend[127_999] = 0x7f;
    let mut divisor = vec![0x93_u8; 1_000];
    divisor[999] = 0x7f;
    let round = cat(&[&push(&dividend), &push(&divisor), &[OP_DIV, OP_DROP]]);
    let divisions = cat(&[&round.repeat(24), &[OP_1]]);
    for (name, dear, spenders, sigs, sig, outputs) in [
        (
            "X1",
            open(OP_VERNOTIF, 15_000, 12_600),
            0,
            1_009,
            &full[..],
            2_300,
        ),
        ("X3", divisions, 3, 870, &full[..], 2_300),
        ("wide", open(OP_IF, 17_900, 0), 0, 100, &trivial[..], 66_000),
        (
            "many",
            open(OP_IF, 17_900, 0),
            0,
            1_000,
            &trivial[..],
            2_300,
        ),
    ] {
        let (body, subject) = beside_signatures(&dear, spenders, &check(sig), sigs, outputs);
        bodies.push((format!("beside signatures, {name}"), body, subject));
    }
    bodies
}

/// A proven parent of one output locked by `dear` and `sigs` by `check`, and
/// the subject spending them all to `outputs` one-byte locks of no satoshis:
/// `dear` through as many unproven `spenders` of its one outpoint, or itself.
fn beside_signatures(
    dear: &[u8],
    spenders: usize,
    check: &[u8],
    sigs: usize,
    outputs: usize,
) -> (Vec<u8>, String) {
    let mut locks = vec![dear.to_vec()];
    locks.extend(vec![check.to_vec(); sigs]);
    let parent = raw_tx(&[([0xaa; 32], 0)], &[], &locks);
    let id = sha256d(&parent);
    let mut prevs: Vec<_> = (1..=sigs as u32).map(|v| (id, v)).collect();
    let mut txs = vec![];
    for i in 0..spenders as u32 {
        let mut spend = raw_tx(&[(id, 0)], &[], &[vec![OP_1]]);
        let end = spend.len() - 4;
        spend[end..].copy_from_slice(&(i + 1).to_le_bytes());
        prevs.push((sha256d(&spend), 0));
        txs.push(spend);
    }
    if spenders == 0 {
        prevs.insert(0, (id, 0));
    }
    let mut subject = raw_tx(&prevs, &[], &vec![vec![OP_1]; outputs]);
    let first = subject.len() - 4 - outputs * 10;
    for output in 0..outputs {
        subject[first + output * 10..][..8].fill(0);
    }
    let txid = display(&sha256d(&subject));
    txs.push(subject);
    let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
    body.extend(to_var_int(800_000));
    body.extend_from_slice(&[0x01, 0x01, 0x00, 0x02]);
    body.extend_from_slice(&id);
    body.extend(to_var_int(txs.len() as u64 + 1));
    body.extend_from_slice(&parent);
    body.extend_from_slice(&[0x01, 0x00]);
    for tx in &txs {
        body.extend_from_slice(tx);
        body.push(0x00);
    }
    (body, txid)
}

/// The locks past the WORK limb alone and past one input's script MEMORY
/// alone.
fn past_an_older_limb() -> [(Vec<u8>, DoorLimb, WalkLimb); 2] {
    [
        (
            cat(&[&[OP_SHA256; 600], &[OP_DROP, OP_1]]),
            DoorLimb::Work,
            WalkLimb::OverWork,
        ),
        (
            cat(&[&[OP_NOP; 120_000], &[OP_DROP, OP_1]]),
            DoorLimb::Memory,
            WalkLimb::OverMemory,
        ),
    ]
}

/// `lock` spent by an unproven ancestor of the subject, beside a sibling
/// ancestor whose own source is not in the body, which the walk meets first.
fn beside_a_missing_source(lock: &[u8]) -> (Vec<u8>, String) {
    let parent = raw_tx(&[([0xaa; 32], 0)], &[], &[lock.to_vec()]);
    let dear = raw_tx(&[(sha256d(&parent), 0)], &[OP_1], &[vec![OP_1]]);
    let orphan = raw_tx(&[([0xcc; 32], 0)], &[], &[vec![OP_1]]);
    let subject = raw_tx(
        &[(sha256d(&dear), 0), (sha256d(&orphan), 0)],
        &[],
        &[vec![OP_1]],
    );
    let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
    body.extend(to_var_int(800_000));
    body.extend_from_slice(&[0x01, 0x01, 0x00, 0x02]);
    body.extend_from_slice(&sha256d(&parent));
    body.push(4);
    body.extend_from_slice(&parent);
    body.extend_from_slice(&[0x01, 0x00]);
    for tx in [&dear, &orphan, &subject] {
        body.extend_from_slice(tx);
        body.push(0x00);
    }
    (body, display(&sha256d(&subject)))
}

/// ONE JUDGE OF THE STATIC LIMBS: a body past the work limb alone, or one
/// input's script memory alone, is answered by that limb, by the estimate and
/// by the walk alike, whatever else is wrong with it: a false proof claim on
/// an entry nothing reaches, an earlier input of an era the door does not
/// judge, a sibling ancestor whose source is missing; and before any script
/// runs, an earlier input the interpreter refuses included. An ungated submit
/// of each is "not now", with no broadcast and nothing admitted.
#[test]
fn item_h_nothing_hides_the_work_or_the_memory_limb() {
    let era = cat(&[&[OP_HASH160, 20], &[0x11; 20], &[OP_EQUAL]]);
    let refused = vec![OP_DROP, OP_0];
    for (lock, limb, walk_limb) in past_an_older_limb() {
        for (name, (body, subject)) in [
            (
                "a false claim, no BUMP",
                with_a_false_claim(&[OP_1], &lock, 7),
            ),
            (
                "a false claim, another's",
                with_a_false_claim(&[OP_1], &lock, 0),
            ),
            (
                "the era",
                body_over_locks(&[OP_1], &[era.clone(), lock.clone()]),
            ),
            ("a missing source", beside_a_missing_source(&lock)),
            (
                "a refused script",
                body_over_locks(&[OP_1], &[refused.clone(), lock.clone()]),
            ),
        ] {
            let name = format!("{limb:?}, {name}");
            match engine().door_estimate(&body, &subject) {
                Err(EngineError::ScriptWalkOverBudget {
                    limb: read,
                    subject_judged: false,
                    ..
                }) => assert_eq!(read, limb, "{name}: the estimate"),
                other => panic!("{name}: the estimate: {other:?}"),
            }
            assert_eq!(limb_of(&engine(), &body, &subject), Err(limb), "{name}");
            let (answer, broadcasts, asked) = submit(&body);
            match answer {
                Err(EngineError::WalkCouldNotRun(stop)) => {
                    assert_eq!(
                        (stop.limb, stop.subject_judged),
                        (walk_limb, false),
                        "{name}"
                    );
                }
                other => panic!("{name}: {other:?}"),
            }
            assert_eq!((broadcasts, asked), (0, 0), "{name}");
        }
    }
}

/// `OP_CHECKMULTISIG` reads its counts as numbers of any length: one whose
/// count was made long is charged as a number opcode beside its checks.
#[test]
fn item_a_multisig_reads_its_counts_as_numbers() {
    let item = |tail: &[u8]| {
        let lock = cat(&[&[OP_1], &num(1_000), &[OP_NUM2BIN], tail, &[OP_DROP, OP_1]]);
        let (body, subject) = body_of(&[], &lock);
        engine()
            .door_estimate(&body, &subject)
            .expect("inside")
            .item_work
    };
    let (none, one) = (item(&[OP_1, OP_NOP]), item(&[OP_1, OP_CHECKMULTISIG]));
    assert!(one - none >= 3 * 131_072, "{one} beside {none}");
}

/// The wall time of each pinned shape with the limb lifted: what the door
/// spent on it before.
#[test]
#[ignore = "a measurement (the base's walk of each pinned shape): run in the release profile"]
fn item_a8_the_pinned_shapes_without_the_limb() {
    let engine = unlimited();
    println!("| shape | body bytes | wall, the limb lifted | door |\n|---|---|---|---|");
    for (name, body, subject) in slow_bodies() {
        let started = Instant::now();
        let verdict = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime")
            .block_on(engine.verify_scripts_only(&body, &subject));
        let took = started.elapsed();
        let verdict = with_item(&engine, &body, &subject, verdict);
        println!(
            "| {name} | {} | {:.3} s | {} |",
            body.len(),
            took.as_secs_f64(),
            say(&verdict)
        );
    }
}

#[test]
fn item_d_each_slow_shape_is_not_walked_not_broadcast_not_admitted() {
    for (name, body, subject) in slow_bodies() {
        is_not_yet(&name, &body, &subject);
    }
}

/// One lock is charged once for each transaction that spends it, as it is
/// walked once for each: the door asks nothing of two unproven spenders of
/// one outpoint.
#[test]
fn item_d_a_lock_is_charged_for_each_of_its_spenders() {
    let lock = [0x01, 0x42].repeat(1_000);
    let work = |spenders: usize| {
        let (body, subject) = body_of_spenders(&[], &lock, spenders);
        let stats = limb_of(&engine(), &body, &subject).expect("inside");
        assert_eq!(stats.inputs_executed, 2 * spenders + 1);
        stats.item_work
    };
    let (one, ten) = (work(1), work(10));
    // Each spender: the lock's thousand data pushes, and its own output's
    // `OP_1` under the subject.
    assert_eq!(ten - one, 9 * (1_000 * 512 + 128));
}

/// THE STATIC PART alone ([`Engine::door_estimate`]): the walk's own charges
/// under every limb, over the honest spends too, and the limb each body
/// passes, with nothing run.
#[test]
fn item_d_the_static_part_estimates_as_the_walk_charges() {
    let engine = engine();
    let mut same = 0;
    for Honest {
        txid,
        body,
        verdict,
        ..
    } in honest_walks(&engine)
    {
        let Ok(walked) = verdict else { continue };
        let read = engine.door_estimate(&body, &txid).expect("inside");
        let item_work = read.item_work;
        let read = read.stats;
        assert_eq!((read.unproven_txs, read.inputs_executed), (0, 0));
        assert!(!read.subject_judged);
        assert_eq!(
            (read.script_bytes, read.hash_ops, read.sig_ops),
            (walked.script_bytes, walked.hash_ops, walked.sig_ops),
            "{txid}"
        );
        assert_eq!(
            (read.work_bytes, read.memory_bytes),
            (walked.work_bytes, walked.memory_bytes),
            "{txid}"
        );
        // The item figure is what the WALK is charged: it walks under a limb
        // of exactly that, and is past one of a unit less.
        let walk_under = |max: u64| {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .expect("a runtime")
                .block_on(engine.verify_scripts_only_under(
                    &body,
                    &txid,
                    DoorBudget::DEFAULT.with_max_item_work(max),
                ))
        };
        assert_eq!(
            walk_under(item_work).expect("at it"),
            walked.stats,
            "{txid}"
        );
        match walk_under(item_work.checked_sub(1).expect("a figure")) {
            Err(EngineError::ScriptWalkOverBudget {
                limb: DoorLimb::Item,
                ..
            }) => {}
            other => panic!("{txid}: {other:?}"),
        }
        same += 1;
    }
    assert!(same > 50, "{same}");
    let limb = |body: &[u8], subject: &str| match engine.door_estimate(body, subject) {
        Err(EngineError::ScriptWalkOverBudget {
            limb,
            subject_judged: false,
            ..
        }) => limb,
        other => panic!("{other:?}"),
    };
    for (name, body, subject) in slow_bodies() {
        assert_eq!(limb(&body, &subject), DoorLimb::Item, "{name}");
    }
    // Each older limb alone, an unproven parent's inputs counted too.
    let work = cat(&[&[OP_SHA256; 600], &[OP_DROP, OP_1]]);
    let memory = cat(&[&[OP_NOP; 120_000], &[OP_DROP, OP_1]]);
    for (lock, expected) in [(work, DoorLimb::Work), (memory, DoorLimb::Memory)] {
        let (body, subject) = body_of(&[OP_1], &lock);
        assert_eq!(limb(&body, &subject), expected);
        assert_eq!(limb_of(&engine, &body, &subject), Err(expected));
    }
    let (body, subject) = body_over_locks(&[], &[vec![OP_1], vec![0x6a; 13_000_000]]);
    assert_eq!(limb(&body, &subject), DoorLimb::Memory, "the frame's");
    // A script the interpreter refuses is not run, so it is not refused here.
    let (body, subject) = body_of(&[], &[OP_RETURN]);
    assert!(engine.door_estimate(&body, &subject).is_ok());
}

/// THE WALK THAT ANSWERS ITS ITEM FIGURE is `verify_scripts_only`'s: over every
/// honest spend, the same statistics and the estimate's figure; over a body
/// past a limb, refused by the interpreter or faulted, the same error.
#[test]
fn item_d_the_walk_with_its_estimate_is_the_walk() {
    let engine = engine();
    let mut bodies: Vec<(String, Vec<u8>, String)> = honest_walks(&engine)
        .into_iter()
        .map(|h| (h.txid.clone(), h.body, h.txid))
        .collect();
    let honest = bodies.len();
    bodies.extend(slow_bodies());
    let named = |name: &str, (body, subject): (Vec<u8>, String)| (name.to_string(), body, subject);
    for (lock, limb, _) in past_an_older_limb() {
        bodies.push(named(&format!("{limb:?}"), body_of(&[OP_1], &lock)));
    }
    let era = cat(&[&[OP_HASH160, 20], &[0x11; 20], &[OP_EQUAL]]);
    bodies.extend([
        named("the era", body_of(&[OP_1], &era)),
        named("false", body_of(&[], &[OP_0])),
        named("an error", body_of(&[], &[OP_RETURN])),
        named("not push-only", body_of(&[OP_NOP], &[OP_1])),
        named("a false claim", with_a_false_claim(&[], &[OP_1], 7)),
        named(
            "a missing source",
            beside_a_missing_source(&[OP_DROP, OP_1]),
        ),
        named("no BEEF", (vec![0; 9], "00".repeat(32))),
    ]);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let (mut walked, mut answers) = (0, BTreeSet::new());
    for (at, (name, body, subject)) in bodies.iter().enumerate() {
        let verdict = runtime.block_on(engine.verify_scripts_only(body, subject));
        runtime.block_on(door_walk::the_same_walk(&engine, body, subject, &verdict));
        match verdict {
            Ok(_) => walked += usize::from(at < honest),
            Err(e) => {
                answers.insert(match e {
                    EngineError::ScriptWalkOverBudget { limb, .. } => format!("{limb:?}"),
                    EngineError::ScriptVerificationFailed { .. } => "refused".into(),
                    EngineError::ScriptWalkInconclusive { .. } => "inconclusive".into(),
                    EngineError::BeefParseError(_) => "unread".into(),
                    other => panic!("{name}: {other:?}"),
                });
            }
        }
    }
    assert!(walked > 50, "{walked}");
    let answers: Vec<_> = answers.iter().map(String::as_str).collect();
    assert_eq!(
        answers,
        [
            "Era",
            "Item",
            "Memory",
            "Work",
            "inconclusive",
            "refused",
            "unread"
        ]
    );
}

/// `body` with one more entry after its first: a small transaction nothing
/// reaches, which names BUMP `named` though no BUMP carries it.
fn with_a_false_claim(unlock: &[u8], lock: &[u8], named: u8) -> (Vec<u8>, String) {
    let (body, subject) = body_over_locks(unlock, &[lock.to_vec()]);
    let parent = raw_tx(&[([0xaa; 32], 0)], &[], &[lock.to_vec()]);
    let count = body.len() - body_tail(&body, &parent) - 1;
    let mut out = body[..count].to_vec();
    out.push(3);
    let after_parent = count + 1 + parent.len() + 2;
    out.extend_from_slice(&body[count + 1..after_parent]);
    out.extend(raw_tx(&[([0xbb; 32], 0)], &[], &[vec![OP_1]]));
    out.extend_from_slice(&[0x01, named]);
    out.extend_from_slice(&body[after_parent..]);
    (out, subject)
}

/// The bytes of `body` from the start of `parent` on.
fn body_tail(body: &[u8], parent: &[u8]) -> usize {
    let at = body
        .windows(parent.len())
        .position(|w| w == parent)
        .expect("the parent is in the body");
    body.len() - at
}

/// ITEM H, the third exception closed: an entry that names a BUMP the BEEF
/// does not hold, or one that does not carry it, does not hide the item limb.
/// The claim alone is the fault it was, in its words, and an unlocking script
/// that is not push-only is still the interpreter's refusal.
#[test]
fn item_h_a_false_proof_claim_does_not_hide_the_item_limb() {
    let (_, unlock, item, _) = slow_shapes().remove(0);
    let ask = |body: &[u8], subject: &str| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime")
            .block_on(engine().verify_scripts_only(body, subject))
    };
    for named in [0u8, 7] {
        let (body, subject) = with_a_false_claim(&unlock, &item, named);
        assert_eq!(
            limb_of(&engine(), &body, &subject),
            Err(DoorLimb::Item),
            "names BUMP {named}"
        );
        let (body, subject) = with_a_false_claim(&[], &[OP_1], named);
        match ask(&body, &subject) {
            Err(EngineError::ScriptWalkInconclusive {
                subject_judged: false,
                reason,
                ..
            }) => assert!(
                reason.contains(&format!("its entry names BUMP {named}")),
                "{reason}"
            ),
            other => panic!("names BUMP {named}: {other:?}"),
        }
        assert!(bsv_overlay_engine::beef_limits::false_proof_claim_of(&body).is_some());
    }
    let (body, subject) = body_over_locks(&[OP_NOP], &[item]);
    match ask(&body, &subject) {
        Err(EngineError::ScriptVerificationFailed { .. }) => {}
        other => panic!("{other:?}"),
    }
}

/// What one unproven body holds: six of LOW's covenant spends under one
/// subject, by the static estimate, and not seven; so one stands with room for
/// the JOIN and the hops beside it, whose inputs are P2PKH.
#[test]
fn item_d_one_body_holds_six_covenant_spends() {
    use bsv_rs::transaction::Beef;
    let covenants: Vec<Honest> = honest_walks(&engine())
        .into_iter()
        .filter(|h| h.verdict.as_ref().is_ok_and(|s| s.script_bytes > 6_000))
        .collect();
    for (held, inside) in [(1, true), (2, true), (6, true), (7, false)] {
        let mut beef = Beef::new();
        let mut prevs = vec![];
        for spend in &covenants[..held] {
            beef.merge_beef(&Beef::from_binary(&spend.body).expect("the fixture's body"));
            let mut id: Hash32 = hex::decode(&spend.txid).unwrap().try_into().unwrap();
            id.reverse();
            prevs.push((id, 0));
        }
        let subject = raw_tx(&prevs, &[], &[vec![OP_1]]);
        let txid = display(&sha256d(&subject));
        beef.merge_raw_tx(subject, None);
        match engine().door_estimate(&beef.to_binary(), &txid) {
            Ok(stats) => {
                assert!(inside, "{held}: {stats:?}");
                assert!(stats.item_work > held as u64 * 160_000_000, "{stats:?}");
            }
            Err(EngineError::ScriptWalkOverBudget {
                limb: DoorLimb::Item,
                ..
            }) => assert!(!inside, "{held}"),
            Err(other) => panic!("{held}: {other}"),
        }
    }
}

/// The way in: the same transaction PROVEN is not walked, and is admitted.
#[test]
fn item_d_the_same_transaction_proven_is_admitted() {
    let (_, unlock, lock, _) = slow_shapes().remove(0);
    let parent = raw_tx(&[([0xaa; 32], 0)], &[], &[lock]);
    let subject = raw_tx(&[(sha256d(&parent), 0)], &unlock, &[vec![OP_1]]);
    let txid = sha256d(&subject);
    let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
    body.extend(to_var_int(800_000));
    body.extend_from_slice(&[0x01, 0x01, 0x00, 0x02]);
    body.extend_from_slice(&txid);
    body.push(1);
    body.extend_from_slice(&subject);
    body.extend_from_slice(&[0x01, 0x00]);
    let stats = limb_of(&engine(), &body, &display(&txid)).expect("trusted, not walked");
    assert_eq!((stats.inputs_executed, stats.item_work), (0, 0));
    let (answer, _, asked) = submit(&body);
    assert_eq!((answer.expect("admitted"), asked), (1, 1));
}

/// A subject spending a proven parent's `locks`, each with `unlock`.
fn body_over_locks(unlock: &[u8], locks: &[Vec<u8>]) -> (Vec<u8>, String) {
    let parent = raw_tx(&[([0xaa; 32], 0)], &[], locks);
    let parent_txid = sha256d(&parent);
    let prevs: Vec<_> = (0..locks.len() as u32).map(|v| (parent_txid, v)).collect();
    let subject = raw_tx(&prevs, unlock, &[vec![OP_1]]);
    let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
    body.extend(to_var_int(800_000));
    body.extend_from_slice(&[0x01, 0x01, 0x00, 0x02]);
    body.extend_from_slice(&parent_txid);
    body.push(2);
    body.extend_from_slice(&parent);
    body.extend_from_slice(&[0x01, 0x00]);
    body.extend_from_slice(&subject);
    body.push(0x00);
    (body, display(&sha256d(&subject)))
}

/// ITEM H: a body over the item limb AND, at an earlier input, over the work
/// or the memory limb is "not yet", named by the first one passed; and beside
/// an earlier input of a coin's era the door does not judge, which is no static
/// limb, it is "not yet" by the item limb. Each of those alone answers as it
/// did.
#[test]
fn item_h_a_body_over_the_item_and_the_work_limb_is_not_yet() {
    let (_, unlock, item, _) = slow_shapes().remove(0);
    let work = cat(&[&[OP_SHA256; 600], &[OP_DROP, OP_1]]);
    let memory = cat(&[&[OP_NOP; 120_000], &[OP_DROP, OP_1]]);
    let era = cat(&[&[OP_HASH160, 20], &[0x11; 20], &[OP_EQUAL]]);
    for (name, first, alone) in [
        ("work", work, DoorLimb::Work),
        ("memory", memory, DoorLimb::Memory),
        ("era", era, DoorLimb::Era),
    ] {
        let (body, subject) = body_over_locks(&[OP_1], std::slice::from_ref(&first));
        assert_eq!(
            limb_of(&engine(), &body, &subject),
            Err(alone),
            "{name} alone is unchanged"
        );
        let (body, subject) = body_over_locks(&unlock, &[first, item.clone()]);
        let named = if alone == DoorLimb::Era {
            DoorLimb::Item
        } else {
            alone
        };
        is_not_yet_for(named, name, &body, &subject);
    }
}

/// THE NAMED RESIDUE of item H: a body whose FRAME is past the memory limb is
/// stopped with no index to find a source by, so the scripts are not counted
/// and it is still answered by the memory limb.
#[test]
fn item_h_a_frame_past_the_memory_limb_is_still_the_memory_limbs() {
    let (_, unlock, item, _) = slow_shapes().remove(0);
    let filler = vec![0x6a; 13_000_000];
    let (body, subject) = body_over_locks(&unlock, &[item, filler]);
    assert_eq!(limb_of(&engine(), &body, &subject), Err(DoorLimb::Memory));
}

/// The honest scripts: every spend of the fixtures that walked before walks,
/// LOW's win, tie and two refunds among them, and the nearest takes less than
/// half the item budget. The nearest is one Zanaadu head, which is past the
/// WORK limb by itself (so it is measured with that limb lifted), then LOW's
/// covenant spend, the nearest that a body can carry.
#[test]
fn item_d_the_honest_scripts_are_inside_with_room() {
    let budget = DoorBudget::DEFAULT;
    // LOW's four mainnet pot endings (`payhome_1289.json`), by name.
    let mut endings = BTreeMap::from([
        (
            "3bea49eeb5c2148027fb74c4374b8362dfb55f015bee1125127026ae5083a89f",
            "a win",
        ),
        (
            "e399e47279b5999b041d45927dc846b20ed8454baf12f1253c15f159f6250f14",
            "a tie",
        ),
        (
            "d88c745d6225b90cff54474e7451f2166431c12b5249ab62a477883a53daac2b",
            "a refund",
        ),
        (
            "f47ed881952d986daf12969b97202ad4c5adc9c0893806a6d792ab6cc2dfb9a9",
            "the other refund",
        ),
    ]);
    let mut covenants = 0;
    for Honest {
        txid,
        from,
        body,
        verdict,
        ..
    } in honest_walks(&engine())
    {
        match verdict {
            Ok(stats) => {
                covenants += usize::from(stats.script_bytes > 6_000);
                let (answer, _, _) = submit(&body);
                assert_eq!(answer.expect("admitted"), 1, "{txid} of {from}");
                if let Some(ending) = endings.remove(txid.as_str()) {
                    assert!(stats.script_bytes > 6_000, "{ending} runs the covenant");
                }
            }
            Err(EngineError::ScriptWalkOverBudget { limb, .. }) => {
                assert_eq!(limb, DoorLimb::Work, "{txid} of {from}");
                assert!(from.contains("zanaadu"), "{txid} of {from}");
            }
            // Fixtures that are no valid spend, refused as before.
            Err(_) => assert!(
                [
                    "corrupted.beef.hex",
                    "txfacts_decoder_frozen.json",
                    "client_parity.fixture.json"
                ]
                .contains(&from.as_str()),
                "{txid} of {from}"
            ),
        }
    }
    assert!(
        endings.is_empty(),
        "walked and admitted: {endings:?} was not"
    );
    assert!(
        covenants >= 8,
        "LOW's covenant spends are walked: {covenants}"
    );
    let lifted = EngineBuilder::new(Box::new(MemoryStorage::new()))
        .with_walk_budget(budget.with_max_work_bytes(u64::MAX))
        .build();
    let (nearest, from) = honest_walks(&lifted)
        .into_iter()
        .filter_map(|h| Some((h.verdict.ok()?.item_work, h.from)))
        .max()
        .expect("honest walks");
    let carried = honest_walks(&engine())
        .into_iter()
        .filter_map(|h| Some((h.verdict.ok()?.item_work, h.txid)))
        .max()
        .expect("honest walks");
    println!(
        "the nearest inside every limb: {} ({:.2} %)",
        carried.0,
        carried.0 as f64 * 100.0 / budget.max_item_work as f64
    );
    assert!(carried.0 * 6 < budget.max_item_work, "{carried:?}");
    println!(
        "the nearest honest spend: {from}, {nearest} of {} ({:.2} %)",
        budget.max_item_work,
        nearest as f64 * 100.0 / budget.max_item_work as f64
    );
    assert!(from.contains("zanaadu"), "{from}");
    assert!(
        nearest * 2 < budget.max_item_work,
        "{from}: {nearest} is past half of {}",
        budget.max_item_work
    );
}
