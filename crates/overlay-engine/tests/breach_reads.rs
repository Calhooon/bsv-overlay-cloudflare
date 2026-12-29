//! What a submit ASKS of the chain tracker and ANSWERS after its walk went
//! past a STATIC limb (lane DOOR-ITEM-LIMB-POLICY).
//!
//! The limbs are judged over every reachable input before any script runs
//! (`script_door`), so the pass that judges them reads proven sources a walk
//! in order would never have met. The chain tracker is asked only what that
//! walk would have asked: every proof it reached before the first input past
//! the WORK or the MEMORY limb, or before the first whose coin's ERA the door
//! does not judge, that input's own source included; the item limb moves
//! nothing, for a walk without it runs on. So a breach of any static limb asks
//! NO root the base did not ask, and NO FEWER either (the E592 fold's H1: a
//! breach never skips a proof the walk relied on). The figures of [`cases`]
//! are the base's, a walk in order up to its stop. THE STATED EXCEPTION
//! ([`refused_by_the_base`]): a body the base refused before it asked any root,
//! or stopped at the interpreter's own memory limit with only the roots up to
//! there.
//!
//! ONE BODY, ONE NAME ([`one_body_one_name_at_the_gated_door_and_in_the_submit`]):
//! the limb named is the first static one passed in the walk's order, at the
//! gated door, which asks no root, and in a submit alike.
//!
//! And at every header this one place asks, the base's own reads included: a
//! tracker that CANNOT answer is "not now" (`WalkCouldNotRun`, retryable),
//! never the final `SpvError` (400) a false root is. The route maps the first
//! to 503. The base answered both 400.
//!
//! `cargo test -p bsv-overlay-engine --features
//! bsv-overlay-engine/memory-storage --test breach_reads -- --nocapture`
//! prints each row.
// bsv-stack-lean #134: test code
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bsv_overlay_engine::builder::EngineBuilder;
use bsv_overlay_engine::engine::{DoorBudget, DoorLimb, EngineError, WalkBreachPolicy};
use bsv_overlay_engine::storage::memory::MemoryStorage;
use bsv_overlay_engine::topic_manager::{TopicManager, TopicManagerError};
use bsv_overlay_engine::types::*;
use bsv_rs::primitives::{sha256d, to_var_int};
use bsv_rs::script::op::*;
use bsv_rs::transaction::{Beef, ChainTracker, ChainTrackerError, Transaction};

type Hash32 = [u8; 32];

const TOPIC: &str = "tm_test";
/// The block of the first proven transaction of a body; the next is one up.
const FIRST: u32 = 800_000;

/// A header source that writes down every height it is asked, holds every
/// root but the one at `false_at`, and cannot read the header at `fault_at`.
#[derive(Clone, Default)]
struct Headers {
    asked: Arc<Mutex<Vec<u32>>>,
    fault_at: Option<u32>,
    false_at: Option<u32>,
}

#[async_trait]
impl ChainTracker for Headers {
    async fn is_valid_root_for_height(
        &self,
        _root: &str,
        height: u32,
    ) -> Result<bool, ChainTrackerError> {
        self.asked.lock().unwrap().push(height);
        if self.fault_at == Some(height) {
            return Err(ChainTrackerError::NetworkError("unreadable".into()));
        }
        Ok(self.false_at != Some(height))
    }
    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(FIRST + 1_000)
    }
}

struct AdmitOutputZero;

#[async_trait(?Send)]
impl TopicManager for AdmitOutputZero {
    async fn identify_admissible_outputs(
        &self,
        _: &Transaction,
        _: &[u8],
        _: Option<&[u8]>,
        _: SubmitMode,
        _: &TopicAdmittanceContext,
    ) -> Result<AdmittanceInstructions, TopicManagerError> {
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

/// The answer in one word and its limb, and the heights asked, in order.
fn submit(body: &[u8], policy: WalkBreachPolicy, headers: Headers) -> (String, Vec<u32>) {
    let asked = headers.asked.clone();
    let engine = EngineBuilder::new(Box::new(MemoryStorage::new()))
        .with_topic(TOPIC, Box::new(AdmitOutputZero))
        .with_chain_tracker(Box::new(headers))
        .build();
    let tagged = TaggedBEEF::new(body.to_vec(), vec![TOPIC.into()]);
    let answer = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime")
        .block_on(engine.submit_with_report_under(&tagged, SubmitMode::CurrentTx, policy));
    let answer = match answer {
        Ok((steak, report)) => {
            assert_eq!(steak[TOPIC].outputs_to_admit, vec![0]);
            match report.walk_could_not_run {
                Some(stop) => format!("goes on, {}", stop.limb.as_str()),
                None => "admitted, walked".into(),
            }
        }
        Err(EngineError::WalkCouldNotRun(stop)) => format!("not now, {}", stop.limb.as_str()),
        Err(EngineError::SpvError(why)) => format!("refused: {why}"),
        Err(other) => panic!("{other:?}"),
    };
    let asked = asked.lock().unwrap().clone();
    (answer, asked)
}

// ── Bodies ──────────────────────────────────────────────────────────────

/// A transaction of `inputs` (source, vout, unlocking script) paying 1,000
/// to each of `locks`.
fn tx(inputs: &[(Hash32, u32, &[u8])], locks: &[&[u8]]) -> Vec<u8> {
    let mut raw = 2u32.to_le_bytes().to_vec();
    raw.extend(to_var_int(inputs.len() as u64));
    for (prev, vout, unlock) in inputs {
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

/// A V1 BEEF of `proven`, each alone in its own block from [`FIRST`] up, then
/// `unproven`, the subject last.
fn beef(proven: &[Vec<u8>], unproven: &[Vec<u8>]) -> Vec<u8> {
    beef_from(FIRST, proven, unproven)
}
fn beef_from(first: u32, proven: &[Vec<u8>], unproven: &[Vec<u8>]) -> Vec<u8> {
    let mut body = vec![0x01, 0x00, 0xbe, 0xef];
    body.extend(to_var_int(proven.len() as u64));
    for (i, raw) in proven.iter().enumerate() {
        body.extend(to_var_int(u64::from(first) + i as u64));
        body.extend_from_slice(&[0x01, 0x01, 0x00, 0x02]);
        body.extend_from_slice(&sha256d(raw));
    }
    body.extend(to_var_int((proven.len() + unproven.len()) as u64));
    for (i, raw) in proven.iter().enumerate() {
        body.extend_from_slice(raw);
        body.extend_from_slice(&[0x01, i as u8]);
    }
    for raw in unproven {
        body.extend_from_slice(raw);
        body.push(0x00);
    }
    body
}

/// Every unlocking script here.
const PUSH: &[u8] = &[0x01, 0x42];

fn plain() -> Vec<u8> {
    vec![OP_DROP, OP_1]
}
/// Past the work limb by itself, inside the others.
fn work() -> Vec<u8> {
    let n = (DoorBudget::DEFAULT.max_work_bytes / DoorBudget::DEFAULT.memory_limit as u64) as usize
        + 100;
    [vec![OP_SHA256; n], plain()].concat()
}
/// Past the memory limb by itself, inside the others.
fn memory() -> Vec<u8> {
    let n = (DoorBudget::DEFAULT.max_memory_bytes / 400) as usize;
    [vec![OP_NOP; n], plain()].concat()
}
/// Past the item limb by itself, inside the others.
fn item() -> Vec<u8> {
    [
        vec![OP_0, OP_CAT],
        [OP_1, OP_NOT, OP_DROP].repeat(3_000),
        plain(),
    ]
    .concat()
}

/// A lock whose coin's era the door does not judge (pay-to-script-hash).
fn era() -> Vec<u8> {
    [&[OP_HASH160, 20][..], &[0x42; 20], &[OP_EQUAL]].concat()
}

/// A subject whose input `i` spends its own proven source, locked by
/// `locks[i]`.
fn over_sources(locks: &[Vec<u8>]) -> Vec<u8> {
    over_sources_but(locks, None)
}
/// The same, the source of input `missing` left out of the body.
fn over_sources_but(locks: &[Vec<u8>], missing: Option<usize>) -> Vec<u8> {
    let mut proven: Vec<_> = locks
        .iter()
        .enumerate()
        .map(|(i, lock)| tx(&[([0xa0 + i as u8; 32], 0, &[])], &[lock]))
        .collect();
    let inputs: Vec<_> = proven.iter().map(|p| (sha256d(p), 0, PUSH)).collect();
    let subject = tx(&inputs, &[&[OP_1]]);
    if let Some(at) = missing {
        proven.remove(at);
    }
    beef(&proven, &[subject])
}

/// The subject over an UNPROVEN parent locked by `lock`, itself over a proven
/// funding locked by `funding_lock`.
fn over_an_unproven_parent(funding_lock: &[u8], lock: &[u8]) -> Vec<u8> {
    let funding = tx(&[([0xa0; 32], 0, &[])], &[funding_lock]);
    let parent = tx(&[(sha256d(&funding), 0, PUSH)], &[lock]);
    let subject = tx(&[(sha256d(&parent), 0, PUSH)], &[&[OP_1]]);
    beef(&[funding], &[parent, subject])
}

/// Two waiting acts: the subject spends an unproven act and a proven coin
/// (block 0); the act spends `lock` of a proven head (block 1) and a proven
/// coin (block 2). The coin of block 0 is REACHED before the act is.
fn an_act_over_a_waiting_act(lock: &[u8]) -> Vec<u8> {
    let coin = tx(&[([0xa0; 32], 0, &[])], &[&plain()]);
    let head = tx(&[([0xa1; 32], 0, &[])], &[lock]);
    let funding = tx(&[([0xa2; 32], 0, &[])], &[&plain()]);
    let act = tx(
        &[(sha256d(&head), 0, PUSH), (sha256d(&funding), 0, PUSH)],
        &[&plain()],
    );
    let subject = tx(
        &[(sha256d(&act), 0, PUSH), (sha256d(&coin), 0, PUSH)],
        &[&[OP_1]],
    );
    beef(&[coin, head, funding], &[act, subject])
}

/// `(name, body, the limb named, the blocks the base asks, in order)`.
type Case = (&'static str, Vec<u8>, &'static str, &'static [u32]);

fn cases() -> Vec<Case> {
    let (w, m, i, p, e) = (work(), memory(), item(), plain(), era());
    let three = |a: &Vec<u8>, b: &Vec<u8>| over_sources(&[a.clone(), b.clone(), p.clone()]);
    vec![
        ("work at input 0", three(&w, &p), "over_work", &[0]),
        ("work at input 1", three(&p, &w), "over_work", &[0, 1]),
        ("memory at input 0", three(&m, &p), "over_memory", &[0]),
        (
            "work over an unproven parent",
            over_an_unproven_parent(&p, &w),
            "over_work",
            &[],
        ),
        (
            "work in a waiting act",
            an_act_over_a_waiting_act(&w),
            "over_work",
            &[0, 1],
        ),
        // A walk with no item limb ran these three to their end: all asked.
        ("item at input 0", three(&i, &p), "over_item", &[2, 1, 0]),
        (
            "item over an unproven parent",
            over_an_unproven_parent(&p, &i),
            "over_item",
            &[0],
        ),
        (
            "item in a waiting act",
            an_act_over_a_waiting_act(&i),
            "over_item",
            &[0, 2, 1],
        ),
        // Past both: that walk stopped at the work or the memory limb, and the
        // name is the first one's.
        ("work, then item", three(&w, &i), "over_work", &[0]),
        ("item, then work", three(&i, &w), "over_item", &[0, 1]),
        ("memory, then item", three(&m, &i), "over_memory", &[0]),
        ("item, then memory", three(&i, &m), "over_item", &[0, 1]),
        // That walk stopped at the coin's era, before any charge of the input.
        ("era, then item", three(&e, &i), "over_item", &[0]),
        ("item, then era", three(&i, &e), "over_item", &[0, 1]),
        ("era, then work", three(&e, &w), "over_work", &[0]),
        (
            "item under an unproven parent of a declined era",
            over_an_unproven_parent(&i, &e),
            "over_item",
            &[],
        ),
        (
            "work under an unproven parent of a declined era",
            over_an_unproven_parent(&w, &e),
            "over_work",
            &[],
        ),
    ]
}

/// THE STATED EXCEPTION: bodies the base REFUSED (a source the body lacks)
/// before it asked any root. No script is run and no fault is judged ahead of
/// a static limb, so the breach is their answer and its roots are asked: were
/// none asked, a submit under the network's word would go on over proofs
/// nobody checked. The blocks are this engine's, not the base's (none).
fn refused_by_the_base() -> Vec<Case> {
    let (w, i, p) = (work(), item(), plain());
    vec![
        (
            "item at input 0, the source of input 1 missing",
            over_sources_but(&[i, p.clone(), p.clone()], Some(1)),
            "over_item",
            &[1, 0],
        ),
        (
            "the source of input 0 missing, work at input 1",
            over_sources_but(&[p.clone(), w, p], Some(0)),
            "over_work",
            &[0],
        ),
    ]
}

const POLICIES: [(WalkBreachPolicy, &str); 2] = [
    (WalkBreachPolicy::NetworkAccepted, "goes on"),
    (WalkBreachPolicy::NotNow, "not now"),
];

/// THE COUNT (condition (a)): the blocks asked after a breach are the earlier
/// walk's, in its order, no more and no fewer, under both policies, and the
/// answer is each policy's own whichever limb was passed.
#[test]
fn a_breach_asks_only_what_a_walk_in_order_asked() {
    asks_and_answers(cases());
}

/// The exception, as it is ([`refused_by_the_base`]).
#[test]
fn a_breach_of_a_body_the_base_refused_still_asks_its_roots() {
    asks_and_answers(refused_by_the_base());
}

fn asks_and_answers(cases: Vec<Case>) {
    let mut wrong = Vec::new();
    for (name, body, limb, blocks) in cases {
        for (policy, word) in POLICIES {
            let (answer, asked) = submit(&body, policy, Headers::default());
            let asked: Vec<u32> = asked.iter().map(|h| h - FIRST).collect();
            println!("| {name} | {policy:?} | {asked:?} | {answer} |");
            let expected = (format!("{word}, {limb}"), blocks.to_vec());
            if (&answer, &asked) != (&expected.0, &expected.1) {
                wrong.push(format!(
                    "{name}, {policy:?}: {answer}, asked {asked:?}; expected {expected:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The gated door's walk and its estimate, which ask no root: the limb each
/// names, `None` for a body whose road goes on to the network.
fn gated(body: &[u8]) -> [Option<&'static str>; 2] {
    let engine = EngineBuilder::new(Box::new(MemoryStorage::new())).build();
    let subject = Beef::from_binary(body).unwrap().txs.last().unwrap().txid();
    let walked = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime")
        .block_on(engine.verify_scripts_only(body, &subject));
    let estimated = engine.door_estimate(body, &subject).map(|read| read.stats);
    [walked, estimated].map(|answer| match answer {
        Err(EngineError::ScriptWalkOverBudget { limb, .. }) => match limb {
            DoorLimb::Item => Some("over_item"),
            DoorLimb::Work => Some("over_work"),
            DoorLimb::Memory => Some("over_memory"),
            DoorLimb::Era => None,
            other => panic!("{other:?}"),
        },
        Ok(_) => None,
        Err(other) => panic!("{other:?}"),
    })
}

/// ONE BODY, ONE NAME: the first static limb passed in the walk's order, at
/// the gated door and in a submit under either policy. `named_by_priority` is
/// the word of a judge that names the item limb ahead of the others wherever
/// it is passed: every row is "not yet" by it too, so where the two words
/// differ only the name does. The coin's era is no static limb: an
/// input declined for it neither names the answer nor sends a body past a limb
/// further on to the network.
#[test]
fn one_body_one_name_at_the_gated_door_and_in_the_submit() {
    let (w, m, i, p, e) = (work(), memory(), item(), plain(), era());
    let mut wrong = Vec::new();
    for (name, locks, named_by_priority, limb) in [
        ("item alone", [&i, &p], "over_item", "over_item"),
        ("item, then work", [&i, &w], "over_item", "over_item"),
        ("work, then item", [&w, &i], "over_item", "over_work"),
        ("memory, then item", [&m, &i], "over_item", "over_memory"),
        ("era, then item", [&e, &i], "over_item", "over_item"),
        ("era, then work", [&e, &w], "over_work", "over_work"),
    ] {
        let body = over_sources(&locks.map(Clone::clone));
        let mut answers = vec![("the gated door", gated(&body).map(|l| l.map(String::from)))];
        for (policy, word) in POLICIES {
            let (answer, _) = submit(&body, policy, Headers::default());
            let named = answer.strip_prefix(&format!("{word}, ")).map(String::from);
            answers.push((word, [named.clone(), named]));
        }
        println!("| {name} | by priority {named_by_priority} | {answers:?} |");
        for (road, named) in answers {
            if named != [Some(limb.to_string()), Some(limb.to_string())] {
                wrong.push(format!("{name}, {road}: {named:?}, expected {limb}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // With no static breach the era keeps its own road at the gated door.
    assert_eq!(gated(&over_sources(&[e, p])), [None, None]);
}

/// A coin PROVEN BELOW THE GENESIS HEIGHT stops that walk as the
/// pay-to-script-hash shape does: its own header is asked, the next is not.
#[test]
fn a_coin_proven_below_genesis_stops_the_roots_too() {
    const EARLY: u32 = 500_000;
    let coin = tx(&[([0xa0; 32], 0, &[])], &[&plain()]);
    let heavy = tx(&[([0xa1; 32], 0, &[])], &[&item()]);
    let inputs = [(sha256d(&coin), 0, PUSH), (sha256d(&heavy), 0, PUSH)];
    let body = beef_from(EARLY, &[coin, heavy], &[tx(&inputs, &[&[OP_1]])]);
    for (policy, word) in POLICIES {
        let (answer, asked) = submit(&body, policy, Headers::default());
        assert_eq!((answer, asked), (format!("{word}, over_item"), vec![EARLY]));
    }
}

/// THE BASE'S OWN READ: one header, which the base asked for this very body in
/// this same arm. One that CANNOT be read is "not now" under either policy,
/// where the base answered the 400 of a bad proof (a change of this arm's
/// answer: a tracker that cannot answer is never a verdict on a body); the
/// SAME ROOT ANSWERED FALSE is the refusal it was.
#[test]
fn the_bases_own_read_unreadable_is_not_now_and_false_is_the_refusal() {
    let body = over_sources(&[work(), plain()]);
    for (policy, _) in POLICIES {
        let unreadable = Headers {
            fault_at: Some(FIRST),
            ..Headers::default()
        };
        let (answer, asked) = submit(&body, policy, unreadable);
        assert_eq!(
            (answer.as_str(), asked),
            ("not now, over_work", vec![FIRST])
        );
        let not_held = Headers {
            false_at: Some(FIRST),
            ..Headers::default()
        };
        let (answer, asked) = submit(&body, policy, not_held);
        assert!(
            answer.starts_with("refused: Invalid merkle path for transaction"),
            "{answer}"
        );
        assert_eq!(asked, vec![FIRST]);
    }
}

/// THE HOLD (condition (b)): a header the breach's roots check CANNOT read is
/// "not now" (`WalkCouldNotRun`) under EITHER policy, never a refusal; a root
/// the chain does NOT hold stays the `SpvError` refusal it is; a header the
/// walk never needed changes nothing, the body keeps its own answer.
#[test]
fn a_header_that_cannot_be_read_is_not_now_a_false_root_still_refuses() {
    let mut wrong = Vec::new();
    for (name, body, limb, blocks) in cases().into_iter().chain(refused_by_the_base()) {
        let count = Beef::from_binary(&body).unwrap().bumps.len() as u32;
        for (policy, word) in POLICIES {
            for block in 0..count {
                let height = Some(FIRST + block);
                let unreadable = Headers {
                    fault_at: height,
                    ..Headers::default()
                };
                let not_held = Headers {
                    false_at: height,
                    ..Headers::default()
                };
                // The tracker cannot read the header the walk relied on.
                let (answer, _) = submit(&body, policy, unreadable);
                let right = if blocks.contains(&block) {
                    answer == format!("not now, {limb}")
                } else {
                    answer == format!("{word}, {limb}")
                };
                if !right {
                    wrong.push(format!(
                        "unreadable {name}, {policy:?}, block {block}: {answer}"
                    ));
                }
                // The chain does not hold the root.
                let (answer, _) = submit(&body, policy, not_held);
                let right = if blocks.contains(&block) {
                    answer.starts_with("refused: Invalid merkle path for transaction")
                } else {
                    answer == format!("{word}, {limb}")
                };
                if !right {
                    wrong.push(format!(
                        "not_held {name}, {policy:?}, block {block}: {answer}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The honest picture head, past the work limb by itself: one header, no more.
#[test]
fn an_honest_head_past_the_work_limb_asks_one_header() {
    let body = include_bytes!("fixtures/zanaadu-pf-head-dc4ca9ea.beef");
    for (policy, word) in POLICIES {
        let (answer, asked) = submit(body, policy, Headers::default());
        println!("| the picture head | {policy:?} | {asked:?} | {answer} |");
        assert_eq!(answer, format!("{word}, over_work"));
        assert_eq!(asked.len(), 1, "{asked:?}");
    }
}
