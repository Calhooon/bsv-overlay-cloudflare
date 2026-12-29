//! Lane DOOR-ITEM-LIMB and its fold: the gated door's "not yet" for a body
//! past a limb of the door's budget. No native harness drives `/submit` (`worker::Env`), so the route is
//! held in two halves: its decision and its body are the pure functions the
//! arm calls, run here over the verdict of a REAL engine under the Worker's
//! budget; and the arm's order, a return before the broadcaster is even
//! built, is read from its source.

use overlay_engine::engine::{DoorLimb, EngineError, WalkCouldNotRun, WalkLimb, WalkStats};

use bsv_rs::primitives::{sha256d, to_var_int};
use bsv_rs::script::op::*;

fn raw_tx(prevs: &[([u8; 32], u32)], unlock: &[u8], locks: &[Vec<u8>]) -> Vec<u8> {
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

/// The door's verdict on one transaction spending `locks`, a proven parent's
/// outputs, each with `unlock`.
fn door(unlock: &[u8], locks: &[Vec<u8>]) -> (Result<WalkStats, EngineError>, String) {
    let (engine, body, txid) = engine_and_body(unlock, locks);
    let verdict = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(engine.verify_scripts_only(&body, &txid));
    (verdict, txid)
}

/// An engine under the Worker's budget, and the body [`door`] asks it of.
fn engine_and_body(
    unlock: &[u8],
    locks: &[Vec<u8>],
) -> (overlay_engine::engine::Engine, Vec<u8>, String) {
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
    let mut txid = sha256d(&subject);
    txid.reverse();
    let txid = hex::encode(txid);
    let engine = overlay_engine::builder::EngineBuilder::new(Box::new(
        overlay_engine::storage::memory::MemoryStorage::new(),
    ))
    .with_walk_budget(crate::WORKER_WALK_BUDGET)
    .build();
    (engine, body, txid)
}

/// 100,000 zeros, then 90,000 `OP_IFDUP`: valid, and past the item limb.
fn over_item() -> (Vec<u8>, Vec<u8>) {
    let mut unlock = vec![OP_PUSHDATA4];
    unlock.extend_from_slice(&100_000u32.to_le_bytes());
    unlock.extend(vec![0u8; 100_000]);
    let mut lock = vec![OP_IFDUP; 90_000];
    lock.extend([OP_DROP, OP_1]);
    (unlock, lock)
}

/// More hash opcodes than the work limb holds, over a short item.
fn over_work() -> Vec<u8> {
    let mut lock = vec![OP_SHA256; 600];
    lock.extend([OP_DROP, OP_1]);
    lock
}

#[test]
fn item_w_the_gated_door_answers_a_body_past_the_item_limb_not_yet() {
    let (unlock, lock) = over_item();
    let (verdict, txid) = door(&unlock, &[lock]);
    let stop = crate::routes::gated_not_yet(&verdict, &txid)
        .unwrap_or_else(|| panic!("not yet, got {verdict:?}"));
    assert_eq!(
        (stop.limb, stop.subject_txid.as_str(), stop.subject_judged),
        (WalkLimb::OverItem, txid.as_str(), false)
    );
    assert_eq!(crate::routes::walk_could_not_run_status(&stop), 503);
    let body = crate::routes::walk_not_now_body(&stop);
    assert_eq!(body["code"], "walk-could-not-run");
    assert_eq!(body["limb"], "over_item");
    assert_eq!(body["retryable"], true);
    assert_eq!(body["retryAfterSecs"], 600);
    let message = body["message"].as_str().unwrap();
    println!("{body}");
    assert!(message.starts_with("not yet: "), "{message}");
    assert!(message.contains("broadcast, admitted and queued nothing"));
    assert!(message.contains("PROVEN, after its block"));
    for word in ["invalid", "refused", "rejected", "too large", "size"] {
        assert!(!message.contains(word), "{word}: {message}");
    }
}

/// An input whose scripts, once parsed, are past the memory limb.
fn over_memory() -> Vec<u8> {
    let mut lock = vec![OP_NOP; 120_000];
    lock.extend([OP_DROP, OP_1]);
    lock
}

/// ITEM H at the route: a body past the item limb AND the work limb is "not
/// yet" whichever comes first, and the limb named is that one.
#[test]
fn item_h_w_a_body_over_the_item_and_the_work_limb_is_answered_not_yet() {
    let (unlock, lock) = over_item();
    for (locks, limb) in [
        ([over_work(), lock.clone()], WalkLimb::OverWork),
        ([lock, over_work()], WalkLimb::OverItem),
    ] {
        let (verdict, txid) = door(&unlock, &locks);
        let stop = crate::routes::gated_not_yet(&verdict, &txid)
            .unwrap_or_else(|| panic!("not yet, got {verdict:?}"));
        assert_eq!(stop.limb, limb);
    }
}

/// NOTHING IS FORWARDED UNWALKED FOR BEING TOO LARGE TO CHECK: a body past the
/// WORK limb alone, one past an input's script MEMORY alone, one whose FRAME
/// is past the memory limb, and one whose script trips the interpreter's own
/// memory limit are each "not yet", in the item limb's shape, each with its
/// own limb and its own counter. The estimate that stands before a deferral
/// answers the first three as the walk does; the last is found by running.
#[test]
fn item_w_a_body_past_the_work_or_the_memory_limb_alone_is_answered_not_yet() {
    let mut frame = vec![OP_1, OP_RETURN];
    frame.extend(vec![0u8; 13_000_000]);
    // One zero byte doubled past the interpreter's 128 KB.
    let mut trips = vec![OP_1];
    trips.extend([OP_DUP, OP_CAT].repeat(18));
    for (name, lock, limb, word, counter, estimated) in [
        (
            "work",
            over_work(),
            WalkLimb::OverWork,
            "over_work",
            "submit_script_walk_over_budget_total",
            true,
        ),
        (
            "an input's memory",
            over_memory(),
            WalkLimb::OverMemory,
            "over_memory",
            "submit_script_walk_over_memory_total",
            true,
        ),
        (
            "the frame's memory",
            frame,
            WalkLimb::OverMemory,
            "over_memory",
            "submit_script_walk_over_memory_total",
            true,
        ),
        (
            "the interpreter's limit",
            trips,
            WalkLimb::OverWork,
            "over_work",
            "submit_script_walk_over_budget_total",
            false,
        ),
    ] {
        let locks = [lock];
        let (verdict, txid) = door(&[OP_1], &locks);
        let stop = crate::routes::gated_not_yet(&verdict, &txid)
            .unwrap_or_else(|| panic!("{name}: not yet, got {verdict:?}"));
        assert_eq!(stop.limb, limb, "{name}");
        assert_eq!(crate::routes::walk_could_not_run_status(&stop), 503);
        assert_eq!(
            crate::ops::script_walk_over_counter(stop.limb.door_limb()),
            counter,
            "{name}"
        );
        let body = crate::routes::gated_not_yet_body(&stop);
        assert_eq!(body["code"], "walk-could-not-run");
        assert_eq!(body["limb"], word, "{name}");
        assert_eq!(body["retryable"], true);
        assert_eq!(body["retryAfterSecs"], 600);
        let message = body["message"].as_str().unwrap();
        assert!(message.starts_with("not yet: "), "{message}");
        assert!(message.contains(word), "{message}");
        assert!(message.contains("broadcast, admitted and queued nothing"));
        assert!(message.contains("present it again PROVEN, after its block; a sender"));
        for word in ["invalid", "refused", "rejected", "too large", "size"] {
            assert!(!message.contains(word), "{word}: {message}");
        }
        assert_eq!(
            crate::ef_deferred::settle_answer(503, &body.to_string()),
            crate::ef_deferred::Settle::Done,
            "{name}: a deferred run settles on it"
        );
        let (engine, bytes, txid) = engine_and_body(&[OP_1], &locks);
        let read = crate::routes::gated_not_yet(&engine.door_estimate(&bytes, &txid), &txid);
        assert_eq!(
            read.map(|stop| stop.limb),
            estimated.then_some(limb),
            "{name}"
        );
    }
}

/// What still goes on to the network: a walk that is inconclusive for a
/// structural fault, a coin of an era the door does not judge, a walk that
/// passed. The proof limb, which the route stops at its entry, is no pass at
/// the door either, and keeps its own answer.
#[test]
fn item_w_an_inconclusive_walk_and_the_coins_era_go_on_to_the_network() {
    let over = |limb| -> Result<WalkStats, _> {
        Err(EngineError::ScriptWalkOverBudget {
            at_txid: "ab".repeat(32),
            subject_judged: false,
            limb,
            what: "a bound".into(),
        })
    };
    assert_eq!(
        crate::routes::gated_not_yet(&over(DoorLimb::Era), "cd"),
        None
    );
    let proof = crate::routes::gated_not_yet(&over(DoorLimb::Proof), "cd").expect("no pass");
    assert_eq!(proof.limb, WalkLimb::OverProof);
    assert_eq!(
        crate::routes::gated_not_yet_body(&proof),
        crate::routes::proof_limb_body(&proof)
    );
    assert_eq!(crate::routes::walk_could_not_run_status(&proof), 413);
    let inconclusive: Result<WalkStats, _> = Err(EngineError::ScriptWalkInconclusive {
        at_txid: "ab".repeat(32),
        subject_judged: false,
        reason: "a fault".into(),
    });
    assert_eq!(crate::routes::gated_not_yet(&inconclusive, "cd"), None);
    assert_eq!(
        crate::routes::gated_not_yet(&Ok(WalkStats::default()), "cd"),
        None
    );
}

/// Every place the arm asks for "not yet" returns it before anything of the
/// request is at rest, queued, broadcast or admitted: the first before the
/// deferral, the second before the broadcaster is built. So a body answered
/// at either leaves no replay message marked as accepted by the network, which
/// goes on past every limb.
#[test]
fn item_w_the_route_returns_before_any_deferral_or_broadcast() {
    let src = include_str!("routes.rs");
    let parts = &src[src.find("async fn submit_parts(").unwrap()..];
    let at = |needle: &str| {
        parts
            .find(needle)
            .unwrap_or_else(|| panic!("submit_parts holds {needle}"))
    };
    let answer = "return gated_not_yet_answer(&stop, budget.resumed_mid_walk(), counters);";
    let first = at("engine.door_estimate(&gated_beef, &subject_txid);");
    let early = first + parts[first..].find(answer).unwrap();
    let door = at(".verify_scripts_only_with_estimate(&gated_beef, &subject_txid)");
    let late = door + parts[door..].find(answer).unwrap();
    assert!(early - first < 300 && late - door < 900);
    assert!(parts[first..early].contains("gated_not_yet(&read, &subject_txid)"));
    assert!(parts[door..late].contains("gated_not_yet(&verdict, &subject_txid)"));
    for arm in [&parts[first..early], &parts[door..late]] {
        assert!(arm.contains("counters.reason(SubmitReason::WalkCouldNotRun);"));
    }
    // One walk, and the one estimate is the body's that is about to be
    // deferred: a walk that passed prints its own item figure.
    assert_eq!(parts.matches("verify_scripts_only").count(), 2);
    assert_eq!(
        parts.matches(".verify_scripts_only_with_estimate(").count(),
        1
    );
    assert!(parts.contains("(`Engine::verify_scripts_only_with_estimate`:"));
    assert_eq!(parts.matches("door_estimate(").count(), 1);
    assert!(first < door);
    let line = r#"door walk PASSED for {subject_txid} ({script_walk_desc}; bracket {script_verify_ms:.1} ms)""#;
    let passed = &parts[late..at(line)];
    assert!(passed.contains(
        r#""txs={} inputs={} bytes={} hash={} sig={} work={} item={}",
                        stats.unproven_txs,
                        stats.inputs_executed,
                        stats.script_bytes,
                        stats.hash_ops,
                        stats.sig_ops,
                        stats.work_bytes,
                        item_work
                    );"#
    ));
    // The first is asked of a body about to be deferred, where the door runs.
    let budget = at("WorkBudget::InRequest && !work.fits_request() {");
    assert!(budget < first && first - budget < 900);
    assert!(parts[budget..first].contains("ScriptPolicy::Execute"));
    assert!(early < at("crate::ef_deferred::defer("));
    for later in [
        "crate::broadcaster::ArcadeBroadcaster::new(",
        "broadcast_efs_gated(",
        ".submit_with_report(",
        "enqueue_replay(",
        "crate::ef_deferred::pause(",
    ] {
        for (i, _) in parts.match_indices(later) {
            assert!(late < i, "the answer precedes {later}");
        }
    }
}

/// The door's static part over one of the shapes whose EF is past the
/// in-request budget: "not yet", from the bytes alone.
#[test]
fn item_w_a_body_past_the_ef_budget_and_the_item_limb_is_answered_before_it_is_deferred() {
    let (mut unlock, lock) = over_item();
    // A subject of its own past 256 KiB of EF: a second push it never uses.
    unlock.push(OP_PUSHDATA4);
    unlock.extend_from_slice(&30_000u32.to_le_bytes());
    unlock.extend(vec![0u8; 30_000]);
    let (engine, body, txid) = engine_and_body(&unlock, &vec![lock; 3]);
    let (efs, subject) = crate::ef::beef_to_ef_batch(&body).expect("converts");
    assert_eq!(subject, txid);
    let work = crate::ef_deferred::EfWork::of(&efs, &subject);
    assert!(!work.fits_request(), "deferred without the limb: {work:?}");
    let read = engine.door_estimate(&body, &txid);
    let stop = crate::routes::gated_not_yet(&read, &txid)
        .unwrap_or_else(|| panic!("not yet, got {read:?}"));
    assert_eq!(stop.limb, WalkLimb::OverItem);
}

/// A body of `txs`, the first proven, the last the subject; `decoy` is one
/// more entry nothing reaches, which names BUMP 0 though it does not carry it.
fn body_of(txs: &[Vec<u8>], decoy: bool) -> (Vec<u8>, String) {
    let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
    body.extend(to_var_int(800_000));
    body.extend_from_slice(&[0x01, 0x01, 0x00, 0x02]);
    body.extend_from_slice(&sha256d(&txs[0]));
    body.push(txs.len() as u8 + u8::from(decoy));
    for (i, tx) in txs.iter().enumerate() {
        body.extend_from_slice(tx);
        if i > 0 {
            body.push(0x00);
            continue;
        }
        body.extend_from_slice(&[0x01, 0x00]);
        if decoy {
            body.extend(raw_tx(&[([0xbb; 32], 0)], &[], &[vec![OP_1]]));
            body.extend_from_slice(&[0x01, 0x00]);
        }
    }
    let mut txid = sha256d(&txs[txs.len() - 1]);
    txid.reverse();
    (body, hex::encode(txid))
}

/// NOTHING HIDES THE WORK OR THE MEMORY LIMB (lane DOOR-ITEM-LIMB-FOLD-2): a
/// body past one of them alone that also carries a false proof claim on an
/// entry nothing reaches, an earlier input of an era the door does not judge,
/// or a sibling ancestor whose source is missing is "not yet" on BOTH roads,
/// the estimate before a deferral and the walk; each went on to the
/// broadcaster by one of them at least. Each road returns its answer before
/// anything is written, queued or broadcast
/// (`item_w_the_route_returns_before_any_deferral_or_broadcast`).
#[test]
fn item_w_nothing_hides_the_work_or_the_memory_limb_on_either_road() {
    let mut era = vec![OP_HASH160, 20];
    era.extend([0x11; 20]);
    era.push(OP_EQUAL);
    for (lock, limb) in [
        (over_work(), WalkLimb::OverWork),
        (over_memory(), WalkLimb::OverMemory),
    ] {
        let parent = raw_tx(&[([0xaa; 32], 0)], &[], &[lock.clone(), era.clone()]);
        let id = sha256d(&parent);
        let one = || [vec![OP_1]];
        let direct = raw_tx(&[(id, 0)], &[OP_1], &one());
        let after_the_era = raw_tx(&[(id, 1), (id, 0)], &[OP_1], &one());
        let orphan = raw_tx(&[([0xcc; 32], 0)], &[], &one());
        let over_both = raw_tx(&[(sha256d(&direct), 0), (sha256d(&orphan), 0)], &[], &one());
        for (name, (body, txid)) in [
            (
                "a false claim",
                body_of(&[parent.clone(), direct.clone()], true),
            ),
            ("the era", body_of(&[parent.clone(), after_the_era], false)),
            (
                "a missing source",
                body_of(&[parent.clone(), direct, orphan, over_both], false),
            ),
        ] {
            let (_, subject) = crate::ef::beef_to_ef_batch(&body).expect("converts");
            assert_eq!(subject, txid, "{name}: the arm reaches the door");
            let engine = engine_and_body(&[], &[vec![OP_1]]).0;
            let walk = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(engine.verify_scripts_only(&body, &txid));
            for (road, verdict) in [
                (
                    "deferred",
                    engine.door_estimate(&body, &txid).map(|read| read.stats),
                ),
                ("in the request", walk),
            ] {
                let stop = crate::routes::gated_not_yet(&verdict, &txid)
                    .unwrap_or_else(|| panic!("{limb:?}, {name}, {road}: {verdict:?}"));
                assert_eq!((stop.limb, stop.subject_judged), (limb, false), "{name}");
                assert_eq!(crate::routes::walk_could_not_run_status(&stop), 503);
            }
        }
    }
}

/// A job at rest from before a limb, whose earlier run already posted its
/// subject, does not say that nothing was broadcast: it says what this RUN did
/// and, in the proof limb's own words, that an earlier one posted. Every other
/// run, and a request, keeps the plain answer.
#[test]
fn item_w_a_resumed_run_past_a_limb_says_an_earlier_run_posted_its_subject() {
    use crate::ef_deferred::WorkBudget;
    use crate::routes::{gated_not_yet_body, gated_not_yet_body_of, PROOF_LIMB_EARLIER_RUN_WORDS};
    let (verdict, txid) = door(&[OP_1], &[over_work()]);
    let mut stop = crate::routes::gated_not_yet(&verdict, &txid).expect("not yet");
    let nothing = "this request broadcast, admitted and queued nothing";
    for budget in [
        WorkBudget::InRequest,
        WorkBudget::Resumed { from_leg: 0 },
        WorkBudget::Resumed { from_leg: 3 },
    ] {
        let posted = budget.resumed_mid_walk();
        let body = gated_not_yet_body_of(&stop, posted);
        let message = body["message"].as_str().unwrap();
        assert_eq!(message.contains(PROOF_LIMB_EARLIER_RUN_WORDS), posted);
        assert_eq!(message.contains(nothing), !posted, "{message}");
        assert_eq!(
            message.contains("this run broadcast, admitted and queued nothing; an earlier run"),
            posted
        );
        assert_eq!(
            (&body["limb"], &body["retryable"]),
            (&"over_work".into(), &true.into())
        );
        assert_eq!(
            crate::ef_deferred::settle_answer(503, &body.to_string()),
            crate::ef_deferred::Settle::Done
        );
    }
    assert_eq!(
        gated_not_yet_body(&stop),
        gated_not_yet_body_of(&stop, false)
    );
    // The proof limb keeps its own body on both.
    stop.limb = WalkLimb::OverProof;
    assert_eq!(
        gated_not_yet_body_of(&stop, true),
        crate::routes::proof_limb_body_of(&stop, true)
    );
}

/// THE BELT: a deferred run answered "not yet" (a job at rest from before the
/// limb) settles at once with that answer, whole, and its bytes are released;
/// every other 503 is run again.
#[test]
fn item_w_a_deferred_run_answered_not_yet_settles_in_one_run() {
    use crate::ef_deferred::{settle, settle_answer, Settle};
    let (unlock, lock) = over_item();
    let (verdict, txid) = door(&unlock, &[lock]);
    let stop = crate::routes::gated_not_yet(&verdict, &txid).expect("not yet");
    let status = crate::routes::walk_could_not_run_status(&stop);
    let text = crate::routes::walk_not_now_body(&stop).to_string();
    assert_eq!(settle(status), Settle::Again, "by its status alone");
    assert_eq!(settle_answer(status, &text), Settle::Done);
    for (status, body, settled) in [
        (503, r#"{"status":"error","retryable":true}"#, Settle::Again),
        (502, "not json", Settle::Again),
        (202, r#"{"resumeAt":4}"#, Settle::Again),
        (200, "{}", Settle::Done),
        (422, "{}", Settle::Done),
    ] {
        assert_eq!(settle_answer(status, body), settled, "{status} {body}");
    }
    // The poll serves the answer's own fields at the top of the job's answer.
    let served: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        (
            &served["limb"],
            &served["retryable"],
            &served["retryAfterSecs"]
        ),
        (
            &serde_json::json!("over_item"),
            &serde_json::json!(true),
            &serde_json::json!(600)
        )
    );
    // The run's one decision, and what `Done` does.
    let src = include_str!("ef_deferred.rs");
    let run = &src[src.find("pub async fn run_job(").unwrap()..];
    let run = &run[..run.find("pub async fn redrive(").unwrap()];
    let decided = run.find("match settle_answer(status, &text) {").unwrap();
    assert!(!run.contains(" settle(status)"));
    let done = &run[decided..run.find("Settle::Again =>").unwrap()];
    assert!(done.contains(r#"settle_job(&db, reference, "done", status, &text).await;"#));
    assert!(done.contains("release(env, &db, reference, &job.at_rest).await;"));
}

#[test]
fn item_w_the_counters_are_named_by_the_limb() {
    assert_eq!(
        crate::ops::script_walk_over_counter(DoorLimb::Item),
        "submit_script_walk_over_item_total"
    );
    assert_eq!(
        crate::ops::engine_walk_over_counter(WalkLimb::OverItem),
        "submit_engine_walk_over_item_total"
    );
    let ops = include_str!("ops.rs");
    for seeded in [
        "        COUNTER_SUBMIT_SCRIPT_WALK_OVER_ITEM,\n",
        "        COUNTER_SUBMIT_ENGINE_WALK_OVER_ITEM,\n",
    ] {
        assert!(ops.contains(seeded), "served from 0: {seeded}");
    }
    let stop = WalkCouldNotRun {
        subject_txid: "ab".repeat(32),
        at_txid: "ab".repeat(32),
        subject_judged: false,
        limb: WalkLimb::OverItem,
        what: String::new(),
    };
    assert!(!stop.limb.same_bytes_will_fail());
    assert_eq!(
        crate::submit_counters::Reason::engine(&EngineError::WalkCouldNotRun(stop)).slug(),
        "walk_could_not_run"
    );
}

/// 100,000 minimal transactions: past the memory limb by the
/// frame alone.
fn over_the_frame() -> Vec<u8> {
    const N: u32 = 100_000;
    let mut body = vec![0x01, 0x00, 0xbe, 0xef, 0];
    body.extend(to_var_int(u64::from(N)));
    let raw = raw_tx(&[([0xaa; 32], 0)], &[], &[vec![]]);
    for i in 0..N {
        let at = body.len();
        body.extend_from_slice(&raw);
        body[at + 5..at + 9].copy_from_slice(&i.to_le_bytes());
        body.push(0);
    }
    body
}

/// THE MEMORY LIMB OVER THE FRAME is asked at the route's entry, where the
/// door's walk runs, and its answer is the one the door gives after the whole
/// body was parsed: the same limb, the same words. With the switch off, on the
/// ungated paths and for a caller refused the operator's credential it reads
/// nothing.
#[test]
fn item_w_the_frames_memory_is_asked_before_any_parse() {
    use crate::submit_gate::{AdmissionPath, AdmitPolicy, ScriptPolicy, SubmitAction};
    let gated = |scripts| SubmitAction::ProceedWithNetworkGate {
        path: AdmissionPath::NetworkGated,
        scripts,
        admit: AdmitPolicy::Fast,
    };
    let past = over_the_frame();
    let stop = crate::routes::intake_memory_answer(&gated(ScriptPolicy::Execute), &past)
        .expect("past the limb by its frame");
    assert_eq!(stop.limb, WalkLimb::OverMemory);
    assert_eq!(crate::routes::walk_could_not_run_status(&stop), 503);
    let (engine, _, txid) = engine_and_body(&[], &[vec![OP_1]]);
    let door = crate::routes::gated_not_yet(&engine.door_estimate(&past, &txid), &txid).unwrap();
    assert_eq!((door.limb, &door.what), (stop.limb, &stop.what));
    let body = crate::routes::gated_not_yet_body(&stop);
    assert_eq!(body["limb"], "over_memory");
    assert_eq!(body["retryable"], true);
    let message = body["message"].as_str().unwrap();
    assert!(
        message.starts_with(
            "not yet: this host did not run all the scripts of this body (over_memory: "
        ),
        "{message}"
    );
    for action in [
        gated(ScriptPolicy::Skip),
        SubmitAction::ProceedWithoutGate {
            path: AdmissionPath::HistoricalSpv,
            lenient_unbarred: false,
        },
        SubmitAction::RefuseUnauthenticated(AdmissionPath::CurrentTx),
    ] {
        assert!(crate::routes::intake_memory_answer(&action, &past).is_none());
    }
    // An input's scripts past the limb are the walk's to find, not the frame's.
    let (_, inside, _) = engine_and_body(&[], &[over_memory()]);
    assert!(crate::routes::intake_memory_answer(&gated(ScriptPolicy::Execute), &inside).is_none());
}

/// THE GATED ARM READS A BODY ONCE before its broadcaster: one read of the
/// submitted bytes, another only of bytes a courier's source was merged into,
/// and no parse beside them; the frame's limbs stand before it, and the read is
/// spent before the door's walk.
#[test]
fn item_w_the_arm_reads_a_body_once() {
    let src = include_str!("routes.rs");
    let parts = &src[src.find("async fn submit_parts(").unwrap()..];
    let at = |needle: &str| {
        parts
            .find(needle)
            .unwrap_or_else(|| panic!("submit_parts holds {needle}"))
    };
    let read = at("crate::ef::GatedRead::of(&tagged_beef.beef)");
    assert!(at("intake_proof_answer(&action, &tagged_beef.beef)") < read);
    assert!(at("intake_memory_answer(&action, &tagged_beef.beef)") < read);
    let arm = &parts[at("let invalid = |e: &crate::ef::EfError|")
        ..at("crate::broadcaster::ArcadeBroadcaster::new(")];
    assert_eq!(arm.matches("GatedRead::of(").count(), 1);
    let merged = arm.find("completed_first(").unwrap();
    assert!(arm.find("= if completed {").unwrap() < merged);
    assert_eq!(arm.matches("completed_first(").count(), 1);
    let again = &src[src.find("async fn completed_first(").unwrap()..];
    let again = &again[..again.find("\n}\n").unwrap()];
    assert_eq!(again.matches("GatedRead::of(&merged)").count(), 1);
    assert_eq!(again.matches("GatedRead::of(").count(), 1);
    for parse in [
        "parse_beef(",
        "missing_source_txids(",
        "beef_to_ef_batch(",
        "subject_txid_of(",
        "from_binary(",
    ] {
        assert!(!arm.contains(parse), "{parse}");
        assert!(!again.contains(parse), "{parse}");
    }
    let spent = arm.find("read.ef_batch()").unwrap();
    assert!(spent < arm.find("engine.door_estimate(").unwrap());
    // The one other read: the mined claim of a body that was completed, as submitted.
    assert_eq!(
        arm.matches("proven_subject_raw(&tagged_beef.beef)").count(),
        1
    );
    assert!(arm.contains("Some(_) if completed => crate::ef::proven_subject_raw("));
}

/// A BODY PAST THE IN-REQUEST BUDGET WHOSE UNLOCKING SCRIPT IS NOT PUSH-ONLY is
/// the interpreter's refusal, which the static reads find: the walk's 400, with
/// its words, before anything is at rest or queued; past a limb as well or not.
#[test]
fn item_w_a_refused_script_is_answered_before_it_is_deferred() {
    let mut unlock = vec![OP_PUSHDATA4];
    unlock.extend_from_slice(&100_000u32.to_le_bytes());
    unlock.extend(vec![0u8; 100_000]);
    unlock.push(OP_NOP);
    for lock in [vec![OP_DROP, OP_1], over_item().1] {
        let (engine, body, txid) = engine_and_body(&unlock, &vec![lock; 3]);
        let (efs, _) = crate::ef::beef_to_ef_batch(&body).expect("converts");
        assert!(!crate::ef_deferred::EfWork::of(&efs, &txid).fits_request());
        let read = engine.door_estimate(&body, &txid);
        assert_eq!(crate::routes::gated_not_yet(&read, &txid), None);
        let refusal = crate::routes::ScriptRefusal::of(&read, &txid)
            .unwrap_or_else(|| panic!("the refusal, got {read:?}"));
        let words = refusal.words();
        assert!(
            words.contains(&format!("transaction {txid} input 0: "))
                && words.contains("can only contain push operations"),
            "{words}"
        );
        let (walk, _) = door(&unlock, &[vec![OP_DROP, OP_1]]);
        assert!(crate::routes::ScriptRefusal::of(&walk, &txid).is_some());
    }
    assert!(crate::routes::ScriptRefusal::of(&Ok(WalkStats::default()), "cd").is_none());
    // The order in the arm: estimated, refused, then deferred; one answer for
    // both places.
    let src = include_str!("routes.rs");
    let parts = &src[src.find("async fn submit_parts(").unwrap()..];
    let estimated = parts.find("engine.door_estimate(").unwrap();
    let refused = parts
        .find("ScriptRefusal::of(&read, &subject_txid)")
        .unwrap();
    let deferred = parts.find("crate::ef_deferred::defer(").unwrap();
    assert!(estimated < refused && refused < deferred);
    assert!(parts[refused..deferred]
        .contains("return script_refused_answer(&refusal, &gated_beef, env, ctx, counters);"));
    let walked = parts.find(".verify_scripts_only_with_estimate(").unwrap();
    assert!(parts[walked..].contains("script_refused_answer("));
}
