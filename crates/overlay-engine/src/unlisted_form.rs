//! One transaction form this host takes only with its merkle path: a
//! transaction whose FIRST OUTPUT'S SCRIPT BEGINS with the seven bytes
//! [`UNLISTED_FORM_PREFIX`]. Unproven, it is refused; proven by a path whose
//! root the chain tracker accepts, it passes, because the chain has it. This
//! is the check the key library applies since its 0.12.0
//! (GHSA-hv77-8rpq-h6j9).
//!
//! Three layers, one spelling of the test:
//!
//! - the PREDICATE, [`is_unlisted_form`], over one raw transaction;
//! - the SCAN, [`scan`], which applies it to every raw transaction of a BEEF,
//!   reachable from the subject or not (a body is stored and served whole),
//!   through the frame reader of [`crate::stream_sizing`]: nothing hashed,
//!   nothing copied;
//! - the QUESTION, [`crate::engine::Engine::unlisted_form`], which for each
//!   transaction the scan found asks the chain tracker for the root of its
//!   path. Its answers are [`FormAnswer`].
//!
//! A body holding no such transaction costs one linear read of its frame: it
//! is not parsed here and the tracker is not asked.
//!
//! A refusal is of THESE BYTES, not of the transaction: presented again with
//! its merkle path it passes. The one exception is an engine with no chain
//! tracker: it has nothing to check a path with, and says so.

use std::sync::atomic::{AtomicBool, Ordering};

use bsv_rs::transaction::beef_stream::display_hex;
use bsv_rs::transaction::{ChainTracker, ChainTrackerError};

use crate::engine::{DoorBudget, EngineError};
use crate::script_door::Fields;

/// The bytes the first output's script begins with.
pub const UNLISTED_FORM_PREFIX: [u8; 7] = [0x00, 0x6a, 0x04, 0x63, 0x66, 0x74, 0x78];

/// The words that open the REFUSAL (an [`EngineError::SpvError`]). One
/// spelling: [`FormAnswer::into_submit`] writes them, [`is_unlisted_form_refusal`]
/// reads them.
pub const UNLISTED_FORM_REFUSED_WORDS: &str = "Unlisted form refused:";

/// The words that open the "NOT NOW" (an [`EngineError::SpvError`]): the chain
/// tracker did not answer. Read by [`is_unlisted_form_not_now`].
pub const UNLISTED_FORM_NOT_NOW_WORDS: &str = "Unlisted form not now:";

/// Whether `e` is the final refusal: the same bytes are refused at any time.
#[must_use]
pub fn is_unlisted_form_refusal(e: &EngineError) -> bool {
    matches!(e, EngineError::SpvError(m) if m.starts_with(UNLISTED_FORM_REFUSED_WORDS))
}

/// Whether `e` is the "not now": nothing was judged, and the same bytes may
/// pass once the chain tracker answers. Never a refusal.
#[must_use]
pub fn is_unlisted_form_not_now(e: &EngineError) -> bool {
    matches!(e, EngineError::SpvError(m) if m.starts_with(UNLISTED_FORM_NOT_NOW_WORDS))
}

/// THE PREDICATE: whether the first output's script of `raw_tx` begins with
/// [`UNLISTED_FORM_PREFIX`]. Nothing past that script is read; bytes that end
/// before it, and a transaction of no output, are not of the form.
#[must_use]
pub fn is_unlisted_form(raw_tx: &[u8]) -> bool {
    first_output_script(raw_tx).is_some_and(|script| script.starts_with(&UNLISTED_FORM_PREFIX))
}

fn first_output_script(raw_tx: &[u8]) -> Option<&[u8]> {
    let mut f = Fields { raw: raw_tx, at: 0 };
    f.take(4)?;
    for _ in 0..f.varint()? {
        f.take(36)?;
        f.script()?;
        f.take(4)?;
    }
    if f.varint()? == 0 {
        return None;
    }
    f.take(8)?;
    let script = f.script()?;
    raw_tx.get(script)
}

/// What [`scan`] read of a body.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormScan<'a> {
    /// The raw transactions of the form, in wire order, borrowed from the
    /// body.
    pub found: Vec<&'a [u8]>,
    /// The frame was followed to its end. `false`: not a BEEF frame this
    /// reader follows (the parse refuses it too), and `found` is of what came
    /// before.
    pub followed: bool,
}

/// THE SCAN: every raw transaction of `body` (a BEEF) that is of the form.
#[must_use]
pub fn scan(body: &[u8]) -> FormScan<'_> {
    let mut found = Vec::new();
    let followed = crate::stream_sizing::each_raw_tx(body, &mut |raw| {
        if is_unlisted_form(raw) {
            found.push(raw);
        }
    });
    FormScan { found, followed }
}

/// What the engine answers for a body ([`crate::engine::Engine::unlisted_form`]).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FormAnswer {
    /// No transaction of the body is of the form, or each that is has a path
    /// whose root the chain tracker accepts.
    Clear,
    /// A transaction of the form is not proven here: it has no path, its root
    /// is refused, it is of the 64 bytes no path proves, the body is past the
    /// proof limb (its paths are not read), or the engine has no tracker.
    Unproven {
        /// The first transaction of the form, in wire order, that is not.
        txid: String,
        /// Why it is not taken as proven, and what the sender can do.
        why: String,
    },
    /// The chain tracker did not answer: no verdict.
    TrackerFault {
        /// The transaction of the form whose root was asked.
        txid: String,
        /// The tracker's words.
        why: String,
    },
    /// The bytes are not a BEEF this host reads. The caller's own parse
    /// refuses them.
    NotFollowed,
}

impl FormAnswer {
    /// A submit's reading of the answer: go on, or the error it stops with
    /// (told apart by [`is_unlisted_form_refusal`] and
    /// [`is_unlisted_form_not_now`]).
    pub fn into_submit(self) -> Result<(), EngineError> {
        match self {
            FormAnswer::Clear | FormAnswer::NotFollowed => Ok(()),
            FormAnswer::Unproven { txid, why } => Err(EngineError::SpvError(format!(
                "{UNLISTED_FORM_REFUSED_WORDS} transaction {txid} is not proven here and its \
                 first output's script begins with {} (GHSA-hv77-8rpq-h6j9): {why}",
                bsv_rs::primitives::to_hex(&UNLISTED_FORM_PREFIX)
            ))),
            FormAnswer::TrackerFault { txid, why } => Err(EngineError::SpvError(format!(
                "{UNLISTED_FORM_NOT_NOW_WORDS} the merkle path of transaction {txid} could not \
                 be checked, nothing was judged: {why}"
            ))),
        }
    }
}

/// THE QUESTION, over a borrowed tracker (the GASP anchor check holds one and
/// no engine). It stops at the first transaction it cannot clear and names
/// that one; none after it is hashed.
pub(crate) async fn ask(
    chain_tracker: Option<&dyn ChainTracker>,
    body: &[u8],
    budget: DoorBudget,
) -> FormAnswer {
    let scanned = scan(body);
    if !scanned.followed {
        return FormAnswer::NotFollowed;
    }
    let Some(first) = scanned.found.first() else {
        return FormAnswer::Clear;
    };
    let Some(tracker) = chain_tracker else {
        return FormAnswer::Unproven {
            txid: txid_of(first),
            why: "this engine has no chain tracker to check a merkle path with".into(),
        };
    };
    if let Err(stop) = budget.proof_limb(body) {
        return FormAnswer::Unproven {
            txid: txid_of(first),
            why: format!("its merkle path was not read ({stop})"),
        };
    }
    let roots = RootsAlone {
        inner: tracker,
        faulted: AtomicBool::new(false),
    };
    // The root check draws one at a time and stops at the first that fails:
    // the last drawn is the one it answers for.
    let mut txid = String::new();
    let drawn = scanned.found.iter().map(|raw| {
        txid = txid_of(raw);
        txid.clone()
    });
    match crate::engine::check_roots(&roots, body, drawn).await {
        Ok(()) => FormAnswer::Clear,
        Err(EngineError::BeefParseError(_)) => FormAnswer::NotFollowed,
        Err(e) if roots.faulted.load(Ordering::Relaxed) => FormAnswer::TrackerFault {
            txid,
            why: e.to_string(),
        },
        Err(e) => FormAnswer::Unproven {
            txid,
            why: format!("{e}; present it again with its merkle path"),
        },
    }
}

fn txid_of(raw_tx: &[u8]) -> String {
    #[cfg(test)]
    HASHED.with(|n| n.set(n.get() + 1));
    display_hex(&bsv_rs::primitives::sha256d(raw_tx))
}

#[cfg(test)]
thread_local! {
    /// The transactions this thread's questions hashed.
    static HASHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Lends the tracker to the root check for the ROOTS alone, and notes whether
/// it faulted (on the call, so no error text is matched). The question here
/// is whether the chain has the transaction, not whether its outputs may be
/// spent yet: the tip reads as the highest there is, so the coinbase's depth
/// is never what answers. The submit's own walk asks that where it applies.
struct RootsAlone<'a> {
    inner: &'a dyn ChainTracker,
    faulted: AtomicBool,
}

#[async_trait::async_trait]
impl ChainTracker for RootsAlone<'_> {
    async fn is_valid_root_for_height(
        &self,
        root: &str,
        height: u32,
    ) -> Result<bool, ChainTrackerError> {
        let answer = self.inner.is_valid_root_for_height(root, height).await;
        if answer.is_err() {
            self.faulted.store(true, Ordering::Relaxed);
        }
        answer
    }

    async fn current_height(&self) -> Result<u32, ChainTrackerError> {
        Ok(u32::MAX)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::beef_limits;
    use bsv_rs::script::LockingScript;
    use bsv_rs::transaction::{
        Beef, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput, BEEF_V1,
    };

    fn tx(tag: u32, inputs: u32, locks: &[&[u8]]) -> Transaction {
        let mut tx = Transaction::new();
        for vout in 0..inputs {
            let mut input = TransactionInput::new("11".repeat(32), vout);
            input.unlocking_script =
                Some(bsv_rs::script::UnlockingScript::from_binary(&[0x51; 3]).unwrap());
            tx.inputs.push(input);
        }
        for lock in locks {
            tx.outputs.push(TransactionOutput::new(
                1,
                LockingScript::from_binary(lock).unwrap(),
            ));
        }
        tx.lock_time = tag;
        tx
    }

    /// The seven bytes, and what stands one byte from them.
    #[test]
    fn form_a_the_predicate_reads_the_first_output_alone() {
        let form = UNLISTED_FORM_PREFIX;
        let mut longer = form.to_vec();
        longer.extend([0x20; 40]);
        for inputs in [1u32, 2, 300] {
            assert!(is_unlisted_form(&tx(1, inputs, &[&form]).to_binary()));
            assert!(is_unlisted_form(
                &tx(1, inputs, &[&longer, &[0x51]]).to_binary()
            ));
            assert!(!is_unlisted_form(
                &tx(1, inputs, &[&[0x51], &form]).to_binary()
            ));
            assert!(!is_unlisted_form(&tx(1, inputs, &[&[]]).to_binary()));
        }
        for at in 0..form.len() {
            let mut other = form;
            other[at] ^= 1;
            assert!(!is_unlisted_form(&tx(1, 1, &[&other]).to_binary()), "{at}");
        }
        // By hand: six of the bytes, then the end of the script.
        let whole = tx(1, 1, &[&form]).to_binary();
        let script_at = whole.len() - 4 - form.len();
        let mut six = whole.clone();
        six[script_at - 1] = 6;
        assert!(!is_unlisted_form(&six));
        // Cut anywhere before the script's end it is not read as the form.
        for cut in 0..script_at + form.len() {
            assert!(!is_unlisted_form(&whole[..cut]), "{cut}");
        }
        assert!(is_unlisted_form(&whole[..script_at + form.len()]));
        assert!(!is_unlisted_form(&[1, 0, 0, 0, 0, 0, 0, 0, 0, 0]));
    }

    /// The question stops at the first transaction it cannot clear and names
    /// it: of 50, the first two proven, the third is named and none after it
    /// is hashed.
    #[tokio::test]
    async fn form_c_the_question_stops_at_the_first_it_cannot_clear() {
        let mut txs: Vec<Transaction> = (0..50)
            .map(|tag| tx(tag, 1, &[&UNLISTED_FORM_PREFIX]))
            .collect();
        // The unproven ones spend a proven one, so the writer puts them after.
        let source = txs[0].id();
        for (vout, tx) in txs.iter_mut().enumerate().skip(2) {
            tx.inputs[0].source_txid = Some(source.clone());
            tx.inputs[0].source_output_index = vout as u32;
        }
        let mut beef = Beef::new();
        for (i, tx) in txs.iter().enumerate() {
            let at = (i < 2).then(|| {
                let leaf = MerklePathLeaf::new_txid(1, tx.id());
                let beside = MerklePathLeaf::new(0, "ee".repeat(32));
                beef.merge_bump(MerklePath::new(100 + i as u32, vec![vec![beside, leaf]]).unwrap())
            });
            beef.merge_raw_tx(tx.to_binary(), at);
        }
        let body = beef.to_binary();
        let third = display_hex(&bsv_rs::primitives::sha256d(scan(&body).found[2]));
        assert!(txs[2..].iter().any(|tx| tx.id() == third));
        let tracker = bsv_rs::transaction::AlwaysValidChainTracker::new(1_000);
        let before = HASHED.with(std::cell::Cell::get);
        let answer = ask(Some(&tracker), &body, DoorBudget::DEFAULT).await;
        let hashed = HASHED.with(std::cell::Cell::get) - before;
        assert!(
            matches!(&answer, FormAnswer::Unproven { txid, .. } if *txid == third),
            "{answer:?}"
        );
        assert_eq!(hashed, 3, "none after the first it cannot clear");
    }

    /// The scan sees the transactions the parse reads: over a body in its
    /// frames (V1, V2, V2 with a txid-only entry, atomic), every cut of it and
    /// changes of every byte, whenever `parse_beef` accepts the bytes the frame
    /// reader followed them, handed out exactly the raw transactions of the
    /// parse in the parse's order, and the scan found exactly those whose
    /// parsed first output begins with the seven bytes. (The generated bodies
    /// of the sizing pins: `ibf_h1_*` in `tests/intake_bound.rs`.)
    #[test]
    fn form_b_the_scan_sees_every_transaction_the_parse_reads() {
        let build = |version: Option<u32>| {
            let mut beef = version.map_or_else(Beef::new, Beef::with_version);
            let proven = tx(1, 1, &[&UNLISTED_FORM_PREFIX, &[0x51]]);
            let bump = MerklePath::new(
                800_000,
                vec![
                    vec![
                        MerklePathLeaf::new_txid(2, proven.id()),
                        MerklePathLeaf::new_duplicate(3),
                    ],
                    vec![MerklePathLeaf::new(0, "11".repeat(32))],
                ],
            )
            .unwrap();
            let at = beef.merge_bump(bump);
            beef.merge_raw_tx(proven.to_binary(), Some(at));
            beef.merge_raw_tx(
                tx(2, 2, &[&[0x51], &UNLISTED_FORM_PREFIX]).to_binary(),
                None,
            );
            let stray = tx(3, 1, &[&UNLISTED_FORM_PREFIX]);
            beef.merge_raw_tx(stray.to_binary(), None);
            let last = tx(4, 1, &[&[0x52]]);
            beef.merge_raw_tx(last.to_binary(), None);
            (beef, proven.id(), last.id())
        };
        let (mut v2, proven, last) = build(None);
        let plain = v2.to_binary();
        let mut atomic = bsv_rs::transaction::ATOMIC_BEEF.to_le_bytes().to_vec();
        let mut name = bsv_rs::primitives::from_hex(&last).unwrap();
        name.reverse();
        atomic.extend(name);
        atomic.extend(&plain);
        v2.make_txid_only(&proven);
        let with_stub = v2.to_binary();
        let v1 = build(Some(BEEF_V1)).0.to_binary();
        assert_eq!(scan(&plain).found.len(), 2);
        assert_eq!(scan(&atomic).found.len(), 2);
        assert_eq!(scan(&v1).found.len(), 2);
        assert_eq!(scan(&with_stub).found.len(), 1);

        let (mut parsed, mut refused, mut with_form) = (0usize, 0usize, 0usize);
        let mut check = |bytes: &[u8]| {
            let Ok(beef) = beef_limits::parse_beef(bytes, &beef_limits::ENGINE_BEEF_LIMITS) else {
                refused += 1;
                return;
            };
            parsed += 1;
            let mut seen: Vec<&[u8]> = Vec::new();
            assert!(crate::stream_sizing::each_raw_tx(bytes, &mut |raw| seen.push(raw)));
            let txs: Vec<&Transaction> = beef.txs.iter().filter_map(|t| t.tx()).collect();
            let raws: Vec<Vec<u8>> = txs.iter().map(|t| t.to_binary()).collect();
            assert_eq!(seen, raws, "{}", bsv_rs::primitives::to_hex(bytes));
            let expected: Vec<Vec<u8>> = txs
                .iter()
                .filter(|t| {
                    t.outputs[0]
                        .locking_script
                        .to_binary()
                        .starts_with(&UNLISTED_FORM_PREFIX)
                })
                .map(|t| t.to_binary())
                .collect();
            let scanned = scan(bytes);
            assert!(scanned.followed);
            assert_eq!(scanned.found, expected);
            with_form += usize::from(!expected.is_empty());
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
        println!("form_b: {parsed} bodies parsed ({with_form} with the form), {refused} refused");
        assert!(parsed >= 500 && refused >= 500 && with_form >= 500);
    }
}
