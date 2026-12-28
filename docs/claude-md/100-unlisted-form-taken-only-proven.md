
## A transaction of the unlisted form is taken only with its merkle path (2026-12-28)

**The rule.** A transaction whose FIRST output's script begins with `00 6a 04 63 66 74 78` (`unlisted_form::UNLISTED_FORM_PREFIX`) is taken only when it is proven by a merkle path whose root the engine's chain tracker accepts. It is the check the key library applies since its 0.12.0 (GHSA-hv77-8rpq-h6j9). `crates/overlay-engine/src/unlisted_form.rs` holds the one spelling: the predicate over a raw transaction, the scan over a body's frame (every entry, reachable or not, nothing hashed), and the question (`Engine::unlisted_form`), which stops at the first transaction it cannot clear and names it.

**The two sites.**
- `Engine::run_validation`: every submit, after the proof limb and before the first parse, in every mode and under both breach policies.
- `OverlayGASPStorage::validate_graph_anchor`, before the script walk: first every node of the form with its own proof, then the root's body with the sources merged from our own storage, asked only when a stored source holds one and the merged body is inside the proof limb (past it, the walk's hold answers).

**The answers** (`EngineError::SpvError` with fixed opening words, read by `is_unlisted_form_refusal` and `is_unlisted_form_not_now`, never by a caller's own match on the text).

| Case | Submit | Worker | Anchor |
|---|---|---|---|
| none, or each proven | goes on | | goes on |
| not proven (no path, a refused root, past the proof limb, no chain tracker) | refusal | 400, final | `ValidationFailed`: dropped, the cursor moves on |
| the tracker did not answer | "not now" | 503, retryable | `AnchorUnavailable`: held, asked again |
| not proven, from our own stored row | | | `AnchorUnavailable`, naming the transaction and the stored output |

At the Worker every door answers from one function, `routes::engine_error_answer`: the refusal is 400 with `code` `ERR_UNLISTED_FORM`, the "not now" 503 with the retryable body; the gated door adds what the request did to the message. The "not now" does not carry the code `walk-could-not-run`: `ef_deferred::settle_answer` reads that code as the final answer of a deferred job. `queue::replay_error_class` is `NotNow`; the submit reason is `walk_could_not_run`.

An engine with no chain tracker refuses even one that carries a path.

**The Worker asks at sites of its own.**
- THE GATED SUBMIT (`routes::submit_parts`): `form_first` asks the engine's question of the submitted body before the arm's one read of it (`ef::GatedRead::of`), and `completed_first` asks it of the completed body before that is read again, whatever the script policy, after the frame's limbs. So before the conversion to Extended Format, the deferral, the door's "not yet" and the broadcast. Refusal: 400 with `code` `ERR_UNLISTED_FORM` (reason `invalid_proof`; a deferred job settles on it). The chain tracker did not answer: 503 retryable, no code (reason `walk_could_not_run`; the job runs again). A courier's raw source comes without a path, so for each one of the form that the arm fetched (at most `MAX_COMPLETED_SOURCES`, 4, a request; not one whose path the body carries) it asks the proof ladder for the path (`form_source_paths`, every rung) and merges it in with the source, before the question: with a path our headers accept the request goes on. Only when none is to be had is it the final 400, which names the transaction as "a source this body does not carry"; the remedy is to present it with its merkle path. Where a provider of the ladder or the header service did not answer, it is the retryable 503. The completed body is read in memory alone: the deferred job, the queued replay and the engine's write hold the submitted body, and a job's run asks again.
- THE MINED CLAIM of a subject of the form (`routes::mined_claim_body`): admitted alone with the one path whose root was accepted, where any other mined claim has its subject's path stripped (`ef::strip_subject_bump`, unchanged). The engine asks that root again before it writes.
- `/beef-any`, unmined (`ChainProofFetcher::assemble_unmined_beef`): an ancestry holding one with no verified path is the route's 404. A SPENDER'S BYTES from a courier (`proof_fetcher::store_spender_raw`): stored only with a verified path; without one nothing is written and `spender_bytes` does not count it. The discovery pass still writes and counts its pointer. The confirmation pass's bytes step (`store_one_spenders_bytes`), where it holds no path for a confirmed spender of the form, asks the proof ladder for it (every rung) in that spender's one place of the pass and on the pass's own budget, and stores the bytes with it; with none to be had the row is asked for again on a later pass.
- THE REBROADCAST BACKSTOP (`proof_fetcher::rebroadcast_absent_admitted`): a stored row holding one it would post, or one whose entry carries no path, is not posted. It is counted failed and recorded as an attempt (`unlisted-form`), its txid in the log.

**The discovery crate asks at two sites**, each handed one raw transaction and no merkle path, so by the predicate alone (`is_unlisted_form`). `pot::p2pkh_input_signed` answers `false` for every input of a spending transaction of the form, before the interpreter is built. `potrefund::parse_potrefund_marker` answers `None` for a marker whose embedded refund is of the form: the topic manager does not admit it, the lookup service writes no row, the `potrefund` filing answers `not_a_marker` and the handfile batch `handfile_payload_not_a_marker`. A row already stored is read as before.

**A measure that does not ask.** The readiness census (`submit_census`) converts an ungated body in memory before the engine is asked, so it may count a body of the form as ready. It is a count only: nothing of that conversion is stored or sent, and the engine's own question answers the submit.

**The rows at rest** are read by the stored-rows reader (`040-stored-rows-reader.md`), over an export taken AFTER both Workers carry this rule: an earlier export says nothing of a row an earlier build writes after it. Export the D1, save the bucket's objects under `mutations/` and `ef-deferred/` beside it, and run `STORED_ROWS_INPUT=<export.sql> STORED_ROWS_R2_DIR=<dir> cargo test --manifest-path workers/Cargo.toml -p bsv-overlay-cloudflare --lib stored_rows::read_the_export -- --ignored --nocapture`. It prints one `FORM kind=<class> table=.. key=.. txid=.. position=..` line for each transaction of the form in a stored BEEF, a parked letter, a deferred job, a deferred graph's node, a filed raw transaction (a filed refund's evicted twin included) or a handfile batch's refund, by the engine's own scan and predicate, and counts each class in its `SUMMARY`. `form-unproven`: the row's bytes hold no merkle path for it; the run's `VERDICT` fails, and the operator's step is below. `form-with-path`: they hold one, and the line prints its height and computed root; an export has no headers, so the operator compares the root with the header service's at that height (equal: the row stays; not equal: it is treated as an unproven one). `form-unjudged`: an `owed_spender_bytes` row, which keeps no script, whose first output is neither a P2PKH nor a pot's lock; the operator reads that transaction's first output from an explorer. Neither of the last two fails the run by itself; when any remain the last line is `VERDICT clean, <n> paths and <m> spender rows to check by hand`. A deferred job that has settled and whose bytes the Worker has deleted is a `SETTLED` line, counted (`settled_jobs=`) and no failure. A table or a column the reader reads and the input does not hold is an `ABSENT table=<name>` line, counted (`absent=`) and no failure: a clean verdict over an input with absent tables covers only what was read (an `_evicted` twin is made at its table's first eviction, so a database may have none). Pins: `stored_rows::self_test::form_r_a` to `form_r_h`.

**What the operator does with a `form-unproven` line.** First ask whether its `txid` is mined; then by its `table=` and, for `transactions`, its `position=`:
- `transactions`, `position=subject`: a mined one is not evicted, the proof completion writes its path. One not mined: evict each of the row's outpoints (`/admin/evictOutpoint`). That deletes the output row and then the transaction row for good, with no twin and no undo, and a plain re-submit of the same transaction is deduplicated, so it does not bring the row back.
- `transactions`, `position=ancestor` or `stray`: do not evict; the row's own transaction may be honest. What needs replacing is the row's stored body, and that is a repair by hand: the proof completion adds a path to a `transactions` body and takes no transaction out of it. Once the row's own transaction is mined, the body to write is that transaction with its own path and nothing under it. `position=unread`: the door refuses the body; find the entry's place by hand first.
- `pot_beefs`: no route takes out one row. While the row is not latched (`proof_verified` 0) and holds no path of its own, the proof completion replaces the body, once the row's own transaction is mined, with that transaction and its path alone. Any other row is a repair by hand.
- `transactions_evicted`: no step while the row is there, and no route takes out one row. A readmission moves it back into `transactions` as it is: run the check again after one.
- `hopsweep_records`, `potrefund_records`, `potrefund_records_evicted`, `handfile_batches`: a filed row is left; these are never deleted. Its key is given to the app layer's holder, who adds the read filters at the two routes that serve it. A raw column carries no path, so a mined transaction of the form there still fails the run: the operator checks it by its txid, and a mined one needs nothing.
- `mutation_dead_letters`: discard the letter by its key (`/internal/discard-dead-letters`). `ef_deferred_jobs`, `gasp_deferred_graphs`: let it settle or be swept, and run the check again.

**The pins.**
- `unlisted_form::tests::form_a_*`, `form_b_*`, `form_c_*`: the predicate, the scan against the parse, the stop at the first.
- `crates/overlay-engine/tests/unlisted_form.rs`: `form_e1_a` to `form_e1_e`, the submit.
- `crates/overlay-integration-tests/tests/gasp_topic_manager.rs`: `form_e1_f`, a carried predecessor; `form_e2_a` to `form_e2_e`, the anchor; `form_e2_f`, our own stored row; `form_e2_g`, the limb first.
- `crates/overlay-cloudflare/src/routes.rs`: `form_w_the_not_now_is_retried_and_the_refusal_is_final`, which runs `engine_error_answer`.
- `crates/overlay-cloudflare/src/unlisted_form_tests.rs`: `form_w1_a` to `form_w1_l`, the gated submit, its completed body with the paths the ladder finds, and the mined claim.
- `crates/overlay-cloudflare/src/proof_fetcher.rs`: `form_w1_the_ladder_*`, no path told from no answer; `form_w2_*`, `/beef-any`; `form_w3_*`, a spender's bytes; `form_w4_*`, the rebroadcast backstop.
- `crates/overlay-discovery`: `form_e3_*` (`pot/covenant.rs`) and `form_e4_*` (`potrefund/mod.rs`); `crates/low-app-layer`: `form_e4_*`, the filing (`record_post.rs`) and the batch (`handfile.rs`).

```bash
cargo test -p bsv-overlay-engine --features memory-storage form_
cargo test -p overlay-integration-tests --test gasp_topic_manager form_
cargo test -p bsv-overlay-discovery --lib form_
cargo test --manifest-path workers/Cargo.toml -p bsv-overlay-cloudflare --lib form_w
cargo test --manifest-path workers/Cargo.toml -p low-app-layer --lib form_e4
```
