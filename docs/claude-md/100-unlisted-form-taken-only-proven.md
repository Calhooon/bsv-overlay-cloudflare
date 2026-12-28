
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

At the Worker the "not now" is `engine_error_status` 503 with the retryable body (`engine_error_answer`). It does not carry the code `walk-could-not-run`: `ef_deferred::settle_answer` reads that code as the final answer of a deferred job. `queue::replay_error_class` is `NotNow`; the submit reason is `walk_could_not_run`.

An engine with no chain tracker refuses even one that carries a path.

**The pins.**
- `unlisted_form::tests::form_a_*`, `form_b_*`, `form_c_*`: the predicate, the scan against the parse, the stop at the first.
- `crates/overlay-engine/tests/unlisted_form.rs`: `form_e1_a` to `form_e1_e`, the submit.
- `crates/overlay-integration-tests/tests/gasp_topic_manager.rs`: `form_e1_f`, a carried predecessor; `form_e2_a` to `form_e2_e`, the anchor; `form_e2_f`, our own stored row; `form_e2_g`, the limb first.
- `crates/overlay-cloudflare/src/routes.rs`: `form_w_the_not_now_is_retried_and_the_refusal_is_final`.

```bash
cargo test -p bsv-overlay-engine --features memory-storage form_
cargo test -p overlay-integration-tests --test gasp_topic_manager form_
cargo test --manifest-path workers/Cargo.toml -p bsv-overlay-cloudflare --lib form_w_
```
