# Changelog

## Unreleased

- The dependency policy check runs: `scripts/check-deny.sh` runs `cargo deny check` (cargo-deny 0.20.2) in the required `lint` job and in `make ci` (`make deny`), strict over the root workspace, and over the Workers' workspace as a ratchet that fails on any error beyond the three rows it lists (RUSTSEC-2026-0387 and the bans of `k256` 0.13.4 and `sha2` 0.10.9, all through `bsv-low-core` and `bsv-low-wire` 0.1.0); the strict check of the Workers' workspace is the job `deny-workers` (`make deny-workers`), not required and failing on those rows. `deny.toml` is now the stack template's bytes: two advisory ignores (RUSTSEC-2026-0459, RUSTSEC-2026-0543), five more `sha2` wrappers and one allowed git source.

## [0.5.4] - 2026-12-29

For a consumer and an operator: a patch, the entries below. Four answers change. (1) The network-gated `/submit` answers a body whose script walk is past a static limb of the door's budget with a retryable 503 `walk-could-not-run`, its limb named, and forwards nothing; it forwarded such a body before. (2) An unproven transaction whose first output's script begins with the seven bytes `00 6a 04 63 66 74 78` is refused at every door (400 `ERR_UNLISTED_FORM` at the Worker), and is "not now" where its proof could not be judged (GHSA-hv77-8rpq-h6j9). (3) When a submit's walk could not run and the chain tracker cannot read a header its roots need, the submit is "not now" where it was a 400. (4) At the network-gated `/submit` a second broadcaster's free text is a receipt and never an accept: it no longer writes the seen row, and where the first broadcaster refused, on a mined claim, or beside the other host's typed refusal the answer is a retryable 502 (reason `corroborating_broadcaster_answered_in_free_text`, counter `submit_not_accepted_on_receipt_total`). Four counters are new, each served from 0: `submit_script_walk_over_item_total`, `submit_engine_walk_over_item_total`, `submit_unlisted_form_refused_total`, `submit_unlisted_form_not_now_total`, beside that one. For a consumer of `bsv-overlay-engine`: `DoorBudget` gains a field and `DoorLimb` and `WalkLimb` a variant each, all `#[non_exhaustive]`; `bsv-overlay-engine` gains 33 public items and `bsv-overlay-cloudflare` gains 16, and none is removed or changed in any of the five packages (`cargo semver-checks` 0.51.0 as a patch against 0.5.3: no finding). No migration, no new scheduled job, no new binding. Every crate still requires bsv-rs `"0.8.17"` by caret. The Workers' workspace fails the dependency policy with three named rows, as in 0.5.3. Before the tag this release's code was built and gated by two consumers' own Workers (the LOW overlay and app layer, and a shared overlay Worker); a third consumer of the engine pins an earlier engine line by git revision and was not built against it.

- For a consumer and an operator: the engine refuses an unproven transaction whose first output's script begins with the seven bytes `00 6a 04 63 66 74 78`. It is the check the key library applies since its 0.12.0 (GHSA-hv77-8rpq-h6j9). `Engine::submit` asks it of every raw transaction of a body, reachable from the subject or not, in every submit mode, under both breach policies and with the script switch on or off; the GASP anchor check asks it of every node of a peer's graph. One with a merkle path whose root the engine's chain tracker accepts passes. Two answers, both an `EngineError::SpvError`: a refusal ("Unlisted form refused:", naming the transaction), final for those bytes, 400 at the Worker; and "not now" ("Unlisted form not now:") when the chain tracker did not answer, nothing judged, at the Worker 503 with `retryable: true` and `Retry-After` on `/submit` and `/admin/readmit`: a deferred job is queued again, a queue message is retried and its dead letter is `not_now`, and the answer is counted under `submit_answer_reason_walk_could_not_run_total`; each of the two answers also has a counter of its own, `submit_unlisted_form_refused_total` and `submit_unlisted_form_not_now_total`. In a sync a refused graph is dropped, counted, and the cursor moves on; where the tracker did not answer, or where the transaction came from the engine's OWN stored BEEF of a coin the graph spends, the graph is held and asked for again; the engine's error names the transaction and the stored output (this repository's Worker prints no engine log line: there such a graph is a deferred graph with the reason `anchor_unavailable`). FOR A LIBRARY CONSUMER: an engine with NO chain tracker refuses a body that holds one even when it carries a merkle path, since it has nothing to check the path with; its words say so. A body that holds none costs one more linear read of its frame, and the tracker is not asked. New public items: the module `unlisted_form` (`UNLISTED_FORM_PREFIX`, `UNLISTED_FORM_REFUSED_WORDS`, `UNLISTED_FORM_NOT_NOW_WORDS`, `is_unlisted_form`, `is_unlisted_form_refusal`, `is_unlisted_form_not_now`, `scan`, `FormScan`, `FormAnswer`), `Engine::unlisted_form` and `stream_sizing::each_raw_tx`. No migration, no new binding. The gated submit asks it before it converts, defers or broadcasts anything of a body; the refusal is 400 with `code` `ERR_UNLISTED_FORM` there, in the operator submit modes and on `/admin/readmit`; for a missing source it fetched itself, the gated submit first looks for that source's merkle path, and refuses only when none is to be had. In `overlay_discovery`, `pot::p2pkh_input_signed` answers `false` for an input of a transaction of the form, and `potrefund::parse_potrefund_marker` answers `None` for a marker that embeds one.
- For an operator and a consumer: the network-gated `/submit` answers a body its script walk is too large for instead of forwarding it. A body whose walk is past ANY limb of the script door's budget (`DoorBudget`) is answered 503 `walk-could-not-run`, "not yet", its limb named (`over_work`, `over_memory`, `over_item`), with `Retry-After`: nothing broadcast, admitted or queued by that request; present the transaction again proven, after its block. The limbs count what the door walks: a transaction that a merkle path carried in the body names is not walked at this door ("scripts only": proofs are taken as they stand, the reference's rule, as before this change). Until now a body past the work or the memory limb went on to the broadcaster unwalked. A walk that is inconclusive for a structural fault goes on as before. The budget has a new limb for the opcodes whose cost follows the bytes of a stack item, the depth of the stack or the bytes of the script (`DoorBudget::max_item_work`, set by `with_max_item_work`; `DoorLimb::Item`, `WalkLimb::OverItem`). A body whose Extended Format work would be deferred is asked first (`Engine::door_estimate`, the door's static reads with no script run; it answers the new `DoorEstimate`, the `WalkStats` a walk would be charged as `stats` and the item limb's figure as `item_work`; `Engine::verify_scripts_only_with_estimate` answers the same of a body it walks, in the one pass; `WalkStats` and `Engine::verify_scripts_only` are unchanged), so a body answered there is not put at rest or queued, and one whose script the interpreter is found to refuse is answered the same 400 `script-refused` there as in a request; and a deferred run answered `walk-could-not-run` settles in that run with the answer, its bytes released. Every static limb is judged at one place, before any script runs and before every other fault: a false proof claim on an entry, a missing source or an earlier input's own answer no longer stands before one, and `subject_judged` is `false` for each. The walk and the engine's roots check read the body's merkle paths once, whatever the number of entries that name them. The gated arm reads a body once before its walk (`ef::GatedRead`; it was parsed whole three times; a fetched source is merged with its merkle path by the new `ef::merge_raw_sources_with_paths`, and `ef::merge_raw_sources` merges none, as before), and `beef_limits::parse_beef` takes each merkle path from the stream's one walk of it, where bsv-rs's reader walked it twice more; no answer moves. The memory limb over the body's frame is asked at the route's entry, before any parse (`DoorBudget::frame_memory_stop`). Every other door follows its existing policy for a walk that could not run. New counters `submit_script_walk_over_item_total` and `submit_engine_walk_over_item_total`.
- For an operator and a consumer, A CHANGE OF ANSWER: at the network-gated `/submit` a second broadcaster's free text (a non-2xx body's message, an `extraInfo` beside a typed refusal) is a receipt and never an accept. It was read as an accept, and that reading could write the `network_seen` row. The row is now written at the same five sites only on a typed status word at "seen on network" or above, from an answer whose own txid is the subject's or empty, or on a proof checked against the chain tracker's headers; a 2xx JSON body that is not an object is a fault. A receipt beside a first broadcaster that took the bytes admits pending. After that broadcaster's refusal, on a mined claim, or beside the other host's typed refusal, the answer is a retryable 502 with a reason class of its own, `corroborating_broadcaster_answered_in_free_text` (the 37th; its row `submit_answer_reason_corroborating_broadcaster_answered_in_free_text_total`), a log line naming the arm, and the counter `submit_not_accepted_on_receipt_total`, bumped for every request, 202 deferral or deferred run that met a receipt and ended short of accepted (it can count one submission more than once and never less). Both rows are served from 0 on `/health/invariants`. No answer becomes a new final refusal, and the reader of "already known" is unchanged.
- For a consumer: a breach of a static limb asks the chain tracker for exactly the roots a walk in order would up to its stop: the proven transactions and the proven sources it reaches before the first input past the work or the memory limb, or the first whose coin's era the door does not judge (that input's own source included), and all of them when only the item limb is passed; no more than a walk without the limb asked, and no fewer. One exception: a body past a static limb that such a walk would have refused before it asked any root (a missing source, a false proof claim, the value rule, a script the interpreter refuses), or stopped at the interpreter's own memory limit, is answered by the limb, and its breach's roots are asked all the same, so that no submit goes on over proofs nobody checked. A root the tracker answers false is still the `SpvError` refusal (400) it is.
- For an operator and a consumer: a body past more than one static limb is named by the FIRST one passed in the walk's order, at the gated door, in a submit and at the GASP anchor alike, so `submit_script_walk_over_*_total` and `submit_engine_walk_over_*_total` each count the bodies whose first breach is that limb; a body past the work or the memory limb at one input and the item limb at a later one is named by the earlier limb. The answer is the same "not yet" whichever is named. The gated door, which asks no root, stops reading at that first breach.
- For a consumer, A CHANGE OF ANSWER: when a submit's walk could not run (past a limb, or stopped at a coin's era) and the tracker CANNOT read a header the walk's roots need, the submit is "not now" (`EngineError::WalkCouldNotRun`, 503 `walk-could-not-run`) under either policy. Until now that was `SpvError`, a 400, as if the proof were bad. At the GASP anchor such a fault is held (`AnchorUnavailable`), unchanged. The roots check of a walk that ran to its end is unchanged: there a header that cannot be read is still an `SpvError`. Nothing of a stored body's answer moves.
- `overlay_discovery::pot::p2pkh_input_signed` runs the script interpreter under the engine's interpreter memory limit (`DoorBudget::DEFAULT.memory_limit`, 128 KiB), as the submit door does. Its answers are unchanged.
- `overlay_discovery` states two rules in its own code that it left to the key library; no answer changes. `pot::p2pkh_input_signed` answers `false` for an unlocking script that is not push-only, at every transaction version, before the interpreter is built; and a signer's identity key text (`result::validity::anyone_sig_verifies`) is read as hex digits of either case holding a compressed (`02`, `03`) or uncompressed (`04`) point on the curve, and as nothing else.
## [0.5.3] - 2026-12-26

For a consumer and an operator: a patch, the entries below. For an operator of the LOW overlay and app layer: one database migration is appended (508, the trigger `owed_dirty_pot_records_update_bound_seats` on `pot_records`), and the owed judge's version moves (`owed1289-2026-12-25`), so every stored owed row and every owed actor is judged again once after the deploy. An applied migration is not removed by deploying an older version; the line that removes it is `DROP TRIGGER IF EXISTS owed_dirty_pot_records_update_bound_seats`.

- For an operator: the owed judge's marker rule names a seat's home from the pot's own lock. For a seat bound to a pot only by its verified hop marker, the rule looked for an output of the pot's spend paying hash160 of the marker's settle key. LOW's covenant pays the pot's COMMITTED pay home on every exit (a win, a tie, a refund), never that hash, so the rule's payout row never appeared on a real pot, and the filed-refund reading two entries below gave no claim on real bytes; its pins could not see it, because their fixtures seeded the pay homes as the settle keys' hashes. The home is now the committed pay hash of the seat whose committed key is the marker's (`payPkhA` for `pubA`, `payPkhB` for `pubB`); a key committed on both seats or on neither, or a lock whose parameters are not decoded, claims nothing and the seat keeps the row it had. The pins are re-seeded with homes apart from the settle keys' hashes and four real mainnet spends (a win, a tie, two refunds) are a fixture. `JUDGE_VERSION` is `owed1289-2026-12-25`: every stored owed row and every owed actor is judged again once after the deploy. Expect a Collect row for such a seat's OLD payouts once the index holds their bytes; a wallet that already holds the output answers so and the row retires. (bsv-low #1289.)
- For an operator: a seat bound to a pot only by its verified hop marker (no filing, and the index does not hold its hop) is told when the pot's row is written. The step that stores a confirmed pot spend's bytes (the entry below) wrote the pot's row so its seats would be judged again, and that write named the pot's filed parties and the markers of hops the index holds, not this seat; so its owed row kept saying the index did not hold the spend's bytes after they arrived, and where the spend paid its home the Collect was not offered until the daily repair (or, on a deployment whose owed list is served by the per-identity actors, the sampled reconcile). The same was true of the pot's spend being recorded, confirmed or set back to unconfirmed, in 0.5.2 too. One appended migration (508): a trigger on `pot_records` that marks that seat, in the class the pot's other seats get. No statement of any release is edited, no table changes, and the app layer needs no deploy order beyond the usual (the overlay first). A `pot_records` spend update compiles 9,728 bytes more (270,800), stated because the test bound on it moved from 256 KiB to 272 KiB; the admission of a JOIN is unchanged. (bsv-low #1282)
- For an operator: a mined refund is offered for collection, and its Collect completes, when the index holds its bytes only as a seat's filed backup. The owed judge reads a filed, verified refund backup of the pot whose raw hashes to the pot's recorded spender as that spender's bytes (it read the index's stored BEEF alone, so the row waited, with no press, until the refund was submitted), the oldest backups first, at most 256 a read; `GET /credit-beef/<txid>` serves the same backup as its subject when it stores no body of a pot's recorded spender (it answered 404), so the list's press needs no courier. A pot row still waiting for the index's bytes is not dated for the belt (no look of the belt's can turn it). The discovery pass stores the raw it binds a pot's spender with, and the confirmation pass fetches, hash-checks and stores a confirmed pot spender's missing raw, at most 4 a pass, the rows confirmed earlier included, then writes the pot's own row so its seats re-judge. No migration, no new binding, no served field changed. `JUDGE_VERSION` moves: every owed actor re-judges once under the bootstrap pace, and D1's fleet re-judge runs once where the D1 judge is on. `proof_fetcher`'s `MissingSpendSummary` and `SpendConfirmSummary` gain a public field each (`spender_bytes`); `low-app-layer` gains `credit_beef::answer`.
- Both locks hold `ecdsa` 0.17.1, because 0.17.0 was withdrawn (yanked) from the registry on 2026-12-09. It reaches both locks through `k256` 0.14.0 and `p256` 0.14.0; the workers' lock also keeps `ecdsa` 0.16.9 through `k256` 0.13.4, unchanged. 0.17.1's security fix is in the prehash conversion of a curve that neither lock holds, so this repository's code never reaches it. No requirement line in any manifest changed, and that move touched no other package in either lock.
- Both locks hold the versions their advisories name as patched, as far as the manifests allow. No requirement line in any manifest changed.
  - In both locks: `serde_json` 1.0.149 to 1.0.157 (RUSTSEC-2026-0649, RUSTSEC-2026-0650, RUSTSEC-2026-0659), `tokio` 1.52.1 to 1.54.1 (RUSTSEC-2026-0386), `url` 2.5.8 to 2.5.9 (RUSTSEC-2026-0592; it takes `form_urlencoded` 1.2.2 to 1.2.3 with it), and `pin-project-lite` 0.2.17 to 0.2.19 (0.2.17 was yanked).
  - In the root lock alone: `openssl` 0.10.78 to 0.10.82 (RUSTSEC-2026-0474, RUSTSEC-2026-0476, RUSTSEC-2026-0477; it takes `openssl-sys` 0.9.114 to 0.9.118 with it), `rustix` 1.1.4 to 1.1.6 (RUSTSEC-2026-0486), and `rustls-webpki` 0.103.15 to 0.103.17 (RUSTSEC-2026-0382).
  - Left open, in the workers' lock alone, because no version the manifests admit is patched: `chrono` 0.4.44 (RUSTSEC-2026-0543, unmaintained: no patched version exists; it comes through `worker`), `crypto-bigint` 0.5.5 (RUSTSEC-2026-0387, patched from 0.7.6; it comes through `k256` 0.13.4, which `bsv-low-core` and `bsv-low-wire` 0.1.0 require), and `libsqlite3-sys` 0.30.1 (RUSTSEC-2026-0459, patched from 0.39.0; a development dependency through `rusqlite` 0.32, whose first release on 0.39 is 0.41.0).
- `Engine::submit`'s answer names the inputs whose coins were removed (#341): a topic's `coins_removed` held the first n input indices of its previous coins, n the number not retained, so where a topic manager retained some of its previous coins but not all the answer named the wrong inputs (previous coins at inputs 0 and 1 with input 0 retained answered `[0]` where input 1 was removed; at 1, 3 and 4 with 3 retained, `[1, 3]` where 1 and 4 were). Every version through 0.5.2 answered so. Only a consumer whose topic manager retains some but not all of its previous coins and who reads `coins_removed` could see it; every topic manager in this repository retains nothing, so its answer was the whole list and right. The store was never affected: the coins deleted and the coins kept were always the right ones. Pin `--test submit_spend_chain coins_removed_names_the_removed_inputs`.

## [0.5.2] - 2026-12-05

For a consumer and an operator: a patch. No public item is removed or changed; `bsv-overlay-engine` gains three (`beef_limits::ClaimAsWritten`, `beef_limits::CLAIM_NOT_PLACED`, `beef_limits::fold_held_claimed`). Every crate requires bsv-rs `"0.8.17"` by caret (0.5.1 required `"0.8.12"`): this code needs 0.8.16 for `BeefTx::bump_index_as_written`, and the floor is 0.8.17 for its 32-bit fix; both locks hold bsv-rs 0.8.17 (0.5.1's held 0.8.15), a security patch on its stable 0.8 line; every reader of a proof claim reads it as the bytes carry it, as the entries below describe; no migration, no new scheduled job, no new binding.

- For a consumer: both locks hold bsv-rs 0.8.17, a security patch on its stable 0.8 line, and every crate requires bsv-rs `"0.8.17"` by caret (the entry below had moved it to `"0.8.16"`, which this code needs for `BeefTx::bump_index_as_written`; the floor is 0.8.17 for its 32-bit fix). bsv-rs's notes for 0.8.17 (advisory GHSA-r8hf-7x9j-pw25) say it is a patch for 32-bit targets, `wasm32` among them, and that a 64-bit build is unaffected: on a 32-bit target `OP_CHECKMULTISIG`'s signature count in the default evaluation mode, and the streaming BEEF reader's proof index, could answer otherwise than on a 64-bit target (by the library's tags the signature count's narrowing is present in 0.8.15 and 0.8.16; the proof index's arrived in 0.8.16 and is absent from 0.8.15). This repository's code calls both, among them the engine's script walk and the discovery crate's covenant check (each evaluates in the default mode) and the engine's script door, its BEEF parse, the Worker's submit census and the app layer's reader of a stored BEEF's marks (the streaming reader), and its Workers are built for `wasm32`. No public item of bsv-rs or of this repository changes. A `wasm32` consumer whose lock holds an earlier 0.8 patch runs `cargo update -p bsv-rs`. bsv-rs's page for 0.8.17 lists advisories published against its 0.8 line that are patched on its 0.9 line alone: this lock update does not close them, and this repository's move to bsv-rs 0.9 is the work that does.
- For a consumer: every crate requires bsv-rs `"0.8.16"` by caret (it required `"0.8.12"`); a dependent whose lock holds an earlier 0.8 runs `cargo update -p bsv-rs`. Both locks hold 0.8.16. The floor moved because this code calls `BeefTx::bump_index_as_written`, which 0.8.16 adds. What the lock moves that this code calls, by bsv-rs's own changelog for 0.8.16, and what this code does with it:
  - bsv-rs's public proof words answer through the 64-byte rule (for an entry of exactly 64 bytes `BeefTx::bump_index`, `has_proof`, `Beef::find_bump` and the stream decoder's `Element::Tx { bump_index }` answer as for an entry with no proof, whatever it names). This code judges a proof claim before the length rule, so every reader of a claim reads it as the bytes carry it: `bump_index_as_written` on a parsed `Beef`, and on the stream the new `beef_limits::ClaimAsWritten` (with `CLAIM_NOT_PLACED`) and `beef_limits::fold_held_claimed`. The walk, the reorg sweep's and the operator's lever's un-prove of a latched row, the stored-rows reader, the BUMP gc after a proof is stitched into a stored row, and the app layer's strip of a refuted BUMP read and rewrite the claim as written; a false proof claim on a 64-byte entry is refused, un-proved and named as before, and no rewrite writes a claim its bytes did not carry.
  - bsv-rs's whole-bundle and streaming verifiers refuse a 64-byte entry's false claim. The structural escape hatch (`with_script_verification(false)`) therefore refuses such a body at its structure read, in that read's words (`BEEF structure refused: invalid BEEF at byte <n>: TxidNotInBump { .. }` or `BumpIndexNamesNoBump { .. }`), still an `SpvError`; its own two false-claim checks are removed. Every other door's verdict and error class is unchanged.
  - bsv-rs's link attaches no merkle path to a 64-byte entry and links its inputs as an unproven entry's. `beef_limits::link_heap_estimate` charges such an entry's ancestry the same way, so the engine's link bound holds over a body whose 64-byte entry sits above an ancestry (pin `lock0816_l_a_64_byte_entry_over_an_ancestry_is_charged_as_the_link_walks_it`).

## [0.5.1] - 2026-11-29

For a consumer and an operator: a patch. No public item is removed; one is deprecated (`WorkerBroadcaster`); a deployment's default-mode submit writes and answers without first posting to another overlay host; no migration, no new scheduled job, no new binding. Every crate still requires bsv-rs `"0.8.12"` by caret, and both locks stay where 0.5.0's are.

- The Worker's engine is handed no peer poster. Handed one, `Engine::submit` in the default mode (`current-tx`, no `x-submit-mode` header) posts the transaction to every other host the local `ls_ship` lists for a topic that admitted an output, one after another and awaited, before it writes the admission; the Worker's poster, `WorkerBroadcaster`, set no time bound of its own, so the write and the answer waited on each of those hosts. Now the Worker's default submit writes and answers without posting to another overlay host (the Arcade broadcast in the same step is unchanged), the order of the reference (`bsv-blockchain/ts-stack` `57c5f13055b555b83c1ef368fff3650abd21b6ef`, `packages/overlays/overlay/src/Engine.ts`: storage is mutated, then "A STEAK is only ready after the corresponding local state is durable", then the submission is propagated). What no longer happens: the engine's posts to the hosts of the deployment's own `ls_ship` are gone on every path that made them: a default-mode `/submit`, the peer crawler's submits and the advertisement sync (a queue replay runs as `historical-tx` and never made them). The Worker's propagation is the fan-out after the response (on `/submit`, when the request admitted something and `MAINNET_FANOUT` is not set off) and the advertiser's own fan-out; both post, over plain `https`, to the hosts the mainnet trackers' `ls_ship` lists and SHIP admission admits. Therefore a host known only from the deployment's own index (a private or test network, a peer known only from sync or a crawl, an advert that is not plain `https`) is no longer posted to; a deployment with `MAINNET_FANOUT` set off posts an admitted submission to no other overlay host; and a default submit the door answers with an error after the engine's call (502: the write not durable and its replay not queued; the eviction guard's 422 and 502 after the write) posts to none, where before it had already posted. Posts to the local index's hosts after the answer are not in this release. `WorkerBroadcaster` is deprecated, unchanged, and goes at the next breaking release; the engine's `Broadcaster` trait and `EngineBuilder::with_broadcaster` are unchanged for a library consumer, whose engine keeps the order above. Pins: the Worker's `--lib patch051_the_workers_engine_is_handed_no_peer_poster` (over both Worker crates' sources: no `.with_broadcaster(` call, no `Engine::with_chain_tracker(`, one `Engine::with_all(` and its poster argument `None`, the app layer builds no engine, the route's fan-out scheduled under `wait_until` after the engine's submit) and the engine's `--lib patch051_the_write_waits_on_an_inline_peer_post_and_not_without_one` (a poster that never answers is reached and holds the default submit before any write; no poster, the submit returns with the admission written).
- Corrected, in the 0.5.0 section below: `POST /internal/reorg` was described as a step to run once after the upgrade over the stored height window. The call is the reorg heal: besides re-verifying each proven `transactions` row by its own stored bump, it re-judges the window's confirmed spends and sets back to unconfirmed each one whose spender the host holds no stored proof for, until the proof completion pass confirms it again. It is optional; keep its window narrow.

## [0.5.0] - 2026-11-29

For a consumer: this release changes the shape of the walk budget and its limbs, and marks them `#[non_exhaustive]` so that a later limb or budget field is additive. Every crate still requires bsv-rs `"0.8.12"` by caret. Three verification rules change a verdict (the coinbase's 100 blocks, the 64-byte transaction, the false proof claim: each refuses or leaves unproven a body the engine admitted or marked proven before), and an operator who wants stored rows re-checked can call `POST /internal/reorg` over a height window, knowing what else that call does (the entry "A stored transaction is marked proven only by the proof verified for it" below; corrected 2026-11-29).

Breaking (each found by `cargo semver-checks` against the published 0.4.0, and the edit a consumer makes):
- `bsv-overlay-engine`: `engine::DoorBudget` is `#[non_exhaustive]` and has a new field, `max_proof_nodes`. A struct literal outside the crate, with or without `..DoorBudget::DEFAULT`, no longer compiles: build the budget as `DoorBudget::DEFAULT` and its new `const` setters, one per field, `with_memory_limit`, `with_max_work_bytes`, `with_sig_check_floor`, `with_max_memory_bytes` and `with_max_proof_nodes` (for example `DoorBudget::DEFAULT.with_max_memory_bytes(1024)`). A struct pattern on `DoorBudget` outside the crate adds `..`. Reading a field is unchanged.
- `bsv-overlay-engine`: `engine::DoorLimb` (new variant `Proof`) and `engine::WalkLimb` (new variant `OverProof`) are `#[non_exhaustive]`. A `match` on either outside the crate adds a wildcard arm; treat a limb you do not know as "the walk could not run" (never an admission), and name it by `WalkLimb::as_str` or its `Debug` form.
- `bsv-overlay-cloudflare`: `queue::BlobFault` (new variant `OverProof`) and `queue::ReadStep` (new variant `OverProof { fault }`) are `#[non_exhaustive]`: a `match` outside the crate adds a wildcard arm (a fault or step you do not know is never bytes to replay). `queue::read_beef(env, r)` is `queue::read_beef(env, r, limbed)`: pass `true` to read the object under the Worker's proof limb, `false` to read it as 0.4.0 did.
- `bsv-overlay-cloudflare`: four public structs gain a public field, so a struct literal or an exhaustive struct pattern of one outside the crate no longer compiles: `proof_fetcher::SpendConfirmSummary` (`ambiguous_refused`), `proof_fetcher::PushedPotSummary` (`spender_ambiguous`), `reorg_sweep::ProofLegSummary` (`ambiguous_unproved`) and `tip_pass::ReorgTrigger` (`transactions_after`). The first three derive `Default`: end a literal with `..Default::default()`. A literal of `ReorgTrigger` names the new field (`None` starts the window's transactions leg at its first row). A pattern adds `..`. Found by `cargo semver-checks` against the line before these rules; it finds no break in `bsv-overlay-engine` or `bsv-overlay-discovery` from them.
- No break in `bsv-overlay-discovery`, `bsv-low-proof-replay` or `bsv-worker-build-info` by `cargo semver-checks`; the topic and service name rule below is a behaviour change, and so are the three verification rules below (the coinbase's 100 blocks, the 64-byte transaction, the false proof claim): each refuses or leaves unproven a body the engine admitted or marked proven before, and a test fixture whose one-leaf proof sits at offset 0 under a mock tip fewer than 100 blocks above it now fails for the maturity.

- A transaction of exactly 64 bytes is not trusted by the engine's walk, nor served or latched as proven at the sites CLAUDE.md lists (CVE-2017-12842; the rule of the advisory GHSA-jjhc-7hvh-c3hm, bsv-rs 0.8.15, applied here because the engine's walk is its own). Such a transaction has the size of an inner node of a block's merkle tree, so its path is not used and it is judged as an unproven transaction: `Engine::submit` and its siblings, the GASP anchor check, the structural escape hatch and the gated door's walk require its input's source and verify its spend; with the source absent a submit answers the existing `EngineError::SpvError` naming the transaction and the 64 bytes, the gated door its existing "inconclusive", and the GASP anchor refuses the graph. A proof completed for a stored transaction of that length attaches and latches nothing, and `beef_limits::has_proof`, `own_proof`, `own_bump` and `subject_from_beef` hand back no path for one. Not a refusal of the length: a holder of such a transaction supplies its input's source. `historical-tx-no-spv` checks no proof and is unchanged. The engine's GASP server (`provide_foreign_gasp_node`) serves such a transaction as an unproven node, without its path; the peer-sync walk drops the path a peer serves with one and requests its inputs, so an honest graph over a 64-byte proven ancestor converges; the structural hatch requires its inputs to name earlier transactions of the BEEF. An entry that names a BUMP which does not carry its txid is the bad-proof refusal, whatever its length. The Worker's reorg sweep and `POST /internal/reorg` un-prove a stored row latched proven from a 64-byte entry before this rule (the lever's answer gains `transactions.ambiguousUnproved`); the app layer's `/tx-any` Arcade leg and its tracker word ingest never serve or store such a held transaction as mined on a path. The spend latches read the spender's stored bytes where they are held: a verified push (`/arc-ingest`'s pot fan-out) and the spend chase confirm and re-anchor nothing for a spender whose stored entry is exactly 64 bytes, and the chase's displacement refuses a 64-byte binding raw (counted `arc_ingest_ambiguous_spender_total`, served from 0, and `ambiguous_refused`; `/admin/complete-proofs` answers the added key `spends_ambiguous_refused`); where only a txid and a path are read (no stored bytes of the spender, the pending watch) the confirmation records that a txid is in a block, as CLAUDE.md states with its bound. The proof latch reads a named BUMP only when it carries the txid: `beef_limits::has_proof`, `own_proof` and `own_bump` answer no proof for an entry whose named BUMP does not carry its txid at level 0, whatever its length, and the reorg sweep and `POST /internal/reorg` un-prove a row latched from such an entry (counted with the refuted bumps, the answer's `unproved`). `/tx-any`'s external leg serves no 64-byte raw a courier hands it as `confirmed`, on a courier's mined claim or on Arcade's MINED word. The app layer does not compact, and does not serve stripped, a stored body whose 64-byte entry names a BUMP that does not carry it. The stored-rows reader names a stored body holding a false proof claim (`kind=false_claim`) and a latched row of exactly 64 bytes (`kind=len64_latched`), and its verdict fails on either: run it on an export before a deploy (a stored body holding such a claim answers the bad-proof refusal when it is replayed through a walking door). New public items in `bsv-overlay-engine::beef_limits`: `is_ambiguous_merkle_leaf`, `AMBIGUOUS_MERKLE_LEAF_LEN`, `hex_is_ambiguous_merkle_leaf`, `entry_is_ambiguous_merkle_leaf`, `tx_is_ambiguous_merkle_leaf`, `own_entry_names_ambiguous_proof`, `held_entry_is_ambiguous_merkle_leaf`, `own_entry_names_proof_it_lacks`, `holds_ambiguous_false_claim`, `false_proof_claim_of`. No verdict moves for a transaction of any other length but the false proof claim's. No existing public signature changes; the Worker's public structs that gain a field are in the Breaking list above. See CLAUDE.md "Submit verification", "A transaction of exactly 64 bytes is never trusted by a merkle path".
- A stored transaction is marked proven only by the proof verified for it: when a proof for a transaction completes, the rows of the transactions that consume its outputs gain its path in their stored BEEF and keep their own proof flag and height (the D1 storage writes their bytes alone), where the write-back latched their flag from whatever own bump their BEEF already carried; the subject's row latches only when the verified path is attached to it, which it now is when the path holds the subject's hash without the txid flag, and a proof that does not hold the subject writes nothing. New default method `Storage::update_transaction_beef_keeping_proof`: the engine calls it when a row's stored bytes change because an ANCESTOR's proof landed, and the row's own proof flag and height must not change. The default forwards to `update_transaction_beef`, so a backend keeps today's behaviour; a backend whose `update_transaction_beef` sets a proof flag or height from the bytes MUST override it to write the bytes alone, or a consuming row is marked proven from its own bump, which no one verified (both backends of this repository do). A storage that WRAPS another must forward this method to the inner one: a wrapper that takes the default calls its own `update_transaction_beef`, which reaches the inner backend's flag-setting write. For an operator who wants stored rows re-checked (OPTIONAL; corrected 2026-11-29: this entry first called it a step to run once after the upgrade and did not say what else the call does): `POST /internal/reorg` with `{"fromHeight": <lowest height to check>, "toHeight": <highest>}` (bearer `INTERNAL_TOKEN`), repeated until both `drained` and `transactions.drained` are true, passing each answer's `nextCursor` back as `cursor` and its `transactions.nextCursor` as `transactionsCursor`, now also re-verifies each proven `transactions` row of that height window by the row's own stored bump, leaves a row whose bump verifies as it is, and marks a row whose bump the header source refuses as unproven so the proof completion pass fetches its proof again (at most 200 rows a call; a row with no stored proof height is in no window). THE SAME CALL IS THE REORG HEAL, as before this release: over the window it re-judges the confirmed spends, and a confirmed spend whose spender this host holds no stored proof for is set back to unconfirmed (the answer's `demotedBlind`) until the proof completion pass confirms it again from its proof sources. Over a whole store's window that is every such spend at once, served as unconfirmed for a while: keep the window narrow, or wait for a form of the call that re-verifies the `transactions` rows alone. The rows this re-check guards against could be stored only through the operator's own submit modes, an engine built with no chain tracker, or a peer-sync finalize. See CLAUDE.md "Submit verification", "A stored row is latched proven only by the proof verified for it".
- The engine's own walk applies the coinbase's 100-block maturity (the rule of GHSA-grrj-gwrr-v7r3, as the reference has it): `Engine::submit` and its siblings, the GASP anchor check and the structural escape hatch refuse a proven transaction whose txid sits at level-0 offset 0 of its merkle path unless the chain tracker's current height is at least its block height plus 100, an `EngineError::SpvError` beginning `Coinbase maturity:` that names the transaction, its block, the tip and the tip at which it passes; a fault of the height read refuses too. The path's root is asked first and the depth only of a path whose root the tracker accepted, so a root the tracker REFUSES is the bad-proof refusal (the graph discarded at the GASP anchor), whatever its offset or height; a height the tracker cannot answer for is a fault, and a fault is held, as before; the height is read at most once per walk and only when such a proof is reached; with no chain tracker nothing changes, and the gated door (`verify_scripts_only`) asks no tracker and is unchanged. At the GASP anchor a graph refused for this alone is held (`GASPError::AnchorUnavailable`: the UTXO fails and is asked again), not discarded. A proof completed for a stored transaction (`handle_new_merkle_proof`, a peer's proof) latches it proven at any depth, as before: the latch records that it is in a block; a spend of a coinbase's output is refused until it is 100 deep. No public type or signature changes. See CLAUDE.md "Submit verification", "The coinbase's maturity".
- The walk budget and the limbs are non-exhaustive, with setters: `#[non_exhaustive]` on `DoorBudget`, `DoorLimb` and `WalkLimb` (engine) and on `queue::BlobFault` and `queue::ReadStep` (worker), and `DoorBudget::with_*` for every public field, so the next limb or budget field reaches a dependent without a compile break. Inside this repository every budget outside the engine is built from `DoorBudget::DEFAULT` and its setters, and the two cross-crate matches on `DoorLimb` (`ops::engine_walk_over_counter`, `ops::script_walk_over_counter`) count a limb they do not know with the over-budget row. The two structs the proof limb's reads return, `stream_sizing::ProofFrame` and `stream_sizing::ProofLimbStop` (both new in this release), are `#[non_exhaustive]` too: outside the crate they are read by their fields and matched with `..`. `WalkLimb::same_bytes_will_fail` is decided by an exhaustive match inside the engine, so a limb added later must say whether the same bytes can ever pass. No behaviour changes.
- Topic and lookup-service names admit digits and up to 256 bytes, as the reference at `bsv-blockchain/ts-stack` `57c5f13055b555b83c1ef368fff3650abd21b6ef`: `overlay_discovery::validation::is_valid_topic_or_service_name` is now exactly its `/^(?=.{1,256}$)(?:tm_|ls_)[a-z0-9]+(?:_[a-z0-9]+)*$/` (it admitted lowercase letters only and at most 50 bytes, the reference's rule before its 2026-10-22 change), and `validation::MAX_TOPIC_OR_SERVICE_NAME_BYTES` (256, new) names the bound. What it moves: the SHIP and SLAP topic managers admit an advertisement of such a name (a per-asset `tm_color_<txid>_<vout>`, a name longer than 50), where they refused it; `SHIPTopicManager::admissible_advert`, and so the mainnet fan-out, takes its host; `WalletAdvertiser::build_ad_script` and `create_advertisements` build one. Nothing admitted before is refused now. The lookup services' queries are not judged by a name rule, as before.
- Both locks hold bsv-rs 0.8.15 (they held 0.8.14; the requirement stays `"0.8.12"`), the release that patches six advisories (GHSA-f2rq-878r-pgxv, GHSA-mp9c-g2q9-q3qw, GHSA-jjhc-7hvh-c3hm, GHSA-jgrp-wvcx-vxf3, GHSA-pfv3-7r7f-mhgh, GHSA-jx5m-j63r-7fgw). Under this repository's own code the version alone moves two things. bsv-rs's script chunk walkers, which the door's census, the interpreter and the PushDrop decodes reach, bound a declared push length against the bytes present before they use it; a push that fits parses as before, and the door's own script readers (`chunk_count`, `push_only`) stay equal to the SDK's parse, their two pins now also holding pushes declared far past the script's end. `PublicKey::from_bytes` and `from_hex` refuse a key whose first byte is the SEC 1 tag 05 (0.8.14 read it as the compressed key with the same x): every door here that reads a key from outside (an advertisement's identity key, a marker's identity and seat keys, a pot spend's signers, the records door's keys, a PushDrop's locking key) answers for it as for any key that does not parse; new pin `potparty::validity::tests::lock0815_a_05_tagged_identity_does_not_verify`. No existing test's expectation moved. The identity entries are in bsv-rs's `identity` module, which is not compiled here. See CLAUDE.md "bsv-rs 0.8.11", the 0.8.15 bullet. The build-info pin (a test file the `bsv-worker-build-info` package carries) reads 0.8.15.
- Both locks hold bsv-rs 0.8.14 (they held 0.8.13; the requirement stays `"0.8.12"`), the release that patches ten advisories (GHSA-wh67-gjx6-4qqh, GHSA-56fp-4337-6vfh, GHSA-7vx5-cf5p-5c48, GHSA-33px-hj7f-4cpj, GHSA-63w6-rpmj-r9gg, GHSA-grrj-gwrr-v7r3, GHSA-mqr8-3gvc-hhg3, GHSA-43mf-m7fg-m74w, GHSA-fm3p-cmwv-rf6h, GHSA-4gp5-q4cj-4qjf). A courier's TSC proof whose `index` lies outside the tree its `nodes` span no longer reads: `proof_fetcher::tsc_json_to_bump_hex` (overlay) and, in the app layer, `txany::courier_tsc_bump` and `tracker_host::tsc_proof` refuse it before building a path (they built one, which bsv-rs 0.8.14's merkle-path reader refuses and 0.8.13's read); new helpers `proof_fetcher::tsc_index_outside_tree` (crate-private) and `txany::tsc_index_outside_tree`. Two engine tests that call bsv-rs's own `Transaction::verify` give their mock chain tracker a tip 100 blocks above an offset-0 proof, as bsv-rs 0.8.14 requires, and an auth test's swapped-identity message is now refused by bsv-rs's identity-to-session check before its signature check (still refused, never delivered). See CLAUDE.md "bsv-rs 0.8.11", the 0.8.14 bullet. The build-info pin (a test file the `bsv-worker-build-info` package carries) reads 0.8.14.
- The Worker's GASP sync table names every topic manager it can register: `gasp_sync_configuration` now lists `tm_hopparty` (`SyncTarget::Disabled`, a single-node index like the other LOW topics; under a `TOPIC_SUFFIX` its suffixed name too). A topic's sync target is never decided by omission. Two pins hold it: every manager of the factory's list has an explicit entry, and every name on the `TOPIC_MANAGERS` lines of the two overlay configs has one, each `wrangler.low.toml` name other than `tm_ship` and `tm_slap` `Disabled`. No engine change. See CLAUDE.md "The Worker's sync table names every registrable topic".
- A body's merkle paths are bounded from the frame before anything is parsed or hashed (lane INTAKE-BOUND and its two folds): a THIRD limb of the door's budget, the PROOF limb, `DoorBudget::max_proof_nodes` (new field; outside this repository a budget is built as `DoorBudget::DEFAULT.with_max_proof_nodes(n)`, the struct being `#[non_exhaustive]` now: see Breaking above), the total of BUMP nodes a body's frame carries, every BUMP and every level, counted by a hash-free walk of the frame that reads a leaf's flag byte as bsv-rs's path reader does, so it never counts fewer nodes than any bsv-rs reader of the same bytes parses (a committed differential holds it). Default `beef_limits::LINK_ANCESTRY_PROOF_NODES_MAX` (new, public: `LINK_HEAP_MAX_BYTES / (2 * LINK_CHARGE_BUMP_LEAF)`, 65,536), the most nodes an ancestry the link estimate admits can carry, so no LINKING door changes its answer for an ancestry it links today; configuration like the other two limbs (`EngineBuilder::with_walk_budget`). New public items of `bsv-overlay-cloudflare`: `routes::PROOF_LIMB_STATUS`, `routes::proof_limb_body`, `routes::proof_limb_body_of`, `routes::PROOF_LIMB_EARLIER_RUN_WORDS`, `routes::walk_could_not_run_status`, `queue::replay_reads_the_limb`, `ops::COUNTER_SUBMIT_ENGINE_WALK_OVER_PROOF`, `ops::COUNTER_SUBMIT_SCRIPT_WALK_OVER_PROOF`, `ops::COUNTER_SUBMIT_INTAKE_OVER_PROOF`, `ops::COUNTER_QUEUE_REPLAY_OVER_PROOF`; its `queue::BlobFault::OverProof` and `queue::ReadStep::OverProof` are new variants and `queue::read_beef` takes a third argument (Breaking above). New public items of `bsv-overlay-engine`: `stream_sizing::proof_limb`, `stream_sizing::path_proof_limb` (returns `Result<ProofFrame, ProofLimbStop>`; `read` false for a path it does not follow), `ProofFrame`, `ProofLimbStop`, `PROOF_LIMB_WORDS`, `StreamCharges::NOTHING`, `DoorBudget::proof_limb`, `DoorBudget::proof_from_hex`, `beef_limits::proof_from_hex_under`, `beef_limits::stored_proof_from_hex`, `beef_limits::PROOF_NOT_FOLLOWED_WORDS`, `beef_limits::is_proof_limb`, `WalkCouldNotRun::over_proof`, `WalkLimb::same_bytes_will_fail`. `WalkLimb::OverProof` and `DoorLimb::Proof` are new variants: both enums are `#[non_exhaustive]` now, so a `match` outside this repository carries a wildcard arm (Breaking above). What each door answers past the limb: `Engine::submit` and its siblings under `WalkBreachPolicy::NotNow`, in every mode (`historical-tx-no-spv` included), `EngineError::WalkCouldNotRun` with limb `OverProof` before their first parse, its words saying what this submit did (it read nothing of the body past the count, asked no topic manager and wrote nothing), that the same bytes are stopped at any time, and a remedy true for every body, never what happened to the bytes elsewhere; under `WalkBreachPolicy::NetworkAccepted` the submit goes on past this limb as past every other one, except that past the proof limb no root is checked (the walk reached none), as in `historical-tx-no-spv`, the only mode a marked message carries, reported on `MutationReport::walk_could_not_run`; `Engine::verify_scripts_only` `ScriptWalkOverBudget` with `DoorLimb::Proof`; the SPV check (`verify_spv_trusting`, reached by the GASP anchor's merged root and by a direct caller) reads the limb before its structural parse; the GASP anchor HOLDS the graph (`GASPError::AnchorWalkHeld`), at its assembly (a node's proof, read under the engine's configured limb) and at its root BEEF, and the GASP walk's read of a node proof fails the UTXO; `beef_limits::proof_from_hex` (public since 0.4.0, its answer changed: a stranger's proof field) refuses a path past the default unparsed (`Error::BeefResourceLimit`, `is_proof_limb`) and a path its frame read does not follow unparsed (a parse refusal; bsv-rs refuses every such path too); a proof this service STORED is read as before (`stored_proof_from_hex`: the reorg sweep verifies a stored bump past the limb as it did, never refuted). The Worker: `/submit` stops such a body at its entry on BOTH arms, before the census and before the gated arm's first parse: 413 `{"code":"walk-could-not-run","limb":"over_proof","retryable":false,"sameBytesWillFail":true}` with no `Retry-After`, its message saying this request broadcast, admitted and queued nothing (then the Worker's advice: a sender who needs the body broadcast takes it to a broadcaster), counted `submit_intake_over_proof_total`, `submit_answer_413_total` (served from 0), the engine's stop `submit_engine_walk_over_proof_total` and the door's `submit_script_walk_over_proof_total` and the new reason class `walk_over_proof` (the 36th); `/admin/readmit` and the ungated engine stop answer the same 413; a deferred EF job at rest past the limb settles on it (a reader of the status that follows HTTP's classes reads 413 as final; a client's final word is `sameBytesWillFail`), and a resumed run whose earlier run already posted its subject says so in the answer it stores; the queue consumer reads a message WITHOUT the gated mark under the limb before its parse and notes it a `not_now` fault (`queue_replay_over_proof_total`), and takes a marked one to the engine; the gated arm never marks, keys or puts at rest bytes past the limb (`queue::plan_enqueue` and `ef_deferred::at_rest_stream`, each pinned by behaviour); the mainnet fan-out, the engine's SHIP discovery parse and the peer crawler's expiry read read no answer past it; the stored-rows reader names every stored body, letter, object and job past it (`kind=over_proof`, a job with its `legs_from`, a letter marked or unmarked), and its verdict FAILS on the two classes a first deploy of the limb can strand, a deferred job past it whose earlier run already posted its subject and an unmarked letter past it (#559's partly written fault replay is never finished by a replay stopped at the limb); every other row past it is counted apart. THE DEPLOY RULE: run the reader on an export before a deploy that turns the limb on or lowers it, and deploy when it names neither class and the main queue is quiet. What moves, stated: this is the one count for which the Worker stops a valid body (for the other two limbs the gated arm goes on and the network judges; for this one going on is the cost): a proven subject whose own BUMP is past the default, a body with BUMPs no source uses, and an unproven subject over parents whose BUMPs together are past it are stopped by the engine under `NotNow` and answered 413 by the Worker's doors, where they were admitted, broadcast or "not now"; a GASP graph past it is held. See CLAUDE.md "The proof limb".
- Both locks hold bsv-rs 0.8.13 (they held 0.8.12; the requirement stays `"0.8.12"`). bsv-rs 0.8.13 (GHSA-j4w5-4g84-q3f4) re-checks the entries a lookup host returns to `GlobalKVStore`'s selector reads against the selector; this repository neither enables bsv-rs's `kvstore` feature nor calls those reads, so nothing here changes. No crate's library code changes; the build-info pin (a test file its package carries) reads the lock's version.
- bsv-rs `"0.8.12"` by caret in both workspaces (was `"0.8.11"`); both locks hold 0.8.12. A consumer of the published crates takes it by `cargo update -p bsv-rs`; the floor moved because the engine now calls `BeefLinkLimits::with_max_link_heap_bytes`, which 0.8.12 adds. bsv-rs 0.8.12 (GHSA-33fm-jcm5-4m3m) meters a link in heap beside its wire meter (`max_link_heap_bytes`); the engine names its figure, `beef_limits::LINK_METER_HEAP_MAX_BYTES` (new, public: 56 MiB, equal to what `BeefLinkLimits::default()` holds for `max_link_heap_bytes` on bsv-rs 0.8.12), in `engine_link_limits`, beside the wire figure (unchanged, 986,895). bsv-rs's per-clone charges are each at most the engine's own estimate's, so on a link's ancestry it counts under the estimate (measured at most 0.81 of it on every shape the PORT-0811 pins build) and declines nothing the estimate admits there; every one of those shapes is answered by the same bound as on 0.8.11 (`tests/p0812_link_heap_meter.rs`). What changed: the link of a PROVEN subject whose own BUMP carries more than 564,617 leaves (a body of about 21 MB) is declined by the heap meter, `Error::BeefResourceLimit` (`is_link_bound`), where 0.8.11 linked it; each door answers it as any link trip (`tests/p0812_link_heap_trips.rs`). No other engine answer changed. The build-info pin (a test file the `bsv-worker-build-info` package carries) reads 0.8.12.
- Tooling: `make hooks` installs the secrets door for EVERY worktree of a clone: it copies `scripts/hooks/pre-push.common` to the clone's common hooks folder, where it runs the remote default branch's `scripts/check-secrets.py` (`origin/HEAD`, else `origin/main`) whatever the worktree has checked out, and refuses the push when that branch holds no script. It no longer sets `core.hooksPath scripts/hooks` (a relative path, so a worktree whose tree predated the hook ran none): it unsets that value, stops on any other, and never overwrites a foreign `pre-push` (`FORCE=1` replaces it). A push to a remote with no tracked refs is judged over the branch's whole history. No crate changes.
- Tooling: `scripts/check-secrets.py` refuses credential shapes and the operator's own secret values (read at run time from `$OVERLAY_VAULT_DIR`, else `~/vault`; never stored or printed) in the tree, in a pull request's commits and, through `scripts/hooks/pre-push` (`make hooks`), in every blob a push carries. `make secrets` runs first in `make ci`; the hosted `lint` job runs it shapes-only. The vault's extraction takes no name, word, date or prose (the field and name rules; a Markdown heading is read only for unnamed credential shapes), `--vault-report` audits it without printing a value, and the house's CI placeholder (`ci-` and lower-case words, `.gitleaks.toml`'s expression) is not a credential by its shape. The ordinary modes print only the COUNT of vault files not read (never a name: `--vault-report` names them) and a vault file's name and line only in a refusal, which is the operator's to read, never text for a pull request. See CLAUDE.md "The secrets check". No crate changes.
- `/submit`: an unauthenticated `x-submit-mode: historical-tx` or `historical-tx-no-spv` answers 401 in every configuration (`submit_gate::decide`; it was served under the lenient default, `SUBMIT_ENFORCE` unset); the no-header path and `broadcast-gated` are unchanged, and `SUBMIT_ENFORCE=true` deployments see no change. A deployment that relied on the header-selected modes sets `SUBMIT_OPERATOR_TOKEN` and sends it. `submitAdmission.unauthenticatedUngated` now counts the lenient window's served no-header submits only; `strictRefused` counts every refusal for want of the credential, in either mode. New public item: `AdmissionPath::lenient_serves_unauthenticated`. See CLAUDE.md "The header-selected submit modes require the operator credential".
- `tools/e2e_bsv_storage.sh` (`make e2e-bsv-storage`) names the record under test: `TEST_UHRP_URL` (the advert's UHRP URL) and `TEST_DOWNLOAD_URL` are required. It sent `ls_uhrp` the string `"findAll"`, which the lookup door refuses since 0.4.0, and a default `uhrpUrl` that was no UHRP URL; a refusal by the door is now printed with its status and body. No crate changes.

## [0.4.0] - 2026-11-17

For a consumer: every crate requires bsv-rs `"0.8.11"` by caret (the 0.7 line receives no fixes), so a dependent builds on bsv-rs 0.8. Three things break at compile time: `DoorLimb` and `WalkLimb` have new variants (`DoorLimb::Era`, `WalkLimb::CoinEra`, `WalkLimb::OverLink`), so an exhaustive match adds them; `ShipAdvert` is `#[non_exhaustive]`, so it is neither built by a struct literal nor matched without `..` outside its crate; `MutationReport` has the field `walk_went_on`, and `StreamCharges` and `ef::EfTx` each have a new field, so a struct literal of any of the three adds it. The contract a topic manager or lookup service holds to: a submit past the link bound in `historical-tx-no-spv`, or under `WalkBreachPolicy::NetworkAccepted`, goes on with its subject read unlinked and says so on `MutationReport::walk_went_on`, so an input's `source_transaction` is absent there (the atomic BEEF handed to a lookup service is whole); on every other path such a submit is `WalkCouldNotRun`, "not now". A BEEF read that names no txid takes the subject rule (the atomic name, then `subject::subject_txid_of`), never the wire-last entry.

- The mainnet fan-out holds an advertisement to this overlay's own SHIP admission rule and bounds its hosts (FANOUT-0811 and its folds): a tracker answer's output names a host only where `SHIPTopicManager::admissible_advert` (new, public; the manager's own rule, `validate_ship_output` calls it) admits it, for the topic asked, read from the answer BEEF's subject (`overlay_engine::subject::subject_txid_of`); the POST goes to the advert's canonical origin, `https://host[:port]/submit`, never its path, query, fragment or userinfo, and a URI that is not plain `https` names none; one place per origin (`gasp::peer_origin`), at most `FANOUT_MAX_HOSTS` (32), filled in rounds of the identity key and round-robin across the trackers; reads (`FANOUT_MAX_OUTPUTS_PER_ANSWER` 256, `FANOUT_MAX_OUTPUTS_READ` 1,024) and signature checks (`FANOUT_MAX_VERIFICATIONS` 128) are bounded apart from the places, a verdict remembered per outpoint (`VerdictMemo`, 4,096 entries, a refusal never evicting an admission) used before the check budget is consulted; the tracker lookups go at most `FANOUT_ASK_CONNECTIONS` (6) at once in the asked order, each under `FANOUT_ASK_EACH_DEADLINE_MS` (4 s) inside the phase's `FANOUT_ASK_DEADLINE_MS` (8 s), each answer read whole and turned into its adverts inside its own request (its text dropped there), the adverts folded in the asked order whatever order they arrive in (`LookupFold`) and trimmed to the 1,024 read bound at every hand-in, no lookup started once the answers before it have spent that bound (at most six answer texts and 1,024 adverts held at once; a lookup never started counted `mainnet_fanout_lookups_untried_total`); the fan-out sends to a bounded number of hosts at once, by the bytes in flight (fold 3): each POST holds its own copy of the BEEF, so at most `FANOUT_POST_BYTES_IN_FLIGHT` (8 MiB) of body and `FANOUT_POST_CONNECTIONS` (6) requests are in flight, a BEEF past the budget one host at a time, each POST under `FANOUT_POST_EACH_DEADLINE_MS` (5 s) inside the phase's `FANOUT_POST_DEADLINE_MS` (10 s), the budget one fan-out's (each admission runs its own); every lookup and POST is sent with an abort signal held by an `AbortOnDrop` guard, so a request cut by its deadline is aborted and a POST's response is released unread; our own origin is never a target; drops are counted in one batch after the POSTs (`mainnet_fanout_{adverts_refused,outputs_over_bound,hosts_over_bound,verifications_over_bound,requests_cut,posts_untried,lookups_untried}_total`, served from 0). A host receives the fan-out only when this overlay's SHIP admission admits its advertisement. What is sent and the switch are unchanged.
- bsv-rs `"0.8.11"` by caret in both workspaces (was `=0.7.2`); bsv-tracker `=0.8.0`, bsv-middleware-cloudflare `=0.7.2` (core 0.4.1), their releases on bsv-rs 0.8. Each lock holds one bsv-rs, 0.8.11. What 0.8.10 and 0.8.11 ask of a caller (CLAUDE.md "bsv-rs 0.8.11"): every linking read takes one bound in HEAP (`beef_limits::LINK_HEAP_MAX_BYTES`, 16 MiB, `link_heap_estimate`, with bsv-rs's wire meter at `LINK_WIRE_MAX_BYTES` as its belt; new public items), read apart from an invalid BEEF and an absent txid (`beef_limits::is_link_bound`, `linked`); readers of the subject alone link nothing (`beef_limits::subject_from_beef`, the proof completion's stitch included); at the submit a trip is `WalkCouldNotRun` with the new limb `WalkLimb::OverLink` ("not now"), except in `historical-tx-no-spv` (a mode that walks nothing, with or without the link) and under `NetworkAccepted`, where the submit goes on with its subject unlinked and reports it with the reason (`MutationReport::walk_went_on`, a new field, `WalkWentOn::NoSpvMode` or `NetworkAccepted`: only the caller's policy names the network's accept; a topic manager then sees no `source_transaction`); the script door declines (`DoorLimb::Era`, `WalkLimb::CoinEra`) a pay-to-script-hash lock and a coin whose own BUMP is below the Genesis height and whose spend both eras do not judge alike (the stack's peak counted with the lock's own growth; held to bsv-rs's own verifier by a differential pin); `StreamCharges` gains `kept_pre_genesis_proven` (a struct literal outside this repository must add it); the GASP node and the pot lookup's stored reads name their txid, and a read naming no txid takes the subject rule (`subject::subject_txid_of`), never the wire-last entry. The Extended Format batch (`ef::beef_to_ef_batch`) is written from each input's spent output in place, the SDK's bytes, its memory following the body; an outpoint another transaction of the batch spends does not convert. Each `ef::EfTx` carries its transaction's lock (`EfTx::lock`, a new field: a struct literal outside this repository must add it); the gated door reads the subject's lock from it and judges Arcade's lock-time word by it (bsv-low #836): for a non-final subject inside the chain's bound, on a first presentation the resubmit and the corroborator run as for any terminal word and an accept admits, and a refusal or an inconclusive end is the retryable 502 (`broadcaster::NotFinalHold`, `ladder_end_under_hold`), as is every re-present short of mined; a re-present is sent to the network again, once a txid an isolate, as soon as the verified tip has reached the subject's own lock (`door_words::lock_reached`, `broadcaster::refeed_decision`: a height lock when `lock < tip + 1`), and a SEEN after it admits, every other end staying the retryable 502; production parses no Extended Format bytes (`SubjectLock::of_bytes` is `of_raw`, raw bytes only). `DoorLimb` and `WalkLimb` gain variants (an exhaustive match outside this repository must add them). The stored-rows reader names the rows 0.8.11 refuses or reads differently, the deferred EF jobs' bytes and the handfile payloads included.

- `TopicManager::abort_admissible_outputs` (the reference's `abortAdmissibleOutputs`, bsv-low #558), a default no-op, and `TopicManager::aborts_admissions`, default `false` (the reference's member is optional). Source-compatible: no manager changes. `Engine::abort_provisional_admissions` and `topic_manager::abort_provisional_admissions` tell the managers; `Engine::submit` never does (its broadcast is non-fatal, the reference's default). The Cloudflare worker tells them at its eviction. See CLAUDE.md "The managers' abort".
- GASP (bsv-low #590): the per-graph time limb is charged per RESUME (each deferred graph a slice of its own each pass; the resumes' share gates when a resume may start; the per-peer deadline bounds them all), and it is read before each step: a node in flight finishes, cut only past a whole slice of its own. The counted limbs stay shared by the resumes of a sync. See CLAUDE.md "The time limb per resume".
- `ls_uhrp`'s lookup takes the reference's door (bsv-low #819, ts-stack@9262cac66 `UHRPLookupService.ts:81-136`, `shared/queryValidation.ts`): the allow-list `outpoint`, `uhrpUrl`, `expiryTime`, `hostIdentityKey`, `limit`, `offset`; a filter required; `limit` 1 to 200 (default 50, 201 refused), `offset` 0 to 100,000; invalid values refused, never an empty filter; no public find-all (the string `"findAll"`, `findAll`, `skip`, `sortOrder`, `includeExpired`, `nowUnixSeconds` are refused by name). `UHRPQuery` denies unknown fields. A refused lookup query answers 400 `{status:"error", code:"ERR_INVALID_LOOKUP_QUERY", description, message}`. The stack's thirty vectors replayed as a pin (`tests/uhrp_lookup_door_819.rs`).

## 0.3.1 (2026-10-19)

- The engine crate's dev-dependency on itself is path-only again (as at 0.2.2): 0.3.0's `version = "0.3.0"` on it made `cargo publish --dry-run` resolve `bsv-overlay-engine ^0.3.0` from the registry before the crate was there, and the v0.3.0 Release run published nothing. No code change; every crate to 0.3.1 so the tag matches the workspace.

## [0.3.0] - 2026-10-19

- bsv-rs `=0.7.0` in both workspaces (the line's exact pin of record; 0.7.1
  is in range and moves at the recon), bsv-middleware-cloudflare `=0.7.0` in
  both workers crates (its release on bsv-rs 0.7.0, whose core the lock holds
  at exactly 0.4.0), and bsv-tracker `=0.6.0` (its release on bsv-rs 0.7.0)
  in the door and the app layer: one bsv-rs in each lock. A bsv-rs type sits
  in the public API (`types` re-exports bsv-rs's overlay types), hence 0.3.0.
  No compile break and no source change was needed for the new APIs: no
  `SigningContext` struct literal exists here.
- The signing digest. bsv-rs 0.7.0 moved its default signing digest to the
  node's dispatch (BIP-143 only for a FORKID type without CHRONICLE). The
  admin signer (`wallet/signer.rs`, both paths) signs `ALL | FORKID` over the
  P2PKH or PushDrop lock, and now calls the SDK's dispatcher
  (`compute_sighash_dispatched_for_signing`), the one rule its interpreter
  verifies with; for that scope it is the BIP-143 digest 0.6.0 signed, byte
  for byte. Pinned by `w8e_the_digest_the_admin_signer_signs_is_the_nodes`
  (`--manifest-path workers/Cargo.toml -p bsv-overlay-cloudflare --lib
  w8e_`): the digest `85f5575e...b881f824` and the txid `d6d6879a...21a890e1`
  of the sample template, both computed again on bsv-rs 0.6.0 and equal; the
  digest equal to the SDK's BIP-143 function; the signed transaction run by
  `Spend` under `ScriptFlags::block(ProtocolEra::PostChronicle)` and valid.
- The tracker's vocabulary pin (`door_words`,
  `tracker_vocabulary_differs_from_the_door_exactly_here`) moves with
  bsv-tracker 0.4.1: the padded word (`" SEEN_ON_NETWORK "`) is trimmed and an
  `ORPHAN` in `extraInfo` no longer makes an orphan, so those two no longer
  differ from the door; seven differences stand for #624. The app layer's
  hosted tracker reads Arcade through the same `Verdict::from_arc_body`, so
  its hints take 0.4.1's vocabulary (`PENDING_RETRY` and `STUMP_PROCESSING`
  are `Accepted`, the word is trimmed, `extraInfo` is text); every hint is
  still a hint, never a chain word, and no app-layer pin moved.
- The middleware's 0.7.0 payment-prefix claim (`PaymentPrefixStore`,
  `PAYMENT_CLAIMS_MIGRATION`) is on its payment path, which neither workers
  crate links: no claims table, no migration applies here. The classifier
  of `AuthCloudflareError` was re-read (the enum is 0.6.2's; every new
  `KvError` site is a store fault) and its pin moved to 0.7.0.

- The seen witness names its source (bsv-low #621, LOW's words map L5).
  `network_seen` gains `seenSource` and `sourceAtMs` (migrations 335 and
  336, additive; the app layer's catch-up carries the same two ALTERs):
  every latch names the broadcaster whose answer said SEEN (Arcade, TAAL or
  GorillaPool; a courier never writes it) and that broadcaster's stamp when
  its answer carried one. `ls_pot spentStatus` and `/utxo-status` keep
  `networkSeen` byte for byte and add `networkSeenBy` (`{word: "seen",
  tier: "hint", source, at}`). The served eviction word is the chain word
  the eviction rests on: `rejected` (Arcade's own terminal word),
  `conflicted` (the conflict pass), `null` for an eviction on absence alone
  (`eviction_chain_word`). In `bsv-overlay-discovery`:
  `EvictionLedgerEntry` gains `chain_word`, `served_eviction_value` takes
  it, and `PotStorage` gains `network_seen_witness_for` (defaulted).

- The lint bar (bsv-stack-lean #134, #135, #137, #139, #140, #141, #144,
  #145); no version move. Both workspaces carry a `[workspace.lints]`
  table every member takes: `clippy::all` and unsafe code denied in both;
  in the root workspace `missing_docs`, `unwrap_used`, `expect_used` and
  `panic` denied too, which `overlay-cloudflare` and `worker-build-info`
  deny by crate attribute (the LOW crates beside them keep their code). A
  crate with no unsafe code forbids it at its root; the Worker crate's four
  unsafe items each carry their `// SAFETY:` reason. Every public item of
  the five published crates is documented, and the doc links resolve.
  `rust-version` is 1.88 in both workspaces, the lowest toolchain they
  build on (1.87 stops in bsv-rs 0.6.0). The gate gains `msrv`, `docs`
  (`RUSTDOCFLAGS=-D warnings`), `secrets` (gitleaks), `actionlint` and a
  non-blocking `machete`; the tools build from release sources pinned by
  sha256, and every action is pinned by commit sha.

## [0.2.2] - 2026-10-15

- The sync's storage per page (#58's finding; the owner's word of
  2026-10-15). Under the finalize hook (a peer budget, as both Workers run),
  a GASP page's admissions are queued and written in ONE storage batch at
  the page's end: each output with its transaction, each applied row, and
  the Worker's UHRP index row. The page's reads are made for the page: one
  read of the applied state of its fresh roots as it opens, one read of the
  held inputs of a batch answer's nodes, each later question answered from
  the page. Any other write, and any read of the queued tables, writes the
  queue before it, so the store sees the writes in the order one at a time
  wrote them; the absence rule, the fault memo, the proof window, the route
  fault rule and the accounting read the same events. On D1 the batch is one
  `batch()` (one transaction, one subrequest, metered as one D1 query) under
  the finalize submit's bound. A batch that fails admits nothing of the page:
  the sync fails, the cursor stays where it was, and the next run is served
  the page again. A page of 100 costs its two reads and one batch where
  0.2.1 made 500 storage calls (five an output), so the backfill allowance of
  500 (unchanged) walks pages: the 1,339-output walk of 2026-10-14 is one
  call in the witness, fourteen at 0.2.1. `SyncCost` gains `storage_batches`
  and `storage_statements`; the tick lines name them. `Storage` gains the
  defaulted `write_batch`, `find_topic_outputs` and
  `find_applied_transactions`; `GASPStorage` the defaulted `open_page`,
  `close_page` and `prefetch_page`; `UHRPStorage` the defaulted
  `store_record_unless_held`, which the Worker answers in one
  `INSERT OR IGNORE` on the record's primary key (two statements before).
  Without a peer budget the graphs are submitted after the sync one at a
  time, as before.

DEPLOYMENT NOTE: no migration, no var, no table. Each Worker gains on its
own; no peer needs 0.2.2.

## [0.2.1] - 2026-10-15

- A batched node request between our own peers (#58).
  `POST /requestForeignGASPNodes` takes `{"outpoints":[{"txid","vout"}...]}`,
  at most `NODE_BATCH_MAX_OUTPOINTS` (100, the engine's page; a request over
  it is answered 400 with `maxOutpoints` in the body), and answers
  `{"nodes":[...]}`: each entry names its outpoint and carries the node as
  `/requestForeignGASPNode` serves it (its proof included) or a refusal
  (`not_found`, `over_budget`, `error`), in an answer of at most
  `NODE_BATCH_MAX_BYTES` (4 MiB); the outpoints the budget leaves out have
  no entry and are named again in the next body. The same auth as the single
  route (none). The sync asks a peer that answers it for each page's fresh
  roots in as few bodies as the budget allows; every entry feeds the code a
  single answer feeds (`not_found` is the peer's `NodeNotFound`, counted by
  the absence rule as before), and any other refusal is asked on the single
  route. A batch that fails (a 404 from a peer without the route, a route
  fault, any error) or an answer over the byte budget counts nothing against
  the peer: the peer is asked one node at a time for the rest of the run,
  remembered per (peer, run) and never persisted. A reference peer is asked
  exactly as before, after one 404 a run. `SyncCost` gains `batch_requests`
  and `batch_nodes`; the tick lines name them. `GASPRemote` gains the
  defaulted `batches` and `request_nodes`.

DEPLOYMENT NOTE: no migration, no var, no table. Both of our Workers need
0.2.1 for the batch to be used between them; until the peer has it, the
asker reads one 404 a run and walks as 0.2.0 does.

## [0.2.0] - 2026-10-15

- bsv-rs 0.6.0 in both workspaces (caret `0.6.0`), and the home of the
  overlay's varint: the route's `write_varint` and `read_varint_prefix`, the
  script door's reader, and the test copies (`wire_compat.rs`,
  `live_worker.rs`, the script door's and the walk witness's helpers, the
  UHRP tests) are deleted for bsv-rs's public `to_var_int` and canonical
  `from_var_int`. A length written wider than it needs (`fd 01 00` for 1) is
  now refused by the script door and by bsv-rs's transaction and BEEF
  parsers, as the node refuses it; the `/submit` off-chain prefix is read as
  the reference's `readVarIntNumStrict` reads it. bsv-middleware-cloudflare
  `=0.6.2` (its release on bsv-rs 0.6.0), so the lock holds one bsv-rs. A
  bsv-rs type sits in the public API (`types` re-exports bsv-rs's overlay
  types; `beef_limits` returns its `Beef` and `MerklePath`), hence 0.2.0.
- The stack's `deny.toml`, byte for byte (sha256 `ba065ed0...8ed5083`); the
  root workspace passes it: parity-harness's lock moves anyhow, h2, rustls
  and rustls-webpki past six RustSec advisories, and its reqwest takes the
  system's roots (`rustls-tls-native-roots`) for the bundled webpki-roots,
  whose license the template does not allow.
- A route fault counts nothing against the peer (#57). A failure the
  platform answers before the peer is reached (an HTTP 404 carrying the
  platform's `error code: 1042`; a fetch with no answer whose error names DNS,
  TLS or a connect timeout) is `GASPError::RouteFault`. A sync it ends with
  no work done writes none of the peer's health rows: not its failures or
  attempt stamp (the quarantine), not its yieldless streak, not its quiet
  cadence. Only an answer from the peer counts (a 5xx, a malformed body, a
  verification failure, a GASP error); a failure the classifier does not
  name counts as before. The sync result carries `route_faults` (peer,
  class), the error and tick lines read `route_fault:<class>`, a node-level
  route fault is the walk's class `route` (never a strike), and invariants
  carry `gaspRouteFaults24h` (`total`, `byPeerClass`).

DEPLOYMENT NOTE: one transient table, `gasp_route_faults`, and its age index
join the runtime schema list (254 to 256), created on the next cold start;
no var. The workers lock needs a bsv-tracker release on bsv-rs 0.6 before it
builds: until then bsv-tracker 0.2.2 holds bsv-rs 0.5.0 beside 0.6.0 and the
build stamp refuses the lock. Constructors of `TopicSyncResult` gain
`route_faults`; a match on `GASPError` gains `RouteFault`.

## [0.1.15] - 2026-10-14

- An absence is the peers' word, never an explorer's (#56). A peer's
  `NodeNotFound` for a root it lists, or for a transaction an unproven node
  of the root's graph needs, is the `not_found` class (it was `not_served`).
  Three such runs at least `ABSENCE_GAP_SECS` (60 s) apart strike the root
  `unanchorable:not_found`: passable, on the six-hour backoff, the four
  bounded retries, dead and swept at the advert's expiry, as every strike.
  A run inside the gap asks nothing and counts nothing; a transport fault, a
  timeout, a 5xx or a disabled remote counts nothing.
- The raw rungs fetch, never decide. All configured rungs answering absent
  (`DefinitiveNotFound`) counts the same one run, never a strike by itself
  (0.1.12 to 0.1.14 struck at once). An input of an unproven node the courier
  cannot serve is asked of the peer, one request; with no rung configured
  (`PROOF_SOURCES` unset) the peer was never asked before and such a root was
  named `courier`. The D8 prune of a proven node's named inputs and a spent
  courier budget are unchanged.
- A peer's absence is remembered: an input it answered it does not hold is
  not asked again in the sync, and a root inside its gap or backoff costs no
  request. `SyncCost.peer_absent_memo_hits` counts both; topic results carry
  `absent_struck`; invariants expose `gaspPeerAbsent24h` (`recorded`,
  `struck`) from the fault memo; the tick lines name `absences_struck` and
  `peer_absent_memo_hits`.

DEPLOYMENT NOTE: no migration, var or pin. Fault memo rows written by 0.1.14
read as they are: a `not_served` record keeps its class and count, a struck
`unanchorable:not_found` keeps its verdict. A `retry:fault:not_found` row
written by 0.1.15 carries its gap in `next_at`; a rollback to 0.1.14 leaves it
out of the due read until then but walks it when its page lists it. Production with no rung configured reaches
`unanchorable:not_found` on the advertising peer's word alone. Each walk of a
graph whose unproven input the courier cannot serve now costs one more peer
request (the 0.1.11 resume share holds fewer such resumes per pass).
Constructors of `SyncCost` and `TopicSyncResult` gain one field each.

## [0.1.14] - 2026-10-14

- Store GASP fault facts in `gasp_fault_memo`, separately from partial graphs.
  The memo holds 20,000 rows per topic and evicts the oldest observations.
  Faults no longer compete for 32 fault slots or 16 partial-graph slots.
  Batched page lookups preserve cursor passability without node requests;
  bounded due reads retain the six-hour backoff, four retry reservations,
  terminal verdicts, score changes and expiry sweep. Storage failures still
  count as refused strikes; no admission or proof rule is relaxed.
  Known expiry is swept by index every tick; unknown legacy expiry is
  reconciled against the shared expiry memo on folding and hourly maintenance.
- Fold legacy fault records into the memo on reading a peer/topic, atomically
  freeing their old rows and counting each fold once. Invariants expose
  `gaspFaultMemoRows` and `gaspFaultMemoFolded`; scheduled logs name memo
  expiry removals and folds.
- Mark GASP admissions in `transactions.admission_origin`. Proof completion
  can fetch their missing root proof immediately, while submitted rows retain
  the 30-minute callback window. Completion logs report `early_gasp`, and
  the admin response exposes `tx_early_gasp`.

DEPLOYMENT NOTE: eight additive schema statements (245 to 253) create
`gasp_fault_memo`, its due/age/expiry indexes, `gasp_fault_memo_size` and two
size-maintenance triggers, and add `transactions.admission_origin` with a
`submit` default. Existing transactions retain that default; historic origin
is not inferred. Legacy zero-node fault records are folded in a counted D1
batch when their peer/topic is read. Other partial graphs stay in place.
Rollback to 0.1.13 ignores these additions and reads the old store as it then
stands; folded fault records are not copied back, so their below-cursor retry
obligations are unavailable to the older worker. No schema reversal is needed.
Custom `Storage` implementations must implement `read_fault_memos` and
`insert_output_with_origin`, keeping fault storage independent of graph slots.
No version, dependency pin or runtime var changes are included.

## [0.1.13] - 2026-10-14

- Accept `until: "tip"` with a positive `budget_ms` for one selected topic and
  peer on `POST /admin/startGASPSync`. Page slices retain the existing peer and
  graph deadlines and share the request's expiry and courier-absence memos.
  Report summed accounting, data slices and a continuation from the durable
  cursor when wall, request, slice or progress limits stop the walk. No tick
  selection or deadline changes. A repeated boundary is checked above its
  score before reporting tip; the probe never advances the stored cursor.
- Reserve at most four six-hour retries after an unanchorable verdict, including
  interrupted walks. Claims compare the stored count, score and backoff in one
  atomic operation, so overlapping syncs cannot spend the same retry slot.
  Exhausted roots become passable `dead:<class>` records,
  never resumed on the same score. A changed peer score opens a new walk.
- Sweep dead and unanchorable records at the advert's own expiry. Count terminal
  records and expiry removals as `gaspDead` and `gaspFaultExpired`. The authenticated
  proof probe accepts `walk=1&readmit=1` to clear the selected topic/outpoint's
  fault records before its diagnostic walk; the response counts the removals.
- Report `outputs_walked`, `ms` and `ms_per_1000_outputs` per peer, per topic and
  in total. Invariants expose `gaspLastSync`, `gaspWalk24h` and
  `gaspWalkByTopicPeer24h`; rates use summed time divided by summed outputs,
  with `null` for zero outputs. `d1_queries` counts attempted SQL statements.

DEPLOYMENT NOTE: existing JSON records default to zero retry reservations and
unknown expiry. Two additive migrations create `gasp_sync_speed` and its
`gasp_sync_speed_age` index for rolling speed readings and the latest sync.
No lifecycle table migration, var or dependency pin changes.
Older records can be swept through the existing expired-outpoint memo; a future
walk also captures the advert expiry. No version bump is included here.
Backfills checkpoint at 180,000 ms, 500 trait/network operations, 600 measured
SQL statements or 64 slice attempts, with room for guarded finalization and
request bookkeeping. CPU limits still require measurement at the deployment.
Custom `Storage` implementations and wrappers must implement or forward
`reserve_unanchorable_retry` atomically. Standalone `GASPStorage` adapters that
do not support it decline retries safely; the shipped adapter forwards it.

## [0.1.12] - 2026-10-14

- Accept optional `topics` and `peers` arrays on `POST /admin/startGASPSync`.
  An empty body selects the full configured sync; an empty array selects
  nothing. Named peers bypass network discovery. Results name the filter
  and excluded topics and peers. Scheduled sync selection is unchanged.
- Back off quiet successful peers after three empty syncs of a topic: 60
  seconds, doubling to one hour. Productive work resets the streak; an
  explicit filtered sync resets it, and a changed locally admitted SLAP
  advertisement (or topic-specific SHIP advertisement) wakes the peer.
  Results name `peers_skipped` with `no_yield` or `quarantine`. Quiet
  polling and the existing failed-peer quarantine use separate counters.
- Treat three definite raw-rung absences as `unanchorable:not_found` on
  that run, for fresh roots and resumed obligations. The six-hour retry
  and fault-record ceilings remain. The per-run memo is shared across
  topics and peers and counts `courier_not_found_memo_hits`. Disabled
  rungs, malformed responses, 429s, 5xx responses, transport errors and
  spent budgets cannot establish absence. Other fault classes retain
  their three-run rule. No unanchored graph is admitted.
- Bound a budgeted root pass to twelve courier HTTP attempts and at most
  15,000 ms of walking, with a 1,000 ms timeout per courier request.
  `root_bounds` names the root and limiting reason; the existing durable
  deferral path retains its work. A refused save cannot extend a time or
  courier limit; the call/size fallback keeps the same root deadline.
  Storage/finalize completion retains its
  existing guarded semantics. Library users still opt into graph budgets.
- Report `calls_out`, `peer_requests`, `courier_rungs`, `storage_reads`,
  `storage_writes` and `ms` per topic and for the whole sync. Storage
  figures count attempted trait operations, including errors, rather than
  SQL rows. The tick logs totals even when its outer budget cancels the
  sync. `/health/invariants` serves `gaspLastTick`, `gaspCallsOut24h`,
  `gaspStorageReads24h`, `gaspStorageWrites24h`, `gaspSyncMs24h` and a read
  fault flag. One-day totals include admin and scheduled syncs.
- **DEPLOYMENT NOTE:** Five additive schema statements (238 to 243):
  `gasp_peer_health.quiet_syncs`, `quiet_retry_at`, `quiet_advert`, and
  `gasp_sync_cost` with its age index. Existing rows receive zero/empty
  cadence defaults; no deferred-record rewrite is required. No new var,
  dependency pin or version move. Older workers ignore the additions;
  rollback restores their polling cadence. Consumers constructing sync
  result literals must supply the added fields, and exhaustive GASP error
  matches must handle the two added variants. The keeper sets workspace
  versions and internal floors for release and calibrates the counters
  against production analytics before claiming reduced load.

## [0.1.11] - 2026-10-14

- Strike a held record whose resume faults. A RESUMED pass dropped by a fault
  of a striking class (`courier`, `not_served`, `verification`) at the
  `not_held` or `idle_faults` drop counts a faulted run on the record's own
  slot, as for a fresh root: `faults`, the reason `retry:fault:<class>`, its
  score kept. At `UNANCHORABLE_AFTER_FAULTED_RUNS` (3) it is
  `unanchorable:<class>` and waits `UNANCHORABLE_RETRY_SECS` (6 h); a later
  success clears it. On 0.1.10 such a resume was dropped and saved again as
  it was on every run, named `courier` with `faults 0`, never struck.
  - A record the cursor had passed stays passable while it counts its runs.
  - The struck record frees its deferred slot and is held under
    `FAULT_RECORDS_PER_PEER_TOPIC`; in the held loop the keys not yet read
    count as fault records. A strike refused there is counted and named as
    in 0.1.10, and the record is dropped as before.
  - A pass that never got the root (the peer no longer serves it) is left to
    0.1.10's idle rule. A peer's fault of the moment is never a strike.
- Make the idle count fire on every ending. A resumed pass that asked the
  peer and kept no node counts one idle resume whether it ended in its own
  save, a drop or an error. On 0.1.10 the count after a drop read the
  sync's appended nodes, which the root appended and then thrown away with
  the drop had raised, so it never fired. A strike takes precedence. The
  sync's accounting carries `idle_counted` (records counted this run), and
  the tick's summary line carries `idle_counted=`.
- Give the page its share of the slice. The resumes of one pass share one
  deadline of `resume_share_ms` = min(the per-peer budget times
  `RESUMES_SHARE_OF_PEER_BUDGET_PERCENT` (33) / 100, the graph budget):
  9,900 ms on the worker's 30,000 ms and 15,000 ms. It starts with the held
  loop, so the storage's calls between resumes are inside it. The page keeps
  the rest. A record reached after the share is held back for the next sync:
  not resumed, not a failed UTXO, not stalled, not an idle resume. An
  unanchorable record inside its backoff is not counted held back.
- **DEPLOYMENT NOTE:** No migration, new variable or dependency pin. The
  records written by 0.1.8 to 0.1.10 are read as they are (`reason "retry"`,
  no `idleResumes`, no `faults`). A struck obligation's JSON carries `faults`
  and, at three, `retryAt`, as 0.1.9's fault records do. Rolling back to
  0.1.10 is safe for the store; 0.1.10 reads a struck obligation as a fault
  record, and its next strike of one still under three runs clears the
  passable flag, so that root holds the cursor until its third run. The
  keeper sets both workspace versions and internal floors for release.

## [0.1.10] - 2026-10-14

- Give the strike room of its own. A fault record (`retry:fault:<class>` or
  `unanchorable:<class>`: a root, a class, a count, no nodes) is bounded by
  `FAULT_RECORDS_PER_PEER_TOPIC` (32), not under
  `DEFERRED_GRAPHS_PER_PEER_TOPIC` (16). On 0.1.9 a (peer, topic) whose
  sixteen slots held root retry obligations refused the strike of the root
  that held its cursor, and the rule was inert.
  - The strike of the run's lowest faulted root is written whatever the
    deferred store holds. The storage's own ceiling stays the only one above
    the new bound.
  - A struck root's walk replaces its fault record with the hold it earned
    only with room among the deferred slots; else it goes on as any walk
    past the bound, and the fault record stays.
- Bound the churn of held records that never progress. A held (passable)
  record resumed `IDLE_RESUMES_BEFORE_BACKOFF` (3) passes in a row with no
  node appended waits `IDLE_RESUME_RETRY_SECS` (6 h) before its next resume:
  no request, the cursor passes it, not an attempt for the yieldless streak.
  A resume that appends a node resets the count. The records are kept, and
  an expired root a record holds is still refused ahead of the backoff, with
  no request.
  - A pass counts only when it asked the peer. A resume cut in flight by the
    per-peer deadline with nothing appended counts.
  - A hung peer whose only record waits is asked only its listing in those
    ticks: a quiet sync, recorded as any. Each pass after the backoff runs
    out is a failed attempt again, and `PEER_QUARANTINE_THRESHOLD` of them in
    a row still quarantine it.
- Make a refused strike readable. A strike refused at the fault bound, at the
  storage's ceiling, with the keys unread or on a storage fault is counted
  (`strikes_refused` in the sync's accounting) and named on the root
  (`refused`: `no_room` or `store_fault`). The tick's per-topic `faulted`
  items carry the reason; its summary line carries `strikes_refused=`,
  `backed_off_graphs=` and `waiting_graphs=`. The counter
  `gasp_strikes_refused_total` is served on invariants as
  `gaspStrikesRefused`.
- **DEPLOYMENT NOTE:** No migration, new variable or dependency pin. The
  deferred store's columns and keys are unchanged: the sync knows a fault
  record when it reads it. The idle count lives in the record's JSON
  (`idle_resumes`, absent when 0) beside 0.1.9's `retry_at`. Rolling back to
  0.1.9 is safe: 0.1.9 ignores `idle_resumes` and the `retry_at` of a record
  that is not a fault record, so it resumes such records every run again,
  and counts fault records among its sixteen slots again. The keeper sets
  both workspace versions and internal floors for release.

## [0.1.9] - 2026-10-14

- Record a GASP root whose walk is dropped by a fault in three consecutive
  runs as unanchorable, and move the cursor past it. The faults that count are
  a courier fault, an input nobody served, and a verification refusal. A
  deadline, a bound and a peer's fault of the moment do not count.
  - The run's lowest faulted root starts a record `retry:fault:<class>` in
    `gasp_deferred_graphs`. Its next runs walk it again ahead of the pages.
  - At `UNANCHORABLE_AFTER_FAULTED_RUNS` (3) the record becomes
    `unanchorable:<class>` and passable, and is walked again only after
    `UNANCHORABLE_RETRY_SECS` (6 h).
  - A later success admits the root as any root and clears the record. Nothing
    is admitted unanchored.
  - At most one new record per (peer, topic) per run.
- Name every dropped root with its fault class, once per run. The sync's
  accounting carries `faulted_roots`, `unanchorable_graphs` and
  `unanchorable_cleared`. The tick's per-topic line carries `faulted=[...]`
  beside `cursor_held_by`, and the sync line sums both counts. The counter
  `gasp_unanchorable_total` is served on invariants as `gaspUnanchorable`.
- `GET /admin/proof-probe?txid=<hex>&walk=1[&vout=<n>][&topic=<tm>]` (admin
  bearer) reports what a walk of an unadmitted outpoint is served. Each
  configured peer is asked for the root's node: present, proof, inputs. For an
  unproven root, the courier is asked for each ancestor, to depth 3 and at
  most 24 asks. Nothing is written.
- **DEPLOYMENT NOTE:** No migration, new variable or dependency pin. The
  deferred store carries the reason in its existing `reason` column. The
  count and backoff live in the record's JSON (`faults`, `retry_at`), and
  are absent from every other record. Rolling back to 0.1.8 is safe: 0.1.8
  ignores the two new fields. It resumes an `unanchorable:` record as a
  passable hold walked every run, and deletes a `retry:fault:` record at its
  next fault, so that root is a gap again, as on 0.1.8. The keeper sets
  both workspace versions and internal floors for release.

## [0.1.8] - 2026-10-14

- Hold the GASP graph in flight when the per-peer deadline falls due, whatever
  it fetched (`gasp_deferred_graphs`, reason `peer_deadline`), and move the
  cursor past it to the page's last finished score; the next sync resumes it
  ahead of its pages under the per-graph budget. Three consecutive cuts are
  now needed only for the graph's own deadline. `cursor_held_by` names only
  outpoints neither finished nor held.
- Remember a root refused as expired across runs (`gasp_expired_outpoints`,
  keyed by topic and outpoint), so a later sync skips it with no node fetch.
  A row is kept until `max(expiry, refusal) + 7 days` and at most 20,000 a
  topic, both swept by the cron. `gaspExpiredRefused` counts new refusals only.
- A sync that finalized, moved the cursor, refused an expired root, retained a
  graph holding a served node or resumed one with progress is never a failed
  attempt for the quarantine. Only a finalize, a cursor move or a refusal ends
  the yieldless streak; held and resumed walks stay inside its allowance.
- New `Storage` methods `remember_expired_outpoint` and
  `find_expired_outpoints` have defaults (fail-safe: the dead are fetched
  again); a wrapper forwards both.
- **DEPLOYMENT NOTE:** One additive migration (236 to 238): the table
  `gasp_expired_outpoints` and its index `idx_gasp_expired_outpoints_keep`,
  applied by the overlay's migration runner on its next cold start. No new
  variable or dependency pin. The keeper sets both workspace versions and
  internal floors for release.

## [0.1.7] - 2026-10-14

- Give scheduled and admin transaction proof completion a dedicated 60-attempt
  courier and candidate allowance inside its 30-second deadline. Other passes
  retain their own budgets and every accepted proof still requires headers.
- Parse both WoC's single-object array and Bitails' object TSC response. Count
  proof-rung HTTP, parse and judge faults, logging one detail per rung per run.
- Preserve the root proof request before ancestry and report validated roots
  through `gaspRootsProven` and `gaspRootsUnproven`.
- Advance pagination past durably held graphs and resume their records without
  relying on a peer to list them again. Three consecutive empty deadline cuts
  turn a retry record into a deliberate hold. Held records survive age cleanup;
  failed partial walks retain a root to retry. Report `cursor_held_by`.
- Reject expired UHRP crawl answers before submission and count
  `crawlExpiredRefused`. Direct submission retains its admission policy.
- Add `GET /admin/proof-probe?txid=<hex>` with rung requests, HTTP status,
  parsing and header verdicts, plus the stored BEEF's own-proof presence.
- **DEPLOYMENT NOTE:** No new variable, dependency pin or migration. The probe
  requires the admin bearer and writes no data. Explorer sources remain opt-in.
  The keeper sets both workspace versions and internal floors for release.

## [0.1.6] - 2026-10-14

- GASP skips expired UHRP roots before proof hydration, advances their cursor,
  and counts `gaspExpiredRefused`. Resumed roots and expired siblings follow
  the same sync rule; direct submission retains the reference admission rule.
- Courier attempts share a per-run transaction memo across output, ancestry
  and exhaustive paths. Faults and interrupted attempts remain retryable;
  a partial unmined hint never becomes an exhaustive negative.
- GASP has a separate 60-attempt proof allowance. Completion keeps its default
  courier budget. Every proof still requires header verification.
- Peer crawls query bare UHRP hashes from at most 16 local live content keys.
  GASP enumerates unfamiliar content. A peer's HTTP 400 includes the request
  shape and is logged once per peer, service and shape version, using D1.
- **DEPLOYMENT NOTE:** Nothing changes for operators. No new configuration,
  dependency pin or schema migration. Explorer sources stay opt-in. The keeper
  sets both workspace versions for the release.

## [0.1.5] - 2026-10-13

- **DEPLOYMENT CHANGE: public explorer rungs are OFF unless named in `PROOF_SOURCES=arcade,bananablocks,woc,bitails`. LOW and Zanaadu must set this var to retain the previous explorer behavior. The stack leaves it unset.** `ARCADE_URL` and `WOC_API_KEY` only configure enabled rungs. Proof, raw-ancestor, spend-hint, retirement, conflict and rebroadcast probes follow this setting.
- Hold admitted outputs without their own verified proof after the shared 24-hour observation window. Lookup and UHRP SQL omit held rows, keep the BEEF as stored, and bound each result read to 1,000 outpoints. Admission verification is unchanged.
- Retry up to 20 held outputs against their configured or SHIP-discovered topic peers in a 30-second tick slot, with five seconds per node request. Verify each BUMP against headers, stitch it into stored BEEF, and restore lookup visibility. Report `heldByWindow`, `peerProofRequests` and `peerProofsLanded` on invariants.
- Retire a held transaction as `expired-unproven` when every indexed output is an expired UHRP advert. Keep live, permanent and non-UHRP siblings. Report the live `retiredExpiredUnprovenTotal` separately from structurally unprovable LOW rows.
- Use the existing watch observation stamp, falling back to transaction creation time; watch enrollment retains that creation time. No schema, SDK pin or package version change in this lane.
- The Arcade reorg feed also requires the `arcade` source. LOW advert spend probes require both `woc` and `bitails` for independent corroboration; their D1 expiry reaper still runs. A peer BUMP with an unmarked subject hash is attached to that verified subject before the proven flag moves.
- Share the maintenance tick between cron and the `TickAlarm` Durable Object, with a D1 lease, bounded execution and source activity on `/health/invariants.tick`. The alarm re-arms after failed ticks; the cron revives a dormant alarm. Authenticated operators can use `POST /admin/tick/arm` and `GET /admin/tick/status`.
- Deployment configs must add the `TICK_ALARM` binding for class `TickAlarm` and a migration with `new_sqlite_classes = ["TickAlarm"]` (choose an unused migration tag). The engine's example uses tag `v1`; the stack keeper, LOW and Zanaadu own their deploy configs. Without the binding, cron still runs and logs the skipped arm. Arm after deploying, then verify both source counters and the next alarm.
- D1 adds a transient lease, a one-day activity history and two nullable heartbeat fields. Existing proof-completion counters keep their meaning. Rollback may leave these additive tables and columns in place. Workspace versions remain for the keeper's release commit.
- Carries the E649 work landed on `main` after 0.1.4 (bsv-low #649, LOW's captain): a background flush's withheld pot and hop notes parked in D1 and drained by the shared tick and by `/admin/complete-proofs` (migrations 222 to 231; the tick lane's are 232 to 236), the conflict pass persisting each candidate's counts, the eviction ledger served on the app layer's `/utxo-status`.

## [0.1.4] - 2026-10-13

- Request GASP pages of 100 outputs under the 30-second peer budget and persist only completed scores below every failed, deferred or unfinished output. Unordered pages, score ties, responder clamping and deadline resumes retain the existing gap guards. Reference overlay-services@480d77a uses 10,000 at `src/Engine.ts:29,895` through `src/GASP/OverlayGASPRemote.ts`; the smaller engine page bounds reply work on Workers.
- Filter GASP targets to registered deployment managers after topic suffix rekeying, with one warning per skipped topic per isolate. Unregistered topics spend no sync slots.
- Hydrate proofless GASP roots through the existing proof-only courier API without a redundant raw fetch. Keep graph anchor verification before admission, including resumed graphs, and enable the engine's header tracker from the CHAINTRACKS binding even without a URL variable. Give transaction proof completion an early 30-second slot and a 20-candidate page, preserving half the courier budget for GASP roots; record its heartbeat before later network maintenance.
- Discover SHIP peers from the local index, the four configured SLAP trackers, and bounded SLAP-advertised `ls_ship` providers. An injected platform lookup client keeps HTTP out of the engine; the Worker bounds each lookup and response read to five seconds. Provider discovery is shared across topics in each tick, with four additional lookup hosts allowed; advertised sync peers are not capped.
- Run `tm_uhrp` in SHIP mode while retaining its bootstrap peer in the discovered union, ahead of tracker imports that could consume the tick. Normalize and deduplicate origins across local, remote and bootstrap answers, exclude our own origin, and preserve independent answers when a tracker fails. Topic suffixes retain every configured target.
- Reference: overlay-services@480d77a `src/Engine.ts:105-108,839-876`; ts-stack@edf6e03 `packages/sdk/src/overlay-tools/LookupResolver.ts:216-223,248,1976`. The reference defaults topics to SHIP and resolves `ls_ship` through SLAP advertisements before synchronizing with the returned domains.
- Align both workspace versions and compatible internal dependency floors to 0.1.4 under RELEASING.md rule 4. Both bsv-rs lock resolutions remain 0.5.0; no SDK pin or stored-data migration changes.

## [0.1.3] - 2026-10-12

- Index admitted UHRP adverts with the reference's ce00 prefix and bare Base58Check URL. Normalize optional UHRP query schemes in memory and D1. Five storage golden vectors prove admission and lookup parity.
- Remove the obsolete 0x01-to-hex lookup fallback. Storage accepts legacy input but emits canonical adverts; no current producer requires that fallback. Historical 0x01/hex rows need bounded migration or re-advertisement before canonical lookup; this patch does not rewrite persisted rows.
- Align both workspaces and internal package dependencies to 0.1.3 per RELEASING.md rule 4. The keeper lands this after the 0.1.2 release.

## [0.1.2] - 2026-10-12

- Give hand-made coinbase fixtures lone-leaf proofs and ordinary funding fixtures two-leaf proofs with real synthetic parents under bsv-rs 0.5.0's mining checks; no door rule changed.

- Charge the stream's 32-byte SDK `OutputRef` at 96 bytes per output including growing-buffer slack (was 72); the size-derived guard stays intact. Repair synthetic unproven-coinbase fixtures and refresh the exact lock-version snapshot without changing the Worker health shape or test assertions.

- Extend the structure-only verdict match for SDK 0.5.0's contextual decline; this mode disables spend/context checks, so that variant is unreachable here. Byte-level mining checks remain enforced.

- Align the two Workers on exact `bsv-middleware-cloudflare =0.6.0` (core 0.3.0), whose SDK requirement is 0.5.0; 0.5.1 requires SDK 0.4 and would leave two SDK types in the Workers lock.

- Declare `bsv-rs = "0.5.0"` by caret in the published libraries. The update loop can deliver compatible SDK patches to consumers without another library release; deployables keep their exact pins and committed locks.
- Resolve bsv-rs 0.5.0, including its streaming mining checks. Stored BEEF and old BSC1 cursors require the SDK's revalidation or restart rules; no stored-data migration is performed here.
- Both shared workspace tables carry the caret and both locks pin the exact resolution: caret in the manifests, the lock the pin. The five published crates and their internal dependency floors move to 0.1.2.

## 0.1.1

- [#17](https://github.com/Calhooon/bsv-overlay-cloudflare/pull/17): Replace four-crate parity claims with the published engine line and refresh the README.
- [#18](https://github.com/Calhooon/bsv-overlay-cloudflare/pull/18): Distinguish terminal mempool races, reserve network_seen for broadcaster witnesses, and converge readmitted pots on confirmed competitors (LOW #602).
- [#19](https://github.com/Calhooon/bsv-overlay-cloudflare/pull/19): Record the confirmed competitor before conflict eviction, recognize unconfirmed mempool bodies, reuse verified spender bytes, preserve the released hop, and bound the spender memo (LOW #605 and #606).

## Unreleased: health build metadata (L2-74)

- Both deployable Workers serve Zanaadu-shaped `build` metadata on every health route: engine and deployer revisions, dirty status, UTC build time, and exact workers-lock crate versions. Duplicate package entries fail the build; `BUILD_LIB_REV` overrides the deployer revision. Existing health checks and the dashboard version are unchanged.

## 0.1.0 (prepared, unpublished)

- bsv-rs 0.4.5 in both workspaces: the lone leaf at offset 0 only; the LOCAL work bound; no behavior change under the defaults.

- Registry packages for `bsv-overlay-engine`, `bsv-overlay-discovery`,
  `bsv-low-proof-replay`, `bsv-worker-build-info` and `bsv-overlay-cloudflare`, in that dependency order.
- Engine behavior is the e592 release at `engine-e592-2026-10-10`.
- Includes #74's Worker build object; its shared capture crate is packaged once
  for both Workers. LOW's deployable app layer remains unpublished.
- Crate metadata, scoped package contents and a tag-driven trusted publishing
  workflow. Cross-crate engine tests now live in an unpublished test workspace
  member to remove a publication cycle without changing their assertions.

## Unreleased: the workers on bsv-middleware-cloudflare 0.5.1, the bsv-rs 0.3 bridge gone, the Arcade vector at the toolbox 0.7.4's bytes, LOW's N3, N4, N5 and L1 (align-engine-050, 2026-10-10)

The four findings are LOW's, in their own words at bsv-low's `docs/audit/E585-land2-lens-2026-10-10.md`
(the E585 land2 lens over `54dbb16`).

- **bsv-middleware-cloudflare 0.5.1** (`=0.5.1` in `overlay-cloudflare` and `low-app-layer`, was `=0.4.1`;
  with `bsv-middleware-core` 0.2.1, both on bsv-rs 0.4; the lane pinned 0.5.0 and the captain took 0.5.1 the
  hour it published: bsv-rs 0.4.1 as the floor, a transaction with no input the reader's `NoInputs` word through
  `PaymentVerifyError::Unverifiable`, the refusal class unchanged, the 22 vectors passing unchanged). The API moves of its CHANGELOG this workspace meets:
  `WorkerStorageClient::new` takes bsv-rs 0.4's `ProtoWallet`. The payment verdict's move
  (`PaymentVerifyError::Unverifiable { reason }`; `BadTransaction`, `MissingOutput`, `BadBeef` gone) touches no
  call site here; `low-app-layer` compiled unchanged.
- **The bridge gone.** `bsv-rs-03` (the bsv-rs 0.3.35 dependency that built the one wallet 0.4.1 took) leaves
  `overlay-cloudflare`; `make_storage_client` hands 0.5.1's `WorkerStorageClient::new` a `ProtoWallet` built from
  the admin key as held (the workspace bsv-rs 0.4.3): no conversion, no refusal. The workers' lock holds one
  bsv-rs (`cargo tree -d`: no duplicate `bsv-*` crate in either workspace). New test: the storage client's wallet
  is the admin key, never the anonymous wallet.
- **The Arcade status vector** (`crates/overlay-discovery/vectors/arcade_status_verdicts.json`) is
  bsv-wallet-toolbox-rs 0.7.4's file byte for byte (tag `v0.7.4`, main `623f890`; the same bytes at
  bsv-wallet-cli main `636c6dd`; sha256 `80d2ac72112d…`, pinned whole by
  `the_vector_is_the_toolbox_0_7_4_bytes`; the rule is `cmp`). What moved from the engine's copy at `54dbb16`
  (`7bf85a94cd0b…`): the `toolbox_push` expects of four cases and the `outcomes` block; no `engine_*` field.
- **N3, the settled-jobs sweep.** `JOB_DELETE_SQL` was unconditional and the sweep released the bytes before the
  delete: a re-presentation of the same submission landing between the sweep's select and its delete (bytes
  re-put, row upserted to `queued`) lost both, the job's message found no row and the 202's poll answered 404.
  Now `DELETE ... WHERE reference = ?1 AND state IN ('done','failed') AND updated_at < ?2 RETURNING at_rest`,
  the row first, the bytes released only for a row that came back.
- **N4, the deferred job's ack, as a bound.** The pin's sentence that a deferred EF job's message never rides the
  platform's retries or the dead letters held only when `run_job` returns. `run_job`'s doc states the bound: a
  run that kills the isolate never reaches the ack; the platform redelivers (`max_retries` 3, no `retry_delay`); a
  redelivery inside `JOB_RESUME_AFTER_MS` of the take is acked untaken (the live-run guard), a later one is a
  `JOB_TAKE` of the five `JOB_ATTEMPTS`; after `max_retries` the message dead-letters as an `unparsed:` fault
  letter counted against the 2,000, whose re-drive takes the `ef_job` branch again. No code.
- **N5, the deferred bytes on the health figure.** A pass over `ef-deferred/` on the tick (`ef_sweep_pass`, its
  own 30 s race, 200 objects a pass from its own key at rest in `ef_deferred_sweep`, migration 189) counts the
  objects and bytes as the door's pass counts `atRest`; `/health/invariants.queue.r2.efDeferred` renders that
  count (`atRest`, `round`, `lastPassAt`) beside `atRest`, never from a listing at the health call.
- **L1 (a), the deferred put's digest.** The R2 put of `ef-deferred/<reference>` hands R2 the sha256 of the
  stored stream through the put's checksum option, as door 3's put does, and the `touched` stamp: a corrupted
  upload is refused at the put. (The reference hashes the framed submission, topics included, so it is not the
  object's digest.)
- **L1 (b), the rowless bytes.** The pass over `ef-deferred/` deletes an object no `ef_deferred_jobs` row names
  once it is older than `JOB_KEEP_MS` (seven days) by its age stamp, each read again before its delete, at most
  50 a pass: bytes whose row was never written, or whose release faulted after N3's delete. Limit, stated: a
  re-presentation whose put lands between that read and the delete loses its bytes (door 3's window); its run
  fails and the caller re-presents.
- **The engine's version** is unchanged.

## Unreleased: a corroboration of any number of legs is read one leg at a time, never refused for its count (NL-6d, 2026-10-10)

The posture, the charter's (bsv-stack-lean `docs/charters/beef-of-any-size.md`,
issue #60): **never a count refusal of what the network accepts; where one
request cannot finish the work, it is deferred and resumed, never restarted.**

- **The leg cap is gone.** The #267 ancestry-primed corroboration refused a
  batch of more than 32 EF legs before any submit (`MAX_CORROBORATION_LEGS`,
  `broadcaster.rs`): inconclusive, 502, nothing admitted; a job the NL-6c
  deferral had queued answered the same 502 on each run and ended `failed`
  after five. The constant and its refusal are gone.
- **One leg at a time, in windows.** The corroboration posts each ancestor to
  the corroborating host in ancestry order from a cursor, at most
  `IN_REQUEST_CORROBORATION_LEGS` (32, the #267 sizing of a request's serial
  POSTs, now a routing number) in the request and `RUN_CORROBORATION_LEGS`
  (256) in each consumer run. Only the subject's verdict after every ancestor
  was primed decides; a walk that pauses never posts the deciding attempt, so a
  partial corroboration cannot admit.
- **Deferred past the window, resumed from the leg reached.** A walk with legs
  left in the request is deferred as NL-6c defers: 202 with a reference and the
  poll path, the body naming `legsFrom` and the leg budget. In a run it answers
  202 `{resumeAt}`; the consumer records the cursor (`ef_deferred_jobs.legs_from`,
  migration 179, forward only), clears the run's attempt (a run that advanced
  is no failed run) and hands the job straight back to the queue. The poll
  serves `legsFrom`. A run resumed mid-walk does not push the #413
  dual-broadcast legs again.
- **A switch for the route tier:** `CORROBORATOR_URL` routes both corroborating
  hosts (TAAL, then GorillaPool) to one base, so the CI witness posts nothing
  to a real host. Unset in production: the hosts are as before.
- **The witness** (`tools/lane-nl6d`, a leg of `make ci-route` on the NL-6c
  worker): 33 legs answered 200 in the request; 1,000 legs answered 202, done
  200 after the request and four runs, each of the 999 ancestors posted once;
  40 legs past the byte budget: every ancestor once and the subject accepted.
  Red at the witness commit: 502 for 33 and 1,000 legs, the deferred job's
  run 502 again.
- **The ceilings not routed past, named.** One leg is one POST: an ancestor the
  corroborating host cannot answer inside one invocation is the grain this does
  not divide. The EF batch is still held whole in memory (NL-6c's ceiling: one
  isolate, 128 MB). After the corroboration, an admission the engine's landing
  guard calls "not now" (an unproven chain deeper than its 16 predecessor
  reads) is replayed through the mutation queue with its bytes in the message;
  a BEEF over `QUEUE_BEEF_SIZE_LIMIT` (90,000 B) cannot be queued and the arm
  answers 502 "admission not durable", in the request and on every run of a
  deferred job. That bound is the S2 replay's, not the count's; it is left as
  found. So is the rebroadcast backstop's own leg cap (`REBROADCAST_MAX_LEGS`,
  32), a skip, not an answer to a caller.
- **The cost, stated:** the corroborating work is linear in the legs handed in,
  and past the request's window it runs on the queue: a body of N unproven legs
  costs about N corroborator POSTs and N / 256 consumer runs, each re-running
  the ladder up to the corroboration. #267 bounded that work by refusing; the
  posture bounds it by the bytes the caller sent.

## Unreleased: bsv-rs 0.4.3; a transaction with no output is invalid bytes (NL-6f, 2026-10-10)

- **bsv-rs #59.** Both workspaces pin bsv-rs **0.4.3** (the workers' lock keeps
  0.3.35 for the middleware bridge). The reader, and with it every door of this
  workspace that reads a BEEF (`read_beef`, `fold_beef`, `parse_beef`,
  `transaction_from_beef`, the census), refuses a transaction with no output as
  `invalid BEEF at byte <offset>: NoOutputs`, at the transaction's first byte,
  as it refuses one with no input since 0.4.2. `Beef::verify_valid` and
  `Transaction::verify` refuse both shapes too, as the TypeScript reference's
  `Transaction.verify` does.
- **The one fixture it moved:** the census cell
  `a_poisoned_subject_sort_is_uneval_never_a_green` built its real subject with
  two inputs and no output, so the census answered `Parse` before the EF step
  the cell is about. The subject now pays one output and the verdict is
  `SubjectEf` again. No other test moved.

## Unreleased: bsv-rs 0.4.2; the SPV walk is linear in a BUMP's leaves (NL-6e, 2026-10-10)

The no-limits program's replay (bsv-stack-lean NL-8) named two findings at the
engine; both close here.

- **W6, a transaction with no input.** Both workspaces pin bsv-rs **0.4.2** (the
  workers' lock keeps 0.3.35 for the middleware bridge). Every door
  (`read_beef`, `fold_beef`, `parse_beef` at each of the ten doors,
  `transaction_from_beef`) refuses a transaction with no input as
  `invalid BEEF at byte <offset>: NoInputs`, at the transaction's first byte;
  discovery's `pot_beef_has_proof` no longer reads a proven transaction with no
  input as proven. At 0.4.0 all of them read the three no-input rows.
- **W1, the walk's time.** The escape hatch's structural walk
  (`verify_scripts` false) is the streaming reader's structure check,
  `beef_limits::structure_roots` (bsv-rs 0.4.2 `verify_stream_structure`): one
  element in hand, each BUMP walked once, each distinct height and root asked of
  the tracker after. It was `Beef::verify_valid`, whose root check at 0.4.0
  walked a BUMP once per leaf. The script walk (the default, and the script
  door's budgeted walk) computes and asks each BUMP's root once; it did so per
  proven transaction. Measured at the entry (`verify_spv_like_the_reference`,
  release): one BUMP of 4,096 and 8,192 leaves 45.9 s and 157.5 s before,
  0.006 s and 0.012 s now; 4,096 and 8,192 proven parents in one BUMP under the
  script walk 41.0 s and 127.6 s before, 0.088 s and 0.174 s now.
- **What the structural walk now answers otherwise than at 0.4.0:** it refuses
  an input naming a transaction written after it (the reader reads the wire's
  order; the in-memory check sorted first), and an atomic BEEF whose subject
  is not its last transaction or that carries a transaction its subject does
  not descend from; it accepts a txid-only entry a BUMP of the BEEF proves,
  where it refused every txid-only entry. Each refusal names the offset and
  the kind.
- **For callers of bsv-rs through this workspace:** 0.4.2's `Beef::from_binary`
  refuses a byte after the frame, and `verify_valid`'s `allow_txid_only`
  decides nothing (bsv-rs's CHANGELOG). Test fixtures that built a
  transaction with no input now spend an outpoint of the all-zero txid; the
  pinned digests they feed were re-frozen on main and on the bump alike. The
  census's parity fixture (the TS client's, regenerated from the bsv-low
  checkout) still carries a funded parent with no input, which the census now
  refuses at the parse; its emitter gives every source an input for the next
  regeneration.

## Unreleased: the EF work bound is a deferral, not a refusal (NL-6c, 2026-10-09)

The posture, the same charter's: **a valid submission is never refused for its
size; where the platform has a bound (here one request's CPU slice) the design
routes around it, with the bytes at rest and the remaining work resumable.**

- **The 429 is gone.** The broadcast-gated arm of `/submit` answered 429 "EF
  too large ... retry via fallback" when the subject's Extended Format passed
  256 KiB or the batch's passed 2 MiB (`MAX_SUBJECT_EF_BYTES`,
  `MAX_BATCH_EF_BYTES`, `subject_ef_over_cap` in `routes.rs`, #211/#209). All
  three are gone.
- **A work budget, routed past.** The request keeps a budget of the same two
  numbers (`ef_deferred::IN_REQUEST_SUBJECT_EF_BYTES`,
  `IN_REQUEST_BATCH_EF_BYTES`). Work within it is done in the request and
  answered as before. Past it the submission's bytes go to rest (R2 under
  `ef-deferred/` when the `BEEF_BLOBS` binding exists, else D1 in chunks of
  1,000,000 bytes, under D1's 2,000,000-byte row), the mutation queue carries
  the job's reference (never the bytes, so the queue's 128 KB message is no
  bound), and the caller is answered **202** with
  `{"accepted": true, "deferred": true, "reference", "poll", "subjectTxid",
  "work", "budget"}` and a `Location` header.
- **The queue consumer finishes the work** by running the same arm (the
  route's body is now `submit_parts`, under `WorkBudget::Resumed`), and the
  job keeps the arm's answer: **`GET /submit-deferred/<reference>`** serves
  `{state: queued | running | done | failed, attempts, answer: {status,
  body}}`, where `body` is the STEAK or the refusal the request would have
  answered. A run that does not settle (the invocation ended, a 5xx or a 429
  answer) is handed back to the queue by the cron after 10 quiet minutes, up
  to 5 runs; a settled job and its bytes are swept after 7 days. The same
  submission sent again while its job is open names the same reference.
- **The ceiling not routed past, named:** the request still reads its body
  whole and converts it to EF before it knows the work's size, and the
  consumer holds the bytes whole to run the arm; one submission is bounded by
  one isolate's memory (128 MB) and the plan's request-body limit (100 MB on
  the Free and Pro plans). Resumption is at the job's grain: a step that
  cannot finish in one consumer invocation fails its 5 runs and the job ends
  `failed` with its last answer.
- **For clients:** a broadcast-gated submit can now answer 202 instead of 200.
  A 202 body is not a STEAK; poll the reference. Nothing that answered 200
  before answers otherwise.
- **For operators:** migrations 175 to 178 (`ef_deferred_jobs`, its state
  index, `ef_deferred_chunks`), applied on boot. The cron (`*/15`) is the
  hand-back; with no cron a job whose first run does not settle waits.
  `DUAL_BROADCAST=off` turns off the post-response TAAL/GorillaPool push (for
  a worker whose broadcaster is a fixture; unset, it is on).
- **The census** no longer counts a body past the budget as `would-fail`; its
  `efOverCap` reason is no longer produced and its counter stays served.
- **The witness:** `tools/lane-nl6c/ef_work_bound_ci.mjs` in `make ci-route`
  (its own worker at `LANE_BASE+11`, a fixture Arcade at `+12`, nothing sent
  to a real host): a 300,140-byte body over the subject budget and a
  2,200,282-byte body over the batch budget, each 202 with a reference that
  reaches `done` with the arm's 200 after the consumer asked the broadcaster.

## Unreleased: a BEEF of any size (NL-6, 2026-10-09)

The posture, from the charter "a BEEF of any size" (bsv-stack-lean
`docs/charters/beef-of-any-size.md`; the Lean definition is
`lean/BeefOfAnySize.lean` there): **a valid BEEF is never refused for its size
or its counts. A refusal is for invalid bytes only, and names them: the offset
of the byte and the kind.** This reverses the verdict by size that P0-5f put
on the engine's doors; what P0-5f fixed underneath (the linear BUMP walk, the
linear parse) stays, in bsv-rs.

- **bsv-rs 0.4.0** in both workspaces. The workers' lock also holds bsv-rs
  0.3.35, because bsv-middleware-cloudflare 0.4.1 and bsv-middleware-core
  0.1.0 are built on it; the `bsv-rs-03` dependency of `overlay-cloudflare`
  bridges the one value that crosses (the wallet handed to
  `WorkerStorageClient` in `wallet/client.rs`, built from the admin key's 32
  bytes). It leaves when the middleware moves to 0.4.
- **`overlay_engine::beef_limits` is the streaming door.** It keeps its name
  and its constants as names; no function in it refuses a BEEF by size or
  count. `fold_beef` reads any `std::io::Read` through bsv-rs 0.4.0's
  `BeefStream`, one element in hand; `read_beef`, `has_proof`, `own_proof`
  and `own_bump` fold over held bytes; `parse_beef` and
  `transaction_from_beef` run the same door and then build the in-memory
  `Beef` for a caller that merges, links, sorts or re-serializes one. A
  refusal reads `invalid BEEF at byte <offset>: <kind and its data>`.
  `is_limit_breach` answers `false` and stays exported for its callers.
- **Refusals that are gone:** `/submit`'s 413 over 10,000,000 bytes; the 512
  transaction and 512 BUMP counts at every door; the byte budget of every
  `*_BEEF_LIMITS` (the 10 MB doors, the census's 2 MiB and the queue's 90 KB
  as the module applied them); the base64 length bound of the queue's and
  the dead letter's reader; the byte bound on a stored funding body; the
  4,095-byte bound on a proof read back from a store or handed by a GASP
  peer (`proof_from_hex`).
- **What is stricter, by the same rule:** the door is bsv-rs 0.4.0's
  streaming decoder, which checks the whole frame and each BUMP's own
  agreement (a byte after the frame, a tree height of 0 or over 64, nodes
  that disagree, a missing sibling), each refused as invalid bytes with an
  offset. The in-memory parser read a body with a byte after its frame (the
  witness's `TrailingBytes` shape); such a body is refused now, at every
  door, stored rows included. No stored corpus was measured against the
  decoder by this change.
- **What stays, and why:** `COURIER_PROOF_MAX_BYTES` and
  `PUSH_PROOF_MAX_BYTES` (an 8 KiB JSON hex field of a courier's wire, not a
  BEEF); the ARC callback's 1 MiB JSON body (not a BEEF). bsv-low #585 owns
  and re-wires four doors after this change: the script door's byte budget,
  the census's `MAX_CENSUS_EVAL_BYTES`, the queue producer's
  `QUEUE_BEEF_SIZE_LIMIT` and the deferred-graph record.
- **What does not stream yet, said plainly:** the Worker reads a request
  body whole and D1 holds a BEEF in a row; the doors stream over the held
  value. The Worker has no R2 binding. The sites that take one are named in
  the code (`routes.rs` `/submit`, `d1_storage.rs` `insert_output` and
  `update_transaction_beef`, `queue.rs` `decode_beef_b64`); the binding and
  the buckets `low-overlay-beefs-beta` and `low-overlay-beefs` arrive with
  bsv-low #585 door 3.
- **Witnesses:** `crates/overlay-engine/tests/beef_doors.rs` and its
  siblings in `overlay-discovery`, `overlay-cloudflare` and `low-app-layer`
  (P0-5f's, inverted); `tools/lane-nl6/submit_any_size_ci.mjs` in
  `make ci-route`.

Nothing is deployed by this change.
