## Submit verification (reference parity)

`Engine::submit` verifies the subject transaction the way the reference does
(`overlay-express` `Engine.submit`: `await tx.verify(this.chainTracker)`,
ts-sdk `Transaction.verify`) in every mode except `historical-tx-no-spv`
(that mode exists for GASP `finalizeGraph`, whose graphs `validateGraphAnchor`
already verified). Since 2026-09-08 the walk is
`bsv_rs::transaction::Transaction::verify` (`engine.rs`
`verify_spv_like_the_reference`): a transaction WITH a merkle path has its
root checked against the engine's `ChainTracker` and is then trusted; one
WITHOUT has EVERY input's unlocking script EXECUTED against its source output
(`bsv_rs::script::Spend`, OP_PUSH_TX-aware, ts-sdk `Spend` flags) and its
sources walked in turn. With NO chain tracker the walk is the reference's
`tx.verify('scripts only')`: roots are accepted unchecked, scripts still run.
The engine adds the one rule of the reference's walk that bsv-rs omits: an
unproven transaction may not create satoshis (`outputTotal > inputTotal`).

Before 2026-09-08 this was a divergence: a tracker-less engine checked
nothing, a tracker-ful one checked BEEF structure plus roots only
(`Beef::verify_valid`), and no script was ever executed, so an invalid spend
that no broadcaster had yet refused (or one arriving as `historical-tx`)
was admitted on structure alone.

Failures are classified so an operator can tell a bad SPEND from a bad PROOF:
`EngineError::ScriptVerificationFailed { subject_txid, input_index, reason }`
(the interpreter refused that input; `reason` is its own message) versus
`EngineError::SpvError` (bad or unverifiable proof, missing source, chain
tracker fault, the value rule). Both answer 400 on `/submit`.

**The coinbase's maturity** (lane COINBASE-100; the rule of the public advisory GHSA-grrj-gwrr-v7r3, as the reference has it at its head, ts-stack `57c5f130` `MerklePath.ts:510-520`, and bsv-rs 0.8.14, the advisory's patched version). The engine's walk checks the reached roots itself (`check_reached_roots`), never through bsv-rs's `Transaction::verify`, so the depth is applied there (`engine::coinbase_maturity`), and only AFTER the path's root was accepted (COINBASE-100-FOLD): each BUMP's root is computed and asked of the tracker first (a repeat of a BUMP was accepted at its first transaction), and the depth is asked only of a path whose root the tracker accepted, so a root the tracker REFUSES is the bad-proof refusal, whatever its offset or height (a height the tracker cannot answer for is a fault, and a fault is held, as before), never the maturity words; then a proven transaction whose txid sits at level-0 offset 0 of its merkle path is refused unless `block_height + 100 <= current_height` (a proof at height H fails at tip H + 99 and passes at H + 100; any other offset asks nothing). It applies to every proven transaction the walk reached, the subject included when it is proven (as the reference's walk, whose queue starts at the subject), to the proven sources a BREACHED walk read (both policies), and, on the structural escape hatch (`verify_spv_structurally`, which checks every root of the body), to every proven transaction of the body. The tracker's height (`ChainTracker::current_height`; on the Worker the verified header tip, 30 s memo) is read at most once per walk and only when an offset-0 proof whose root was accepted is reached: a walk that reaches none (or whose only offset-0 path has a refused root) makes no new call. The verdict is `EngineError::SpvError` beginning `Coinbase maturity:`, naming the transaction, the proof's block, the tip, the 100 and the tip at which it passes; a fault of the height read is an `SpvError` ("Chain tracker error reading the current height ..."), never a pass. With NO chain tracker the roots are accepted unchecked and the depth is not asked either (`'scripts only'`, the reference's `scriptsOnly` arm); `historical-tx-no-spv` runs no walk and so asks neither; and the gated door (`Engine::verify_scripts_only`) asks no tracker, so it applies no depth: the network judges there. At the GASP anchor a graph refused for the maturity ALONE (`engine::is_coinbase_immature`) is `GASPError::AnchorUnavailable` (the UTXO fails, the gap guard asks again), where the reference discards it and moves the cursor: the same bytes pass once the coinbase is 100 deep, so a refusal would lose the graph for good; the cost is that peer's cursor held below the UTXO for at most 100 blocks from the coinbase's (about 17 hours), and a peer whose only new work is such a graph is counted yieldless meanwhile, under the existing yieldless bounds (the doc of `validate_graph_anchor`). A path whose root the tracker REFUSES is REFUSED there, its cursor moving past it, whatever its offset or height, because its root is asked first; a height the tracker cannot answer for is a fault, and a fault is held, as before (the Worker's tracker answers a height chaintracks does not serve with a fault, so a path claiming such a height is held for as long as that height is unserved, as on `e4a902d4`). THE PROOF-COMPLETION ROADS, a difference on purpose: `Engine::handle_new_merkle_proof` (the provider's callback, the scheduled completion) and `land_peer_proof` mark a stored output proven by a verified path at ANY depth, where the reference's `handleNewMerkleProof` verifies through the same check as a submit and so waits 100 blocks for a coinbase. The latch records that a transaction is IN a block, which is true at depth 1; whether its outputs may be SPENT is judged where a spend is verified, and there the 100 blocks apply. So a stored coinbase output reads proven sooner here than at a reference host, and a spend of it is refused by both until the same block. Moved by the rule, each a fixture whose one-leaf proof sits at offset 0 under a mock tip fewer than 100 above it: the tip of `engine_walk_budget`'s `tracker_knowing` (now H + 100; `script_verification`'s moved at LOCK-0814), the lib's `budget_page_engine` (now 100 above its highest node), `nl6e`'s fan-in, and the two uhrp fixtures `cursor_018_*` and `copy_sync_expired_page_*` (their tip 10, now 110). Pins `cargo test -p bsv-overlay-engine --features memory-storage --test coinbase_maturity` (`cb100_a` one block short refused with the message, `cb100_b` at the boundary admitted, `cb100_c` another offset one block deep admitted and no height read, `cb100_d` two offset-0 proofs one height read, `cb100_e` a faulted height read refuses, `cb100_f` no tracker admitted, `cb100_g` a breached walk under `NetworkAccepted` applies it, `cb100_h` the structural hatch applies it, `cb100_i` the gated door unchanged; a, d, e, g, h RED on `e4a902d4`; the fold's `cb100f_a` a forged offset-0 path refused for its root at a claimed height above the tip, at it, inside the window and below it, on the walk and the hatch, no tip read, RED on `7136e560`: "refused for its root, not its depth: Coinbase maturity: .. block 801050 .. tip 800050"; `cb100f_b` a true young coinbase still the maturity refusal, one tip read; `cb100f_c` a coinbase's proof completed at depth 3 latches, its unproven spend at that tip is the maturity refusal and admitted at the boundary). Both `tracker_knowing_nothing` fixtures are back at H + 10 (the fold): their bad-root pins (`a_wrong_merkle_root_is_an_spv_error_not_a_script_error`, `e592_q8_3`) fail for the bad root, RED on `7136e560` with the maturity words. And `-p overlay-integration-tests --test gasp_topic_manager cb100` (the graph held at tip 203, admitted at 204; RED on `e4a902d4`: "nothing admitted"; the fold's `cb100f_anchor_a_forged_offset_0_proof_is_refused_at_any_height`, claimed heights 500, 150 and 50 under tip 203, each discarded and counted, the cursor at 1, no tip read, RED on `7136e560`: "height 500: refused and counted, not held, left: 0 right: 1"; `cb100f_anchor_a_true_young_coinbase_is_still_held`, 3 deep, held, one tip read).

**A stored row is latched proven only by the proof verified for it** (lane COINBASE-100, Part B). When a proof for X completes (`Engine::handle_new_merkle_proof`, `land_peer_proof`), X's row latches `has_proof` and its height only when the stitch ATTACHED the verified path to X (`Engine::stitch_proof_attaching`: the path holds X's hash at level 0, flagged as a txid or not, what `compute_root(Some(txid))` accepts; one that does not hold X writes nothing), and every stored row that consumes an output of X has X's path stitched into its BEEF through `Storage::update_transaction_beef_keeping_proof` (a default method, `update_transaction_beef` for a backend with no proof flag; the D1 storage runs `UPDATE_TX_BEEF_KEEPING_PROOF_SQL`, the bytes alone, and `MemoryStorage` the same), so its own `has_proof` and height stay exactly as they were. Pins `--test proof_latch` (`cb100b_a` a consuming row with an unverified own bump keeps its flag and gains X's path, `cb100b_c` an unflagged leaf is attached and latched, `cb100b_d` a proof not holding the subject latches nothing, each RED on `e4a902d4`; `cb100b_b` the subject's own completion, a guard) and the worker's `--lib cb100b` (the shipped statements under real SQLite). A storage that WRAPS another must forward `update_transaction_beef_keeping_proof` to the inner one (a wrapper that takes the default reaches the inner backend's flag-setting write). THE ROWS LATCHED BEFORE THIS RULE, the operator's lever: `POST /internal/reorg {"fromHeight", "toHeight"}` (bearer `INTERNAL_TOKEN`) also re-verifies the PROVEN `transactions` rows of its window by each row's OWN stored bump (`reorg_sweep::handle_reorg_transactions`, the routine sweep's leg `reverify_transactions_window`, which by itself reaches only its last heights): a row whose own bump verifies stands; one whose own bump the header source refuses is un-proven exactly as the sweep un-proves it (`has_proof = 0`, bytes and anchor kept, the completion pass re-fetches, the `beef` owed event noted, counted `reorg_stale_tx_proofs_total`); a header fault changes nothing; a row whose bytes carry no own bump is counted `noBump` and left; a row with NO stored height (`proofHeight` NULL) is in no window and is not read by any call. Bounds: the route's own, at most `limit` rows a call for each leg (clamped to `REORG_DEMOTE_LIMIT`, 200), the leg answered under `transactions` {`scanned`, `standing`, `unproved`, `noBump`, `faults`, `errors`, `drained`, `nextCursor`} and resumed by passing `transactions.nextCursor` back as `transactionsCursor`; the two legs page apart, and a window is done when both say `drained`. Pin `--lib cb100_lever` (the shipped statements under real SQLite: a row latched from a bump that does not verify is un-proven and its bytes kept, six honest rows beside it stand, a row at another height and one with no stored height are not read, seven rows at three a call are three calls with each row judged once, a header fault changes nothing; the route's call by source) and `reorg_trigger_body_*` amended (the second cursor). The compound path's pin is `coinbase_maturity` `cb100f_d` (one BUMP proving a funding at offset 1 and one at offset 0, both input orders: the young offset-0 one refused in each, the tip read once; RED with the depth asked only where a BUMP's root is first accepted).

**A transaction of exactly 64 bytes is never trusted by a merkle path** (lane COINBASE-100, Part C, and its fold COINBASE-100-C-FOLD; CVE-2017-12842; the rule of the public advisory GHSA-jjhc-7hvh-c3hm, bsv-rs 0.8.15, as its `Transaction::verify` and its stream verifier apply it; the reference at its head, ts-stack `57c5f13055b555b83c1ef368fff3650abd21b6ef`, has no such rule: `Transaction.ts:1306-1311` takes a transaction with a `merklePath` as proven by `merklePath.verify` whatever its length). A merkle path proves that a 32-byte hash is in a block; a transaction whose serialization is exactly 64 bytes has the size of an inner node of the tree (two child hashes), so a path over a tree of another depth can carry its txid. THE RULE, at each site listed below: such a transaction is never trusted, served or latched as proven by a merkle path; it is judged as an UNPROVEN one (its input's source present, its spend verified); it is not a refusal of the length. The engine's walk is its own (it calls none of the SDK's verifiers; both locks hold 0.8.16 since LOCK-0816), so the rule is said here, ONE predicate: `beef_limits::is_ambiguous_merkle_leaf` (with `AMBIGUOUS_MERKLE_LEAF_LEN` 64, `hex_is_ambiguous_merkle_leaf` for hex, `entry_is_ambiguous_merkle_leaf` for a parsed BEEF entry, `tx_is_ambiguous_merkle_leaf` for a parsed transaction), public in `bsv-overlay-engine`, which both workers already depend on; every site below calls it, none spells the length. THE FALSE PROOF CLAIM, before the length rule and whatever the length (the fold): an entry that NAMES a BUMP which does not carry its txid at level 0 (a BUMP not in the BEEF, a BUMP index while no BUMP carries the txid, or another BUMP than the one that carries it) is the bad-proof refusal, `invalid merkle path for transaction <txid>: its entry names BUMP <n>, which does not carry its txid`: at the walk's read of the BEEF (`DoorIndex::read`) for the first two shapes, at `check_reached_roots` for a trusted entry and in the walk for a 64-byte entry (`script_door::misnamed_bump`) for the third, and in the structural hatch by its structure read, which refuses every such body first (bsv-rs 0.8.16, `TxidNotInBump`, `BumpIndexNamesNoBump`, at every length); every reader of a claim reads it AS THE BYTES CARRY IT (`script_door::ClaimAsWritten` on the stream, `BeefTx::bump_index_as_written` on a parsed `Beef`; since bsv-rs 0.8.16 the stream element and `bump_index` answer none for a 64-byte entry whatever it names: the 0.8.16 bullet under "bsv-rs 0.8.11"); the refusal is the walk's (`SpvError` on a submit; at the gated door the walk's `ScriptWalkInconclusive`, the network judges). WHO CAN MEET IT: the smallest transaction that parses is 60 bytes (one input and one output with empty scripts), 64 is one input and one output whose scripts total four bytes, so the parse does not hold the rule; no lock a topic manager of this workspace admits fits in four bytes, so such a transaction is an ancestor or a subject that admits nothing here (a consumer's manager may admit one). EACH SITE: (1) the walk (`script_door::walk_trusting`, so `Engine::submit` and its siblings in every walking mode, a carried predecessor's landing, the GASP anchor and the gated door's `verify_scripts_only`): `DoorIndex::path_trusted` is false for a txid a BUMP carries whose raw is 64 bytes, so the transaction is walked as unproven, never pushed as proven or as a proven source (no root is asked for it, no coin era is read from its BUMP), and the pre-pass descends it; with its source absent the walk's fault is `input 0 of transaction <txid> has no source transaction: transaction <txid> serializes to exactly 64 bytes, the size of a merkle inner node, so its merkle path is not taken as proof (CVE-2017-12842)`: `EngineError::SpvError` on a submit (the bad-proof refusal, 400), `ScriptWalkInconclusive` at the gated door (the request goes on, the network judges), and at the GASP anchor a REFUSAL (discarded and counted, the cursor moves); with its source carried and its spend valid it is admitted, the source's root the one asked. (2) `check_reached_roots`: a reached transaction of 64 bytes is `SpvError` (`invalid merkle path for transaction <txid>: ...` and the same words) before any root is computed; the walk reaches none, so this is the rule said where the roots are relied on. (3) The structural hatch (`verify_spv_structurally`, script switch off, a tracker held): a 64-byte transaction a BUMP carries must have every input name an EARLIER transaction of the BEEF (the wire's order, the stream reader's rule for an unproven transaction; the fold), else `SpvError` `BEEF structure refused: an input of transaction <txid> names no earlier transaction of the BEEF: ...` (on bsv-rs 0.8.15 and 0.8.16 the hatch's structure read, `beef_limits::structure_roots`, answers first for such a body, the same `SpvError` beginning `BEEF structure refused: invalid BEEF at byte <n>: InputNamesNoElement`, and the engine's own check stands behind it; `c64f_h` writes that body by hand in the wire's frame and takes either word); its depth is not asked (its path is not used); with no tracker the hatch checks nothing, as before. (4) `walk_cover` (the landing's trust set) descends it as the walk does. (5) The latches that read a row's OWN proof from its bytes: `beef_limits::own_bump_index` answers no proof for an entry whose raw is 64 bytes, and none for an entry whose named BUMP does not carry its txid at level 0 (an entry whose named BUMP does not carry its txid is proofless, whatever its length), so `has_proof`, `own_proof` and `own_bump` are "proofless" for it (the engine's completion fast path, `MemoryStorage`'s and the D1 storage's flag from the bytes, the pot store's `pot_beef_has_proof` and so `compact_pot_beef`'s `proof_verified`); `beef_limits::subject_from_beef` hands such a subject back with NO `merkle_path` (the app layer's `proof_of_held_beef` and tracker backfill, the GASPStorage node read `gasp_overlay::hydrate_gasp_node`). (6) `Engine::stitch_proof_attaching` (so `handle_new_merkle_proof`, `land_peer_proof` and the Worker's `/arc-ingest` and completion roads through them) attaches no path to a 64-byte transaction, in its own row or a consuming row: nothing written, nothing latched. (7) `ls_pot`'s `spend_confirmed_height`: a 64-byte spender is recorded unconfirmed. (8) The Worker's `assemble_unmined_beef`: a 64-byte ancestor is never closed by a proof (none is asked; its own sources are walked). (9) The app layer's belt (`owed_belt` `Ask::Spender`): no `proofmined:` latch for a 64-byte spender (its bytes are kept). (10) THE NODE THIS HOST SERVES (the fold): the engine's `/requestForeignGASPNode` answer (`provide_foreign_gasp_node`, `search_tx_tree`, and the batch `provide_foreign_gasp_nodes` through it) serves a 64-byte transaction of the stored tree with NO proof, as an unproven node (its peer then asks its inputs), never with the path the tree links to it. (11) THE PEER-SYNC WALK (the fold; `gasp.rs` `unprove_ambiguous_node`, called on every node the walk receives, the root's included after its hydration): a node whose raw is 64 bytes is never proven by the path a peer serves with it; its proof is dropped as it arrives, so the walk requests its inputs as an unproven node's (every input an SPV necessity, within the walk's budgets), the graph's assembly carries its sources and the anchor judges it by its scripts: an honest graph with a 64-byte proven ANCESTOR converges and finalizes, one whose 64-byte node's spend is invalid is refused at the anchor (the cursor moves), and a 64-byte ROOT whose input the peer cannot serve fails its UTXO as any unproven node's does (the cursor held below it). Stated: a deferred record saved by an earlier build that holds a 64-byte node with its proof is resumed as saved (its node is appended, its inputs were never pending), so its graph is refused at the anchor as before; a fresh walk of the same UTXO walks it. (12) The `/tx-any` Arcade leg for a txid the index holds (the app layer's `arcade_confirmation_look`, `txany::held_arcade_word`; the fold): a held raw of exactly 64 bytes is never served `confirmed` on Arcade's MINED path; Arcade's word is read as presence, `confirmed: false` (the hint tier). (13) The tracker host's word ingest (`tracker_host::runtime::event_held`; the fold): a held subject of exactly 64 bytes (`held_beef_is_ambiguous`, read from the held bytes by `held_proof`, a `proof` event included: one read of the held bytes it did not make before) steps no path as its evidence (pushed, held or re-asked; no re-ask is made), so its word stays at the hint tier (`seen` on a broadcaster's word), never `mined`. (14) The routine reorg sweep's and the operator's lever's transactions leg (`reorg_sweep::reverify_transactions_window_with`, so `POST /internal/reorg`; the fold): a proven row whose own entry is exactly 64 bytes and names a BUMP (`beef_limits::own_entry_names_ambiguous_proof`), latched before this rule, is un-proven by the statement a refuted bump takes (`TRANSACTION_UNPROVE_SQL`: bytes and anchor kept, the `beef` owed note), with no header question, counted apart (`ambiguous_unproved`; the lever's answer `transactions.ambiguousUnproved`, a new key, none renamed); a proven row whose own entry names a BUMP that does not carry its txid (`beef_limits::own_entry_names_proof_it_lacks`) is un-proven by the same statement and counted with the refuted bumps (`stale`, the answer's `unproved`), with no header question; a row whose own entry names no BUMP is `noBump` and left as it is. The pot leg (`reverify_pot_beefs_window_with`) unlatches a `pot_beefs` row of either shape (`stale`). The lever's 400 names `transactionsCursor`. (15) THE SPEND LATCHES, where the spender's bytes are held: the pushed proof's pot fan-out (`proof_fetcher::apply_pushed_proof_to_pot_stores`) reads the spender's `pot_beefs` row first, and for a spender whose stored entry is exactly 64 bytes (`beef_limits::held_entry_is_ambiguous_merkle_leaf`) confirms and re-anchors nothing on the path's word (`PushedPotSummary::spender_ambiguous`, counted `arc_ingest_ambiguous_spender_total`, served from 0); the spend chase (`complete_spend_confirmations`) reads the spender's stored BEEF, where it reads it for the verdict, before its latch, and confirms no row for a 64-byte spender; its displacement arm refuses a 64-byte binding raw; both are counted `SpendConfirmSummary::ambiguous_refused` (`ambiguous_refused=` on the tick's line, `spends_ambiguous_refused` on `/admin/complete-proofs`). (16) `/tx-any`'s external leg (the app layer): a raw of exactly 64 bytes a courier serves is never answered `confirmed`, on a courier's mined claim or on Arcade's MINED word; it is present, unconfirmed. (17) The app layer's served-BEEF rewrites (`compaction::compact_beef`, `beef_guard::strip_bumps`): a body holding a 64-byte entry that names a BUMP which does not carry its txid (`beef_limits::holds_ambiguous_false_claim`) is not compacted (the stored bytes pass through) and not served stripped (the guard refuses). And `Engine::gc_unreferenced_bumps` reads a BUMP index past the list as no BUMP; it and the strip read and remap every entry's index as the bytes carry it, a 64-byte entry's included, so neither writes a claim the bytes did not carry. WHERE ONLY A TXID AND A PATH ARE READ: `proof_fetcher::verify_bump_detailed` and the courier ladder's rungs (and the tracker `proof` frame a `Valid` emits, which the ingest above then judges against the held bytes), `/arc-ingest`'s own check of the pushed path (its bytes are read afterwards, rules 6 and 15), the pushed-proof fan-out for a spender with no `pot_beefs` row (or whose row's read faulted), the spend chase for a row whose spender's bytes it does not read (a row that carries its verdict, a `p2pkh` row), the pending watch (`admit_fast::confirm_spend_now_rows`), `reorg_sweep::reanchor_from_ladder` through the same fan-out, `rerequest_held_proofs`' check of a peer's path (its bytes are read afterwards in `land_peer_proof`, rule 6), and in the app layer `txany::mined_proof_matches` / `proof_mined_word` and the `/tx-any` external leg when no courier serves the raw. Those sites record that a TXID is in a block (a `spentConfirmed` flag, a `mined` word), the advisory's own residual for a hash-only door. THE BOUND: the txid there is a pointer this host wrote (`pot_records.spendingTxid`, by `ls_pot` after the engine's walk or by the discovery pass from a courier; a pointer the re-point on the broadcaster's word wrote (`repoint_arcade_named`) names a txid whose bytes were not read, and its confirmation rests on that word) or one a client asks about; the advisory's forged entry is the concatenation of two ground txids, so its serialized prevout is fixed by those bytes and cannot name a chosen outpoint (a second preimage): bytes that were read and found to consume an indexed outpoint are never such an entry; and a genuine 64-byte transaction that a true path proves is mined (a false path for it needs its bytes to be an inner node, which is the first case); no admission rests on those flags (a spend of the coin is judged by the walk, rule 1). `historical-tx-no-spv` runs no walk and checks no proof, so nothing is trusted BY a path there and the same body is admitted as before (the mode's contract, "The no-spv rule"). Moves no verdict for a transaction of any other length, except the false proof claim, which is refused at every length. Pins `cargo test -p bsv-overlay-engine --features memory-storage --test merkle_leaf_64` (`c64_r` a 64-byte transaction parses here, 60 the smallest; `c64_a` a proven 64-byte source refused, 63 and 65 admitted, both walking modes, the script switch on and off; `c64_b` a proven 64-byte subject the same; `c64_c` the no-spv mode as before; `c64_d` with its source supplied it is judged as unproven: admitted, the grandparent's root alone asked, and refused by the interpreter where its spend is invalid; `c64_e` the gated door inconclusive; `c64_f` a completed proof for a stored 64-byte transaction latches nothing; a, b, d, e, f RED on `d8174b27`, e.g. `scripts true, 64 bytes, CurrentTx: {"tm_test": AdmittanceInstructions { outputs_to_admit: [0], ..` and `nothing latched left: []`; the fold's `c64f_g` the false proof claim refused at 64 and 65 bytes in four shapes, sources absent and present, the script switch on and off, and the honest claim of the same graph admitted; `c64f_h` the hatch asks an earlier source; `c64f_i` a served 64-byte node carries no proof, a 65-byte one its path), `--lib c64_` (the roots check and the own-proof readers; RED with the rule inert: `a reached 64-byte transaction is refused: Ok(())`), `-p overlay-integration-tests --test gasp_topic_manager c64` (`c64_anchor_*` the 64-byte root's input requested and its UTXO failed, 63 and 65 admitted; `c64f_anchor_an_honest_graph_over_a_64_byte_proven_ancestor_converges`; `c64f_anchor_a_64_byte_node_with_an_invalid_spend_is_refused`), the worker's `--lib cb100f_lever` (`reorg_sweep::tests::cb100f_lever_a_64_byte_row_latched_before_the_rule_is_unproved_real_sqlite`, the shipped statements under real SQLite) and the app layer's `--lib cb100cf` (`txany::tests::cb100cf_a_held_64_byte_raw_is_never_confirmed_on_arcades_path`, `tracker_host::runtime::cb100cf_pins::cb100cf_a_held_64_byte_subject_takes_no_path_as_evidence`); the latch and the spend latches: `merkle_leaf_64` `c64f2_c` (the latch takes no false proof claim), the worker's `--lib cb100f2` (the push, the chase, the displacement and the D1 flag over a 64-byte spender, 65 bytes as before) and the app layer's `--lib cb100f2_f` (`/tx-any` serves no 64-byte raw confirmed); and `--lib prep051` in the engine (a claim in a body with no BUMP: the structure read refuses it and `own_entry_names_proof_it_lacks` names it; the BUMP index past the list), `--lib lock0816` (the claim as written), `merkle_leaf_64` `prep051_*` (a no-BUMP body refused; the gated door answers a false claim inconclusive, never `Ok`), the worker (`reorg_sweep::tests::prep051_a_latched_row_naming_a_bump_that_does_not_carry_it_is_unproved_real_sqlite`, the shipped statements; the counter seeded and bumped before the answer; the stored-rows reader's two kinds) and the app layer (`compaction`, `beef_guard`), each RED with its rule reverted. THE STORED-ROWS READER names, before a deploy, a stored body holding a false proof claim on any entry (`FALSE-CLAIM .. kind=false_claim`, with `door=refused` where the walk's read refuses the body whole) and a latched row whose own entry is exactly 64 bytes (`LEN64-LATCHED .. kind=len64_latched`), counts both in its `SUMMARY` (`false_claim=`, `len64_latched=`) and FAILS its `VERDICT` on either. Stated: a stored body replayed through a walking door (an ungated queue replay, `/admin/readmit`, a carried landing, a deferred graph) that holds a false proof claim on any entry answers the bad-proof refusal. Not pinned, stated: rules 7, 8 and 9 (one call of the predicate each).

**Switch:** `EngineBuilder::with_script_verification(bool)` /
`Engine::set_script_verification(bool)`, DEFAULT ON. `false` is an ESCAPE
HATCH, not a mode: it restores the pre-2026-09-08 structural check (for an
operator who must admit a body the interpreter wrongly refuses while the
defect is fixed). Executable proof, incl. two REAL mainnet OP_PUSH_TX
covenant legs and a deliberately expensive spend whose verification time is
printed: `cargo test -p bsv-overlay-engine --features memory-storage --test
script_verification -- --nocapture`. Measured natively, release profile
(2026-09-08): the real 3150-byte Poc5 covenant settle is ~1 ms end to end; a
~7 KB lock / ~20 KB unlock / ~7000-opcode spend that hashes 46 MB is 137 ms
in `Transaction::verify` (2.1 s in a debug build). Workers wasm is slower
than native; budget CPU accordingly for big covenant legs. (Since #592 that
spend is past the submit's work limb at submit: below.)

### The submit's walk takes the door's limbs (bsv-low #592; the owner's ruling 3a of 2026-10-10)

Until #592 the walk above ran with no memory charge and no work bound:
219.7 MB natively (217,765,812 measured by the pin) for a valid BEEF whose
unproven parent carries 1.9 MB of push-only unlocking script, an isolate kill
on Workers (128 MB). The door below bounded the gated arm's pre-broadcast
walk only. The reach was every mode that walks: the ungated modes
(`historical-tx` operator-only in every configuration; the no-header default operator-only under `SUBMIT_ENFORCE`), `/admin/readmit`, the peer crawler,
the GASP anchor check (#557), and above all the QUEUE REPLAY: every gated
submit enqueues its replay (S2) and the consumer re-submits it under
`historical-tx`, which walks (the gated arm's own synchronous admission is
no-spv and does not). A stranger's valid 1.9 MB parent passed the door,
broadcast, admitted, then killed the consumer's isolate on each redelivery
until it dead-lettered.

**One walker.** `Engine::submit`'s walk (`verify_beef_linear`, every mode but
`HistoricalTxNoSpv`) and the GASP anchor check (`verify_spv_like_the_reference`)
now run the DOOR's stream walk (`script_door::walk_trusting`, the function
`verify_scripts_only` runs) under the engine's `DoorBudget`: the same limbs
(64 MiB of work, 48 MiB of memory, and since lane DOOR-ITEM-LIMB 2^30 of ITEM
work, `DoorBudget::max_item_work`), the same estimates charged from the bytes
before anything is parsed or run, the same 128 KB interpreter element limit.
Of a body the stream reads, every static limb is judged over every input the
walk can reach BEFORE any script runs and before any fault but a non-push-only
unlocking script; past more than one, the first in the walk's order is named,
here, at the gated door and at the anchor alike.
The walk and `DoorBudget` were already in `overlay-engine` (since #585), so
nothing moved; the worker's door is unchanged byte for byte. What the submit
adds after the walk: the roots of the proven transactions it reached, in its
order, asked of the chain tracker once per BUMP (computed and accepted with
none). A body with BOTH a refused script and a bad root now names the script
(the old walk checked them in one order; stated, not pinned).

**The budget is configuration.** `EngineBuilder::with_walk_budget` /
`Engine::set_walk_budget`, `DoorBudget::DEFAULT` unless set (a library
consumer, Zanaadu, gets the figures above). The worker sets
`WORKER_WALK_BUDGET` (`lib.rs`, equal to `DoorBudget::DEFAULT`, under which
the gated door walks; pinned equal) and the engine hands it to the GASP
anchor check (`OverlayGASPStorage::with_walk_budget`). A budget is built
from `DoorBudget::DEFAULT` and its setters (`with_memory_limit`,
`with_max_work_bytes`, `with_sig_check_floor`, `with_max_memory_bytes`,
`with_max_proof_nodes`, `with_max_item_work`, one per field): `DoorBudget`, `DoorLimb` and
`WalkLimb` are `#[non_exhaustive]`, so outside the engine crate no budget is a
struct literal and every `match` on a limb carries a wildcard arm (an unknown
`WalkLimb` is "the walk could not run" and an unknown `DoorLimb` is the door's
own bound, each counted with its over-budget row). `stream_sizing::ProofFrame`
and `ProofLimbStop` are `#[non_exhaustive]` too (read by their fields outside
the crate), and `WalkLimb::same_bytes_will_fail` is an exhaustive match inside
the engine, so a limb added later must say whether the same bytes can ever pass.

**A breach is "the walk could not run"**, never a refusal, and (the E592 lens
fold, 2026-10-10) NEVER AN ADMISSION WITHOUT THE NETWORK'S WORD. As built at
`4060ffd` the submit went on as `HistoricalTxNoSpv` on every walking path, and
the lens found that NOT SOUND (E592-H1): the work limb is a static estimate
from the bytes, a one-byte unlocking script `OP_CHECKMULTISIG` was charged
3,971 keys (about 260 MB) and passed it before anything ran, and the roots
were skipped with the scripts, so a stranger could spend a held coin with no
signature on the ungated modes (then public wherever `SUBMIT_ENFORCE` was unset, as
in `wrangler.toml`; the header-selected ones are the operator's alone since lane SUBMIT-MODE-OPERATOR), the peer crawler and the GASP anchor. The rule now is the
caller's `WalkBreachPolicy`, an explicit engine argument, never inferred from
the mode:

- `NotNow` (every door's default: `Engine::submit`, `submit_with_report`):
  `EngineError::WalkCouldNotRun(WalkCouldNotRun)` before any manager is asked.
  Nothing judged, nothing written, never a final refusal. The way out is the
  subject PROVEN: a proven transaction is not walked, so an honest body too
  big to walk unmined lands after its block.
  - The ungated `/submit` (`current-tx`, `historical-tx`) and `/admin/readmit`
    answer 503 `{"code":"walk-could-not-run","limb":..,"retryable":true,
    "retryAfterSecs":600}` with `Retry-After: 600` (`routes::walk_not_now`):
    nothing written and NOTHING QUEUED (the same unproven bytes would breach
    again). A client retries after the block, not at once.
  - The peer crawler keeps the report (`submit_with_report`), counts the stop
    (`CrawlResult::walks_could_not_run`), admits nothing, and crawls it again
    next tick.
  - The queue replay of a message WITHOUT the gated mark: the error is classed
    `not_now` (`queue::replay_error_class`), so after its retries it rests as
    a parked `not_now` letter under #576's bounds (one per txid, 200 a day),
    never a `fault` letter and never an admission.
  - The GASP anchor HOLDS (`GASPError::AnchorWalkHeld`): below.
- `NetworkAccepted` (`Engine::submit_with_report_under`): the network's accept
  of these very bytes is on record. Used by ONE caller: the queue consumer, for
  a message the broadcast-gated arm's producer marked (`MutationMessage::gated`,
  `"gated":true` on the wire only when set; `queue::replay_breach_policy`). The
  submit goes on as under `HistoricalTxNoSpv` once the roots below were
  checked (a false one refuses it, a header that cannot be read is "not now"
  even here; past the proof limb nothing was read and none is asked), reported on
  `MutationReport::walk_could_not_run` (`subject_txid`, `at_txid`,
  `subject_judged`, `limb`: `OverWork`, `OverMemory`, `OverItem`,
  `InterpreterMemory`, `CoinEra`, or the proof limb's and the link's own;
  `what`), durable, acked, never dead-lettered for the walk's size.

Stated, found by the fold: the gated arm submits, and enqueues its S2 replay,
under its engine mode `HistoricalTxNoSpv` (`SubmitAction::engine_mode`, `AdmissionPath::NetworkGated`),
so its replay message carries `historical-tx-no-spv` and does NOT walk. #592's
premise that "the consumer re-submits it under `historical-tx`" does not hold
on this tip; the `NetworkAccepted` arm is the rule for a gated message that
walks, and no production message reaches it today. What walks in the queue is
an UNGATED submit's fault replay (its own mode), which is now "not now".

**The roots of a breached walk are checked** (both policies): every proven
transaction the walk reached and every proven SOURCE an input read before the
breach (`WalkTrace::proven_sources`, recorded when the input reads its lock),
once per BUMP; a bad root is the `SpvError` it is on a walk that ran.
- WHICH ROOTS, past a static limb (no script ran): exactly those a walk IN
  ORDER asks up to its stop, the first input past the work or the memory limb
  or the first whose coin's era the door does not judge, that input's own
  source included; all it reaches when only the item limb is passed
  (`script_door::OverLimb`). THE EXCEPTION: where that walk refused the body
  before it asked any root (a missing source, a false proof claim, the value
  rule, a script the interpreter refuses), or stopped at the interpreter's own memory limit, the limb is the
  answer and the breach's roots are asked all the same. Asking none would let a
  submit under the network's word go on over proofs nobody checked.
- A HEADER THE TRACKER CANNOT READ on this arm is "not now"
  (`EngineError::WalkCouldNotRun`, 503) at every read, under both policies, and
  held at the GASP anchor (`AnchorUnavailable`). THIS CHANGED THE ARM'S ANSWER:
  such a header was the `SpvError` (400) of a false root. A tracker that cannot
  answer is never a verdict on a body, the answer admits nothing under either
  policy, and one arm does not answer one outage two ways.
- THE CLEAN WALK'S OWN ROOTS CHECK IS UNCHANGED: a walk that ran to its end
  and meets a header that cannot be read is still an `SpvError` (issue 375,
  open).
Pins: `--test breach_reads`, and at the anchor
`an_anchor_past_the_item_limb_asks_the_walks_roots_and_an_unreadable_one_holds`.

**A static refusal is a refusal, never a breach.** An unlocking script that is
not push-only is refused BEFORE any charge, in the interpreter's own words
(`ScriptVerificationFailed`, "Unlocking scripts can only contain push
operations, and no other opcodes."; `script_door::push_only`, no allocation,
pinned equal to bsv-rs's `Script::is_push_only` by `e592f_h1_push_only_is_the_sdks`).
bsv-rs 0.4.3 enforces it at EVERY transaction version (`REQUIRE_PUSH_ONLY_UNLOCKING`,
`Spend::new`, not version-conditional, unlike MINIMALDATA/LOW_S/CLEANSTACK/NULLDUMMY),
so the check is applied to v1 and v2 alike. It holds across the WHOLE walk,
not per input (the E592 delta lens, D1-L1), once the frame's memory limb
admits the stream (a body over that limb at the frame answers
`WalkCouldNotRun` before any script is read; the delta-2 lens, NOTE-3): a PRE-PASS reads the unlocking
script of every input of every transaction the walk can reach, in the walk's
order, before any charge (`script_door::first_not_push_only`, O(script
bytes), no parse), so a non-push unlocking script on input 1, or on an
unproven ancestor, is refused even when input 0's lock would breach the
census first (it was `WalkCouldNotRun`); the per-input check stays as the
belt, unreachable while the pre-pass visits a superset of what the walk
executes, so no pin guards it (the delta-2 lens, NOTE-2, a mutant run). The pre-pass reads only the unlocking scripts, so it can name a
refusal where the walk would have stopped earlier at a structural fault (a
source output out of bounds, the value rule): both are bodies the network
refuses. At the gated door the pre-pass therefore refuses (400
`script-refused`, `submit_script_refused_total`, nothing broadcast) a body
that before it was left to the network for a breach or a structural fault;
reference parity (the SDK's `Spend` refuses a non-push unlock at every
version); LOW's own spends never take this path (the delta-2 lens, NOTE-1). Pin `e592_d1_l1_a_non_push_unlock_anywhere_is_refused_before_a_breach`
(`--test engine_walk_budget`, under both policies; RED with the pre-pass
inert). The census may still over-estimate
a hostile LOCK (a bare `OP_CHECKMULTISIG`, 513 hash opcodes): that is the
policy's case, "not now", not a refusal. What a breach costs now: an unlocking
script can no longer trip the work limb (it is push-only, so no hash or
signature opcode is charged in it); a breach needs a LOCK, i.e. a source
output in the walk, at least one byte of lock in a fabricated parent
(`OP_CHECKMULTISIG`, charged 3,971 keys at the 64 KiB floor). Its effect is
"not now" everywhere but a message the network accepted. Not measured in this
lane: the smallest such body in bytes.

**The landing trusts only a walk that ran** (E592-M1): the carried
predecessors' trust set is `walk_cover` of the subject only when the subject's
walk ran (`Landing::subject_walk_ran`); after a breach each carried predecessor
is walked by its own submit, and a landing's own breach is reported on
`MutationReport::landed_walks_could_not_run` (under `NotNow` that landing does
not happen and the successor waits) and counted by the worker. A body a
breached landing went past (`NetworkAccepted`) is not added to the trust set.

**Every walking door counts** (E592-L3): `ops::note_engine_walk` (a breach
that went on, and every landing's) and `ops::note_engine_walk_not_now` (a "not
now") at the queue, `/submit`, `/admin/readmit` and the peer crawl (counted INSIDE the crawl as each
submit returns, the cron's and `/admin/crawlPeers`' alike, so a crawl the
cron drops at `PEER_CRAWL_BUDGET_MS` keeps what it finished; they were
counted after the race and lost with it: the E592 delta lens, NOTE-3), into
`submit_engine_walk_over_budget_total` (work, interpreter memory),
`submit_engine_walk_over_memory_total` or `submit_engine_walk_over_item_total`,
each the bodies whose FIRST static breach in the walk's order is that limb (the
gated door's `submit_script_walk_over_*_total` rows by the same rule); the anchor's hold into
`gasp_anchor_walk_held_total` and `anchor_walk_held_graphs` on both GASP sync
lines (`TopicSyncResult::anchor_walk_held_graphs`). A clean FALSE from the
interpreter is the refusal it was; a structural fault is the `SpvError` it
was, in the same words. The reference (`Engine.submit`, `tx.verify`) has no
budget: this is the platform's addition, on D8's lineage.

**One budget per engine** (the lens's NOTE-2): `Engine::verify_scripts_only`
(the gated door) now walks under the engine's `walk_budget`, not a hard-coded
`DoorBudget::DEFAULT`; the worker builds its engine under
`WORKER_WALK_BUDGET` (= `DoorBudget::DEFAULT`, pinned).

What it costs: the cost of the budget falls on bodies the walk cannot hold,
and none of them is now admitted unrun except under the network's accept. A
VALID body past the limbs (the hash-heavy and `OP_CAT` shapes, a 1 MB `OP_NOP`
lock, more than 1,024 signature checks in one walk, the ~7000-opcode spend
above, an element past 128 KB) is "not now" on the ungated doors until it is
presented proven; an INVALID one is never admitted (it was, as built at
`4060ffd`). Measured natively (debug), the witness under `historical-tx`:
217,765,812 bytes on `54dbb16`; 13,312,867 under `NotNow` and 15,211,772
under `NetworkAccepted` on this tip. The bulk is the ENGINE's own submit, not
any route (the lens's L1; pin (a) calls `Engine::submit_with_report_under`
directly): `run_validation`'s `parse_beef` and `transaction_from_beef` of the
1.9 MB body, and, when it goes on, the atomic BEEF built for the lookup
services and the stored copy; the walk itself adds hundreds of bytes (the lens
measured 764 against no-spv). Not measured on wasm32.

Pins: `cargo test -p bsv-overlay-engine --features memory-storage --test
engine_walk_budget -- --nocapture` (`e592_a_the_witness_*`: not now under
`NotNow`, goes on under `NetworkAccepted`, both peaks under the limb plus the
body; RED on `54dbb16` with the report's field unread: "the submit held
217765812 bytes (the memory limb plus the body is 52231890): Ok(MutationReport
{ faults: [], applied_topics: [\"tm_test\"], .. })";
`e592_a_each_limb_is_named_not_now_or_goes_on_by_the_policy`,
`e592_the_budget_*`; `e592_c_*`, parity); `--lib e592f` (`push_only` against
the SDK); `--test script_verification` (`door_over_budget_*_and_the_submit_is_not_now`,
`large_spend_verification_cost`: not now, then admitted under
`NetworkAccepted`). The worker's `--lib e592` (`beef_door_replay::e592`:
`e592_b_the_gated_replay_goes_on_and_an_unmarked_one_is_not_now`, the
witness's message by key with and without the mark, the mark on the wire only
when set, the policy read off the message, a REAL engine under the Worker's
budget: marked, applied, acked, its object deleted; unmarked, `WalkCouldNotRun`,
classed `not_now`, nothing written; `e592f_the_route_answers_*`, the 503 body;
`e592_d` the wiring of every door's count, the gated mark set by the gated arm
alone). Each new pin uses API this fold adds and does not compile on `4060ffd`.
Not committed, stated: the lens's four reproduction bodies (a forged spend of a
held coin) and a GASP-level pin over a test peer serving such a root; the
classes they reach are pinned by the policy pins above and the anchor's hold
by its code path, not by a forged body. The route tier (an ungated
`historical-tx` of the witness answering 503 and bumping the counter) is not
run in the lane.

