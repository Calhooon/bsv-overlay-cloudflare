## The queued BEEF in R2 (bsv-low #585, door 3, 2026-10-09)

The queue producer capped the raw BEEF at 90,000 bytes (`queue.rs`
`QUEUE_BEEF_SIZE_LIMIT`: its base64 inside the platform's 128 KB message). A
faulted or "not now" submission above it was never queued: the door answered
502 (`BEEF too large for the mutation queue`) on every presentation, and the
admission was never held. The cap is gone. The rule: a queued submission of
any size the consumer admits is carried WHOLE; the platform's message bound is
routed around, never made a limit on a body.

- **The binding.** `BEEF_BLOBS`, an R2 bucket, in all three overlay configs:
  `overlay-beefs` (`wrangler.toml`; create it before a deploy, `wrangler r2
  bucket create overlay-beefs`), `low-overlay-beefs` (prod) and
  `low-overlay-beefs-beta` (`wrangler.low.toml`). A bucket name is not an
  account identifier and is committed. The bucket gets NO expiry (lifecycle)
  rule: a parked letter's bytes live there.
- **The room.** `QUEUE_MESSAGE_ROOM`, 124,000 bytes, measured on the real
  message JSON in its WORST form (`inline_worst_len`: as produced, or as the
  lever re-drives it, the reason `redrive` and the letter's key added). A
  message that fits is INLINE, byte for byte what it was (the frozen digest of
  the 90,000-byte case). At two topics the room is about 92,700 raw bytes. The
  var `MUTATION_QUEUE_INLINE_ROOM` only LOWERS it (1,024 to 124,000; the route
  tier runs at 4,096).
- **The producer.** A message past the room is written to R2 FIRST, under
  `mutations/<sha256 of the BEEF>/<32 hex of sha256(sorted topics, "\n",
  mode)>` (one object per bytes, topics and mode; R2 checks the sha256 it is
  given), and the message carries `r2: {beefR2Key, sha256, bytes, txid}` in
  place of `beef_b64` (`txid` is the subject by D5, so both consumers name the
  letter without reading the object; absent, the letter is `unparsed:` and the
  hash). A write that faults, or a missing binding, is the door's 502, as a
  failed send is (S2: an ack is never an ack over a dropped write). A send that
  faults AFTER the write deletes nothing (a twin's message may name the
  object; the client's re-presentation writes the same key).
- **No body is refused for its size (the fold-2, E585-D3-M1, #568 closed).**
  As built at `bc32851` the door refused a body past the consumer's
  `QUEUE_BEEF_LIMITS.max_bytes` (90,000) BEFORE choosing a carriage, so no
  object was ever written and a "not now" over a large BEEF still answered
  502 (the lens's word: a "long topic list" never reached R2 either, the route
  caps topics at 100). Now `plan_replay` refuses nothing by bytes and
  `QUEUE_BEEF_LIMITS.max_bytes` names the engine's own
  (`ENGINE_BEEF_LIMITS.max_bytes`; the one constant NL-6's rebase meets), a
  name only: NL-6's `parse_beef` reads no limit, so it bounds nothing. A valid 500 KB "not now" body is acked `queued`
  (200, `X-Overlay-Mutation: queued`), its object written under its key,
  read by the consumer, parked by key with its bytes at rest.
- **The consumer.** A keyed message's object is read, checked (length, sha256,
  the key naming that sha256, then the parse an inline body's bytes get,
  `beef_limits::parse_beef`, which refuses invalid bytes only;
  `queue::replay_object`, the one function the R2 read and the stored-rows
  reader call) and replayed exactly as an inline body: the same eviction read,
  `submit_with_report`, landing guard and write-side guard. A read fault and
  a mismatch are the replay's FAULT, class `fault`, never "not now": handed
  back, dead-lettered, parked. A MISSING object is judged (the twin, below).
  The read and the use of the verdict are ONE function,
  `queue::read_for_replay` over a `ReplayBytes` port (the fold-2,
  E585-D3-L3), which the handler calls and the lib's tests run as is: the
  lens's mutant C1 (the verdict discarded, every missing object acked) passed
  all 643 pins on `bc32851` and is RED now.
- **The twin (the d3 fold).** Two messages of the same bytes, topics and mode
  (a client's retry of a large JOIN) name ONE object, and the first ack
  deletes it. A message whose object is MISSING on read
  (`beef_blobs_missing_total`, every one) is judged by its SUBJECT, the
  message's own `r2.txid` (`queue::judge_missing`, two D1 reads at most,
  `missing_verdict`): (1) under an OPEN eviction it is acked as the replay
  with its bytes would be (that check reads the subject alone;
  `queue_replay_skipped_evicted_total`); (2) with an applied row in EVERY
  topic the message names (`TWIN_APPLIED_SQL`, one read of
  `applied_transactions`) it is a DUPE: acked, counted
  `queue_r2_twin_acked_total`, its note or parked row deleted (`RESOLVED ...
  a twin`), no letter. That is the engine's own dedup rule: the replay with
  the bytes would have written nothing in a topic that holds the row.
  (3) Otherwise (a topic without the row, a message naming no subject, a
  ledger or applied read that faulted) it is the replay's FAULT as before,
  counted apart (`queue_r2_missing_fault_total`): handed back, dead-lettered,
  parked. Its note KEEPS the row's class (`NOTE_FAILING_KEEP_CLASS_SQL`; a
  fresh row is a `fault` letter; the fold-2, E585-D3-L4): a missing object
  is a fact about the bucket, and a "not now" letter stays inside its
  bounds. Such a letter is no longer stuck for good: its
  re-drive is judged again and acks once the subject has landed by any road
  (the client's re-presentation, a GASP peer). The deletion stays on the
  ack. A REFERENCE COUNT was not chosen: the object has two writers (the
  door, the lever's re-drive) and its names live in the queue and in D1
  while the object lives in R2, with no transaction across them; a count
  could be wrong both ways (an object deleted under a live message, or kept
  for good), and the applied rows are the fact a count would stand for.
- **The dead letters.** The DLQ consumer parks the KEY without a read (the row
  is a few hundred bytes); the lever re-drives the key and the consumer
  re-reads R2; `/health/invariants.deadLetters.r2` serves `bound`, `letters`
  and `bytes` (the bytes at rest, an index-only sum, migrations 183-185),
  `inlineRoom` and `replayMaxBytes` (the value `QUEUE_BEEF_LIMITS` names,
  10,000,036; it bounds nothing since NL-6 and stays served because the route
  cell reads it).
- **The deletion rule** (the captain's decision; never a bucket expiry): an
  object is deleted (1) on the consumer's ACK, all three of them (landed,
  refused under an open eviction, re-evicted), after the batch's loop, with
  the object of the letter row that ack deleted, except a LANDED ack with a
  named topic that FAILED (the manager erred: durable, no applied row),
  whatever the other topics did (`queue::landed_ack`, the ONE decision the
  handler calls with the replay's report; the fold-2, E585-D3-L1, and the
  fold-3, E585-D3-DELTA-L1 and L2): that one LEAVES the object, so a twin in
  flight reads the bytes and replays as the first did (a landed topic a
  dupe, the failed one failing again, nothing written) and acks; an object
  so left that nothing names is the sweep's (8 days). Only an ack whose
  every topic is applied or deduped deletes, and a twin after it finds the
  applied rows in every topic (a dupe without the bytes). The fold-2 rule
  also needed a topic APPLIED, so an ack whose EVERY topic failed deleted
  and its twin was a fault letter for good (DELTA-L2 (1)); "a failed-only ack
  must delete, or no twin ever would" does not hold: the sweep ends a left
  object, where the delete bought only a fault letter holding a place until
  the operator's discard; (2) when its dead letter is LOST, which is the DLQ's last
  delivery (the platform's `attempts` past 100) of a letter that was DEFERRED
  at the ceiling or at a not-now bound for the ~48 h (a clean read said no
  row holds the key). A LOST letter whose park FAULTED leaves its object to
  the sweep (`dead_letters::lost_deletes_object`, the fold-2, E585-D3-L2: a
  statement can land after its caller was told it failed, #559 limit 5, and
  a twin's row may hold the key); (3) when the copy rule drops it
  (another copy of a parked key carried more); (4) on the operator's discard.
  Counted `beef_blobs_deleted_total`; a delete that faults is logged
  `[beef-blobs]` with its key and counted `beef_blobs_delete_faults_total`.
- **The orphan sweep (the d3 fold; `beef_blob_sweep.rs`).** An object NOTHING
  names (the orphans below) is found by listing the bucket, since nothing
  else knows it. CADENCE: the scheduled tick (`*/15`), one pass a tick,
  before the GASP step, under a 30 s race (a dropped pass keeps and counts
  the deletes it made, saved no cursor unless its save was in flight, and its
  page is listed again). THE LEVER (the fold-4, E585-D3-DELTA2-L1): `POST
  /internal/beef-blob-sweep` (bearer `INTERNAL_TOKEN` in fixed time, as the
  #576 levers; body empty or `{}`, else 400; 401 without the bearer) runs ONE
  pass through `beef_blob_sweep::run_pass`, the function the tick calls (the
  same race, bounds, cursor row and counters), and answers it: `ok`,
  `stopped` (why a pass ended early, then 503: no binding, a state, listing or
  named-keys read fault, each with nothing swept and no cursor moved; or the
  30 s budget, the fold-5's E585-D3-DELTA3-L1: the deletes made before the
  drop are real, each logged SWEPT, and are answered in `deleted` and
  `deletedBytes` and counted, the counters bumped from what the pass did
  after the race; `cursorAfter` is null, and `stopped` says whether the
  cursor's save was in flight at the drop, a statement that may land after
  it, which `queue.r2.round.startAfter` then shows), `listed`, `handled`, `unreadable`, `unreadableKey`, `deleted`,
  `deletedBytes`, `faults`, `cursorBefore`, `cursorAfter`, `lastPassAt`,
  `roundComplete` and the `budget`. For an operator after a bulk discard or an
  R2 audit (one call a page of 200; call until `roundComplete`), and for the
  route tier, which no longer fires the production tick. BOUND: a pass lists at most 200 objects under `mutations/`
  (`SWEEP_MAX_OBJECTS`) from the key the last pass stopped at, and deletes at
  most 50 (`SWEEP_MAX_DELETES`, a `head` and a `delete` each; a pass that
  meets a 51st stops there). The cursor is the last KEY handled, at rest in
  D1 (`beef_blob_sweep`, one row, transient, migrations 186-188): R2 lists in key
  order and a key outlives a listing token. An object is deleted when it is
  BOTH older than the WINDOW by its AGE STAMP, the LATER of R2's `uploaded`
  and our own `customMetadata.touched` that every put writes (the fold-2,
  E585-D3-N2 (b): whether R2 renews `uploaded` on a re-put of a key is not
  documented and no longer decides), AND named by no
  dead letter row (`NAMED_KEYS_SQL`: every `mutation_dead_letters.r2_key`,
  whatever the row's status; read only by a pass that listed an object past
  the window). Just before its delete the object is read again and left if
  it was written again since the listing (a re-presentation: the same key, a
  new `touched` stamp, a new message). A state, listing or named-keys read that faults
  deletes nothing and moves no cursor. THE STAMP'S READ never throws (the
  fold-3, E585-D3-DELTA-M1): the sweep lists and heads through the bucket's
  raw JS object (`list_page`, `head_of`, every field by `Reflect`, a `catch`
  binding) and reads `customMetadata.touched` only behind `is_object()`, so
  an object with NO custom metadata (an operator's CLI put, one written before
  the stamp) has no stamp and is aged by `uploaded` alone. workers-rs 0.8.5's
  `Object::custom_metadata` calls `js_sys::Object::keys` (no `catch`) on what
  may be `undefined`: a `TypeError` through the wasm frame that no `.ok()`
  sees, which ended the scheduled tick before its GASP step on every tick
  until the object was deleted by hand. The platform's answer for an unstamped
  object under `include` (`undefined` or `{}`) is not documented and miniflare
  always answers `{}`; the native pin proves the parse, the fallback and the
  source shape, beta the platform (the beta check below).
  AN OBJECT THE SWEEP CANNOT READ (its key or `uploaded` date does not read: a
  broken platform contract, never a throw) is SKIPPED and COUNTED (the fold-4,
  the delta-2 lens's N3): the pass goes on over the rest of its page, the
  cursor passes it by its key, the next round meets it again,
  `queue_r2_orphan_sweep_unreadable_total` counts it on every pass and the
  health block names the last pass's count and first key; it is never swept
  (the operator deletes it by hand if it is the door's). Before the fold one
  such object failed the whole page closed on every pass, nothing counted: the
  sweep stalled at it for good. A page of 200 entries none of whose keys read
  still leaves the cursor where it was (stated). THE BETA CHECK (after the
  first deploy carrying the sweep): put one object with NO metadata under
  `mutations/zz/` (`wrangler r2 object put`); it sorts after every hex key,
  so it is listed only when a round reaches the bucket's end: call the lever
  until its answer says `roundComplete: true` (or watch
  `/health/invariants.queue.r2.round.startAfter` pass `mutations/f` and
  `atRest.at` move); the answer's `unreadable` 0 and `stopped` null, then
  the next `*/15` tick moves `queue.r2.sweep.lastPassAt` and the tail shows
  `Scheduled: GASP sync` (the tick survived the sweep). Read `lastPassAt`,
  not the fault counter: a listing fault or a throw never bumps a counter
  and leaves `lastPassAt` unmoved. Then delete the object by hand. THE WINDOW is 8 days
  (`ORPHAN_WINDOW_S`, two `QUEUE_RETENTION_S` of 345,600 s, the platform's
  default retention, which neither queue changes): what no queue message can
  outlive. Every message naming an object was sent right after a write of it
  (the door writes, then sends; the lever's re-drive sends without a write
  and its row names the object from the park to the ack), lives at most one
  retention in the main queue and one in the dead letter queue, and ends
  there parked (a row), LOST (its object deleted) or dropped. #576's ~48 h of
  backoff (172,860 s, pinned) is NOT the bound alone: it starts at the
  letter's first DLQ delivery, after its whole life in the main queue, so a
  letter deferred to its last delivery and parked there names an object
  already older than 48 h, and an object swept under a live name is a replay
  with no bytes. Counted `queue_r2_orphans_swept_total` and
  `queue_r2_orphans_swept_bytes_total` (a read or delete that faulted:
  `queue_r2_orphan_sweep_faults_total`; an object that does not read:
  `queue_r2_orphan_sweep_unreadable_total`), each logged `[beef-blobs] SWEPT
  <key> bytes= age_s=`. `/health/invariants.queue.r2` serves the objects AT
  REST from the listing: `atRest` {`objects`, `bytes`, `at`} of the last
  COMPLETE round over the bucket (`null` before the first), `round` (the one
  in progress, with `startAfter`), `sweep` {`windowSecs`,
  `maxObjectsPerPass`, `maxDeletesPerPass`, `prefix`, `lastPassAt`,
  `lastListed`, `lastSwept`, `lastUnreadable`, `lastUnreadableKey`,
  `lever`}, `bound` and `readable`.

Limits, stated. (1) ORPHANS, cured (the sweep above): a send that faulted
after its write and was never re-presented, a delete that faulted, a batch
that died between its acks and its deletes, a message or dead letter the
platform dropped without the LOST line, a letter the operator deleted by SQL.
What is left: an orphan costs its bytes for 8 days, and longer in a big
bucket (a round is 200 objects a tick: 19,200 a day); `atRest` is as old as
the last complete round and is the bucket's count, where `deadLetters.r2`
is D1's count of the letters' objects (the difference is the messages still
in a queue and the orphans not yet swept). The window rests on the queues'
retention being the DEFAULT four days: it is set at `wrangler queues
create`, not in a config, so nothing here reads it (`wrangler queues info`
says; a queue given a longer retention needs `QUEUE_RETENTION_S` raised).
Whether a message's retention restarts when it moves to the DLQ is not
documented; the window takes the worse reading (it does). A re-presentation
landing between the sweep's last read of an object and its delete
(milliseconds) loses that object under a live message: a fault letter unless
its subject landed (the twin rule). The sweep runs only from cron: on a
worker whose scheduled event is not delivered nothing sweeps. Its cost a
tick: one R2 list, one D1 read and one write, plus the dead letters' keys
(at most the 2000 held rows) and two R2 calls an orphan when a page holds an
object past the window. (2) TWINS, cured (the
twin rule above); what is left: a twin whose first message was acked WITHOUT
landing in every topic it names is a fault letter still. The lens found an
instance (E585-D3-L1): a landed ack with a FAILED topic (the manager erred;
durable, no applied row), whose twin then read MISSING and no row in that
topic, a `fault` letter for good over bytes that did land; the fold-2 cures
it by leaving the object on that ack (the deletion rule), and the fold-3 leaves it
whatever the other topics did (DELTA-L2 (1): an ack whose EVERY topic failed
deleted). The fold-2's "third twin" is cured with it: an ack that leaves
nothing behind is one whose every topic holds its row, so every later twin
is a dupe. What remains: (a) an eviction closed between the two eviction
acks, with nothing landed, parks the twin as a fault letter whose re-drive
acks once the readmitted subject lands; (b) a twin of a RE-DRIVE
(DELTA-L2 (2), kept): the lever sends without a put, so a parked letter's
object can be past the 8-day window while its row names it; the stale return
(a claim older than 1 h) can put two copies in flight; the first lands with
a failed topic and LEAVES the object, but its ack's `resolve` deleted the
row, so nothing names it and a sweep pass between the two reads deletes it;
the second copy is then a `fault` letter for good. No bytes are lost (the
first copy's replay ran every topic: the landed ones hold their rows, the
failed one failed as the second's would), it re-drives to the same verdict,
and the operator's discard ends it. Narrow: a stale return, a failed topic
and a sweep pass inside one consumer's backoff. The cure not taken: a
leaving ack of a re-drive re-puts its bytes (an R2 write of the whole body
per such ack, to move `touched`). A twin acked
as a dupe told no lookup service anything and landed no carried predecessor:
the first message's replay did. "Landed" reads `applied_transactions`, so
limit (7) of the faulted-submit section holds here too (never wipe it
alone). (3) The whole object is
read into the isolate (its bytes, then the parse): memory is the body's.
(4) Whether the platform counts a message's 128 KB as this JSON is not
verified; 4,000 bytes are left under the decimal reading. (5) R2 costs a
write per keyed submission and a read per replay of it (up to four, and four
more per re-drive).

Pins: `cargo test --manifest-path workers/Cargo.toml -p bsv-overlay-cloudflare
--lib e585_d3` (ten: the inline message byte-identical and its frozen digest;
the room on the real envelope, to the byte; a 500 KB body by key, read back
byte for byte, refused on a flipped byte, a short read and a foreign key; the
key per bytes, topics and mode; a valid 500 KB BEEF keyed by its subject and
checked under the consumer's policy; a keyed letter parked, re-driven, MISSING
as a fault, discarded; the copy rule; the write before the send and every ack
deleting; LOST and the discard deleting; the three configs' bindings). None
compiles on `6926f2c`, whose own pin asserts `None` past 90,000 bytes; each is
RED against a revert mutant of its rule (five run). The twin's pins, `--lib
e585_d3f` (`beef_door_replay::twin`):
`*_a_twin_whose_object_is_gone_is_a_dupe_and_an_unlanded_one_a_fault` (two
identical valid 500 KB submissions, one object; the first lands and its ack
deletes it; the second reads none, finds the applied rows over the shipped
read and is acked with no letter; a third whose bytes never landed parks as
a `fault` letter; half landed is a fault; RED with the verdict put back to
`45aceff`'s rule: `left: Fault(".. is MISSING ..") right: Acked(Twin)`) and
`*_the_verdict_reads_the_ledger_first_and_a_faulted_read_is_never_landed`
(the other arms and the consumer's source shape; RED over `45aceff`'s
`lib.rs`: "the consumer judges a MISSING object"). Neither compiles on
`45aceff`. The sweep's pins (`beef_blob_sweep::tests`, the pass run over a
bucket in key order and the SHIPPED statements under real SQLite):
`*_an_orphan_past_the_window_is_swept_a_named_and_a_young_one_are_not` (the
object of a faulted send, to the millisecond of the window; one a parked
letter names; a young one; one written again before its delete; a faulted
named-keys read; the count at rest), `*_the_sweep_is_bounded_per_pass_and_resumes_from_the_key_at_rest`
(450 objects, 130 orphans: passes of 50, 50, 30 and 0 deletes, 200 listed at
most, the cursor read from D1, the health block) and
`*_the_window_outlives_every_queue_message_and_the_cron_runs_the_pass` (the
window against #576's backoff, the configs, the tick's wiring, the pass's
order). The module does not exist on `45aceff`; RED over the tick without
the pass ("the scheduled tick runs one bounded pass of the sweep") and
against four revert mutants (no orphan named: `left: Pass { swept: [] ..`;
the window ignored; the dead letters' keys ignored; no read before the
delete). Amended: `e585_d3_the_write_precedes_the_send_and_the_ack_deletes`
(one ack names no object) and
`e576_the_main_consumer_notes_each_retry_and_resolves_each_ack` (four acks). Amended: three `e576*`
pins for the statements' new `r2_key` column and `park_query_r2`. The route
cell `tools/lane-e585/beef_blobs_route_ci.mjs` (`make ci-d1-budget`, the
overlay at `MUTATION_QUEUE_INLINE_ROOM:4096`): three ~8 KB "not now" letters
written to the local R2, parked by key, the object byte for byte; one
re-driven from R2 and LANDED, its object gone after the ack; one whose object
was deleted parked again as a fault; one discarded with its object; and a
500 KB submission, which on `bc32851` passed on the door's REFUSAL and is
now the full leg (acked, parked, re-driven, landed, object gone).

The fold-2's pins (the door 3 lens, `--lib e585_d3f2`; RED quoted on
`bc32851` or against `bc32851`'s rule grafted alone):
`beef_door_replay::twin::e585_d3f2_m1_*` (a valid 500 KB "not now" body
keyed under the SHIPPED policy, acked queued, read, parked `not_now` by key
with its object at rest; a landing one acked and its object deleted; on
`bc32851` the door step is `Err("BEEF too large for the mutation queue's
replay (500000 B > 90000 B, ...)")`), `*_l1_*` (the lens's twins over a
failed topic; RED: `left: Fault(".. is MISSING ..; .. holds no applied row in
[tm_b] ..")`), `*_l2_*` (LOST deletes only on a deferral), `*_l3_*`
(`read_for_replay` run over every verdict; RED under mutant C1: "an unlanded
missing object is acked"), `*_l4_*` (the lens's LOST-then-twin sequence;
RED: `left: [(.., "failing", "fault")]`) and
`beef_blob_sweep::tests::e585_d3f2_l3_the_age_is_the_later_of_uploaded_and_touched`.
Amended: `e585_d3_the_write_precedes_the_send_and_the_ack_deletes`,
`e585_d3f_*` (the model consumer runs the shipped `read_for_replay`). The
route cell's new legs (6 to 8: the twin ack, the sweep under
`/__scheduled`, a put twice moves `touched`) and leg 3's class (`not_now`
kept) were written in the fold-2 and not run there (`make ci-d1-budget`).
The captain's re-run of the fold-2's tier passed every leg of this cell (0
to 8); the first run's leg-6 CLI failure left no stderr and did not recur.

The fold-3's pins (the door 3 delta lens; RED on `4f592f0`, the graft
named): `beef_blob_sweep::tests::e585_d3f3_m1_an_unstamped_object_never_throws_and_ages_by_uploaded`
(the stamp's parse over an absent, empty and malformed value, the age by
`uploaded`, an unstamped orphan swept, and the source: no `custom_metadata()`
or `Object::keys`, the `is_object()` guard before the field, both readers
through `listed_of_js`; RED on `4f592f0`'s sweep with `touched_ms_of`
grafted: "the sweep reads customMetadata through workers-rs's Object::keys";
`js_sys` does not run off wasm32, so the guard itself is not executed
natively), `beef_door_replay::twin::e585_d3f3_l1_the_landed_ack_is_one_decision_the_handler_calls_as_is`
(`queue::landed_ack` over every arm and the handler's call; RED on
`4f592f0`'s `lib.rs`: "the handler calls the shipped decision with the
replay's report"; the delta lens's mutant G RED: `left: LandedAck { leaves:
false, .. }`; its G2 is an equivalent mutant now, the rule reading `applied`
and `deduped` alike) and `*_e585_d3f3_l2_a_twin_of_an_ack_whose_every_topic_failed_reads_the_bytes`
(RED with `4f592f0`'s rule grafted: `left: Landed { left: false }`).
Amended: `e585_d3f2_l1` (the second twin's ack now LEAVES the object: its
topic failed again) and `e585_d3_the_write_precedes_the_send_and_the_ack_deletes`
(the Landed ack deletes what `landed_ack` says). The route cell (the fold-3,
E585-D3-DELTA-M2): every wrangler CLI call is retried (4 tries, a growing
pause) and its last failure THROWS with the child's stderr in full; `r2get`
answers null only on wrangler's own "The specified key does not exist.", so
a deletion is asserted only on a true not-found; leg 7 puts its object with
NO custom metadata on purpose (the M1 path). `ci-d1-budget`'s logs carry the
port base (`/tmp/lane499-d1-<LANE_BASE>-app.log`, `-overlay.log`,
`-seed.log`). The cell runs LAST in `ci-d1-budget`: leg 7's whole
scheduled tick goes on in the background into its GASP step, which syncs
the worker's hard-coded `tm_ship`/`tm_slap`/`tm_uhrp` peers over the network
and DEFERS real graphs; run before the e555 cell it put 18 rows under that
cell's counts (the re-run's 4 e555 FAILs; the delta lens's N8 read it as
harmless).

The fold-4 (the door 3 delta-2 lens, E585-D3-DELTA2-L1 and its NOTEs). Leg 7
fired the WHOLE production tick from CI (`/__scheduled` under
`--test-scheduled`): live SHIP/SLAP/UHRP peers, WhatsOnChain, and, had the
tick reached its rebroadcast backstop, the tier's own transactions posted to
ARC; only the cell's place kept the assertions deterministic. Now leg 7 calls
the sweep's lever (above): 401 and 400, then one pass from a cursor seeded
before a young object, its answer, the cursor row and the health block agreeing,
the object untouched. `ci-d1-budget` runs no `--test-scheduled`, no cell fires
a tick and the order of the cells is free. `ci-route`'s own seven logs carry the
port base too (`/tmp/lane347-route-<LANE_BASE>-strict.log` and the rest; the
lens's N7). Pins (`--lib e585_d3f4`):
`beef_blob_sweep::tests::e585_d3f4_l1_the_lever_runs_the_scheduled_pass_function`
(the route, the bearer before the body before `run_pass`, no listing, plan,
delete or save of its own, the tick calling `run_pass`, the body's parse and
the answer's fields; RED on `1d1f7fe`: "the router sends POST
/internal/beef-blob-sweep to the lever"; RED against a lever that lists for
itself: "the lever runs the tick's pass, never its own listing (list_page()")
and `*_e585_d3f4_n3_an_unreadable_object_is_skipped_counted_and_passed` (a
keyed and a keyless unreadable entry between orphans: the orphans swept, the
two counted, the first key named, the round complete; a truncated page ending
on one passes it; a keyless page stays, counted; RED on `1d1f7fe`: "one
unreadable object fails the whole page"). Amended:
`e585_d3f_the_window_outlives_every_queue_message_and_the_cron_runs_the_pass`
(the tick calls `run_pass`, which races `sweep_pass`). Left, stated: the
lens's N1 (the strict worker's `wasm-opt` SIGKILL, a host memory matter), N5
(wrangler unpinned; a changed not-found text turns a true not-found into a
FAIL, never the reverse), N6 and N8 (no change asked), N4 (the fold-3's RED
wording: the L1 pin reaches its source assertion only with the fold's rule
body grafted too), and the e1d and e555 cells' unretried CLI calls (N7, the
class of M2, not asked).

The fold-5 (the door 3 delta-3 lens, E585-D3-DELTA3-L1 and L2). The pass is
one function over a port (`beef_blob_sweep::SweepPort`: the bucket, the state,
the dead letters' keys, the counters, the clock, the log; the worker's is
`WorkerSweep`, R2 and D1), `sweep_pass`, raced and counted by
`run_pass_with`, which `run_pass` calls; the lib's tests run both as shipped
over a model port (the shape of `read_for_replay`). L1: the pass records each
step in a `PassProgress` as it lands, so a pass the budget drops answers its
deletes and its listing, and the counters are bumped from that answer after
the race, ran or dropped (they were bumped inside the pass after its save, so
a dropped pass's deletes were never counted). L2: the N3 pin ran a model pass;
it now runs the shipped one. Pins (`--lib e585_d3f5` and `e585_d3f4_n3`):
`beef_blob_sweep::tests::e585_d3f5_l1_a_pass_the_budget_drops_answers_and_counts_its_deletes`
(four orphans, the third `head` never answers: `deleted` 2 of 201 bytes, the
counters by two, no save; dropped in its save: four, "IN FLIGHT"; RED with
`14f4b2c`'s drop answer grafted into `run_pass_with`: `left: (Number(0),
Number(0)) right: (Number(2), Number(201))`), and `e585_d3f4_n3` over the
shipped pass (RED against the lens's mutant B, the shipped pass stopping on
any unreadable entry, written as a struct literal: `the orphans on both sides
are swept, left: []`; 661 passed, that one failed). Amended: the window pin's
source checks follow the port (three fail-closed stops in the pass, the
binding's in `run_pass`). Stated: the state row's `lastSwept` and
`lastListed` are not written by a dropped pass (no save); its counters and its
answer carry it.

### Door 3 and the deferred EF jobs (NL-6c, NL-6d; the land onto `0eda4df`)

Main's NL-6c defers the broadcast-gated arm's EF work past one request's
budget to the queue, and NL-6d defers a corroboration's legs the same way: ONE
job (`ef_deferred_jobs`, its `legs_from` the corroboration's cursor). Where its
bytes rest, and under what bound:

- **The job's bytes** never ride the message (`ef_job_message` carries the
  reference; `r2` and `beef_b64` are empty). They rest whole, written BEFORE
  the enqueue (`ef_deferred::defer`): in R2 under `ef-deferred/<reference>`
  when `BEEF_BLOBS` is bound (now in all three configs, door 3's binding), or
  in D1 as `ef_deferred_chunks` rows of at most 1,000,000 bytes, as many as
  the body needs (under D1's 2,000,000-byte row). No path compares the body's
  length with a cap: the bound is the platform's (one isolate holds the body
  whole, the plan's request-body limit), named in `ef_deferred.rs`. The
  consumer reads them back with a length check (`load`) and the reference
  check at the run (`run_job`: the sha256 of the topics, the BEEF and the
  off-chain values recomputed over what was read), deletes them when the
  job settles (`release`), and the cron sweeps a settled job and its bytes
  after 7 days (`redrive`).
- **The job's "not now" replay** (the arm's admission after the corroboration,
  a run included) goes through `queue::enqueue_replay`, which is door 3's
  `plan_replay`: inline under the room, by key under `mutations/` past it,
  never refused for its size. NL-6d's stated 502 ("a BEEF over
  `QUEUE_BEEF_SIZE_LIMIT` cannot be queued", in the request and on every run of
  a deferred job) is closed by door 3 here: that constant no longer exists.
- **The orphan sweep** lists `mutations/` only (`SWEEP_PREFIX`), so it never
  names, reads or deletes a job's `ef-deferred/` object, live or settled.

So the three are one rule in what they refuse (nothing, for size). Not unified,
stated as a follow-up: the job's object is keyed by its reference, not by
door 3's `mutations/<sha256>/<scope>`. Its bytes are checked twice at the run:
the length (`load`), then the reference, the sha256 of the topics, the BEEF and
the off-chain values framed by length, recomputed over what was read
(`run_job`); a mismatch fails the job and releases the bytes, so no object is
replayed as another submission's. The R2 put is given no checksum (door 3's
is), so a corrupted upload is found at the run, not refused at the put. A job's
bytes whose row was never written (the R2 `put` or the D1 chunks landed,
`JOB_UPSERT_SQL` faulted: `ef_deferred.rs` `put_at_rest`) are named by no job
and no sweep reads them (the orphan sweep lists `mutations/` only), so they
stay until an operator deletes them (the request answered 503, retryable; the
client's re-presentation writes the same key, or deletes and rewrites the same
chunks).

The scheduled tick, in order (`lib.rs` `scheduled`): the ad sync; the R2
orphan sweep's one pass under its own 30 s race (`SWEEP_BUDGET_MS`, door 3's
fold); the stale deferred graphs (#555); the deferred EF jobs' hand-back and
keep sweep (`ef_deferred::redrive`, NL-6c/6d: two D1 reads; up to 20 quiet jobs sent to
the queue again, a send and a touch each; up to 50 jobs settled over 7 days
ago deleted with their bytes, two deletes each; no race of its own); then the GASP step
under its guarded 240 s belt (`GASP_SYNC_BUDGET_MS`), and the passes after it.
The 240 s belt bounds the GASP step alone: the sweep and the hand-back run
before it, outside it. The jobs' RUNS are the queue consumer's
(`ef_deferred::run_job`), never the tick's. `POST /internal/beef-blob-sweep`
runs one pass of the same sweep function on demand.

