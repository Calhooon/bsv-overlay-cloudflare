## The dead letters (bsv-low #576, its lens fold, delta fold and delta-2 fold of 2026-10-08)

A mutation the queue dead-letters (a `/submit` or `/arc-ingest` replay that
was not durable on any of its 1 + `max_retries` deliveries, an e1d "not now"
over a predecessor that does not land included) is never lost unseen and
never re-driven blind (`dead_letters.rs`). The main consumer notes each
failed replay's fault and attempt on a SMALL `failing` row (no message
bytes: the queue holds them) and DELETES the key's row on an ack (its bytes
landed, or were refused under an open eviction, and the `RESOLVED` line says
which, delta fold D-L3; one of the two scoped deletes of this never-wipe
table, `storage-ownership.json`'s `delete_scope`; a parked or re-driven
letter so resolved is counted `dead_letters_resolved_total`). It hands back, never
acks, a body that does not decode and a BEEF that is not base64 (lens N4:
they were acked silently), so they dead-letter and are parked too.

The DLQ consumer is the Worker's `queue` export, written out in `lib.rs` as
worker-macros' `event(queue)` writes it, so it gets the platform's own
message objects and reads `attempts` (workers-rs 0.8.5's `Message` hides
it); it branches on a queue name ending `-dlq` (bound in `wrangler.toml`,
prod and beta of `wrangler.low.toml`: `max_batch_size = 10`, `max_retries =
100`, the platform's maximum, `retry_delay = 300`, no DLQ of its own). It
PARKS the message as is in `mutation_dead_letters` (key: subject txid by D5
and the sorted topics; the fault, the attempts, `parked_at`, a history entry
per park, at most 20 kept). PARK FIRST, ACK AFTER: a message is acked only
after its park answered. A park that faults (D1 down, the binding or the
migrations included: the batch no longer throws) is handed back with 60 s
doubling to 30 min from the platform's count (about 48 h over the 100
retries; an hour's outage is ridden by the 6th); its LAST delivery's fault
logs `[dead-letters] LOST <txid> [<topics>] sha256=<bytes' hash> class=<class>`
and counts it BY CLASS (the delta-3 fold, D3-L3): `dead_letters_lost_total`
for a `fault` letter or one whose class was not read (the honest loss to
alarm on), `dead_letters_lost_not_now_total` for a `not_now` one (the
designed fate of a flood's tail); both are served from 0 in the counters
(best effort: D1 is usually what faulted). Lens
H1: Cloudflare's queue docs give `retry_delay` no default and the base set
none, so a minute of D1 trouble lost every letter in the DLQ. A redelivery
of the same bytes changes nothing; ANOTHER copy of a parked key (a resubmit,
a different carried ancestry) keeps the LONGER bytes and leaves a `copy`
history entry (lens L2; since #585 door 3 "longer" is what a message
CARRIES: a keyed letter weighs its BEEF, an inline one its message, and the
dropped copy's R2 object is deleted). The `PARKED`, copy and redelivery lines print the
platform's `attempts=` (or `absent`; delta fold D-L2), so a drill that parks
cleanly reads it. At most 2000 letters hold bytes (`parked` +
`redriven`; a row is one queue message, at most 128 KB, and 20 history
entries; a letter whose BEEF is past the queue's inline room holds its R2
KEY, `r2_key` / `r2_bytes`, and the bytes stay in R2, #585 door 3): a NEW letter past that is not parked, it is handed back with the
same backoff, counted once as a letter on its first DLQ delivery
(`dead_letters_ceiling_deferred_total`, `attempts == 1`) and on every
delivery (`dead_letters_ceiling_deferrals_total`, up to 101 per fault
letter and up to 5 per `not_now` letter since #581, below; delta fold D-L1), shown as `ceiling.full`, and LOST after ~48 h at the
ceiling (lens M2: a stranger's "not now" bodies, limit (4) above, fill the
ceiling, not the shared D1).

The ceiling is split by CLASS (the delta-2 fold, D2-M1). The delta-2 lens ran
it: a subject with six unproven, unconfirmed ancestors is "not now" on every
presentation through the PUBLIC gated door, one letter per topic subset (up
to 8,191 on LOW's 13 topics) and per sibling subject. The 3 retries bound
the deliveries of a letter, not the number of letters, so a stranger filled
the 2000 places and every HONEST letter after them (a D1 fault on a real
admission that the door had acked "queued") was lost after ~48 h. Each row
now carries `class` (migrations 168-169), written by the main consumer's note
of each failed replay (the last note wins): `not_now` when EVERY fault of the
replay is the engine's `predecessor_not_landed`; `fault` for anything else,
and for a letter no note reached (an unknown is treated as an honest letter).
A NEW `not_now` letter is deferred (counted on every delivery,
`dead_letters_not_now_deferrals_total`, apart from the ceiling's counters)
at any of three bounds (`ceiling_verdict`, and again inside the park's own
statement, below). Since bsv-low #581 (B-COST-1) a HELD-BACK `not_now`
letter (at these bounds or at the whole ceiling) has its own plan
(`deferral_plan`): handed back for 12 h (`NOT_NOW_DEFER_DELAY_S`, the
platform's longest per-message delay) and given up at its 5th DLQ delivery
(`NOT_NOW_DEFER_DELIVERIES`): LOST, counted
`dead_letters_lost_not_now_total`, its R2 object deleted, ACKED. The 48 h is
kept (the day's bound frees in 24 h) in 5 deliveries where the shared
backoff (60 s doubling to 30 min) took 101, so the one consumer's work per
held-back letter is at most 5 deliveries and a fault letter is never behind
more than that per not-now letter (served:
`/health/invariants.deadLetters.classes.notNow.heldBackDeliveries` and
`heldBackDelaySecs`). A fault letter, a park that faulted and an unreadable
`attempts` keep the shared backoff; the give-up's ack is gated on the class
condition itself (a deferral of a `not_now` letter), not on the count alone
(the B-COST-1 lens's NOTE-2, pinned by `e576f_h1`). Stated (the lens's LOW-1,
chosen over keeping the shared backoff for the first hours, which would break
the bound of 5): the DEADLINE is as before, the ODDS are not. The letter
looks for room 5 times in its 48 h (at 0, 12, 24, 36 and 48 h) where it
looked about 101 times, every 30 min at most; every look runs the park
first, so a place free at a look is taken, but a place that frees and is
taken again BETWEEN two looks (a flood's fresh letters, delivered at once,
taking each freed place of the 1000 share or the day's 200; a third topic
set of the same txid taking the per-txid place) is one an honest `not_now`
letter could have parked under the shared backoff and is now LOST. Such a
letter converges as any lost `not_now` letter does (its client
re-presents it after its predecessor lands, or a GASP peer brings it in).
Pins `--lib b_cost_1_581` (RED with the not-now arm removed: `left: 101,
right: 5`).
- `NOT_NOW_PER_TXID` = 1: one `not_now` letter per txid over all its topic
  sets. Another topic set waits until that letter resolves or is discarded.
  An honest successor is presented under one topic set.
- `NOT_NOW_MAX` = 1000: half the ceiling. Fault letters always keep 1000
  places, however long a flood runs; fault letters themselves may fill all
  2000.
- `NOT_NOW_PER_DAY` = 200: new `not_now` letters parked in a trailing 24 h,
  counted from the held letters' `parked_at`, so a discard frees the day's
  room too. The gated door carries no caller identity ("not a per-identity
  handshake", `submit_gate.rs`), so the bound is per day, not per source. The
  share then fills in five days at the soonest, not at door speed.

The bounds hold under ONE consumer of the DLQ, and they hold under several too
(the delta-3 fold, D3-L1). The delta-3 lens ran the read and the park as two
consumers interleave them: 3 letters of one txid and a share of 1,004. Two
changes fix that:
- Every DLQ consumer is ONE consumer (`max_concurrency = 1` in `wrangler.toml`
  and in prod and beta of `wrangler.low.toml`; the DLQ is low-volume by nature).
- `PARK_SQL` is an `INSERT ... SELECT` whose `WHERE` re-reads the bounds of
  `ceiling_verdict`. D1 runs one statement at a time, so two parks that both
  read room put ONE letter in it. A park that returns no row is read again
  (`unparked`): a redelivery of held bytes (acked), the deferral it now is, or,
  when the room freed again since, a fault handed back with the backoff (never
  an ack).

The read before the park still gives the NEAR line and the deferral's words.
The count the NEAR line prints can be one letter off under a race.

A key that already holds bytes is never deferred: a copy, or a re-park of a
re-driven letter whose replay is now "not now". One row per (txid, topics) was
already the primary key. A re-presentation collapses onto that row: the
history grows (capped at 20 entries), the rows do not. A "not now" letter
keeps its bytes. The cheaper byte-less form was not taken because nothing
could re-read the body after the queue's ack. The health block names the
classes apart: `classes.fault` {`held`, `kept` (1000), `room`} and
`classes.notNow` {`held`, `max`, `full`, `perTxid`, `perDay`,
`parkedLast24h`, `dayFull`}.

What the split does NOT do, stated:
- Honest "not now" letters share the 1000 places and the 200 a day with a
  stranger's. During a flood an honest successor's letter waits and can be
  LOST. That letter converges again only when its client re-presents it after
  its predecessor lands, or when a GASP peer brings it in.
- A stranger who can make a FAULT-class letter at will is outside this bound
  (a storage fault, a body the replay cannot parse that the door accepted).
  None is known; the door builds every enqueued message from bytes it parsed.
  One was found and closed (#585 door 3's lens, E585-D3-L4): a re-presented
  twin whose R2 object the LOST of a deferred "not now" letter deleted was
  noted `fault` by the missing object; that note now KEEPS the row's class.

The ceiling does not drain by itself (delta fold, D-M1): only an ack of a
replay and the operator's discard take a letter out, and a letter that can
never land (exhausted, `undecodable:`, `unparsed:`, a body the engine
refuses for good) holds its place for ever. From 1600 letters (80 %) the
health block says `ceiling.near` (with `nearAt`, `room`) and every park at
or past it logs `[dead-letters] the ceiling is NEAR`. `POST
/internal/discard-dead-letters` (the same bearer), body `{"letters":
[{"txid": "<key>", "topics"?: "<sorted, comma-joined>"}, ...]}`, 1 to 50
keys per call (more is a 400, not clamped), deletes those PARKED letters
(no `topics`: the parked rows of the txid; never a `redriven` letter in
flight, never a `failing` note), at most 50 ROWS per call over all its keys,
oldest parked first (the delta-2 fold, D2-L1: a txid alone deleted all its
rows in one statement, 120 in the lens's run, every row's bytes returned at
once), the second scoped delete of the table
(`DISCARD_SQL`), logs each `[dead-letters] DISCARDED <txid> [<topics>]
sha256=<bytes' hash> bytes=<n>` with its re-drives and last fault, counts
`dead_letters_discarded_total`, and answers `discarded` (with each hash),
`notFound`, `faults`, `notTried` (keys past the call's 50 rows) and `more`
(a txid alone that may hold more rows: call again). A discarded letter's bytes exist nowhere after it:
it is the operator's word, as a re-drive is. A discarded letter whose BEEF is
an R2 object has that object deleted with its row (`r2Key`, `r2Bytes`,
`r2Deleted`, and `r2Fault` when the delete faulted: the row is gone, the
object stays, `wrangler r2 object delete` takes it). A discarded keyed
letter's object is deleted at once; an object nothing names any more (a bulk
discard whose deletes faulted, an R2 audit) is the orphan sweep's, and the
third lever of the same bearer, `POST /internal/beef-blob-sweep` (bsv-low
#585 door 3's fold-4; "The queued BEEF in R2" below), runs one pass of it on
demand.

`POST /internal/redrive-dead-letters` (bearer `INTERNAL_TOKEN`, as
`/internal/reorg`, compared in fixed time since the lens fold, L1), body
`{"limit"?: n, "txid"?: "<key>", "force"?: true}`: `limit` default 25,
clamped to 200. It first returns to `parked` every re-drive claimed more
than 1 h ago that neither resolved nor parked again (a send that never
left, an isolate that died after its claim, a re-driven message dropped on
the way; lens M1), keeping its place and its spent re-drive, counted
`dead_letters_stale_returned_total` and shown meanwhile as `staleRedriven`
and `oldestRedriven`; a wrong verdict (the copy still in flight) sends a
second copy, which is dedup-safe. Then it reads the oldest parked rows (or
one txid's), claims each by a compare-and-set (`status = 'parked' AND
redrives = <read>`) that RETURNS the bytes it claimed (lens L3), and only
then sends those once to `MUTATION_QUEUE` as a fresh message (its attempt
count reset to 0: 1 + `max_retries` deliveries again), stamped `reason =
"redrive"` and its key, so a re-death parks the SAME row with its history.
One claim is one enqueue; a send that answers an error but lands is
reverted and can be sent again by a later call, two copies, dedup-safe
(lens N2). A letter re-driven `MAX_REDRIVES` (3) times that parks again is
exhausted: never selected again, listed in
`/health/invariants.deadLetters.exhausted` (at most 20; `exhaustedCount` is
the total) until the operator removes its cause and forces one more re-drive
by txid (`"force": true`, recorded in its history; lens L5). The health
block also shows the counts by status, `parkedLast24h`, the oldest parked
and the last re-drive, from one index-only aggregate (lens L4, migrations
166-167). Counters `dead_letters_parked_total`,
`dead_letters_redriven_total`, `dead_letters_still_failing_total` and the
four above. Nothing re-drives on its own (S2: a dead letter is the
operator's decision).

The register sentence (D17, lens N7): "A dead-lettered mutation is parked in
D1 (`mutation_dead_letters`) by the worker's own DLQ consumer and re-driven
only by the operator (`POST /internal/redrive-dead-letters`, bearer
`INTERNAL_TOKEN`, at most 200 per call, oldest parked first, one enqueue per
claim, at most 3 re-drives per letter then forced by txid, a claim older
than an hour returned to the parked set by the NEXT lever call, listed on
`/health/invariants.deadLetters`; at most 2000 letters hold bytes, of which
at most 1000 are "not now" letters (one per txid, 200 new a day), so a
stranger's flood of them leaves 1000 places to fault letters; a full
ceiling drains only by an ack or the operator's discard by key, `POST
/internal/discard-dead-letters`, at most 50 letters per call, each logged with the
hash of its bytes). ts-stack's `overlay-express` has no queue and no dead
letter (`Engine.submit` catches per topic and never replays): the whole
lifecycle is our platform's addition, and so are its stated losses (a park
that faults on every DLQ delivery for ~48 h, logged LOST, or for ~8.3 h
with NO LOST line when the platform's `attempts` cannot be read, 101
deliveries at the configured 300 s; a new letter deferred at the ceiling
for as long, the ceiling filling for good with letters that never land
unless the operator discards them; a "not now" letter deferred at its
class's bounds for as long, an honest one included during a flood, which
since #581 looks for room 5 times in its 48 h, 12 h apart, and is given up
and acked at its 5th DLQ delivery, so a place freed and re-taken between two
looks is one it misses; a
discarded letter)."

Limits, stated. The first deferral is read from `attempts == 1`: if the
platform's count is absent, or does not restart at 1 on the DLQ move (the
docs are silent; the drill's `attempts=` settles it),
`dead_letters_ceiling_deferred_total` undercounts and the deferrals counter
is the one to read. Exhausted letters still count toward the 2000 (the
delta lens's optional separate cap is not built): the operator discards
them. The DLQ's retention must exceed the ~48 h window (the
default is four days; the captain's `wrangler queues info` says). A
`failing` note whose message the platform dropped stays, a small row,
counted in `failing`. The stale rule cannot tell a lost re-drive from one
whose replay is slow beyond an hour; its cost is a duplicate. Before deploy
the DLQs must exist (`wrangler queues create overlay-mutations-dlq` for
`wrangler.toml`, a NEW queue; the LOW ones were already the producers'
`dead_letter_queue`) and no other worker may consume them (lens N3). The
dead letters already in a DLQ at deploy park with `FAULT_UNRECORDED` (N5).
The lever's budget at 200 letters is about 400 D1 queries and 200 sends,
inside the paid plan's 1,000 queries per invocation; it is an operator route
outside #499's census (N6); so is the discard lever (at most 50 deletes,
each returning its letter's bytes, at most 128 KB, to hash them, and one
counter). Pins: `cargo test --manifest-path
workers/Cargo.toml -p bsv-overlay-cloudflare --lib e576` (the fold's
`e576f_*`: H1's config and backoff, park-first and the LOST line, M1's
stale return, M2's notes and acks and ceiling, L2 to L5, each RED on
`f8b5525`; the main consumer's shape pin amended for N4) and
`tip_pass::tests` (L1); the route tier
`tools/lane-e576/dead_letter_route_ci.mjs` (`make ci-d1-budget`: a real
"not now" successor dead-lettered and parked through the local queue, the
lever's bearer, limit, one-enqueue claim and ceiling, a re-park with its
history, the health block, RED on `835b80c`; the fold's legs 6 to 9, the
new health fields, a stale re-drive returned and re-driven, a forced
re-drive, a bad-base64 replay parked, RED on `f8b5525`). The delta fold's
pins `e576f2_*` (`m1` a full ceiling, a discard by key that spares a
re-drive in flight, a failing note and another key, then the next letter
parked, and the near line; `m1` the discard body; `l1` one letter, 101
deferrals; `l2` `attempts=` on the three ack lines; `l3` the `RESOLVED`
words per reason), each RED on `28f5d0b` (they do not compile there) and
against its fix reverted alone, and the route tier's leg 10 (a
full ceiling defers a real dead letter, the discard lever's bearer and
body, a discard, the letter then parked; RED on `28f5d0b`). The delta-2
fold's pins `e576f3_*`:
- `m1_a_strangers_flood_leaves_room_for_a_fault_letter`: eight days of a
  flood held to 200 a day and 1000 in all, then a fault letter parked, fault
  letters up to 2000, the NEAR count, the `classes` health, the wiring.
- `m1_one_txid_holds_one_not_now_letter`: five other topic sets deferred, ten
  re-presentations on one row, fault letters not bounded per txid, the class
  of a replay.
- `l1`: 120 rows of one txid taken 50 at a time, oldest first.
- `l2`: NEAR at 1600 and not at 1599, over the real read, its log line in a
  bounded slice.

Each is RED on `66d069f` (97 compile errors with the module grafted) and
against its fix reverted alone (8 mutants). Route leg 11: the real e1d letters
are `not_now`; the share is filled; a real "not now" letter is deferred,
counted apart; the same key as a fault letter is then parked.

The delta-3 fold's pins `e576f4_*`:
- `l1_interleaved_parks_never_overshoot_a_bound`: reads of room, then parks, at
  each of the four bounds; a held key at the full ceiling; a refusal whose room
  freed is not acked; the statement's literals; `max_concurrency = 1` in all
  three configs.
- `l2_every_failed_replay_path_notes_its_class`: six notes, only the "not
  durable" one by the report's sites, `predecessor_not_landed` as the engine
  writes it.
- `l2_the_last_note_wins`: both directions.
- `l2_the_migration_makes_existing_rows_fault_letters`.
- `l2_the_health_reads_both_classes_and_the_day`: `class_counts` over the real
  read, one `day_cutoff`.
- `l2_each_deferral_counts_under_its_class`: and the per-txid bound counts
  `not_now` letters only.
- `l2_the_discard_spans_both_classes`.
- `l3_lost_is_counted_by_class`.

The module does not compile on `f918b72` (33 errors). Over `f918b72`'s
`PARK_SQL` and configs, with only the new helpers grafted, `l1` fails. Each pin
is RED against a revert mutant of its wiring (15 mutants; the lens's A to F
among them). Two earlier pins were amended:
- `e576f2_m1_a`: it seeded past a full ceiling through the park, which now
  refuses.
- `e576f_h1`: the LOST counter is `class.lost_counter()`.

