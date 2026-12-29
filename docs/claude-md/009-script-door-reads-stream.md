## The script door reads the stream (D8, bsv-low #585 door 1; the doors lens fold of 2026-10-09)

`Engine::verify_scripts_only` is the walk the gated `/submit` runs before a
broadcast (register row D8): the reference's `tx.verify('scripts only')`, every
unproven transaction the subject reaches executed, a proven one trusted as it
stands, no tracker asked. Its verdicts are unchanged: only the INTERPRETER
refuses (`ScriptVerificationFailed`, the route's 400 `script-refused`); a
structural fault is `ScriptWalkInconclusive` and the door's own bound
`ScriptWalkOverBudget`. A structural fault still goes on and the network
judges; a breach of the door's budget the gated route now answers "not yet"
(503 `walk-could-not-run`, the request forwards nothing), never a refusal and
never an admission (the owner's ruling of 2026-11-17, applied to every limb of
this door on 2026-12-28; until then a work or a memory breach went on to the
network). Both counted,
`submit_script_walk_*_total`.

**The rule.** A valid BEEF is never REFUSED for its size or its counts, and
never left unjudged for a count of the body. Until #585 the door had four
bounds on the BODY: 64 unproven transactions, 256 inputs per transaction, 512
KB per transaction (`DoorBudget`), and the parse's own (`beef_limits::parse_beef`,
`ENGINE_BEEF_LIMITS`). All four are gone from the door. What it has is a
BUDGET of limbs, each estimated from the bytes before it is spent, each a
breach the gated route answers "not yet" (the request forwards nothing: not
broadcast, not admitted, not queued), never a refusal and never an admission
(the ruling above; `DoorBudget::max_item_work`'s doc states the served
answer). The static pass that judges the limbs over every reachable input names
the FIRST one passed in the walk's order, and each `submit_script_walk_over_*`
row counts the bodies whose first breach is its limb. The gated door stops at
that breach; the pass that learns which roots a walk in order asks reads on past
the item limb only where roots are asked or computed (a submit's own walk, the
GASP anchor), and there reads each lock once (`script_door::Source`).
`script_door.rs` reads the bytes the caller holds three times:

0. THE SIZING (`stream_sizing::estimate`): the frame's lengths and counts,
   with no allocation and no hash, give what the next two reads will hold.
   Past the memory limb the stream is not opened.
1. THE INDEX: bsv-rs 0.4.0's `BeefStream` cuts the body one element at a time;
   the door keeps, per raw transaction, its txid and the place of its bytes
   (offset, length), and per BUMP the txids its level 0 carries. Measured: 78
   bytes per element (1,500 elements, 117,376 bytes).
2. THE WALK, from the subject, in the order of the walk before #585. A
   transaction is read IN PLACE at its offset (its fields' places, no script
   copied), a source's output by the offset of that output (one word per
   output of a source the walk spent from). No whole-body copy, no hydrated
   `Beef`.

The door does not use `BeefIndex`: it serves no lookup and no offset, and its
fold refuses bodies the door has always walked (an input naming no EARLIER
element, a transaction nothing spends; pin (h)'s parent-and-child BEEF with no
funding).

**The work limb** (`DoorBudget::max_work_bytes` 64 MiB; `memory_limit` 128 KB
is the interpreter's element limit, the unit of the estimate and not a bound on
the BEEF). Charged per input from the bytes before that input runs: script
bytes + hash opcodes x 128 KB + signature checks x `max(the transaction's
bytes, sig_check_floor)`. A breach, and the interpreter's own memory limit
tripping, are counted `submit_script_walk_over_budget_total`. What the count
bounds held down is otherwise linear in the body: each element is cut once,
each judged transaction laid out once, each source's outputs located once; and
an input whose scripts hold no signature check is run with NO copy of its
transaction (the interpreter reads the other inputs and the outputs only for a
signature's digest; that copy per input was the O(n^2) the 256-input bound was
for).

**The signature floor** (`DoorBudget::sig_check_floor`, 64 KiB; the lens's
E585-D12-M1). Until the fold a check was charged its transaction's bytes
alone. The digest follows the transaction; the EC verification behind it does
not (about 90 us native, whatever the transaction weighs), and the 64
transactions and 256 inputs #585 removed were what bounded the verifications
of SMALL transactions: a chain of 106 byte `OP_CHECKSIG OP_NOT` transactions
bought a verification for 152 bytes of budget, and 17,000 of them (1.8 MB)
walked `Ok` at 3.9 % of it (90,000 at 20 %, 9.6 s native, by the lens). With
the floor the budget bounds the EC verifications of one walk at 64 MiB / 64
KiB = 1,024. Measured natively: 1,000 walk in 87 ms in the release profile
(1.4 to 1.8 s in a debug build), and the 17,000 stop at the 1,024th in 108 ms.

F was chosen against LOW's shapes, as the pin
`door_low_shapes_sit_under_a_quarter_of_the_work_budget` measures them (before
the floor in brackets): the real covenant settle and refund (5 hash opcodes, 4
signature checks: a CHECKSIG and the stated `OP_3` CHECKMULTISIG) 924,112
bytes each, 1.4 % of the budget (676,284); a coin 30 P2PKH hops deep
5,902,188, 8.8 % (3,941,856). LOW's JOIN is TWO seats (bsv-low
`template_tx_sizes.rs:76`; the real funding fixture of the covenant legs is
one: two P2PKH inputs, the 3,150 byte pot lock, no change). The pin builds it
over the real pot lock with each seat's coin 40 unproven P2PKH hops deep, the
deepest unproven ancestry the fleet's record names (bsv-low
`DECISION-LOG-spite-relay-2026-07.md:1327`, a JOIN-funding hop's "~40-tx"
ancestry, before the harness fetched proofs): 82 inputs, 16,132,638, 24.0 %
(the delta lens's E585-D12-DELTA-N5; at 42 hops a seat it is past a quarter,
and it walks to its end up to 169 hops a seat). The nine-seat JOIN three
hops deep (36 inputs, 7,082,619, 10.6 %; 4,740,838 before the floor) is NOT
LOW's shape: it is kept as a STRESS shape.
A P2PKH input is charged 196,739 bytes (it was 131,394), so 341 of them in one
walk are the budget (it was about 490) and 85 a quarter of it. At 128 KiB the
same shapes would be 14.1 % and 11.7 %, and 256 P2PKH inputs the budget: the
lower floor keeps more of a valid BEEF judged for a bound of 0.1 s.

What the floor changes for a body under the old bounds (the frozen table, 13
of its 39 rows): the `work` figure of every walked input with a signature
check; and a CHECKMULTISIG whose key count is a COMPUTED value, which was
charged the most keys the element limit admits (3,971) at its transaction's
bytes and run, is now 260 MB by the estimate and never run at the door (the gated
route answers "not yet"). That closes one of `DoorBudget`'s three open residuals.

**The memory limb** (`DoorBudget::max_memory_bytes`, 48 MiB; the lens's
E585-D12-L3). What the door holds beside the body follows the body's element
COUNT and a BUMP's LEAVES, not its bytes. Measured natively by the lens and
again by the fold's pin: 77,086,752 bytes of heap for a 9,900,010 byte body of
900,000 minimal transactions (the index, 49 bytes a bucket, its tables
doubling), and 108,544,792 for a 9,830,056 byte body holding ONE BUMP of 2^18
leaves (the SDK's `Leaf`s, `bump_root`'s tables, the proven set), each beside
the body in a 128 MB isolate. The sizing read charges, before anything is
allocated (`script_door::DOOR_CHARGES`, each derived from a size and pinned
against it by `e585f_l3_the_charges_are_derived_from_the_sizes`): KEPT, 450
bytes a raw transaction, 96 an input, 24 an output, 114 a txid a BUMP proves;
IN HAND, the heaviest element, a BUMP at 576 bytes a leaf or a raw transaction
at 4 bytes a byte, 360 an input and 168 an output (the stream's element, then
the walk's layout and a signed input's digest view). Each is an UPPER bound
(a growing buffer three times its contents, a hash table three times its
buckets at the fullest load, native sizes): the pin holds the measured peak
under the estimate for six shapes, 1.3 to 5.3 times over. A breach is
`ScriptWalkOverBudget { limb: DoorLimb::Memory }`, counted
`submit_script_walk_over_memory_total`, the stream never opened (the call
holds 250 bytes on both lens bodies), the gated route "not yet".

**The scripts' parse is the limb's too** (the delta lens's E585-D12-DELTA-M1).
bsv-rs cuts a script into one 32 byte `ScriptChunk` per chunk (natively; 16
on wasm32), and the door's census and `Spend` each parse and clone both
scripts, a reached signature check clones them again for its subscript, and
the interpreter pushes up to three EMPTY stack entries per opcode (`OP_3DUP`),
which its 128 KB memory limit does not count. None of it is a frame charge:
until the fold a 1 MB `OP_NOP` lock was estimated 4.0 MB and peaked at 67.5
MB, walked `Ok`, and an 8 MB one 540 MB (on a PROVEN source too: never bounded
before #585; on an unproven one #585 had lifted the 512 KB stop). Each input's
two scripts (the locking script of the source it spends, proven or not, and
its own unlocking script) are now charged, beside the frame's estimate and
BEFORE either is parsed (`script_door::script_parse_charge`, from a chunk count
that allocates nothing and is pinned equal to bsv-rs's parse,
`e585f2_m1_the_chunk_count_is_the_sdks`), 512 bytes a chunk and 8 a byte. A
breach is the memory limb, and the input is never parsed. Measured, the peak
of the live heap a script byte (native, a lock of 262,145 chunks so every
growing buffer is at its slackest, the frame's own 4 included): `OP_NOP` 98,
`OP_0` 169, `OP_NOP`s then a reached `OP_CHECKSIG` 162, `OP_3DUP` 241 and with
a reached `OP_CHECKSIG` 258, `0x01 xx OP_DROP` 66.7, `0x01 xx` unlocking 62.5,
ten 100,000 byte pushes then `OP_CHECKSIG` 6.7. THE WORST known is an ERROR
path (the doors delta-2 lens E585-D12-DELTA2-L1): bsv-rs's `Spend::error`
clones the stack into the error, so `OP_3DUP`s over empty entries (uncounted
by the interpreter's 128 KB limit) then a refused `OP_VERIFY` is 265 a byte at
262,145 `OP_3DUP`s and 297 at 349,526 (a stack of 1,048,581 entries, just past
a power of two: the doubled buffer and the clone at once). So 520 a one-byte
opcode (524 with the frame's 4) is 1.76 times the worst natively, and about
3.5 times on wasm32 by arithmetic (a chunk 16 bytes and a `Vec` 12 there,
about 150 a byte; not run); 8 a byte is 3 times the pushes' 2.7 past the
frame. The interpreter's own limit covers the element BYTES (a trip is `limb:
Work`); this charge covers what it does not count: the chunk records and
their clones, the subscript, the stack ENTRIES and the error's clone of them. How it composes: the frame's estimate is the most the walk
holds apart from the input being run (the heaviest transaction in hand counted
once, the interpreter's raw copies of the unlocking script among its 4 bytes a
byte); the scripts' charge is the EXPANSION of one input past those bytes,
held while it runs. `WalkStats::memory_bytes` is the frame's plus the largest
input's charge. What it costs a valid BEEF: an input whose two scripts are
about 96,000 opcodes (or a 1 MB `OP_NOP` lock) is left unwalked, the gated
route "not yet"; data
pushes are 8 bytes a byte (a 1 MB push is 8 MB); LOW's covenant leg (6,608
script bytes) is charged 1,282,178 in all, 2.55 % of the limb.

The default's arithmetic: a 128 MB isolate, less, for a 10 MB request (the
figure the arithmetic is made at: since NL-6 the route caps no body, so a
heavier one is the isolate's), the request's body, the completed BEEF the
route hands the door (a second copy of up to as much) and the EF batch (the
route's 2 MB bound, twice while it is serialized), 24 MB, less 56 MB left for the module, the runtime, the
allocator's fragmentation and what a native estimate does not see of wasm32:
48 MiB, three eighths of the isolate. It lets through a BUMP of up to 72,944
leaves (690 bytes a level-0 leaf), a single transaction of up to about 12 MB
whose walked inputs' scripts are few chunks (above), and a 10 MB body of one-input, one-output P2PKH transactions (191 bytes each,
charged 570: 30 MB). It stops about 89,770 one-input, one-output transactions of 60 bytes (5.4 MB; the L3 pin); a transaction with no input or no output is invalid bytes since bsv-rs 0.4.2 / 0.4.3 and refused by every parse first.

Measured (native, debug profile, `tests/script_door_stream.rs`): a 2,122,796
byte BEEF whose subject is 2,112,195 bytes with 300 inputs over 100 unproven
parents (101 unproven transactions, 400 inputs executed) is walked in about
0.2 s, peak heap of the walk 3,889,524 bytes beside the caller's body (8.6 MB
by the estimate): 1.84x its largest element, which is the stream's one element
in hand (the SDK's copy of the transaction being cut, with its buffer's
slack). That ratio is of a transaction that is mostly one script: a
transaction of 200,000 empty outputs is 5.9x its bytes (10.7 MB for 1.8 MB),
which is what the per-output charge is for.

Parity for bodies under the old bounds: the 31 pins of `script_verification`
unchanged, and the table `tests/script_door_fold.rs` `e585f_n2` (the lens's
N2: 39 deterministic bodies, the door's answer frozen per body, statistics and
error text, and the SHA-256 of the whole). It holds the real covenant legs
intact and tampered, P2PKH in its V1, V2 and atomic frames, a subject that is
proven, absent, not a txid or in upper case, a diamond chain, the value rule, a
funding that is txid-only or absent, a mixed transaction tampered four ways,
the budget's edge on both limbs, the memory trip, `OP_NUM2BIN`, a false script,
and a BEEF cut short, with a trailing byte, with a BUMP flag of unknown bits.
Run on `8c92671` it differs on 13 rows, the fold and nothing else (above).
The lane's 27 bodies run on `d6d2774` were a one-off and are not in the tree;
what `d6d2774` answered that the stream does not: a BEEF cut short is
`BeefParseError` on both, in the stream's words (`invalid BEEF at byte 297:
Truncated { needed: 25 }`), and limit (3) below.

Limits, stated. (1) The door is reached through the gated route, whose own
steps stand BEFORE it and are not this door's. At its entry the route reads
two limbs from the frame, nothing parsed: the PROOF limb (a body whose BUMPs
carry more nodes than `DoorBudget::max_proof_nodes` is answered 413; "The
proof limb" below), then the frame's MEMORY limb
(`DoorBudget::frame_memory_stop`, 503 `walk-could-not-run`). What follows
holds for a body inside both. Since NL-6 the route caps no
request and its ONE read of the body (`ef::GatedRead::of`; one more where a
missing source was fetched and merged: `beef_limits::parse_beef`, the
streaming door, then a HYDRATED `Beef`; `EF_BEEF_LIMITS` is a name only, no
count or size is compared) refuses invalid bytes only (since bsv-rs 0.4.2 / 0.4.3 a transaction
with no input or no output among them); then the route's EF work budget
(`ef_deferred.rs` `IN_REQUEST_SUBJECT_EF_BYTES` 256 KiB,
`IN_REQUEST_BATCH_EF_BYTES` 2 MiB): past it NL-6c DEFERS the work (202 and a
poll, the job run by the queue consumer through the same arm, the door
included), never a 429, once the door's static limbs were read
(`Engine::door_estimate`, which answers a `DoorEstimate`: the `WalkStats` as
`stats`, and `item_work`, which a walk's own statistics do not name): a body
past one is "not yet" there, not deferred. The arm walks with
`Engine::verify_scripts_only_with_estimate`, that walk answering a
`DoorEstimate` from its one static part, and the log line and `Server-Timing` of
a walk that passed print `item=` from it.
The pin's 2 MB subject passes the DOOR; through the
route it is deferred, and the job's run meets the door. That read hydrates
the body before the work, the item and each input's script memory are judged,
and the two entry limbs and the isolate are all that bound it. Before the
entry's memory limb and the one read, the isolate alone did (the land lens
E585-LAND-M1, measured natively, release, on `7730e20`: a 9,900,010 byte body of 900,000 minimal
transactions peaked at 1,427,616,056 bytes in the route's parse and EF
conversion; since bsv-rs 0.4.2 the route's parse refuses that body at its
first element, `NoInputs`; a body of as many VALID transactions was not
measured through the route; the wide BUMP, 2^18 leaves in 9,830,056 bytes, 190,320,572
in each of its three parses, then the door stopped at its memory limb in 250
bytes; both bodies are past the frame's memory limb, so the entry now stops
them unparsed). (2) The body is the caller's
`&[u8]`: the door adds one element and the index beside it, it does not make
the route stream its request. (3) A body the stream refuses for its bytes
(trailing bytes, a BUMP whose nodes disagree, a BUMP leaf flag or a V2 format
byte with unknown bits) that `Beef::from_binary` parsed is `BeefParseError` at
the door (the network judges), where it was walked. Through the route no such
body reaches the door since NL-6: the route's own parse is the same decoder
and refuses those bytes first. A subject txid in upper
case is walked (it was "not in the BEEF"); a transaction with a
non-canonical varint is refused by the stream (`BadVarint`), as by every
parse. (4) A
transaction's length is its raw bytes (it was the SDK's re-serialization: the
same for canonical varints), and a script is the raw bytes (it was the SDK's
parse written back). (5) wasm32 was not measured: neither the time of 1,024
verifications nor the heap under the 48 MiB. (6) The WORK
estimate still charges its one script byte to a bignum round, to
`OP_NUM2BIN`'s allocation and to an opcode that copies an element (`OP_DUP`,
`OP_CAT`, `OP_PICK`; the lens's N7); since lane DOOR-ITEM-LIMB the ITEM limb
charges each of them by the bytes it can touch (`DoorBudget::max_item_work`,
`item_census.rs`), so they are no longer bounded by the body alone. (7) The memory estimate is conservative, so a valid BEEF that
would have fitted can be answered "not yet" at the gated door (present it
proven, after its block): the walk's own tables are charged
to every transaction though only a walked one pays them, so 10 MB of
one-input, one-output transactions under about 113 bytes each is past the
limb. (8) The sizing read
is a second reader of the frame: a frame the stream reads that it does not
follow would be walked unestimated. The pin
`e585f_l3_the_sizing_follows_every_frame_the_stream_reads` holds it over three
frames, every cut and three changes of every byte (4,355 bodies the stream
reads, 2,025 it refuses, on bsv-rs 0.8.13, 0.8.14 and 0.8.15 alike; an earlier SDK read 5,358), and if a later SDK reads a frame it does not, the walk answers "over
budget" rather than run unestimated. Re-run it at every bsv-rs bump. The
"over budget" is answered AFTER that read (the delta lens's E585-D12-DELTA-N1):
the index is built, then the frame is found unfollowed. The door and the census
share the rule (`stream_sizing::StreamEstimate::admission`: `Open`, `Over`,
`Unfollowed`; a frame the sizing does not follow is given to the stream, which
refuses every such frame today, and a read it DOES make is over the limb).
Checking before the stream would turn every malformed body (a BEEF cut short)
from the stream's parse fault into a memory breach, the table's rows with it.
The bound of that unestimated read, if a later SDK makes one: one pass of the
stream over the caller's body, one element in hand and the index (the census:
its two passes), which follows the element count and the BUMP leaves (the
lens's 108 MB for a 9.8 MB body), made once before the answer. (9) The
scripts' charge rests on bsv-rs 0.4.0's parser and interpreter (a chunk of 32
bytes, the clones of `Spend::new` and the subscript, empty stack entries
uncounted): `e585f2_m1_the_scripts_charge_is_above_the_measured_heap` and the
chunk-count pin are re-run at every bsv-rs bump.

Pins. `cargo test -p bsv-overlay-engine --features memory-storage --test
script_door_stream -- --nocapture`: `e585_d1_a` the 2 MB / 300-input body
walked, `e585_d1_b` 260 REAL signatures over 66 unproven transactions walked
at 76 % of the work budget (the pin asks for a fifth of it left; the lens's N5:
its 400 inputs sat at 98 %) and a corrupted one refused at the last input,
`e585_d1_c` the work budget stopping 300 digests of 2 MB from the bytes,
`e585_d1_d` the index pass. On `d6d2774` a, b and c are RED for the bounds
(`ScriptWalkOverBudget ... has 300 inputs (limit 256)`; b, resized, for its
65th unproven transaction, run by the delta lens: "more than 64 unproven
transactions to execute") and d for its
heap bound (355,684 bytes beside the chunk against 133,368 allowed), not for
that word (the lens's N3). `--lib e585` (the door's layout of a transaction
against the SDK's parse; the index per element; the fold's two above).
`--test script_door_fold -- --nocapture`, each run on `8c92671` (the file cut
at its marked line): `e585f_m1_a_chain_of_17000_*` (RED: walked, `Ok(WalkStats
{ unproven_txs: 17000, inputs_executed: 17000, .., work_bytes: 2584000 })`)
and `e585f_m1_the_work_budget_bounds_*` (RED: 152 bytes a check);
`e585f_l3_900000_minimal_transactions_*` and `e585f_l3_one_bump_of_2_18_*`
(RED: walked, the call's heap at 77,086,752 and 108,544,792 bytes);
`e585f_n2_*` the table (RED on its 13 rows); `e585f_n4_*` the lens's N4, the
`sig_ops == 0` shortcut: a mixed transaction whose sig-less input's sequence
(or the lock time, or an output) is changed after signing is refused AT THE
SIGNED INPUT, and seven scripts that read the lock time, the sequence, the
version (`OP_VER`), a hash or `OP_CODESEPARATOR` are judged the same with and
without the copy of their transaction at versions 1 and 2 (green on `8c92671`,
where the shortcut already was). Against the shortcut taken for EVERY input
both are RED by their own assertion (the delta lens's E585-D12-DELTA-N3): the
first walks the mixed transaction (a P2PKH signed SIGHASH_ALL | FORKID beside
two sig-less `0x01 0x42` over `OP_DROP OP_1`) with the signed input FIRST,
then at 1 ("mixed, signed first: intact: Err(ScriptVerificationFailed { ..,
input_index: 0, .. })"; with it at 1 alone the mutant panicked inside bsv-rs);
the second's pairs (the seven reader locks spent by `0x01 0x42`, bare and
behind `OP_0 OP_IF OP_CHECKSIG OP_ENDIF`) guard the SDK, not the shortcut, so
it holds a CONTROL first, that same signed-first transaction walked `OK
inputs=3` ("the control needs its transaction: REFUSED input 0: .."). Below
the marked line: `e585f_a_breach_names_its_limb` and
`e585f_l3_the_memory_estimate_is_above_the_measured_heap`.
`--test script_door_parse -- --nocapture` (the delta lens's DELTA-M1, the file
run on `74c2c15` as it stands): a 1 MB `OP_NOP` lock on an UNPROVEN source and
on a PROVEN one, an 8 MB lock, and the route's shape (a small subject over an
unproven parent whose unlocking script is 1.9 MB of `OP_1`), each stopped at
the memory limb before any parse, at a peak of 1,584,568, 1,587,388,
12,581,644 and 3,151,800 bytes (the pin holds the peak under 4 bytes a byte of
the body and a MiB, and under the limb); RED on `74c2c15`: walked `Ok` at
67,555,578, 67,555,578 and 540,436,602, and the 1.9 MB parent at 136,364,598
before the interpreter's stack limit tripped (`limb: Work`). And
`e585f2_m1_the_scripts_charge_is_above_the_measured_heap` (ten shapes, each
stopped by a limb equal to its own measured peak; RED on `74c2c15`, `OP_NOP`
walked under 25,691,292; the land fold-6 added the two error-path shapes and
asserts the worst it measures is past 290 a byte with the charge at least 1.7
times it: "the worst measured: OP_3DUP to a stack just past 2^20 then a
refused OP_VERIFY at 297.0 a script byte; the charge 524 is 1.76x it", peak
103,810,642; RED on `e2c561c` by the shape's absence, "the worst shape
measured is 258.0 a script byte, the error path's 297 is not among the
shapes").

