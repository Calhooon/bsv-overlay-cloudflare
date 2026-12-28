## The census reads the stream (bsv-low #366; #585 door 2; the doors lens fold of 2026-10-09)

`submit_census::census_verdict` classifies every `/submit` served on an
UNGATED path: would the same bytes have survived the gated arm's pre-network
structural checks? Measurement only: a log line and durable counters
(`/health/invariants.submitReadinessCensus`), never a refusal, never a change
of any request's answer. Three states: `gated-ready`, `would-fail(reason)`,
`could-not-evaluate(reason)`.

**The rule.** A body is CLASSIFIED whatever its size. Until #585 a body over
2 MiB was `could-not-evaluate(body-over-eval-bound)`: not looked at. That
stop is gone (`MAX_CENSUS_EVAL_BYTES`, the verdict's variant), and so is the
census's own bounded parse (`CENSUS_BEEF_LIMITS`). The third state has three
reasons: `mined-claim-unverified`, `subject-ambiguous` and
`ancestry-over-memory`.

The verdict is two things. (1) The gated arm's OWN functions, called on the
same bytes in the arm's order (`ef::beef_to_ef_batch`,
`routes::subject_ef_over_cap`, `ef::proven_subject_raw`): no second spelling
of the arm's checks, as before. (2) The census's one addition, the ancestry
check behind a green (is any data-carrying transaction outside the subject's
in-BEEF ancestor closure?), which read a hydrated BEEF and now reads the
STREAM: `AncestryShape`, two reads through bsv-rs 0.4.0's `BeefStream`, one
element in hand, into a number per raw transaction and a pair per input that
spends another transaction of the BEEF. Measured: 143 bytes for the 5,243,030
byte pin (2 transactions, 1 BUMP); 74 bytes per element over a 1,000
transaction chain.

**One reader** (the lens's E585-D12-L1; the land lens E585-LAND-L2, the land
fold-6). Over the parser of before NL-6 the streaming reader was stricter than
the arm's (a byte after the frame's end, a BUMP leaf flag or a V2 format byte
with unknown bits, a BUMP whose nodes disagree): the arm took those bytes and
would broadcast, and the doors lens fold answered their ancestry from a second,
hydrated parse of the arm, counted apart. Since NL-6 (`fc019c8`) the arm's
parse runs the same bsv-rs decoder as the stream, so it refuses those bytes
first and the census answers `would-fail(parse)` at step (1). The fallback, its
second spelling of the ancestry check (`outside_ancestry_by_the_arms_parse`
over `ef::parse_as_the_arm`) and its counter are GONE (Rule 10, one reader): a
stream that refuses the bytes is NO ANSWER (`Ancestry::Unread`), the third
state, never a green. `submit_census_stream_refused_total` and its health field
`submitReadinessCensus.streamRefused` are removed with it: they were added in
this land (not on `7730e20`), never deployed, and read by no dashboard, cell or
repository (a durable row of that name, if any, is simply no longer served).

**The memory of the ancestry read** (the lens's E585-D12-L3). `AncestryShape`
reads the same stream as the door, twice, so it holds the same element: on the
lens's wide BUMP (2^18 leaves in 9.8 MB) the SDK's BUMP element, 108 MB
natively, twice in sequence. Its own table is small. It is bounded the same
way: `stream_sizing::estimate` under `CENSUS_CHARGES` (the stream's element,
128 bytes a transaction and 24 an input kept) against `CENSUS_MEMORY_BYTES`,
the door's 48 MiB, before the stream is opened, under the DOOR'S rule
(`StreamEstimate::admission`, one function; the delta lens's E585-D12-DELTA-N1:
before the fold the census did not look at an unfollowed frame at all; now a
read the stream makes of a frame the sizing did not follow is
`ancestry-over-memory`, after that read, as at the door, limit (8) of the door
above). Past it the ancestry is NOT
read and the verdict is `could-not-evaluate(ancestry-over-memory)`
(`submit_census_reason_ancestry_over_memory_total`,
`submitReadinessCensus.wouldFailAndUnevalReasons.ancestryOverMemory`): no
green. On the lens's two bodies: the wide BUMP is `ancestry-over-memory` (151
MB by the estimate; up to 87,381 leaves are read), after the arm's own parse
at step (1) held 190 MB natively; the 900,000 minimal transactions of the lens
are `would-fail(parse)` since bsv-rs 0.4.2 (`NoInputs`, the arm's own parse at
step (1)): no body is refused for its transaction count (before 0.4.2 they were
`would-fail(ef-over-cap)`, the arm's 429, after its whole-body parse and EF
conversion of 1,427,616,056 bytes natively, the land
lens E585-LAND-M1) and before any stream read: no body is refused for its
transaction count since NL-6.

**No green on a non-answer** (the lens's E585-D12-L2). The verdict's last step
is one function, `verdict_of_ancestry`: a covered ancestry is the only green;
a stray, a read not made for its memory and a read no reader answered are the
third state. Pinned there (the mutant that answers `GatedReady` on either
non-answer is RED), and through `census_verdict_under` with a body: a valid
BEEF whose BUMP carries 2^12 leaves is `gated-ready` under a budget that holds
its read and `ancestry-over-memory` one byte under it. No body reaches the
other non-answer (`Unread`) through `census_verdict`: step (1)'s parse is the
same decoder as the stream. A stream refusal maps straight to it
(`StreamRead::Refused => Ancestry::Unread`), pinned by
`e585f2_n2_the_fallbacks_non_answer_is_never_green` (re-stated by the land
fold-6: RED against the refusal mapped to `Covered`, and by the shape on
`e2c561c`, where the refusal went to the fallback: "a stream refusal is no
answer, mapped at the one seam").

Where it meets NL-6, stated: `ef.rs` `beef_to_ef_batch` and
`proven_subject_raw` parse with `beef_limits::parse_beef`, the streaming door,
which refuses INVALID bytes only, then hydrate a `Beef` (`EF_BEEF_LIMITS` is a
name only: no count or size is compared). So no body is `would-fail(parse)`
for its size or its counts; the census adds no size or count check of its
own and calls the arm's functions, so it moves with `ef.rs`.
The census has no EF-size check since NL-6c (the arm defers that work, 202,
and refuses nothing for it): a body past the EF budget is classified like any
other; `submit_census_reason_ef_over_cap_total` stays in the read table, never
bumped again. The memory of a census pass is
therefore the arm's hydrated parse and EF conversion plus the small index;
only the index and the stream's element are #585's. The arm's parse runs in
step (1), BEFORE the census's own bound is reached, and nothing but the
isolate bounds it (the land lens E585-LAND-M1: 190 MB natively for the wide
BUMP, 1.43 GB for the 900,000 minimal transactions): on wasm32 such a body is
the isolate's to survive, with or without the census's limb.

Limits, stated. The classification is synchronous on every ungated submit,
and a body past 2 MiB (the route caps no body since NL-6) is now WORK where it
was skipped: the arm's parse, the subject's EF conversion, the sizing read and
two stream reads (each hashes every transaction once); not measured on
wasm32. The durable row `submit_census_reason_body_over_eval_bound_total`
stays in the read table
(`submitReadinessCensus.wouldFailAndUnevalReasons.bodyOverEvalBound`: a total
counted before is still served) and is never bumped again. `beef_limits::CENSUS_BEEF_LIMITS` has no production caller
left (the lens's N6: NL-6's file, theirs to drop).

Pins: `cargo test --manifest-path workers/Cargo.toml -p
bsv-overlay-cloudflare --lib e585 -- --nocapture`. Door 2's: `e585_d2_a` (a 5
MB valid BEEF is `gated-ready`, one whose SUBJECT is the 5 MB is
`gated-ready` too (until NL-6c it was `would-fail(ef-over-cap)`, the arm's
429; the arm now defers it), one with two tips is
`could-not-evaluate(subject-ambiguous)`; RED on `d6d2774`, grafted:
`CouldNotEvaluate(BodyOverEvalBound)`), `e585_d2_the_streams_ancestry_*` (the
stream's answer equals the hydrated parse's, kept verbatim in the test, for
every transaction of every body named as the subject, the client fixture's
bodies and a source written after its spender included),
`e585_d2_the_ancestry_index_*`. The fold's:
`e585f_l1_a_body_the_stream_alone_refuses_is_the_arms_verdict` (re-stated
over NL-6 and by the land fold-6: a trailing byte and a flag byte with unknown
bits, and two tips behind a trailing byte, are `would-fail(parse)` at step
(1); the census source holds no second reader; RED on `e2c561c` by the shape:
"the census reads the ancestry through ONE reader, the stream:
`parse_as_the_arm` is a second"), `e585f2_n2_*` (above),
`e585f_l2_a_body_the_census_cannot_evaluate_is_never_guessed_green` (RED
against both mutants) and `e585f_l3_the_ancestry_read_is_not_made_past_its_memory`.
The pre-#585 pin `census_over_eval_bound_is_uneval_not_a_guess` is retired: it
pinned the stop.

