## A faulted submit leaves one head (bsv-low #559, lens fold and three delta folds of 2026-10-07)

`Engine::submit` inserts the admitted outputs BEFORE it deletes the stale
coins, and deletes them once EVERY insert of that topic landed. The reference
deletes first (`applyTopicStorageMutation`: `removeStaleOutputs`, then
`admitOutput`), catches a throw per topic (`applyStorageMutations`) and
carries on, and never replays; here a fault is survived and replayed, so the
order is ours, an addition. With the delete first, one transient D1 fault on
the insert of a mid-chain head of a non-retaining chain left the chain with no
head, for good.

The invariant, per topic of one submit, for a non-retaining chain: whatever
SINGLE storage call, lookup hook or manager call faults, a call that lands
after its timeout or after it answered an error included, the store never
holds two unspent heads and never no head row: the new head unspent, or the
old one (unspent after a validation read fault, marked spent from the mark
on, so no UTXO is listed until the replay), and no applied row for the
faulted submit, and the queue's replay converges to the new head. (One head
ROW too, except the leftovers named under the limits: a stale coin whose
delete faulted or whose spender's insert did not answer can stay behind as a
SPENT row beside the new head, no UTXO.)

- A fault BEFORE every insert landed leaves the previous coins and NOTHING
  of the transaction. A validation read (the dedup read, since the delta
  fold: a faulted `does_applied_transaction_exist` is the topic's read fault,
  as the reference fails the topic; or a previous coin's `find_output`)
  writes nothing at all, so the kept coin is NOT marked spent. The spent mark
  of a coin the manager retains, or an insert: the outputs that did get
  inserted are taken out again (`undo_inserts`: only a row still unspent and
  consumed by nothing), and the kept stale coin IS marked spent by then, so
  it is not listed as a UTXO until the replay (a state the reference does not
  have: its kept spent rows are retained coins).
- A LOOKUP NOTIFICATION that faults is a fault BEFORE the transaction landed
  (bsv-low #657, lane ENGINE-657; zanaadu-v2 #414), whether it is a stale
  coin's `output_spent` (nothing is inserted) or an inserted output's
  `output_admitted_by_topic` (the inserts stop there and are undone, the
  output whose hook faulted included; no further lookup service is told):
  the stale coins are kept (marked spent, as on an insert fault) and NEVER
  deleted, no applied row, so the replay is judged over the coin it was
  judged with and re-applies the transaction whole, telling the hooks again.
  A deterministic fault answers the same word on every presentation (the
  store byte-equal after the first). Until #657 a notification fault was a
  fault after the inserts: the stale coin was deleted all the same and the
  applied row withheld, so the replay of the same bytes was judged WITHOUT
  the coin it deleted (Zanaadu's registry: the retry read as a first
  deployment and admitted output 0 alone). Option (b), the applied row
  recorded and a durable "notify owed" row settled by the replay, was not
  built: it needs a table and four `Storage` methods for every backend, and
  a deterministic fault would hold an owed row for ever while the topic said
  "applied"; (a) uses the undo #559 already proves and points where
  Zanaadu's atomic admission (bsv-low #657's design, open as PRs #41 to #43)
  goes: a refusal writes nothing. Divergence by addition: the reference
  (`Engine.submit`, `applyTopicStorageMutation`) deletes first, notifies
  after with no retraction, and keeps the output a throwing hook was told
  of. The register gets the sentence (LOW's captain records). Pins
  `e657_a` (deterministic, three presentations, one word), `e657_b` (once,
  then the replay whole and the hook told), `e657_c` (the spend's hook, both)
  in `--test gasp_topic_manager`, each RED on `d370d906`; moved with it:
  `fold559_f1_a_notification_fault_*`, `delta559_h2_x6_*` (H2 stays pinned
  by the applied-row fault and X5), `delta2_559_row6_*`, and
  `error_paths::lookup_service_admission_failure_doesnt_block_submit` (the
  output is no longer held).
- A fault AFTER them (the spent mark of a stale coin, the consumed-by update,
  the applied row) leaves the transaction's outputs and deletes the stale
  coins all the same, as the reference does. `c9921ee` skipped the delete on
  any fault and left two unspent heads.
- A submit that deletes a stale coin FIRST records that coin's transaction as
  applied (the delta fold, H2; `record_spent_coin_applied` in the report when
  that write faults, and the coin is then not deleted). A held coin proves
  its transaction's inserts landed; without the row, the replay of a
  transaction the manager admits with NO previous coin (the opener of a
  chain: every one of this workspace's 16 managers admits on output shape
  alone, and Zanaadu's pf head manager admits a configured genesis) inserted
  it a second time, unspent, beside the output that had spent it.
- A fault at the delete. BEFORE any delete was started (H2's record, or the
  read of the coin, answered an error): if every stale coin is read back
  still held, the inserts are undone (the first case); if one is gone or
  cannot be read, the outputs stay. Once a delete was STARTED nothing is
  undone, whether it answered an error (the second delta fold, M1) or did not
  answer (a finalize submit's bounded call; the delta fold, H1): a statement
  can land after its caller was told it failed or stopped waiting, the coin
  can be read back held and be deleted a moment later, and the undo then left
  no head. The outputs stay beside the stale coin (marked spent), with no
  applied row, and every order converges: the replay first finds the coin and
  finishes the delete (or finds none and is recorded with its outputs held);
  a successor first makes the replay a dupe (H2).

Who replays: the queue (`/submit`, `/arc-ingest`) replays a faulted submit
up to 3 times (`max_retries`), then the message goes to the dead letter
queue, whose consumer parks it in D1 (bsv-low #576, "The dead letters"
below); only the operator's lever replays it after that. GASP replays only a transaction whose outputs are NOT held (its UTXO
failed, the cursor stayed, the next tick walks it again): one whose outputs
landed is known to the walk and is never submitted again, so its applied row
is written by its spender (H2) or by a later submit of it at the door.

A successor that found no previous coin while a predecessor's landing is
UNKNOWN is reported as a fault (`predecessor_not_landed`), nothing of it is
written and it is not recorded as applied (#559 for one that admits nothing;
lane E1D, bsv-low #575 and zanaadu-v2 #365, 2026-10-08, for one the manager
admits WITHOUT its coin, the pf head manager's case: it was inserted and
recorded, and the predecessor, landed later, stood unspent beside the tip).
"Landed" is an applied row in the topic or an output held there. Known four
ways: the engine saw the predecessor fault (one invocation's memory, every
door, the finalize submit included), or the store says so
(`Engine::unlanded_predecessor`, any invocation, never at a finalize submit)
of an unlanded transaction that is a PREDECESSOR because (a) its body is in
the BEEF and it spends a coin the topic holds (or a coin of another such
transaction); (b) its body is in the BEEF, it spends no coin the topic holds,
the manager NAMES the output the walk spends of it (`identify_needed_inputs`
over the transaction that spends it) and a dry run of the manager over that
body with no coins would admit that named output (the OPENER, E1D: the cure
D17 named; a manager `Err` there is "not now", its typed refusal
`NoAdmissibleOutputs` is not); or (c) its body is NOT in the BEEF (a PROVEN
successor carries none) and the manager names the outpoint as overlay history
(D13's word; an `Err` names nothing). The dry run asks only of a NAMED output
(the E1D lens fold, H1): run on every unheld body, a manager that admits on
shape made a spend of a shape-admissible output this node never held (a
revocation of an ad it never saw; a stranger's own few-sat SHIP output) "not
now" on every presentation, three replays and a dead letter each. A
successor that admits nothing starts the walk from every input; one that
admits starts it only from the inputs the manager NAMES, and the engine's
memory looks only at those too (the lens fold, L1), so under a manager that
names nothing (15 of this workspace's 16) an admitting successor is asked
nothing, as in the reference, and its BEEF is not even parsed; a successor
that admits NOTHING is still asked of every input, so it waits for, or has
landed first, a carried body that spends a coin the topic holds (case a):
there the store differs from the reference's, which records the successor and
never admits that body (the E1D delta fold, L3). The manager is
asked over the SUBJECT-NAMED BEEF (BRC-95 atomic, what the lookup services
get; the lens fold, M2): over the submitted bytes a manager that parses
`from_beef(_, None)` took the wire-LAST transaction of an out-of-order BEEF
and named an ancestor's inputs, and the cure turned itself off.

The door lands a CARRIED predecessor first (the lens fold, M1; the walk's rule,
at the door; `Engine::land_carried`): when the question names an unlanded
predecessor whose body the BEEF carries (cases a and b), that body is
submitted on its own to the topic (its atomic BEEF out of the successor's, no
off-chain values, never a broadcast), ancestors first on an explicit stack,
and the successor's topic is then judged again over the coin it now finds.
The first that does not land ends it: the successor waits. Each link is
ADMITTED once (the E1D delta fold, L4): a link blocked by the one under it is
asked only a dry run and writes nothing, and is admitted for real once that
one landed. Each body is WALKED once per topic of the submit: the successor's own SPV walk
already covered every body it reaches without crossing a proven one, so
those are not walked again; a body reached only through a proven one gets
its own walk, trusting what the submit already walked. The submit's 256
reads bound EVERYTHING the door reads past the subject's own validation and
writes (the delta fold, M1): the question's reads, each landing's (its
applied row, one coin per input, and its writes' one read per coin, charged
before it starts) and each re-judgement of the successor after a landing
(its applied row, one coin per input, charged BEFORE the landing: a landing
whose re-judgement does not fit is not made). A carried chain too deep for
them is "not now"; the links that landed before the reads ran out stay
landed and the replay goes on from them. A wide successor lands what the
256 leave room for after each re-judgement (one per presentation at 240
inputs, none at 252). Not charged, and
stated: a landing's fault-path reads (the read-back of its coins, the undo of
its outputs, one each) and the deep delete's walk of retained history (as in
any submit). Nothing is landed into a topic whose manager or any lookup
service READS off-chain values (`TopicManager::reads_off_chain_values`,
`LookupService::reads_off_chain_values(topic)`, both DEFAULT `true`; the
delta fold, L1): the landing has none to give, the predecessor's own submit
would then be a dupe and its values never told, so that topic waits for the
predecessor's own submit. Every manager and lookup service of
`overlay-discovery` answers `false`; a consumer's that does not say lands
nothing first (683dffd's answer for it). The worker's queue replay carries no
off-chain values at all (`MutationMessage` has none): on LOW a faulted
submit's values were already lost at its replay, before and after this. Each
landed body is reported (`MutationReport::landed_predecessors`, ancestors
first; the delta fold, L2). Before a body is landed the engine asks the
caller's predicate (`Engine::set_landing_guard`, once per body, before its
submit and its reads; the delta-2 fold, L2): the worker installs its
eviction ledger (`admit_fast::landing_guard`) at every engine it builds, so
a body under an OPEN eviction, or one whose ledger read faults, is not
written, no lookup service is told, the successor's topic is "not now"
(`landing_refused_evicted_total`; a fault `admit_fast_ledger_unreadable_total`).
A gated door's accept of the successor does not readmit the predecessor's
row: it is the network's word on the successor, whose EF carries the
predecessor's outputs and not the predecessor, and a pending accept can turn
out an orphan; the predecessor is readmitted by its own word (its gated
submit, a MINED proof, `/admin/readmit`) and the successor's replay lands
after that, or its dead letter waits for #576. After the write the worker
still guards each landed body like the subject's own write
(`admit_fast::guard_landed`, at `/submit`, the queue replay and
`/admin/readmit`; the belt for a row opened while the landing wrote): one
under an OPEN eviction is re-evicted, counted
(`admit_fast_reevicted_after_write_total`); an unreadable ledger is counted
and logged and asked no more (the retry dedups and lands nothing). The peer
crawler guards its subjects not at all (pre-existing) and its landings only
before the write (its engine carries the predicate); a GASP finalize lands
nothing. A subject that already HOLDS an output in the topic (its own
earlier submit's leftover: the delete started and faulted, D17 M1) does not
wait: its replay finishes it (the lens fold, L4: a proven head spend naming a
decoy was "not now" on every replay); one read, only on the way to "not now".
"Landed" needs
a clean answer, so a read that faults or the question running out of its
reads is "not now" too (the delta fold, M1 and M2). Two bounds, both ours
(E1D's reads, an absent named body's applied row and outputs, are counted in
both as an unproven body's; a dry run reads nothing and runs at most once per
body the reads reached).
The question costs at most 256 store reads per SUBMIT over every body it
reads, in every topic of the submit together (the third delta fold, M1:
`PREDECESSOR_READS_PER_SUBMIT`; a later topic's question starts from what the
earlier ones left). It is the question's ONE bound (bsv-low #791, FIX-791-C,
the owner's ruling, record 901 item 2): every read counts, a proven or landed
body's included. Until it a topic also stopped at 16 reads spent on bodies
neither proven nor found landed (`PREDECESSOR_READS`, the second delta fold,
M2), which FIX-791-B (616a226) counted late for a coin read into a carried
body; that count bounded an honest hand's unproven DEPTH (about eight carried
single-input bodies: beta's two parked JOINs counted 16 and 18 on 4ec0507),
never the cost the 256 already bound, and it is gone with its constant. The
reads made are FIX-791-B's, read for read and in order. Its cost: the first
topic of a submit that asks can spend the whole 256 and leave a later topic's
question "not now"; no LOW submit's question reads in two topics (`tm_pot`
admits the JOIN's covenant and names nothing, `fix791c_e` audits all 16
managers; the spend-proof heal, a settle and its BUMP under both, is
`tm_pot`'s D17 (a) class, asked of every input, and reads nothing there
because the pot's body is absent and unnamed, pinned by `fix791c_e` too), and
the per-topic share returns the day one does. The boundary pins restated for
the 256 (`--test gasp_topic_manager`): `delta559_m2_x7_*` (a head chain's
question runs out at head 87, its landing does not fit at heads 85 and 86;
it was head 11 under the 16), `fix791_a` (85 funding hops read 256 and
record, one read more is "not now"; 8 hops recorded, refused under the 16),
`fix791b_b` (all three shapes record), `delta2_559_m2_y2` (six and 85
unproven single-input parents record, 86 run out). The design is in bsv-low
`docs/DESIGN-791-HOP-LEDGER-2026-10-20.md`. A `predecessor_not_landed`
fault keeps 320 characters in `MutationReport::summary` (120 for every
other site), so the dead letter keeps the budget's figure. A GASP finalize
submit does not ask the store at all (its graph passed the anchor check, its
in-graph parents were submitted just before it and the sequence stops at the
first that does not land); it keeps the engine's own memory.

`Engine::set_finalize_submit_budget` bounds each storage call, lookup hook
and manager call of ONE transaction's finalize submit (the write section no
deadline drops) against one deadline: a call that has not answered is dropped
ALONE and is that call's fault, no call is started after it, and the SUBMIT
runs to its end (never a drop between two writes); the undo has one more
allowance. The UTXO fails and the cursor stays (the worker sets 30 s).
`/admin/startGASPSync` runs under the same guarded 240 s race as the scheduled
step and answers 504 when it is dropped. Pins: `cargo test -p
bsv-overlay-engine --features memory-storage --test gasp_topic_manager i559`,
`fold559`, `delta559` (the delta lens's X4 to X9, each RED on `33e78fb`),
`delta2_559` (the delta-2 lens's Y1 and Y2, a finalize over a node with 17
landed parents, rows 2 and 6 of its table; the M1 and M2 pins RED on
`e24f962`), `delta3_559` (the delta-3 lens's M1: the 256 reads of one submit
to the read, and two topics sharing them; RED on `5ecf49c`) and `e1d` (lane
E1D: `e1d_a` Zanaadu's run on the GASP path, `e1d_b` the door with a proven
successor in both classes, `e1d_c` the opener with and without its body,
each RED on `8d147d7`; `e1d_d` and `e1d_e` what did not change) and
`e1d_fold` (the E1D lens fold: `h1` the lens's revocation of an unseen ad,
`m2` a subject-first BEEF, `m1_a` the door landing a carried predecessor and a
carried chain, `l4` a replay over a named decoy, `l3` the walk's capped reads,
each RED on `683dffd`; `m1_b` the landings' bound; `e1d_c` and `e1d_d` were
amended, both RED on `683dffd`) and `e1d_delta` (the E1D delta fold: `m1`
the read count of one submit over carried spends, to the read, `l4` each link
of a carried chain admitted once and walked once, `l1` a predecessor's
off-chain values never taken by a landing, each RED on `0da3a82`; the
worker's `admit_fast::tests::e1d_delta_l2`, RED on `0da3a82`, a source-shape
pin) and `e1d_fold3` (the delta-2 fold: `l2` the door asking the landing
guard before it lands, RED on `f057acc` with the API grafted inert; its
route-tier cell `tools/lane-e1d/landing_guard_route_ci.mjs`, run by `make
ci-d1-budget` over a real open eviction row, RED on `f057acc`). The pin of the
opener limit (`limit_opener`) is retired: `e1d_c` is its cure.

The GASP walk re-asks the predecessor FIRST (E1D, an addition to D13): a
PROVEN node whose own output the no-coin dry run ADMITS no longer ends the
walk blindly (the reference stops there). Its manager's named inputs are
asked, and those neither held nor landed are requested from the peer (or
the chain fetcher), so the predecessor joins the graph and its finalize
submit comes first; one that does not land stops the graph and the UTXO
waits for the next tick (the gap guard); one the peer cannot serve prunes
(D14). When every named input is held or landed, or the node spends
nothing, the walk stops as the reference's. The "landed" reads of one node
are capped at 16 (two per transaction at most; the lens fold, L3): past them
an input is requested, as on a read fault. A predecessor whose manager
answers a permanent `Err` in the anchor replay (pf_name's terminal
`head_race`) now holds the cursor below its successor's UTXO (D15's
contract), where the base recorded the admitted tip alone (lens N2). For
pf_name the re-ask does not widen #555 (its dry run refuses an untracked tip
on a fresh node); a STATELESS manager that admits on shape AND names its
inputs would walk to its genesis on every bootstrap, where the reference
stops at the tip (lens N1). Pins `e1d_a`, `e1d_e`, `e_admitted_output_*`
(the extra names call, stated), `e1d_fold_l3`.

The limits, stated. (1) Two faults in one submit: an undo is separate calls,
and one that faults too leaves the inserted output beside the kept coin
(`undo_insert_output` in the report). A successor that spends it before the
replay no longer brings a double head back (the replay is a dupe, H2); the
kept coin's spent row stays behind. (2) A lookup hook that faulted is told
again on the replay since #657 (the transaction is re-applied whole over the
coin it kept; under GASP its outputs are not held, so the UTXO fails and the
walk submits it again), so a lookup service's hooks must be idempotent; the
reference tells nobody twice. A hook that faults DETERMINISTICALLY holds the
transaction out for good (three retries and a dead letter at the door, the
cursor held under GASP) with the stale coin kept and marked spent, so the
topic lists no UTXO for that head until the hook is fixed: the cost of the
rule, stated. (3) The lookup
services are told of a stale coin's spend, and of each inserted output,
BEFORE the transaction has landed (the mark and `output_spent` run before
the inserts, as in the reference): on an insert fault, or a notification
fault since #657, the store keeps the old
head while every lookup service was told it is spent, and an output that was
inserted and undone was told as admitted, with no retraction. The replay
heals it; after the dead letter the split stays until the next head. (4) The
store's answer for a body the BEEF does not carry is the manager's word: a
manager that names nothing (or a predecessor it does not name) leaves a
PROVEN successor recorded as in the reference, and a successor the manager
admits without its coin is asked only of its named inputs, so the 16
workspace managers' admitted successors (a SHIP update over an ad this node
never saw) are recorded as in the reference, the phantom included. A named
input that never lands (a decoy no peer serves, with the real predecessor
landed and holding no coin) keeps its successor "not now" at the door,
where GASP prunes it (D14), unless the successor already holds its output
(L4 above). A successor whose predecessor's body is ABSENT converges only
when the predecessor lands (its replay, a GASP peer, a resubmit); after its
dead letter every successor at the door is dead-lettered too until an
operator re-drives it, a frozen chain at the door on a node with no GASP
peer (the lens fold, M1: the 2026-08-26 phantom-ack class). What converges
by itself: a carried predecessor that lands (in the successor's own submit);
an absent one that lands while the successor still has replays left (its
own replay, a GASP peer serving the chain, a resubmit), the successor's next
replay then landing over its coin; and on a node with a GASP peer, a chain
whose successors were dead-lettered, which the walk brings in from the
peer. What needs the operator's lever: a dead-lettered predecessor, and every
successor dead-lettered while waiting for it (the predecessor landing later
does not bring a dead letter back). The lever, bsv-low #576 (built; see
"The dead letters" below), parks `low-overlay-mutations-dlq` in D1
(`mutation_dead_letters`) and re-drives it on
`POST /internal/redrive-dead-letters`, at most 200 letters per call (default
25), oldest PARKED first (the order the letters died, not chain order: a
successor can die first, a re-parked predecessor moves to the back and the
main queue runs a successor and its predecessor concurrently, so re-drive
the predecessor BY TXID first, then the rest; lens N1); each replay is the
same bytes through the same door,
dedup-safe, and a letter is re-driven at most 3 times. What the lever
does NOT heal: a predecessor that never lands whatever replays it, carried
or absent (its manager fails it for good, its own walk refuses it, its
landing or its re-judgement does not fit in the 256 reads, a decoy no peer
serves): the replay is the same refusal and its successors are "not now"
at every presentation, re-driven or not (the delta lens, N7), until an
operator removes the cause. A finalize submit asks only the engine's memory,
so a successor whose named predecessor the peer pruned is recorded as in
the reference. The reference (ts-stack `Engine.submit`, `f999e0c1a`)
records every topic that did not fail, whatever its predecessor: each
"not now" here is a delta. At `/submit` an admitting successor's "not now"
is the S2 queued ack (the STEAK names what will be admitted once its
predecessor lands, and nothing is held until the replay); the dry runs and
the names call are manager CPU inside the Worker's cap, whose breach is the
platform's error and never a record. Pre-existing and not widened: a graph
deeper than the budget (#555; deferred and resumed since, with a per-graph
budget), the unbounded anchor verify (#557). A "not
now" over a BEEF above 90,000 bytes answered 502 on every presentation
(#568): CLOSED by #585 door 3 and its fold-2 (a body past the queue's inline
room rides by key in R2, and the door refuses none for its size; "The queued
BEEF in R2" below). It cannot tell a faulted predecessor from one nobody submitted
yet: the successor is "not now" until it lands. And a transaction that admits
nothing, found no coin and whose question needs more than 256 reads over the
submit's topics, whatever its bodies are (a landed body costs one read by its
applied row or two by a held output; an unlanded one two and one more per
input: 86 single-input parents nobody holds, proven or not, or 43 under two
topics; since FIX-791-C there is no per-topic 16 inside it), is "not now" on
every submit, where the reference records it: three retries and a dead letter
each. The question never follows the BEEF past a constant. (5) What D1 does with a statement whose caller stopped waiting, or was
answered an error, is not known here; the engine assumes it may still land,
at every door. A delete that never lands leaves the stale coin's spent row
until that transaction's replay at the door finishes it (GASP does not replay
a held head), or for good once a successor spent the new head first; an
insert that lands late leaves it the same way. (6) H2's row is per transaction, not
per output: a transaction with several admitted outputs of which only some
landed (a second insert that landed after its timeout) is a dupe once a
successor spent one of them, and the output its undo took out is not put
back. (7) "Landed" reads `applied_transactions` (lens N4, traced against
`storage-ownership.json`, `rebuild_class: chain`): a wipe of that table
ALONE makes every spent-and-deleted transaction read "not landed", and a
re-presented old head whose own row went with it would have the door land its
carried chain again from the opener, a second head beside the tip for a
manager that needs its coin. Never wipe it without `outputs` (a full rebuild,
which re-lands from nothing and converges). (8) A successor that is also a
predecessor cascades (it lands once its own predecessor does); N replays of
one write nothing but the manager's own idempotent state (lens N5, pinned by
`e1d_fold_m1_a`'s dupes). (9) The landings, by the delta lens's notes. N1: a
stranger's BEEF makes the node submit bodies it was not asked to admit, each
one the stranger's to submit directly (bound by txid to the subject's input
ancestry, into the subject's topic only, under the same manager and walk):
no new admission. A landed body skips the route's per-subject steps other
than the eviction guard (L2 above): the `network_seen` latch, the pending
watch and the census do not see it. N2: a landed body is a whole submit
(recorded, its lookup services told, its faults under #559's rules) that
nobody acks; a landing that does not land makes the successor "not now",
and the queue replays the SUCCESSOR's bytes, which land it again. N3: a body
reached only through a proven one gets its own walk (L4 above) and one that
fails it, or whose sources the BEEF lacks, does not land: the successor is
"not now" at every presentation, as on `683dffd`; not pinned. N4: two
successors in flight carrying one predecessor are two submits of one body,
which #559's rules cover (idempotent inserts, H2's record, one applied row);
not executed (`MemoryStorage` does not interleave). N5: GASP is unchanged by
the landings (a finalize never lands). N6: the replay that finishes a
subject already holding its output (the lens fold, L4) trusts that output;
one written by a finalize over a predecessor the peer pruned, or one an
eviction stripped of its predecessor's rows, is recorded over an unlanded
predecessor: the pruned case is limit (4), the eviction L2's guard.

### The hop ledger names a JOIN's hops (bsv-low #791, FIX-791-C; the owner's ruling, record 901 item 1)

The client's hop post is best-effort, so a JOIN reached `tm_lowfund` over hops
the ledger never saw: the JOIN was recorded and the hops' spend was not (beta's
two parked letters, `docs/DESIGN-791-HOP-LEDGER-2026-10-20.md` in bsv-low).
`LowFundTopicManager::identify_needed_inputs`
(`crates/overlay-discovery/src/pot/lowfund_topic_manager.rs`,
`join_hop_inputs`) now NAMES, for a JOIN (a transaction with a pot covenant
output, as `tm_pot` recognises it), each input whose source body the BEEF
CARRIES and whose spent output is a P2PKH (the rule the manager admits by),
in input order. Nothing else is named: a hop is no JOIN, an input whose source
the BEEF does not carry is never named (its lock cannot be read; a proven JOIN
presented alone names nothing and is recorded as before), bytes that do not
parse name nothing. The bound: the names are the JOIN's own inputs, never a
walk; no source is hydrated. For an honest JOIN that is the covenant's two
seats' hops; for a stranger, any number (the covenant check reads the
script's head and tail only, so any covenant-shaped output over N carried
P2PKH-sourced inputs names N), bounded by the submit's 256 (`fix791c_d`).

So the door lands each named carried hop first (D17 rule 2: the hop's dry run
admits its stake, an opener), ancestors first, each landing charged to the
submit's 256, and the JOIN then finds both coins: its admission marks each
stake spent, tells the lookup services (`ls_pot`, which indexes `tm_lowfund`
outputs into `pot_records`, records the JOIN as the spender), and deletes it (D17 rule 1; the hop's change stays
held, its applied row stays). A hop the ledger already holds is found as a
coin and landed nothing (no second applied row, no second insert). The 256
counts READS: a landed body's inserts (every P2PKH output of a hop) are its
own submit's writes, the ones its direct public submit makes, multiplied by
at most the landings the 256 allows (about 60 single-input bodies); the D1
per-invocation statement limit the 256 is sized against is the register's
stated unknown.

A JOIN whose named carried hop does NOT land (the landing guard refuses it
under an open eviction, its walk could not run on an unmarked replay, or its
landing does not fit the 256) is "not now" in `tm_lowfund`, where `0673eea`
recorded the JOIN alone there; `tm_pot` asks nothing and admits the pot all
the same, and a hop before it in input order that did land stays landed. It
is money-neutral (the hop's spend was unrecorded either way) and D17's
designed answer: the hop's MINED proof (or the operator's readmission) lets
the replay land it, else a `not_now` letter under #576's bounds. Pin
`fix791c_f` (RED with `join_hop_inputs` answering nothing: `left:
["tm_pot", "tm_lowfund"]`).

The engine change it needs (`Engine::successors_waiting`): a successor that
found SOME of its coins is now asked too, of the inputs the manager names that
the topic does not hold AND whose bodies the BEEF carries, and again after
each landing while one is left. Before, a found coin ended the question, so a
JOIN over two unposted hops landed the first and recorded without the second.
An absent named input is still no reason to wait once a coin was found
(`e1d_fold_l4`, a head spend over a held genesis that also names a decoy, is
unchanged). Under a manager that names nothing (the other 15) nothing more is
asked: one names call per such topic, no store read. Not at a GASP finalize.
For any consumer manager that NAMES inputs (Zanaadu's), this widens the
question: a carried named input that is unlanded is landed first even when
another input's coin was found.

On GASP the names are asked only for a proven node whose dry run admits
(`find_needed_inputs`): a JOIN under `tm_lowfund` admits nothing (its one
output is the covenant), and a node's BEEF there carries no sources, so the
walk is unchanged.

Pins (`--test gasp_topic_manager`, each RED on `0673eea`): `fix791c_a` (two
unposted hops land, both stakes told spent by the JOIN, the changes held; RED
`left: []`), `fix791c_b` (one hop held: the other lands once, the replay a
dupe; a JOIN alone names nothing; RED `[0]: landed once, left: []`),
`fix791c_d` (a stranger's JOIN over 2 to 200 named P2PKH bodies lands what the
256 hold: 2, 8, 5 of 40, 2 of 120, 1 of 200; the submit's reads at most its
own validation and writes plus 256), `fix791c_e` (the audit of the 16
managers over a JOIN, a hop, a settle and a sweep: only `tm_lowfund` names,
and only the JOIN's 2; a JOIN under `tm_pot` and `tm_lowfund` reads exactly
the sum of each alone; the spend-proof heal under both reads each topic's
applied row and coin and nothing more, RED with the absent-body name check
removed: `tm_pot` reads 5 and waits), `fix791c_f` (above), `fix791b_a` extended (beta's two letters each land
their JOIN's two hops, in 23 and 21 reads, the stakes gone, the changes held;
its old assertion, the JOIN recorded, kept). Two mutants: the found-a-coin
entry removed (RED `fix791c_b`), the loop ending at a found coin (RED
`fix791c_a`, `fix791b_a`: one hop landed of two). `--lib lowfund` in
`overlay-discovery` (`names_a_joins_carried_p2pkh_hop_inputs_and_nothing_else`).

