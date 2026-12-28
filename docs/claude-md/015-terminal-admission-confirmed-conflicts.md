## Terminal admission and confirmed conflicts (bsv-low #602)

For an Arcade-terminal subject, the courier presence fold retains the mined
height. Mined presence still admits (#214); mempool presence is a live race,
never a readmission or a SEEN witness. It answers retryable while the admission
is young or unknown, and the standing 422 while aged. Mempool presence is not
memoised and is counted as `submit_terminal_judged_race_total`.
A courier-mined acceptance answers `admit;desc="mined"` and leaves
`network_seen` unlatched. Readmitted and courier-mined Accepted subjects start a pending watch, which
must read a broadcaster's SEEN before latching.

Before proof retirement, a bounded conflict pass samples eight live,
unverified pot BEEFs, including retired and readmitted ones. It reads each
subject's actual inputs and the network's spender hints. Only a different,
content-addressed transaction consuming the same input with an indexer's
positive mined height triggers `evict_txid_everywhere`, the existing reversible
shadow move. Mempool competitors, unrelated bytes and courier faults evict
nothing. Failed reads remain candidates for a later pass; this sampling gives
no fixed convergence deadline. The fetcher has a separate 24-call budget.

Stated (the E602 lens fold, 2026-10-12). The pending watch's and the refusal
callback's evidence checks still read mempool presence as "a courier holds
it" and KEEP a refused pot (the #214 belt): such a pot is evicted by the
conflict pass after its competitor mines, not by the callback. The pass is
counted from 0 (`admit_fast_conflict_scanned_total`,
`admit_fast_conflict_evicted_total`, `admit_fast_conflict_faults_total`) and
summarised on the retire-pass line (`conflict: scanned= evicted= faults=`);
both callers pass the `WOC_API_KEY` secret (none is installed today). A
courier-mined subject's watch cannot latch while Arcade stays terminal: its
`network_seen` comes from the merkle bar or a later live SEEN; a witnessed
accept latches at once and starts no watch. The courier's `blockheight` is
trusted as the chain's word, unverified against chaintracks, for the #214
admission and for a competitor's confirmation: an orphaned block's height
evicts once, reversed by the pot's MINED push; or admits once, taken back by
the conflict pass when a competitor mines or by the retire pass when both
couriers go clean. A candidate whose stored BEEF does not read is counted a
fault and logged (`[conflict] <txid prefix>`). The race word applies
to EVERY Arcade-terminal status, not only a conflict-shaped one: an aged,
non-conflict REJECTED subject one node still holds is the 422.


The one-time historical repair (bsv-low #607) runs from the scheduled tick and
`POST /internal/repair-conflict-spenders` (empty body or `{}`, `INTERNAL_TOKEN`
checked before any database setup). `conflict_repair::REPAIR_LIMIT` is 16
ledger rows per pass, including unrelated reasons, with no courier requests.
The pass uses at most 39 D1 calls including its counter batch, excluding schema
boot and notification delivery; a finished pass uses one state read.
Migration 346 adds `conflict_spender_repair`: the first pass freezes the
ledger's highest rowid, each pass advances its cursor, and the final pass
stamps `done_at`. A completed repair performs only its state read, including
when called by the operator; there is no reset lever. Open conflict reasons
with valid outpoint, competitor and positive height use #605's existing
`record_conflict_spender`. Confirmed and foreign pointers are preserved;
the repaired pointer stays unconfirmed until the chaser verifies its proof.
A write fault leaves that row for retry. Four `conflict_spender_repair_*_total`
counters (`scanned`, `repaired`, `skipped`, `faults`) are served from zero on
`/health/invariants`; the lever returns those pass counts and `done`. Counts
are best effort: a lost checkpoint may replay a page, and a lost counter
flush may under-count. The owed judgement is unchanged. Pins: `e607` in
`--test e602_convergence`.

