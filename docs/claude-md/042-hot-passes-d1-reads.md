## The hot passes' D1 reads (bsv-low #643, #644, #645, W1.6)

The tick's signers and payouts backfills (`settle_signers_candidates_sql`, `spender_payouts_candidates_sql`) read
their pending rows through two partial indexes under their own predicates (`idx_pot_signers_pending`,
`idx_pot_payouts_pending`), never the whole `pot_records` (22,591 rows to 2 on the fleet fixture's local D1).
The app layer's per-block tip mark (`OWED_STALE_ON_TIP_SQL`) is an index range over the block's seven-block window
(`idx_pot_unspent_recovery` on `(spent, recoveryHeight)`), never every unspent pot (6,944 rows to 1 at a block
whose window holds none). `/health/invariants.networkSeenTotal` reads the one row `count_network_seen`, kept by
`network_seen`'s insert and delete triggers and backfilled once behind its own row (27,000 rows to 1), so no writer
may `INSERT OR REPLACE` into `network_seen`. Pins `crates/low-app-layer/tests/d1_hot_bounds.rs`, the ceilings in
`tests/support/cursor_measure.rs`, the figures in `docs/D1-BUDGETS.md`.

NS-COST-BAR-1 (the owner's cost word of 2026-10-18; the 24-hour census of 2026-10-17). The tick's proofless-watch GC
(`ops::PROOFLESS_WATCH_GC_SQL`) probes `pot_beefs` and `transactions` by key for each watched txid, never a list built
over a store (63,638 rows to 389 on the fixture). `retiredUnprovableTotal` reads `count_pot_beefs_unprovable`, kept by
the triggers of the membership set `pot_beefs_unprovable_set`, which `pot_beefs`' own triggers keep idempotently
because its writers `INSERT OR REPLACE` (20,839 to 1). `txRetiredTotal` and the expired-unproven total read
`count_transactions_retired`, the same shape over `transactions_retired_set` (17,438 to 1 each). The index janitor's
backlog is `count_pot_unspent_kind` (unspent pots per lock class, kept by `pot_records`' triggers) less the hour's
young pots through `idx_pot_unspent_created` (13,887 to 8). The four relatch censuses are a rowid range plus a
partial index of their NULL tier. The tick and `/health/invariants` count their own rows read by family
(`d1_rows_read_<family>_total`, `/health/invariants.d1RowsRead`) against the daily budget in
`tools/lane-499/ceilings.json` `d1RowsReadPerDay` (prod 20 M, beta 60 M). The keeper's `rust-chaintracks` count of
headers and its split trigger are its own (`docs/D1-BUDGETS.md`, the ask). Pins `d1_hot_bounds.rs` `ns_cost_*`, the
writers under `recursive_triggers` off and on in `ops::tests::ns_cost_*`.

THE COST BAR (bsv-low #635, B-COST-1). Each Worker of the shared D1 (the overlay and the app layer) sums what its
isolate cost the plan in a WINDOW (`d1_ledger.rs`, the shared source: every fetch request at the door,
`cost_on_request`, and every statement the ledger notes, scoped or not, the cron's, the queue's and the Durable
Object's walks included) and adds it to `worker_cost_daily` (migration 343: one row per UTC day and Worker, the
crate's package name) with ONE upsert (`COST_DAILY_UPSERT_SQL`) when the window holds 64 requests, 60 s have passed
since the isolate's last take, or the UTC day moved: at most `ceil(R / 64) + 1` writes per isolate per minute, never
one per request; the write is handed to `wait_until` at the fetch door and awaited after the cron and each queue
batch; a faulted write is restored into the window (a table not yet migrated, D1 overloaded: a delay, not a loss).
`/health/invariants.costBar` serves the last 7 UTC days, each Worker's figures and their total (requests, D1 rows
read, rows written, statements), beside the plan's included quotas per day, which are VARS
(`COST_QUOTA_REQUESTS_PER_DAY`, `COST_QUOTA_D1_ROWS_READ_PER_DAY`, `COST_QUOTA_D1_ROWS_WRITTEN_PER_DAY`, set in the
three overlay configs to the Workers Paid inclusions over 30 days, the ACCOUNT's, for the operator to lower to this
environment's share; unset or 0 is no quota), the ratio per measure and `overQuota` (today's; `true` past any
configured quota, `false` within all, `null` with none configured or the table unreadable), `overQuotaDays`, and the
flush bound. Stated: an isolate's unwritten tail is lost (an under-count); a statement awaited through the bare
`worker` API is not counted (the ledger's seam); a window straddling midnight lands on its first request's day;
cron, queue and Durable Object invocations are not counted as requests (their D1 rows are). No rate limiting is
built (the recommended rule is in the PR, the owner's). Pins `--lib b_cost_1` in both crates (`d1_ledger::b_cost_1`,
`cost_bar::tests`, the two wiring pins); RED against four revert mutants (a statement not costed: the window pin and the
overlay's wiring pin; the 64-request rule dropped; the upsert replacing instead of adding; the over-quota comparison
moved); the app layer's wiring pin is a source pin and was not run against a mutant.

