## The stored-rows reader (bsv-low #585, E585-land; the land fold-6)

`crates/overlay-cloudflare/src/stored_rows.rs` (test-only) reads a D1 export
(and the queue bucket's objects saved in a directory) natively, before a
deploy of the streaming door, so a stored BEEF the door would refuse is named
first. Every path CALLS the Worker's own read (the land lens E585-LAND-L3):
the stored BEEFs (`transactions`, `transactions_evicted`, `pot_beefs`) by the
Worker's `hex(beef) AS beef` and `d1::beef_of_hex_column` (so a BEEF stored as
hex TEXT is its ASCII bytes and refused, as at the Worker; the one reader of
EVERY Worker read-back of that column since the land fold-7, E585-LAND-DELTA-L1,
`OutputRow::into_output` and `reorg_sweep`'s transactions leg included, which
keep an empty read-back as an empty BEEF as before; pinned by
`d1::tests::every_hex_beef_read_back_calls_the_one_reader`, RED on `6c7f527`),
then
`beef_limits::read_beef`, `own_proof` and `transaction_from_beef`; a parked
letter as the lever re-drives it (`dead_letters::redrive_message`) and the
consumer reads it (`queue::read_for_replay`, its R2 object through
`queue::replay_object`; the `r2_key` column is not read); a deferred record by
`gasp_deferred::read_deferred_graph` over the shipped statements and D1's
column types. The run prints a `SUMMARY` and a `VERDICT` line and FAILS on any
refusal and on any `UNREAD` row (an object not in the directory, a record's
part missing). Run: `STORED_ROWS_INPUT=<export.sql> STORED_ROWS_R2_DIR=<dir>
cargo test --manifest-path workers/Cargo.toml -p bsv-overlay-cloudflare --lib
stored_rows::read_the_export -- --ignored --nocapture`. Pins
`stored_rows::self_test` (`e585_land_f6_l3_*`: a letter through the consumer's
own read, a deferred record as the Worker reads it, hex TEXT refused, an
unread row failing the run; each RED on `e2c561c`, grafted). Left, stated: a
table or column the export lacks reads as empty, and the deferred tables are
given their own migrations first, as the Worker's first request would.

