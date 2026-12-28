//! The stored-rows reader (bsv-low #585, lane E585-land): before any deploy
//! of the streaming door, every BEEF the Worker keeps at rest is read through
//! the SAME functions the Worker reads it with, natively, from an export of
//! the D1 (and the R2 objects the queue keeps), so a stored body the door
//! would refuse is named before the door meets it. Read-only: it opens the
//! export in an in-memory SQLite and writes nothing anywhere.
//!
//! What is read (the readers NL-6 moved onto the stream, `fc019c8`). Each
//! path CALLS the Worker's own read, never a second spelling of it (the land
//! lens E585-LAND-L3), so the reader can neither accept a row the Worker
//! refuses nor refuse one it accepts, with ONE exception, the raw-transaction
//! columns (below): their Workers' readers are the app layer's
//! (`hopsweep::sweep_output_sats`, `owed::refund_output_sats`,
//! `record_post::potrefund_chain_row_is_own`), which this crate does not link,
//! so those columns are read with bsv-rs's own readers the app layer's call
//! (`Transaction::from_binary`, `sighash::parse_transaction`): the verdict on
//! the bytes is the same, the spelling is not the app layer's.
//! - `transactions.beef` and `transactions_evicted.beef` (the engine's store:
//!   `D1Storage::beef_has_proof`, `reorg_sweep`'s own BUMP,
//!   `proof_fetcher`'s `subject_from_beef`), keyed by `txid`, and
//!   `pot_beefs.beef` (`pot_beef_has_proof`, the pot lookup's
//!   `transaction_from_beef`): read back as the Worker reads them, `hex(beef)
//!   AS beef` decoded by `d1::beef_of_hex_column`. A BEEF stored as hex TEXT
//!   is then its ASCII bytes, which the door refuses, as at the Worker.
//!   (An eviction moves a row into its table's `_evicted` twin, and a
//!   readmission restores it by SQL: `transactions_evicted` is read here as
//!   the table it returns to.)
//! - `mutation_dead_letters.message`: the Worker reads a parked letter's
//!   bytes only when the operator's lever re-drives it, so the reader builds
//!   the lever's message (`dead_letters::redrive_message`) and reads it
//!   through the main consumer's own read (`queue::read_for_replay`): an
//!   inline `beefB64` by `queue::decode_replay_beef`, a keyed one through a
//!   directory port whose object goes through `queue::replay_object`, the
//!   function the Worker's R2 read calls. The `r2_key` column is not read
//!   (the consumer reads `body.r2` alone). A submit body, so the census's
//!   verdict (`submit_census::census_verdict`) is read too.
//! - `gasp_deferred_graphs.record` with its `gasp_deferred_graph_chunks`
//!   parts (door 4), through `gasp_deferred::read_deferred_graph`, the
//!   Worker's `get_deferred_graph`'s own read, over the shipped statements
//!   and D1's column types (a part that is no TEXT is the Worker's fault). The
//!   record is no BEEF; its nodes' raw transactions and proofs are read as the
//!   resume reads them (`Transaction::from_hex`, `beef_limits::proof_from_hex`).
//!   The export is first given the deferred tables' own migration statements
//!   (`ADD COLUMN` re-runs tolerated by the Worker's own
//!   `d1::migration_error_is_benign`), as the Worker's first request would.
//!
//! - PORT-0811 (bsv-rs 0.8.11): every stored BEEF is also linked as the
//!   engine links it, under the engine's link bound (16 MiB of heap,
//!   `beef_limits::transaction_from_beef`): a trip is
//!   `REFUSED .. kind=link_bound` (the stored rows by their txid, a parked
//!   letter by the engine's subject rule, `subject::subject_txid_of`). A
//!   stored row whose UNNAMED read (`from_beef(_, None)`, the read a 0.7.2
//!   build's GASP node made) answers another transaction than its txid
//!   (GHSA-gg5p-wgff-v3hr: the body ends with an ancestor) is a `DIFFERS`
//!   line: it reads the same now that every reader names the txid, and is
//!   counted apart, never a refusal.
//! - PORT-0811: the D1 columns holding a raw transaction a Worker parses back
//!   (`hopsweep_records.sweepRawHex`, the owed judge's filed sweep and its
//!   `sweep_output_sats`; `potrefund_records.refundRawHex`, the records
//!   door's chain no-op and the owed judge's refunds, and the same column of
//!   its twin `potrefund_records_evicted`, under its own name), each through
//!   `Transaction::from_binary` and `sighash::parse_transaction`, the readers
//!   bsv-rs 0.8.5 and 0.8.11 made refuse a byte after the transaction
//!   (GHSA-j8hr-pjhm-6h27, GHSA-67vc-6c8g-7x48): such a row is
//!   `REFUSED .. kind=raw_tx` (or `kind=sighash_parse`); a sweep whose bytes
//!   name another txid than its `sweepTxid` is a `DIFFERS` line.
//! - PORT-0811 fold: the deferred EF jobs' bytes at rest
//!   (`ef_deferred_jobs`, the stream in `ef_deferred_chunks` or the R2 object
//!   `ef-deferred/<reference>` in `STORED_ROWS_R2_DIR`), through the job
//!   run's own read (`ef_deferred::stream_of_chunks`, `checked_at_rest`,
//!   `job_submission`: the length, then the reference over the topics, the
//!   BEEF and the off-chain values; either failing is `REFUSED ..
//!   kind=ef_job`), then the BEEF as every stored BEEF above (by the job's
//!   subject txid) and the gated arm's conversion (`ef::beef_to_ef_batch`,
//!   `REFUSED .. kind=ef_batch`). An R2 job whose object is not in the
//!   directory is `UNREAD`. A job SETTLED (`done`, `failed`) of which no byte
//!   is left is neither: the Worker deletes a job's bytes when it settles and
//!   keeps its row for some days. It is a `SETTLED` line, counted apart
//!   (`settled_jobs=`), never the run's failure. A settled job with some of
//!   its bytes left is read as any other.
//! - PORT-0811 fold: `handfile_batches.payloadsHex`, read back by both
//!   Workers through `HandfileBatch::of_stored` (`REFUSED .. kind=payloads`
//!   when it does not read: the Worker then serves the row without its batch)
//!   and served verbatim; no Worker parses a payload back. The potrefund
//!   payload carries the refund's raw transaction after its fixed head, read
//!   as the exploded row's `refundRawHex` is (`kind=raw_tx`, `sighash_parse`).
//!
//! Not in a D1 export, so not read: the owed actors' own stores (each
//! identity's Durable Object SQLite, its `txfacts`, and the `OWED_COPY` KV).
//!
//! Each BEEF goes through the door (`beef_limits::read_beef`: a refusal
//! names its offset and kind), the sizing read (`stream_sizing::estimate`
//! under the census's charges, flagged past the census's memory budget, a
//! budget and never a refusal), and the reader of its table. One line per
//! refusal (`REFUSED table=.. key=.. offset=.. kind=..`), one per body that
//! could not be read at all (`UNREAD`: an R2 object not in the directory, a
//! record's part missing), then a `SUMMARY` line and a `VERDICT` line. THE RUN
//! FAILS on any refusal AND on any `UNREAD` row ([`Summary::verdict`]): a row
//! the reader could not read is not a row it read clean. It FAILS too on the
//! two classes a first deploy of the proof limb (or a lower one) would strand
//! (INTAKE-BOUND-FOLD-2, the delta review's L1): a deferred EF job past the
//! limb whose earlier run already posted its subject (`legs_from` past 0;
//! `OVER-PROOF .. legs_from=N`), and a parked letter past the limb WITHOUT
//! the gated mark (`OVER-PROOF .. letter=unmarked`); each is settled,
//! re-driven or discarded on the build that still reads it before such a
//! deploy. Every other `kind=over_proof` row is counted apart and never the
//! run's failure. It FAILS too on a stored body that holds a FALSE PROOF
//! CLAIM on any entry (`FALSE-CLAIM .. kind=false_claim`: an entry naming a
//! BUMP that does not carry its txid; `door=refused` where the walk's read
//! refuses the body whole) and on a LATCHED row (`transactions.has_proof`,
//! `pot_beefs.proof_verified`) whose own entry is exactly 64 bytes
//! (`LEN64-LATCHED .. kind=len64_latched`), each counted in the `SUMMARY`
//! (`false_claim=`, `len64_latched=`).
//!
//! THE UNLISTED FORM (GHSA-hv77-8rpq-h6j9): every row holding a transaction
//! the engine takes only with its merkle path (`overlay_engine::unlisted_form`:
//! its own `scan` over a body, reachable entries or not, and its own
//! `is_unlisted_form` over a raw transaction; the reader has no test of its
//! own). One line an entry, `FORM kind=<class> table=.. key=.. txid=<the
//! entry's> position=<subject|ancestor|stray|node|raw|unread>`, read from the
//! bytes every table above is already read into: the stored BEEFs, the parked
//! letters (inline and keyed), the deferred jobs (chunks and objects), the
//! deferred graphs' nodes, the raw-transaction columns and a handfile batch's
//! refund. The classes, each counted in the `SUMMARY`:
//! - `form-unproven` (`form_unproven=`): the row's bytes hold NO merkle path
//!   for that entry. THE RUN FAILS on any. What the operator does is below, by
//!   table and by the line's `position=`.
//! - `form-with-path` (`form_with_path=`): the bytes hold a path for it. The
//!   export holds no headers, so the path is NOT judged here: the line ends
//!   `height=<claimed> root=<computed>` and the operator asks the header
//!   service for that height's merkle root. Equal: the chain has it, the row
//!   stays. Not equal: it is treated as an unproven one. Never the run's
//!   failure by itself, but the `VERDICT` line counts it.
//! - `form-unjudged` (`form_unjudged=`), `owed_spender_bytes` alone: the row
//!   keeps no script (`bytesJson`: an output's address, its satoshis and
//!   whether it is a pot's lock), so the form cannot be read from it. A row
//!   whose first output is a P2PKH or a pot's lock is not of the form; every
//!   other is named, and the operator reads that txid's first output from an
//!   explorer. Never the run's failure, but the `VERDICT` line counts it.
//!
//! WHAT THE OPERATOR DOES with a `form-unproven` line. First ask whether its
//! `txid` is mined; then, by the line's `table=`:
//! - `transactions`, by the line's `position=`:
//!   - `subject` (the entry is the row's own transaction): if it is mined,
//!     nothing is evicted, the proof completion writes its path into the row,
//!     UNLESS the row is retired (`retired_ms` set): the completion passes a
//!     retired row by, and its path is then written by a pushed proof or by
//!     hand.
//!     If not, evict each of the row's outpoints (`/admin/evictOutpoint`).
//!     THAT DELETES FOR GOOD: the `outputs` row, then the `transactions` row
//!     with its last output. There is no twin and no undo, and a plain
//!     re-submit of the same transaction is deduplicated, so it does not
//!     bring the row back.
//!   - `ancestor` or `stray` (the entry is another transaction in the row's
//!     body): DO NOT EVICT, the row's own transaction may be honest. What needs
//!     replacing is the row's stored body. Nothing does that by itself: the
//!     proof completion adds a path to a `transactions` body and takes no
//!     transaction out of it. It is a repair by hand: once the row's own
//!     transaction is mined, the body to write is that transaction with its
//!     own path and nothing under it; before that, a body whose entry of the
//!     form carries its path.
//!   - `unread`: the door refuses the body (its `REFUSED` line is beside it),
//!     so the place is not known: find it by hand, and evict nothing before.
//! - `pot_beefs`: no route takes out one row. While the row is not latched
//!   (`proof_verified` 0), is not marked `structurally_unprovable`, and holds
//!   no path of its own, the proof completion replaces the body, once the
//!   row's own transaction is mined, with that transaction and its path
//!   alone: an `ancestor` or `stray` entry goes with it and a `subject` gains
//!   its path. Any other row (a latched one, one marked
//!   `structurally_unprovable`, which the completion passes by) is a repair
//!   by hand.
//! - `transactions_evicted`: no step while the row is there; no route takes out
//!   one row. A readmission moves it back into `transactions` as it is: run
//!   the check again after one, and follow the `transactions` step.
//! - `hopsweep_records`, `potrefund_records`, `potrefund_records_evicted`,
//!   `handfile_batches` (`position=raw`): A FILED ROW IS LEFT. These rows are
//!   never deleted. Give the line's key to the app layer's holder, who adds
//!   the read filters at EVERY route that serves it: a refund at the refund
//!   backups and the credit bundle, a sweep's raw on the owed list, a batch's
//!   payloads wherever a batched row is served. A raw column carries
//!   no path, so a MINED transaction of the form there is this class too and
//!   still fails the run: check it by its txid; a mined one needs nothing.
//! - `mutation_dead_letters`: discard the letter by its key
//!   (`/internal/discard-dead-letters`). THAT DELETES FOR GOOD: the row, and
//!   its object in the bucket with it. The letter cannot land as it stands
//!   (the engine refuses these bytes while an entry has no path), but keep
//!   the export, and the saved object, when the letter's own transaction is
//!   honest or the entry is mined: a re-submit with the path is then made
//!   from them.
//! - `ef_deferred_jobs`, `gasp_deferred_graphs`: let the job or the graph settle
//!   or be swept, and run the check again.
//!
//! What this leg does not see: bytes the reads above refuse to hand out (a
//! letter past the proof limb, a torn job, an object not saved beside the
//! export: each already fails the run), an object of the bucket that no
//! letter and no job of the export names, and the `outputs` and
//! `outputs_evicted` rows (a script; their transaction is the `transactions`
//! or `transactions_evicted` row). Of the tables an eviction moves
//! (`admit_fast::MOVED_TABLES`) the other twins keep ids, keys, signatures and
//! cards, and no transaction.
//!
//! A PARTIAL INPUT IS SAID: a table or a column the reader reads and the input
//! does not hold is one line (`ABSENT table=<name>`, with ` column=<name>` when
//! the table is there without it), counted in the `SUMMARY` (`absent=`), never
//! the run's failure. A clean verdict covers only what was read. A twin is
//! made at its table's first eviction, so a database may have none.
//!
//! The last line is `VERDICT clean`, or `VERDICT clean, <n> paths and <m>
//! spender rows to check by hand` when entries of the last two classes remain,
//! or `VERDICT FAILED: ..`.
//!
//! Inputs, named by `STORED_ROWS_INPUT` (comma-separated paths):
//! - `*.sql`: `wrangler d1 export <db> --remote --output <file>.sql`, loaded
//!   whole (schema and rows);
//! - `*.json`: the output of `wrangler d1 execute <db> --remote --json
//!   --command "SELECT * FROM <table>"`, one file per table, the TABLE named
//!   by the file's name up to its first dot (`pot_beefs.json`). A BLOB
//!   arrives as an array of bytes (each 0 to 255, else the file is refused);
//!   a string is TEXT, as D1 holds it (so a `hex(beef) AS beef` export is
//!   TEXT holding hex, and is read as the Worker would read such a column).
//! - `STORED_ROWS_R2_DIR`: a directory of the queue bucket's objects, each
//!   saved by `wrangler r2 object get <bucket>/<key> --remote --file
//!   <dir>/<key>` (the key's `/` as directories), or with every `/` of the
//!   key replaced by `_` in one flat directory.
//!
//! Run: `STORED_ROWS_INPUT=/path/beta.sql STORED_ROWS_R2_DIR=/path/r2 cargo
//! test --manifest-path workers/Cargo.toml -p bsv-overlay-cloudflare --lib
//! stored_rows::read_the_export -- --ignored --nocapture`.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use bsv_rs::transaction::{Beef, MerklePath};
use overlay_engine::beef_limits;
use overlay_engine::stream_sizing;
use overlay_engine::unlisted_form;
use rusqlite::types::Value;
use rusqlite::Connection;

use crate::gasp_deferred::{self, DeferredHead, DeferredRead, DeferredRows};
use crate::queue::{self, BeefRef, BlobFault, MissingVerdict, ReadStep, ReplayBytes};
use crate::submit_census;

/// Every table the reader reads, with the columns its reads name (those a
/// migration run below adds are left out): what an input does not hold of them
/// is an `ABSENT` line.
const READ_TABLES: &[(&str, &[&str])] = &[
    ("transactions", &["txid", "beef", "has_proof"]),
    ("transactions_evicted", &["txid", "beef"]),
    ("pot_beefs", &["txid", "beef", "proof_verified"]),
    ("mutation_dead_letters", &["txid", "topics", "message"]),
    (
        "hopsweep_records",
        &["txid", "outputIndex", "sweepTxid", "sweepRawHex"],
    ),
    (
        "potrefund_records",
        &["txid", "outputIndex", "refundRawHex"],
    ),
    (
        "potrefund_records_evicted",
        &["txid", "outputIndex", "refundRawHex"],
    ),
    ("ef_deferred_jobs", &["reference"]),
    ("ef_deferred_chunks", &["reference", "idx", "bytes"]),
    (
        "handfile_batches",
        &[
            "batchKey",
            "hopTxid",
            "payloadsHex",
            "identitySigHex",
            "settleSigHex",
        ],
    ),
    ("gasp_deferred_graphs", &["host", "topic", "outpoint"]),
    (
        "gasp_deferred_graph_chunks",
        &["host", "topic", "outpoint", "gen", "seq", "part"],
    ),
    ("owed_spender_bytes", &["txid", "bytesJson"]),
];

/// What one read of an export found.
#[derive(Debug, Default)]
pub(crate) struct Summary {
    pub rows: u64,
    pub beefs: u64,
    pub bytes: u64,
    pub refusals: u64,
    pub unread: u64,
    pub over_memory: u64,
    pub largest_body: (u64, String),
    pub largest_estimate: (u64, String),
    pub deferred_records: u64,
    pub deferred_nodes: u64,
    /// PORT-0811: the rows read the same by every named reader but otherwise
    /// than a 0.7.2 build read them (`DIFFERS` lines). Counted apart: not a
    /// refusal, never the run's failure.
    pub differs: u64,
    /// PORT-0811: the raw-transaction columns read.
    pub raw_txs: u64,
    /// Lane INTAKE-BOUND-FOLD (M5): the stored BEEFs (a stored own bump with
    /// them), parked letters, keyed objects, deferred EF jobs and deferred
    /// graph node proofs whose bytes are past the Worker's proof limb
    /// (`OVER-PROOF .. kind=over_proof` lines). Counted apart: never a
    /// refusal, never the run's failure; a count before a deploy.
    pub over_proof: u64,
    /// INTAKE-BOUND-FOLD-2 (L1): deferred EF jobs past the proof limb whose
    /// earlier run already posted their subject (`legs_from` past 0). The run
    /// FAILS on any.
    pub over_proof_posted_jobs: u64,
    /// INTAKE-BOUND-FOLD-2 (L1): parked letters past the proof limb WITHOUT
    /// the gated mark. The run FAILS on any.
    pub over_proof_unmarked_letters: u64,
    /// Stored bodies (a stored BEEF, a parked letter, a keyed object, a
    /// deferred job) holding a FALSE PROOF CLAIM on any entry: an entry that
    /// names a BUMP which does not carry its txid at level 0 (`FALSE-CLAIM
    /// .. kind=false_claim`). The walk's read refuses such a body whole when
    /// the claim names a BUMP the body does not hold or no BUMP carries the
    /// txid (`door=refused`), and where the entry is reached otherwise. The
    /// run FAILS on any.
    pub false_claims: u64,
    /// Rows LATCHED proven (`transactions.has_proof`,
    /// `pot_beefs.proof_verified`) whose own entry is exactly 64 bytes
    /// (`LEN64-LATCHED .. kind=len64_latched`): the 64-byte rule takes no
    /// path as that row's proof. The run FAILS on any.
    pub len64_latched: u64,
    /// Entries of the unlisted form with no merkle path for them in the row's
    /// bytes (`FORM kind=form-unproven`). The run FAILS on any.
    pub form_unproven: u64,
    /// Entries of the unlisted form that carry a path (`FORM
    /// kind=form-with-path`, its height and computed root printed): the
    /// operator checks the root. Never the run's failure.
    pub form_with_path: u64,
    /// `owed_spender_bytes` rows whose columns cannot say whether the first
    /// output is of the form (`FORM kind=form-unjudged`). Never the run's
    /// failure.
    pub form_unjudged: u64,
    /// Deferred EF jobs settled (`done`, `failed`) of which no byte is left:
    /// the Worker deleted them (`SETTLED` lines). Never the run's failure.
    pub settled_jobs: u64,
    /// Tables and columns the reader reads and the input does not hold
    /// (`ABSENT` lines). Never the run's failure.
    pub absent: u64,
    pub census: std::collections::BTreeMap<&'static str, u64>,
    /// Every line printed, in order.
    pub lines: Vec<String>,
}

impl Summary {
    fn line(&mut self, line: String) {
        println!("{line}");
        self.lines.push(line);
    }

    fn refused(&mut self, table: &str, key: &str, offset: Option<u64>, kind: &str, detail: &str) {
        self.refusals += 1;
        let offset = offset.map_or_else(|| "-".to_string(), |o| o.to_string());
        self.line(format!(
            "REFUSED table={table} key={key} offset={offset} kind={kind} detail={detail}"
        ));
    }

    /// Bytes past the Worker's proof limb, named (lane INTAKE-BOUND-FOLD, M5).
    fn over_proof(&mut self, table: &str, key: &str, detail: &str) {
        self.over_proof_noted(table, key, "", detail);
    }

    /// [`Self::over_proof`] with what the row's class needs beside it (`note`:
    /// ` legs_from=N` for a deferred job, ` letter=marked|unmarked` for a
    /// parked letter; INTAKE-BOUND-FOLD-2, L1).
    fn over_proof_noted(&mut self, table: &str, key: &str, note: &str, detail: &str) {
        self.over_proof += 1;
        self.line(format!(
            "OVER-PROOF table={table} key={key} kind=over_proof{note} detail={detail}"
        ));
    }

    /// A stored body's false proof claims, named (one line a body: its first
    /// claim, the count, and whether the walk's read refuses the body whole).
    fn note_false_claims(&mut self, table: &str, key: &str, bytes: &[u8]) {
        let claims = false_proof_claims(bytes);
        let Some((txid, named)) = claims.first() else {
            return;
        };
        self.false_claims += 1;
        let door = if beef_limits::false_proof_claim_of(bytes).is_some() {
            "refused"
        } else {
            "reads"
        };
        self.line(format!(
            "FALSE-CLAIM table={table} key={key} kind=false_claim door={door} detail={} entr{} name a BUMP that does not carry the txid; the first: {txid} names BUMP {named}",
            claims.len(),
            if claims.len() == 1 { "y" } else { "ies" }
        ));
    }

    /// A latched row whose own entry is exactly 64 bytes, named.
    fn note_len64_latched(&mut self, table: &str, key: &str, bytes: &[u8]) {
        if beef_limits::held_entry_is_ambiguous_merkle_leaf(bytes, key) {
            self.len64_latched += 1;
            self.line(format!(
                "LEN64-LATCHED table={table} key={key} kind=len64_latched detail=the row is latched proven and its own entry is exactly 64 bytes{}",
                if beef_limits::own_entry_names_ambiguous_proof(bytes, key) {
                    " and names a BUMP"
                } else {
                    ""
                }
            ));
        }
    }

    /// One transaction of the unlisted form, by its class: `path` is the
    /// merkle path the row's bytes hold for it.
    fn form(
        &mut self,
        table: &str,
        key: &str,
        txid: &str,
        position: &str,
        path: Option<&MerklePath>,
    ) {
        let at = format!("table={table} key={key} txid={txid} position={position}");
        // A path that computes no root for the entry proves nothing of it.
        let proven = path.and_then(|p| Some((p.block_height, p.compute_root(Some(txid)).ok()?)));
        if let Some((height, root)) = proven {
            self.form_with_path += 1;
            self.line(format!(
                "FORM kind=form-with-path {at} height={height} root={root}"
            ));
        } else {
            self.form_unproven += 1;
            self.line(format!("FORM kind=form-unproven {at}"));
        }
    }

    /// Every entry of a body that is of the unlisted form (the engine's scan).
    /// Only a body that holds one is parsed, for the entries' paths (the first
    /// BUMP whose level 0 carries the txid, as the engine's root check picks)
    /// and their places under `subject` (none: the engine's subject rule). A
    /// body that does not parse is the door's refusal; its entries are named
    /// `position=unread`, with no path read.
    fn note_forms(&mut self, table: &str, key: &str, bytes: &[u8], subject: Option<&str>) {
        let found = unlisted_form::scan(bytes).found;
        if found.is_empty() {
            return;
        }
        let mut beef = beef_limits::parse_beef(bytes, &beef_limits::STORED_BEEF_LIMITS).ok();
        let places = beef.as_mut().map(|beef| {
            let subject = subject
                .map(str::to_ascii_lowercase)
                .or_else(|| overlay_engine::subject::subject_txid_of(beef))
                .unwrap_or_default();
            let reached = reached_from(beef, &subject);
            (subject, reached)
        });
        for raw in found {
            let txid = txid_of_raw(raw);
            let position = match &places {
                None => "unread",
                Some((subject, _)) if *subject == txid => "subject",
                Some((_, reached)) if reached.contains(&txid) => "ancestor",
                Some(_) => "stray",
            };
            let path = beef
                .iter()
                .flat_map(|b| &b.bumps)
                .find(|bump| carries(bump, &txid));
            self.form(table, key, &txid, position, path);
        }
    }

    /// A raw transaction kept with no BEEF around it, and the path kept beside
    /// it (a deferred graph's node; a raw column keeps none).
    fn note_form_raw(
        &mut self,
        table: &str,
        key: &str,
        raw: &[u8],
        position: &str,
        proof_hex: Option<&str>,
    ) {
        if !unlisted_form::is_unlisted_form(raw) {
            return;
        }
        let txid = txid_of_raw(raw);
        // Read whatever its length: a proof past the Worker's limb is still a
        // path the operator can check.
        let path = proof_hex
            .and_then(|hex| beef_limits::stored_proof_from_hex(hex).ok())
            .filter(|path| carries(path, &txid));
        self.form(table, key, &txid, position, path.as_ref());
    }

    /// An `owed_spender_bytes` row: it keeps no script, so it is cleared only
    /// where its first output is a P2PKH or a pot's lock.
    fn note_form_spender(&mut self, key: &str, bytes_json: Option<&str>) {
        let first = bytes_json
            .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
            .and_then(|facts| {
                let outputs = facts["outputs"].as_array()?;
                outputs.iter().find(|o| o["vout"] == 0).cloned()
            });
        if first.is_some_and(|o| o["pkh"].is_string() || o["pot"] == true) {
            return;
        }
        self.form_unjudged += 1;
        self.line(format!(
            "FORM kind=form-unjudged table=owed_spender_bytes key={key} txid={key} detail=the row keeps no script and its first output is no P2PKH and no pot's lock"
        ));
    }

    fn differs(&mut self, table: &str, key: &str, kind: &str, detail: &str) {
        self.differs += 1;
        self.line(format!(
            "DIFFERS table={table} key={key} kind={kind} detail={detail}"
        ));
    }

    /// A settled deferred job of which the input holds no byte.
    fn settled_job(&mut self, table: &str, job: &crate::ef_deferred::Job) {
        self.settled_jobs += 1;
        self.line(format!(
            "SETTLED table={table} key={} state={} detail=the job is settled and no byte of it is left",
            job.reference, job.state
        ));
    }

    /// PORT-0811: the link as the engine makes it (bsv-rs 0.8.11's default
    /// bound); `false` when it trips (`REFUSED .. kind=link_bound`) or fails.
    fn read_linked(&mut self, table: &str, key: &str, bytes: &[u8], txid: Option<&str>) -> bool {
        match beef_limits::transaction_from_beef(bytes, txid, &beef_limits::STORED_BEEF_LIMITS) {
            Ok(_) => true,
            Err(e) if beef_limits::is_link_bound(&e) => {
                self.refused(table, key, None, "link_bound", &e.to_string());
                false
            }
            Err(e) => {
                self.refused(table, key, None, "transaction_from_beef", &e.to_string());
                false
            }
        }
    }

    /// PORT-0811: a raw transaction a Worker parses back, by the two readers
    /// that refuse a byte after it (bsv-rs 0.8.5 and 0.8.11). `Some(txid)` when
    /// both read it; `named` is the txid the row stores beside it.
    fn read_raw_tx(
        &mut self,
        table: &str,
        key: &str,
        hex_column: Option<String>,
        named: Option<&str>,
    ) {
        self.raw_txs += 1;
        let Some(raw) = hex_column.as_deref().and_then(|h| hex::decode(h).ok()) else {
            self.refused(table, key, None, "hex", "the column is no hex");
            return;
        };
        self.bytes += raw.len() as u64;
        self.note_form_raw(table, key, &raw, "raw", None);
        let tx = match bsv_rs::transaction::Transaction::from_binary(&raw) {
            Ok(tx) => tx,
            Err(e) => {
                self.refused(table, key, None, "raw_tx", &e.to_string());
                return;
            }
        };
        if let Err(e) = bsv_rs::primitives::bsv::sighash::parse_transaction(&raw) {
            self.refused(table, key, None, "sighash_parse", &e.to_string());
            return;
        }
        if let Some(named) = named {
            if !tx.id().eq_ignore_ascii_case(named) {
                self.differs(
                    table,
                    key,
                    "raw_tx_txid",
                    &format!("the bytes are {}, the row names {named}", tx.id()),
                );
            }
        }
    }

    fn summary_line(&self) -> String {
        let mut census = String::new();
        for (verdict, n) in &self.census {
            let _ = write!(census, " {verdict}:{n}");
        }
        format!(
            "SUMMARY rows={} beefs={} raw_txs={} bytes={} refusals={} unread={} differs={} over_memory={} over_proof={} over_proof_posted_jobs={} over_proof_unmarked_letters={} false_claim={} len64_latched={} form_unproven={} form_with_path={} form_unjudged={} settled_jobs={} absent={} largest_body={} ({}) largest_estimate={} ({}) deferred_records={} deferred_nodes={} census=[{}]",
            self.rows,
            self.beefs,
            self.raw_txs,
            self.bytes,
            self.refusals,
            self.unread,
            self.differs,
            self.over_memory,
            self.over_proof,
            self.over_proof_posted_jobs,
            self.over_proof_unmarked_letters,
            self.false_claims,
            self.len64_latched,
            self.form_unproven,
            self.form_with_path,
            self.form_unjudged,
            self.settled_jobs,
            self.absent,
            self.largest_body.0,
            self.largest_body.1,
            self.largest_estimate.0,
            self.largest_estimate.1,
            self.deferred_records,
            self.deferred_nodes,
            census.trim_start(),
        )
    }

    /// THE RUN'S VERDICT: clean only with no refusal, no unread row, neither
    /// class a deploy of the proof limb would strand (a deferred job past it
    /// whose earlier run posted its subject, an unmarked letter past it;
    /// INTAKE-BOUND-FOLD-2, L1), no stored body holding a false proof claim,
    /// no latched row of exactly 64 bytes and no transaction of the unlisted
    /// form without a merkle path.
    pub(crate) fn verdict(&self) -> Result<(), String> {
        if self.refusals == 0
            && self.unread == 0
            && self.over_proof_posted_jobs == 0
            && self.over_proof_unmarked_letters == 0
            && self.false_claims == 0
            && self.len64_latched == 0
            && self.form_unproven == 0
        {
            Ok(())
        } else {
            Err(format!(
                "{} refused and {} unread rows, {} deferred jobs past the proof limb whose earlier run posted their \
                 subject, {} unmarked letters past the proof limb, {} bodies holding a false proof claim, {} latched \
                 rows of exactly 64 bytes, {} transactions of the unlisted form with no merkle path: {}",
                self.refusals,
                self.unread,
                self.over_proof_posted_jobs,
                self.over_proof_unmarked_letters,
                self.false_claims,
                self.len64_latched,
                self.form_unproven,
                self.summary_line()
            ))
        }
    }

    /// The run's last line: [`Self::verdict`], and beside a clean one what is
    /// left for the operator to check by hand.
    fn verdict_line(&self) -> String {
        match self.verdict() {
            Err(e) => format!("VERDICT FAILED: {e}"),
            Ok(()) if self.form_with_path + self.form_unjudged > 0 => format!(
                "VERDICT clean, {} paths and {} spender rows to check by hand",
                self.form_with_path, self.form_unjudged
            ),
            Ok(()) => "VERDICT clean".to_string(),
        }
    }

    /// One BEEF through the door, the sizing read and, for a stored row, the
    /// table's own reader of its txid. `false` when the door refused it.
    fn read_beef(&mut self, table: &str, key: &str, bytes: &[u8], txid: Option<&str>) -> bool {
        self.read_beef_noted(table, key, bytes, txid, "")
    }

    /// [`Self::read_beef`], its `OVER-PROOF` line carrying `note`.
    fn read_beef_noted(
        &mut self,
        table: &str,
        key: &str,
        bytes: &[u8],
        txid: Option<&str>,
        note: &str,
    ) -> bool {
        self.beefs += 1;
        let len = bytes.len() as u64;
        self.bytes += len;
        let at = format!("{table} {key}");
        if len > self.largest_body.0 || self.largest_body.1.is_empty() {
            self.largest_body = (len, at.clone());
        }
        let est = stream_sizing::estimate(
            bytes,
            &submit_census::CENSUS_CHARGES,
            submit_census::CENSUS_MEMORY_BYTES,
        );
        if est.bytes > self.largest_estimate.0 || self.largest_estimate.1.is_empty() {
            self.largest_estimate = (est.bytes, at);
        }
        if let Some(over_at) = est.over_at {
            self.over_memory += 1;
            self.line(format!(
                "OVER-MEMORY table={table} key={key} offset={over_at} estimate={} budget={}",
                est.bytes,
                submit_census::CENSUS_MEMORY_BYTES
            ));
        }
        // The Worker's proof limb, named apart (the fold's M5): the stored
        // readers read such a row as on `main`, so the read goes on.
        if let Err(stop) = crate::WORKER_WALK_BUDGET.proof_limb(bytes) {
            self.over_proof_noted(table, key, note, &stop.to_string());
        }
        // Before the door's refusal: a body it refuses is still a row at rest.
        self.note_forms(table, key, bytes, txid);
        if let Err(refusal) = beef_limits::read_beef(bytes) {
            self.refused(
                table,
                key,
                Some(refusal.offset),
                &format!("{:?}", refusal.kind()),
                &format!("{:?}", refusal.reason),
            );
            return false;
        }
        self.note_false_claims(table, key, bytes);
        if let Some(txid) = txid {
            if let Err(refusal) = beef_limits::own_proof(bytes, txid) {
                self.refused(
                    table,
                    key,
                    Some(refusal.offset),
                    &format!("{:?}", refusal.kind()),
                    "own_proof",
                );
                return false;
            }
            let _ = crate::d1_storage::D1Storage::beef_has_proof(txid, bytes);
            if !self.read_linked(table, key, bytes, Some(txid)) {
                return false;
            }
            // The read a 0.7.2 build's unnamed readers made of this row: the
            // wire-last entry (every read now names its txid or takes the
            // subject rule; this names a row such a reader would misread).
            if let Some(last) = beef_limits::parse_beef(bytes, &beef_limits::STORED_BEEF_LIMITS)
                .ok()
                .and_then(|b| b.txs.last().map(bsv_rs::transaction::BeefTx::txid))
            {
                if !last.eq_ignore_ascii_case(txid) {
                    self.differs(
                        table,
                        key,
                        "unnamed_subject",
                        &format!("a read naming no txid answered {last} (the wire-last entry)"),
                    );
                }
            }
        }
        true
    }
}

/// Every entry of the body that names a BUMP which does not carry its txid at
/// level 0 (an index the body does not hold included), in the body's order:
/// its txid and the index it names, as the bytes carry it (a 64-byte
/// entry's included: `beef_limits::fold_held_claimed`). One pass of the
/// house's stream reader; bytes that do not read answer none (the door's
/// refusal names them).
fn false_proof_claims(bytes: &[u8]) -> Vec<(String, u64)> {
    use bsv_rs::transaction::beef_stream::{display_hex, Element, Hash32};
    let mut carried: Vec<std::collections::HashSet<Hash32>> = Vec::new();
    let mut claims = Vec::new();
    let read = beef_limits::fold_held_claimed(bytes, |element, claim| match (element, claim) {
        (Element::Bump(bump), _) => carried.push(bump.proven().copied().collect()),
        (Element::Tx { txid, .. }, Some(named)) => {
            let carries = usize::try_from(named)
                .ok()
                .and_then(|i| carried.get(i))
                .is_some_and(|set| set.contains(&txid));
            if !carries {
                claims.push((display_hex(&txid), named));
            }
        }
        _ => {}
    });
    if read.is_ok() {
        claims
    } else {
        Vec::new()
    }
}

/// The txid of a raw transaction's bytes.
fn txid_of_raw(raw: &[u8]) -> String {
    bsv_rs::transaction::beef_stream::display_hex(&bsv_rs::primitives::sha256d(raw))
}

/// Whether the path's level 0 carries `txid`.
fn carries(path: &MerklePath, txid: &str) -> bool {
    path.path
        .first()
        .into_iter()
        .flatten()
        .any(|leaf| leaf.hash.as_deref() == Some(txid))
}

/// Every txid reached from `subject` through the inputs of the body's entries,
/// proven or not (a source the body does not hold is reached and goes no
/// further).
fn reached_from(beef: &Beef, subject: &str) -> HashSet<String> {
    let sources: HashMap<String, Vec<String>> = beef
        .txs
        .iter()
        .filter_map(|entry| {
            let tx = entry.tx()?;
            let named = tx.inputs.iter().filter_map(|i| i.source_txid.clone());
            Some((entry.txid(), named.collect()))
        })
        .collect();
    let mut reached = HashSet::new();
    let mut next = vec![subject.to_string()];
    while let Some(txid) = next.pop() {
        for source in sources.get(&txid).into_iter().flatten() {
            if reached.insert(source.clone()) {
                next.push(source.clone());
            }
        }
    }
    reached
}

/// A deferred EF job's row by the Worker's own statement (`JOB_READ_SQL`),
/// each column as D1 hands it to the job's deserialization.
fn export_job(db: &Connection, reference: &str) -> Option<crate::ef_deferred::Job> {
    let row = rows(db, crate::ef_deferred::JOB_READ_SQL, &[&reference])?
        .into_iter()
        .next()?;
    let num = |i: usize| -> Option<f64> {
        match &row[i] {
            Value::Integer(v) => Some(*v as f64),
            Value::Real(v) => Some(*v),
            _ => None,
        }
    };
    let txt = |i: usize| text(&row[i]);
    Some(crate::ef_deferred::Job {
        reference: txt(0)?,
        subject_txid: txt(1)?,
        topics: txt(2)?,
        submit_mode: txt(3)?,
        has_off_chain: num(4)?,
        beef_len: num(5)?,
        bytes: num(6)?,
        at_rest: txt(7)?,
        chunks: num(8)?,
        subject_ef_bytes: num(9)?,
        batch_ef_bytes: num(10)?,
        state: txt(11)?,
        attempts: num(12)?,
        status: num(13),
        answer: txt(14),
        created_at: num(15)?,
        updated_at: num(16)?,
        legs_from: num(17).unwrap_or(0.0),
    })
}

fn text(value: &Value) -> Option<String> {
    match value {
        Value::Text(t) => Some(t.clone()),
        Value::Integer(i) => Some(i.to_string()),
        Value::Real(r) => Some(r.to_string()),
        Value::Blob(b) => String::from_utf8(b.clone()).ok(),
        Value::Null => None,
    }
}

/// Rows of `sql`, or none when the table or a column is not in the export.
fn rows(db: &Connection, sql: &str, params: &[&dyn rusqlite::ToSql]) -> Option<Vec<Vec<Value>>> {
    let mut stmt = db.prepare(sql).ok()?;
    let n = stmt.column_count();
    let out = stmt
        .query_map(params, |row| {
            (0..n)
                .map(|i| row.get::<_, Value>(i))
                .collect::<Result<Vec<_>, _>>()
        })
        .ok()?
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    Some(out)
}

/// What the input does not hold of [`READ_TABLES`]: a table, or a column of a
/// table that is there. `empty` names the tables given with no rows.
fn absent_of(db: &Connection, empty: &HashSet<String>) -> Vec<String> {
    let mut absent = Vec::new();
    for (table, columns) in READ_TABLES {
        if empty.contains(*table) {
            continue;
        }
        let held: Vec<String> = rows(db, "SELECT name FROM pragma_table_info(?1)", &[table])
            .unwrap_or_default()
            .iter()
            .filter_map(|row| text(&row[0]))
            .collect();
        if held.is_empty() {
            absent.push(format!("ABSENT table={table}"));
            continue;
        }
        for column in *columns {
            if !held.iter().any(|h| h.eq_ignore_ascii_case(column)) {
                absent.push(format!("ABSENT table={table} column={column}"));
            }
        }
    }
    absent
}

/// Load one JSON file of `wrangler d1 execute --json` as table `table`.
/// `false` when it holds a result with no rows: its columns are not known, so
/// no table is made.
// `#[cfg(test)]` again on the item: the module is test-only (lib.rs), and
// the ownership checker reads an item's own attribute.
#[cfg(test)]
fn load_json(db: &Connection, table: &str, json: &str) -> Result<bool, String> {
    let parsed: serde_json::Value = serde_json::from_str(json).map_err(|e| e.to_string())?;
    let results: Vec<&serde_json::Value> = match &parsed {
        serde_json::Value::Array(items) => items
            .iter()
            .flat_map(|i| {
                i.get("results")
                    .and_then(|r| r.as_array())
                    .into_iter()
                    .flatten()
            })
            .collect(),
        serde_json::Value::Object(o) => o
            .get("results")
            .and_then(|r| r.as_array())
            .into_iter()
            .flatten()
            .collect(),
        _ => Vec::new(),
    };
    let Some(first) = results.first().and_then(|r| r.as_object()) else {
        let answered = match &parsed {
            serde_json::Value::Array(items) => items.iter().any(|i| i["results"].is_array()),
            other => other["results"].is_array(),
        };
        // A file that answers nothing (an error's JSON) holds no table.
        return if answered {
            Ok(false)
        } else {
            Err("the file holds no `results`".to_string())
        };
    };
    let columns: Vec<String> = first.keys().cloned().collect();
    let quoted: Vec<String> = columns.iter().map(|c| format!("\"{c}\"")).collect();
    db.execute(
        &format!(
            "CREATE TABLE IF NOT EXISTS \"{table}\" ({})",
            quoted.join(", ")
        ),
        [],
    )
    .map_err(|e| e.to_string())?;
    let insert = format!(
        "INSERT INTO \"{table}\" ({}) VALUES ({})",
        quoted.join(", "),
        vec!["?"; columns.len()].join(", ")
    );
    for row in results {
        let values: Vec<Value> = columns
            .iter()
            .map(|c| -> Result<Value, String> {
                Ok(match row.get(c) {
                    None | Some(serde_json::Value::Null) => Value::Null,
                    Some(serde_json::Value::String(s)) => Value::Text(s.clone()),
                    Some(serde_json::Value::Number(n)) => n
                        .as_i64()
                        .map_or_else(|| Value::Real(n.as_f64().unwrap_or(0.0)), Value::Integer),
                    Some(serde_json::Value::Bool(b)) => Value::Integer(i64::from(*b)),
                    Some(serde_json::Value::Array(a)) => Value::Blob(
                        a.iter()
                            .map(|b| {
                                b.as_u64()
                                    .and_then(|b| u8::try_from(b).ok())
                                    .ok_or_else(|| format!("column {c}: {b} is not a byte"))
                            })
                            .collect::<Result<_, _>>()?,
                    ),
                    Some(other) => Value::Text(other.to_string()),
                })
            })
            .collect::<Result<_, _>>()?;
        db.execute(&insert, rusqlite::params_from_iter(values))
            .map_err(|e| e.to_string())?;
    }
    Ok(true)
}

/// The reader's [`ReplayBytes`]: the bucket's objects saved in a directory.
/// The object goes through `queue::replay_object`, the function the Worker's
/// R2 read calls; a MISSING one is not judged (that needs the live D1): it is
/// the replay's fault, which the reader reports `UNREAD`.
struct DirBytes<'a>(Option<&'a Path>);

impl ReplayBytes for DirBytes<'_> {
    async fn read_beef(&self, r: &BeefRef, limbed: bool) -> Result<Vec<u8>, BlobFault> {
        let got = self.0.and_then(|dir| {
            std::fs::read(dir.join(&r.key))
                .or_else(|_| std::fs::read(dir.join(r.key.replace('/', "_"))))
                .ok()
        });
        queue::replay_object(r, got, limbed)
    }

    async fn judge_missing(&self, _topics: &[String], _r: &BeefRef) -> MissingVerdict {
        MissingVerdict::Fault("not in the directory".to_string())
    }
}

/// The reader's [`DeferredRows`]: the export, by the shipped statements, each
/// column typed as D1's deserialization types it (`record` and `part` TEXT,
/// `chunks` a number, `gen` TEXT, each but `record` and `part` nullable),
/// counting the bytes of JSON it hands out.
struct ExportRows<'a> {
    db: &'a Connection,
    json_bytes: std::cell::Cell<u64>,
}

/// A column of the type D1's row field takes, else the Worker's fault.
fn typed_text(value: &Value, nullable: bool, column: &str) -> Result<Option<String>, String> {
    match value {
        Value::Text(t) => Ok(Some(t.clone())),
        Value::Null if nullable => Ok(None),
        other => Err(format!(
            "column {column} is {:?}, not TEXT",
            other.data_type()
        )),
    }
}

impl DeferredRows for ExportRows<'_> {
    type Fault = String;

    async fn head(
        &self,
        host: &str,
        topic: &str,
        outpoint: &str,
    ) -> Result<Option<DeferredHead>, String> {
        let Some(row) = rows(
            self.db,
            gasp_deferred::DEFERRED_GRAPH_GET_SQL,
            &[&host, &topic, &outpoint],
        )
        .ok_or("the head read faulted")?
        .into_iter()
        .next() else {
            return Ok(None);
        };
        let chunks = match &row[1] {
            Value::Integer(i) => Some(*i as f64),
            Value::Real(r) => Some(*r),
            Value::Null => None,
            other => {
                return Err(format!(
                    "column chunks is {:?}, not a number",
                    other.data_type()
                ))
            }
        };
        let record = typed_text(&row[0], false, "record")?.unwrap_or_default();
        self.json_bytes
            .set(self.json_bytes.get() + record.len() as u64);
        Ok(Some(DeferredHead {
            record,
            chunks,
            gen: typed_text(&row[2], true, "gen")?,
        }))
    }

    async fn part(
        &self,
        host: &str,
        topic: &str,
        outpoint: &str,
        gen: &str,
        seq: u64,
    ) -> Result<Option<String>, String> {
        let found = rows(
            self.db,
            gasp_deferred::DEFERRED_GRAPH_CHUNK_GET_SQL,
            &[&host, &topic, &outpoint, &gen, &(seq as i64)],
        )
        .ok_or("the part read faulted")?;
        let part = match found.into_iter().next() {
            None => None,
            Some(row) => typed_text(&row[0], false, "part")?,
        };
        let n = part.as_ref().map_or(0, |p| p.len() as u64);
        self.json_bytes.set(self.json_bytes.get() + n);
        Ok(part)
    }
}

/// The reader runs the Worker's async reads to their end (no I/O awaits).
fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

/// Read every stored BEEF of the export `inputs` (and the R2 objects in
/// `r2_dir`) through the Worker's readers.
// `#[cfg(test)]` again on the item: the module is test-only (lib.rs), and
// the ownership checker reads an item's own attribute.
#[cfg(test)]
pub(crate) fn read_export(inputs: &[PathBuf], r2_dir: Option<&Path>) -> Result<Summary, String> {
    let db = Connection::open_in_memory().map_err(|e| e.to_string())?;
    let mut empty = HashSet::new();
    for path in inputs {
        let body = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        if path.extension().is_some_and(|e| e == "json") {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            let table = name.split('.').next().unwrap_or_default();
            if !load_json(&db, table, &body).map_err(|e| format!("{}: {e}", path.display()))? {
                empty.insert(table.to_string());
            }
        } else {
            db.execute_batch(&body)
                .map_err(|e| format!("{}: {e}", path.display()))?;
        }
    }
    let mut s = Summary::default();
    // Before the migrations below make a table the input did not hold.
    let absent = absent_of(&db, &empty);

    // The deferred tables' own migrations, as the Worker's first request
    // applies them (an export taken before migrations 180-182 lacks them),
    // under the Worker's own tolerance of a re-run `ADD COLUMN`. A table the
    // export does not hold is not created: there is nothing of it to read.
    if rows(&db, "SELECT 1 FROM gasp_deferred_graphs LIMIT 0", &[]).is_some() {
        for sql in [
            gasp_deferred::DEFERRED_GRAPH_CHUNKS_CREATE,
            gasp_deferred::DEFERRED_GRAPHS_CHUNKS_COLUMN,
            gasp_deferred::DEFERRED_GRAPHS_GEN_COLUMN,
        ] {
            if let Err(e) = db.execute_batch(sql) {
                if !crate::d1::migration_error_is_benign(sql, &e.to_string()) {
                    return Err(format!("the deferred tables' migration: {e}"));
                }
            }
        }
    }

    // The Worker's read-back of a stored BEEF: `hex(beef) AS beef`, decoded
    // by `d1::beef_of_hex_column` (empty or undecodable: no bytes).
    // Beside it the row's proof latch (`has_proof`, `proof_verified`), for
    // the 64-byte rule; an export whose table lacks the column is read
    // without it (no row of it is latched as far as the export says).
    for (table, sql, latch) in [
        (
            "transactions",
            "SELECT txid, hex(beef) AS beef FROM transactions",
            Some("has_proof"),
        ),
        (
            "transactions_evicted",
            "SELECT txid, hex(beef) AS beef FROM transactions_evicted",
            None,
        ),
        (
            "pot_beefs",
            "SELECT txid, hex(beef) AS beef FROM pot_beefs",
            Some("proof_verified"),
        ),
    ] {
        let latched = latch.and_then(|column| {
            rows(
                &db,
                &sql.replace(" FROM ", &format!(", {column} FROM ")),
                &[],
            )
        });
        let with_latch = latched.is_some();
        for row in latched.or_else(|| rows(&db, sql, &[])).unwrap_or_default() {
            s.rows += 1;
            let txid = text(&row[0]).unwrap_or_default();
            let Some(bytes) = crate::d1::beef_of_hex_column(text(&row[1])) else {
                continue;
            };
            if s.read_beef(table, &txid, &bytes, Some(&txid))
                && with_latch
                && matches!(row.get(2), Some(Value::Integer(1)))
            {
                s.note_len64_latched(table, &txid, &bytes);
            }
        }
    }

    let table = "mutation_dead_letters";
    let letters = rows(
        &db,
        "SELECT txid, topics, message FROM mutation_dead_letters",
        &[],
    )
    .unwrap_or_default();
    for row in letters {
        s.rows += 1;
        let parked = crate::dead_letters::ParkedRow {
            txid: text(&row[0]).unwrap_or_default(),
            topics: text(&row[1]).unwrap_or_default(),
            fault: None,
            redrives: 0.0,
            redriven_at: None,
        };
        let key = format!("{}[{}]", parked.txid, parked.topics);
        let message = text(&row[2]).unwrap_or_default();
        if message.is_empty() || message == "{}" {
            continue; // a `failing` note holds no bytes
        }
        // The lever's message, then the consumer's read of it.
        let Some(body) = crate::dead_letters::redrive_message(&parked, &message, 1) else {
            s.refused(
                table,
                &key,
                None,
                "message",
                "the lever cannot re-drive it (redrive_message)",
            );
            continue;
        };
        let bytes = match block_on(queue::read_for_replay(&DirBytes(r2_dir), &body)) {
            ReadStep::Bytes(bytes) => bytes,
            ReadStep::Fault {
                fault,
                missing: true,
            } => {
                s.unread += 1;
                s.line(format!("UNREAD table={table} key={key} why={fault}"));
                continue;
            }
            ReadStep::Fault {
                fault,
                missing: false,
            } => {
                s.refused(table, &key, None, "read_for_replay", &fault);
                continue;
            }
            ReadStep::OverProof { fault } => {
                // lane INTAKE-BOUND: a parked letter (without the gated mark) the consumer would not read: named.
                // INTAKE-BOUND-FOLD-2 (L1): a class a deploy of the limb strands (its replay, which may finish a
                // partly written first submit, is stopped at every re-drive): counted by name, and the run fails.
                s.over_proof_noted(table, &key, " letter=unmarked", &fault);
                s.over_proof_unmarked_letters += 1;
                continue;
            }
            ReadStep::Acked(verdict) => {
                // `DirBytes` judges no missing object: never reached.
                s.unread += 1;
                s.line(format!("UNREAD table={table} key={key} why={verdict:?}"));
                continue;
            }
        };
        // A marked letter is read through (the consumer goes on under `NetworkAccepted`): named, never the run's
        // failure.
        let note = if body.gated {
            " letter=marked"
        } else {
            " letter=unmarked"
        };
        if s.read_beef_noted(table, &key, &bytes, None, note) {
            let verdict = submit_census::census_verdict(&bytes).as_str();
            *s.census.entry(verdict).or_default() += 1;
            // The replay's link, by the engine's subject rule (PORT-0811).
            let subject = beef_limits::parse_beef(&bytes, &beef_limits::ENGINE_BEEF_LIMITS)
                .ok()
                .and_then(|mut b| overlay_engine::subject::subject_txid_of(&mut b));
            s.read_linked(table, &key, &bytes, subject.as_deref());
        }
    }

    // PORT-0811: the raw transactions a Worker parses back from D1.
    for row in rows(
        &db,
        "SELECT txid, outputIndex, sweepTxid, sweepRawHex FROM hopsweep_records",
        &[],
    )
    .unwrap_or_default()
    {
        s.rows += 1;
        let key = format!(
            "{}:{}",
            text(&row[0]).unwrap_or_default(),
            text(&row[1]).unwrap_or_default()
        );
        let named = text(&row[2]);
        s.read_raw_tx("hopsweep_records", &key, text(&row[3]), named.as_deref());
    }
    // The filed refunds, and those an eviction moved to the twin.
    for (table, sql) in [
        (
            "potrefund_records",
            "SELECT txid, outputIndex, refundRawHex FROM potrefund_records WHERE refundRawHex IS NOT NULL",
        ),
        (
            "potrefund_records_evicted",
            "SELECT txid, outputIndex, refundRawHex FROM potrefund_records_evicted WHERE refundRawHex IS NOT NULL",
        ),
    ] {
        for row in rows(&db, sql, &[]).unwrap_or_default() {
            s.rows += 1;
            let key = format!(
                "{}:{}",
                text(&row[0]).unwrap_or_default(),
                text(&row[1]).unwrap_or_default()
            );
            s.read_raw_tx(table, &key, text(&row[2]), None);
        }
    }

    // PORT-0811 fold: the deferred EF jobs' bytes at rest (`ef_deferred_jobs`,
    // their stream in `ef_deferred_chunks` or the R2 object
    // `ef-deferred/<reference>`), read back as the job's run reads them
    // (`ef_deferred::stream_of_chunks`, `checked_at_rest`, `job_submission`:
    // the length and the reference), then by the gated arm's readers.
    if rows(&db, "SELECT 1 FROM ef_deferred_jobs LIMIT 0", &[]).is_some() {
        if let Err(e) = db.execute_batch(crate::ef_deferred::JOBS_ADD_LEGS_FROM) {
            if !crate::d1::migration_error_is_benign(
                crate::ef_deferred::JOBS_ADD_LEGS_FROM,
                &e.to_string(),
            ) {
                return Err(format!("the deferred jobs' migration: {e}"));
            }
        }
    }
    let table = "ef_deferred_jobs";
    for row in rows(&db, "SELECT reference FROM ef_deferred_jobs", &[]).unwrap_or_default() {
        s.rows += 1;
        let reference = text(&row[0]).unwrap_or_default();
        let Some(job) = export_job(&db, &reference) else {
            s.refused(
                table,
                &reference,
                None,
                "job",
                "the job row does not read (JOB_READ_SQL)",
            );
            continue;
        };
        let settled = matches!(job.state.as_str(), "done" | "failed");
        let at_rest = if job.at_rest == "r2" {
            let key = format!("{}{reference}", crate::ef_deferred::R2_PREFIX);
            match r2_dir.and_then(|dir| {
                std::fs::read(dir.join(&key))
                    .or_else(|_| std::fs::read(dir.join(key.replace('/', "_"))))
                    .ok()
            }) {
                Some(bytes) => Ok(bytes),
                None if settled => {
                    s.settled_job(table, &job);
                    continue;
                }
                None => {
                    s.unread += 1;
                    s.line(format!(
                        "UNREAD table={table} key={reference} why={key} not in the directory"
                    ));
                    continue;
                }
            }
        } else {
            // A chunks table the input does not hold says nothing of the bytes.
            let none_left = empty.contains("ef_deferred_chunks")
                || rows(
                    &db,
                    "SELECT 1 FROM ef_deferred_chunks WHERE reference = ?1 LIMIT 1",
                    &[&reference],
                )
                .is_some_and(|left| left.is_empty());
            if settled && none_left {
                s.settled_job(table, &job);
                continue;
            }
            let mut hexes = Vec::new();
            for idx in 0..job.chunks as i64 {
                let hex_chunk = rows(&db, crate::ef_deferred::CHUNK_READ_SQL, &[&reference, &idx])
                    .and_then(|r| r.into_iter().next())
                    .and_then(|r| text(&r[0]));
                let gone = hex_chunk.is_none();
                hexes.push(hex_chunk);
                if gone {
                    break;
                }
            }
            crate::ef_deferred::stream_of_chunks(&job, hexes)
        };
        let submission = match at_rest
            .and_then(|bytes| crate::ef_deferred::checked_at_rest(&job, bytes))
            .and_then(|bytes| crate::ef_deferred::job_submission(&job, bytes))
        {
            Ok(submission) => submission,
            Err(e) => {
                s.refused(table, &reference, None, "ef_job", &e);
                continue;
            }
        };
        let subject = Some(job.subject_txid.as_str()).filter(|t| !t.is_empty());
        // INTAKE-BOUND-FOLD-2 (L1): a job past the limb prints its `legs_from`; one past 0 (an earlier run posted its
        // subject) is a class a deploy of the limb strands: counted by name, and the run fails.
        // The read's own limb names it (`over_proof` moves): the reader makes one call of the limb per body.
        let legs_from = job.legs_from as u64;
        let note = format!(" legs_from={legs_from}");
        let named_before = s.over_proof;
        let read = s.read_beef_noted(table, &reference, &submission.beef, subject, &note);
        if legs_from > 0 && s.over_proof > named_before {
            s.over_proof_posted_jobs += 1;
        }
        if read {
            // The gated arm's own conversion: the run's EF batch.
            if let Err(e) = crate::ef::beef_to_ef_batch(&submission.beef) {
                s.refused(table, &reference, None, "ef_batch", &e.to_string());
            }
        }
    }

    // PORT-0811 fold: the handfile batches' payloads (`handfile_batches.payloadsHex`), read back by both Workers
    // through `HandfileBatch::of_stored` and served verbatim (no Worker parses a payload back; a client re-verifies
    // the batch). The potrefund payload carries the refund's raw transaction after its fixed head (the tag, the
    // identity, the game, the pot outpoint): it is read as the exploded row's `refundRawHex` is.
    let table = "handfile_batches";
    for row in rows(
        &db,
        "SELECT batchKey, hopTxid, payloadsHex, identitySigHex, settleSigHex FROM handfile_batches",
        &[],
    )
    .unwrap_or_default()
    {
        s.rows += 1;
        let col = |i: usize| text(&row[i]).unwrap_or_default();
        let key = col(0);
        let Some(batch) = overlay_discovery::handfile::HandfileBatch::of_stored(
            &key,
            &col(1),
            &col(2),
            &col(3),
            &col(4),
            0,
        ) else {
            s.refused(
                table,
                &key,
                None,
                "payloads",
                "the column does not read (HandfileBatch::of_stored)",
            );
            continue;
        };
        let head = overlay_discovery::potrefund::POTREFUND_TAG.len() + 33 + 32 + 32 + 4;
        match batch.payloads.get(3).and_then(|p| hex::decode(p).ok()) {
            Some(refund)
                if refund.len() > head
                    && refund.starts_with(overlay_discovery::potrefund::POTREFUND_TAG) =>
            {
                s.read_raw_tx(
                    table,
                    &format!("{key}#refund"),
                    Some(hex::encode(&refund[head..])),
                    None,
                );
            }
            _ => s.refused(
                table,
                &key,
                None,
                "payloads",
                "the potrefund payload does not read",
            ),
        }
    }

    let table = "gasp_deferred_graphs";
    let heads = rows(
        &db,
        "SELECT host, topic, outpoint FROM gasp_deferred_graphs",
        &[],
    )
    .unwrap_or_default();
    for row in heads {
        s.rows += 1;
        let (host, topic, outpoint) = (
            text(&row[0]).unwrap_or_default(),
            text(&row[1]).unwrap_or_default(),
            text(&row[2]).unwrap_or_default(),
        );
        let key = format!("{host}|{topic}|{outpoint}");
        let export = ExportRows {
            db: &db,
            json_bytes: std::cell::Cell::new(0),
        };
        let record = match block_on(gasp_deferred::read_deferred_graph(
            &export, &host, &topic, &outpoint,
        )) {
            Ok(DeferredRead::Record(record)) => {
                s.bytes += export.json_bytes.get();
                record
            }
            Ok(DeferredRead::Absent) => continue,
            Ok(DeferredRead::PartMissing { seq, gen }) => {
                // The Worker drops such a record (`get_deferred_graph`).
                s.unread += 1;
                s.line(format!(
                    "UNREAD table={table} key={key} why=part-{seq}-of-gen-{gen}-missing"
                ));
                continue;
            }
            Ok(DeferredRead::Unparsed(e)) => {
                s.refused(table, &key, None, "record", &e);
                continue;
            }
            Err(e) => {
                s.refused(table, &key, None, "row", &e);
                continue;
            }
        };
        s.deferred_records += 1;
        for (i, walked) in record.nodes.iter().enumerate() {
            s.deferred_nodes += 1;
            let node_key = format!("{key}#node{i}");
            if let Ok(raw) = hex::decode(&walked.node.raw_tx) {
                let proof = walked.node.proof.as_deref();
                s.note_form_raw(table, &node_key, &raw, "node", proof);
            }
            if let Err(e) = bsv_rs::transaction::Transaction::from_hex(&walked.node.raw_tx) {
                s.refused(table, &node_key, None, "rawTx", &e.to_string());
            }
            if let Some(proof) = &walked.node.proof {
                // A peer's proof at rest: read as the resume reads it (under the
                // Worker's limb); past it, named apart (the fold's M5).
                match crate::WORKER_WALK_BUDGET.proof_from_hex(proof) {
                    Err(e) if beef_limits::is_proof_limb(&e) => {
                        s.over_proof(table, &node_key, &e.to_string());
                    }
                    Err(e) => s.refused(table, &node_key, None, "proof", &e.to_string()),
                    Ok(_) => {}
                }
            }
        }
    }

    // The spenders the owed list keeps decoded: no bytes at rest, so nothing
    // here but the unlisted form's question (the module doc).
    for row in rows(&db, "SELECT txid, bytesJson FROM owed_spender_bytes", &[]).unwrap_or_default()
    {
        s.rows += 1;
        let key = text(&row[0]).unwrap_or_default();
        s.note_form_spender(&key, text(&row[1]).as_deref());
    }

    for line in absent {
        s.absent += 1;
        s.line(line);
    }
    let line = s.summary_line();
    s.line(line);
    let verdict = s.verdict_line();
    s.line(verdict);
    Ok(s)
}

/// The captain's run: see the module doc.
#[test]
#[ignore = "reads a D1 export named by STORED_ROWS_INPUT"]
fn read_the_export() {
    let inputs: Vec<PathBuf> = std::env::var("STORED_ROWS_INPUT")
        .expect("STORED_ROWS_INPUT: comma-separated export files")
        .split(',')
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
        .collect();
    let r2 = std::env::var("STORED_ROWS_R2_DIR").ok().map(PathBuf::from);
    let s = read_export(&inputs, r2.as_deref()).unwrap();
    s.verdict().unwrap();
}

#[cfg(test)]
mod self_test {
    use super::*;
    use crate::queue::MutationMessage;

    fn fixture(rel: &str) -> Vec<u8> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(rel);
        let raw = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        if rel.ends_with(".hex") {
            hex::decode(String::from_utf8(raw).unwrap().trim()).unwrap()
        } else {
            raw
        }
    }

    /// Every BEEF fixture in the tree, by name.
    fn fixtures() -> Vec<(&'static str, Vec<u8>)> {
        [
            "tests/fixtures/ef/loop2_join_5ad2764c_incomplete.beef",
            "tests/fixtures/ef/loop2_join_f9e85aab_represent.beef",
            "tests/fixtures/ef/parent_a7d76588_beef.hex",
            "../overlay-engine/tests/fixtures/zanaadu-pf-head-dc4ca9ea.beef",
            "../../tools/lane-script/fixtures/valid.beef.hex",
            "../../tools/lane-script/fixtures/corrupted.beef.hex",
        ]
        .into_iter()
        .map(|rel| (rel, fixture(rel)))
        .collect()
    }

    fn txid_of(bytes: &[u8]) -> String {
        beef_limits::read_beef(bytes)
            .unwrap()
            .subject
            .or_else(|| beef_limits::read_beef(bytes).unwrap().last_txid)
            .unwrap()
    }

    fn sql_blob(bytes: &[u8]) -> String {
        format!("X'{}'", hex::encode(bytes))
    }

    fn sql_text(t: &str) -> String {
        format!("'{}'", t.replace('\'', "''"))
    }

    /// The schema as the Worker's migrations leave it, for the tables read.
    fn schema_sql() -> String {
        let mut sql = String::from(
            "PRAGMA defer_foreign_keys=TRUE;\n\
             CREATE TABLE transactions (txid TEXT PRIMARY KEY, beef BLOB, has_proof INTEGER NOT NULL DEFAULT 0);\n\
             CREATE TABLE pot_beefs (txid TEXT PRIMARY KEY, beef BLOB NOT NULL, createdAt INTEGER);\n",
        );
        sql.push_str(crate::dead_letters::DEAD_LETTERS_CREATE);
        sql.push_str(";\nALTER TABLE mutation_dead_letters ADD COLUMN r2_key TEXT;\n");
        sql.push_str(crate::gasp_deferred::DEFERRED_GRAPHS_CREATE);
        sql.push_str(";\n");
        sql.push_str(crate::gasp_deferred::DEFERRED_GRAPH_CHUNKS_CREATE);
        sql.push_str(";\n");
        sql.push_str(crate::gasp_deferred::DEFERRED_GRAPHS_CHUNKS_COLUMN);
        sql.push_str(";\n");
        sql.push_str(crate::gasp_deferred::DEFERRED_GRAPHS_GEN_COLUMN);
        sql.push_str(";\n");
        sql
    }

    /// A deferred-graph record of two nodes: a raw transaction and a proven
    /// one with its own BUMP.
    fn two_node_record() -> String {
        let valid = fixture("../../tools/lane-script/fixtures/valid.beef.hex");
        let manifest: serde_json::Value =
            serde_json::from_slice(&fixture("../../tools/lane-script/fixtures/manifest.json"))
                .unwrap();
        let funding = manifest["valid"]["funding_txid"].as_str().unwrap();
        let funding_tx = beef_limits::transaction_from_beef(
            &valid,
            Some(funding),
            &beef_limits::STORED_BEEF_LIMITS,
        )
        .unwrap();
        let proof = beef_limits::own_bump(&valid, funding).unwrap().to_hex();
        let node = |raw_tx: String, proof: Option<String>| {
            serde_json::json!({
                "node": {"graphID": "aa.0", "rawTx": raw_tx, "outputIndex": 0, "proof": proof},
                "spentBy": null
            })
        };
        serde_json::json!({
            "peer": "https://peer.example", "topic": "tm_test", "outpoint": "aa.0", "score": 1,
            "nodes": [
                node(manifest["valid"]["subject_raw_hex"].as_str().unwrap().into(), None),
                node(funding_tx.to_hex(), Some(proof)),
            ],
            "pending": [], "calls": 3, "passes": 1, "reason": "bytes"
        })
        .to_string()
    }

    /// The SQL of `record` cut into parts of `chunk` bytes, its parts
    /// written by `part_sql` (a part's value as SQL).
    fn record_sql(record: &str, chunk: usize, part_sql: impl Fn(&str) -> String) -> String {
        let plan = crate::gasp_deferred::chunk_plan(record, chunk);
        let mut sql = format!(
            "INSERT INTO \"gasp_deferred_graphs\" VALUES('https://peer.example','tm_test','aa.0',1,2,0,3,1,'bytes',{},{},1,1,{},{});\n",
            record.len(),
            sql_text(plan.head),
            plan.rest.len(),
            sql_text(&plan.gen)
        );
        for (i, part) in plan.rest.iter().enumerate() {
            sql.push_str(&format!(
                "INSERT INTO \"gasp_deferred_graph_chunks\" VALUES('https://peer.example','tm_test','aa.0',{},{},{},1);\n",
                sql_text(&plan.gen),
                i + 1,
                part_sql(part)
            ));
        }
        sql
    }

    /// The reader over one SQL export written to a fresh directory.
    fn read_sql(name: &str, sql: &str, r2: Option<&Path>) -> Summary {
        let dir = std::env::temp_dir().join(format!("e585-land-f6-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let export = dir.join("export.sql");
        std::fs::write(&export, sql).unwrap();
        let s = read_export(&[export], r2).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        s
    }

    /// The reader's own source, its tests cut off.
    fn reader_source() -> &'static str {
        let whole = include_str!("stored_rows.rs");
        &whole[..whole.find("mod self_test {").unwrap()]
    }

    /// PREP-051: the reader names a stored body that holds a FALSE PROOF
    /// CLAIM on any entry (`FALSE-CLAIM .. kind=false_claim`, with whether
    /// the walk's read refuses the body whole) and a LATCHED row whose own
    /// entry is exactly 64 bytes (`LEN64-LATCHED .. kind=len64_latched`);
    /// both are counted in the `SUMMARY` and the run's `VERDICT` fails on
    /// either. An honest proven row, a 64-byte row that is not latched and a
    /// 65-byte latched row are named by neither.
    #[test]
    fn prep051_the_reader_names_a_false_proof_claim_and_a_latched_64_byte_row() {
        use bsv_rs::script::{LockingScript, Script, UnlockingScript};
        use bsv_rs::transaction::{
            MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
        };
        let tx_of = |source: &str, lock_len: usize| {
            let mut tx = Transaction::new();
            let mut input = TransactionInput::new(source.to_string(), 0);
            input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
            tx.inputs.push(input);
            let mut lock = vec![0x61; lock_len - 1];
            lock.push(0x51);
            tx.outputs.push(TransactionOutput::new(
                1_000,
                LockingScript::from_binary(&lock).unwrap(),
            ));
            assert_eq!(tx.to_binary().len(), 60 + lock_len);
            tx
        };
        let path_of = |txid: &str, height: u32| {
            MerklePath::new(
                height,
                vec![vec![
                    MerklePathLeaf::new(0, "ee".repeat(32)),
                    MerklePathLeaf::new_txid(1, txid.to_string()),
                ]],
            )
            .unwrap()
        };
        // The wire's V1 frame by hand, the entries in the order given.
        let wire = |bumps: &[MerklePath], txs: &[(&Transaction, Option<u8>)]| {
            let mut out = vec![0x01, 0x00, 0xbe, 0xef, u8::try_from(bumps.len()).unwrap()];
            for bump in bumps {
                out.extend(bump.to_binary());
            }
            out.push(u8::try_from(txs.len()).unwrap());
            for (tx, named) in txs {
                out.extend(tx.to_binary());
                match named {
                    Some(index) => out.extend([0x01, *index]),
                    None => out.push(0x00),
                }
            }
            out
        };
        let run = |rows: &[(&str, &Transaction, &[u8], u8)]| {
            let mut sql = String::from(
                "CREATE TABLE transactions (txid TEXT PRIMARY KEY, beef BLOB, has_proof INTEGER NOT NULL DEFAULT 0);\n\
                 CREATE TABLE pot_beefs (txid TEXT PRIMARY KEY, beef BLOB NOT NULL, createdAt INTEGER, proof_verified INTEGER NOT NULL DEFAULT 0);\n",
            );
            for (table, tx, beef, latched) in rows {
                let columns = if *table == "transactions" {
                    "(txid, beef, has_proof)"
                } else {
                    "(txid, beef, proof_verified)"
                };
                sql.push_str(&format!(
                    "INSERT INTO \"{table}\" {columns} VALUES({},{},{latched});\n",
                    sql_text(&tx.id()),
                    sql_blob(beef)
                ));
            }
            read_sql("prep051", &sql, None)
        };

        let grand = tx_of(&"aa".repeat(32), 9);
        let parent = tx_of(&grand.id(), 9);
        let subject = tx_of(&parent.id(), 9);
        let other = tx_of(&"bb".repeat(32), 9);
        let small = tx_of(&grand.id(), 4);
        let bumps = [
            path_of(&grand.id(), 800_000),
            path_of(&parent.id(), 800_001),
        ];

        // The honest shapes: named by neither kind, the run clean.
        let honest = wire(
            &bumps,
            &[(&grand, Some(0)), (&parent, Some(1)), (&subject, None)],
        );
        let proven_65 = wire(&[path_of(&other.id(), 800_000)], &[(&other, Some(0))]);
        let unlatched_64 = wire(
            &[path_of(&grand.id(), 800_000), path_of(&small.id(), 800_001)],
            &[(&grand, Some(0)), (&small, Some(1))],
        );
        let s = run(&[
            ("transactions", &subject, &honest, 0),
            ("transactions", &other, &proven_65, 1),
            ("pot_beefs", &other, &proven_65, 1),
            ("transactions", &small, &unlatched_64, 0),
        ]);
        assert_eq!(
            (s.false_claims, s.len64_latched, s.refusals),
            (0, 0, 0),
            "{:?}",
            s.lines
        );
        assert!(s.summary_line().contains(" false_claim=0 len64_latched=0 "));
        assert_eq!(s.verdict(), Ok(()));

        // A false claim on an ANCESTOR's entry: no BUMP carries the parent.
        let no_carrier = wire(
            &bumps[..1],
            &[(&grand, Some(0)), (&parent, Some(0)), (&subject, None)],
        );
        // The parent names another BUMP than the one that carries it: the
        // walk's read takes the body, the roots check refuses the entry.
        let misnamed = wire(
            &bumps,
            &[(&grand, Some(0)), (&parent, Some(0)), (&subject, None)],
        );
        assert!(beef_limits::false_proof_claim_of(&no_carrier).is_some());
        assert!(beef_limits::false_proof_claim_of(&misnamed).is_none());
        assert!(beef_limits::false_proof_claim_of(&honest).is_none());
        let s = run(&[
            ("transactions", &subject, &no_carrier, 0),
            ("pot_beefs", &subject, &misnamed, 0),
            ("transactions", &other, &proven_65, 1),
        ]);
        assert_eq!((s.false_claims, s.len64_latched), (2, 0), "{:?}", s.lines);
        let named = |line: &str| s.lines.iter().any(|l| l.starts_with(line));
        assert!(
            named(&format!(
                "FALSE-CLAIM table=transactions key={} kind=false_claim door=refused detail=1 entry name a BUMP that does not carry the txid; the first: {} names BUMP 0",
                subject.id(),
                parent.id()
            )),
            "{:?}",
            s.lines
        );
        assert!(
            named(&format!(
                "FALSE-CLAIM table=pot_beefs key={} kind=false_claim door=reads",
                subject.id()
            )),
            "{:?}",
            s.lines
        );
        assert!(s.summary_line().contains(" false_claim=2 len64_latched=0 "));
        let failed = s.verdict().expect_err("a false claim fails the run");
        assert!(
            failed.contains(
                "2 bodies holding a false proof claim, 0 latched rows of exactly 64 bytes"
            ),
            "{failed}"
        );

        // A LATCHED row of exactly 64 bytes, in each table.
        let s = run(&[
            ("transactions", &small, &unlatched_64, 1),
            ("pot_beefs", &small, &unlatched_64, 1),
            ("transactions", &other, &proven_65, 1),
        ]);
        assert_eq!((s.false_claims, s.len64_latched), (0, 2), "{:?}", s.lines);
        for table in ["transactions", "pot_beefs"] {
            assert!(
                s.lines.iter().any(|l| l
                    == &format!(
                        "LEN64-LATCHED table={table} key={} kind=len64_latched detail=the row is latched proven and its own entry is exactly 64 bytes and names a BUMP",
                        small.id()
                    )),
                "{:?}",
                s.lines
            );
        }
        assert!(s.summary_line().contains(" false_claim=0 len64_latched=2 "));
        assert!(s
            .verdict()
            .expect_err("a latched 64-byte row fails the run")
            .contains("2 latched rows of exactly 64 bytes"));
        // The printed run reads the same verdict.
        let whole = include_str!("stored_rows.rs");
        let verdict = &whole[whole.find("pub(crate) fn verdict(").unwrap()..];
        let verdict = &verdict[..verdict.find("Ok(())").unwrap()];
        assert!(
            verdict.contains("self.false_claims == 0")
                && verdict.contains("self.len64_latched == 0")
        );
    }

    /// An export as `wrangler d1 export` writes it (the schema, then one
    /// INSERT a row), every fixture in each BEEF table, a dead letter inline
    /// and one by R2 key, and a deferred-graph record cut into three parts;
    /// then one corrupted body. Every fixture reads clean; the corrupted
    /// body is named with its table, its key, its offset and its kind.
    #[test]
    fn e585_land_every_fixture_reads_clean_and_a_corrupted_one_names_its_offset() {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let dir =
            std::env::temp_dir().join(format!("e585-land-stored-rows-{}", std::process::id()));
        let r2 = dir.join("r2");
        std::fs::create_dir_all(&r2).unwrap();
        let mut sql = schema_sql();

        let fixtures = fixtures();
        let mut total = 0u64;
        let mut largest = 0u64;
        for (_, bytes) in &fixtures {
            let txid = txid_of(bytes);
            total += 2 * bytes.len() as u64;
            largest = largest.max(bytes.len() as u64);
            for table in ["transactions", "pot_beefs"] {
                sql.push_str(&format!(
                    "INSERT INTO \"{table}\" VALUES({},{},0);\n",
                    sql_text(&txid),
                    sql_blob(bytes)
                ));
            }
        }
        // A dead letter inline, and one whose body is in R2.
        let (inline_rel, inline) = &fixtures[1];
        let message = MutationMessage {
            beef_b64: STANDARD.encode(inline),
            r2: None,
            topics: vec!["tm_test".into()],
            mode: "historical-tx".into(),
            reason: queue::REPLAY_REASON_PHASE3_FAULT.into(),
            redrive: None,
            ef_job: None,
            gated: false,
        };
        let (_, keyed) = &fixtures[3];
        let sha = hex::encode(bsv_rs::primitives::hash::sha256(keyed));
        let topics = vec!["tm_test".to_string()];
        let r = BeefRef {
            key: queue::r2_key(&sha, &topics, "historical-tx"),
            sha256: sha,
            bytes: keyed.len() as u64,
            txid: Some(txid_of(keyed)),
        };
        std::fs::create_dir_all(r2.join(Path::new(&r.key).parent().unwrap())).unwrap();
        std::fs::write(r2.join(&r.key), keyed).unwrap();
        let by_key = MutationMessage {
            beef_b64: String::new(),
            r2: Some(r.clone()),
            ..message.clone()
        };
        total += (inline.len() + keyed.len()) as u64;
        for (txid, m, key) in [
            (txid_of(inline), &message, None),
            (txid_of(keyed), &by_key, Some(r.key.clone())),
        ] {
            sql.push_str(&format!(
                "INSERT INTO \"mutation_dead_letters\" (txid, topics, message, status, first_seen_at, r2_key) VALUES({},'tm_test',{},'parked',1,{});\n",
                sql_text(&txid),
                sql_text(&serde_json::to_string(m).unwrap()),
                key.as_deref().map_or("NULL".to_string(), sql_text)
            ));
        }
        // A failing note: no bytes, nothing read.
        sql.push_str("INSERT INTO \"mutation_dead_letters\" (txid, topics, message, status, first_seen_at) VALUES('note','tm_test','','failing',1);\n");

        // A deferred-graph record of two nodes, cut into three parts.
        let record = two_node_record();
        let plan = crate::gasp_deferred::chunk_plan(&record, record.len() / 3 + 1);
        assert_eq!(plan.rest.len(), 2, "the record is cut into three parts");
        total += record.len() as u64;
        sql.push_str(&record_sql(&record, record.len() / 3 + 1, sql_text));
        let export = dir.join("clean.sql");
        std::fs::write(&export, &sql).unwrap();

        let s = read_export(&[export], Some(&r2)).unwrap();
        assert_eq!(s.refusals, 0, "every fixture reads clean: {:?}", s.lines);
        assert_eq!(s.unread, 0, "{:?}", s.lines);
        assert_eq!(s.beefs, 2 * fixtures.len() as u64 + 2, "{inline_rel}");
        assert_eq!(s.rows, 2 * fixtures.len() as u64 + 3 + 1);
        assert_eq!(s.bytes, total);
        assert_eq!(s.largest_body.0, largest);
        assert!(s.largest_estimate.0 > 0);
        assert_eq!((s.deferred_records, s.deferred_nodes), (1, 2));
        assert_eq!(
            s.census.values().sum::<u64>(),
            2,
            "both letters are censused"
        );
        let n = s.lines.len();
        assert!(s.lines[n - 2].starts_with("SUMMARY rows="));
        assert_eq!(s.lines[n - 1], "VERDICT clean");
        assert_eq!(s.verdict(), Ok(()));

        // One corrupted body: a fixture with a byte after its frame, stored
        // in pot_beefs, and an R2 object the directory does not hold.
        let (_, honest) = &fixtures[1];
        let mut corrupted = honest.clone();
        corrupted.push(0x00);
        let txid = txid_of(honest);
        let mut bad = sql;
        bad.push_str(&format!(
            "INSERT INTO \"pot_beefs\" VALUES('corrupted',{},0);\n",
            sql_blob(&corrupted)
        ));
        let gone = MutationMessage {
            r2: Some(BeefRef {
                key: "mutations/00/11".into(),
                ..r
            }),
            ..by_key
        };
        bad.push_str(&format!(
            "INSERT INTO \"mutation_dead_letters\" (txid, topics, message, status, first_seen_at) VALUES('gone','tm_test',{},'parked',1);\n",
            sql_text(&serde_json::to_string(&gone).unwrap())
        ));
        let export = dir.join("corrupted.sql");
        std::fs::write(&export, &bad).unwrap();
        let s = read_export(&[export], Some(&r2)).unwrap();
        assert_eq!(s.refusals, 1, "{:?}", s.lines);
        let refused = s.lines.iter().find(|l| l.starts_with("REFUSED")).unwrap();
        assert!(
            refused.starts_with(&format!(
                "REFUSED table=pot_beefs key=corrupted offset={} kind=TrailingBytes",
                honest.len()
            )),
            "{refused} ({txid})"
        );
        assert_eq!(s.unread, 1);
        assert!(s.lines.iter().any(|l| l.starts_with(
            "UNREAD table=mutation_dead_letters key=gone[tm_test] why=the R2 object mutations/00/11 is MISSING"
        )), "{:?}", s.lines);

        // The JSON form: one file a table, a BLOB as an array of bytes.
        let json = serde_json::json!([{
            "results": [
                {"txid": txid_of(honest), "beef": honest.iter().map(|b| u64::from(*b)).collect::<Vec<_>>()},
                {"txid": "corrupted", "beef": corrupted.iter().map(|b| u64::from(*b)).collect::<Vec<_>>()},
            ],
            "success": true
        }]);
        let path = dir.join("transactions.json");
        std::fs::write(&path, json.to_string()).unwrap();
        let s = read_export(&[path], None).unwrap();
        assert_eq!((s.beefs, s.refusals), (2, 1), "{:?}", s.lines);
        assert!(s.lines[0].contains(&format!("offset={} kind=TrailingBytes", honest.len())));
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ── The land lens E585-LAND-L3: the reader calls the Worker's reads ──

    /// THE PIN (L3, the letters). A parked letter's bytes are read as the
    /// lever re-drives them and the consumer reads them
    /// (`dead_letters::redrive_message`, then `queue::read_for_replay`):
    /// (a) an inline body that is no base64 is the consumer's own fault
    /// text; (b) a message with neither `r2` nor `beefB64` whose `r2_key`
    /// COLUMN names a valid object is refused, as the consumer (which reads
    /// `body.r2` alone) refuses it; (c) a keyed object with a flipped byte is
    /// the R2 read's own refusal (`queue::replay_object`). RED on `e2c561c`:
    /// (b) read the column's object clean (`refusals` 0, not 1).
    #[test]
    fn e585_land_f6_l3_a_letter_is_read_by_the_consumers_own_read() {
        let dir = std::env::temp_dir().join(format!("e585-land-f6-r2-{}", std::process::id()));
        let keyed = fixture("../overlay-engine/tests/fixtures/zanaadu-pf-head-dc4ca9ea.beef");
        let sha = hex::encode(bsv_rs::primitives::hash::sha256(&keyed));
        let topics = vec!["tm_test".to_string()];
        let r = BeefRef {
            key: queue::r2_key(&sha, &topics, "historical-tx"),
            sha256: sha,
            bytes: keyed.len() as u64,
            txid: Some(txid_of(&keyed)),
        };
        std::fs::create_dir_all(dir.join(Path::new(&r.key).parent().unwrap())).unwrap();
        let letter = |txid: &str, message: &serde_json::Value, column: Option<&str>| {
            format!(
                "INSERT INTO \"mutation_dead_letters\" (txid, topics, message, status, first_seen_at, r2_key) VALUES({},'tm_test',{},'parked',1,{});\n",
                sql_text(txid),
                sql_text(&message.to_string()),
                column.map_or("NULL".to_string(), sql_text)
            )
        };
        let base = serde_json::json!({"topics": ["tm_test"], "mode": "historical-tx",
            "reason": queue::REPLAY_REASON_PHASE3_FAULT});

        // (a)
        let mut a = base.clone();
        a["beef_b64"] = "%%not base64%%".into();
        let s = read_sql("a", &(schema_sql() + &letter("aa", &a, None)), None);
        let expected = match block_on(queue::read_for_replay(
            &DirBytes(None),
            &serde_json::from_value(a).unwrap(),
        )) {
            ReadStep::Fault { fault, .. } => fault,
            other => panic!("{other:?}"),
        };
        assert_eq!(s.refusals, 1, "{:?}", s.lines);
        assert!(
            s.lines[0].starts_with(&format!(
                "REFUSED table=mutation_dead_letters key=aa[tm_test] offset=- kind=read_for_replay detail={expected}"
            )),
            "{:?}",
            s.lines
        );

        // (b)
        std::fs::write(dir.join(&r.key), &keyed).unwrap();
        let s = read_sql(
            "b",
            &(schema_sql() + &letter("bb", &base, Some(&r.key))),
            Some(&dir),
        );
        assert_eq!(
            (s.refusals, s.beefs),
            (1, 0),
            "the r2_key column is not the consumer's read: {:?}",
            s.lines
        );
        assert!(s.lines[0].contains("kind=read_for_replay detail=invalid base64 BEEF"));

        // (c)
        let mut flipped = keyed.clone();
        flipped[keyed.len() / 2] ^= 0x01;
        std::fs::write(dir.join(&r.key), &flipped).unwrap();
        let mut c = base.clone();
        c["r2"] = serde_json::to_value(&r).unwrap();
        let s = read_sql(
            "c",
            &(schema_sql() + &letter("cc", &c, Some(&r.key))),
            Some(&dir),
        );
        assert_eq!(s.refusals, 1, "{:?}", s.lines);
        assert!(
            s.lines[0].contains("detail=the R2 object was refused (the object"),
            "{:?}",
            s.lines
        );
        let _ = std::fs::remove_dir_all(&dir);

        // The shape: the reader calls the Worker's reads, and has none of
        // its own.
        let source = reader_source();
        for call in [
            "crate::dead_letters::redrive_message(",
            "queue::read_for_replay(",
            "queue::replay_object(",
        ] {
            assert!(source.contains(call), "the reader calls {call}");
        }
        for own in ["STANDARD.decode(", "check_replay_blob(", "decode_beef_b64("] {
            assert!(!source.contains(own), "the reader reads by its own {own}");
        }
    }

    /// THE PIN (L3, the deferred graph). A record is read by
    /// `gasp_deferred::read_deferred_graph`, the Worker's own read, over the
    /// shipped statements and D1's column types: a part stored as a BLOB is
    /// the Worker's fault (D1 deserializes `part` as a String) and is
    /// refused; a part that is gone is UNREAD and fails the run. RED on
    /// `e2c561c`: the BLOB part was read as UTF-8 text and the record read
    /// clean (`refusals` 0, not 1).
    #[test]
    fn e585_land_f6_l3_a_deferred_record_is_read_as_the_worker_reads_it() {
        let record = two_node_record();
        let chunk = record.len() / 3 + 1;
        let s = read_sql(
            "text",
            &(schema_sql() + &record_sql(&record, chunk, sql_text)),
            None,
        );
        assert_eq!(s.verdict(), Ok(()), "{:?}", s.lines);
        assert_eq!((s.deferred_records, s.deferred_nodes), (1, 2));

        let as_blob = |part: &str| format!("X'{}'", hex::encode(part));
        let s = read_sql(
            "blob",
            &(schema_sql() + &record_sql(&record, chunk, as_blob)),
            None,
        );
        assert_eq!((s.refusals, s.deferred_records), (1, 0), "{:?}", s.lines);
        assert!(
            s.lines[0].starts_with(
                "REFUSED table=gasp_deferred_graphs key=https://peer.example|tm_test|aa.0 offset=- kind=row detail=column part is Blob, not TEXT"
            ),
            "{:?}",
            s.lines
        );

        let torn: String = record_sql(&record, chunk, sql_text)
            .lines()
            .filter(|l| !l.contains("gasp_deferred_graph_chunks") || !l.contains(",2,"))
            .map(|l| format!("{l}\n"))
            .collect();
        let s = read_sql("torn", &(schema_sql() + &torn), None);
        assert_eq!((s.refusals, s.unread), (0, 1), "{:?}", s.lines);
        assert!(s.verdict().is_err());

        let source = reader_source();
        assert!(source.contains("gasp_deferred::read_deferred_graph("));
        assert!(
            !source.contains("SELECT part FROM"),
            "the reader reads a part by the shipped statement"
        );
    }

    /// THE PIN (L3, the column type). A BEEF stored as hex TEXT is read back
    /// as the Worker reads it (`hex(beef)`, `d1::beef_of_hex_column`): the
    /// hex of its ASCII bytes, which the door refuses. RED on `e2c561c`: the
    /// reader hex-decoded the TEXT and read it clean (`refusals` 0, not 1).
    /// The link bound's shape: a proven parent of `n` `OP_1` outputs, every
    /// one spent by one child; 1,400 of each are past the engine's link bound
    /// (`beef_limits::LINK_HEAP_MAX_BYTES`).
    fn shared_parent_beef(n: u32) -> (Vec<u8>, String) {
        use bsv_rs::script::{LockingScript, Script, UnlockingScript};
        use bsv_rs::transaction::{
            Beef, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
        };
        let op_1 = || LockingScript::from_script(Script::from_binary(&[0x51]).unwrap());
        let mut parent = Transaction::new();
        parent.inputs.push(TransactionInput {
            source_txid: Some("aa".repeat(32)),
            source_output_index: 0,
            unlocking_script: Some(UnlockingScript::from_script(Script::new())),
            ..Default::default()
        });
        parent.outputs = (0..n).map(|_| TransactionOutput::new(1, op_1())).collect();
        let parent_txid = parent.id();
        let mut child = Transaction::new();
        for vout in 0..n {
            child.inputs.push(TransactionInput {
                source_txid: Some(parent_txid.clone()),
                source_output_index: vout,
                unlocking_script: Some(UnlockingScript::from_script(Script::new())),
                ..Default::default()
            });
        }
        child.outputs.push(TransactionOutput::new(1, op_1()));
        let mut beef = Beef::new();
        let bump = beef.merge_bump(
            MerklePath::new(
                900_000,
                vec![vec![MerklePathLeaf::new_txid(0, parent_txid)]],
            )
            .unwrap(),
        );
        beef.merge_raw_tx(parent.to_binary(), Some(bump));
        beef.merge_raw_tx(child.to_binary(), None);
        (beef.to_binary(), child.id())
    }

    /// PORT-0811, the reader's extension: one run names every stored row the
    /// 0.8.11 readers refuse or read differently. A raw transaction column
    /// holding a byte after the transaction (`hopsweep_records.sweepRawHex`,
    /// `potrefund_records.refundRawHex`) is `REFUSED .. kind=raw_tx`; a stored
    /// BEEF the engine's link refuses for its re-materialization is `REFUSED ..
    /// kind=link_bound`; a stored body that ends with its proven ancestor (the
    /// order a 0.7.2 build could write) is a `DIFFERS` line, never a refusal;
    /// the honest rows read clean. On the base the reader read no raw-tx
    /// column, linked without a bound and named neither class.
    #[test]
    fn p0811_r_the_reader_names_the_rows_0811_refuses_or_reads_otherwise() {
        let honest_beef = fixture("tests/fixtures/ef/loop2_join_f9e85aab_represent.beef");
        let parsed =
            beef_limits::parse_beef(&honest_beef, &beef_limits::STORED_BEEF_LIMITS).unwrap();
        let honest_tx = parsed.txs.iter().find_map(|e| e.tx().cloned()).unwrap();
        let (honest_raw, honest_txid) = (honest_tx.to_binary(), honest_tx.id());
        let mut trailing = honest_raw.clone();
        trailing.push(0x00);
        let (bound_beef, bound_txid) = shared_parent_beef(1_400);
        // A stored body ending with its proven ancestor, written by hand
        // (`Beef::to_binary` sorts a source first).
        let parent_entry = parsed
            .txs
            .iter()
            .find(|e| e.bump_index().is_some() && e.tx().is_some())
            .expect("the fixture carries a proven parent");
        let parent_tx = parent_entry.tx().unwrap().clone();
        let parent_bump = parsed.bumps[parent_entry.bump_index().unwrap()].clone();
        let spender = parsed
            .txs
            .iter()
            .filter_map(|e| e.tx())
            .find(|t| {
                t.inputs
                    .iter()
                    .any(|i| i.source_txid.as_deref() == Some(parent_tx.id().as_str()))
            })
            .expect("the fixture spends its proven parent")
            .clone();
        let mut reversed = vec![0x01, 0x00, 0xbe, 0xef, 0x01];
        reversed.extend(parent_bump.to_binary());
        reversed.push(0x02);
        reversed.extend(spender.to_binary());
        reversed.push(0x00);
        reversed.extend(parent_tx.to_binary());
        reversed.extend([0x01, 0x00]);

        let mut sql = schema_sql();
        sql.push_str(
            "CREATE TABLE hopsweep_records (identity TEXT, gameId TEXT, hopTxid TEXT, hopVout INTEGER, sweepTxid TEXT, sweepRawHex TEXT, txid TEXT, outputIndex INTEGER, createdAt INTEGER);\n\
             CREATE TABLE potrefund_records (txid TEXT, outputIndex INTEGER, refundRawHex TEXT);\n",
        );
        let sweep = |key: &str, raw: &[u8]| {
            format!(
                "INSERT INTO hopsweep_records VALUES('i','g','h',0,{},{},{},0,1);\n",
                sql_text(&honest_txid),
                sql_text(&hex::encode(raw)),
                sql_text(key)
            )
        };
        sql.push_str(&sweep("sweep-honest", &honest_raw));
        sql.push_str(&sweep("sweep-trailing", &trailing));
        sql.push_str(&format!(
            "INSERT INTO potrefund_records VALUES('refund-trailing',0,{});\n",
            sql_text(&hex::encode(&trailing))
        ));
        sql.push_str(&format!(
            "INSERT INTO pot_beefs VALUES({},{},1);\n",
            sql_text(&bound_txid),
            sql_blob(&bound_beef)
        ));
        sql.push_str(&format!(
            "INSERT INTO \"transactions\" VALUES({},{},0);\n",
            sql_text(&spender.id()),
            sql_blob(&reversed)
        ));
        let s = read_sql("p0811-r", &sql, None);
        let named = |prefix: &str| s.lines.iter().any(|l| l.starts_with(prefix));
        assert!(
            named("REFUSED table=hopsweep_records key=sweep-trailing:0 offset=- kind=raw_tx"),
            "{:?}",
            s.lines
        );
        assert!(
            !named("REFUSED table=hopsweep_records key=sweep-honest"),
            "{:?}",
            s.lines
        );
        assert!(
            named("REFUSED table=potrefund_records key=refund-trailing:0 offset=- kind=raw_tx"),
            "{:?}",
            s.lines
        );
        assert!(
            named(&format!(
                "REFUSED table=pot_beefs key={bound_txid} offset=- kind=link_bound"
            )),
            "{:?}",
            s.lines
        );
        assert!(
            named(&format!(
                "DIFFERS table=transactions key={} kind=unnamed_subject",
                spender.id()
            )),
            "{:?}",
            s.lines
        );
        assert!(
            !named(&format!("REFUSED table=transactions key={}", spender.id())),
            "the reversed body is read by its txid: {:?}",
            s.lines
        );
        assert_eq!(s.refusals, 3, "{:?}", s.lines);
        assert!(s.verdict().is_err());
    }

    #[test]
    fn e585_land_f6_l3_a_beef_stored_as_hex_text_is_refused_as_at_the_worker() {
        let honest = fixture("tests/fixtures/ef/loop2_join_f9e85aab_represent.beef");
        let txid = txid_of(&honest);
        let row = |beef: String| {
            format!(
                "INSERT INTO \"transactions\" VALUES({},{beef},0);\n",
                sql_text(&txid)
            )
        };
        let s = read_sql("blob-row", &(schema_sql() + &row(sql_blob(&honest))), None);
        assert_eq!((s.beefs, s.refusals), (1, 0), "{:?}", s.lines);
        let s = read_sql(
            "text-row",
            &(schema_sql() + &row(sql_text(&hex::encode(&honest)))),
            None,
        );
        assert_eq!((s.beefs, s.refusals), (1, 1), "{:?}", s.lines);
        assert!(
            s.lines[0].starts_with(&format!("REFUSED table=transactions key={txid} offset=0")),
            "{:?}",
            s.lines
        );
        // What the Worker's read-back gives for that TEXT: its ASCII bytes.
        let db = Connection::open_in_memory().unwrap();
        let back: String = db
            .query_row("SELECT hex(?1)", [hex::encode(&honest)], |r| r.get(0))
            .unwrap();
        assert_eq!(
            crate::d1::beef_of_hex_column(Some(back)),
            Some(hex::encode(&honest).into_bytes())
        );
        assert!(
            !reader_source().contains("fn blob("),
            "no reader of its own typing"
        );
    }

    /// A VALID BEEF past the Worker's proof limb (a proven transaction whose
    /// own BUMP carries 65,538 nodes) and its txid.
    fn wide_beef() -> (Vec<u8>, String) {
        use bsv_rs::transaction::{MerklePath, MerklePathLeaf, Transaction};
        let mut tx = Transaction::new();
        tx.inputs.push(bsv_rs::transaction::TransactionInput::new(
            "aa".repeat(32),
            0,
        ));
        tx.outputs.push(bsv_rs::transaction::TransactionOutput::new(
            1,
            bsv_rs::script::LockingScript::from_script(
                bsv_rs::script::Script::from_binary(&[0x51]).unwrap(),
            ),
        ));
        let level0 = beef_limits::LINK_ANCESTRY_PROOF_NODES_MAX + 2;
        let mut level = vec![MerklePathLeaf::new_txid(0, tx.id())];
        for offset in 1..level0 {
            level.push(MerklePathLeaf::new(offset, format!("{offset:064x}")));
        }
        let mut path = vec![level];
        let mut width = level0;
        while width > 1 {
            width = width.div_ceil(2);
            let mut row = Vec::new();
            if width > 1 && width % 2 == 1 {
                row.push(MerklePathLeaf {
                    offset: width,
                    hash: None,
                    txid: false,
                    duplicate: true,
                });
            }
            path.push(row);
        }
        path.pop();
        tx.merkle_path = Some(MerklePath::new(900_000, path).unwrap());
        let wide = tx.to_beef(false).unwrap();
        assert!(crate::WORKER_WALK_BUDGET.proof_limb(&wide).is_err());
        (wide, tx.id())
    }

    /// A parked letter of `bytes`, marked or not.
    fn letter_row(key: &str, bytes: &[u8], gated: bool) -> String {
        let b64 = {
            use base64::{engine::general_purpose::STANDARD, Engine as _};
            STANDARD.encode(bytes)
        };
        let mut m = serde_json::json!({"topics": ["tm_test"], "mode": "historical-tx",
            "reason": queue::REPLAY_REASON_PHASE3_FAULT, "beef_b64": b64});
        if gated {
            m["gated"] = true.into();
        }
        format!(
            "INSERT INTO \"mutation_dead_letters\" (txid, topics, message, status, first_seen_at, r2_key) VALUES({},'tm_test',{},'parked',1,NULL);\n",
            sql_text(key),
            sql_text(&m.to_string()),
        )
    }

    /// The fold's M5: a stored BEEF past the Worker's proof limb (a proven
    /// transaction whose own BUMP carries 65,538 nodes) and a parked letter
    /// without the gated mark carrying it are NAMED (`OVER-PROOF ..
    /// kind=over_proof`), counted apart, never a refusal. A letter WITH the
    /// gated mark is read through (the consumer takes it to the engine) and
    /// named too. RED with `69cee436`'s rule grafted (no such count; the
    /// letter a refusal). Amended by INTAKE-BOUND-FOLD-2 (L1): the unmarked
    /// letter is a class a deploy of the limb strands, so the verdict now
    /// FAILS on it (it was clean); the stored BEEF and the marked letter stay
    /// counted apart.
    #[test]
    fn ibf_m5_the_reader_names_bytes_past_the_proof_limb_apart() {
        let (wide, txid) = wide_beef();
        let sql = schema_sql()
            + &format!(
                "INSERT INTO \"transactions\" VALUES({},{},1);\n",
                sql_text(&txid),
                sql_blob(&wide)
            )
            + &letter_row("aa", &wide, false)
            + &letter_row("bb", &wide, true);
        let s = read_sql("over-proof", &sql, None);
        assert_eq!(
            (s.over_proof, s.refusals, s.unread),
            (3, 0, 0),
            "{:?}",
            s.lines
        );
        assert_eq!(
            (s.over_proof_posted_jobs, s.over_proof_unmarked_letters),
            (0, 1),
            "{:?}",
            s.lines
        );
        assert!(s.verdict().is_err(), "{:?}", s.lines);
        let named: Vec<&String> = s
            .lines
            .iter()
            .filter(|l| l.starts_with("OVER-PROOF"))
            .collect();
        assert!(named.iter().any(|l| l.contains(&format!(
            "table=transactions key={txid} kind=over_proof detail="
        ))));
        assert!(named.iter().any(|l| l.contains(
            "table=mutation_dead_letters key=aa[tm_test] kind=over_proof letter=unmarked"
        )));
        assert!(named.iter().any(|l| l.contains(
            "table=mutation_dead_letters key=bb[tm_test] kind=over_proof letter=marked"
        )));
        assert!(
            s.summary_line().contains(" over_proof=3 "),
            "{}",
            s.summary_line()
        );
    }

    /// INTAKE-BOUND-FOLD-2 (the delta review's L1, the deploy rule): the two
    /// classes a deploy of the proof limb strands make the run FAIL, each
    /// counted by name in the `SUMMARY`; every other row past the limb is
    /// counted apart and the run stays clean. Four rows, each a VALID BEEF
    /// past the limb: a deferred job at `legs_from` 0 (clean), one at
    /// `legs_from` 2 (fails), a marked letter (clean), an unmarked letter
    /// (fails). RED with the verdict ignoring either class.
    #[test]
    fn ibf2_l1_the_reader_fails_on_the_two_classes_a_deploy_strands() {
        use crate::ef_deferred::{job_reference, CHUNKS_CREATE, JOBS_ADD_LEGS_FROM, JOBS_CREATE};
        let (wide, txid) = wide_beef();
        let job = |topics: &str, legs_from: u64| {
            let reference = job_reference(topics, &wide, None);
            format!(
                "INSERT INTO ef_deferred_jobs VALUES({},{},{},'broadcast-gated',0,{len},{len},'d1',1,1,1,'queued',0,NULL,NULL,1,1,{legs_from});\n\
                 INSERT INTO ef_deferred_chunks VALUES({},0,{});\n",
                sql_text(&reference),
                sql_text(&txid),
                sql_text(topics),
                sql_text(&reference),
                sql_blob(&wide),
                len = wide.len(),
            )
        };
        let base =
            schema_sql() + &format!("{JOBS_CREATE};\n{JOBS_ADD_LEGS_FROM};\n{CHUNKS_CREATE};\n");
        let run = |rows: &str| read_sql("strand", &(base.clone() + rows), None);
        // Each class alone: (rows, posted jobs, unmarked letters, verdict clean)
        let cases = [
            (job(r#"["tm_a"]"#, 0), 0, 0, true),
            (job(r#"["tm_b"]"#, 2), 1, 0, false),
            (letter_row("bb", &wide, true), 0, 0, true),
            (letter_row("aa", &wide, false), 0, 1, false),
        ];
        for (rows, jobs, letters, clean) in &cases {
            let s = run(rows);
            assert_eq!(s.over_proof, 1, "{:?}", s.lines);
            assert_eq!((s.refusals, s.unread), (0, 0), "{:?}", s.lines);
            assert_eq!(
                (s.over_proof_posted_jobs, s.over_proof_unmarked_letters),
                (*jobs, *letters),
                "{:?}",
                s.lines
            );
            assert_eq!(s.verdict().is_ok(), *clean, "{:?}", s.lines);
        }
        // All four: the job's line prints its `legs_from`, a letter its mark,
        // the summary counts the two classes by name, the verdict says why.
        let s = run(&cases.iter().map(|c| c.0.as_str()).collect::<String>());
        let over: Vec<&String> = s
            .lines
            .iter()
            .filter(|l| l.starts_with("OVER-PROOF"))
            .collect();
        assert_eq!(over.len(), 4, "{over:?}");
        for needle in [
            "table=ef_deferred_jobs",
            "kind=over_proof legs_from=0 ",
            "kind=over_proof legs_from=2 ",
            "kind=over_proof letter=marked ",
            "kind=over_proof letter=unmarked ",
        ] {
            assert!(
                over.iter().any(|l| l.contains(needle)),
                "{needle}: {over:?}"
            );
        }
        let summary = s.summary_line();
        assert!(
            summary
                .contains(" over_proof=4 over_proof_posted_jobs=1 over_proof_unmarked_letters=1 "),
            "{summary}"
        );
        let verdict = s.verdict().unwrap_err();
        assert!(
            verdict.starts_with(
                "0 refused and 0 unread rows, 1 deferred jobs past the proof limb whose earlier run posted their \
                 subject, 1 unmarked letters past the proof limb"
            ),
            "{verdict}"
        );
    }

    /// THE PIN (L3, the verdict). An UNREAD row FAILS the run: a letter
    /// whose object is not in the directory, and nothing refused, is a
    /// failed verdict and a `VERDICT FAILED` line. RED on `e2c561c`: the run
    /// asserted `refusals == 0` alone and passed over the unread row.
    #[test]
    fn e585_land_f6_l3_an_unread_row_fails_the_run() {
        let keyed = fixture("../overlay-engine/tests/fixtures/zanaadu-pf-head-dc4ca9ea.beef");
        let sha = hex::encode(bsv_rs::primitives::hash::sha256(&keyed));
        let r = BeefRef {
            key: queue::r2_key(&sha, &["tm_test".to_string()], "historical-tx"),
            sha256: sha,
            bytes: keyed.len() as u64,
            txid: Some(txid_of(&keyed)),
        };
        let message = serde_json::json!({"r2": r, "topics": ["tm_test"],
            "mode": "historical-tx", "reason": queue::REPLAY_REASON_PHASE3_FAULT});
        let sql = schema_sql()
            + &format!(
                "INSERT INTO \"mutation_dead_letters\" (txid, topics, message, status, first_seen_at) VALUES('dd','tm_test',{},'parked',1);\n",
                sql_text(&message.to_string())
            );
        let s = read_sql("unread", &sql, None);
        assert_eq!((s.refusals, s.unread), (0, 1), "{:?}", s.lines);
        let verdict = s.verdict().unwrap_err();
        assert!(
            verdict.starts_with("0 refused and 1 unread rows"),
            "{verdict}"
        );
        assert!(s
            .lines
            .last()
            .unwrap()
            .starts_with("VERDICT FAILED: 0 refused and 1 unread"));
        // The captain's run asserts the verdict, not the refusals alone.
        let whole = include_str!("stored_rows.rs");
        let run = &whole[whole.find("fn read_the_export()").unwrap()..];
        assert!(run[..run.find("\n}\n").unwrap()].contains("s.verdict().unwrap();"));
    }

    /// PORT-0811 fold: the deferred EF jobs' bytes at rest and the handfile
    /// payloads. A job held in two D1 chunks and one held in R2 read clean; a
    /// torn job (its chunks short of its length), a job whose bytes are not its
    /// reference's and a job whose BEEF the gated arm's conversion refuses are
    /// each named; an R2 job whose object is not in the directory is `UNREAD`.
    /// An honest handfile batch reads clean; one whose refund payload carries a
    /// byte after the transaction is `kind=raw_tx`; a payloads column that does
    /// not read is `kind=payloads`. On the base the reader read neither table.
    #[test]
    fn p0811_r_the_reader_reads_the_deferred_jobs_and_the_handfile_payloads() {
        use crate::ef_deferred::{job_reference, CHUNKS_CREATE, JOBS_ADD_LEGS_FROM, JOBS_CREATE};
        let beef = fixture("tests/fixtures/ef/loop2_join_f9e85aab_represent.beef");
        let (_, subject) = crate::ef::beef_to_ef_batch(&beef).unwrap();
        let mut sql = schema_sql();
        sql.push_str(&format!(
            "{JOBS_CREATE};\n{JOBS_ADD_LEGS_FROM};\n{CHUNKS_CREATE};\n"
        ));
        sql.push_str(crate::d1::HANDFILE_BATCHES_CREATE);
        sql.push_str(";\n");
        let job_row = |reference: &str,
                       topics: &str,
                       subject: &str,
                       beef_len: usize,
                       bytes: usize,
                       at_rest: &str,
                       chunks: usize| {
            format!(
                "INSERT INTO ef_deferred_jobs VALUES({},{},{},'broadcast-gated',0,{beef_len},{bytes},{},{chunks},1,1,'queued',0,NULL,NULL,1,1,0);\n",
                sql_text(reference),
                sql_text(subject),
                sql_text(topics),
                sql_text(at_rest)
            )
        };
        let chunk_row = |reference: &str, idx: usize, part: &[u8]| {
            format!(
                "INSERT INTO ef_deferred_chunks VALUES({},{idx},{});\n",
                sql_text(reference),
                sql_blob(part)
            )
        };
        // d1, clean: two chunks
        let t1 = r#"["tm_one"]"#;
        let r1 = job_reference(t1, &beef, None);
        sql.push_str(&job_row(&r1, t1, &subject, beef.len(), beef.len(), "d1", 2));
        let half = beef.len() / 2;
        sql.push_str(&chunk_row(&r1, 0, &beef[..half]));
        sql.push_str(&chunk_row(&r1, 1, &beef[half..]));
        // d1, torn: the second chunk is gone
        let t2 = r#"["tm_two"]"#;
        let r2 = job_reference(t2, &beef, None);
        sql.push_str(&job_row(&r2, t2, &subject, beef.len(), beef.len(), "d1", 2));
        sql.push_str(&chunk_row(&r2, 0, &beef[..half]));
        // d1, foreign: whole bytes under another submission's reference
        let t3 = r#"["tm_three"]"#;
        let r3 = job_reference(t3, b"other bytes", None);
        sql.push_str(&job_row(&r3, t3, &subject, beef.len(), beef.len(), "d1", 1));
        sql.push_str(&chunk_row(&r3, 0, &beef));
        // d1, the conversion refuses: a subject whose source the BEEF lacks
        let lone = {
            let mut tx = bsv_rs::transaction::Transaction::new();
            tx.inputs.push(bsv_rs::transaction::TransactionInput {
                source_txid: Some("ab".repeat(32)),
                unlocking_script: Some(bsv_rs::script::UnlockingScript::from_binary(&[]).unwrap()),
                ..Default::default()
            });
            tx.outputs.push(bsv_rs::transaction::TransactionOutput::new(
                1,
                bsv_rs::script::LockingScript::from_binary(&[0x51]).unwrap(),
            ));
            let mut b = bsv_rs::transaction::Beef::new();
            b.merge_transaction(tx.clone());
            (b.to_binary(), tx.id())
        };
        let t4 = r#"["tm_four"]"#;
        let r4 = job_reference(t4, &lone.0, None);
        sql.push_str(&job_row(
            &r4,
            t4,
            &lone.1,
            lone.0.len(),
            lone.0.len(),
            "d1",
            1,
        ));
        sql.push_str(&chunk_row(&r4, 0, &lone.0));
        // r2, clean, and r2, its object not in the directory
        let t5 = r#"["tm_five"]"#;
        let r5 = job_reference(t5, &beef, None);
        sql.push_str(&job_row(&r5, t5, &subject, beef.len(), beef.len(), "r2", 1));
        let t6 = r#"["tm_six"]"#;
        let r6 = job_reference(t6, &beef, None);
        sql.push_str(&job_row(&r6, t6, &subject, beef.len(), beef.len(), "r2", 1));
        // the handfile batches
        let parsed = beef_limits::parse_beef(&beef, &beef_limits::STORED_BEEF_LIMITS).unwrap();
        let raw = parsed
            .txs
            .iter()
            .find_map(|e| e.tx().cloned())
            .unwrap()
            .to_binary();
        let refund_payload = |raw: &[u8]| {
            let mut p = overlay_discovery::potrefund::POTREFUND_TAG.to_vec();
            p.extend([0x02; 33]);
            p.extend([0x11; 32]);
            p.extend([0x22; 32]);
            p.extend(0u32.to_le_bytes());
            p.extend_from_slice(raw);
            hex::encode(p)
        };
        let batch = |key: &str, payloads: &str| {
            format!(
                "INSERT INTO handfile_batches VALUES({},'i','g','h',{},'30','30',1);\n",
                sql_text(key),
                sql_text(payloads)
            )
        };
        let mut trailing = raw.clone();
        trailing.push(0x00);
        sql.push_str(&batch(
            "handfile:honest",
            &serde_json::json!(["00", "00", "00", refund_payload(&raw)]).to_string(),
        ));
        sql.push_str(&batch(
            "handfile:trailing",
            &serde_json::json!(["00", "00", "00", refund_payload(&trailing)]).to_string(),
        ));
        sql.push_str(&batch("handfile:unread", r#"["00"]"#));

        let dir = std::env::temp_dir().join(format!("p0811-fold-r2-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(format!("ef-deferred_{r5}")), &beef).unwrap();
        let s = read_sql("p0811-fold-r", &sql, Some(&dir));
        let _ = std::fs::remove_dir_all(&dir);
        let named = |prefix: &str| s.lines.iter().any(|l| l.starts_with(prefix));
        for clean in [&r1, &r5] {
            assert!(
                !s.lines
                    .iter()
                    .any(|l| (l.starts_with("REFUSED") || l.starts_with("UNREAD"))
                        && l.contains(&format!("key={clean} "))),
                "{clean} reads clean: {:?}",
                s.lines
            );
        }
        assert!(named(&format!("REFUSED table=ef_deferred_jobs key={r2} offset=- kind=ef_job detail=chunk 1 is gone")), "{:?}", s.lines);
        assert!(named(&format!("REFUSED table=ef_deferred_jobs key={r3} offset=- kind=ef_job detail=the bytes at rest are not the job's")), "{:?}", s.lines);
        assert!(
            named(&format!(
                "REFUSED table=ef_deferred_jobs key={r4} offset=- kind=ef_batch"
            )),
            "{:?}",
            s.lines
        );
        assert!(
            named(&format!("UNREAD table=ef_deferred_jobs key={r6} ")),
            "{:?}",
            s.lines
        );
        assert!(
            !named("REFUSED table=handfile_batches key=handfile:honest"),
            "{:?}",
            s.lines
        );
        assert!(
            named(
                "REFUSED table=handfile_batches key=handfile:trailing#refund offset=- kind=raw_tx"
            ),
            "{:?}",
            s.lines
        );
        assert!(
            named("REFUSED table=handfile_batches key=handfile:unread offset=- kind=payloads"),
            "{:?}",
            s.lines
        );
        assert_eq!((s.refusals, s.unread), (5, 1), "{:?}", s.lines);
        assert!(s.verdict().is_err());
    }

    /// What a body or a raw transaction of the form pins holds.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Form {
        Honest,
        Subject,
        Ancestor,
        Stray,
        WithPath,
    }

    const FORMS: [Form; 5] = [
        Form::Honest,
        Form::Subject,
        Form::Ancestor,
        Form::Stray,
        Form::WithPath,
    ];

    /// A body of the form pins, as a store keeps it.
    struct FormBody {
        beef: Vec<u8>,
        subject: String,
        /// The entry the shape is about (the honest shape's own subject).
        raw: Vec<u8>,
        txid: String,
        /// That entry's path and the end of its line, where the shape has one.
        path: Option<bsv_rs::transaction::MerklePath>,
        proven: String,
    }

    /// One body of `form` over a proven funding, its transactions told apart
    /// by `tag`: the entry of the unlisted form is the subject, the subject's
    /// parent, an entry nothing spends, or a parent proven at height 800,001.
    fn form_body(form: Form, tag: u32) -> FormBody {
        use bsv_rs::script::{LockingScript, Script, UnlockingScript};
        use bsv_rs::transaction::{
            Beef, MerklePath, MerklePathLeaf, Transaction, TransactionInput, TransactionOutput,
        };
        let tx_of = |source: &str, vout: u32, lock: &[u8], step: u32| {
            let mut tx = Transaction::new();
            let mut input = TransactionInput::new(source.to_string(), vout);
            input.unlocking_script = Some(UnlockingScript::from_script(Script::new()));
            tx.inputs.push(input);
            for lock in [lock, &[0x61, 0x61, 0x61, 0x61, 0x51]] {
                tx.outputs.push(TransactionOutput::new(
                    1_000,
                    LockingScript::from_binary(lock).unwrap(),
                ));
            }
            tx.lock_time = tag * 10 + step;
            tx
        };
        let path_of = |tx: &Transaction, height: u32| {
            MerklePath::new(
                height,
                vec![vec![
                    MerklePathLeaf::new(0, "ee".repeat(32)),
                    MerklePathLeaf::new_txid(1, tx.id()),
                ]],
            )
            .unwrap()
        };
        let plain = [0x51];
        let mut listed = unlisted_form::UNLISTED_FORM_PREFIX.to_vec();
        listed.extend([0x20; 8]);
        let funding = tx_of(&"aa".repeat(32), 0, &plain, 0);
        let entry_lock: &[u8] = if form == Form::Honest {
            &plain
        } else {
            &listed
        };
        let entry = tx_of(&funding.id(), 0, entry_lock, 1);
        let child = tx_of(&entry.id(), 0, &plain, 2);
        let beside = tx_of(&funding.id(), 1, &plain, 3);

        let mut beef = Beef::new();
        let at = beef.merge_bump(path_of(&funding, 800_000));
        beef.merge_raw_tx(funding.to_binary(), Some(at));
        let path = (form == Form::WithPath).then(|| path_of(&entry, 800_001));
        let at = path.clone().map(|p| beef.merge_bump(p));
        beef.merge_raw_tx(entry.to_binary(), at);
        let subject = match form {
            Form::Honest | Form::Subject => &entry,
            Form::Ancestor | Form::WithPath => &child,
            Form::Stray => &beside,
        };
        if subject.id() != entry.id() {
            beef.merge_raw_tx(subject.to_binary(), None);
        }
        let proven = path.as_ref().map_or(String::new(), |p| {
            let root = p.compute_root(Some(&entry.id())).unwrap();
            format!(" height=800001 root={root}")
        });
        FormBody {
            beef: beef.to_binary(),
            subject: subject.id(),
            raw: entry.to_binary(),
            txid: entry.id(),
            path,
            proven,
        }
    }

    /// The line the reader owes a body's entry (none for the honest shape).
    fn form_line(form: Form, body: &FormBody, table: &str, key: &str) -> Option<String> {
        let (kind, position) = match form {
            Form::Honest => return None,
            Form::Subject => ("form-unproven", "subject"),
            Form::Ancestor => ("form-unproven", "ancestor"),
            Form::Stray => ("form-unproven", "stray"),
            Form::WithPath => ("form-with-path", "ancestor"),
        };
        Some(format!(
            "FORM kind={kind} table={table} key={key} txid={} position={position}{}",
            body.txid, body.proven
        ))
    }

    fn form_lines(s: &Summary) -> Vec<&String> {
        s.lines.iter().filter(|l| l.starts_with("FORM ")).collect()
    }

    /// Runs the reader over `sql` and holds it to `expected`: exactly those
    /// `FORM` lines, each class counted in the `SUMMARY`, nothing refused or
    /// unread, and a verdict that fails on an unproven entry alone.
    fn hold_forms(name: &str, sql: &str, r2: Option<&Path>, expected: &[String]) {
        let s = read_sql(name, sql, r2);
        assert_eq!((s.refusals, s.unread), (0, 0), "{name}: {:?}", s.lines);
        assert_eq!(
            form_lines(&s),
            expected.iter().collect::<Vec<_>>(),
            "{name}: {:?}",
            s.lines
        );
        let of = |kind: &str| {
            let kind = format!("FORM kind={kind} ");
            expected.iter().filter(|l| l.starts_with(&kind)).count()
        };
        let unproven = of("form-unproven");
        let counted = format!(
            " form_unproven={unproven} form_with_path={} form_unjudged={} ",
            of("form-with-path"),
            of("form-unjudged")
        );
        assert!(s.summary_line().contains(&counted), "{}", s.summary_line());
        match s.verdict() {
            Ok(()) => assert_eq!(unproven, 0, "{name}: an unproven entry fails the run"),
            Err(e) => {
                assert!(unproven > 0, "{name}: {e}");
                assert!(
                    e.contains(&format!(
                        ", {unproven} transactions of the unlisted form with no merkle path: "
                    )),
                    "{e}"
                );
            }
        }
        // The last line tells what a clean run leaves to check by hand.
        let last = s.lines.last().unwrap();
        match (unproven, of("form-with-path"), of("form-unjudged")) {
            (0, 0, 0) => assert_eq!(last, "VERDICT clean"),
            (0, paths, spenders) => assert_eq!(
                last,
                &format!(
                    "VERDICT clean, {paths} paths and {spenders} spender rows to check by hand"
                )
            ),
            _ => assert!(last.starts_with("VERDICT FAILED: "), "{last}"),
        }
    }

    /// The stores that keep a whole body: `transactions`,
    /// `transactions_evicted`, `pot_beefs`, a letter inline and by its R2 key,
    /// a deferred job in chunks and as an R2 object. In each, the five shapes:
    /// the honest one is not named; an entry of the unlisted form is named
    /// `form-unproven` where it is the subject, an ancestor and an entry
    /// nothing spends, and `form-with-path` with its height and root where the
    /// body carries its path. Each store alone, so each fails the run by
    /// itself; the honest and proven shapes alone leave the run clean.
    #[test]
    fn form_r_a_every_store_of_bodies_names_the_entry_and_its_class() {
        use crate::ef_deferred::{
            job_reference, CHUNKS_CREATE, JOBS_ADD_LEGS_FROM, JOBS_CREATE, R2_PREFIX,
        };
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let dir = std::env::temp_dir().join(format!("form-r-a-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let schema = schema_sql()
            + &format!(
                "CREATE TABLE transactions_evicted (txid TEXT PRIMARY KEY, beef BLOB, has_proof INTEGER);\n\
                 {JOBS_CREATE};\n{JOBS_ADD_LEGS_FROM};\n{CHUNKS_CREATE};\n"
            );
        // One row of a body in a store: its SQL, its table and its key.
        let row = |store: &str, form: Form, body: &FormBody| -> (String, &'static str, String) {
            let (beef, subject) = (&body.beef, &body.subject);
            let stored = |table: &'static str| {
                let sql = format!(
                    "INSERT INTO \"{table}\" VALUES({},{},0);\n",
                    sql_text(subject),
                    sql_blob(beef)
                );
                (sql, table, subject.clone())
            };
            let letter = |message: serde_json::Value| {
                let key = format!("{store}-{form:?}");
                let sql = format!(
                    "INSERT INTO \"mutation_dead_letters\" (txid, topics, message, status, first_seen_at) VALUES('{key}','tm_test',{},'parked',1);\n",
                    sql_text(&message.to_string())
                );
                (sql, "mutation_dead_letters", format!("{key}[tm_test]"))
            };
            let mut message = serde_json::json!({"topics": ["tm_test"], "mode": "historical-tx",
                "reason": queue::REPLAY_REASON_PHASE3_FAULT});
            // The atomic name says which of a body's two tips is the subject.
            let mut named = bsv_rs::transaction::ATOMIC_BEEF.to_le_bytes().to_vec();
            named.extend(hex::decode(subject).unwrap().iter().rev());
            named.extend(beef);
            let job = |at_rest: &str| {
                let topics = format!("[\"tm_{at_rest}\"]");
                let reference = job_reference(&topics, beef, None);
                let sql = format!(
                    "INSERT INTO ef_deferred_jobs VALUES({},{},{},'broadcast-gated',0,{len},{len},'{at_rest}',1,1,1,'queued',0,NULL,NULL,1,1,0);\n",
                    sql_text(&reference),
                    sql_text(subject),
                    sql_text(&topics),
                    len = beef.len(),
                );
                (sql, "ef_deferred_jobs", reference)
            };
            match store {
                "transactions" => stored("transactions"),
                "transactions_evicted" => stored("transactions_evicted"),
                "pot_beefs" => stored("pot_beefs"),
                "letter-inline" => {
                    message["beef_b64"] = STANDARD.encode(&named).into();
                    letter(message)
                }
                "letter-r2" => {
                    let sha256 = hex::encode(bsv_rs::primitives::hash::sha256(&named));
                    let r = BeefRef {
                        key: queue::r2_key(&sha256, &["tm_test".to_string()], "historical-tx"),
                        sha256,
                        bytes: named.len() as u64,
                        txid: Some(subject.clone()),
                    };
                    std::fs::write(dir.join(r.key.replace('/', "_")), &named).unwrap();
                    message["r2"] = serde_json::to_value(&r).unwrap();
                    letter(message)
                }
                "job-chunks" => {
                    let (sql, table, reference) = job("d1");
                    let chunk = format!(
                        "INSERT INTO ef_deferred_chunks VALUES({},0,{});\n",
                        sql_text(&reference),
                        sql_blob(beef)
                    );
                    (sql + &chunk, table, reference)
                }
                "job-r2" => {
                    let (sql, table, reference) = job("r2");
                    let object = format!("{R2_PREFIX}{reference}").replace('/', "_");
                    std::fs::write(dir.join(object), beef).unwrap();
                    (sql, table, reference)
                }
                other => panic!("{other}"),
            }
        };
        let mut clean = schema.clone();
        let mut proven = Vec::new();
        for store in [
            "transactions",
            "transactions_evicted",
            "pot_beefs",
            "letter-inline",
            "letter-r2",
            "job-chunks",
            "job-r2",
        ] {
            let (mut all, mut expected) = (schema.clone(), Vec::new());
            for (tag, form) in (1..).zip(FORMS) {
                let body = form_body(form, tag);
                let (sql, table, key) = row(store, form, &body);
                all.push_str(&sql);
                let line = form_line(form, &body, table, &key);
                expected.extend(line.clone());
                if matches!(form, Form::Honest | Form::WithPath) {
                    clean.push_str(&sql);
                    proven.push((table, line));
                }
            }
            // The jobs are read by reference: the lines in the rows' order.
            let s = read_sql(store, &all, Some(&dir));
            let place = |l: &String| s.lines.iter().position(|have| have == l);
            expected.sort_by_key(place);
            assert_eq!(expected.len(), 4);
            hold_forms(store, &all, Some(&dir), &expected);
        }
        let s = read_sql("form-clean", &clean, Some(&dir));
        let mut expected: Vec<String> = proven.into_iter().filter_map(|(_, l)| l).collect();
        assert_eq!(expected.len(), 7);
        expected.sort_by_key(|l| s.lines.iter().position(|have| have == l));
        hold_forms("form-clean", &clean, Some(&dir), &expected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The stores that keep a raw transaction. A deferred graph's node is
    /// classed by the proof kept beside it (one that carries another
    /// transaction is no path for it); `hopsweep_records.sweepRawHex`,
    /// `potrefund_records.refundRawHex`, its evicted twin's (made by the
    /// eviction's own statement) and a handfile batch's refund keep none, so an entry of the form there is unproven. The honest row of each
    /// is not named.
    #[test]
    fn form_r_b_every_raw_transaction_at_rest_is_read_by_the_same_test() {
        let honest = form_body(Form::Honest, 1);
        let bare = form_body(Form::Subject, 2);
        let with_path = form_body(Form::WithPath, 3);
        let named = |table: &str, key: &str, body: &FormBody, position: &str| {
            let kind = if body.path.is_some() {
                "form-with-path"
            } else {
                "form-unproven"
            };
            format!(
                "FORM kind={kind} table={table} key={key} txid={} position={position}{}",
                body.txid, body.proven
            )
        };

        let node = |raw: &[u8], proof: Option<String>| {
            serde_json::json!({
                "node": {"graphID": "aa.0", "rawTx": hex::encode(raw), "outputIndex": 0, "proof": proof},
                "spentBy": null
            })
        };
        let own = with_path.path.as_ref().unwrap().to_hex();
        let graph = |nodes: Vec<serde_json::Value>| {
            let record = serde_json::json!({
                "peer": "https://peer.example", "topic": "tm_test", "outpoint": "aa.0", "score": 1,
                "nodes": nodes, "pending": [], "calls": 3, "passes": 1, "reason": "bytes"
            })
            .to_string();
            // Cut into parts, as a record past one row is.
            schema_sql() + &record_sql(&record, record.len() / 3 + 1, sql_text)
        };
        let table = "gasp_deferred_graphs";
        let key = |i: usize| format!("https://peer.example|tm_test|aa.0#node{i}");
        let proven = node(&with_path.raw, Some(own.clone()));
        hold_forms(
            "form-graph",
            &graph(vec![
                node(&honest.raw, None),
                node(&bare.raw, None),
                proven.clone(),
                node(&bare.raw, Some(own)),
            ]),
            None,
            &[
                named(table, &key(1), &bare, "node"),
                named(table, &key(2), &with_path, "node"),
                named(table, &key(3), &bare, "node"),
            ],
        );
        hold_forms(
            "form-graph-clean",
            &graph(vec![node(&honest.raw, None), proven]),
            None,
            &[named(table, &key(1), &with_path, "node")],
        );

        let sweep = |key: &str, body: &FormBody| {
            format!(
                "INSERT INTO hopsweep_records VALUES({},{},'{key}',0);\n",
                sql_text(&body.txid),
                sql_text(&hex::encode(&body.raw))
            )
        };
        let refund = |table: &str, key: &str, body: &FormBody| {
            // A twin's two own columns lead it (`create_shadow_sql`).
            let moved = if table.ends_with("_evicted") {
                "1,'t',"
            } else {
                ""
            };
            format!(
                "INSERT INTO {table} VALUES({moved}'{key}',0,{});\n",
                sql_text(&hex::encode(&body.raw))
            )
        };
        let batch = |key: &str, body: &FormBody| {
            let mut payload = overlay_discovery::potrefund::POTREFUND_TAG.to_vec();
            payload.extend([0x02; 33 + 32 + 32 + 4]);
            payload.extend(&body.raw);
            let payloads = serde_json::json!(["00", "00", "00", hex::encode(payload)]);
            format!(
                "INSERT INTO handfile_batches VALUES('{key}','i','g','h',{},'30','30',1);\n",
                sql_text(&payloads.to_string())
            )
        };
        let schema = schema_sql()
            + "CREATE TABLE hopsweep_records (sweepTxid TEXT, sweepRawHex TEXT, txid TEXT, outputIndex INTEGER);\n\
               CREATE TABLE potrefund_records (txid TEXT, outputIndex INTEGER, refundRawHex TEXT);\n"
            + &crate::admit_fast::create_shadow_sql(
                "potrefund_records",
                &["txid", "outputIndex", "refundRawHex"].map(|name| {
                    crate::admit_fast::ColumnInfo {
                        name: name.to_string(),
                        ty: String::new(),
                        notnull: 0,
                        dflt_value: None,
                    }
                }),
            )
            + ";\n"
            + crate::d1::HANDFILE_BATCHES_CREATE
            + ";\n";
        let raw_line = |table: &str, key: &str| named(table, key, &bare, "raw");
        for (name, honest_row, bare_row, line) in [
            (
                "form-sweep",
                sweep("clean", &honest),
                sweep("held", &bare),
                raw_line("hopsweep_records", "held:0"),
            ),
            (
                "form-refund",
                refund("potrefund_records", "clean", &honest),
                refund("potrefund_records", "held", &bare),
                raw_line("potrefund_records", "held:0"),
            ),
            (
                "form-refund-evicted",
                refund("potrefund_records_evicted", "clean", &honest),
                refund("potrefund_records_evicted", "held", &bare),
                raw_line("potrefund_records_evicted", "held:0"),
            ),
            (
                "form-batch",
                batch("handfile:clean", &honest),
                batch("handfile:held", &bare),
                raw_line("handfile_batches", "handfile:held#refund"),
            ),
        ] {
            let clean = schema.clone() + &honest_row;
            hold_forms(name, &clean, None, &[]);
            hold_forms(name, &(clean + &bare_row), None, &[line]);
        }
    }

    /// `owed_spender_bytes` keeps no script: a row whose first output is a
    /// P2PKH or a pot's lock is cleared; one whose first output is neither,
    /// whatever its later outputs are, and one that does not read are named
    /// `form-unjudged` and never fail the run.
    #[test]
    fn form_r_c_a_spender_row_that_cannot_say_is_named_unjudged() {
        let mut sql = schema_sql()
            + "CREATE TABLE owed_spender_bytes (txid TEXT PRIMARY KEY, bytesJson TEXT NOT NULL, createdAtMs INTEGER NOT NULL);\n";
        let p2pkh =
            |vout: u32| serde_json::json!({"vout": vout, "pkh": "11", "sats": 1, "pot": false});
        let other = serde_json::json!({"vout": 0, "sats": 0, "pot": false});
        let pot = serde_json::json!({"vout": 0, "sats": 2, "pot": true});
        for (key, json) in [
            (
                "a-p2pkh",
                serde_json::json!({"inputs": [], "outputs": [p2pkh(0)]}).to_string(),
            ),
            (
                "b-pot",
                serde_json::json!({"inputs": [], "outputs": [pot]}).to_string(),
            ),
            (
                "c-other",
                serde_json::json!({"inputs": [], "outputs": [other, p2pkh(1)]}).to_string(),
            ),
            ("d-torn", "{".to_string()),
        ] {
            sql.push_str(&format!(
                "INSERT INTO owed_spender_bytes VALUES('{key}',{},1);\n",
                sql_text(&json)
            ));
        }
        let line = |key: &str| {
            format!("FORM kind=form-unjudged table=owed_spender_bytes key={key} txid={key} detail=the row keeps no script and its first output is no P2PKH and no pot's lock")
        };
        hold_forms(
            "form-spender",
            &sql,
            None,
            &[line("c-other"), line("d-torn")],
        );
    }

    /// A stored body the door refuses is still searched: its entry is named
    /// `position=unread` beside the refusal.
    #[test]
    fn form_r_d_a_body_the_door_refuses_is_still_searched() {
        let body = form_body(Form::Ancestor, 1);
        let mut torn = body.beef.clone();
        torn.push(0x00);
        let sql = schema_sql()
            + &format!(
                "INSERT INTO pot_beefs VALUES({},{},0);\n",
                sql_text(&body.subject),
                sql_blob(&torn)
            );
        let s = read_sql("form-torn", &sql, None);
        assert_eq!((s.refusals, s.form_unproven), (1, 1), "{:?}", s.lines);
        assert_eq!(
            form_lines(&s),
            [&format!(
                "FORM kind=form-unproven table=pot_beefs key={} txid={} position=unread",
                body.subject, body.txid
            )]
        );
    }

    /// The reader's test of the form is the engine's: it calls the engine's
    /// scan and predicate and spells neither the bytes nor a frame of its own.
    #[test]
    fn form_r_e_the_reader_has_no_test_of_the_form_of_its_own() {
        let source = reader_source();
        for call in ["unlisted_form::scan(", "unlisted_form::is_unlisted_form("] {
            assert_eq!(source.matches(call).count(), 1, "{call}");
        }
        for own in [
            "UNLISTED_FORM_PREFIX",
            "006a04",
            "0x6a, 0x04",
            "each_raw_tx(",
        ] {
            assert!(!source.contains(own), "the reader spells its own {own}");
        }
    }

    /// Every table an eviction moves (`admit_fast::MOVED_TABLES`), as the
    /// shipped migrations leave it: one that keeps a transaction (a `beef`, a
    /// raw transaction's hex) has its twin read; the only other bytes are an
    /// output's script.
    #[test]
    fn form_r_f_every_evicted_twin_that_keeps_a_transaction_is_read() {
        let db = Connection::open_in_memory().unwrap();
        for sql in crate::d1::OVERLAY_MIGRATIONS {
            let _ = db.execute_batch(sql);
        }
        let mut read = Vec::new();
        for (table, _) in crate::admit_fast::MOVED_TABLES {
            let columns = rows(
                &db,
                "SELECT name, type FROM pragma_table_info(?1)",
                &[table],
            );
            let columns = columns.unwrap();
            assert!(!columns.is_empty(), "{table} is in the migrations");
            let twin = crate::admit_fast::shadow_table(table);
            for column in &columns {
                let (name, ty) = (text(&column[0]).unwrap(), text(&column[1]).unwrap());
                let lower = name.to_ascii_lowercase();
                if !(ty == "BLOB" || lower.contains("raw") || lower.contains("beef")) {
                    continue;
                }
                if (*table, name.as_str()) == ("outputs", "outputScript") {
                    continue;
                }
                assert!(
                    READ_TABLES
                        .iter()
                        .any(|(t, cs)| *t == twin && cs.contains(&name.as_str())),
                    "{twin}.{name} is not read"
                );
                assert!(reader_source().contains(&format!(" FROM {twin}")), "{twin}");
                read.push(format!("{twin}.{name}"));
            }
        }
        assert_eq!(
            read,
            [
                "transactions_evicted.beef",
                "potrefund_records_evicted.refundRawHex"
            ]
        );
    }

    /// A settled job of which no byte is left is counted apart and leaves the
    /// run clean, in chunks and in R2. One not settled, one settled with a
    /// chunk left, and one whose chunks table the input does not hold stay
    /// refused or unread.
    #[test]
    fn form_r_g_a_settled_job_whose_bytes_are_gone_is_counted_apart() {
        use crate::ef_deferred::{CHUNKS_CREATE, JOBS_ADD_LEGS_FROM, JOBS_CREATE};
        let job = |key: &str, at_rest: &str, state: &str| {
            format!("INSERT INTO ef_deferred_jobs VALUES('{key}','aa','[]','broadcast-gated',0,9,9,'{at_rest}',2,1,1,'{state}',1,200,NULL,1,1,0);\n")
        };
        let jobs = format!("{JOBS_CREATE};\n{JOBS_ADD_LEGS_FROM};\n");
        let settled = job("a", "d1", "done") + &job("b", "d1", "failed") + &job("c", "r2", "done");
        let whole = schema_sql() + &jobs + CHUNKS_CREATE + ";\n" + &settled;
        let s = read_sql("form-settled", &whole, None);
        assert_eq!(s.verdict(), Ok(()), "{:?}", s.lines);
        assert_eq!((s.settled_jobs, s.refusals, s.unread), (3, 0, 0));
        assert!(s.summary_line().contains(" settled_jobs=3 "));
        assert!(s.lines.iter().any(|l| l.starts_with(
            "SETTLED table=ef_deferred_jobs key=b state=failed detail=the job is settled"
        )));

        let open = whole
            + &job("d", "d1", "queued")
            + &job("e", "r2", "running")
            + &job("f", "d1", "failed")
            + "INSERT INTO ef_deferred_chunks VALUES('f',1,X'00');\n";
        let s = read_sql("form-open", &open, None);
        assert_eq!(
            (s.settled_jobs, s.refusals, s.unread),
            (3, 2, 1),
            "{:?}",
            s.lines
        );
        for named in [
            "REFUSED table=ef_deferred_jobs key=d ",
            "REFUSED table=ef_deferred_jobs key=f ",
            "UNREAD table=ef_deferred_jobs key=e ",
        ] {
            assert!(s.lines.iter().any(|l| l.starts_with(named)), "{named}");
        }

        let s = read_sql("form-no-chunks", &(jobs + &job("a", "d1", "done")), None);
        assert_eq!((s.settled_jobs, s.refusals), (0, 1), "{:?}", s.lines);
    }

    /// What the input does not hold is said, a line a table or a column,
    /// counted, and never the run's failure; a table given with no rows is
    /// held. A JSON file that answers nothing is refused.
    #[test]
    fn form_r_h_a_table_or_a_column_the_input_does_not_hold_is_said() {
        let absent_lines = |s: &Summary| -> Vec<String> {
            let of = |l: &&String| l.starts_with("ABSENT ");
            s.lines.iter().filter(of).cloned().collect()
        };
        let dir = std::env::temp_dir().join(format!("form-r-h-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = |table: &str, json: &str| {
            let path = dir.join(format!("{table}.json"));
            std::fs::write(&path, json).unwrap();
            path
        };
        let all: Vec<PathBuf> = READ_TABLES
            .iter()
            .map(|(table, _)| file(table, r#"[{"results":[],"success":true}]"#))
            .collect();
        let s = read_export(&all, None).unwrap();
        assert_eq!(absent_lines(&s), Vec::<String>::new());
        assert!(s.summary_line().contains(" absent=0 "));

        let s = read_export(&all[1..], None).unwrap();
        assert_eq!(absent_lines(&s), ["ABSENT table=transactions"]);

        let narrow = file(
            "transactions",
            r#"[{"results":[{"txid":"aa","beef":null}]}]"#,
        );
        let mut inputs = all[2..].to_vec();
        inputs.push(narrow);
        let s = read_export(&inputs, None).unwrap();
        assert_eq!(
            absent_lines(&s),
            [
                "ABSENT table=transactions column=has_proof",
                "ABSENT table=transactions_evicted"
            ]
        );
        assert!(s.summary_line().contains(" absent=2 "));
        assert_eq!(s.verdict(), Ok(()));
        assert_eq!(s.lines.last().unwrap(), "VERDICT clean");

        let error = file("transactions", r#"{"error":"no such table"}"#);
        assert!(read_export(&[error], None).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
