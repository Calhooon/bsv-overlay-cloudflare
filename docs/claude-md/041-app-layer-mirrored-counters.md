## The app layer's mirrored counters (bsv-low #625, #626, #628)

The app layer's fault-shaped `/health` fields are isolate samples; their durable twins are rows of this worker's
`ops_counters`, written by the app layer through its existing courier-census flush (`courier::note_presence`,
`take_pending_if_due`, `flush`: the shared `OVERLAY_DB`, one D1 batch, in `wait_until`), and seeded at 0 by
`read_counters` (`applayer_counters::seeded_names`, pinned equal to the app layer's names by its
`obs_counters_tests`). The families: #625 `courier_applayer_<provider>_<outcome>_total` (the sibling overlay
readers' `courier_<reader>_<provider>_<outcome>_total` convention; outcomes `ok`, `notfound`, `fault`, `shape`,
and this reader's `ratelimited`; a 2xx whose body does not read as its route's format is `shape`, a 404 or 410
`notfound`, so a Bitails 404 on an unmined subject is never a fault and a WoC mempool body with no
`confirmations` is `ok`; the older `applayer_courier_<provider>_<outcome>_total` family is unchanged); #626
`applayer_txany_memo_hit_{absent,unconfirmable,refused,retired,anchor,isolate_unconfirmable}_total` and
`applayer_txany_memo_write_{anchor,isolate_unconfirmable}_total` (the app layer only READS the durable verdict
memo; this worker writes it and counts `txany_memo_write_{refused,retired}_total`, one statement per write: the
retire pass's at most 16 a tick and one per eviction; no writer of an `absent` or `unconfirmable` memo exists on
this tip); #628 `applayer_owed_*` (recompute faults, shed, deferred abandoned and faulted, arm failed, lock
takeovers, sweep-proof contradictions, read faults by kind and summed, and `applayer_owed_recomputes_total`, the
fleet's count of landed recomputes, the durable twin of the isolate's `/health.owed.recomputesThisIsolate`; both are
#628's and neither is per identity). #566's `recomputeSeq` is the one on the `/owed` ANSWER, beside `computedAtMs`:
the identity's own sequence, in its `owed_state` row (migration 260, the app layer's byte-identical ALTER catch-up),
bumped by the snapshot's own upsert once per LANDED write (a superseded walk's refused upsert leaves it), read back
by the batch's closing statement and the existing state read (no new statement), monotone across isolates, absent
from a body whose snapshot carries none (pin `obs_566_*`). Then `applayer_record_refused_<class>_total` beside the
total, `applayer_auth_refused_<reason>_total` beside the total (the session lane's `ERR_SESSION_REFUSED` by its
reason as `lane_<reason>`, the reference door's 401 by its code, read off the middleware's own response bytes;
the total and the isolate's `/health.auth.authRefused` count the same 19 arms, the app's `mismatch`,
`strict_unauthenticated` and `misconfigured` included, which keep their own isolate fields too: since the lens's L2
`authRefused` is no longer the middleware's arms alone)
and `applayer_identity_<route>_{upstream_fault,hash_mismatch,no_resolver,kill_list_fault}_total`. THE FLUSH
BOUND: a take is made when an answer leaves (the router's, the front door's own reply, an exempt identity route,
the BoardView actor's fetch and alarm, the scheduled drain) and flushes the isolate's first 4 takes at once, then
only once 64 increments are pending or 60 s have passed since its last flush; one flush is ONE D1 batch, one
subrequest. Worst case per isolate per minute: the 4 head flushes once per isolate's life, then
`ceil(R / 64) + 1` subrequests for R increments a minute, and never more than one per answered request (one take
per answer). Stated: an isolate that answers nothing more loses its unflushed tail (an under-count, never a wrong
answer), and a deferred owed walk's counts are flushed by its actor's isolate, not the fetch isolate. Alerts are
OFF (counters only, the owner's word). Pins: `cargo test --manifest-path workers/Cargo.toml -p low-app-layer
--lib obs_` (`obs_625_*`, `obs_626_*`, `obs_628_*`, the identity pin in `identity::tests`) and `-p
bsv-overlay-cloudflare --lib applayer_counters`.

The scheduled drain's courier flush (bsv-low #658) retains its taken batch
until every D1 result acknowledges success. A deadline during the flush or
an unacknowledged write merges the batch with any newer increments and makes
it eligible for the next take, even past the first four flushes. The take
and write remain inside the drain's one deadline. A remote commit whose
acknowledgement is lost can be counted twice on retry; an isolate recycle
still loses its in-memory tail. This affects telemetry only. Pins: `e658`
and the existing `e649f4_n9` pre-poll expiry pin in the app layer.

