## HTTP route set

27 routes total, matching `@bsv/overlay-express@2.2.0` exactly:

```
GET  /, /health, /health/live, /health/ready,
     /listTopicManagers, /listLookupServiceProviders,
     /getDocumentationForTopicManager,
     /getDocumentationForLookupServiceProvider
POST /submit, /lookup, /arc-ingest (gated on TAAL_API_KEY),
     /requestSyncResponse, /requestForeignGASPNode,
     /requestForeignGASPNodes (engine 0.2.1)
GET  /admin/config (unauth)
GET  /admin/stats, /admin/ship-records, /admin/slap-records,
     /admin/bans
POST /admin/health-check, /admin/ban, /admin/unban,
     /admin/remove-token, /admin/syncAdvertisements,
     /admin/startGASPSync, /admin/evictOutpoint, /admin/janitor
```

Admin routes except `/admin/config` require `Authorization: Bearer <ADMIN_TOKEN>`.

The observability counters (#627, #625, #640/#632) are durable `ops_counters` rows served by `/health/invariants`: `submit_answer_{status}_total`, `submit_answer_reason_{slug}_total` (37 fixed reason classes, `terminal_judged_not_final` the 34th since #836, `stored_echo_under_eviction` the 35th since B-DOOR-3: #612's POST echo and #636's probe refused under an OPEN eviction, the probe's 30 minute arm included; `walk_over_proof` the 36th since lane INTAKE-BOUND (the proof limb, below); `corroborating_broadcaster_answered_in_free_text` the 37th: a retryable answer whose words rest on a second broadcaster's free text, alone or beside the other host's typed refusal; an answer whose arm names none counts `unclassified`, and `admit` is named only where the admission went durable), and `courier_{door|janitor}_{arcade|bitails|woc|bananablocks|other}_{ok|notfound|fault|shape}_total`. The door reader covers submit source, status and terminal-presence reads; the janitor reader covers completion, spender and history ladders, including admin completion. Body-shape failures are `shape`, transport and HTTP failures are `fault`, and every provider's 404/410 (Arcade, Bitails, WoC, BananaBlocks; the code does not know whether the subject is mined) and pruned Bitails' no-spend-data answer (`spent: ""`) are `notfound` (the ladder still reads the latter as "could not look"). `submit_not_accepted_on_receipt_total` counts, once a request and whatever reason class its answer has, a gated submit that ended in a 4xx or 5xx, or was deferred with a 202, after a second broadcaster answered for its subject in that free text, and a deferred EF job's run that did not settle accepted after one. It can count more than once for one submission (once at the deferral, and once a run that ends short of accepted), also when the job later settles accepted: counting high is the safe direction. `submit_unlisted_form_refused_total` and `submit_unlisted_form_not_now_total` count the unlisted form's final 400s and retryable 503s, beside their reason rows (`100-unlisted-form-taken-only-proven.md`). Since bsv-low #868 BananaBlocks' native `/tx/{txid}` presence rung (`bananablocks_presence`) counts under its provider's rows, and the presence fold reads Bitails' 404 as "could not look" while its row stays `notfound`. The LEGACY rows `courier_{arcade,bitails,woc}_fault_total`, the `[proof]` log line and the admin probe's `parseResult` keep a proof rung's 404/410 a fault (`http-error`), exactly as before (the design's baseline rows); only the new family reads it `notfound`. The S2 queued 200 is its own reason, `admit_queued`. Each HTTP answer flushes its status, reason and existing operation deltas in one post-answer D1 batch (`/admin/complete-proofs` flushes its courier deltas in `ctx.wait_until` too); the deferred EF job's run (`submit_resumed`) contributes operation and courier deltas, that count and the unlisted form's two only, with no answer counted, and the mutation queue's own replay (`queue.rs`) contributes neither family. Every registering post carries one transaction under its own txid; the full ancestry feed to `/txs` disables callbacks, bounded ancestor registrations precede the subject, and known-txid registrations remain suppressed. `arc_ingest_unauthorized_{bad_token,no_token}_total` stays distinct, and refusal logs name the push with bearer shape and length only. Alerts remain OFF.

