# bsv-overlay-cloudflare

For apps that keep their state on BSV: an overlay engine whose ledger is always the truth, where every transaction is admitted whole or not at all and coins enter on proof and leave only on evidence, so an app's reads are fast and never silently wrong.

Rust port of [`@bsv/overlay-express`][ts] deployed on Cloudflare Workers, compiled to WebAssembly, with 1:1 protocol parity with mainline 2.2.0 proven by a differential harness. This repository is PUBLIC.

[ts]: https://github.com/bsv-blockchain/overlay-express

**This file holds only what is true for every task.** Everything else (a feature's rules, a fix's history, a port, a review's folds, every dated section this file used to hold) lives under `docs/claude-md/`, one file a section, listed in `docs/claude-md/INDEX.md`. Read the index for the part of the code you are about to change. Do not add a section here: write the file under `docs/` and add its line to the index.

## Where things live

- `crates/overlay-engine/`: the core library, platform-agnostic: `Engine`, the `Storage` trait and `MemoryStorage`, topic manager and lookup service traits, GASP sync, the script door, BEEF limits.
- `crates/overlay-discovery/`: the SHIP, SLAP, UHRP, agent and delegation plugins, the advertiser, and the pot and hop-party code the arcade's Workers share.
- `crates/overlay-integration-tests/`: the engine's integration, property and cross-SDK tests (most GASP pins live here).
- `crates/overlay-cloudflare/`: the overlay Worker: routes, the D1 storage and migrations, the queue and dead letters, the janitor, the broadcaster door.
- `crates/low-app-layer/`, `crates/low-proof-replay/`: the arcade's app-layer Worker and its proof replay.
- `parity-harness/`: the CLI that diffs this Worker against the reference; `tools/`: the route and budget tiers; `scripts/`: the checks `make ci` runs.
- `RELEASING.md`: the two lines and how a release is cut. `storage-ownership.json` and `docs/STORAGE-OWNERSHIP.md`: who owns each table.

## Invariants

- **Two workspaces.** The root workspace (`Cargo.toml`: engine, discovery, integration tests, parity harness) is what a consumer pins: it must build from a fresh clone of this repository alone, so no member may carry a path dependency that leaves it. `workers/Cargo.toml` is a second workspace with its own lock (the two Workers and the proof replay). A cargo command for a Worker needs `--manifest-path workers/Cargo.toml`. `scripts/check-workspaces.sh` holds the two workspaces' shared dependency lines equal.
- **One `worker` and one bsv-rs in the Workers' lock.** The deploy tool resolves `worker` from the workspace lock and takes the lowest version it finds, so a split is invisible to every native build. `make ci-deploy` (part of `make ci`) enforces it with a real dry-run deploy of all three configs. A green build without it is not evidence a Worker can be deployed.
- **Two lines.** Every change is born on `beta` by pull request and merged by rebase. `main` takes only a named class of fix, by `git cherry-pick -x` of a `beta` commit. `make lines` tests the rule. See `RELEASING.md`.
- **One database for two Workers.** The overlay and the app layer share one D1 per environment. A statement the manifest does not grant, or a table it does not list, fails `make ci`. Never-wipe tables take no DROP, TRUNCATE or unscoped DELETE from anyone.
- **Migrations are append-only.** A shipped statement, and above all a shipped trigger's text, is never edited: append a `DROP ... IF EXISTS` and a `CREATE`. Deploy the overlay first, then the app layer; the app layer gates on the overlay's certified migration count.
- **A valid BEEF is never refused for its size or its counts.** The door's budgets are estimates read from the bytes; past one, the answer is "not now" (at the gated route "not yet": nothing is broadcast, admitted or queued), never a refusal. At the gated door only the era's decline and a structural fault still go on to the network unjudged. The one stated exception is the proof limb. Do not add a size or count check at any door.
- **A bsv-rs bump re-runs the house's mirrored readers.** The engine reads BEEF frames, counts script chunks and estimates link memory beside the library; pins hold each to the library's own behaviour. The list to re-run is in `docs/claude-md/005-bsv-rs-0-8-11.md`.
- **Secrets never reach the remote.** `make hooks` installs the pre-push door; `make secrets` runs the scan. A refusal is fixed by rewriting the commit, never by `--no-verify`.
- **The dependency policy.** `make deny` (part of `make ci`): the root workspace strict; the Workers' workspace by a ratchet that allows no new error. `deny.toml` is the stack template's bytes and is never edited here.
- **Public text says what the code does.** Never how a deployed service can be reached, what a request costs a deployed service, an unreleased version of a sibling crate, a private path or a deployment's name.

## Build and test

```bash
# The root workspace, then the Workers
cargo test --workspace --features bsv-overlay-engine/memory-storage
cargo test --manifest-path workers/Cargo.toml --workspace

make ci            # everything a pull request must pass: both workspaces, the checks, ci-deploy
make ci-deploy     # the lock and pin preflight and a dry-run deploy of the three configs
make ci-route      # the route tier (local Workers)
make ci-d1-budget  # the D1 budget tier (rows read and written per route, against ceilings)

# Live tests against a deployed overlay
OVERLAY_URL=https://<your-overlay>.workers.dev \
    cargo test --workspace --features bsv-overlay-engine/memory-storage -- --ignored
```

The parity harness: `make reference-up` (the reference in docker), `make wrangler-dev` (this Worker), then `make harness` (writes `PARITY_REPORT.md`); `make parity-clean` resets both.

## Deploy

Three deployable configs, all built from `workers/Cargo.lock`: `crates/overlay-cloudflare/wrangler.toml`, `crates/overlay-cloudflare/wrangler.low.toml` and `crates/low-app-layer/wrangler.toml`. Their worker-build pins must match each other and the lock.

```bash
cd crates/overlay-cloudflare
CLOUDFLARE_API_TOKEN="<token>" CLOUDFLARE_ACCOUNT_ID="<id>" wrangler deploy
```

First-time setup (the database, the secrets, the queues and the bucket) and each config's variables are in `docs/claude-md/051-deployment.md`. Admin routes other than `/admin/config` need `Authorization: Bearer <ADMIN_TOKEN>`.
