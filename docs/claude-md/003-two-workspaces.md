## Two workspaces (bsv-low #553, 2026-10-06)

The ROOT workspace (`Cargo.toml`: `overlay-engine`, `overlay-discovery`,
`parity-harness`) is what a consumer pins by git rev. It must build from a
fresh clone of this repository ALONE, so no member may carry a path
dependency that leaves the repository. Cargo reads a path dependency's
manifest even when it is `optional`, so a feature gate does NOT satisfy this
(measured: `failed to load manifest for dependency low-core`).

`workers/Cargo.toml` is a second, virtual workspace with its own
`workers/Cargo.lock`: `crates/overlay-cloudflare`, `crates/low-app-layer`,
`crates/low-proof-replay` and `crates/worker-build-info` (each names it with
`package.workspace`). These link LOW's `low-core` / `low-wire`. Since
2026-10-09 both come from crates.io as `bsv-low-core` and `bsv-low-wire`,
pinned by exact version (`=0.1.0`) in `crates/low-proof-replay` (the libraries
keep their names, so `use low_core::` reads the same; `workers/Cargo.lock`
resolves both from the registry), so a fresh clone of this repository alone
builds this workspace too, with no checkout beside it. From 2026-10-06 to
then they were PATH dependencies on a `bsv-low` checkout that had to sit
beside this repository, which is why these crates are a workspace of their
own and not members of the root one. `low-proof-replay` is the
`LOW/proof/v1` replay (it was `overlay_discovery::proof::replay`);
`ProofLookupService` takes it as a hook (`with_prover`, a
`proof::BundleProver`), and with no prover it records `bundleValid = NULL`.
Both workers pass `low_proof_replay::prove_bundle`.

Cargo commands for a worker need `--manifest-path workers/Cargo.toml` (or
run inside the crate directory). `make ci` runs both workspaces.
`make ci-deploy` runs `scripts/check-workspaces.sh` first: it refuses any
`path` in a root-workspace manifest that resolves outside the repository, and
any entry of `[workspace.package]` / `[workspace.dependencies]` that differs
between `Cargo.toml` and its hand-kept mirror in `workers/Cargo.toml`.

