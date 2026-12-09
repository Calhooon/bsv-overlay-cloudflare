#!/usr/bin/env bash
# The dependency policy check: `cargo deny check` (cargo-deny 0.20.2) over this repository's two
# workspaces, under deny.toml (the stack template's bytes, never edited here). Three things, named
# apart:
#
#   root             THE POLICY CHECK over the root workspace (Cargo.toml). Strict: any error fails.
#   workers          THE POLICY CHECK over the Workers' workspace (workers/Cargo.toml). Strict: any
#                    error fails, no exception. It FAILS today, by design, with the rows of the DEBT
#                    LIST below; it says so in one line and names each row's reason and exit.
#   workers-ratchet  NOT the policy check. "No new policy error in the Workers' workspace": the same
#                    command, its errors compared with the DEBT LIST. It fails on any error not in the
#                    list, and on any entry of the list that no longer occurs. Its green never means
#                    the Workers' workspace passes the policy.
#
#   (no argument)    root, then workers-ratchet (what the required `lint` job runs).
#   --self-test      the script's own reading of cargo-deny's output, over the recorded outputs in
#                    scripts/tests/deny/, with no network and no cargo-deny.
#
# Exit 0 pass, 1 fail, 2 could not run (cargo-deny missing or another version, its output not read).
# Nothing is ever added to deny.toml by this script.
set -euo pipefail

CARGO_DENY_VERSION="0.20.2"

# THE DEBT LIST: the errors the Workers' workspace holds today, one entry each, as
# "id|reason|exit". An id is an advisory id, or ban:<crate>@<version>. An entry leaves this list the
# day its error no longer occurs (the ratchet then fails until it is removed). Nothing is added here
# to make a new error pass: a new error is fixed, not listed.
DEBT=(
  "RUSTSEC-2026-0387|crypto-bigint 0.5.5 reaches the lock through elliptic-curve 0.13.8 and k256 0.13.4, which bsv-low-core 0.1.0 and bsv-low-wire 0.1.0 bring in (pinned exactly, =0.1.0, by crates/low-proof-replay)|ends when bsv-low-core and bsv-low-wire are published without k256 0.13 and crates/low-proof-replay re-pins them: the move of their publisher (bsv-low), then this repository's re-pin"
  "ban:k256@0.13.4|k256 0.13.4 is a direct dependency of bsv-low-core 0.1.0 and bsv-low-wire 0.1.0 (pinned exactly by crates/low-proof-replay); deny.toml names bsv-rs alone as its wrapper|ends when bsv-low-core and bsv-low-wire are published on bsv-rs's keys and signatures and crates/low-proof-replay re-pins them: the move of their publisher (bsv-low), then this repository's re-pin"
  "ban:sha2@0.10.9|sha2 0.10.9 is a direct dependency of bsv-low-core 0.1.0 and bsv-low-wire 0.1.0 (pinned exactly by crates/low-proof-replay), which deny.toml does not name as wrappers|ends when bsv-low-core and bsv-low-wire are published on bsv-rs's hashing and crates/low-proof-replay re-pins them: the move of their publisher (bsv-low), then this repository's re-pin"
)

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FIXTURES="$ROOT/scripts/tests/deny"

# rows_of FILE: one line per error diagnostic, "id<TAB>message", read from cargo-deny's JSON lines.
# Exit 2 when the output has no summary or the summary's error count is not the rows' count.
rows_of() {
  python3 -I - "$1" <<'PY'
import json, sys
rows, summary = [], None
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    try:
        d = json.loads(line)
    except ValueError:
        continue
    if d.get("type") == "summary":
        summary = d.get("fields", {})
        continue
    f = d.get("fields", {})
    if d.get("type") != "diagnostic" or f.get("severity") != "error":
        continue
    krate = ((f.get("graphs") or [{}])[0].get("Krate") or {})
    nv = f"{krate.get('name', '?')}@{krate.get('version', '?')}"
    if f.get("advisory", {}).get("id"):
        rid = f["advisory"]["id"]
    elif f.get("code") == "banned":
        rid = f"ban:{nv}"
    else:
        rid = f"{f.get('code', 'error')}:{nv}"
    msg = " ".join(str(f.get("message", "")).split())
    rows.append(f"{rid}\t{msg} ({nv})" if not rid.endswith(nv) else f"{rid}\t{msg}")
if summary is None:
    sys.stderr.write("check-deny: cargo-deny's output holds no summary; not read\n")
    sys.exit(2)
total = sum(int(v.get("errors", 0)) for v in summary.values() if isinstance(v, dict))
if total != len(rows):
    sys.stderr.write(f"check-deny: the summary counts {total} errors and the output names {len(rows)}; not read\n")
    sys.exit(2)
for r in rows:
    print(r)
PY
}

debt_field() { # debt_field ID N: the Nth field (2 reason, 3 exit) of the debt entry ID, or nothing
  local e
  for e in "${DEBT[@]}"; do
    if [ "${e%%|*}" = "$1" ]; then
      echo "$e" | cut -d'|' -f"$2"
      return 0
    fi
  done
  return 0
}

# strict_verdict FILE WHERE LABEL: the policy check's reading of one output.
strict_verdict() {
  local file="$1" where="$2" label="$3" rows n id msg reason exit_
  rows="$(rows_of "$file")" || return 2
  n=0
  [ -z "$rows" ] || n="$(printf '%s\n' "$rows" | wc -l | tr -d ' ')"
  if [ "$n" -eq 0 ]; then
    echo "check-deny: $label PASSES the dependency policy: 0 errors"
    return 0
  fi
  echo "check-deny: $label FAILS the dependency policy: $n rows"
  while IFS=$'\t' read -r id msg; do
    echo "  $id: $msg"
    if [ "$where" = workers ]; then
      reason="$(debt_field "$id" 2)"
      exit_="$(debt_field "$id" 3)"
      if [ -n "$reason" ]; then
        echo "    reason: $reason"
        echo "    exit: $exit_"
      else
        echo "    NOT in the debt list: a new error"
      fi
    fi
  done <<<"$rows"
  return 1
}

# ratchet_verdict FILE: no new policy error in the Workers' workspace (NOT the policy check).
ratchet_verdict() {
  local file="$1" rows ids e id msg status=0 n=0
  rows="$(rows_of "$file")" || return 2
  ids="$(printf '%s\n' "$rows" | cut -f1 | sort -u)"
  while IFS=$'\t' read -r id msg; do
    [ -n "$id" ] || continue
    n=$((n + 1))
    if [ -z "$(debt_field "$id" 2)" ]; then
      echo "check-deny: workers-ratchet FAILS: a new policy error not in the debt list: $id: $msg"
      status=1
    fi
  done <<<"$rows"
  for e in "${DEBT[@]}"; do
    id="${e%%|*}"
    if ! printf '%s\n' "$ids" | grep -qxF -- "$id"; then
      echo "check-deny: workers-ratchet FAILS: the debt entry $id no longer occurs; remove it from the list in scripts/check-deny.sh"
      status=1
    fi
  done
  [ "$status" -eq 0 ] || return 1
  echo "check-deny: workers-ratchet: no new policy error; this is NOT the policy check: the Workers' workspace FAILS the dependency policy with these $n rows"
  while IFS=$'\t' read -r id msg; do
    [ -n "$id" ] || continue
    echo "  $id: $msg"
  done <<<"$rows"
  return 0
}

need_cargo_deny() {
  local have
  if ! command -v cargo-deny >/dev/null 2>&1; then
    echo "check-deny: cargo-deny is not installed; install the pinned version: cargo install cargo-deny --version $CARGO_DENY_VERSION --locked" >&2
    exit 2
  fi
  have="$(cargo deny --version 2>/dev/null | awk '{print $2}')"
  if [ "$have" != "$CARGO_DENY_VERSION" ]; then
    echo "check-deny: cargo-deny $have is installed; the check is pinned to $CARGO_DENY_VERSION: cargo install cargo-deny --version $CARGO_DENY_VERSION --locked" >&2
    exit 2
  fi
}

# run_deny MANIFEST OUT: cargo deny check over one workspace, its JSON lines into OUT.
run_deny() {
  local rc=0
  cargo deny --manifest-path "$ROOT/$1" --format json check 2>"$2" >/dev/null || rc=$?
  # cargo-deny's exit is a bit set of the failed checks (1 advisories, 2 bans, 4 licenses,
  # 8 sources); anything above that is the tool's own failure.
  if [ "$rc" -gt 15 ]; then
    echo "check-deny: cargo deny over $1 exited $rc; it did not run" >&2
    tail -n 5 "$2" >&2 || true
    exit 2
  fi
}

SCRATCH=""
cleanup() { [ -z "$SCRATCH" ] || rm -rf "$SCRATCH"; }
trap cleanup EXIT
scratch() { [ -n "$SCRATCH" ] || SCRATCH="$(mktemp -d "${TMPDIR:-/tmp}/check-deny.XXXXXX")"; }

mode_root() {
  need_cargo_deny; scratch
  run_deny Cargo.toml "$SCRATCH/root.jsonl"
  strict_verdict "$SCRATCH/root.jsonl" root "the root workspace"
}

mode_workers() {
  need_cargo_deny; scratch
  run_deny workers/Cargo.toml "$SCRATCH/workers.jsonl"
  strict_verdict "$SCRATCH/workers.jsonl" workers "the Workers' workspace"
}

mode_ratchet() {
  need_cargo_deny; scratch
  run_deny workers/Cargo.toml "$SCRATCH/workers.jsonl"
  ratchet_verdict "$SCRATCH/workers.jsonl"
}

# expect WANT_EXIT WANT_LINE NAME CMD...: one self-test case.
SELF_FAILS=0
expect() {
  local want="$1" line="$2" name="$3" out rc=0
  shift 3
  out="$("$@" 2>&1)" || rc=$?
  if [ "$rc" -ne "$want" ]; then
    echo "FAIL $name: exit $rc, wanted $want"; printf '%s\n' "$out" | sed 's/^/    /'
    SELF_FAILS=$((SELF_FAILS + 1)); return 0
  fi
  if ! printf '%s\n' "$out" | grep -qF -- "$line"; then
    echo "FAIL $name: no line containing: $line"; printf '%s\n' "$out" | sed 's/^/    /'
    SELF_FAILS=$((SELF_FAILS + 1)); return 0
  fi
  echo "ok   $name"
  printf '%s\n' "$out" | grep -F -- "$line" | head -n 1 | sed 's/^/       /'
}

mode_self_test() {
  local f="$FIXTURES"
  expect 0 "no new policy error; this is NOT the policy check: the Workers' workspace FAILS the dependency policy with these 3 rows" \
    "ratchet over only the debt rows passes" ratchet_verdict "$f/workers-debt-only.jsonl"
  expect 1 "a new policy error not in the debt list: RUSTSEC-2099-0001" \
    "ratchet over an extra advisory fails" ratchet_verdict "$f/workers-extra-advisory.jsonl"
  expect 1 "the debt entry ban:k256@0.13.4 no longer occurs; remove it from the list" \
    "ratchet over a debt row gone fails" ratchet_verdict "$f/workers-debt-row-gone.jsonl"
  expect 1 "the Workers' workspace FAILS the dependency policy: 3 rows" \
    "strict over only the debt rows FAILS" strict_verdict "$f/workers-debt-only.jsonl" workers "the Workers' workspace"
  expect 1 "NOT in the debt list: a new error" \
    "strict names a row outside the debt list" strict_verdict "$f/workers-extra-advisory.jsonl" workers "the Workers' workspace"
  expect 0 "the root workspace PASSES the dependency policy: 0 errors" \
    "strict over a clean root passes" strict_verdict "$f/root-clean.jsonl" root "the root workspace"
  expect 2 "holds no summary; not read" \
    "an output with no summary is not read (ratchet)" ratchet_verdict "$f/workers-no-summary.jsonl"
  expect 2 "holds no summary; not read" \
    "an output with no summary is not read (strict)" strict_verdict "$f/workers-no-summary.jsonl" workers "the Workers' workspace"
  if [ "$SELF_FAILS" -ne 0 ]; then
    echo "check-deny --self-test: $SELF_FAILS case(s) failed"
    return 1
  fi
  echo "check-deny --self-test: all cases passed"
}

case "${1:-}" in
  root) mode_root ;;
  workers) mode_workers ;;
  workers-ratchet) mode_ratchet ;;
  --self-test) mode_self_test ;;
  "")
    status=0
    mode_root || status=$?
    rc=0; mode_ratchet || rc=$?
    [ "$rc" -le "$status" ] || status=$rc
    exit "$status"
    ;;
  *) echo "usage: $0 [root|workers|workers-ratchet|--self-test]" >&2; exit 2 ;;
esac
