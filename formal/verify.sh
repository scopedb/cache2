#!/usr/bin/env bash
# Copyright 2026 ScopeDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
rust_traces_dir=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --rust-traces-dir)
      if [[ $# -lt 2 ]]; then
        echo "missing directory argument for --rust-traces-dir" >&2
        exit 2
      fi
      rust_traces_dir="$2"
      shift 2
      ;;
    *)
      echo "usage: $0 [--rust-traces-dir <dir>]" >&2
      exit 2
      ;;
  esac
done

if command -v lake >/dev/null 2>&1; then
  lake_bin="lake"
elif [[ -x "${HOME}/.elan/bin/lake" ]]; then
  export PATH="${HOME}/.elan/bin:${PATH}"
  lake_bin="${HOME}/.elan/bin/lake"
else
  echo "lake not found in PATH or ~/.elan/bin/lake" >&2
  exit 1
fi

cd "$script_dir"

echo "==> [1/5] Auditing Lean sources for zero sorry/admit/axiom declarations"
python3 - <<'PY'
import pathlib
import re
import sys

root = pathlib.Path(".")
lean_files = sorted(p for p in root.rglob("*.lean") if ".lake" not in p.parts)
if not lean_files:
    print("no .lean files found", file=sys.stderr)
    sys.exit(1)

forbidden = re.compile(r"\b(sorry|admit|axiom)\b")

def strip_comments_and_strings(src: str) -> str:
    out = []
    i = 0
    n = len(src)
    block_depth = 0
    in_str = False
    while i < n:
        if block_depth > 0:
            if src.startswith("/-", i):
                block_depth += 1
                i += 2
            elif src.startswith("-/", i):
                block_depth -= 1
                i += 2
            else:
                i += 1
        elif in_str:
            if src[i] == "\\" and i + 1 < n:
                i += 2
            elif src[i] == '"':
                in_str = False
                i += 1
            else:
                i += 1
        else:
            if src.startswith("/-", i):
                block_depth = 1
                i += 2
            elif src.startswith("--", i):
                nl = src.find("\n", i)
                i = n if nl == -1 else nl + 1
                out.append("\n")
            elif src[i] == '"':
                in_str = True
                i += 1
            else:
                out.append(src[i])
                i += 1
    return "".join(out)

violations = []
for path in lean_files:
    cleaned = strip_comments_and_strings(path.read_text(encoding="utf-8"))
    for line_no, line in enumerate(cleaned.splitlines(), start=1):
        match = forbidden.search(line)
        if match:
            violations.append(f"{path}:{line_no}: forbidden token '{match.group(1)}'")

if violations:
    for v in violations:
        print(v, file=sys.stderr)
    sys.exit(1)

print(f"verified {len(lean_files)} Lean files: 0 sorry, 0 admit, 0 custom axiom")
PY

echo "==> [2/5] Building Cache2Protocol proofs and cache2-trace-verifier"
"$lake_bin" build

echo "==> [3/5] Auditing theorem axiom footprints (#print axioms)"
axiom_output=$("$lake_bin" env lean Cache2Protocol/AxiomCheck.lean)
printf '%s\n' "$axiom_output"
AXIOM_OUTPUT="$axiom_output" python3 - <<'PY'
import os
import re
import sys

raw = os.environ["AXIOM_OUTPUT"]
expected_theorems = {
    "Cache2Protocol.Packing.two_ended_sst_disjoint_and_aligned",
    "Cache2Protocol.Consistency.no_read_hole_across_seal_and_publish",
    "Cache2Protocol.Consistency.monotonic_write_and_no_delete_resurrection",
    "Cache2Protocol.Consistency.unguarded_reinsert_resurrection_witness",
    "Cache2Protocol.Consistency.aba_free_read_and_zero_cold_io_reclaim",
    "Cache2Protocol.PoolAndRecovery.region_conservation_and_reclaim_liveness",
    "Cache2Protocol.PoolAndRecovery.crash_safe_recovery_and_foreign_guard",
}
allowed_axioms = {"propext", "Classical.choice", "Quot.sound"}

pattern = re.compile(r"'([^']+)' depends on axioms: \[([^\]]*)\]", re.MULTILINE | re.DOTALL)
seen = set()
for match in pattern.finditer(raw):
    theorem_name = match.group(1).strip()
    axioms = {a.strip() for a in match.group(2).split(",") if a.strip()}
    seen.add(theorem_name)
    disallowed = axioms - allowed_axioms
    if disallowed:
        print(f"disallowed axioms on {theorem_name}: {sorted(disallowed)}", file=sys.stderr)
        sys.exit(1)

if "' does not depend on any axioms" in raw:
    for match in re.finditer(r"'([^']+)' does not depend on any axioms", raw):
        seen.add(match.group(1).strip())

missing = expected_theorems - seen
if missing:
    print(f"missing axiom audit output for theorems: {sorted(missing)}", file=sys.stderr)
    sys.exit(1)

print(f"verified {len(expected_theorems)} theorems depend strictly on standard Lean axioms")
PY

verifier_bin="$script_dir/.lake/build/bin/cache2-trace-verifier"
if [[ ! -x "$verifier_bin" ]]; then
  echo "missing compiled verifier binary: $verifier_bin" >&2
  exit 1
fi

echo "==> [4/5] Verifying built-in valid traces and negative controls"
shopt -s nullglob
valid_traces=("$script_dir"/traces/valid/*.jsonl)
invalid_traces=("$script_dir"/traces/invalid/*.jsonl)
if [[ ${#valid_traces[@]} -eq 0 || ${#invalid_traces[@]} -eq 0 ]]; then
  echo "expected non-empty traces/valid and traces/invalid directories" >&2
  exit 1
fi

"$verifier_bin" "${valid_traces[@]}"

for bad_trace in "${invalid_traces[@]}"; do
  if "$verifier_bin" "$bad_trace" >/dev/null 2>&1; then
    echo "negative control unexpectedly passed: $bad_trace" >&2
    exit 1
  fi
  echo "[REJECTED AS EXPECTED] $(basename "$bad_trace")"
done

if [[ -n "$rust_traces_dir" ]]; then
  echo "==> [5/5] Verifying exported Rust execution traces in $rust_traces_dir"
  rust_traces=("$rust_traces_dir"/*.jsonl)
  if [[ ${#rust_traces[@]} -lt 25 ]]; then
    echo "expected at least 25 exported Rust traces in $rust_traces_dir, found ${#rust_traces[@]}" >&2
    exit 1
  fi
  "$verifier_bin" "${rust_traces[@]}"
  echo "verified ${#rust_traces[@]} exported Rust execution traces"
else
  echo "==> [5/5] Skipping Rust execution trace directory (pass --rust-traces-dir <dir> to verify)"
fi
