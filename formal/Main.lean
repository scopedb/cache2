-- Copyright 2026 ScopeDB, Inc.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

import Cache2Protocol.TraceVerifier

open Cache2Protocol.TraceVerifier

private def verifyOneFile (path : String) : IO Bool := do
  let content ←
    try
      IO.FS.readFile ⟨path⟩
    catch err =>
      IO.eprintln s!"[FAIL] {path}: cannot read file ({err})"
      return false
  match verifyJsonlTrace content with
  | .ok ctx =>
      IO.println s!"[PASS] {path} (trace={ctx.traceName}, steps={ctx.mon.stepCount}, keys={ctx.mon.seenKeys.length})"
      return true
  | .error msg =>
      IO.eprintln s!"[FAIL] {path}: {msg}"
      return false

def main (args : List String) : IO UInt32 := do
  if args.isEmpty then
    IO.eprintln "usage: cache2-trace-verifier <trace.jsonl> [<trace2.jsonl> ...]"
    return 2
  let mut allOk := true
  for path in args do
    let ok ← verifyOneFile path
    if !ok then
      allOk := false
  return if allOk then 0 else 1
