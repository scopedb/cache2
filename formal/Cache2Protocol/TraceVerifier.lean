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

import Lean.Data.Json
import Cache2Protocol.Packing
import Cache2Protocol.Consistency
import Cache2Protocol.PoolAndRecovery

namespace Cache2Protocol.TraceVerifier

open Lean
open Cache2Protocol.Packing
open Cache2Protocol.Consistency
open Cache2Protocol.PoolAndRecovery

structure TraceMonitor where
  seenKeys : List Key
  deletedKeys : Key → Bool
  minFreshSeq : Key → Seqno
  stepCount : Nat

def TraceMonitor.empty : TraceMonitor :=
  { seenKeys := []
    deletedKeys := fun _ => false
    minFreshSeq := fun _ => 0
    stepCount := 0 }

def TraceMonitor.recordKey (m : TraceMonitor) (k : Key) : TraceMonitor :=
  if m.seenKeys.contains k then m else { m with seenKeys := k :: m.seenKeys }

def TraceMonitor.onWrite (m : TraceMonitor) (k : Key) (seq : Seqno) : TraceMonitor :=
  let m1 := m.recordKey k
  { m1 with
    deletedKeys := fun q => if q = k then false else m1.deletedKeys q
    minFreshSeq := fun q => if q = k then seq else m1.minFreshSeq q
    stepCount := m1.stepCount + 1 }

def TraceMonitor.onDelete (m : TraceMonitor) (k : Key) : TraceMonitor :=
  let m1 := m.recordKey k
  { m1 with
    deletedKeys := fun q => if q = k then true else m1.deletedKeys q
    minFreshSeq := fun q => if q = k then 0 else m1.minFreshSeq q
    stepCount := m1.stepCount + 1 }

def TraceMonitor.onStep (m : TraceMonitor) : TraceMonitor :=
  { m with stepCount := m.stepCount + 1 }

structure TraceContext where
  traceName : String
  cfg : Config
  st : State
  poolCfg : PoolConfig
  pool : PoolState
  recovery : PersistentArtifacts
  mon : TraceMonitor

private def getOptNat (j : Json) (field : String) : Except String (Option Nat) :=
  match j.getObjVal? field with
  | .error _ => .ok none
  | .ok v =>
      if v.isNull then .ok none
      else do
        let n ← v.getNat?
        pure (some n)

private def getNatOrDefault (j : Json) (field : String) (dflt : Nat) : Except String Nat := do
  match ← getOptNat j field with
  | some n => pure n
  | none => pure dflt

private def getOptBool (j : Json) (field : String) : Except String (Option Bool) :=
  match j.getObjVal? field with
  | .error _ => .ok none
  | .ok v =>
      if v.isNull then .ok none
      else do
        let b ← v.getBool?
        pure (some b)

private def getBoolOrDefault (j : Json) (field : String) (dflt : Bool) : Except String Bool := do
  match ← getOptBool j field with
  | some b => pure b
  | none => pure dflt

/-- Executable post-step invariant checks covering `ShardCutsWf`, `CanonicalRoutingWf`,
    `Theorem C3` (post-delete non-resurrection & monotonic freshness), and
    `Theorem C5` (5-set Region pool conservation & outgoing flush isolation). -/
def checkInvariants (lineNo : Nat) (ctx : TraceContext) : Except String Unit := do
  -- 1. Per-shard cut ordering and canonical key-hash routing
  for s in List.range ctx.cfg.numShards do
    let sh := ctx.st.shards s
    if !(sh.active.flushedCut ≤ sh.active.publishedCut) then
      throw s!"line {lineNo}: shard {s} active flushedCut > publishedCut"
    if !(sh.active.publishedCut ≤ sh.active.entries.length) then
      throw s!"line {lineNo}: shard {s} active publishedCut > entries.length"
    for e in sh.active.entries do
      if appendShard ctx.cfg e.key ≠ s then
        throw s!"line {lineNo}: non-canonical entry routed to active shard {s} for key {e.key}"
    match sh.flushing with
    | none => pure ()
    | some fb =>
        if !ctx.pool.flushingOut.contains (s, fb.regionId) then
          throw s!"line {lineNo}: shard {s} lost its outgoing Region {fb.regionId} before clearing the flushing buffer"
        if sh.active.publishedCut ≠ 0 || sh.active.flushedCut ≠ 0 then
          throw s!"line {lineNo}: shard {s} advanced active cuts while outgoing flushing is active"
        if !(fb.flushedCut ≤ fb.publishedCut && fb.publishedCut ≤ fb.entries.length) then
          throw s!"line {lineNo}: shard {s} flushing cut bounds violated"
        for e in fb.entries do
          if appendShard ctx.cfg e.key ≠ s then
            throw s!"line {lineNo}: non-canonical entry in flushing shard {s} for key {e.key}"

  -- 2. Tracked-key post-delete zero resurrection & monotonic freshness
  for k in ctx.mon.seenKeys do
    if ctx.mon.deletedKeys k then
      if (evalGet ctx.cfg ctx.st k).isSome then
        throw s!"line {lineNo}: Theorem C3 violation — deleted key {k} resurrected in evalGet"
      if (ctx.st.l1 k).isSome then
        throw s!"line {lineNo}: Theorem C3 violation — deleted key {k} resurrected in L1"
    let minSeq := ctx.mon.minFreshSeq k
    if 0 < minSeq then
      match evalGet ctx.cfg ctx.st k with
      | some (_, seqObs) =>
          if seqObs < minSeq then
            throw s!"line {lineNo}: Theorem C3 violation — key {k} returned stale seq {seqObs} < {minSeq}"
      | none => pure ()
      match ctx.st.l1 k with
      | some l1e =>
          if l1e.seq < minSeq then
            throw s!"line {lineNo}: Theorem C3 violation — L1 key {k} holds stale seq {l1e.seq} < {minSeq}"
      | none => pure ()

  -- 3. 5-set Region pool conservation and outgoing isolation
  let p := ctx.pool
  let total :=
    p.free.length + p.active.length + p.flushingOut.length +
      p.sealed.length + p.reclaiming.length
  if total ≠ ctx.poolCfg.numRegions then
    throw s!"line {lineNo}: Theorem C5 violation — pool count {total} != {ctx.poolCfg.numRegions}"
  if p.active.length ≠ ctx.poolCfg.numShards then
    throw s!"line {lineNo}: Theorem C5 violation — active count {p.active.length} != {ctx.poolCfg.numShards}"
  if !(p.reclaiming.length ≤ ctx.poolCfg.reclaimLimit) then
    throw s!"line {lineNo}: Theorem C5 violation — reclaiming {p.reclaiming.length} > limit {ctx.poolCfg.reclaimLimit}"
  let all := allRegions p
  for r in List.range ctx.poolCfg.numRegions do
    if countNat r all ≠ 1 then
      throw s!"line {lineNo}: Theorem C5 violation — Region {r} multiplicity is {countNat r all} != 1"
  for (_, reg) in p.flushingOut do
    if p.sealed.contains reg || p.reclaiming.contains reg then
      throw s!"line {lineNo}: Theorem C5 violation — flushingOut Region {reg} prematurely in sealed/reclaiming"

def parseInit (lineNo : Nat) (j : Json) : Except String TraceContext := do
  let op ← j.getObjValAs? String "op"
  if op ≠ "init" then
    throw s!"line {lineNo}: expected first operation to be \"init\", got \"{op}\""
  let traceName ← match j.getObjValAs? String "trace_name" with
    | .ok s => pure s
    | .error _ => pure "unnamed"
  let numShards ← j.getObjValAs? Nat "num_shards"
  let reclaimLimit ← getNatOrDefault j "reclaim_limit" 1
  let numRegions ← getNatOrDefault j "num_regions" (numShards + reclaimLimit + 2)
  if hS : 0 < numShards then
    if hR : 0 < reclaimLimit then
      if hCap : numShards + reclaimLimit + 1 ≤ numRegions then
        let cfg : Config := { numShards := numShards, shards_pos := hS }
        let poolCfg : PoolConfig :=
          { numRegions := numRegions
            numShards := numShards
            reclaimLimit := reclaimLimit
            shards_pos := hS
            reclaim_pos := hR
            capacity_ok := hCap }
        let ctx : TraceContext :=
          { traceName := traceName
            cfg := cfg
            st := initState cfg
            poolCfg := poolCfg
            pool := initPool poolCfg
            recovery :=
              { data := .emptyOrZero
                slot0 := .corruptOrTorn
                slot1 := .corruptOrTorn
                image := none }
            mon := TraceMonitor.empty }
        checkInvariants lineNo ctx
        pure ctx
      else
        throw s!"line {lineNo}: invalid pool capacity num_regions={numRegions} < num_shards + reclaim_limit + 1"
    else
      throw s!"line {lineNo}: reclaim_limit must be >= 1"
  else
    throw s!"line {lineNo}: num_shards must be >= 1"

private def requireStep (lineNo : Nat) (opName : String) (cfg : Config) (st : State) (ev : Event) :
    Except String State :=
  match step cfg st ev with
  | some st' => .ok st'
  | none => .error s!"line {lineNo}: Consistency.step rejected illegal transition \"{opName}\""

private def requirePoolStep
    (lineNo : Nat) (opName : String) (cfg : PoolConfig) (p : PoolState) (ev : PoolEvent) :
    Except String PoolState :=
  match poolStep cfg p ev with
  | some p' => .ok p'
  | none => .error s!"line {lineNo}: PoolAndRecovery.poolStep rejected illegal transition \"{opName}\""

private def checkShardInBounds (lineNo : Nat) (cfg : Config) (s : Nat) : Except String Unit :=
  if s < cfg.numShards then .ok ()
  else .error s!"line {lineNo}: shard {s} out of bounds (num_shards={cfg.numShards})"

private def checkRegionInBounds (lineNo : Nat) (poolCfg : PoolConfig) (r : Nat) : Except String Unit :=
  if r < poolCfg.numRegions then .ok ()
  else .error s!"line {lineNo}: region {r} out of bounds (num_regions={poolCfg.numRegions})"

def applyStepJson (lineNo : Nat) (ctx : TraceContext) (j : Json) : Except String TraceContext := do
  let op ← j.getObjValAs? String "op"
  let ctx' : TraceContext ←
    if op == "put" then do
      let k ← j.getObjValAs? Nat "key"
      let v ← j.getObjValAs? Nat "val"
      let assignedSeq := ctx.st.nextSeq
      let sh := ctx.st.shards (appendShard ctx.cfg k)
      if let some expSeq ← getOptNat j "expect_seq" then
        if assignedSeq ≠ expSeq then
          throw s!"line {lineNo}: put expect_seq={expSeq} != model nextSeq={assignedSeq}"
      if let some expReg ← getOptNat j "expect_region" then
        if sh.active.regionId ≠ expReg then
          throw s!"line {lineNo}: put expect_region={expReg} != active region={sh.active.regionId}"
      if let some expOff ← getOptNat j "expect_offset" then
        if sh.nextOffset ≠ expOff then
          throw s!"line {lineNo}: put expect_offset={expOff} != model offset={sh.nextOffset}"
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.put k v)
      pure { ctx with st := st', mon := ctx.mon.onWrite k assignedSeq }
    else if op == "put_l2" then do
      let k ← j.getObjValAs? Nat "key"
      let v ← j.getObjValAs? Nat "val"
      let assignedSeq := ctx.st.nextSeq
      let sh := ctx.st.shards (appendShard ctx.cfg k)
      if let some expSeq ← getOptNat j "expect_seq" then
        if assignedSeq ≠ expSeq then
          throw s!"line {lineNo}: put_l2 expect_seq={expSeq} != model nextSeq={assignedSeq}"
      if let some expReg ← getOptNat j "expect_region" then
        if sh.active.regionId ≠ expReg then
          throw s!"line {lineNo}: put_l2 expect_region={expReg} != active region={sh.active.regionId}"
      if let some expOff ← getOptNat j "expect_offset" then
        if sh.nextOffset ≠ expOff then
          throw s!"line {lineNo}: put_l2 expect_offset={expOff} != model offset={sh.nextOffset}"
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.putL2 k v)
      pure { ctx with st := st', mon := ctx.mon.onWrite k assignedSeq }
    else if op == "delete" then do
      let k ← j.getObjValAs? Nat "key"
      let contended ← getBoolOrDefault j "index_contended" false
      let assignedSeq := ctx.st.nextSeq
      if let some expSeq ← getOptNat j "expect_seq" then
        if assignedSeq ≠ expSeq then
          throw s!"line {lineNo}: delete expect_seq={expSeq} != model nextSeq={assignedSeq}"
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.delete k contended)
      pure { ctx with st := st', mon := ctx.mon.onDelete k }
    else if op == "get" then do
      let k ← j.getObjValAs? Nat "key"
      let promoteL1 ← getBoolOrDefault j "promote_l1" true
      let touchHeat ← getBoolOrDefault j "touch_heat" true
      let obs := evalGet ctx.cfg ctx.st k
      match j.getObjVal? "expect_val" with
      | .error _ => pure ()
      | .ok evJson =>
          if evJson.isNull then
            match obs with
            | none => pure ()
            | some (vObs, seqObs) =>
                throw s!"line {lineNo}: get(key={k}) expected miss (null), observed hit val={vObs} seq={seqObs}"
          else
            let expVal ← evJson.getNat?
            match obs with
            | none =>
                throw s!"line {lineNo}: get(key={k}) expected val={expVal}, observed miss (none)"
            | some (vObs, seqObs) =>
                if vObs ≠ expVal then
                  throw s!"line {lineNo}: get(key={k}) expected val={expVal}, observed val={vObs}"
                if let some expSeq ← getOptNat j "expect_seq" then
                  if seqObs ≠ expSeq then
                    throw s!"line {lineNo}: get(key={k}) expected seq={expSeq}, observed seq={seqObs}"
                if let some minSeq ← getOptNat j "expect_seq_ge" then
                  if seqObs < minSeq then
                    throw s!"line {lineNo}: get(key={k}) expected seq >= {minSeq}, observed seq={seqObs}"
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.getPromote k promoteL1 touchHeat)
      pure { ctx with st := st', mon := (ctx.mon.recordKey k).onStep }
    else if op == "l1_evict" then do
      let k ← j.getObjValAs? Nat "key"
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.l1Evict k)
      pure { ctx with st := st', mon := (ctx.mon.recordKey k).onStep }
    else if op == "cuckoo_evict" then do
      let k ← j.getObjValAs? Nat "key"
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.cuckooEvict k)
      pure { ctx with st := st', mon := (ctx.mon.recordKey k).onStep }
    else if op == "rotate_seal_to_flushing" then do
      let s ← j.getObjValAs? Nat "shard"
      let newRegion ← j.getObjValAs? Nat "new_region"
      checkShardInBounds lineNo ctx.cfg s
      checkRegionInBounds lineNo ctx.poolCfg newRegion
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.rotateSealToFlushing s newRegion)
      pure { ctx with st := st', mon := ctx.mon.onStep }
    else if op == "publish_flushing_step" then do
      let s ← j.getObjValAs? Nat "shard"
      checkShardInBounds lineNo ctx.cfg s
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.publishFlushingStep s)
      pure { ctx with st := st', mon := ctx.mon.onStep }
    else if op == "advance_flushing_cut_step" then do
      let s ← j.getObjValAs? Nat "shard"
      checkShardInBounds lineNo ctx.cfg s
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.advanceFlushingCutStep s)
      pure { ctx with st := st', mon := ctx.mon.onStep }
    else if op == "clear_flushing" then do
      let s ← j.getObjValAs? Nat "shard"
      checkShardInBounds lineNo ctx.cfg s
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.clearFlushing s)
      pure { ctx with st := st', mon := ctx.mon.onStep }
    else if op == "publish_active_step" then do
      let s ← j.getObjValAs? Nat "shard"
      checkShardInBounds lineNo ctx.cfg s
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.publishActiveStep s)
      pure { ctx with st := st', mon := ctx.mon.onStep }
    else if op == "advance_active_cut_step" then do
      let s ← j.getObjValAs? Nat "shard"
      checkShardInBounds lineNo ctx.cfg s
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.advanceActiveCutStep s)
      pure { ctx with st := st', mon := ctx.mon.onStep }
    else if op == "guarded_reinsert" then do
      let k ← j.getObjValAs? Nat "key"
      let v ← j.getObjValAs? Nat "val"
      let origSeq ← j.getObjValAs? Nat "orig_seq"
      let prevRegion ← j.getObjValAs? Nat "prev_region"
      let prevOffset ← j.getObjValAs? Nat "prev_offset"
      let prevSc ← getNatOrDefault j "prev_size_class" 1
      let prevLoc : Loc := { regionId := prevRegion, offset := prevOffset, sizeClass := prevSc }
      let s := appendShard ctx.cfg k
      let sh := ctx.st.shards s
      let guardPassed := (!shardHasUnflushed sh k) && idxContainsExact ctx.st.idx k prevLoc
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.guardedReinsert k v origSeq prevLoc)
      if let some expStaged ← getOptBool j "expect_staged" then
        if guardPassed ≠ expStaged then
          throw s!"line {lineNo}: guarded_reinsert(key={k}) expect_staged={expStaged} != actual={guardPassed}"
      pure { ctx with st := st', mon := (ctx.mon.recordKey k).onStep }
    else if op == "reclaim_cold_evict" then do
      let k ← j.getObjValAs? Nat "key"
      let r ← j.getObjValAs? Nat "region"
      let off ← j.getObjValAs? Nat "offset"
      let sc ← getNatOrDefault j "size_class" 1
      let loc : Loc := { regionId := r, offset := off, sizeClass := sc }
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.reclaimColdEvict k loc)
      pure { ctx with st := st', mon := (ctx.mon.recordKey k).onStep }
    else if op == "complete_reclaim" then do
      let r ← j.getObjValAs? Nat "region"
      checkRegionInBounds lineNo ctx.poolCfg r
      let st' ← requireStep lineNo op ctx.cfg ctx.st (.completeReclaim r)
      pure { ctx with st := st', mon := ctx.mon.onStep }
    else if op == "pool_seal_and_rotate" then do
      let s ← j.getObjValAs? Nat "shard"
      checkShardInBounds lineNo ctx.cfg s
      let p' ← requirePoolStep lineNo op ctx.poolCfg ctx.pool (.sealAndRotate s)
      if let some expReg ← getOptNat j "expect_active_region" then
        if p'.active[s]? ≠ some expReg then
          throw s!"line {lineNo}: pool_seal_and_rotate expected active[{s}]={expReg}, got {repr p'.active[s]?}"
      pure { ctx with pool := p', mon := ctx.mon.onStep }
    else if op == "pool_complete_write_span" then do
      let s ← j.getObjValAs? Nat "shard"
      let r ← j.getObjValAs? Nat "region"
      let p' ← requirePoolStep lineNo op ctx.poolCfg ctx.pool (.completeWriteSpan s r)
      pure { ctx with pool := p', mon := ctx.mon.onStep }
    else if op == "pool_begin_reclaim" then do
      let p' ← requirePoolStep lineNo op ctx.poolCfg ctx.pool .beginReclaim
      if let some expReg ← getOptNat j "expect_region" then
        if p'.reclaiming.getLast? ≠ some expReg then
          throw s!"line {lineNo}: pool_begin_reclaim expected region={expReg}, got {repr p'.reclaiming.getLast?}"
      pure { ctx with pool := p', mon := ctx.mon.onStep }
    else if op == "pool_finish_reclaim" then do
      let r ← j.getObjValAs? Nat "region"
      let p' ← requirePoolStep lineNo op ctx.poolCfg ctx.pool (.finishReclaim r)
      pure { ctx with pool := p', mon := ctx.mon.onStep }
    else if op == "packing_check" then do
      let regionSize ← j.getObjValAs? Nat "region_size"
      let dataEnd ← j.getObjValAs? Nat "data_end"
      let entryCount ← j.getObjValAs? Nat "entry_count"
      let physicalRecords ← j.getObjValAs? Nat "physical_records"
      let footerless ← getBoolOrDefault j "footerless" false
      let warmClose ← getBoolOrDefault j "warm_close" false
      if !checkPackingLayout regionSize dataEnd entryCount physicalRecords footerless warmClose then
        throw s!"line {lineNo}: Theorem C1 violation — invalid two-ended SST packing layout"
      pure { ctx with mon := ctx.mon.onStep }
    else if op == "recovery_set_file" then do
      let kind ← j.getObjValAs? String "kind"
      let dataFile : DataFile ←
        if kind == "empty" then pure .emptyOrZero
        else if kind == "foreign" then pure (.foreignNonZero [0x7f, 0x45, 0x4c, 0x46])
        else if kind == "crdata_v1" then pure (.crdataV1 [0x43, 0x52, 0x44, 0x41, 0x54, 0x41, 0x01])
        else if kind == "crdata_v2" then do
          let did ← getNatOrDefault j "data_id" 1
          let sg ← getNatOrDefault j "super_gen" 1
          let we ← getNatOrDefault j "write_epoch" 0
          pure (.crdataV2 did sg we)
        else
          throw s!"line {lineNo}: unknown recovery_set_file kind \"{kind}\""
      let rec' := { ctx.recovery with data := dataFile }
      pure { ctx with recovery := rec', mon := ctx.mon.onStep }
    else if op == "recovery_open" then do
      let freshId ← getNatOrDefault j "fresh_data_id" 100
      let expOut ← j.getObjValAs? String "expect_outcome"
      let wasForeign := match ctx.recovery.data with
        | .foreignNonZero _ => true
        | _ => false
      let (out, art') := openSession ctx.recovery freshId
      if wasForeign && art' ≠ ctx.recovery then
        throw s!"line {lineNo}: Theorem C6 violation — foreign file modified on open"
      let matchesExp : Bool :=
        match expOut, out with
        | "reject_invalid_input", .rejectInvalidInput => true
        | "cold", .openedCold false => true
        | "cold_legacy_dropped", .openedCold true => true
        | "warm", .openedWarm _ _ => true
        | _, _ => false
      if !matchesExp then
        throw s!"line {lineNo}: recovery_open expected \"{expOut}\", observed {repr out}"
      pure { ctx with recovery := art', mon := ctx.mon.onStep }
    else if op == "recovery_warm_close" then do
      let dataId ← j.getObjValAs? Nat "data_id"
      let imageId ← j.getObjValAs? Nat "image_id"
      let imageGen ← j.getObjValAs? Nat "image_gen"
      let stateGen ← j.getObjValAs? Nat "state_gen"
      let slot ← getNatOrDefault j "slot" 0
      let checksumValid ← getBoolOrDefault j "checksum_valid" true
      let img : CleanImage :=
        { dataId := dataId
          imageId := imageId
          imageGen := imageGen
          checksumValid := checksumValid }
      let cleanSlot := StateSlot.valid stateGen (.clean dataId imageId imageGen)
      let rec' : PersistentArtifacts :=
        if slot == 0 then
          { ctx.recovery with image := some img, slot0 := cleanSlot }
        else
          { ctx.recovery with image := some img, slot1 := cleanSlot }
      pure { ctx with recovery := rec', mon := ctx.mon.onStep }
    else if op == "recovery_crash" then do
      let faultKind ← j.getObjValAs? String "fault"
      let fault : CrashFault ←
        if faultKind == "intact" then pure .intact
        else if faultKind == "torn_slot0" then pure .tornSlot0
        else if faultKind == "torn_slot1" then pure .tornSlot1
        else if faultKind == "mutated_data_and_torn_slot0" then do
          let ep ← getNatOrDefault j "new_epoch" 1
          pure (.mutatedDataAndTornSlot0 ep)
        else if faultKind == "mutated_data_and_torn_slot1" then do
          let ep ← getNatOrDefault j "new_epoch" 1
          pure (.mutatedDataAndTornSlot1 ep)
        else if faultKind == "aborted_close_before_clean_install" then do
          let did ← getNatOrDefault j "data_id" 100
          let iid ← getNatOrDefault j "image_id" 1
          let igen ← getNatOrDefault j "image_gen" 1
          pure (.abortedCloseBeforeCleanInstall
            { dataId := did, imageId := iid, imageGen := igen, checksumValid := true })
        else
          throw s!"line {lineNo}: unknown crash fault \"{faultKind}\""
      let rec' := applyCrashFault ctx.recovery fault
      pure { ctx with recovery := rec', mon := ctx.mon.onStep }
    else
      throw s!"line {lineNo}: unknown trace operation \"{op}\""
  checkInvariants lineNo ctx'
  pure ctx'

private def trimLine (s : String) : String :=
  (s.trimAscii).toString

private def verifyLinesLoop
    (lines : List (Nat × String)) (ctxOpt : Option TraceContext) :
    Except String TraceContext := do
  match lines with
  | [] =>
      match ctxOpt with
      | none => throw "trace is empty (missing \"init\" header)"
      | some ctx =>
          if ctx.mon.stepCount == 0 then
            throw s!"trace \"{ctx.traceName}\" contains zero protocol steps after \"init\""
          else
            pure ctx
  | (lineNo, raw) :: rest =>
      let trimmed := trimLine raw
      if trimmed.isEmpty then
        verifyLinesLoop rest ctxOpt
      else
        let j ← match Json.parse trimmed with
          | .ok parsed => pure parsed
          | .error err => throw s!"line {lineNo}: invalid JSON ({err})"
        match ctxOpt with
        | none =>
            let ctx ← parseInit lineNo j
            verifyLinesLoop rest (some ctx)
        | some ctx =>
            let ctx' ← applyStepJson lineNo ctx j
            verifyLinesLoop rest (some ctx')

/-- Verifies a complete JSONL trace string against `Cache2Protocol` small-step
    operational semantics and theorems C1–C6 invariants. -/
def verifyJsonlTrace (content : String) : Except String TraceContext :=
  let rawLines := content.splitOn "\n"
  let numbered := (List.range rawLines.length).zipWith (fun i l => (i + 1, l)) rawLines
  verifyLinesLoop numbered none

end Cache2Protocol.TraceVerifier
