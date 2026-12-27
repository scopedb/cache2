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

namespace Cache2Protocol.PoolAndRecovery

/-! ### Part 1 — 5-Set Region Pool Conservation & Ahead-Reclaim Liveness (Theorem C5) -/

structure PoolConfig where
  numRegions : Nat
  numShards : Nat
  reclaimLimit : Nat
  shards_pos : 0 < numShards := by decide
  reclaim_pos : 0 < reclaimLimit := by decide
  capacity_ok : numShards + reclaimLimit + 1 ≤ numRegions := by decide

def lowWatermark (cfg : PoolConfig) : Nat :=
  max cfg.numShards 1

def aheadWatermark (cfg : PoolConfig) : Nat :=
  let low := lowWatermark cfg
  let extra :=
    if cfg.numRegions ≤ 2 * low + 4 then 0
    else min (cfg.numRegions / 64) (4 * low)
  low + extra

theorem low_le_aheadWatermark (cfg : PoolConfig) :
    lowWatermark cfg ≤ aheadWatermark cfg := by
  unfold aheadWatermark
  dsimp
  omega

theorem lowWatermark_pos (cfg : PoolConfig) :
    0 < lowWatermark cfg := by
  unfold lowWatermark
  have := cfg.shards_pos
  omega

/-- Five-set Region lifecycle partition:
    `Free ⊔ Active ⊔ FlushingOut ⊔ Sealed ⊔ Reclaiming`.
    Crucially, `sealAndRotate` moves an outgoing Region to `flushingOut`, and it
    enters `sealed` only after device I/O, index publication, and detachment
    of the outgoing MemTable have completed. -/
structure PoolState where
  free : List Nat
  active : List Nat
  flushingOut : List (Nat × Nat)
  sealed : List Nat
  reclaiming : List Nat
  deriving DecidableEq, Repr

def initPool (cfg : PoolConfig) : PoolState :=
  { free := (List.range cfg.numRegions).drop cfg.numShards
    active := (List.range cfg.numRegions).take cfg.numShards
    flushingOut := []
    sealed := []
    reclaiming := [] }

def countNat (x : Nat) : List Nat → Nat
  | [] => 0
  | y :: ys => (if y = x then 1 else 0) + countNat x ys

theorem countNat_append (x : Nat) (xs ys : List Nat) :
    countNat x (xs ++ ys) = countNat x xs + countNat x ys := by
  induction xs with
  | nil => simp [countNat]
  | cons a rest ih => simp [countNat, ih]; omega

theorem countNat_pos_of_mem {x : Nat} {xs : List Nat} (h : x ∈ xs) :
    1 ≤ countNat x xs := by
  induction xs with
  | nil => cases h
  | cons a rest ih =>
      simp only [List.mem_cons] at h
      simp only [countNat]
      rcases h with rfl | hrest
      · simp
      · have := ih hrest; omega

def allRegions (p : PoolState) : List Nat :=
  p.free ++ p.active ++ p.flushingOut.map Prod.snd ++ p.sealed ++ p.reclaiming

def reclaimNeeded (cfg : PoolConfig) (p : PoolState) : Bool :=
  decide (p.reclaiming.length < cfg.reclaimLimit) &&
  (!p.sealed.isEmpty) &&
  decide (p.free.length + p.reclaiming.length < aheadWatermark cfg)

def removeFirstNat (x : Nat) : List Nat → Option (List Nat)
  | [] => none
  | y :: ys =>
      if y = x then
        some ys
      else
        match removeFirstNat x ys with
        | some rest => some (y :: rest)
        | none => none

def removeFirstPair (target : Nat × Nat) : List (Nat × Nat) → Option (List (Nat × Nat))
  | [] => none
  | p :: ps =>
      if p = target then
        some ps
      else
        match removeFirstPair target ps with
        | some rest => some (p :: rest)
        | none => none

theorem removeFirstNat_length {x : Nat} {xs ys : List Nat}
    (h : removeFirstNat x xs = some ys) :
    xs.length = ys.length + 1 := by
  induction xs generalizing ys with
  | nil => simp [removeFirstNat] at h
  | cons a rest ih =>
      simp only [removeFirstNat] at h
      by_cases ha : a = x
      · simp [ha] at h; subst h; simp
      · simp only [ha, ↓reduceIte] at h
        cases hrem : removeFirstNat x rest with
        | none => rw [hrem] at h; cases h
        | some r =>
            rw [hrem] at h; injection h with hy; subst hy
            have := ih hrem; simp; omega

theorem removeFirstNat_count {x q : Nat} {xs ys : List Nat}
    (h : removeFirstNat x xs = some ys) :
    countNat q xs = countNat q ys + (if x = q then 1 else 0) := by
  induction xs generalizing ys with
  | nil => simp [removeFirstNat] at h
  | cons a rest ih =>
      simp only [removeFirstNat] at h
      by_cases ha : a = x
      · subst ha; simp at h; subst h
        simp [countNat]; omega
      · simp only [ha, ↓reduceIte] at h
        cases hrem : removeFirstNat x rest with
        | none => rw [hrem] at h; cases h
        | some r =>
            rw [hrem] at h; injection h with hy; subst hy
            have hih := ih hrem
            simp [countNat]; omega

theorem removeFirstPair_length {t : Nat × Nat} {xs ys : List (Nat × Nat)}
    (h : removeFirstPair t xs = some ys) :
    xs.length = ys.length + 1 := by
  induction xs generalizing ys with
  | nil => simp [removeFirstPair] at h
  | cons a rest ih =>
      simp only [removeFirstPair] at h
      by_cases ha : a = t
      · simp [ha] at h; subst h; simp
      · simp only [ha, ↓reduceIte] at h
        cases hrem : removeFirstPair t rest with
        | none => rw [hrem] at h; cases h
        | some r =>
            rw [hrem] at h; injection h with hy; subst hy
            have := ih hrem; simp; omega

theorem removeFirstPair_count_snd {t : Nat × Nat} {q : Nat} {xs ys : List (Nat × Nat)}
    (h : removeFirstPair t xs = some ys) :
    countNat q (xs.map Prod.snd) =
      countNat q (ys.map Prod.snd) + (if t.2 = q then 1 else 0) := by
  induction xs generalizing ys with
  | nil => simp [removeFirstPair] at h
  | cons a rest ih =>
      simp only [removeFirstPair] at h
      by_cases ha : a = t
      · subst ha; simp at h; subst h
        simp [countNat]; omega
      · simp only [ha, ↓reduceIte] at h
        cases hrem : removeFirstPair t rest with
        | none => rw [hrem] at h; cases h
        | some r =>
            rw [hrem] at h; injection h with hy; subst hy
            have hih := ih hrem
            simp [countNat]; omega

theorem list_set_count {q idx val : Nat} {xs : List Nat} {old : Nat}
    (hget : xs[idx]? = some old) :
    countNat q (xs.set idx val) + (if old = q then 1 else 0) =
      countNat q xs + (if val = q then 1 else 0) := by
  induction xs generalizing idx with
  | nil => simp at hget
  | cons a rest ih =>
      cases idx with
      | zero =>
          simp at hget; subst hget
          simp [countNat]; omega
      | succ i' =>
          simp at hget
          have hih := ih hget
          simp [List.set, countNat]; omega

inductive PoolEvent where
  | sealAndRotate (shard : Nat)
  | completeWriteSpan (shard : Nat) (region : Nat)
  | beginReclaim
  | finishReclaim (region : Nat)
  deriving DecidableEq, Repr

def poolStep (cfg : PoolConfig) (p : PoolState) (ev : PoolEvent) : Option PoolState :=
  match ev with
  | .sealAndRotate shard =>
      if p.flushingOut.any (fun pair => pair.1 == shard) then
        none
      else
        match p.active[shard]?, p.free with
        | some oldActive, victim :: freeRest =>
            some
              { p with
                free := freeRest
                active := p.active.set shard victim
                flushingOut := p.flushingOut ++ [(shard, oldActive)] }
        | _, _ => none
  | .completeWriteSpan shard region =>
      match removeFirstPair (shard, region) p.flushingOut with
      | some rest =>
          some
            { p with
              flushingOut := rest
              sealed := p.sealed ++ [region] }
      | none => none
  | .beginReclaim =>
      if reclaimNeeded cfg p then
        match p.sealed with
        | victim :: sealedRest =>
            some
              { p with
                sealed := sealedRest
                reclaiming := p.reclaiming ++ [victim] }
        | [] => none
      else
        none
  | .finishReclaim region =>
      match removeFirstNat region p.reclaiming with
      | some rest =>
          some
            { p with
              free := p.free ++ [region]
              reclaiming := rest }
      | none => none

structure PoolInv (cfg : PoolConfig) (p : PoolState) : Prop where
  total_conserved :
    p.free.length + p.active.length + p.flushingOut.length +
      p.sealed.length + p.reclaiming.length = cfg.numRegions
  active_len : p.active.length = cfg.numShards
  reclaim_bounded : p.reclaiming.length ≤ cfg.reclaimLimit
  exact_partition :
    ∀ r, countNat r (allRegions p) = if r < cfg.numRegions then 1 else 0

theorem flushingOut_disjoint_sealed_and_reclaiming
    {cfg : PoolConfig} {p : PoolState} {s r : Nat}
    (hinv : PoolInv cfg p)
    (hout : (s, r) ∈ p.flushingOut) :
    r ∉ p.sealed ∧ r ∉ p.reclaiming := by
  have hmem_snd : r ∈ p.flushingOut.map Prod.snd := by
    exact List.mem_map.mpr ⟨(s, r), hout, rfl⟩
  have h1 := countNat_pos_of_mem hmem_snd
  have hpart := hinv.exact_partition r
  unfold allRegions at hpart
  simp only [countNat_append] at hpart
  constructor
  · intro hseal
    have h2 := countNat_pos_of_mem hseal
    by_cases hlt : r < cfg.numRegions <;> simp [hlt] at hpart <;> omega
  · intro hrec
    have h2 := countNat_pos_of_mem hrec
    by_cases hlt : r < cfg.numRegions <;> simp [hlt] at hpart <;> omega

theorem poolInv_step
    {cfg : PoolConfig} {p p' : PoolState} {ev : PoolEvent}
    (hinv : PoolInv cfg p)
    (hstep : poolStep cfg p ev = some p') :
    PoolInv cfg p' := by
  cases ev with
  | sealAndRotate shard =>
      simp only [poolStep] at hstep
      split at hstep; · cases hstep
      cases hact : p.active[shard]? with
      | none => simp [hact] at hstep
      | some oldActive =>
          cases hfree : p.free with
          | nil => simp [hact, hfree] at hstep
          | cons victim freeRest =>
              simp only [hact, hfree] at hstep
              cases hstep
              refine
                { total_conserved := by
                    have htot := hinv.total_conserved
                    rw [hfree] at htot
                    simp [List.length_set] at htot ⊢
                    omega
                  active_len := by simp [List.length_set, hinv.active_len]
                  reclaim_bounded := hinv.reclaim_bounded
                  exact_partition := ?_ }
              intro r
              have hpart := hinv.exact_partition r
              rw [ ← hpart ]
              unfold allRegions
              rw [hfree]
              simp only [countNat_append, List.map_append, List.map]
              have hset := list_set_count (q := r) (val := victim) hact
              simp only [countNat] at hset ⊢
              omega
  | completeWriteSpan shard region =>
      simp only [poolStep] at hstep
      cases hrem : removeFirstPair (shard, region) p.flushingOut with
      | none => simp [hrem] at hstep
      | some rest =>
          simp only [hrem] at hstep
          cases hstep
          have hlen := removeFirstPair_length hrem
          refine
            { total_conserved := by
                have htot := hinv.total_conserved
                simp; omega
              active_len := hinv.active_len
              reclaim_bounded := hinv.reclaim_bounded
              exact_partition := ?_ }
          intro r
          have hpart := hinv.exact_partition r
          rw [← hpart]
          unfold allRegions
          have hcnt := removeFirstPair_count_snd (q := r) hrem
          simp only [countNat_append, countNat] at hcnt ⊢
          omega
  | beginReclaim =>
      simp only [poolStep] at hstep
      by_cases hneed : reclaimNeeded cfg p = true
      · simp only [hneed, ↓reduceIte] at hstep
        cases hseal : p.sealed with
        | nil => simp [hseal] at hstep
        | cons victim sealedRest =>
            simp only [hseal] at hstep
            cases hstep
            have hlt_lim : p.reclaiming.length < cfg.reclaimLimit := by
              unfold reclaimNeeded at hneed
              simp only [Bool.and_eq_true, decide_eq_true_eq] at hneed
              exact hneed.1.1
            refine
              { total_conserved := by
                  have htot := hinv.total_conserved
                  rw [hseal] at htot
                  simp at htot ⊢; omega
                active_len := hinv.active_len
                reclaim_bounded := by simp; omega
                exact_partition := ?_ }
            intro r
            have hpart := hinv.exact_partition r
            rw [← hpart]
            unfold allRegions
            rw [hseal]
            simp only [countNat_append, countNat]
            omega
      · simp [hneed] at hstep
  | finishReclaim region =>
      simp only [poolStep] at hstep
      cases hrem : removeFirstNat region p.reclaiming with
      | none => simp [hrem] at hstep
      | some rest =>
          simp only [hrem] at hstep
          cases hstep
          have hlen := removeFirstNat_length hrem
          refine
            { total_conserved := by
                have htot := hinv.total_conserved
                simp; omega
              active_len := hinv.active_len
              reclaim_bounded := by dsimp; have := hinv.reclaim_bounded; omega
              exact_partition := ?_ }
          intro r
          have hpart := hinv.exact_partition r
          rw [← hpart]
          unfold allRegions
          have hcnt := removeFirstNat_count (q := r) hrem
          simp only [countNat_append, countNat] at hcnt ⊢
          omega

def runPoolSteps (cfg : PoolConfig) : PoolState → List PoolEvent → Option PoolState
  | p, [] => some p
  | p, ev :: rest =>
      match poolStep cfg p ev with
      | some p' => runPoolSteps cfg p' rest
      | none => none

/-- **Theorem C5 (`region_conservation_and_reclaim_liveness`)**:
    1. **5-set conservation & outgoing flush isolation**: every valid pool step
       conserves `|Free| + |Active| + |FlushingOut| + |Sealed| + |Reclaiming| = N`
       and exact 1-hot membership across `[0, N)`, and no Region in `FlushingOut`
       belongs to `Sealed` or `Reclaiming` prior to `completeWriteSpan`.
    2. **Bounded ahead-reclaim progress (no pool starvation)**: whenever
       `N ≥ S + reclaimLimit + 1` and `Free = []`, a bounded completion trace of
       at most 3 steps (`finishReclaim`, `beginReclaim -> finishReclaim`, or
       `completeWriteSpan -> beginReclaim -> finishReclaim`) produces a free
       Region (`p'.free.length ≥ 1`). -/
theorem region_conservation_and_reclaim_liveness
    (cfg : PoolConfig) (p : PoolState) (hinv : PoolInv cfg p) :
    (∀ ev p', poolStep cfg p ev = some p' → PoolInv cfg p') ∧
    (∀ s r, (s, r) ∈ p.flushingOut → r ∉ p.sealed ∧ r ∉ p.reclaiming) ∧
    (p.free = [] →
      ∃ evs p', evs.length ≤ 3 ∧
        runPoolSteps cfg p evs = some p' ∧
        1 ≤ p'.free.length) := by
  refine ⟨fun _ _ h => poolInv_step hinv h, fun _ _ h => flushingOut_disjoint_sealed_and_reclaiming hinv h, ?_⟩
  intro hfree_empty
  have hcap := cfg.capacity_ok
  have htot := hinv.total_conserved
  have hact := hinv.active_len
  have hfree_len : p.free.length = 0 := by simp [hfree_empty]
  cases hrec : p.reclaiming with
  | cons r recRest =>
      refine ⟨[.finishReclaim r],
        { p with free := p.free ++ [r], reclaiming := recRest },
        by simp, ?_, by simp⟩
      simp [runPoolSteps, poolStep, hrec, removeFirstNat]
  | nil =>
      cases hseal : p.sealed with
      | cons v sealRest =>
          have hneed : reclaimNeeded cfg p = true := by
            unfold reclaimNeeded
            have h1 : p.reclaiming.length < cfg.reclaimLimit := by
              rw [hrec]; exact cfg.reclaim_pos
            have h2 : (!p.sealed.isEmpty) = true := by simp [hseal]
            have h3 : p.free.length + p.reclaiming.length < aheadWatermark cfg := by
              rw [hfree_len, hrec]
              simp only [List.length_nil, Nat.add_zero]
              exact Nat.lt_of_lt_of_le (lowWatermark_pos cfg) (low_le_aheadWatermark cfg)
            simp [h1, h2, h3]
          let p1 : PoolState := { p with sealed := sealRest, reclaiming := [v] }
          let p2 : PoolState := { p1 with free := p.free ++ [v], reclaiming := [] }
          refine ⟨[.beginReclaim, .finishReclaim v], p2, by simp, ?_, by simp [p2]⟩
          simp [runPoolSteps, poolStep, hneed, hseal, hrec, removeFirstNat, p1, p2]
      | nil =>
          cases hout : p.flushingOut with
          | nil =>
              rw [hfree_len, hact, hout, hseal, hrec] at htot
              simp at htot
              have := cfg.reclaim_pos
              omega
          | cons pair outRest =>
              rcases pair with ⟨sh, reg⟩
              let p1 : PoolState :=
                { free := p.free
                  active := p.active
                  flushingOut := outRest
                  sealed := [reg]
                  reclaiming := [] }
              have hneed1 : reclaimNeeded cfg p1 = true := by
                unfold reclaimNeeded
                have h1 : p1.reclaiming.length < cfg.reclaimLimit := by
                  simp [p1, cfg.reclaim_pos]
                have h2 : (!p1.sealed.isEmpty) = true := by simp [p1]
                have h3 : p1.free.length + p1.reclaiming.length < aheadWatermark cfg := by
                  simp [p1, hfree_len]
                  exact Nat.lt_of_lt_of_le (lowWatermark_pos cfg) (low_le_aheadWatermark cfg)
                simp [h1, h2, h3]
              let p2 : PoolState := { p1 with sealed := [], reclaiming := [reg] }
              let p3 : PoolState := { p2 with free := p2.free ++ [reg], reclaiming := [] }
              refine ⟨[.completeWriteSpan sh reg, .beginReclaim, .finishReclaim reg],
                p3, by simp, ?_, by simp [p1, p2, p3]⟩
              have hstep1 : poolStep cfg p (.completeWriteSpan sh reg) = some p1 := by
                simp [poolStep, hout, removeFirstPair, hseal, hrec, p1]
              have hstep2 : poolStep cfg p1 .beginReclaim = some p2 := by
                simp [poolStep, hneed1, p1, p2]
              have hstep3 : poolStep cfg p2 (.finishReclaim reg) = some p3 := by
                simp [poolStep, removeFirstNat, p1, p2, p3]
              simp [runPoolSteps, hstep1, hstep2, hstep3]

/-! ### Part 2 — Crash-Safe Dual-Slot Recovery, Foreign Guard & v1 Reset (Theorem C6) -/

inductive DataFile where
  | emptyOrZero
  | foreignNonZero (rawBytes : List UInt8)
  | crdataV1 (rawBytes : List UInt8)
  | crdataV2 (dataId : Nat) (superGen : Nat) (writeEpoch : Nat)
  deriving DecidableEq, Repr

inductive StateKind where
  | empty (dataId : Nat)
  | running (dataId : Nat)
  | clean (dataId : Nat) (imageId : Nat) (imageGen : Nat)
  deriving DecidableEq, Repr

inductive StateSlot where
  | corruptOrTorn
  | valid (gen : Nat) (kind : StateKind)
  deriving DecidableEq, Repr

structure CleanImage where
  dataId : Nat
  imageId : Nat
  imageGen : Nat
  checksumValid : Bool
  deriving DecidableEq, Repr

structure PersistentArtifacts where
  data : DataFile
  slot0 : StateSlot
  slot1 : StateSlot
  image : Option CleanImage
  deriving DecidableEq, Repr

def selectAuthoritativeSlot (s0 s1 : StateSlot) : Option (Nat × StateKind) :=
  match s0, s1 with
  | .corruptOrTorn, .corruptOrTorn => none
  | .valid g0 k0, .corruptOrTorn => some (g0, k0)
  | .corruptOrTorn, .valid g1 k1 => some (g1, k1)
  | .valid g0 k0, .valid g1 k1 =>
      if g0 < g1 then some (g1, k1) else some (g0, k0)

/-- Before workers start or requests are served, open overwrites BOTH 4 KiB
    state slots with fresh `RUNNING` generations and syncs them with one barrier,
    preventing any later torn state page from reviving an older `CLEAN` slot. -/
def publishRunningBothSlots (art : PersistentArtifacts) (dataId baseGen : Nat) :
    PersistentArtifacts :=
  { art with
    slot0 := .valid (baseGen + 1) (.running dataId)
    slot1 := .valid (baseGen + 2) (.running dataId) }

inductive OpenOutcome where
  | rejectInvalidInput
  | openedCold (legacyFormatDropped : Bool)
  | openedWarm (imageId : Nat) (imageGen : Nat)
  deriving DecidableEq, Repr

def openSession (art : PersistentArtifacts) (freshDataId : Nat) :
    OpenOutcome × PersistentArtifacts :=
  match art.data with
  | .foreignNonZero _ =>
      (.rejectInvalidInput, art)
  | .crdataV1 _ =>
      let resetArt : PersistentArtifacts :=
        { data := .crdataV2 freshDataId 1 0
          slot0 := .corruptOrTorn
          slot1 := .corruptOrTorn
          image := none }
      (.openedCold true, publishRunningBothSlots resetArt freshDataId 0)
  | .emptyOrZero =>
      let freshArt : PersistentArtifacts :=
        { art with data := .crdataV2 freshDataId 1 0, image := none }
      (.openedCold false, publishRunningBothSlots freshArt freshDataId 0)
  | .crdataV2 dataId superGen epoch =>
      match selectAuthoritativeSlot art.slot0 art.slot1 with
      | some (g, .clean sDataId imgId imgGen) =>
          match art.image with
          | some img =>
              if sDataId = dataId ∧ img.checksumValid = true ∧
                  img.dataId = dataId ∧ img.imageId = imgId ∧ img.imageGen = imgGen then
                (.openedWarm imgId imgGen,
                  publishRunningBothSlots
                    { art with data := .crdataV2 dataId superGen epoch } dataId g)
              else
                (.openedCold false, publishRunningBothSlots art dataId g)
          | none =>
              (.openedCold false, publishRunningBothSlots art dataId g)
      | some (g, _) =>
          (.openedCold false, publishRunningBothSlots art dataId g)
      | none =>
          (.openedCold false, publishRunningBothSlots art dataId 0)

inductive CrashFault where
  | intact
  | tornSlot0
  | tornSlot1
  | mutatedDataAndTornSlot0 (newEpoch : Nat)
  | mutatedDataAndTornSlot1 (newEpoch : Nat)
  | abortedCloseBeforeCleanInstall (tempImg : CleanImage)
  deriving DecidableEq, Repr

def applyCrashFault (art : PersistentArtifacts) (fault : CrashFault) : PersistentArtifacts :=
  match fault with
  | .intact => art
  | .tornSlot0 => { art with slot0 := .corruptOrTorn }
  | .tornSlot1 => { art with slot1 := .corruptOrTorn }
  | .mutatedDataAndTornSlot0 newEpoch =>
      let data' := match art.data with
        | .crdataV2 id sg _ => .crdataV2 id sg newEpoch
        | d => d
      { art with data := data', slot0 := .corruptOrTorn }
  | .mutatedDataAndTornSlot1 newEpoch =>
      let data' := match art.data with
        | .crdataV2 id sg _ => .crdataV2 id sg newEpoch
        | d => d
      { art with data := data', slot1 := .corruptOrTorn }
  | .abortedCloseBeforeCleanInstall img =>
      -- Renamed image on disk before `CLEAN` state write completed.
      { art with image := some img }

theorem running_barrier_survives_crash
    (art : PersistentArtifacts) (dataId superGen epoch baseGen : Nat)
    (hdata : art.data = .crdataV2 dataId superGen epoch)
    (fault : CrashFault) (nextFreshId : Nat) :
    (openSession (applyCrashFault (publishRunningBothSlots art dataId baseGen) fault)
      nextFreshId).1 = .openedCold false := by
  cases fault <;>
    simp [publishRunningBothSlots, applyCrashFault, hdata, openSession, selectAuthoritativeSlot]
  all_goals
    try (have hlt : baseGen + 1 < baseGen + 2 := by omega; simp [hlt])

/-- **Theorem C6 (`crash_safe_recovery_and_foreign_guard`)**:
    1. **Foreign file preservation**: opening any non-empty, non-zero file lacking
       the `CRDATA` superblock magic returns `.rejectInvalidInput` and leaves
       every persistent artifact byte-for-byte unmodified.
    2. **Dual-slot `RUNNING` barrier crash safety**: once any `openSession`
       succeeds (cold or warm), across arbitrary runtime data mutations,
       uninstalled/installed image writes prior to `CLEAN`, or a torn 4 KiB
       state page on either `slot0` or `slot1`, the next `openSession` never
       revives a stale `CLEAN` image and deterministically opens `.openedCold false`.
    3. **Legacy Format v1 cold reset**: opening a recognized `CRDATA` v1 file
       drops stale recovery files (`image = none`), formats a fresh v2 data file
       with dual `RUNNING` slots, and reports `.openedCold true`
       (`legacyFormatDropped = true`). -/
theorem crash_safe_recovery_and_foreign_guard :
    (∀ (art : PersistentArtifacts) (bytes : List UInt8) (freshId : Nat),
      art.data = .foreignNonZero bytes →
      openSession art freshId = (.rejectInvalidInput, art)) ∧
    (∀ (art artOpened : PersistentArtifacts) (out : OpenOutcome)
        (freshId1 freshId2 : Nat) (fault : CrashFault),
      openSession art freshId1 = (out, artOpened) →
      out ≠ .rejectInvalidInput →
      (openSession (applyCrashFault artOpened fault) freshId2).1 = .openedCold false) ∧
    (∀ (art : PersistentArtifacts) (bytes : List UInt8) (freshId : Nat),
      art.data = .crdataV1 bytes →
      let (out, art') := openSession art freshId
      out = .openedCold true ∧
      art'.image = none ∧
      art'.data = .crdataV2 freshId 1 0 ∧
      selectAuthoritativeSlot art'.slot0 art'.slot1 = some (2, .running freshId)) := by
  refine ⟨?_, ?_, ?_⟩
  · intro art bytes freshId hfor
    simp [openSession, hfor]
  · intro art artOpened out freshId1 freshId2 fault hopen hok
    cases hdata : art.data with
    | foreignNonZero bytes =>
        simp [openSession, hdata] at hopen
        rcases hopen with ⟨rfl, _⟩
        exact absurd rfl hok
    | crdataV1 bytes =>
        simp [openSession, hdata] at hopen
        rcases hopen with ⟨_, rfl⟩
        exact running_barrier_survives_crash _ freshId1 1 0 0 rfl fault freshId2
    | emptyOrZero =>
        simp [openSession, hdata] at hopen
        rcases hopen with ⟨_, rfl⟩
        exact running_barrier_survives_crash _ freshId1 1 0 0 rfl fault freshId2
    | crdataV2 dataId superGen epoch =>
        simp only [openSession, hdata] at hopen
        cases hslot : selectAuthoritativeSlot art.slot0 art.slot1 with
        | none =>
            rw [hslot] at hopen
            rcases hopen with ⟨_, rfl⟩
            exact running_barrier_survives_crash _ dataId superGen epoch 0 hdata fault freshId2
        | some pair =>
            rcases pair with ⟨g, skind⟩
            rw [hslot] at hopen
            cases skind with
            | empty _ =>
                dsimp at hopen
                rcases hopen with ⟨_, rfl⟩
                exact running_barrier_survives_crash _ dataId superGen epoch g hdata fault freshId2
            | running _ =>
                dsimp at hopen
                rcases hopen with ⟨_, rfl⟩
                exact running_barrier_survives_crash _ dataId superGen epoch g hdata fault freshId2
            | clean sDataId imgId imgGen =>
                dsimp at hopen
                cases himg : art.image with
                | none =>
                    rw [himg] at hopen; dsimp at hopen
                    rcases hopen with ⟨_, rfl⟩
                    exact running_barrier_survives_crash _ dataId superGen epoch g hdata fault freshId2
                | some img =>
                    rw [himg] at hopen; dsimp at hopen
                    split at hopen
                    · rcases hopen with ⟨_, rfl⟩
                      exact running_barrier_survives_crash _ dataId superGen epoch g rfl fault freshId2
                    · rcases hopen with ⟨_, rfl⟩
                      exact running_barrier_survives_crash _ dataId superGen epoch g hdata fault freshId2
  · intro art bytes freshId hv1
    simp [openSession, hv1, publishRunningBothSlots, selectAuthoritativeSlot]

end Cache2Protocol.PoolAndRecovery
