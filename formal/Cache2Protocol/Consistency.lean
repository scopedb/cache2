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

namespace Cache2Protocol.Consistency

abbrev Key := Nat
abbrev Val := Nat
abbrev Seqno := Nat
abbrev RegionId := Nat
abbrev ShardId := Nat

structure Config where
  numShards : Nat
  shards_pos : 0 < numShards := by decide

def appendShard (cfg : Config) (k : Key) : ShardId :=
  k % cfg.numShards

structure Loc where
  regionId : RegionId
  offset : Nat
  sizeClass : Nat
  deriving DecidableEq, Repr

structure L1Entry where
  val : Val
  seq : Seqno
  deriving DecidableEq, Repr

inductive VolEntry where
  | live (k : Key) (v : Val) (seq : Seqno) (loc : Loc)
  | reinsert (k : Key) (v : Val) (seq : Seqno) (prevLoc : Loc) (loc : Loc)
  | tomb (k : Key)
  deriving DecidableEq, Repr

def VolEntry.key : VolEntry → Key
  | .live k _ _ _ => k
  | .reinsert k _ _ _ _ => k
  | .tomb k => k

inductive VolLookup where
  | hit (v : Val) (seq : Seqno)
  | deleted
  | miss
  deriving DecidableEq, Repr

def probeSingle (e : VolEntry) (k : Key) : VolLookup :=
  match e with
  | .live ek v seq _ => if ek = k then .hit v seq else .miss
  | .reinsert ek v seq _ _ => if ek = k then .hit v seq else .miss
  | .tomb ek => if ek = k then .deleted else .miss

/-- Probes chronological volatile entries from newest (rightmost, bucket head)
    to oldest (leftmost). -/
def probeEntriesRev : List VolEntry → Key → VolLookup
  | [], _ => .miss
  | e :: rest, k =>
      match probeEntriesRev rest k with
      | .miss => probeSingle e k
      | found => found

structure VolBuffer where
  regionId : RegionId
  regionGen : Nat
  entries : List VolEntry
  publishedCut : Nat
  flushedCut : Nat
  deriving DecidableEq, Repr

def VolBuffer.empty (r : RegionId) (gen : Nat) : VolBuffer :=
  { regionId := r, regionGen := gen, entries := [], publishedCut := 0, flushedCut := 0 }

def probeBuffer (buf : VolBuffer) (k : Key) : VolLookup :=
  probeEntriesRev (buf.entries.drop buf.flushedCut) k

def bufHasUnflushed (buf : VolBuffer) (k : Key) : Bool :=
  (buf.entries.drop buf.flushedCut).any (fun e => e.key == k)

structure ShardStage where
  active : VolBuffer
  flushing : Option VolBuffer
  nextOffset : Nat
  deriving DecidableEq, Repr

def shardHasUnflushed (sh : ShardStage) (k : Key) : Bool :=
  bufHasUnflushed sh.active k ||
  match sh.flushing with
  | some fb => bufHasUnflushed fb k
  | none => false

structure IdxEntry where
  loc : Loc
  seen : Bool
  hot : Bool
  deriving DecidableEq, Repr

structure DiskRecord where
  regionGen : Nat
  key : Key
  val : Val
  seq : Seqno
  crcValid : Bool
  deriving DecidableEq, Repr

structure State where
  nextSeq : Seqno
  l1 : Key → Option L1Entry
  shards : ShardId → ShardStage
  idx : Key → Option IdxEntry
  regionGen : RegionId → Nat
  disk : Loc → Option DiskRecord

def initState (cfg : Config) : State :=
  { nextSeq := cfg.numShards + 1
    l1 := fun _ => none
    shards := fun s =>
      { active := VolBuffer.empty s (if s < cfg.numShards then s + 1 else 1)
        flushing := none
        nextOffset := 0 }
    idx := fun _ => none
    regionGen := fun r => if r < cfg.numShards then r + 1 else 0
    disk := fun _ => none }

def l1Publish (l1 : Key → Option L1Entry) (k : Key) (v : Val) (seq : Seqno) :
    Key → Option L1Entry :=
  fun k' =>
    if k' = k then
      match l1 k with
      | some cur => if seq ≤ cur.seq then some cur else some { val := v, seq := seq }
      | none => some { val := v, seq := seq }
    else
      l1 k'

def l1Promote (l1 : Key → Option L1Entry) (k : Key) (v : Val) (seq : Seqno) :
    Key → Option L1Entry :=
  fun k' =>
    if k' = k then
      match l1 k with
      | some cur => if seq ≤ cur.seq then some cur else some { val := v, seq := seq }
      | none => some { val := v, seq := seq }
    else
      l1 k'

def l1Delete (l1 : Key → Option L1Entry) (k : Key) (seq : Seqno) :
    Key → Option L1Entry :=
  fun k' =>
    if k' = k then
      match l1 k with
      | some cur => if cur.seq ≤ seq then none else some cur
      | none => none
    else
      l1 k'

def l1Evict (l1 : Key → Option L1Entry) (k : Key) : Key → Option L1Entry :=
  fun k' => if k' = k then none else l1 k'

def idxUpsert (idx : Key → Option IdxEntry) (k : Key) (loc : Loc) :
    Key → Option IdxEntry :=
  fun k' => if k' = k then some { loc := loc, seen := false, hot := false } else idx k'

def idxDelete (idx : Key → Option IdxEntry) (k : Key) :
    Key → Option IdxEntry :=
  fun k' => if k' = k then none else idx k'

def idxContainsExact (idx : Key → Option IdxEntry) (k : Key) (loc : Loc) : Bool :=
  match idx k with
  | some ie => decide (ie.loc = loc)
  | none => false

def idxRemoveIfMatch (idx : Key → Option IdxEntry) (k : Key) (oldLoc : Loc) :
    Key → Option IdxEntry :=
  fun k' =>
    if k' = k then
      match idx k with
      | some ie => if ie.loc = oldLoc then none else some ie
      | none => none
    else
      idx k'

def idxReplaceIfMatch (idx : Key → Option IdxEntry) (k : Key) (oldLoc newLoc : Loc) :
    Key → Option IdxEntry :=
  fun k' =>
    if k' = k then
      match idx k with
      | some ie =>
          if ie.loc = oldLoc then some { loc := newLoc, seen := false, hot := false }
          else some ie
      | none => none
    else
      idx k'

def idxTouch (idx : Key → Option IdxEntry) (k : Key) :
    Key → Option IdxEntry :=
  fun k' =>
    if k' = k then
      match idx k with
      | some ie =>
          if ie.hot then some ie
          else if ie.seen then some { ie with hot := true }
          else some { ie with seen := true }
      | none => none
    else
      idx k'

def applyVolEntryToIdx (idx : Key → Option IdxEntry) (e : VolEntry) :
    Key → Option IdxEntry :=
  match e with
  | .live k _ _ loc => idxUpsert idx k loc
  | .reinsert k _ _ prevLoc loc => idxReplaceIfMatch idx k prevLoc loc
  | .tomb k => idxDelete idx k

def readDiskWithGen (disk : Loc → Option DiskRecord) (snapGen : Nat) (k : Key) (loc : Loc) :
    Option (Val × Seqno) :=
  if snapGen = 0 then
    none
  else
    match disk loc with
    | some record =>
        if record.regionGen = snapGen ∧ record.key = k ∧ record.crcValid = true then
          some (record.val, record.seq)
        else
          none
    | none => none

def readDiskValidated (st : State) (k : Key) (loc : Loc) : Option (Val × Seqno) :=
  readDiskWithGen st.disk (st.regionGen loc.regionId) k loc

@[simp]
theorem readDiskValidated_mk
    (ns : Seqno) (l1 : Key → Option L1Entry) (shards : ShardId → ShardStage)
    (idx : Key → Option IdxEntry) (rg : RegionId → Nat) (disk : Loc → Option DiskRecord)
    (k : Key) (loc : Loc) :
    readDiskValidated { nextSeq := ns, l1 := l1, shards := shards, idx := idx, regionGen := rg, disk := disk } k loc =
    readDiskWithGen disk (rg loc.regionId) k loc := rfl

def evalIndexRead (st : State) (k : Key) : Option (Val × Seqno) :=
  match st.idx k with
  | some ie => readDiskValidated st k ie.loc
  | none => none

def evalFlushingAndIndex (st : State) (flushing : Option VolBuffer) (k : Key) :
    Option (Val × Seqno) :=
  match flushing with
  | some fb =>
      match probeBuffer fb k with
      | .hit v seq => some (v, seq)
      | .deleted => none
      | .miss => evalIndexRead st k
  | none => evalIndexRead st k

/-- Four-level read evaluation:
    1. L1 seqno-guarded resident map
    2. Canonical shard `active` volatile MemTable
    3. Canonical shard `flushing` volatile MemTable
    4. `RegionIndex` + generation/key/CRC-validated disk read -/
def evalGet (cfg : Config) (st : State) (k : Key) : Option (Val × Seqno) :=
  match st.l1 k with
  | some e => some (e.val, e.seq)
  | none =>
      match probeBuffer (st.shards (appendShard cfg k)).active k with
      | .hit v seq => some (v, seq)
      | .deleted => none
      | .miss => evalFlushingAndIndex st (st.shards (appendShard cfg k)).flushing k

inductive Event where
  | put (k : Key) (v : Val)
  | putL2 (k : Key) (v : Val)
  | delete (k : Key) (indexContended : Bool)
  | getPromote (k : Key) (promoteL1 : Bool) (touchHeat : Bool)
  | l1Evict (k : Key)
  | cuckooEvict (k : Key)
  | rotateSealToFlushing (s : ShardId) (newRegion : RegionId)
  | publishFlushingStep (s : ShardId)
  | advanceFlushingCutStep (s : ShardId)
  | clearFlushing (s : ShardId)
  | publishActiveStep (s : ShardId)
  | advanceActiveCutStep (s : ShardId)
  | guardedReinsert (k : Key) (v : Val) (origSeq : Seqno) (prevLoc : Loc)
  | reclaimColdEvict (k : Key) (loc : Loc)
  | completeReclaim (r : RegionId)
  deriving DecidableEq, Repr

def writeDisk (disk : Loc → Option DiskRecord) (loc : Loc) (record : DiskRecord) :
    Loc → Option DiskRecord :=
  fun loc' => if loc' = loc then some record else disk loc'

@[simp]
theorem writeDisk_self (disk : Loc → Option DiskRecord) (loc : Loc) (record : DiskRecord) :
    writeDisk disk loc record loc = some record := by
  simp [writeDisk]

@[simp]
theorem writeDisk_ne (disk : Loc → Option DiskRecord) {loc loc' : Loc} (record : DiskRecord)
    (hne : loc' ≠ loc) :
    writeDisk disk loc record loc' = disk loc' := by
  simp [writeDisk, hne]

def updateShard (shards : ShardId → ShardStage) (s : ShardId) (sh : ShardStage) :
    ShardId → ShardStage :=
  fun s' => if s' = s then sh else shards s'

@[simp]
theorem updateShard_self (shards : ShardId → ShardStage) (s : ShardId) (sh : ShardStage) :
    updateShard shards s sh s = sh := by
  simp [updateShard]

@[simp]
theorem updateShard_ne (shards : ShardId → ShardStage) {s s' : ShardId} (sh : ShardStage)
    (hne : s' ≠ s) :
    updateShard shards s sh s' = shards s' := by
  simp [updateShard, hne]

def updateGen (gens : RegionId → Nat) (r : RegionId) (g : Nat) : RegionId → Nat :=
  fun r' => if r' = r then g else gens r'

@[simp]
theorem updateGen_self (gens : RegionId → Nat) (r : RegionId) (g : Nat) :
    updateGen gens r g r = g := by
  simp [updateGen]

@[simp]
theorem updateGen_ne (gens : RegionId → Nat) {r r' : RegionId} (g : Nat) (hne : r' ≠ r) :
    updateGen gens r g r' = gens r' := by
  simp [updateGen, hne]

/-- Small-step operational semantics of `Cache2Protocol` (with `GuardedCanonicalReinsert`
    and `NotNeeded` contended-partition tombstone fallback). -/
def step (cfg : Config) (st : State) (ev : Event) : Option State :=
  match ev with
  | .put k v =>
      let s := appendShard cfg k
      let sh := st.shards s
      let seq := st.nextSeq
      let loc : Loc := { regionId := sh.active.regionId, offset := sh.nextOffset, sizeClass := 1 }
      let record : DiskRecord :=
        { regionGen := sh.active.regionGen, key := k, val := v, seq := seq, crcValid := true }
      let act' : VolBuffer :=
        { sh.active with entries := sh.active.entries ++ [.live k v seq loc] }
      let sh' : ShardStage := { sh with active := act', nextOffset := sh.nextOffset + 32 }
      some
        { st with
          nextSeq := seq + 1
          l1 := l1Publish st.l1 k v seq
          shards := updateShard st.shards s sh'
          disk := writeDisk st.disk loc record }
  | .putL2 k v =>
      let s := appendShard cfg k
      let sh := st.shards s
      let seq := st.nextSeq
      let loc : Loc := { regionId := sh.active.regionId, offset := sh.nextOffset, sizeClass := 1 }
      let record : DiskRecord :=
        { regionGen := sh.active.regionGen, key := k, val := v, seq := seq, crcValid := true }
      let act' : VolBuffer :=
        { sh.active with entries := sh.active.entries ++ [.live k v seq loc] }
      let sh' : ShardStage := { sh with active := act', nextOffset := sh.nextOffset + 32 }
      some
        { st with
          nextSeq := seq + 1
          l1 := l1Delete st.l1 k seq
          shards := updateShard st.shards s sh'
          disk := writeDisk st.disk loc record }
  | .delete k indexContended =>
      let s := appendShard cfg k
      let sh := st.shards s
      let seq := st.nextSeq
      let hasVolatileWork :=
        decide (sh.active.flushedCut < sh.active.entries.length) || sh.flushing.isSome
      if hasVolatileWork || indexContended then
        let act' : VolBuffer := { sh.active with entries := sh.active.entries ++ [.tomb k] }
        let sh' : ShardStage := { sh with active := act' }
        let idx' := if indexContended then st.idx else idxDelete st.idx k
        some
          { st with
            nextSeq := seq + 1
            l1 := l1Delete st.l1 k seq
            shards := updateShard st.shards s sh'
            idx := idx' }
      else
        some
          { st with
            nextSeq := seq + 1
            l1 := l1Delete st.l1 k seq
            idx := idxDelete st.idx k }
  | .getPromote k promoteL1 touchHeat =>
      let res := evalGet cfg st k
      let idx' := if touchHeat then idxTouch st.idx k else st.idx
      let l1' :=
        if promoteL1 then
          match st.l1 k, res with
          | none, some (v, seq) => l1Promote st.l1 k v seq
          | _, _ => st.l1
        else
          st.l1
      some { st with l1 := l1', idx := idx' }
  | .l1Evict k =>
      some { st with l1 := l1Evict st.l1 k }
  | .cuckooEvict k =>
      some { st with idx := idxDelete st.idx k }
  | .rotateSealToFlushing s newRegion =>
      let sh := st.shards s
      if sh.flushing.isSome then
        none
      else if sh.active.flushedCut ≠ sh.active.publishedCut then
        none
      else if newRegion = sh.active.regionId then
        none
      else
        let newGen := st.nextSeq
        let sh' : ShardStage :=
          { active := VolBuffer.empty newRegion newGen
            flushing := some sh.active
            nextOffset := 0 }
        some
          { st with
            nextSeq := newGen + 1
            shards := updateShard st.shards s sh'
            regionGen := updateGen st.regionGen newRegion newGen }
  | .publishFlushingStep s =>
      let sh := st.shards s
      match sh.flushing with
      | none => none
      | some fb =>
          match fb.entries[fb.publishedCut]? with
          | none => none
          | some e =>
              let fb' : VolBuffer := { fb with publishedCut := fb.publishedCut + 1 }
              let sh' : ShardStage := { sh with flushing := some fb' }
              some
                { st with
                  shards := updateShard st.shards s sh'
                  idx := applyVolEntryToIdx st.idx e }
  | .advanceFlushingCutStep s =>
      let sh := st.shards s
      match sh.flushing with
      | none => none
      | some fb =>
          if fb.flushedCut < fb.publishedCut then
            let fb' : VolBuffer := { fb with flushedCut := fb.flushedCut + 1 }
            let sh' : ShardStage := { sh with flushing := some fb' }
            some { st with shards := updateShard st.shards s sh' }
          else
            none
  | .clearFlushing s =>
      let sh := st.shards s
      match sh.flushing with
      | none => none
      | some fb =>
          if fb.flushedCut = fb.entries.length ∧ fb.publishedCut = fb.entries.length then
            let sh' : ShardStage := { sh with flushing := none }
            some { st with shards := updateShard st.shards s sh' }
          else
            none
  | .publishActiveStep s =>
      let sh := st.shards s
      if sh.flushing.isSome then
        none
      else
        match sh.active.entries[sh.active.publishedCut]? with
        | none => none
        | some e =>
            let act' : VolBuffer := { sh.active with publishedCut := sh.active.publishedCut + 1 }
            let sh' : ShardStage := { sh with active := act' }
            some
              { st with
                shards := updateShard st.shards s sh'
                idx := applyVolEntryToIdx st.idx e }
  | .advanceActiveCutStep s =>
      let sh := st.shards s
      if sh.active.flushedCut < sh.active.publishedCut then
        let act' : VolBuffer := { sh.active with flushedCut := sh.active.flushedCut + 1 }
        let sh' : ShardStage := { sh with active := act' }
        some { st with shards := updateShard st.shards s sh' }
      else
        none
  | .guardedReinsert k v origSeq prevLoc =>
      if readDiskValidated st k prevLoc ≠ some (v, origSeq) then
        none
      else
        let s := appendShard cfg k
        let sh := st.shards s
        let gReinsert := (!shardHasUnflushed sh k) && idxContainsExact st.idx k prevLoc
        if gReinsert then
          let loc : Loc :=
            { regionId := sh.active.regionId, offset := sh.nextOffset, sizeClass := 1 }
          let record : DiskRecord :=
            { regionGen := sh.active.regionGen
              key := k
              val := v
              seq := origSeq
              crcValid := true }
          let act' : VolBuffer :=
            { sh.active with entries := sh.active.entries ++ [.reinsert k v origSeq prevLoc loc] }
          let sh' : ShardStage := { sh with active := act', nextOffset := sh.nextOffset + 32 }
          some
            { st with
              shards := updateShard st.shards s sh'
              disk := writeDisk st.disk loc record }
        else
          some
            { st with
              idx := idxRemoveIfMatch st.idx k prevLoc }
  | .reclaimColdEvict k loc =>
      match st.idx k with
      | some ie =>
          if ie.loc = loc ∧ ie.hot = false then
            some { st with idx := idxRemoveIfMatch st.idx k loc }
          else
            none
      | none => none
  | .completeReclaim r =>
      some { st with regionGen := updateGen st.regionGen r 0 }

def runSteps (cfg : Config) : State → List Event → Option State
  | st, [] => some st
  | st, ev :: rest =>
      match step cfg st ev with
      | some st' => runSteps cfg st' rest
      | none => none

/-! ### Algebraic Lemmas on Volatile Reverse-Bucket Probing -/

theorem probeSingle_ne {e : VolEntry} {k : Key} (hne : e.key ≠ k) :
    probeSingle e k = .miss := by
  cases e <;> simp [VolEntry.key, probeSingle] at hne ⊢ <;> exact hne

theorem probeSingle_eq_deleted_iff {e : VolEntry} {k : Key} :
    probeSingle e k = .deleted ↔ e = .tomb k := by
  cases e with
  | live ek _ _ _ => by_cases h : ek = k <;> simp [probeSingle, h]
  | reinsert ek _ _ _ _ => by_cases h : ek = k <;> simp [probeSingle, h]
  | tomb ek =>
      by_cases h : ek = k
      · subst h; simp [probeSingle]
      · simp [probeSingle, h]

theorem probeEntriesRev_append (xs ys : List VolEntry) (k : Key) :
    probeEntriesRev (xs ++ ys) k =
      match probeEntriesRev ys k with
      | .miss => probeEntriesRev xs k
      | found => found := by
  induction xs with
  | nil =>
      simp [probeEntriesRev]
      cases probeEntriesRev ys k <;> rfl
  | cons e rest ih =>
      simp only [List.cons_append, probeEntriesRev, ih]
      cases probeEntriesRev ys k <;> simp

theorem probeEntriesRev_miss_iff (xs : List VolEntry) (k : Key) :
    probeEntriesRev xs k = .miss ↔ ∀ e ∈ xs, e.key ≠ k := by
  induction xs with
  | nil =>
      simp [probeEntriesRev]
  | cons e rest ih =>
      simp only [probeEntriesRev, List.mem_cons]
      cases hrest : probeEntriesRev rest k with
      | miss =>
          rw [ih] at hrest
          constructor
          · intro he x hx
            rcases hx with rfl | hx_rest
            · cases x <;> simp [probeSingle, VolEntry.key] at he ⊢ <;> exact he
            · exact hrest x hx_rest
          · intro hall
            exact probeSingle_ne (hall e (Or.inl rfl))
      | hit v seq =>
          constructor
          · intro h; cases h
          · intro hall
            have : probeEntriesRev rest k = .miss := ih.mpr (fun x hx => hall x (Or.inr hx))
            rw [this] at hrest
            cases hrest
      | deleted =>
          constructor
          · intro h; cases h
          · intro hall
            have : probeEntriesRev rest k = .miss := ih.mpr (fun x hx => hall x (Or.inr hx))
            rw [this] at hrest
            cases hrest

theorem any_key_eq_false_iff_probe_miss (xs : List VolEntry) (k : Key) :
    xs.any (fun e => e.key == k) = false ↔ probeEntriesRev xs k = .miss := by
  rw [probeEntriesRev_miss_iff]
  induction xs with
  | nil => simp
  | cons e rest ih =>
      simp [List.any_cons, ih]

theorem probeEntriesRev_drop_eq_self_or_miss (xs : List VolEntry) (d : Nat) (k : Key) :
    probeEntriesRev (xs.drop d) k = probeEntriesRev xs k ∨
    probeEntriesRev (xs.drop d) k = .miss := by
  induction xs generalizing d with
  | nil =>
      right; simp [probeEntriesRev]
  | cons e rest ih =>
      cases d with
      | zero =>
          left; rfl
      | succ d' =>
          simp only [List.drop_succ_cons, probeEntriesRev]
          cases hrest : probeEntriesRev rest k with
          | miss =>
              right
              have hall := (probeEntriesRev_miss_iff rest k).mp hrest
              apply (probeEntriesRev_miss_iff (rest.drop d') k).mpr
              intro x hx
              exact hall x (List.mem_of_mem_drop hx)
          | hit v seq =>
              rcases ih d' with hsame | hmiss
              · left; rw [hsame, hrest]
              · right; exact hmiss
          | deleted =>
              rcases ih d' with hsame | hmiss
              · left; rw [hsame, hrest]
              · right; exact hmiss

theorem list_drop_eq_getElem_cons {α : Type} (xs : List α) (i : Nat) (x : α)
    (h : xs[i]? = some x) :
    xs.drop i = x :: xs.drop (i + 1) := by
  induction xs generalizing i with
  | nil =>
      simp at h
  | cons a rest ih =>
      cases i with
      | zero =>
          simp at h
          subst h
          rfl
      | succ i' =>
          simp at h ⊢
          exact ih i' h

theorem list_drop_split_at {α : Type} (xs : List α) {c p : Nat} (hcp : c ≤ p) :
    xs.drop c = (xs.take p).drop c ++ xs.drop p := by
  induction xs generalizing c p with
  | nil =>
      simp
  | cons a rest ih =>
      cases p with
      | zero =>
          have hc0 : c = 0 := by omega
          subst hc0
          simp
      | succ p' =>
          cases c with
          | zero =>
              simp [List.take_append_drop]
          | succ c' =>
              simp only [List.drop_succ_cons, List.take_succ_cons]
              exact ih (by omega)

theorem applyVolEntryToIdx_other {idx : Key → Option IdxEntry} {e : VolEntry} {k : Key}
    (hne : e.key ≠ k) :
    applyVolEntryToIdx idx e k = idx k := by
  cases e <;> simp [VolEntry.key] at hne <;>
    simp [applyVolEntryToIdx, idxUpsert, idxReplaceIfMatch, idxDelete, Ne.symm hne]

/-! ### Reusable Structural Invariants (`ShardCutsWf` & `CanonicalRoutingWf`) -/

structure ShardCutsWf (sh : ShardStage) : Prop where
  act_flush_le_pub : sh.active.flushedCut ≤ sh.active.publishedCut
  act_pub_le_len : sh.active.publishedCut ≤ sh.active.entries.length
  act_zero_while_flushing : sh.flushing.isSome = true →
    sh.active.publishedCut = 0 ∧ sh.active.flushedCut = 0
  flushing_cuts : ∀ fb, sh.flushing = some fb →
    fb.flushedCut ≤ fb.publishedCut ∧ fb.publishedCut ≤ fb.entries.length

theorem shardCutsWf_append_active {sh : ShardStage} (e : VolEntry) (nextOff : Nat)
    (hwf : ShardCutsWf sh) :
    ShardCutsWf
      { sh with
        active := { sh.active with entries := sh.active.entries ++ [e] }
        nextOffset := nextOff } := by
  refine
    { act_flush_le_pub := hwf.act_flush_le_pub
      act_pub_le_len := by
        dsimp
        rw [List.length_append]
        have := hwf.act_pub_le_len
        simp; omega
      act_zero_while_flushing := hwf.act_zero_while_flushing
      flushing_cuts := hwf.flushing_cuts }

theorem shardCutsWf_step
    {cfg : Config} {st st' : State} {s : ShardId} {ev : Event}
    (hwf : ShardCutsWf (st.shards s))
    (hstep : step cfg st ev = some st') :
    ShardCutsWf (st'.shards s) := by
  cases ev with
  | put k' v' =>
      simp only [step] at hstep; cases hstep
      by_cases hs : s = appendShard cfg k'
      · subst hs; simp only [updateShard_self]; exact shardCutsWf_append_active _ _ hwf
      · simpa [updateShard_ne _ _ hs] using hwf
  | putL2 k' v' =>
      simp only [step] at hstep; cases hstep
      by_cases hs : s = appendShard cfg k'
      · subst hs; simp only [updateShard_self]; exact shardCutsWf_append_active _ _ hwf
      · simpa [updateShard_ne _ _ hs] using hwf
  | delete k' contended =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
        by_cases hs : s = appendShard cfg k'
        · subst hs; simp only [updateShard_self]; exact shardCutsWf_append_active _ _ hwf
        · simpa [updateShard_ne _ _ hs] using hwf
      · cases hstep; exact hwf
  | getPromote _ _ _ =>
      simp only [step] at hstep; cases hstep; exact hwf
  | l1Evict _ =>
      simp only [step] at hstep; cases hstep; exact hwf
  | cuckooEvict _ =>
      simp only [step] at hstep; cases hstep; exact hwf
  | rotateSealToFlushing s0 newRegion =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      cases hstep
      by_cases hs : s = s0
      · subst hs
        simp only [updateShard_self]
        refine
          { act_flush_le_pub := by simp [VolBuffer.empty]
            act_pub_le_len := by simp [VolBuffer.empty]
            act_zero_while_flushing := by simp [VolBuffer.empty]
            flushing_cuts := ?_ }
        intro fb hfb
        injection hfb with hfb_eq; subst hfb_eq
        exact ⟨hwf.act_flush_le_pub, hwf.act_pub_le_len⟩
      · simpa [updateShard_ne _ _ hs] using hwf
  | publishFlushingStep s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          cases hget : fb.entries[fb.publishedCut]? with
          | none => simp [hget] at hstep
          | some e =>
              simp only [hget] at hstep; cases hstep
              by_cases hs : s = s0
              · subst hs
                simp only [updateShard_self]
                have hfb_cuts := hwf.flushing_cuts fb hfl
                have hact_zero := hwf.act_zero_while_flushing (by simp [hfl])
                have hlt : fb.publishedCut < fb.entries.length :=
                  (List.getElem?_eq_some_iff.mp hget).1
                refine
                  { act_flush_le_pub := hwf.act_flush_le_pub
                    act_pub_le_len := hwf.act_pub_le_len
                    act_zero_while_flushing := fun _ => hact_zero
                    flushing_cuts := ?_ }
                intro fb' hfb'
                injection hfb' with hfb'_eq; subst hfb'_eq
                dsimp; omega
              · simpa [updateShard_ne _ _ hs] using hwf
  | advanceFlushingCutStep s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · rename_i hlt
            cases hstep
            by_cases hs : s = s0
            · subst hs
              simp only [updateShard_self]
              have hfb_cuts := hwf.flushing_cuts fb hfl
              have hact_zero := hwf.act_zero_while_flushing (by simp [hfl])
              refine
                { act_flush_le_pub := hwf.act_flush_le_pub
                  act_pub_le_len := hwf.act_pub_le_len
                  act_zero_while_flushing := fun _ => hact_zero
                  flushing_cuts := ?_ }
              intro fb' hfb'
              injection hfb' with hfb'_eq; subst hfb'_eq
              dsimp; omega
            · simpa [updateShard_ne _ _ hs] using hwf
          · cases hstep
  | clearFlushing s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · cases hstep
            by_cases hs : s = s0
            · subst hs
              simp only [updateShard_self]
              exact
                { act_flush_le_pub := hwf.act_flush_le_pub
                  act_pub_le_len := hwf.act_pub_le_len
                  act_zero_while_flushing := by simp
                  flushing_cuts := by simp }
            · simpa [updateShard_ne _ _ hs] using hwf
          · cases hstep
  | publishActiveStep s0 =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      rename_i hfl_none
      cases hget : (st.shards s0).active.entries[(st.shards s0).active.publishedCut]? with
      | none => simp [hget] at hstep
      | some e =>
          simp only [hget] at hstep; cases hstep
          by_cases hs : s = s0
          · subst hs
            simp only [updateShard_self]
            have hfl_eq : (st.shards s).flushing = none := by
              cases h : (st.shards s).flushing <;> simp [h] at hfl_none ⊢
            have hlt : (st.shards s).active.publishedCut <
                (st.shards s).active.entries.length :=
              (List.getElem?_eq_some_iff.mp hget).1
            exact
              { act_flush_le_pub := by dsimp; have := hwf.act_flush_le_pub; omega
                act_pub_le_len := by dsimp; omega
                act_zero_while_flushing := by simp [hfl_eq]
                flushing_cuts := by simp [hfl_eq] }
          · simpa [updateShard_ne _ _ hs] using hwf
  | advanceActiveCutStep s0 =>
      simp only [step] at hstep
      split at hstep
      · rename_i hlt
        cases hstep
        by_cases hs : s = s0
        · subst hs
          simp only [updateShard_self]
          have hfl_eq : (st.shards s).flushing = none := by
            cases h : (st.shards s).flushing with
            | none => rfl
            | some _ =>
                have hz := hwf.act_zero_while_flushing (by simp [h])
                omega
          exact
            { act_flush_le_pub := by dsimp; omega
              act_pub_le_len := hwf.act_pub_le_len
              act_zero_while_flushing := by simp [hfl_eq]
              flushing_cuts := by simp [hfl_eq] }
        · simpa [updateShard_ne _ _ hs] using hwf
      · cases hstep
  | guardedReinsert k' v' origSeq prevLoc =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      split at hstep
      · cases hstep
        by_cases hs : s = appendShard cfg k'
        · subst hs; simp only [updateShard_self]; exact shardCutsWf_append_active _ _ hwf
        · simpa [updateShard_ne _ _ hs] using hwf
      · cases hstep; exact hwf
  | reclaimColdEvict k' _ =>
      simp only [step] at hstep
      cases h : st.idx k' with
      | none => simp [h] at hstep
      | some _ =>
          simp only [h] at hstep
          split at hstep
          · cases hstep; exact hwf
          · cases hstep
  | completeReclaim _ =>
      simp only [step] at hstep; cases hstep; exact hwf

/-- Canonical shard routing invariant: entries for `k` reside exclusively in
    `appendShard cfg k`'s `active` or `flushing` volatile MemTables. -/
def CanonicalRoutingWf (cfg : Config) (shards : ShardId → ShardStage) (k : Key) : Prop :=
  ∀ s', s' ≠ appendShard cfg k →
    (∀ e ∈ (shards s').active.entries, e.key ≠ k) ∧
    (∀ fb, (shards s').flushing = some fb → ∀ e ∈ fb.entries, e.key ≠ k)

theorem canonicalRoutingWf_step
    {cfg : Config} {st st' : State} {k : Key} {ev : Event}
    (hwf : CanonicalRoutingWf cfg st.shards k)
    (hstep : step cfg st ev = some st') :
    CanonicalRoutingWf cfg st'.shards k := by
  intro s' hs'
  cases ev with
  | put k' v' =>
      simp only [step] at hstep; cases hstep
      by_cases heq : s' = appendShard cfg k'
      · have hk' : k' ≠ k := by intro h; subst h; exact hs' heq
        subst heq
        have hprev := hwf _ hs'
        simp only [updateShard_self]
        refine ⟨?_, hprev.2⟩
        intro e he
        rcases List.mem_append.mp he with he1 | he2
        · exact hprev.1 e he1
        · simp at he2; subst he2; exact hk'
      · simpa [updateShard_ne _ _ heq] using hwf s' hs'
  | putL2 k' v' =>
      simp only [step] at hstep; cases hstep
      by_cases heq : s' = appendShard cfg k'
      · have hk' : k' ≠ k := by intro h; subst h; exact hs' heq
        subst heq
        have hprev := hwf _ hs'
        simp only [updateShard_self]
        refine ⟨?_, hprev.2⟩
        intro e he
        rcases List.mem_append.mp he with he1 | he2
        · exact hprev.1 e he1
        · simp at he2; subst he2; exact hk'
      · simpa [updateShard_ne _ _ heq] using hwf s' hs'
  | delete k' contended =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
        by_cases heq : s' = appendShard cfg k'
        · have hk' : k' ≠ k := by intro h; subst h; exact hs' heq
          subst heq
          have hprev := hwf _ hs'
          simp only [updateShard_self]
          refine ⟨?_, hprev.2⟩
          intro e he
          rcases List.mem_append.mp he with he1 | he2
          · exact hprev.1 e he1
          · simp at he2; subst he2; exact hk'
        · simpa [updateShard_ne _ _ heq] using hwf s' hs'
      · cases hstep; exact hwf s' hs'
  | getPromote _ _ _ =>
      simp only [step] at hstep; cases hstep; exact hwf s' hs'
  | l1Evict _ =>
      simp only [step] at hstep; cases hstep; exact hwf s' hs'
  | cuckooEvict _ =>
      simp only [step] at hstep; cases hstep; exact hwf s' hs'
  | rotateSealToFlushing s0 newRegion =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      cases hstep
      by_cases heq : s' = s0
      · subst heq
        have hprev := hwf s' hs'
        simp only [updateShard_self]
        refine ⟨by intro e he; simp [VolBuffer.empty] at he, ?_⟩
        intro fb hfb
        injection hfb with hfb_eq; subst hfb_eq
        exact hprev.1
      · simpa [updateShard_ne _ _ heq] using hwf s' hs'
  | publishFlushingStep s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          cases hget : fb.entries[fb.publishedCut]? with
          | none => simp [hget] at hstep
          | some _ =>
              simp only [hget] at hstep; cases hstep
              by_cases heq : s' = s0
              · subst heq
                have hprev := hwf s' hs'
                simp only [updateShard_self]
                refine ⟨hprev.1, ?_⟩
                intro fb' hfb'
                injection hfb' with hfb'_eq; subst hfb'_eq
                exact hprev.2 fb hfl
              · simpa [updateShard_ne _ _ heq] using hwf s' hs'
  | advanceFlushingCutStep s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · cases hstep
            by_cases heq : s' = s0
            · subst heq
              have hprev := hwf s' hs'
              simp only [updateShard_self]
              refine ⟨hprev.1, ?_⟩
              intro fb' hfb'
              injection hfb' with hfb'_eq; subst hfb'_eq
              exact hprev.2 fb hfl
            · simpa [updateShard_ne _ _ heq] using hwf s' hs'
          · cases hstep
  | clearFlushing s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · cases hstep
            by_cases heq : s' = s0
            · subst heq
              have hprev := hwf s' hs'
              simp only [updateShard_self]
              exact ⟨hprev.1, by intro fb' hfb'; cases hfb'⟩
            · simpa [updateShard_ne _ _ heq] using hwf s' hs'
          · cases hstep
  | publishActiveStep s0 =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      cases hget : (st.shards s0).active.entries[(st.shards s0).active.publishedCut]? with
      | none => simp [hget] at hstep
      | some _ =>
          simp only [hget] at hstep; cases hstep
          by_cases heq : s' = s0
          · subst heq
            have hprev := hwf s' hs'
            simp only [updateShard_self]
            exact ⟨hprev.1, hprev.2⟩
          · simpa [updateShard_ne _ _ heq] using hwf s' hs'
  | advanceActiveCutStep s0 =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
        by_cases heq : s' = s0
        · subst heq
          have hprev := hwf s' hs'
          simp only [updateShard_self]
          exact ⟨hprev.1, hprev.2⟩
        · simpa [updateShard_ne _ _ heq] using hwf s' hs'
      · cases hstep
  | guardedReinsert k' v' origSeq prevLoc =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      split at hstep
      · cases hstep
        by_cases heq : s' = appendShard cfg k'
        · have hk' : k' ≠ k := by intro h; subst h; exact hs' heq
          subst heq
          have hprev := hwf _ hs'
          simp only [updateShard_self]
          refine ⟨?_, hprev.2⟩
          intro e he
          rcases List.mem_append.mp he with he1 | he2
          · exact hprev.1 e he1
          · simp at he2; subst he2; exact hk'
        · simpa [updateShard_ne _ _ heq] using hwf s' hs'
      · cases hstep; exact hwf s' hs'
  | reclaimColdEvict k' _ =>
      simp only [step] at hstep
      cases h : st.idx k' with
      | none => simp [h] at hstep
      | some _ =>
          simp only [h] at hstep
          split at hstep
          · cases hstep; exact hwf s' hs'
          · cases hstep
  | completeReclaim _ =>
      simp only [step] at hstep; cases hstep; exact hwf s' hs'

/-! ### Theorem C2: Zero Read Hole Across Seal, Batch Publish, and Cutoff Advance -/

structure LiveAcrossFlushInv (cfg : Config) (st : State) (k : Key) (v : Val) (seq : Seqno) : Prop where
  l1_ok : ∀ e, st.l1 k = some e → e.val = v ∧ e.seq = seq
  cuts : ShardCutsWf (st.shards (appendShard cfg k))
  act_entries :
    ∀ e ∈ (st.shards (appendShard cfg k)).active.entries, e.key = k →
      ∃ loc, e = .live k v seq loc ∧ readDiskValidated st k loc = some (v, seq)
  flush_entries :
    ∀ fb, (st.shards (appendShard cfg k)).flushing = some fb →
      ∀ e ∈ fb.entries, e.key = k →
        ∃ loc, e = .live k v seq loc ∧ readDiskValidated st k loc = some (v, seq)
  witness_live :
    (st.l1 k = some { val := v, seq := seq }) ∨
    (probeEntriesRev ((st.shards (appendShard cfg k)).active.entries.drop
      (st.shards (appendShard cfg k)).active.publishedCut) k = .hit v seq) ∨
    (∃ fb, (st.shards (appendShard cfg k)).flushing = some fb ∧
      probeEntriesRev (fb.entries.drop fb.publishedCut) k = .hit v seq) ∨
    (∃ ie, st.idx k = some ie ∧ readDiskValidated st k ie.loc = some (v, seq))

theorem probe_of_consistent_entries
    {xs : List VolEntry} {k : Key} {v : Val} {seq : Seqno} {st : State}
    (hall : ∀ e ∈ xs, e.key = k →
      ∃ loc, e = .live k v seq loc ∧ readDiskValidated st k loc = some (v, seq)) :
    probeEntriesRev xs k = .hit v seq ∨ probeEntriesRev xs k = .miss := by
  induction xs with
  | nil =>
      right; rfl
  | cons e rest ih =>
      simp only [probeEntriesRev]
      rcases ih (fun x hx => hall x (List.mem_cons_of_mem e hx)) with hhit | hmiss
      · left; rw [hhit]
      · rw [hmiss]
        by_cases hek : e.key = k
        · rcases hall e (List.mem_cons_self ..) hek with ⟨loc, rfl, _⟩
          left; simp [probeSingle]
        · right; exact probeSingle_ne hek

theorem evalGet_eq_of_liveAcrossFlushInv
    {cfg : Config} {st : State} {k : Key} {v : Val} {seq : Seqno}
    (hinv : LiveAcrossFlushInv cfg st k v seq) :
    evalGet cfg st k = some (v, seq) := by
  unfold evalGet
  cases hl1 : st.l1 k with
  | some e =>
      rcases hinv.l1_ok e hl1 with ⟨rfl, rfl⟩
      rfl
  | none =>
      dsimp
      have hact_consistent :
          ∀ e ∈ (st.shards (appendShard cfg k)).active.entries.drop
              (st.shards (appendShard cfg k)).active.flushedCut, e.key = k →
            ∃ loc, e = .live k v seq loc ∧ readDiskValidated st k loc = some (v, seq) :=
        fun e he => hinv.act_entries e (List.mem_of_mem_drop he)
      rcases probe_of_consistent_entries hact_consistent with hact_hit | hact_miss
      · have hp : probeBuffer (st.shards (appendShard cfg k)).active k = .hit v seq := hact_hit
        rw [hp]
      · have hp : probeBuffer (st.shards (appendShard cfg k)).active k = .miss := hact_miss
        rw [hp]
        have hact_pub_miss :
            probeEntriesRev ((st.shards (appendShard cfg k)).active.entries.drop
              (st.shards (appendShard cfg k)).active.publishedCut) k = .miss := by
          have hsplit := list_drop_split_at (st.shards (appendShard cfg k)).active.entries
            hinv.cuts.act_flush_le_pub
          rw [hsplit, probeEntriesRev_append] at hact_miss
          cases hpub : probeEntriesRev ((st.shards (appendShard cfg k)).active.entries.drop
            (st.shards (appendShard cfg k)).active.publishedCut) k with
          | miss => rfl
          | hit _ _ => rw [hpub] at hact_miss; cases hact_miss
          | deleted => rw [hpub] at hact_miss; cases hact_miss
        unfold evalFlushingAndIndex
        cases hfl : (st.shards (appendShard cfg k)).flushing with
        | some fb =>
            dsimp
            have hfb_consistent :
                ∀ e ∈ fb.entries.drop fb.flushedCut, e.key = k →
                  ∃ loc, e = .live k v seq loc ∧ readDiskValidated st k loc = some (v, seq) :=
              fun e he => hinv.flush_entries fb hfl e (List.mem_of_mem_drop he)
            rcases probe_of_consistent_entries hfb_consistent with hfb_hit | hfb_miss
            · have hp_fb : probeBuffer fb k = .hit v seq := hfb_hit
              rw [hp_fb]
            · have hp_fb : probeBuffer fb k = .miss := hfb_miss
              rw [hp_fb]
              have hfb_cuts := hinv.cuts.flushing_cuts fb hfl
              have hfb_pub_miss :
                  probeEntriesRev (fb.entries.drop fb.publishedCut) k = .miss := by
                have hsplit := list_drop_split_at fb.entries hfb_cuts.1
                rw [hsplit, probeEntriesRev_append] at hfb_miss
                cases hpub : probeEntriesRev (fb.entries.drop fb.publishedCut) k with
                | miss => rfl
                | hit _ _ => rw [hpub] at hfb_miss; cases hfb_miss
                | deleted => rw [hpub] at hfb_miss; cases hfb_miss
              rcases hinv.witness_live with hl1w | hactw | ⟨fb2, hfl2, hfbw⟩ | ⟨ie, hidx, hdisk⟩
              · rw [hl1] at hl1w; cases hl1w
              · rw [hact_pub_miss] at hactw; cases hactw
              · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
                rw [hfb_pub_miss] at hfbw; cases hfbw
              · unfold evalIndexRead; rw [hidx]; exact hdisk
        | none =>
            dsimp
            rcases hinv.witness_live with hl1w | hactw | ⟨fb2, hfl2, _⟩ | ⟨ie, hidx, hdisk⟩
            · rw [hl1] at hl1w; cases hl1w
            · rw [hact_pub_miss] at hactw; cases hactw
            · rw [hfl] at hfl2; cases hfl2
            · unfold evalIndexRead; rw [hidx]; exact hdisk

inductive SealPublishStep (s : ShardId) : Event → Prop where
  | rotate (newRegion : RegionId) : SealPublishStep s (.rotateSealToFlushing s newRegion)
  | pubFlush : SealPublishStep s (.publishFlushingStep s)
  | advFlush : SealPublishStep s (.advanceFlushingCutStep s)
  | clrFlush : SealPublishStep s (.clearFlushing s)
  | pubAct : SealPublishStep s (.publishActiveStep s)
  | advAct : SealPublishStep s (.advanceActiveCutStep s)

/-- **Theorem C2 (`no_read_hole_across_seal_and_publish`)**:
    Every step in the two-buffer seal, index publication, `flushedCut` advance,
    and `flushing` teardown pipeline preserves `LiveAcrossFlushInv` and produces
    zero transient read misses (`evalGet cfg st' k = some (v, seq)`). -/
theorem no_read_hole_across_seal_and_publish
    {cfg : Config} {st st' : State} {k : Key} {v : Val} {seq : Seqno} {ev : Event}
    (hinv : LiveAcrossFlushInv cfg st k v seq)
    (hpipe : SealPublishStep (appendShard cfg k) ev)
    (hstep : step cfg st ev = some st')
    (hno_reuse : ∀ newR, ev = .rotateSealToFlushing (appendShard cfg k) newR →
      (∀ e ∈ (st.shards (appendShard cfg k)).active.entries, e.key = k →
        ∀ loc, e = .live k v seq loc → loc.regionId ≠ newR) ∧
      (∀ ie, st.idx k = some ie → ie.loc.regionId ≠ newR)) :
    LiveAcrossFlushInv cfg st' k v seq ∧ evalGet cfg st' k = some (v, seq) := by
  have hcuts' := shardCutsWf_step hinv.cuts hstep
  suffices hnext : LiveAcrossFlushInv cfg st' k v seq from
    ⟨hnext, evalGet_eq_of_liveAcrossFlushInv hnext⟩
  cases hpipe with
  | rotate newRegion =>
      have hnr := hno_reuse newRegion rfl
      simp only [step] at hstep
      split at hstep; · cases hstep
      rename_i hfl_none
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      cases hstep
      have hfl_eq : (st.shards (appendShard cfg k)).flushing = none := by
        cases h : (st.shards (appendShard cfg k)).flushing <;> simp [h] at hfl_none ⊢
      refine
        { l1_ok := hinv.l1_ok
          cuts := hcuts'
          act_entries := by intro e he; simp [VolBuffer.empty] at he
          flush_entries := ?_
          witness_live := ?_ }
      · intro fb hfb e he hek
        simp only [updateShard_self] at hfb
        injection hfb with hfb_eq; subst hfb_eq
        rcases hinv.act_entries e he hek with ⟨loc, rfl, hdisk⟩
        have hne := hnr.1 _ he rfl loc rfl
        refine ⟨loc, rfl, ?_⟩
        simpa [readDiskValidated, updateGen_ne _ _ hne] using hdisk
      · simp only [updateShard_self, VolBuffer.empty]
        rcases hinv.witness_live with hl1 | hact | ⟨fb, hfl, _⟩ | ⟨ie, hidx, hdisk⟩
        · left; exact hl1
        · right; right; left
          exact ⟨(st.shards (appendShard cfg k)).active, rfl, hact⟩
        · rw [hfl_eq] at hfl; cases hfl
        · right; right; right
          have hne := hnr.2 ie hidx
          refine ⟨ie, hidx, ?_⟩
          simpa [readDiskValidated, updateGen_ne _ _ hne] using hdisk
  | pubFlush =>
      simp only [step] at hstep
      cases hfl : (st.shards (appendShard cfg k)).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          cases hget : fb.entries[fb.publishedCut]? with
          | none => simp [hget] at hstep
          | some e =>
              simp only [hget] at hstep
              cases hstep
              have he_mem : e ∈ fb.entries := List.mem_of_getElem? hget
              have hdrop_eq := list_drop_eq_getElem_cons fb.entries fb.publishedCut e hget
              refine
                { l1_ok := hinv.l1_ok
                  cuts := hcuts'
                  act_entries := by
                    intro x hx hxk
                    simp only [updateShard_self] at hx
                    simpa [readDiskValidated] using hinv.act_entries x hx hxk
                  flush_entries := by
                    intro fb' hfb' x hx hxk
                    simp only [updateShard_self] at hfb'
                    injection hfb' with hfb'_eq; subst hfb'_eq
                    simpa [readDiskValidated] using hinv.flush_entries fb hfl x hx hxk
                  witness_live := ?_ }
              simp only [updateShard_self]
              by_cases hek : e.key = k
              · rcases hinv.flush_entries fb hfl e he_mem hek with ⟨loc, rfl, hdisk⟩
                right; right; right
                exact ⟨{ loc := loc, seen := false, hot := false },
                  by simp [applyVolEntryToIdx, idxUpsert],
                  by simpa [readDiskValidated] using hdisk⟩
              · have hidx_same := applyVolEntryToIdx_other (idx := st.idx) hek
                rcases hinv.witness_live with hl1 | hact | ⟨fb2, hfl2, hfbw⟩ | ⟨ie, hidx, hdisk⟩
                · left; exact hl1
                · right; left; exact hact
                · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
                  rw [hdrop_eq, probeEntriesRev] at hfbw
                  cases hrest : probeEntriesRev (fb.entries.drop (fb.publishedCut + 1)) k with
                  | miss =>
                      rw [hrest, probeSingle_ne hek] at hfbw; cases hfbw
                  | hit v' seq' =>
                      rw [hrest] at hfbw
                      injection hfbw with hv hseq; subst hv; subst hseq
                      right; right; left
                      exact ⟨_, rfl, hrest⟩
                  | deleted =>
                      rw [hrest] at hfbw; cases hfbw
                · right; right; right
                  rw [hidx_same]
                  exact ⟨ie, hidx, by simpa [readDiskValidated] using hdisk⟩
  | advFlush =>
      simp only [step] at hstep
      cases hfl : (st.shards (appendShard cfg k)).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · cases hstep
            refine
              { l1_ok := hinv.l1_ok
                cuts := hcuts'
                act_entries := by
                  intro x hx hxk
                  simp only [updateShard_self] at hx
                  simpa [readDiskValidated] using hinv.act_entries x hx hxk
                flush_entries := by
                  intro fb' hfb' x hx hxk
                  simp only [updateShard_self] at hfb'
                  injection hfb' with hfb'_eq; subst hfb'_eq
                  simpa [readDiskValidated] using hinv.flush_entries fb hfl x hx hxk
                witness_live := ?_ }
            simp only [updateShard_self]
            rcases hinv.witness_live with hl1 | hact | ⟨fb2, hfl2, hfbw⟩ | ⟨ie, hidx, hdisk⟩
            · left; exact hl1
            · right; left; exact hact
            · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
              right; right; left
              exact ⟨_, rfl, hfbw⟩
            · right; right; right
              exact ⟨ie, hidx, by simpa [readDiskValidated] using hdisk⟩
          · cases hstep
  | clrFlush =>
      simp only [step] at hstep
      cases hfl : (st.shards (appendShard cfg k)).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · rename_i hdone
            cases hstep
            refine
              { l1_ok := hinv.l1_ok
                cuts := hcuts'
                act_entries := by
                  intro x hx hxk
                  simp only [updateShard_self] at hx
                  simpa [readDiskValidated] using hinv.act_entries x hx hxk
                flush_entries := by simp
                witness_live := ?_ }
            simp only [updateShard_self]
            rcases hinv.witness_live with hl1 | hact | ⟨fb2, hfl2, hfbw⟩ | ⟨ie, hidx, hdisk⟩
            · left; exact hl1
            · right; left; exact hact
            · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
              rw [hdone.2, List.drop_length] at hfbw
              simp [probeEntriesRev] at hfbw
            · right; right; right
              exact ⟨ie, hidx, by simpa [readDiskValidated] using hdisk⟩
          · cases hstep
  | pubAct =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      rename_i hfl_none
      cases hget : (st.shards (appendShard cfg k)).active.entries[
          (st.shards (appendShard cfg k)).active.publishedCut]? with
      | none => simp [hget] at hstep
      | some e =>
          simp only [hget] at hstep
          cases hstep
          have hfl_eq : (st.shards (appendShard cfg k)).flushing = none := by
            cases h : (st.shards (appendShard cfg k)).flushing <;> simp [h] at hfl_none ⊢
          have he_mem : e ∈ (st.shards (appendShard cfg k)).active.entries :=
            List.mem_of_getElem? hget
          have hdrop_eq := list_drop_eq_getElem_cons
            (st.shards (appendShard cfg k)).active.entries
            (st.shards (appendShard cfg k)).active.publishedCut e hget
          refine
            { l1_ok := hinv.l1_ok
              cuts := hcuts'
              act_entries := by
                intro x hx hxk
                simp only [updateShard_self] at hx
                simpa [readDiskValidated] using hinv.act_entries x hx hxk
              flush_entries := by simp [hfl_eq]
              witness_live := ?_ }
          simp only [updateShard_self, hfl_eq]
          by_cases hek : e.key = k
          · rcases hinv.act_entries e he_mem hek with ⟨loc, rfl, hdisk⟩
            right; right; right
            exact ⟨{ loc := loc, seen := false, hot := false },
              by simp [applyVolEntryToIdx, idxUpsert],
              by simpa [readDiskValidated] using hdisk⟩
          · have hidx_same := applyVolEntryToIdx_other (idx := st.idx) hek
            rcases hinv.witness_live with hl1 | hact | ⟨fb2, hfl2, _⟩ | ⟨ie, hidx, hdisk⟩
            · left; exact hl1
            · rw [hdrop_eq, probeEntriesRev] at hact
              cases hrest : probeEntriesRev ((st.shards (appendShard cfg k)).active.entries.drop
                  ((st.shards (appendShard cfg k)).active.publishedCut + 1)) k with
              | miss =>
                  rw [hrest, probeSingle_ne hek] at hact; cases hact
              | hit v' seq' =>
                  rw [hrest] at hact
                  injection hact with hv hseq; subst hv; subst hseq
                  right; left; exact rfl
              | deleted =>
                  rw [hrest] at hact; cases hact
            · rw [hfl_eq] at hfl2; cases hfl2
            · right; right; right
              rw [hidx_same]
              exact ⟨ie, hidx, by simpa [readDiskValidated] using hdisk⟩
  | advAct =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
        have hfl_eq : (st.shards (appendShard cfg k)).flushing = none := by
          cases h : (st.shards (appendShard cfg k)).flushing with
          | none => rfl
          | some _ =>
              have hz := hinv.cuts.act_zero_while_flushing (by simp [h])
              omega
        refine
          { l1_ok := hinv.l1_ok
            cuts := hcuts'
            act_entries := by
              intro x hx hxk
              simp only [updateShard_self] at hx
              simpa [readDiskValidated] using hinv.act_entries x hx hxk
            flush_entries := by simp [hfl_eq]
            witness_live := ?_ }
        simp only [updateShard_self, hfl_eq]
        rcases hinv.witness_live with hl1 | hact | ⟨fb2, hfl2, _⟩ | ⟨ie, hidx, hdisk⟩
        · left; exact hl1
        · right; left; exact hact
        · rw [hfl_eq] at hfl2; cases hfl2
        · right; right; right
          exact ⟨ie, hidx, by simpa [readDiskValidated] using hdisk⟩
      · cases hstep

/-! ### Theorem C3 (Part 1): Post-Delete Zero Resurrection -/

def VolLookup.noHit : VolLookup → Prop
  | .hit _ _ => False
  | _ => True

def VolLookup.freshGe (minSeq : Seqno) : VolLookup → Prop
  | .hit _ seq => minSeq ≤ seq
  | _ => True

theorem noHit_drop_succ {xs : List VolEntry} {c : Nat} {k : Key}
    (h : (probeEntriesRev (xs.drop c) k).noHit) :
    (probeEntriesRev (xs.drop (c + 1)) k).noHit := by
  have heq : xs.drop (c + 1) = (xs.drop c).drop 1 := by
    rw [List.drop_drop, Nat.add_comm]
  rw [heq]
  rcases probeEntriesRev_drop_eq_self_or_miss (xs.drop c) 1 k with hsame | hmiss
  · rw [hsame]; exact h
  · rw [hmiss]; trivial

theorem freshGe_drop_succ {xs : List VolEntry} {c : Nat} {k : Key} {minSeq : Seqno}
    (h : (probeEntriesRev (xs.drop c) k).freshGe minSeq) :
    (probeEntriesRev (xs.drop (c + 1)) k).freshGe minSeq := by
  have heq : xs.drop (c + 1) = (xs.drop c).drop 1 := by
    rw [List.drop_drop, Nat.add_comm]
  rw [heq]
  rcases probeEntriesRev_drop_eq_self_or_miss (xs.drop c) 1 k with hsame | hmiss
  · rw [hsame]; exact h
  · rw [hmiss]; trivial

theorem bufHasUnflushed_true_of_probe_ne_miss {buf : VolBuffer} {k : Key}
    (hne : probeBuffer buf k ≠ .miss) :
    bufHasUnflushed buf k = true := by
  unfold bufHasUnflushed
  cases h : (buf.entries.drop buf.flushedCut).any (fun e => e.key == k) with
  | true => rfl
  | false =>
      have hmiss := (any_key_eq_false_iff_probe_miss _ k).mp h
      exact absurd hmiss hne

/-- 3-phase post-delete invariant (`ActiveMask` -> `FlushingMask` -> `IndexClear`)
    coupled with canonical shard routing (`CanonicalRoutingWf`). -/
structure PostDeleteInv (cfg : Config) (st : State) (k : Key) : Prop where
  l1_empty : st.l1 k = none
  routing : CanonicalRoutingWf cfg st.shards k
  cuts : ShardCutsWf (st.shards (appendShard cfg k))
  active_no_hit : (probeBuffer (st.shards (appendShard cfg k)).active k).noHit
  phase :
    (probeEntriesRev ((st.shards (appendShard cfg k)).active.entries.drop
      (st.shards (appendShard cfg k)).active.publishedCut) k = .deleted) ∨
    (∃ fb, (st.shards (appendShard cfg k)).flushing = some fb ∧
      (∀ e ∈ (st.shards (appendShard cfg k)).active.entries.drop
        (st.shards (appendShard cfg k)).active.publishedCut, e.key ≠ k) ∧
      (probeBuffer fb k).noHit ∧
      probeEntriesRev (fb.entries.drop fb.publishedCut) k = .deleted) ∨
    (st.idx k = none ∧
      (∀ e ∈ (st.shards (appendShard cfg k)).active.entries.drop
        (st.shards (appendShard cfg k)).active.publishedCut, e.key ≠ k) ∧
      (∀ fb, (st.shards (appendShard cfg k)).flushing = some fb →
        (probeBuffer fb k).noHit ∧
        ∀ e ∈ fb.entries.drop fb.publishedCut, e.key ≠ k))

theorem evalGet_none_of_postDeleteInv
    {cfg : Config} {st : State} {k : Key}
    (hinv : PostDeleteInv cfg st k) :
    evalGet cfg st k = none := by
  unfold evalGet
  rw [hinv.l1_empty]
  dsimp
  rcases hinv.phase with hact_del | ⟨fb, hfl, _, _, hfb_del⟩ | ⟨hidx_none, _, hfb_clear⟩
  · have hsplit := list_drop_split_at (st.shards (appendShard cfg k)).active.entries
      hinv.cuts.act_flush_le_pub
    have hp : probeBuffer (st.shards (appendShard cfg k)).active k = .deleted := by
      unfold probeBuffer
      rw [hsplit, probeEntriesRev_append, hact_del]
    rw [hp]
  · cases hp_act : probeBuffer (st.shards (appendShard cfg k)).active k with
    | hit _ _ =>
        have hnh := hinv.active_no_hit
        rw [hp_act] at hnh; cases hnh
    | deleted => rfl
    | miss =>
        unfold evalFlushingAndIndex
        rw [hfl]
        dsimp
        have hfb_cuts := hinv.cuts.flushing_cuts fb hfl
        have hsplit := list_drop_split_at fb.entries hfb_cuts.1
        have hp_fb : probeBuffer fb k = .deleted := by
          unfold probeBuffer
          rw [hsplit, probeEntriesRev_append, hfb_del]
        rw [hp_fb]
  · cases hp_act : probeBuffer (st.shards (appendShard cfg k)).active k with
    | hit _ _ =>
        have hnh := hinv.active_no_hit
        rw [hp_act] at hnh; cases hnh
    | deleted => rfl
    | miss =>
        unfold evalFlushingAndIndex
        cases hfl : (st.shards (appendShard cfg k)).flushing with
        | none =>
            dsimp; unfold evalIndexRead; rw [hidx_none]
        | some fb =>
            dsimp
            cases hp_fb : probeBuffer fb k with
            | hit _ _ =>
                have hnh := (hfb_clear fb hfl).1
                rw [hp_fb] at hnh; cases hnh
            | deleted => rfl
            | miss => unfold evalIndexRead; rw [hidx_none]

theorem postDeleteInv_after_delete
    {cfg : Config} {st st' : State} {k : Key} {contended : Bool}
    (hl1_le : ∀ e, st.l1 k = some e → e.seq < st.nextSeq)
    (hrouting : CanonicalRoutingWf cfg st.shards k)
    (hcuts : ShardCutsWf (st.shards (appendShard cfg k)))
    (hstep : step cfg st (.delete k contended) = some st') :
    PostDeleteInv cfg st' k := by
  have hrout' := canonicalRoutingWf_step hrouting hstep
  have hcuts' := shardCutsWf_step hcuts hstep
  simp only [step] at hstep
  have hl1_empty : l1Delete st.l1 k st.nextSeq k = none := by
    unfold l1Delete
    simp only [↓reduceIte]
    cases h : st.l1 k with
    | none => rfl
    | some cur =>
        have hle : cur.seq ≤ st.nextSeq := Nat.le_of_lt (hl1_le cur h)
        simp [hle]
  split at hstep
  · cases hstep
    refine
      { l1_empty := hl1_empty
        routing := hrout'
        cuts := hcuts'
        active_no_hit := ?_
        phase := ?_ }
    · simp only [updateShard_self, probeBuffer]
      have hle : (st.shards (appendShard cfg k)).active.flushedCut ≤
          (st.shards (appendShard cfg k)).active.entries.length := by
        have := hcuts.act_flush_le_pub; have := hcuts.act_pub_le_len; omega
      rw [List.drop_append_of_le_length hle, probeEntriesRev_append]
      simp [probeEntriesRev, probeSingle, VolLookup.noHit]
    · left
      simp only [updateShard_self]
      rw [List.drop_append_of_le_length hcuts.act_pub_le_len, probeEntriesRev_append]
      simp [probeEntriesRev, probeSingle]
  · rename_i hfast
    cases hstep
    have hno_vol : ¬ (st.shards (appendShard cfg k)).active.flushedCut <
        (st.shards (appendShard cfg k)).active.entries.length := by
      intro hlt
      apply hfast
      simp [hlt]
    have hfl_none : (st.shards (appendShard cfg k)).flushing = none := by
      cases h : (st.shards (appendShard cfg k)).flushing with
      | none => rfl
      | some _ =>
          exfalso; apply hfast; simp [h]
    have hlen_eq_pub :
        (st.shards (appendShard cfg k)).active.publishedCut =
        (st.shards (appendShard cfg k)).active.entries.length := by
      have := hcuts.act_flush_le_pub; have := hcuts.act_pub_le_len; omega
    have hlen_eq_flush :
        (st.shards (appendShard cfg k)).active.flushedCut =
        (st.shards (appendShard cfg k)).active.entries.length := by
      have := hcuts.act_flush_le_pub; have := hcuts.act_pub_le_len; omega
    refine
      { l1_empty := hl1_empty
        routing := hrout'
        cuts := hcuts'
        active_no_hit := ?_
        phase := ?_ }
    · unfold probeBuffer
      rw [hlen_eq_flush, List.drop_length]
      simp [probeEntriesRev, VolLookup.noHit]
    · right; right
      refine ⟨by simp [idxDelete], ?_, ?_⟩
      · rw [hlen_eq_pub, List.drop_length]
        intro e he; cases he
      · intro fb hfb; rw [hfl_none] at hfb; cases hfb

/-- Events permitted while checking that a deleted key `k` never resurrects
    before a subsequent foreground `Put(k)` or `PutL2(k)`. -/
def NotForegroundPutForKey (k : Key) : Event → Prop
  | .put k' _ => k' ≠ k
  | .putL2 k' _ => k' ≠ k
  | _ => True

theorem gReinsert_false_of_postDeleteInv
    {cfg : Config} {st : State} {k : Key} {prevLoc : Loc}
    (hinv : PostDeleteInv cfg st k) :
    ((!shardHasUnflushed (st.shards (appendShard cfg k)) k) &&
      idxContainsExact st.idx k prevLoc) = false := by
  rcases hinv.phase with hact_del | ⟨fb, hfl, _, _, hfb_del⟩ | ⟨hidx_none, _, _⟩
  · have hsplit := list_drop_split_at (st.shards (appendShard cfg k)).active.entries
      hinv.cuts.act_flush_le_pub
    have hp : probeBuffer (st.shards (appendShard cfg k)).active k = .deleted := by
      unfold probeBuffer; rw [hsplit, probeEntriesRev_append, hact_del]
    have hunf : bufHasUnflushed (st.shards (appendShard cfg k)).active k = true :=
      bufHasUnflushed_true_of_probe_ne_miss (by rw [hp]; intro h; cases h)
    simp [shardHasUnflushed, hunf]
  · have hfb_cuts := hinv.cuts.flushing_cuts fb hfl
    have hsplit := list_drop_split_at fb.entries hfb_cuts.1
    have hp : probeBuffer fb k = .deleted := by
      unfold probeBuffer; rw [hsplit, probeEntriesRev_append, hfb_del]
    have hunf : bufHasUnflushed fb k = true :=
      bufHasUnflushed_true_of_probe_ne_miss (by rw [hp]; intro h; cases h)
    simp [shardHasUnflushed, hfl, hunf]
  · simp [idxContainsExact, hidx_none]

private theorem postDeleteInv_append_other
    {cfg : Config} {st : State} {k : Key} {e : VolEntry} {s' : ShardId} {nextOff : Nat}
    {l1' : Key → Option L1Entry} {idx' : Key → Option IdxEntry}
    {ns' : Seqno} {disk' : Loc → Option DiskRecord}
    (hinv : PostDeleteInv cfg st k)
    (hek : e.key ≠ k)
    (hl1 : l1' k = none)
    (hidx_pres : st.idx k = none → idx' k = none)
    (hrout' : CanonicalRoutingWf cfg
      (updateShard st.shards s'
        { (st.shards s') with
          active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
          nextOffset := nextOff }) k) :
    PostDeleteInv cfg
      { st with
        nextSeq := ns'
        l1 := l1'
        shards := updateShard st.shards s'
          { (st.shards s') with
            active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
            nextOffset := nextOff }
        idx := idx'
        disk := disk' } k := by
  by_cases hs : appendShard cfg k = s'
  · refine
      { l1_empty := hl1
        routing := hrout'
        cuts := by
          dsimp
          rw [hs, updateShard_self]
          exact shardCutsWf_append_active e nextOff (hs ▸ hinv.cuts)
        active_no_hit := ?_
        phase := ?_ }
    · dsimp
      rw [hs, updateShard_self]
      unfold probeBuffer
      have hle : (st.shards s').active.flushedCut ≤ (st.shards s').active.entries.length := by
        have h1 := hs ▸ hinv.cuts.act_flush_le_pub
        have h2 := hs ▸ hinv.cuts.act_pub_le_len
        omega
      rw [List.drop_append_of_le_length hle, probeEntriesRev_append]
      simp [probeEntriesRev, probeSingle_ne hek]
      exact hs ▸ hinv.active_no_hit
    · dsimp
      rw [hs, updateShard_self]
      have hpub_le : (st.shards s').active.publishedCut ≤ (st.shards s').active.entries.length :=
        hs ▸ hinv.cuts.act_pub_le_len
      rw [List.drop_append_of_le_length hpub_le]
      have hphase := hinv.phase
      rw [hs] at hphase
      rcases hphase with h1 | ⟨fb, hfl, hno, hfb_nh, hfb_del⟩ | ⟨hidx, hno, hfb_clr⟩
      · left
        rw [probeEntriesRev_append]
        simp [probeEntriesRev, probeSingle_ne hek, h1]
      · right; left
        refine ⟨fb, hfl, ?_, hfb_nh, hfb_del⟩
        intro x hx
        rcases List.mem_append.mp hx with hx1 | hx2
        · exact hno x hx1
        · simp at hx2; subst hx2; exact hek
      · right; right
        refine ⟨hidx_pres hidx, ?_, hfb_clr⟩
        intro x hx
        rcases List.mem_append.mp hx with hx1 | hx2
        · exact hno x hx1
        · simp at hx2; subst hx2; exact hek
  · refine
      { l1_empty := hl1
        routing := hrout'
        cuts := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.cuts
        active_no_hit := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.active_no_hit
        phase := ?_ }
    dsimp
    rw [updateShard_ne _ _ hs]
    rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
    · left; exact h1
    · right; left; exact h2
    · right; right; exact ⟨hidx_pres hidx, hno, hfb_clr⟩

theorem postDeleteInv_step
    {cfg : Config} {st st' : State} {k : Key} {ev : Event}
    (hinv : PostDeleteInv cfg st k)
    (hallowed : NotForegroundPutForKey k ev)
    (hstep : step cfg st ev = some st') :
    PostDeleteInv cfg st' k := by
  have hrout' := canonicalRoutingWf_step hinv.routing hstep
  have hcuts' := shardCutsWf_step hinv.cuts hstep
  cases ev with
  | put k' v' =>
      have hne : k' ≠ k := hallowed
      simp only [step] at hstep; cases hstep
      exact postDeleteInv_append_other hinv hne
        (by simp [l1Publish, Ne.symm hne, hinv.l1_empty])
        id hrout'
  | putL2 k' v' =>
      have hne : k' ≠ k := hallowed
      simp only [step] at hstep; cases hstep
      exact postDeleteInv_append_other hinv hne
        (by simp [l1Delete, Ne.symm hne, hinv.l1_empty])
        id hrout'
  | delete k' contended =>
      by_cases hk : k' = k
      · subst hk
        exact postDeleteInv_after_delete
          (by intro e he; rw [hinv.l1_empty] at he; cases he)
          hinv.routing hinv.cuts hstep
      · simp only [step] at hstep
        have hl1 : l1Delete st.l1 k' st.nextSeq k = none := by
          simp [l1Delete, Ne.symm hk, hinv.l1_empty]
        split at hstep
        · cases hstep
          exact postDeleteInv_append_other hinv hk hl1
            (by intro hnone; split <;> simp [idxDelete, Ne.symm hk, hnone])
            hrout'
        · cases hstep
          refine
            { l1_empty := hl1
              routing := hrout'
              cuts := hcuts'
              active_no_hit := hinv.active_no_hit
              phase := ?_ }
          rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
          · left; exact h1
          · right; left; exact h2
          · right; right; exact ⟨by simp [idxDelete, Ne.symm hk, hidx], hno, hfb_clr⟩
  | getPromote k' promoteL1 touchHeat =>
      simp only [step] at hstep; cases hstep
      have hget_none := evalGet_none_of_postDeleteInv hinv
      refine
        { l1_empty := ?_
          routing := hrout'
          cuts := hcuts'
          active_no_hit := hinv.active_no_hit
          phase := ?_ }
      · by_cases hp : promoteL1 = true
        · simp only [hp, ↓reduceIte]
          by_cases hk : k' = k
          · subst hk; rw [hinv.l1_empty, hget_none]; exact hinv.l1_empty
          · cases st.l1 k' <;> cases evalGet cfg st k' <;>
              simp [l1Promote, Ne.symm hk, hinv.l1_empty]
        · simp [hp, hinv.l1_empty]
      · rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
        · left; exact h1
        · right; left; exact h2
        · right; right
          refine ⟨?_, hno, hfb_clr⟩
          cases touchHeat
          · exact hidx
          · by_cases hk : k = k'
            · subst hk; simp [idxTouch, hidx]
            · simp [idxTouch, hk, hidx]
  | l1Evict _ =>
      simp only [step] at hstep; cases hstep
      exact
        { l1_empty := by simp [l1Evict]; intro _; exact hinv.l1_empty
          routing := hrout'
          cuts := hcuts'
          active_no_hit := hinv.active_no_hit
          phase := hinv.phase }
  | cuckooEvict _ =>
      simp only [step] at hstep; cases hstep
      refine
        { l1_empty := hinv.l1_empty
          routing := hrout'
          cuts := hcuts'
          active_no_hit := hinv.active_no_hit
          phase := ?_ }
      rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
      · left; exact h1
      · right; left; exact h2
      · right; right
        exact ⟨by simp [idxDelete]; intro _; exact hidx, hno, hfb_clr⟩
  | rotateSealToFlushing s' newRegion =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      rename_i hfl_none
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      cases hstep
      by_cases hs : appendShard cfg k = s'
      · refine
          { l1_empty := hinv.l1_empty
            routing := hrout'
            cuts := hcuts'
            active_no_hit := by
              dsimp; rw [hs, updateShard_self]
              simp [VolBuffer.empty, probeBuffer, probeEntriesRev, VolLookup.noHit]
            phase := ?_ }
        dsimp; rw [hs, updateShard_self]
        have hfl_eq : (st.shards s').flushing = none := by
          cases h : (st.shards s').flushing <;> simp [h] at hfl_none ⊢
        have hphase := hinv.phase; rw [hs] at hphase
        rcases hphase with h1 | ⟨fb, hfl, _⟩ | ⟨hidx, hno, _⟩
        · right; left
          exact ⟨(st.shards s').active, rfl,
            by intro e he; simp [VolBuffer.empty] at he,
            hs ▸ hinv.active_no_hit, h1⟩
        · rw [hfl_eq] at hfl; cases hfl
        · right; right
          refine ⟨hidx, by intro e he; simp [VolBuffer.empty] at he, ?_⟩
          intro fb hfb
          injection hfb with hfb_eq; subst hfb_eq
          exact ⟨hs ▸ hinv.active_no_hit, hno⟩
      · exact
          { l1_empty := hinv.l1_empty
            routing := hrout'
            cuts := hcuts'
            active_no_hit := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.active_no_hit
            phase := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.phase }
  | publishFlushingStep s' =>
      simp only [step] at hstep
      cases hfl : (st.shards s').flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          cases hget : fb.entries[fb.publishedCut]? with
          | none => simp [hget] at hstep
          | some e =>
              simp only [hget] at hstep; cases hstep
              have he_mem : e ∈ fb.entries := List.mem_of_getElem? hget
              have hdrop_eq := list_drop_eq_getElem_cons fb.entries fb.publishedCut e hget
              by_cases hs : appendShard cfg k = s'
              · refine
                  { l1_empty := hinv.l1_empty
                    routing := hrout'
                    cuts := hcuts'
                    active_no_hit := by dsimp; rw [hs, updateShard_self]; exact hs ▸ hinv.active_no_hit
                    phase := ?_ }
                dsimp; rw [hs, updateShard_self]
                have hphase := hinv.phase; rw [hs] at hphase
                rcases hphase with h1 | ⟨fb2, hfl2, hno_act, hfb_nh, hfb_del⟩ | ⟨hidx, hno_act, hfb_clr⟩
                · left; exact h1
                · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
                  rw [hdrop_eq, probeEntriesRev] at hfb_del
                  cases hrest : probeEntriesRev (fb.entries.drop (fb.publishedCut + 1)) k with
                  | hit _ _ => rw [hrest] at hfb_del; cases hfb_del
                  | deleted =>
                      right; left
                      exact ⟨_, rfl, hno_act, hfb_nh, hrest⟩
                  | miss =>
                      rw [hrest] at hfb_del
                      have he_tomb : e = .tomb k := probeSingle_eq_deleted_iff.mp hfb_del
                      subst he_tomb
                      right; right
                      refine ⟨by simp [applyVolEntryToIdx, idxDelete], hno_act, ?_⟩
                      intro fb' hfb'
                      injection hfb' with hfb'_eq; subst hfb'_eq
                      exact ⟨hfb_nh, (probeEntriesRev_miss_iff _ k).mp hrest⟩
                · have hfb_info := hfb_clr fb hfl
                  have he_mem_drop : e ∈ fb.entries.drop fb.publishedCut := by
                    rw [hdrop_eq]; exact List.mem_cons_self ..
                  have hek_ne : e.key ≠ k := hfb_info.2 e he_mem_drop
                  right; right
                  refine ⟨by rw [applyVolEntryToIdx_other hek_ne, hidx], hno_act, ?_⟩
                  intro fb' hfb'
                  injection hfb' with hfb'_eq; subst hfb'_eq
                  refine ⟨hfb_info.1, ?_⟩
                  intro x hx
                  apply hfb_info.2 x
                  rw [hdrop_eq]
                  exact List.mem_cons_of_mem e hx
              · have hek_ne : e.key ≠ k :=
                  (hinv.routing s' (Ne.symm hs)).2 fb hfl e he_mem
                refine
                  { l1_empty := hinv.l1_empty
                    routing := hrout'
                    cuts := hcuts'
                    active_no_hit := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.active_no_hit
                    phase := ?_ }
                dsimp; rw [updateShard_ne _ _ hs]
                rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
                · left; exact h1
                · right; left; exact h2
                · right; right
                  exact ⟨by rw [applyVolEntryToIdx_other hek_ne, hidx], hno, hfb_clr⟩
  | advanceFlushingCutStep s' =>
      simp only [step] at hstep
      cases hfl : (st.shards s').flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · cases hstep
            by_cases hs : appendShard cfg k = s'
            · refine
                { l1_empty := hinv.l1_empty
                  routing := hrout'
                  cuts := hcuts'
                  active_no_hit := by dsimp; rw [hs, updateShard_self]; exact hs ▸ hinv.active_no_hit
                  phase := ?_ }
              dsimp; rw [hs, updateShard_self]
              have hphase := hinv.phase; rw [hs] at hphase
              rcases hphase with h1 | ⟨fb2, hfl2, hno_act, hfb_nh, hfb_del⟩ | ⟨hidx, hno_act, hfb_clr⟩
              · left; exact h1
              · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
                right; left
                exact ⟨_, rfl, hno_act, noHit_drop_succ hfb_nh, hfb_del⟩
              · have hfb_info := hfb_clr fb hfl
                right; right
                refine ⟨hidx, hno_act, ?_⟩
                intro fb' hfb'
                injection hfb' with hfb'_eq; subst hfb'_eq
                exact ⟨noHit_drop_succ hfb_info.1, hfb_info.2⟩
            · exact
                { l1_empty := hinv.l1_empty
                  routing := hrout'
                  cuts := hcuts'
                  active_no_hit := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.active_no_hit
                  phase := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.phase }
          · cases hstep
  | clearFlushing s' =>
      simp only [step] at hstep
      cases hfl : (st.shards s').flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · rename_i hdone
            cases hstep
            by_cases hs : appendShard cfg k = s'
            · refine
                { l1_empty := hinv.l1_empty
                  routing := hrout'
                  cuts := hcuts'
                  active_no_hit := by dsimp; rw [hs, updateShard_self]; exact hs ▸ hinv.active_no_hit
                  phase := ?_ }
              dsimp; rw [hs, updateShard_self]
              have hphase := hinv.phase; rw [hs] at hphase
              rcases hphase with h1 | ⟨fb2, hfl2, _, _, hfb_del⟩ | ⟨hidx, hno_act, _⟩
              · left; exact h1
              · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
                rw [hdone.2, List.drop_length] at hfb_del
                simp [probeEntriesRev] at hfb_del
              · right; right
                exact ⟨hidx, hno_act, by intro fb' hfb'; cases hfb'⟩
            · exact
                { l1_empty := hinv.l1_empty
                  routing := hrout'
                  cuts := hcuts'
                  active_no_hit := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.active_no_hit
                  phase := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.phase }
          · cases hstep
  | publishActiveStep s' =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      rename_i hfl_none
      cases hget : (st.shards s').active.entries[(st.shards s').active.publishedCut]? with
      | none => simp [hget] at hstep
      | some e =>
          simp only [hget] at hstep; cases hstep
          have he_mem : e ∈ (st.shards s').active.entries := List.mem_of_getElem? hget
          have hdrop_eq := list_drop_eq_getElem_cons
            (st.shards s').active.entries (st.shards s').active.publishedCut e hget
          by_cases hs : appendShard cfg k = s'
          · refine
              { l1_empty := hinv.l1_empty
                routing := hrout'
                cuts := hcuts'
                active_no_hit := by dsimp; rw [hs, updateShard_self]; exact hs ▸ hinv.active_no_hit
                phase := ?_ }
            dsimp; rw [hs, updateShard_self]
            have hfl_eq : (st.shards s').flushing = none := by
              cases h : (st.shards s').flushing <;> simp [h] at hfl_none ⊢
            have hphase := hinv.phase; rw [hs] at hphase
            rcases hphase with h1 | ⟨fb2, hfl2, _⟩ | ⟨hidx, hno_act, _⟩
            · rw [hdrop_eq, probeEntriesRev] at h1
              cases hrest : probeEntriesRev ((st.shards s').active.entries.drop
                  ((st.shards s').active.publishedCut + 1)) k with
              | hit _ _ => rw [hrest] at h1; cases h1
              | deleted => left; rfl
              | miss =>
                  rw [hrest] at h1
                  have he_tomb : e = .tomb k := probeSingle_eq_deleted_iff.mp h1
                  subst he_tomb
                  right; right
                  exact ⟨by simp [applyVolEntryToIdx, idxDelete],
                    (probeEntriesRev_miss_iff _ k).mp hrest,
                    by intro fb' hfb'; rw [hfl_eq] at hfb'; cases hfb'⟩
            · rw [hfl_eq] at hfl2; cases hfl2
            · have he_mem_drop : e ∈ (st.shards s').active.entries.drop
                  (st.shards s').active.publishedCut := by
                rw [hdrop_eq]; exact List.mem_cons_self ..
              have hek_ne : e.key ≠ k := hno_act e he_mem_drop
              right; right
              refine ⟨by rw [applyVolEntryToIdx_other hek_ne, hidx], ?_,
                by intro fb' hfb'; rw [hfl_eq] at hfb'; cases hfb'⟩
              intro x hx
              apply hno_act x
              rw [hdrop_eq]
              exact List.mem_cons_of_mem e hx
          · have hek_ne : e.key ≠ k :=
              (hinv.routing s' (Ne.symm hs)).1 e he_mem
            refine
              { l1_empty := hinv.l1_empty
                routing := hrout'
                cuts := hcuts'
                active_no_hit := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.active_no_hit
                phase := ?_ }
            dsimp; rw [updateShard_ne _ _ hs]
            rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
            · left; exact h1
            · right; left; exact h2
            · right; right
              exact ⟨by rw [applyVolEntryToIdx_other hek_ne, hidx], hno, hfb_clr⟩
  | advanceActiveCutStep s' =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
        by_cases hs : appendShard cfg k = s'
        · refine
            { l1_empty := hinv.l1_empty
              routing := hrout'
              cuts := hcuts'
              active_no_hit := by
                dsimp; rw [hs, updateShard_self]
                unfold probeBuffer
                exact noHit_drop_succ (hs ▸ hinv.active_no_hit)
              phase := ?_ }
          dsimp; rw [hs, updateShard_self]
          have hphase := hinv.phase; rw [hs] at hphase
          rcases hphase with h1 | ⟨fb2, hfl2, hno_act, hfb_nh, hfb_del⟩ | ⟨hidx, hno_act, hfb_clr⟩
          · left; exact h1
          · right; left; exact ⟨fb2, hfl2, hno_act, hfb_nh, hfb_del⟩
          · right; right; exact ⟨hidx, hno_act, hfb_clr⟩
        · exact
            { l1_empty := hinv.l1_empty
              routing := hrout'
              cuts := hcuts'
              active_no_hit := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.active_no_hit
              phase := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.phase }
      · cases hstep
  | guardedReinsert k' v' origSeq prevLoc =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      by_cases hk : k' = k
      · subst hk
        have hg_false := gReinsert_false_of_postDeleteInv (prevLoc := prevLoc) hinv
        simp only [hg_false] at hstep
        cases hstep
        refine
          { l1_empty := hinv.l1_empty
            routing := hrout'
            cuts := hcuts'
            active_no_hit := hinv.active_no_hit
            phase := ?_ }
        rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
        · left; exact h1
        · right; left; exact h2
        · right; right
          exact ⟨by simp [idxRemoveIfMatch, hidx], hno, hfb_clr⟩
      · split at hstep
        · cases hstep
          exact postDeleteInv_append_other hinv hk hinv.l1_empty id hrout'
        · cases hstep
          refine
            { l1_empty := hinv.l1_empty
              routing := hrout'
              cuts := hcuts'
              active_no_hit := hinv.active_no_hit
              phase := ?_ }
          rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
          · left; exact h1
          · right; left; exact h2
          · right; right
            exact ⟨by simp [idxRemoveIfMatch, Ne.symm hk, hidx], hno, hfb_clr⟩
  | reclaimColdEvict k' loc =>
      simp only [step] at hstep
      cases h : st.idx k' with
      | none => simp [h] at hstep
      | some _ =>
          simp only [h] at hstep
          split at hstep
          · cases hstep
            refine
              { l1_empty := hinv.l1_empty
                routing := hrout'
                cuts := hcuts'
                active_no_hit := hinv.active_no_hit
                phase := ?_ }
            rcases hinv.phase with h1 | h2 | ⟨hidx, hno, hfb_clr⟩
            · left; exact h1
            · right; left; exact h2
            · right; right
              refine ⟨?_, hno, hfb_clr⟩
              by_cases hk : k' = k
              · subst hk; rw [hidx] at h; cases h
              · simp [idxRemoveIfMatch, Ne.symm hk, hidx]
          · cases hstep
  | completeReclaim _ =>
      simp only [step] at hstep; cases hstep
      exact
        { l1_empty := hinv.l1_empty
          routing := hrout'
          cuts := hcuts'
          active_no_hit := hinv.active_no_hit
          phase := hinv.phase }

theorem postDeleteInv_runSteps
    {cfg : Config} {st st' : State} {k : Key} {evs : List Event}
    (hinv : PostDeleteInv cfg st k)
    (hall : ∀ ev ∈ evs, NotForegroundPutForKey k ev)
    (hrun : runSteps cfg st evs = some st') :
    PostDeleteInv cfg st' k ∧ evalGet cfg st' k = none ∧ st'.l1 k = none := by
  induction evs generalizing st with
  | nil =>
      simp [runSteps] at hrun; subst hrun
      exact ⟨hinv, evalGet_none_of_postDeleteInv hinv, hinv.l1_empty⟩
  | cons ev rest ih =>
      simp only [runSteps] at hrun
      cases hstep : step cfg st ev with
      | none => rw [hstep] at hrun; cases hrun
      | some mid =>
          rw [hstep] at hrun
          have hmid := postDeleteInv_step hinv (hall ev (List.mem_cons_self ..)) hstep
          exact ih hmid (fun x hx => hall x (List.mem_cons_of_mem ev hx)) hrun

/-! ### Theorem C3 (Part 2): Monotonic Overwrite Freshness & Combined Theorem C3 -/

def DiskFreshAt (st : State) (k : Key) (minSeq : Seqno) (loc : Loc) : Prop :=
  ∀ v seq, readDiskValidated st k loc = some (v, seq) → minSeq ≤ seq

def VolEntryFresh (st : State) (k : Key) (minSeq : Seqno) (e : VolEntry) : Prop :=
  match e with
  | .live ek _ seq loc => ek = k → minSeq ≤ seq ∧ DiskFreshAt st k minSeq loc
  | .reinsert ek _ seq _ loc => ek = k → minSeq ≤ seq ∧ DiskFreshAt st k minSeq loc
  | .tomb _ => True

structure DiskGenWf (st : State) : Prop where
  nextSeq_pos : 0 < st.nextSeq
  active_gen_lt : ∀ s, (st.shards s).active.regionGen < st.nextSeq
  disk_gen_lt : ∀ loc record, st.disk loc = some record → record.regionGen < st.nextSeq

theorem diskGenWf_init (cfg : Config) : DiskGenWf (initState cfg) := by
  refine
    { nextSeq_pos := Nat.succ_pos _
      active_gen_lt := fun s => by
        dsimp [initState, VolBuffer.empty]
        have hpos := cfg.shards_pos
        by_cases hs : s < cfg.numShards
        · simp [hs]
        · simp [hs]; omega
      disk_gen_lt := by intro loc record h; simp [initState] at h }

theorem diskGenWf_step
    {cfg : Config} {st st' : State} {ev : Event}
    (hwf : DiskGenWf st)
    (hstep : step cfg st ev = some st') :
    DiskGenWf st' := by
  cases ev with
  | put k' v' =>
      simp only [step] at hstep; cases hstep
      refine
        { nextSeq_pos := Nat.succ_pos _
          active_gen_lt := fun s => by
            by_cases hs : s = appendShard cfg k'
            · subst hs; simp only [updateShard_self]
              exact Nat.lt_succ_of_lt (hwf.active_gen_lt _)
            · simp only [updateShard_ne _ _ hs]
              exact Nat.lt_succ_of_lt (hwf.active_gen_lt s)
          disk_gen_lt := fun loc record hdisk => by
            dsimp at hdisk
            by_cases hloc : loc =
                { regionId := (st.shards (appendShard cfg k')).active.regionId
                  offset := (st.shards (appendShard cfg k')).nextOffset
                  sizeClass := 1 }
            · subst hloc; simp only [writeDisk_self] at hdisk
              injection hdisk with hrec; subst hrec
              exact Nat.lt_succ_of_lt (hwf.active_gen_lt _)
            · rw [writeDisk_ne _ _ hloc] at hdisk
              exact Nat.lt_succ_of_lt (hwf.disk_gen_lt loc record hdisk) }
  | putL2 k' v' =>
      simp only [step] at hstep; cases hstep
      refine
        { nextSeq_pos := Nat.succ_pos _
          active_gen_lt := fun s => by
            by_cases hs : s = appendShard cfg k'
            · subst hs; simp only [updateShard_self]
              exact Nat.lt_succ_of_lt (hwf.active_gen_lt _)
            · simp only [updateShard_ne _ _ hs]
              exact Nat.lt_succ_of_lt (hwf.active_gen_lt s)
          disk_gen_lt := fun loc record hdisk => by
            dsimp at hdisk
            by_cases hloc : loc =
                { regionId := (st.shards (appendShard cfg k')).active.regionId
                  offset := (st.shards (appendShard cfg k')).nextOffset
                  sizeClass := 1 }
            · subst hloc; simp only [writeDisk_self] at hdisk
              injection hdisk with hrec; subst hrec
              exact Nat.lt_succ_of_lt (hwf.active_gen_lt _)
            · rw [writeDisk_ne _ _ hloc] at hdisk
              exact Nat.lt_succ_of_lt (hwf.disk_gen_lt loc record hdisk) }
  | delete k' contended =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
        refine
          { nextSeq_pos := Nat.succ_pos _
            active_gen_lt := fun s => by
              by_cases hs : s = appendShard cfg k'
              · subst hs; simp only [updateShard_self]
                exact Nat.lt_succ_of_lt (hwf.active_gen_lt _)
              · simp only [updateShard_ne _ _ hs]
                exact Nat.lt_succ_of_lt (hwf.active_gen_lt s)
            disk_gen_lt := fun loc record hdisk =>
              Nat.lt_succ_of_lt (hwf.disk_gen_lt loc record hdisk) }
      · cases hstep
        exact
          { nextSeq_pos := Nat.succ_pos _
            active_gen_lt := fun s => Nat.lt_succ_of_lt (hwf.active_gen_lt s)
            disk_gen_lt := fun loc record hdisk =>
              Nat.lt_succ_of_lt (hwf.disk_gen_lt loc record hdisk) }
  | getPromote _ _ _ =>
      simp only [step] at hstep; cases hstep
      exact ⟨hwf.nextSeq_pos, hwf.active_gen_lt, hwf.disk_gen_lt⟩
  | l1Evict _ =>
      simp only [step] at hstep; cases hstep
      exact ⟨hwf.nextSeq_pos, hwf.active_gen_lt, hwf.disk_gen_lt⟩
  | cuckooEvict _ =>
      simp only [step] at hstep; cases hstep
      exact ⟨hwf.nextSeq_pos, hwf.active_gen_lt, hwf.disk_gen_lt⟩
  | rotateSealToFlushing s0 newRegion =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      cases hstep
      refine
        { nextSeq_pos := Nat.succ_pos _
          active_gen_lt := fun s => by
            by_cases hs : s = s0
            · subst hs; simp [VolBuffer.empty]
            · simp only [updateShard_ne _ _ hs]
              exact Nat.lt_succ_of_lt (hwf.active_gen_lt s)
          disk_gen_lt := fun loc record hdisk =>
            Nat.lt_succ_of_lt (hwf.disk_gen_lt loc record hdisk) }
  | publishFlushingStep s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          cases hget : fb.entries[fb.publishedCut]? with
          | none => simp [hget] at hstep
          | some _ =>
              simp only [hget] at hstep; cases hstep
              refine ⟨hwf.nextSeq_pos, fun s => ?_, hwf.disk_gen_lt⟩
              by_cases hs : s = s0
              · subst hs; simpa using hwf.active_gen_lt _
              · simpa [updateShard_ne _ _ hs] using hwf.active_gen_lt s
  | advanceFlushingCutStep s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · cases hstep
            refine ⟨hwf.nextSeq_pos, fun s => ?_, hwf.disk_gen_lt⟩
            by_cases hs : s = s0
            · subst hs; simpa using hwf.active_gen_lt _
            · simpa [updateShard_ne _ _ hs] using hwf.active_gen_lt s
          · cases hstep
  | clearFlushing s0 =>
      simp only [step] at hstep
      cases hfl : (st.shards s0).flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · cases hstep
            refine ⟨hwf.nextSeq_pos, fun s => ?_, hwf.disk_gen_lt⟩
            by_cases hs : s = s0
            · subst hs; simpa using hwf.active_gen_lt _
            · simpa [updateShard_ne _ _ hs] using hwf.active_gen_lt s
          · cases hstep
  | publishActiveStep s0 =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      cases hget : (st.shards s0).active.entries[(st.shards s0).active.publishedCut]? with
      | none => simp [hget] at hstep
      | some _ =>
          simp only [hget] at hstep; cases hstep
          refine ⟨hwf.nextSeq_pos, fun s => ?_, hwf.disk_gen_lt⟩
          by_cases hs : s = s0
          · subst hs; simpa using hwf.active_gen_lt _
          · simpa [updateShard_ne _ _ hs] using hwf.active_gen_lt s
  | advanceActiveCutStep s0 =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
        refine ⟨hwf.nextSeq_pos, fun s => ?_, hwf.disk_gen_lt⟩
        by_cases hs : s = s0
        · subst hs; simpa using hwf.active_gen_lt _
        · simpa [updateShard_ne _ _ hs] using hwf.active_gen_lt s
      · cases hstep
  | guardedReinsert k' v' origSeq prevLoc =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      split at hstep
      · cases hstep
        refine
          { nextSeq_pos := hwf.nextSeq_pos
            active_gen_lt := fun s => by
              by_cases hs : s = appendShard cfg k'
              · subst hs; simpa using hwf.active_gen_lt _
              · simpa [updateShard_ne _ _ hs] using hwf.active_gen_lt s
            disk_gen_lt := fun loc record hdisk => by
              dsimp at hdisk
              by_cases hloc : loc =
                  { regionId := (st.shards (appendShard cfg k')).active.regionId
                    offset := (st.shards (appendShard cfg k')).nextOffset
                    sizeClass := 1 }
              · subst hloc; simp only [writeDisk_self] at hdisk
                injection hdisk with hrec; subst hrec
                exact hwf.active_gen_lt _
              · rw [writeDisk_ne _ _ hloc] at hdisk
                exact hwf.disk_gen_lt loc record hdisk }
      · cases hstep
        exact ⟨hwf.nextSeq_pos, hwf.active_gen_lt, hwf.disk_gen_lt⟩
  | reclaimColdEvict k' _ =>
      simp only [step] at hstep
      cases h : st.idx k' with
      | none => simp [h] at hstep
      | some _ =>
          simp only [h] at hstep
          split at hstep
          · cases hstep
            exact ⟨hwf.nextSeq_pos, hwf.active_gen_lt, hwf.disk_gen_lt⟩
          · cases hstep
  | completeReclaim _ =>
      simp only [step] at hstep; cases hstep
      exact ⟨hwf.nextSeq_pos, hwf.active_gen_lt, hwf.disk_gen_lt⟩

theorem diskFreshAt_writeDisk_fresh
    {st : State} {k : Key} {minSeq : Seqno} {writeLoc : Loc} {record : DiskRecord}
    {ns' : Seqno} {l1' : Key → Option L1Entry} {shards' : ShardId → ShardStage}
    {idx' : Key → Option IdxEntry}
    (hrec_fresh : record.key = k → minSeq ≤ record.seq)
    {loc : Loc}
    (hold : DiskFreshAt st k minSeq loc) :
    DiskFreshAt
      { st with
        nextSeq := ns'
        l1 := l1'
        shards := shards'
        idx := idx'
        disk := writeDisk st.disk writeLoc record } k minSeq loc := by
  intro v seq hread
  simp only [readDiskValidated_mk, readDiskWithGen] at hread
  split at hread; · cases hread
  by_cases hloc : loc = writeLoc
  · subst hloc
    simp only [writeDisk_self] at hread
    split at hread
    · rename_i hcond
      injection hread with hpair
      injection hpair with _ hseq
      subst hseq
      exact hrec_fresh hcond.2.1
    · cases hread
  · rw [writeDisk_ne _ _ hloc] at hread
    apply hold v seq
    unfold readDiskValidated readDiskWithGen
    split
    · rename_i hg0; exfalso; exact ‹¬ st.regionGen loc.regionId = 0› hg0
    · exact hread

theorem diskFreshAt_updateGen_fresh
    {st : State} {k : Key} {minSeq : Seqno} {newR : RegionId}
    {ns' : Seqno} {shards' : ShardId → ShardStage}
    (hwf : DiskGenWf st)
    {loc : Loc}
    (hold : DiskFreshAt st k minSeq loc) :
    DiskFreshAt
      { st with
        nextSeq := ns'
        shards := shards'
        regionGen := updateGen st.regionGen newR st.nextSeq } k minSeq loc := by
  intro v seq hread
  simp only [readDiskValidated_mk, readDiskWithGen] at hread
  by_cases hr : loc.regionId = newR
  · rw [hr, updateGen_self] at hread
    split at hread; · cases hread
    cases hdisk : st.disk loc with
    | none => rw [hdisk] at hread; cases hread
    | some record =>
        rw [hdisk] at hread
        have hlt := hwf.disk_gen_lt loc record hdisk
        have hne : record.regionGen ≠ st.nextSeq := Nat.ne_of_lt hlt
        simp [hne] at hread
  · rw [updateGen_ne _ _ hr] at hread
    apply hold v seq
    unfold readDiskValidated readDiskWithGen
    exact hread

theorem diskFreshAt_completeReclaim
    {st : State} {k : Key} {minSeq : Seqno} {r : RegionId} {loc : Loc}
    (hold : DiskFreshAt st k minSeq loc) :
    DiskFreshAt { st with regionGen := updateGen st.regionGen r 0 } k minSeq loc := by
  intro v seq hread
  simp only [readDiskValidated_mk, readDiskWithGen] at hread
  by_cases hr : loc.regionId = r
  · rw [hr, updateGen_self] at hread
    simp at hread
  · rw [updateGen_ne _ _ hr] at hread
    apply hold v seq
    unfold readDiskValidated readDiskWithGen
    exact hread

def isUnconditionalBarrier (k : Key) : VolEntry → Bool
  | .live ek _ _ _ => ek == k
  | .tomb ek => ek == k
  | .reinsert _ _ _ _ _ => false

def hasUnconditionalBarrier (xs : List VolEntry) (k : Key) : Bool :=
  xs.any (isUnconditionalBarrier k)

theorem probeEntriesRev_ne_miss_of_hasUnconditionalBarrier
    {xs : List VolEntry} {k : Key}
    (hbar : hasUnconditionalBarrier xs k = true) :
    probeEntriesRev xs k ≠ .miss := by
  intro hmiss
  have hall := (probeEntriesRev_miss_iff xs k).mp hmiss
  unfold hasUnconditionalBarrier at hbar
  rcases List.any_eq_true.mp hbar with ⟨e, he_mem, he_bar⟩
  have hne := hall e he_mem
  cases e <;> simp [isUnconditionalBarrier, VolEntry.key] at he_bar hne <;> exact hne he_bar

theorem applyVolEntryToIdx_fresh_of_barrier
    {st : State} {k : Key} {minSeq : Seqno} {e : VolEntry}
    (hbar : isUnconditionalBarrier k e = true)
    (hvef : VolEntryFresh st k minSeq e) :
    ∀ ie, applyVolEntryToIdx st.idx e k = some ie → DiskFreshAt st k minSeq ie.loc := by
  intro ie hie
  cases e with
  | reinsert _ _ _ _ _ => simp [isUnconditionalBarrier] at hbar
  | tomb ek =>
      simp [isUnconditionalBarrier] at hbar; subst hbar
      simp [applyVolEntryToIdx, idxDelete] at hie
  | live ek _ sq lc =>
      simp [isUnconditionalBarrier] at hbar; subst hbar
      simp [applyVolEntryToIdx, idxUpsert] at hie
      subst hie
      exact (hvef rfl).2

theorem applyVolEntryToIdx_preserves_phase3
    {st : State} {k : Key} {minSeq : Seqno} {e : VolEntry}
    (hvef : VolEntryFresh st k minSeq e)
    (hidx : ∀ ie, st.idx k = some ie → DiskFreshAt st k minSeq ie.loc) :
    ∀ ie, applyVolEntryToIdx st.idx e k = some ie → DiskFreshAt st k minSeq ie.loc := by
  intro ie hie
  by_cases hek : e.key = k
  · cases e with
    | tomb ek =>
        simp [VolEntry.key] at hek; subst hek
        simp [applyVolEntryToIdx, idxDelete] at hie
    | live ek _ sq lc =>
        simp [VolEntry.key] at hek; subst hek
        simp [applyVolEntryToIdx, idxUpsert] at hie
        subst hie
        exact (hvef rfl).2
    | reinsert ek _ _ pLoc lc =>
        simp [VolEntry.key] at hek; subst hek
        simp only [applyVolEntryToIdx, idxReplaceIfMatch, ↓reduceIte] at hie
        cases hcur : st.idx ek with
        | none => rw [hcur] at hie; cases hie
        | some cur =>
            rw [hcur] at hie; dsimp at hie
            by_cases hm : cur.loc = pLoc
            · simp [hm] at hie; subst hie; exact (hvef rfl).2
            · simp [hm] at hie; subst hie; exact hidx cur hcur
  · rw [applyVolEntryToIdx_other hek] at hie
    exact hidx ie hie

/-- Suffix-barrier freshness predicate: `xs` contains an unconditional barrier
    (`.live k ...` or `.tomb k`) such that the barrier and every newer entry to
    its right satisfy `VolEntryFresh`. Older entries to the left of the barrier
    may carry arbitrary stale sequence numbers because reverse bucket probing
    encounters the barrier first and index publication overwrites `st.idx k`
    when `publishedCut` reaches the barrier. -/
def HasFreshBarrierSuffix (st : State) (k : Key) (minSeq : Seqno) : List VolEntry → Prop
  | [] => False
  | e :: rest =>
      HasFreshBarrierSuffix st k minSeq rest ∨
      (isUnconditionalBarrier k e = true ∧
        VolEntryFresh st k minSeq e ∧
        ∀ x ∈ rest, VolEntryFresh st k minSeq x)

theorem hasUnconditionalBarrier_of_hasFreshBarrierSuffix
    {st : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry}
    (hsuf : HasFreshBarrierSuffix st k minSeq xs) :
    hasUnconditionalBarrier xs k = true := by
  induction xs with
  | nil => cases hsuf
  | cons e rest ih =>
      unfold hasUnconditionalBarrier at ih ⊢
      rw [List.any_cons]
      rcases hsuf with hrest | ⟨hbar, _, _⟩
      · rw [ih hrest]; simp
      · rw [hbar]; simp

theorem hasFreshBarrierSuffix_lift
    {st st' : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry}
    (hlift : ∀ x, VolEntryFresh st k minSeq x → VolEntryFresh st' k minSeq x)
    (hsuf : HasFreshBarrierSuffix st k minSeq xs) :
    HasFreshBarrierSuffix st' k minSeq xs := by
  induction xs with
  | nil => cases hsuf
  | cons e rest ih =>
      rcases hsuf with hrest | ⟨hbar, he_fr, hall⟩
      · left; exact ih hrest
      · right
        exact ⟨hbar, hlift e he_fr, fun x hx => hlift x (hall x hx)⟩

theorem hasFreshBarrierSuffix_append_barrier
    {st : State} {k : Key} {minSeq : Seqno} (xs : List VolEntry) {e : VolEntry}
    (hbar : isUnconditionalBarrier k e = true)
    (hvef : VolEntryFresh st k minSeq e) :
    HasFreshBarrierSuffix st k minSeq (xs ++ [e]) := by
  induction xs with
  | nil =>
      right
      exact ⟨hbar, hvef, by intro x hx; cases hx⟩
  | cons a rest ih =>
      left
      exact ih

theorem hasFreshBarrierSuffix_append_fresh
    {st : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry} {e : VolEntry}
    (hsuf : HasFreshBarrierSuffix st k minSeq xs)
    (hvef : VolEntryFresh st k minSeq e) :
    HasFreshBarrierSuffix st k minSeq (xs ++ [e]) := by
  induction xs with
  | nil => cases hsuf
  | cons a rest ih =>
      rcases hsuf with hrest | ⟨hbar, ha_fr, hall⟩
      · left; exact ih hrest
      · right
        refine ⟨hbar, ha_fr, ?_⟩
        intro x hx
        rcases List.mem_append.mp hx with hx1 | hx2
        · exact hall x hx1
        · simp at hx2; subst hx2; exact hvef

def VolListFresh (st : State) (k : Key) (minSeq : Seqno) (xs : List VolEntry) : Prop :=
  (∀ x ∈ xs, VolEntryFresh st k minSeq x) ∨ HasFreshBarrierSuffix st k minSeq xs

theorem probeEntriesRev_freshGe_of_all_fresh
    {st : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry}
    (hall : ∀ x ∈ xs, VolEntryFresh st k minSeq x) :
    (probeEntriesRev xs k).freshGe minSeq := by
  induction xs with
  | nil =>
      simp [probeEntriesRev, VolLookup.freshGe]
  | cons e rest ih =>
      simp only [probeEntriesRev]
      have hrest := ih (fun x hx => hall x (List.mem_cons_of_mem e hx))
      cases hr : probeEntriesRev rest k with
      | hit v' s' =>
          rw [hr] at hrest
          exact hrest
      | deleted =>
          trivial
      | miss =>
          have he_fr := hall e (List.mem_cons_self ..)
          cases e with
          | tomb ek =>
              by_cases hek : ek = k <;> simp [probeSingle, hek, VolLookup.freshGe]
          | live ek v' sq lc =>
              by_cases hek : ek = k
              · subst hek
                simp [probeSingle, VolLookup.freshGe, (he_fr rfl).1]
              · simp [probeSingle, hek, VolLookup.freshGe]
          | reinsert ek v' sq pLoc lc =>
              by_cases hek : ek = k
              · subst hek
                simp [probeSingle, VolLookup.freshGe, (he_fr rfl).1]
              · simp [probeSingle, hek, VolLookup.freshGe]

theorem probeEntriesRev_freshGe_of_hasFreshBarrierSuffix
    {st : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry}
    (hsuf : HasFreshBarrierSuffix st k minSeq xs) :
    (probeEntriesRev xs k).freshGe minSeq := by
  induction xs with
  | nil => cases hsuf
  | cons e rest ih =>
      rcases hsuf with hrest | ⟨_, he_fr, hall⟩
      · have hne :=
          probeEntriesRev_ne_miss_of_hasUnconditionalBarrier
            (hasUnconditionalBarrier_of_hasFreshBarrierSuffix hrest)
        have hfr := ih hrest
        simp only [probeEntriesRev]
        cases hr : probeEntriesRev rest k with
        | miss => exact absurd hr hne
        | deleted => trivial
        | hit v' s' => rw [hr] at hfr; exact hfr
      · apply probeEntriesRev_freshGe_of_all_fresh (st := st)
        intro x hx
        rcases List.mem_cons.mp hx with rfl | hx_rest
        · exact he_fr
        · exact hall x hx_rest

theorem probeEntriesRev_freshGe_of_volListFresh
    {st : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry}
    (hvlf : VolListFresh st k minSeq xs) :
    (probeEntriesRev xs k).freshGe minSeq := by
  rcases hvlf with hall | hsuf
  · exact probeEntriesRev_freshGe_of_all_fresh hall
  · exact probeEntriesRev_freshGe_of_hasFreshBarrierSuffix hsuf

theorem volListFresh_lift
    {st st' : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry}
    (hlift : ∀ x, VolEntryFresh st k minSeq x → VolEntryFresh st' k minSeq x)
    (hvlf : VolListFresh st k minSeq xs) :
    VolListFresh st' k minSeq xs := by
  rcases hvlf with hall | hsuf
  · left; exact fun x hx => hlift x (hall x hx)
  · right; exact hasFreshBarrierSuffix_lift hlift hsuf

theorem volListFresh_tail
    {st : State} {k : Key} {minSeq : Seqno} {e : VolEntry} {rest : List VolEntry}
    (hvlf : VolListFresh st k minSeq (e :: rest)) :
    VolListFresh st k minSeq rest := by
  rcases hvlf with hall | hsuf
  · left; exact fun x hx => hall x (List.mem_cons_of_mem e hx)
  · rcases hsuf with hrest | ⟨_, _, hall⟩
    · right; exact hrest
    · left; exact hall

theorem volListFresh_drop_succ
    {st : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry} {c : Nat}
    (hvlf : VolListFresh st k minSeq (xs.drop c)) :
    VolListFresh st k minSeq (xs.drop (c + 1)) := by
  induction xs generalizing c with
  | nil =>
      left; intro x hx; simp at hx
  | cons a rest ih =>
      cases c with
      | zero =>
          simpa using volListFresh_tail hvlf
      | succ c' =>
          simp only [List.drop_succ_cons] at hvlf ⊢
          exact ih hvlf

theorem volListFresh_append_barrier
    {st : State} {k : Key} {minSeq : Seqno} (xs : List VolEntry) {e : VolEntry}
    (hbar : isUnconditionalBarrier k e = true)
    (hvef : VolEntryFresh st k minSeq e) :
    VolListFresh st k minSeq (xs ++ [e]) :=
  Or.inr (hasFreshBarrierSuffix_append_barrier xs hbar hvef)

theorem volListFresh_append_fresh
    {st : State} {k : Key} {minSeq : Seqno} {xs : List VolEntry} {e : VolEntry}
    (hvlf : VolListFresh st k minSeq xs)
    (hvef : VolEntryFresh st k minSeq e) :
    VolListFresh st k minSeq (xs ++ [e]) := by
  rcases hvlf with hall | hsuf
  · left
    intro x hx
    rcases List.mem_append.mp hx with hx1 | hx2
    · exact hall x hx1
    · simp at hx2; subst hx2; exact hvef
  · right
    exact hasFreshBarrierSuffix_append_fresh hsuf hvef

/-- 3-phase monotonic write freshness invariant (`ActiveBarrier` -> `FlushingBarrier`
    -> `IndexFresh`) holding after `Put(k, v)` or `PutL2(k, v)` at `minSeq`, even
    when `active` already contained older unpublished entries for `k`. -/
structure MonotonicFreshInv (cfg : Config) (st : State) (k : Key) (minSeq : Seqno) : Prop where
  min_lt_next : minSeq < st.nextSeq
  gen_wf : DiskGenWf st
  routing : CanonicalRoutingWf cfg st.shards k
  cuts : ShardCutsWf (st.shards (appendShard cfg k))
  l1_fresh : ∀ e, st.l1 k = some e → minSeq ≤ e.seq
  active_flushed_fresh :
    VolListFresh st k minSeq
      ((st.shards (appendShard cfg k)).active.entries.drop
        (st.shards (appendShard cfg k)).active.flushedCut)
  phase :
    HasFreshBarrierSuffix st k minSeq
      ((st.shards (appendShard cfg k)).active.entries.drop
        (st.shards (appendShard cfg k)).active.publishedCut) ∨
    ((∀ e ∈ (st.shards (appendShard cfg k)).active.entries.drop
        (st.shards (appendShard cfg k)).active.publishedCut,
        VolEntryFresh st k minSeq e) ∧
      ∃ fb, (st.shards (appendShard cfg k)).flushing = some fb ∧
        VolListFresh st k minSeq (fb.entries.drop fb.flushedCut) ∧
        HasFreshBarrierSuffix st k minSeq (fb.entries.drop fb.publishedCut)) ∨
    ((∀ e ∈ (st.shards (appendShard cfg k)).active.entries.drop
        (st.shards (appendShard cfg k)).active.publishedCut,
        VolEntryFresh st k minSeq e) ∧
      (∀ ie, st.idx k = some ie → DiskFreshAt st k minSeq ie.loc) ∧
      ∀ fb, (st.shards (appendShard cfg k)).flushing = some fb →
        VolListFresh st k minSeq (fb.entries.drop fb.flushedCut) ∧
        ∀ e ∈ fb.entries.drop fb.publishedCut, VolEntryFresh st k minSeq e)

theorem evalGet_fresh_of_monotonicFreshInv
    {cfg : Config} {st : State} {k : Key} {minSeq : Seqno} {v : Val} {seq : Seqno}
    (hinv : MonotonicFreshInv cfg st k minSeq)
    (hget : evalGet cfg st k = some (v, seq)) :
    minSeq ≤ seq := by
  have hact_probe_fr : (probeBuffer (st.shards (appendShard cfg k)).active k).freshGe minSeq :=
    probeEntriesRev_freshGe_of_volListFresh hinv.active_flushed_fresh
  unfold evalGet at hget
  cases hl1 : st.l1 k with
  | some e =>
      rw [hl1] at hget
      injection hget with hpair
      injection hpair with _ hseq
      subst hseq
      exact hinv.l1_fresh e hl1
  | none =>
      rw [hl1] at hget
      dsimp at hget
      rcases hinv.phase with hact_suf | ⟨_, fb, hfl, hfb_vlf, hfb_suf⟩ | ⟨_, hidx_fr, hfb_all⟩
      · have hact_ne :=
          probeEntriesRev_ne_miss_of_hasUnconditionalBarrier
            (hasUnconditionalBarrier_of_hasFreshBarrierSuffix hact_suf)
        have hsplit := list_drop_split_at (st.shards (appendShard cfg k)).active.entries
          hinv.cuts.act_flush_le_pub
        have hp_ne : probeBuffer (st.shards (appendShard cfg k)).active k ≠ .miss := by
          unfold probeBuffer
          rw [hsplit, probeEntriesRev_append]
          cases h : probeEntriesRev ((st.shards (appendShard cfg k)).active.entries.drop
              (st.shards (appendShard cfg k)).active.publishedCut) k with
          | miss => exact absurd h hact_ne
          | hit _ _ => intro hc; cases hc
          | deleted => intro hc; cases hc
        cases hp_act : probeBuffer (st.shards (appendShard cfg k)).active k with
        | miss => exact absurd hp_act hp_ne
        | deleted => rw [hp_act] at hget; cases hget
        | hit v' s' =>
            rw [hp_act] at hget hact_probe_fr
            injection hget with hp2
            injection hp2 with _ hs
            subst hs
            exact hact_probe_fr
      · have hfb_ne :=
          probeEntriesRev_ne_miss_of_hasUnconditionalBarrier
            (hasUnconditionalBarrier_of_hasFreshBarrierSuffix hfb_suf)
        have hfb_fr : (probeBuffer fb k).freshGe minSeq :=
          probeEntriesRev_freshGe_of_volListFresh hfb_vlf
        cases hp_act : probeBuffer (st.shards (appendShard cfg k)).active k with
        | hit v' s' =>
            rw [hp_act] at hget hact_probe_fr
            injection hget with hp2
            injection hp2 with _ hs
            subst hs
            exact hact_probe_fr
        | deleted => rw [hp_act] at hget; cases hget
        | miss =>
            rw [hp_act] at hget
            unfold evalFlushingAndIndex at hget
            rw [hfl] at hget
            dsimp at hget
            have hfb_cuts := hinv.cuts.flushing_cuts fb hfl
            have hsplit := list_drop_split_at fb.entries hfb_cuts.1
            have hp_fb_ne : probeBuffer fb k ≠ .miss := by
              unfold probeBuffer
              rw [hsplit, probeEntriesRev_append]
              cases h : probeEntriesRev (fb.entries.drop fb.publishedCut) k with
              | miss => exact absurd h hfb_ne
              | hit _ _ => intro hc; cases hc
              | deleted => intro hc; cases hc
            cases hp_fb : probeBuffer fb k with
            | miss => exact absurd hp_fb hp_fb_ne
            | deleted => rw [hp_fb] at hget; cases hget
            | hit v' s' =>
                rw [hp_fb] at hget hfb_fr
                injection hget with hp2
                injection hp2 with _ hs
                subst hs
                exact hfb_fr
      · cases hp_act : probeBuffer (st.shards (appendShard cfg k)).active k with
        | hit v' s' =>
            rw [hp_act] at hget hact_probe_fr
            injection hget with hp2
            injection hp2 with _ hs
            subst hs
            exact hact_probe_fr
        | deleted => rw [hp_act] at hget; cases hget
        | miss =>
            rw [hp_act] at hget
            unfold evalFlushingAndIndex at hget
            cases hfl : (st.shards (appendShard cfg k)).flushing with
            | none =>
                rw [hfl] at hget
                dsimp [evalIndexRead] at hget
                cases hidx : st.idx k with
                | none => rw [hidx] at hget; cases hget
                | some ie =>
                    rw [hidx] at hget
                    exact hidx_fr ie hidx v seq hget
            | some fb =>
                rw [hfl] at hget
                dsimp at hget
                have hfb_fr : (probeBuffer fb k).freshGe minSeq :=
                  probeEntriesRev_freshGe_of_volListFresh (hfb_all fb hfl).1
                cases hp_fb : probeBuffer fb k with
                | hit v' s' =>
                    rw [hp_fb] at hget hfb_fr
                    injection hget with hp2
                    injection hp2 with _ hs
                    subst hs
                    exact hfb_fr
                | deleted => rw [hp_fb] at hget; cases hget
                | miss =>
                    rw [hp_fb] at hget
                    dsimp [evalIndexRead] at hget
                    cases hidx : st.idx k with
                    | none => rw [hidx] at hget; cases hget
                    | some ie =>
                        rw [hidx] at hget
                        exact hidx_fr ie hidx v seq hget

theorem monotonicFreshInv_after_put
    {cfg : Config} {st st' : State} {k : Key} {v : Val} {minSeq : Seqno}
    (hle_seq : minSeq ≤ st.nextSeq)
    (hgen : DiskGenWf st)
    (hrouting : CanonicalRoutingWf cfg st.shards k)
    (hcuts : ShardCutsWf (st.shards (appendShard cfg k)))
    (hstep : step cfg st (.put k v) = some st') :
    MonotonicFreshInv cfg st' k minSeq := by
  have hgen' := diskGenWf_step hgen hstep
  have hrout' := canonicalRoutingWf_step hrouting hstep
  have hcuts' := shardCutsWf_step hcuts hstep
  simp only [step] at hstep; cases hstep
  have hnew_vef :
      VolEntryFresh
        { st with
          nextSeq := st.nextSeq + 1
          l1 := l1Publish st.l1 k v st.nextSeq
          shards := updateShard st.shards (appendShard cfg k)
            { (st.shards (appendShard cfg k)) with
              active :=
                { (st.shards (appendShard cfg k)).active with
                  entries :=
                    (st.shards (appendShard cfg k)).active.entries ++
                      [.live k v st.nextSeq
                        { regionId := (st.shards (appendShard cfg k)).active.regionId
                          offset := (st.shards (appendShard cfg k)).nextOffset
                          sizeClass := 1 }] }
              nextOffset := (st.shards (appendShard cfg k)).nextOffset + 32 }
          disk := writeDisk st.disk
            { regionId := (st.shards (appendShard cfg k)).active.regionId
              offset := (st.shards (appendShard cfg k)).nextOffset
              sizeClass := 1 }
            { regionGen := (st.shards (appendShard cfg k)).active.regionGen
              key := k, val := v, seq := st.nextSeq, crcValid := true } }
        k minSeq
        (.live k v st.nextSeq
          { regionId := (st.shards (appendShard cfg k)).active.regionId
            offset := (st.shards (appendShard cfg k)).nextOffset
            sizeClass := 1 }) := by
    intro _
    refine ⟨hle_seq, ?_⟩
    intro v' s' hread
    simp only [readDiskValidated_mk, readDiskWithGen, writeDisk_self] at hread
    split at hread; · cases hread
    split at hread
    · injection hread with hp; injection hp with _ hs; subst hs; exact hle_seq
    · cases hread
  refine
    { min_lt_next := Nat.lt_succ_of_le hle_seq
      gen_wf := hgen'
      routing := hrout'
      cuts := hcuts'
      l1_fresh := ?_
      active_flushed_fresh := ?_
      phase := ?_ }
  · intro e he
    simp only [l1Publish, ↓reduceIte] at he
    cases hcur : st.l1 k with
    | none =>
        rw [hcur] at he; injection he with he_eq; subst he_eq; exact hle_seq
    | some cur =>
        rw [hcur] at he; dsimp at he
        by_cases hle_cur : st.nextSeq ≤ cur.seq
        · simp only [hle_cur, ↓reduceIte] at he
          injection he with he_eq; subst he_eq
          exact Nat.le_trans hle_seq hle_cur
        · simp only [hle_cur, ↓reduceIte] at he
          injection he with he_eq; subst he_eq; exact hle_seq
  · simp only [updateShard_self]
    have hle : (st.shards (appendShard cfg k)).active.flushedCut ≤
        (st.shards (appendShard cfg k)).active.entries.length := by
      have := hcuts.act_flush_le_pub; have := hcuts.act_pub_le_len; omega
    rw [List.drop_append_of_le_length hle]
    exact volListFresh_append_barrier _ (by simp [isUnconditionalBarrier]) hnew_vef
  · left
    simp only [updateShard_self]
    rw [List.drop_append_of_le_length hcuts.act_pub_le_len]
    exact hasFreshBarrierSuffix_append_barrier _ (by simp [isUnconditionalBarrier]) hnew_vef

theorem monotonicFreshInv_after_putL2
    {cfg : Config} {st st' : State} {k : Key} {v : Val} {minSeq : Seqno}
    (hle_seq : minSeq ≤ st.nextSeq)
    (hgen : DiskGenWf st)
    (hrouting : CanonicalRoutingWf cfg st.shards k)
    (hcuts : ShardCutsWf (st.shards (appendShard cfg k)))
    (hstep : step cfg st (.putL2 k v) = some st') :
    MonotonicFreshInv cfg st' k minSeq := by
  have hgen' := diskGenWf_step hgen hstep
  have hrout' := canonicalRoutingWf_step hrouting hstep
  have hcuts' := shardCutsWf_step hcuts hstep
  simp only [step] at hstep; cases hstep
  have hnew_vef :
      VolEntryFresh
        { st with
          nextSeq := st.nextSeq + 1
          l1 := l1Delete st.l1 k st.nextSeq
          shards := updateShard st.shards (appendShard cfg k)
            { (st.shards (appendShard cfg k)) with
              active :=
                { (st.shards (appendShard cfg k)).active with
                  entries :=
                    (st.shards (appendShard cfg k)).active.entries ++
                      [.live k v st.nextSeq
                        { regionId := (st.shards (appendShard cfg k)).active.regionId
                          offset := (st.shards (appendShard cfg k)).nextOffset
                          sizeClass := 1 }] }
              nextOffset := (st.shards (appendShard cfg k)).nextOffset + 32 }
          disk := writeDisk st.disk
            { regionId := (st.shards (appendShard cfg k)).active.regionId
              offset := (st.shards (appendShard cfg k)).nextOffset
              sizeClass := 1 }
            { regionGen := (st.shards (appendShard cfg k)).active.regionGen
              key := k, val := v, seq := st.nextSeq, crcValid := true } }
        k minSeq
        (.live k v st.nextSeq
          { regionId := (st.shards (appendShard cfg k)).active.regionId
            offset := (st.shards (appendShard cfg k)).nextOffset
            sizeClass := 1 }) := by
    intro _
    refine ⟨hle_seq, ?_⟩
    intro v' s' hread
    simp only [readDiskValidated_mk, readDiskWithGen, writeDisk_self] at hread
    split at hread; · cases hread
    split at hread
    · injection hread with hp; injection hp with _ hs; subst hs; exact hle_seq
    · cases hread
  refine
    { min_lt_next := Nat.lt_succ_of_le hle_seq
      gen_wf := hgen'
      routing := hrout'
      cuts := hcuts'
      l1_fresh := ?_
      active_flushed_fresh := ?_
      phase := ?_ }
  · intro e he
    simp only [l1Delete, ↓reduceIte] at he
    cases hcur : st.l1 k with
    | none => rw [hcur] at he; cases he
    | some cur =>
        rw [hcur] at he; dsimp at he
        by_cases hle_cur : cur.seq ≤ st.nextSeq
        · simp [hle_cur] at he
        · simp only [hle_cur, ↓reduceIte] at he
          injection he with he_eq; subst he_eq
          exact Nat.le_trans hle_seq (Nat.le_of_not_le hle_cur)
  · simp only [updateShard_self]
    have hle : (st.shards (appendShard cfg k)).active.flushedCut ≤
        (st.shards (appendShard cfg k)).active.entries.length := by
      have := hcuts.act_flush_le_pub; have := hcuts.act_pub_le_len; omega
    rw [List.drop_append_of_le_length hle]
    exact volListFresh_append_barrier _ (by simp [isUnconditionalBarrier]) hnew_vef
  · left
    simp only [updateShard_self]
    rw [List.drop_append_of_le_length hcuts.act_pub_le_len]
    exact hasFreshBarrierSuffix_append_barrier _ (by simp [isUnconditionalBarrier]) hnew_vef

theorem gReinsert_false_of_stale_reinsert
    {cfg : Config} {st : State} {k : Key} {minSeq : Seqno}
    {v : Val} {origSeq : Seqno} {prevLoc : Loc}
    (hinv : MonotonicFreshInv cfg st k minSeq)
    (hvalid : readDiskValidated st k prevLoc = some (v, origSeq))
    (hstale : origSeq < minSeq) :
    ((!shardHasUnflushed (st.shards (appendShard cfg k)) k) &&
      idxContainsExact st.idx k prevLoc) = false := by
  rcases hinv.phase with hact_suf | ⟨_, fb, hfl, _, hfb_suf⟩ | ⟨_, hidx_fr, _⟩
  · have hact_ne :=
      probeEntriesRev_ne_miss_of_hasUnconditionalBarrier
        (hasUnconditionalBarrier_of_hasFreshBarrierSuffix hact_suf)
    have hsplit := list_drop_split_at (st.shards (appendShard cfg k)).active.entries
      hinv.cuts.act_flush_le_pub
    have hp_ne : probeBuffer (st.shards (appendShard cfg k)).active k ≠ .miss := by
      unfold probeBuffer
      rw [hsplit, probeEntriesRev_append]
      cases h : probeEntriesRev ((st.shards (appendShard cfg k)).active.entries.drop
          (st.shards (appendShard cfg k)).active.publishedCut) k with
      | miss => exact absurd h hact_ne
      | hit _ _ => intro hc; cases hc
      | deleted => intro hc; cases hc
    have hunf := bufHasUnflushed_true_of_probe_ne_miss hp_ne
    simp [shardHasUnflushed, hunf]
  · have hfb_ne :=
      probeEntriesRev_ne_miss_of_hasUnconditionalBarrier
        (hasUnconditionalBarrier_of_hasFreshBarrierSuffix hfb_suf)
    have hfb_cuts := hinv.cuts.flushing_cuts fb hfl
    have hsplit := list_drop_split_at fb.entries hfb_cuts.1
    have hp_ne : probeBuffer fb k ≠ .miss := by
      unfold probeBuffer
      rw [hsplit, probeEntriesRev_append]
      cases h : probeEntriesRev (fb.entries.drop fb.publishedCut) k with
      | miss => exact absurd h hfb_ne
      | hit _ _ => intro hc; cases hc
      | deleted => intro hc; cases hc
    have hunf := bufHasUnflushed_true_of_probe_ne_miss hp_ne
    simp [shardHasUnflushed, hfl, hunf]
  · cases hidx : st.idx k with
    | none => simp [idxContainsExact, hidx]
    | some ie =>
        by_cases hloc : ie.loc = prevLoc
        · subst hloc
          have hle_orig := hidx_fr ie hidx v origSeq hvalid
          exact absurd hle_orig (Nat.not_le_of_lt hstale)
        · simp [idxContainsExact, hidx, hloc]

private theorem volEntryFresh_sameDisk
    {st : State} {k : Key} {minSeq : Seqno}
    {ns' : Seqno} {l1' : Key → Option L1Entry} {shards' : ShardId → ShardStage}
    {idx' : Key → Option IdxEntry} {e : VolEntry}
    (hold : VolEntryFresh st k minSeq e) :
    VolEntryFresh
      { st with nextSeq := ns', l1 := l1', shards := shards', idx := idx' } k minSeq e := by
  cases e <;> exact hold

private theorem monotonicFreshInv_sameShardsSameDisk
    {cfg : Config} {st : State} {k : Key} {minSeq : Seqno}
    {ns' : Seqno} {l1' : Key → Option L1Entry} {idx' : Key → Option IdxEntry}
    (hinv : MonotonicFreshInv cfg st k minSeq)
    (hmin_lt : minSeq < ns')
    (hgen' : DiskGenWf { st with nextSeq := ns', l1 := l1', idx := idx' })
    (hl1' : ∀ en, l1' k = some en → minSeq ≤ en.seq)
    (hidx_pres : (∀ ie, st.idx k = some ie → DiskFreshAt st k minSeq ie.loc) →
      ∀ ie, idx' k = some ie → DiskFreshAt st k minSeq ie.loc) :
    MonotonicFreshInv cfg { st with nextSeq := ns', l1 := l1', idx := idx' } k minSeq := by
  refine
    { min_lt_next := hmin_lt
      gen_wf := hgen'
      routing := hinv.routing
      cuts := hinv.cuts
      l1_fresh := hl1'
      active_flushed_fresh :=
        volListFresh_lift (fun _ => volEntryFresh_sameDisk) hinv.active_flushed_fresh
      phase := ?_ }
  rcases hinv.phase with h1 | ⟨hact_uf, fb, hfl, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
  · left
    exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
  · right; left
    exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
      fb, hfl,
      volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
      hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hfb_suf⟩
  · right; right
    exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
      hidx_pres hidx,
      fun fb hfb =>
        ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) (hfb_all fb hfb).1,
         fun x hx => volEntryFresh_sameDisk ((hfb_all fb hfb).2 x hx)⟩⟩

private theorem monotonicFreshInv_append_entry
    {cfg : Config} {st : State} {k : Key} {minSeq : Seqno}
    {e : VolEntry} {s' : ShardId} {nextOff : Nat}
    {ns' : Seqno} {l1' : Key → Option L1Entry} {idx' : Key → Option IdxEntry}
    {disk' : Loc → Option DiskRecord}
    (hinv : MonotonicFreshInv cfg st k minSeq)
    (hmin_lt : minSeq < ns')
    (hgen' : DiskGenWf
      { st with
        nextSeq := ns', l1 := l1',
        shards := updateShard st.shards s'
          { (st.shards s') with
            active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
            nextOffset := nextOff },
        idx := idx', disk := disk' })
    (hrout' : CanonicalRoutingWf cfg
      (updateShard st.shards s'
        { (st.shards s') with
          active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
          nextOffset := nextOff }) k)
    (hl1' : ∀ en, l1' k = some en → minSeq ≤ en.seq)
    (hdisk_pres : ∀ loc, DiskFreshAt st k minSeq loc →
      DiskFreshAt
        { st with
          nextSeq := ns', l1 := l1',
          shards := updateShard st.shards s'
            { (st.shards s') with
              active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
              nextOffset := nextOff },
          idx := idx', disk := disk' } k minSeq loc)
    (he_fresh : VolEntryFresh
      { st with
        nextSeq := ns', l1 := l1',
        shards := updateShard st.shards s'
          { (st.shards s') with
            active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
            nextOffset := nextOff },
        idx := idx', disk := disk' } k minSeq e)
    (hidx_pres : (∀ ie, st.idx k = some ie → DiskFreshAt st k minSeq ie.loc) →
      ∀ ie, idx' k = some ie →
        DiskFreshAt
          { st with
            nextSeq := ns', l1 := l1',
            shards := updateShard st.shards s'
              { (st.shards s') with
                active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
                nextOffset := nextOff },
            idx := idx', disk := disk' } k minSeq ie.loc) :
    MonotonicFreshInv cfg
      { st with
        nextSeq := ns', l1 := l1',
        shards := updateShard st.shards s'
          { (st.shards s') with
            active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
            nextOffset := nextOff },
        idx := idx', disk := disk' } k minSeq := by
  have lift_vef : ∀ x, VolEntryFresh st k minSeq x →
      VolEntryFresh
        { st with
          nextSeq := ns', l1 := l1',
          shards := updateShard st.shards s'
            { (st.shards s') with
              active := { (st.shards s').active with entries := (st.shards s').active.entries ++ [e] }
              nextOffset := nextOff },
          idx := idx', disk := disk' } k minSeq x := by
    intro x hx
    cases x with
    | tomb _ => trivial
    | live ek _ sq lc =>
        intro hek; rcases hx hek with ⟨hsq, hdf⟩; exact ⟨hsq, hdisk_pres lc hdf⟩
    | reinsert ek _ sq _ lc =>
        intro hek; rcases hx hek with ⟨hsq, hdf⟩; exact ⟨hsq, hdisk_pres lc hdf⟩
  by_cases hs : appendShard cfg k = s'
  · have hpub_le : (st.shards s').active.publishedCut ≤ (st.shards s').active.entries.length :=
      hs ▸ hinv.cuts.act_pub_le_len
    have hfl_le : (st.shards s').active.flushedCut ≤ (st.shards s').active.entries.length := by
      have h1 := hs ▸ hinv.cuts.act_flush_le_pub
      omega
    refine
      { min_lt_next := hmin_lt
        gen_wf := hgen'
        routing := hrout'
        cuts := by
          dsimp; rw [hs, updateShard_self]
          exact shardCutsWf_append_active e nextOff (hs ▸ hinv.cuts)
        l1_fresh := hl1'
        active_flushed_fresh := ?_
        phase := ?_ }
    · dsimp; rw [hs, updateShard_self, List.drop_append_of_le_length hfl_le]
      exact volListFresh_append_fresh
        (volListFresh_lift lift_vef (hs ▸ hinv.active_flushed_fresh)) he_fresh
    · dsimp; rw [hs, updateShard_self, List.drop_append_of_le_length hpub_le]
      have hphase := hinv.phase; rw [hs] at hphase
      rcases hphase with h1 | ⟨hact_uf, fb, hfl, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
      · left
        exact hasFreshBarrierSuffix_append_fresh (hasFreshBarrierSuffix_lift lift_vef h1) he_fresh
      · right; left
        refine ⟨?_, fb, hfl, volListFresh_lift lift_vef hfb_vlf,
          hasFreshBarrierSuffix_lift lift_vef hfb_suf⟩
        intro x hx
        rcases List.mem_append.mp hx with hx1 | hx2
        · exact lift_vef x (hact_uf x hx1)
        · simp at hx2; subst hx2; exact he_fresh
      · right; right
        refine ⟨?_, hidx_pres hidx, fun fb hfb =>
          ⟨volListFresh_lift lift_vef (hfb_all fb hfb).1,
           fun x hx => lift_vef x ((hfb_all fb hfb).2 x hx)⟩⟩
        intro x hx
        rcases List.mem_append.mp hx with hx1 | hx2
        · exact lift_vef x (hact_uf x hx1)
        · simp at hx2; subst hx2; exact he_fresh
  · refine
      { min_lt_next := hmin_lt
        gen_wf := hgen'
        routing := hrout'
        cuts := by dsimp; rw [updateShard_ne _ _ hs]; exact hinv.cuts
        l1_fresh := hl1'
        active_flushed_fresh := by
          dsimp; rw [updateShard_ne _ _ hs]
          exact volListFresh_lift lift_vef hinv.active_flushed_fresh
        phase := ?_ }
    dsimp; rw [updateShard_ne _ _ hs]
    rcases hinv.phase with h1 | ⟨hact_uf, fb, hfl, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
    · left
      exact hasFreshBarrierSuffix_lift lift_vef h1
    · right; left
      exact ⟨fun x hx => lift_vef x (hact_uf x hx),
        fb, hfl,
        volListFresh_lift lift_vef hfb_vlf,
        hasFreshBarrierSuffix_lift lift_vef hfb_suf⟩
    · right; right
      exact ⟨fun x hx => lift_vef x (hact_uf x hx),
        hidx_pres hidx,
        fun fb hfb =>
          ⟨volListFresh_lift lift_vef (hfb_all fb hfb).1,
           fun x hx => lift_vef x ((hfb_all fb hfb).2 x hx)⟩⟩

theorem monotonicFreshInv_step
    {cfg : Config} {st st' : State} {k : Key} {minSeq : Seqno} {ev : Event}
    (hinv : MonotonicFreshInv cfg st k minSeq)
    (hstep : step cfg st ev = some st') :
    MonotonicFreshInv cfg st' k minSeq := by
  have hgen' := diskGenWf_step hinv.gen_wf hstep
  have hrout' := canonicalRoutingWf_step hinv.routing hstep
  have hcuts' := shardCutsWf_step hinv.cuts hstep
  have hle_next : minSeq ≤ st.nextSeq := Nat.le_of_lt hinv.min_lt_next
  cases ev with
  | put k' v' =>
      by_cases hk : k' = k
      · subst hk
        exact monotonicFreshInv_after_put hle_next
          hinv.gen_wf hinv.routing hinv.cuts hstep
      · simp only [step] at hstep; cases hstep
        exact monotonicFreshInv_append_entry hinv
          (Nat.lt_succ_of_lt hinv.min_lt_next) hgen' hrout'
          (by intro en hen; simp [l1Publish, Ne.symm hk] at hen; exact hinv.l1_fresh en hen)
          (fun _ hdf => diskFreshAt_writeDisk_fresh (fun h => absurd h hk) hdf)
          (by intro h; exact absurd h hk)
          (fun hidx ie hie => diskFreshAt_writeDisk_fresh (fun h => absurd h hk) (hidx ie hie))
  | putL2 k' v' =>
      by_cases hk : k' = k
      · subst hk
        exact monotonicFreshInv_after_putL2 hle_next
          hinv.gen_wf hinv.routing hinv.cuts hstep
      · simp only [step] at hstep; cases hstep
        exact monotonicFreshInv_append_entry hinv
          (Nat.lt_succ_of_lt hinv.min_lt_next) hgen' hrout'
          (by intro en hen; simp [l1Delete, Ne.symm hk] at hen; exact hinv.l1_fresh en hen)
          (fun _ hdf => diskFreshAt_writeDisk_fresh (fun h => absurd h hk) hdf)
          (by intro h; exact absurd h hk)
          (fun hidx ie hie => diskFreshAt_writeDisk_fresh (fun h => absurd h hk) (hidx ie hie))
  | delete k' contended =>
      simp only [step] at hstep
      have hl1' : ∀ en, l1Delete st.l1 k' st.nextSeq k = some en → minSeq ≤ en.seq := by
        intro en hen
        by_cases hk : k = k'
        · subst hk
          simp only [l1Delete, ↓reduceIte] at hen
          cases hcur : st.l1 k with
          | none => rw [hcur] at hen; cases hen
          | some cur =>
              rw [hcur] at hen
              by_cases hle_c : cur.seq ≤ st.nextSeq
              · simp [hle_c] at hen
              · simp only [hle_c, ↓reduceIte] at hen
                injection hen with heq; subst heq; exact hinv.l1_fresh cur hcur
        · simp [l1Delete, hk] at hen
          exact hinv.l1_fresh en hen
      split at hstep
      · cases hstep
        by_cases hk : k' = k
        · subst hk
          refine
            { min_lt_next := Nat.lt_succ_of_lt hinv.min_lt_next
              gen_wf := hgen'
              routing := hrout'
              cuts := hcuts'
              l1_fresh := hl1'
              active_flushed_fresh := by
                simp only [updateShard_self]
                have hle : (st.shards (appendShard cfg k')).active.flushedCut ≤
                    (st.shards (appendShard cfg k')).active.entries.length := by
                  have := hinv.cuts.act_flush_le_pub; have := hinv.cuts.act_pub_le_len; omega
                rw [List.drop_append_of_le_length hle]
                exact volListFresh_append_barrier _ (by simp [isUnconditionalBarrier]) trivial
              phase := ?_ }
          left
          simp only [updateShard_self]
          rw [List.drop_append_of_le_length hinv.cuts.act_pub_le_len]
          exact hasFreshBarrierSuffix_append_barrier _ (by simp [isUnconditionalBarrier]) trivial
        · exact monotonicFreshInv_append_entry hinv
            (Nat.lt_succ_of_lt hinv.min_lt_next) hgen' hrout' hl1'
            (fun _ hdf => hdf)
            trivial
            (by
              intro hidx ie hie
              split at hie
              · exact hidx ie hie
              · simp [idxDelete, Ne.symm hk] at hie; exact hidx ie hie)
      · cases hstep
        exact monotonicFreshInv_sameShardsSameDisk hinv
          (Nat.lt_succ_of_lt hinv.min_lt_next) hgen' hl1'
          (by
            intro hidx ie hie
            by_cases hk : k = k'
            · subst hk; simp [idxDelete] at hie
            · simp [idxDelete, hk] at hie; exact hidx ie hie)
  | getPromote k' promoteL1 touchHeat =>
      simp only [step] at hstep; cases hstep
      apply monotonicFreshInv_sameShardsSameDisk hinv hinv.min_lt_next hgen'
      · intro en hen
        by_cases hp : promoteL1 = true
        · simp only [hp, ↓reduceIte] at hen
          by_cases hk : k = k'
          · subst hk
            cases hl1 : st.l1 k with
            | some cur =>
                rw [hl1] at hen
                cases evalGet cfg st k <;>
                  (dsimp at hen; rw [hl1] at hen; injection hen with heq; subst heq)
                · exact hinv.l1_fresh cur hl1
                · exact hinv.l1_fresh cur hl1
            | none =>
                rw [hl1] at hen
                cases hget : evalGet cfg st k with
                | none => rw [hget] at hen; dsimp at hen; rw [hl1] at hen; cases hen
                | some pair =>
                    rcases pair with ⟨v_obs, s_obs⟩
                    rw [hget] at hen; dsimp at hen
                    simp only [l1Promote, ↓reduceIte, hl1] at hen
                    injection hen with heq; subst heq
                    exact evalGet_fresh_of_monotonicFreshInv hinv hget
          · cases hcur : st.l1 k' with
            | some _ =>
                cases evalGet cfg st k' <;>
                  (simp [hcur] at hen; exact hinv.l1_fresh en hen)
            | none =>
                cases hev : evalGet cfg st k' with
                | none =>
                    simp [hcur, hev] at hen; exact hinv.l1_fresh en hen
                | some pair =>
                    rcases pair with ⟨v_p, s_p⟩
                    simp [hcur, hev, l1Promote, hk] at hen
                    exact hinv.l1_fresh en hen
        · simp [hp] at hen; exact hinv.l1_fresh en hen
      · intro hidx ie hie
        cases touchHeat
        · simp at hie; exact hidx ie hie
        · simp only [↓reduceIte, idxTouch] at hie
          by_cases hk : k = k'
          · subst hk
            simp only [↓reduceIte] at hie
            cases hcur : st.idx k with
            | none => rw [hcur] at hie; cases hie
            | some cur =>
                rw [hcur] at hie; dsimp at hie
                by_cases hh : cur.hot = true
                · simp [hh] at hie; subst hie; exact hidx cur hcur
                · by_cases hs : cur.seen = true
                  · simp [hh, hs] at hie; subst hie; exact hidx cur hcur
                  · simp [hh, hs] at hie; subst hie; exact hidx cur hcur
          · simp [hk] at hie; exact hidx ie hie
  | l1Evict k' =>
      simp only [step] at hstep; cases hstep
      exact monotonicFreshInv_sameShardsSameDisk hinv hinv.min_lt_next hgen'
        (by
          intro en hen
          by_cases hk : k = k'
          · subst hk; simp [l1Evict] at hen
          · simp [l1Evict, hk] at hen; exact hinv.l1_fresh en hen)
        (fun hidx => hidx)
  | cuckooEvict k' =>
      simp only [step] at hstep; cases hstep
      exact monotonicFreshInv_sameShardsSameDisk hinv hinv.min_lt_next hgen' hinv.l1_fresh
        (by
          intro hidx ie hie
          by_cases hk : k = k'
          · subst hk; simp [idxDelete] at hie
          · simp [idxDelete, hk] at hie; exact hidx ie hie)
  | rotateSealToFlushing s' newRegion =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      rename_i hfl_none
      split at hstep; · cases hstep
      split at hstep; · cases hstep
      cases hstep
      have lift_vef_rot : ∀ x, VolEntryFresh st k minSeq x →
          VolEntryFresh
            { st with
              nextSeq := st.nextSeq + 1
              shards := updateShard st.shards s'
                { active := VolBuffer.empty newRegion st.nextSeq
                  flushing := some (st.shards s').active
                  nextOffset := 0 }
              regionGen := updateGen st.regionGen newRegion st.nextSeq } k minSeq x := by
        intro x hx
        cases x with
        | tomb _ => trivial
        | live ek _ sq lc =>
            intro hek; rcases hx hek with ⟨hsq, hdf⟩
            exact ⟨hsq, diskFreshAt_updateGen_fresh hinv.gen_wf hdf⟩
        | reinsert ek _ sq _ lc =>
            intro hek; rcases hx hek with ⟨hsq, hdf⟩
            exact ⟨hsq, diskFreshAt_updateGen_fresh hinv.gen_wf hdf⟩
      by_cases hs : appendShard cfg k = s'
      · refine
          { min_lt_next := Nat.lt_succ_of_lt hinv.min_lt_next
            gen_wf := hgen'
            routing := hrout'
            cuts := hcuts'
            l1_fresh := hinv.l1_fresh
            active_flushed_fresh := by
              dsimp; rw [hs, updateShard_self]
              left; intro x hx; simp [VolBuffer.empty] at hx
            phase := ?_ }
        dsimp; rw [hs, updateShard_self]
        have hfl_eq : (st.shards s').flushing = none := by
          cases h : (st.shards s').flushing <;> simp [h] at hfl_none ⊢
        have hphase := hinv.phase; rw [hs] at hphase
        rcases hphase with h1 | ⟨_, fb, hfl, _⟩ | ⟨hact_uf, hidx, _⟩
        · right; left
          exact ⟨by intro x hx; simp [VolBuffer.empty] at hx,
            (st.shards s').active, rfl,
            volListFresh_lift lift_vef_rot (hs ▸ hinv.active_flushed_fresh),
            hasFreshBarrierSuffix_lift lift_vef_rot h1⟩
        · rw [hfl_eq] at hfl; cases hfl
        · right; right
          refine ⟨by intro x hx; simp [VolBuffer.empty] at hx,
            fun ie hie => diskFreshAt_updateGen_fresh hinv.gen_wf (hidx ie hie), ?_⟩
          intro fb hfb
          injection hfb with hfb_eq; subst hfb_eq
          exact ⟨volListFresh_lift lift_vef_rot (hs ▸ hinv.active_flushed_fresh),
            fun x hx => lift_vef_rot x (hact_uf x hx)⟩
      · refine
          { min_lt_next := Nat.lt_succ_of_lt hinv.min_lt_next
            gen_wf := hgen'
            routing := hrout'
            cuts := hcuts'
            l1_fresh := hinv.l1_fresh
            active_flushed_fresh := by
              dsimp; rw [updateShard_ne _ _ hs]
              exact volListFresh_lift lift_vef_rot hinv.active_flushed_fresh
            phase := ?_ }
        dsimp; rw [updateShard_ne _ _ hs]
        rcases hinv.phase with h1 | ⟨hact_uf, fb, hfl, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
        · left
          exact hasFreshBarrierSuffix_lift lift_vef_rot h1
        · right; left
          exact ⟨fun x hx => lift_vef_rot x (hact_uf x hx),
            fb, hfl,
            volListFresh_lift lift_vef_rot hfb_vlf,
            hasFreshBarrierSuffix_lift lift_vef_rot hfb_suf⟩
        · right; right
          exact ⟨fun x hx => lift_vef_rot x (hact_uf x hx),
            fun ie hie => diskFreshAt_updateGen_fresh hinv.gen_wf (hidx ie hie),
            fun fb hfb =>
              ⟨volListFresh_lift lift_vef_rot (hfb_all fb hfb).1,
               fun x hx => lift_vef_rot x ((hfb_all fb hfb).2 x hx)⟩⟩
  | publishFlushingStep s' =>
      simp only [step] at hstep
      cases hfl : (st.shards s').flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          cases hget : fb.entries[fb.publishedCut]? with
          | none => simp [hget] at hstep
          | some e =>
              simp only [hget] at hstep; cases hstep
              have he_mem : e ∈ fb.entries := List.mem_of_getElem? hget
              have hdrop_eq := list_drop_eq_getElem_cons fb.entries fb.publishedCut e hget
              by_cases hs : appendShard cfg k = s'
              · refine
                  { min_lt_next := hinv.min_lt_next
                    gen_wf := hgen'
                    routing := hrout'
                    cuts := hcuts'
                    l1_fresh := hinv.l1_fresh
                    active_flushed_fresh := by
                      dsimp; rw [hs, updateShard_self]
                      exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                        (hs ▸ hinv.active_flushed_fresh)
                    phase := ?_ }
                dsimp; rw [hs, updateShard_self]
                have hphase := hinv.phase; rw [hs] at hphase
                rcases hphase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
                · left
                  exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
                · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
                  rw [hdrop_eq] at hfb_suf
                  rcases hfb_suf with hrest_suf | ⟨he_bar, he_vef, htail_uf⟩
                  · right; left
                    exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                      _, rfl,
                      volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
                      hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hrest_suf⟩
                  · right; right
                    refine ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                      applyVolEntryToIdx_fresh_of_barrier he_bar he_vef, ?_⟩
                    intro fb' hfb'
                    injection hfb' with hfb'_eq; subst hfb'_eq
                    exact ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
                      fun x hx => volEntryFresh_sameDisk (htail_uf x hx)⟩
                · have hfb_info := hfb_all fb hfl
                  have he_drop : e ∈ fb.entries.drop fb.publishedCut := by
                    rw [hdrop_eq]; exact List.mem_cons_self ..
                  have he_vef := hfb_info.2 e he_drop
                  right; right
                  refine ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                    applyVolEntryToIdx_preserves_phase3 he_vef hidx, ?_⟩
                  intro fb' hfb'
                  injection hfb' with hfb'_eq; subst hfb'_eq
                  refine ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_info.1, ?_⟩
                  intro x hx
                  apply volEntryFresh_sameDisk
                  apply hfb_info.2 x
                  rw [hdrop_eq]; exact List.mem_cons_of_mem e hx
              · have hek_ne : e.key ≠ k :=
                  (hinv.routing s' (Ne.symm hs)).2 fb hfl e he_mem
                refine
                  { min_lt_next := hinv.min_lt_next
                    gen_wf := hgen'
                    routing := hrout'
                    cuts := hcuts'
                    l1_fresh := hinv.l1_fresh
                    active_flushed_fresh := by
                      dsimp; rw [updateShard_ne _ _ hs]
                      exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                        hinv.active_flushed_fresh
                    phase := ?_ }
                dsimp; rw [updateShard_ne _ _ hs]
                rcases hinv.phase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
                · left
                  exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
                · right; left
                  exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                    fb2, hfl2,
                    volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
                    hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hfb_suf⟩
                · right; right
                  refine ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx), ?_,
                    fun fb2 hfb2 =>
                      ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) (hfb_all fb2 hfb2).1,
                       fun x hx => volEntryFresh_sameDisk ((hfb_all fb2 hfb2).2 x hx)⟩⟩
                  intro ie hie
                  rw [applyVolEntryToIdx_other hek_ne] at hie
                  exact hidx ie hie
  | advanceFlushingCutStep s' =>
      simp only [step] at hstep
      cases hfl : (st.shards s').flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · cases hstep
            by_cases hs : appendShard cfg k = s'
            · refine
                { min_lt_next := hinv.min_lt_next
                  gen_wf := hgen'
                  routing := hrout'
                  cuts := hcuts'
                  l1_fresh := hinv.l1_fresh
                  active_flushed_fresh := by
                    dsimp; rw [hs, updateShard_self]
                    exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                      (hs ▸ hinv.active_flushed_fresh)
                  phase := ?_ }
              dsimp; rw [hs, updateShard_self]
              have hphase := hinv.phase; rw [hs] at hphase
              rcases hphase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
              · left
                exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
              · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
                right; left
                exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                  _, rfl,
                  volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                    (volListFresh_drop_succ hfb_vlf),
                  hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hfb_suf⟩
              · have hfb_info := hfb_all fb hfl
                right; right
                refine ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx), hidx, ?_⟩
                intro fb' hfb'
                injection hfb' with hfb'_eq; subst hfb'_eq
                exact ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                    (volListFresh_drop_succ hfb_info.1),
                  fun x hx => volEntryFresh_sameDisk (hfb_info.2 x hx)⟩
            · refine
                { min_lt_next := hinv.min_lt_next
                  gen_wf := hgen'
                  routing := hrout'
                  cuts := hcuts'
                  l1_fresh := hinv.l1_fresh
                  active_flushed_fresh := by
                    dsimp; rw [updateShard_ne _ _ hs]
                    exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                      hinv.active_flushed_fresh
                  phase := ?_ }
              dsimp; rw [updateShard_ne _ _ hs]
              rcases hinv.phase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
              · left
                exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
              · right; left
                exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                  fb2, hfl2,
                  volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
                  hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hfb_suf⟩
              · right; right
                exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx), hidx,
                  fun fb2 hfb2 =>
                    ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) (hfb_all fb2 hfb2).1,
                     fun x hx => volEntryFresh_sameDisk ((hfb_all fb2 hfb2).2 x hx)⟩⟩
          · cases hstep
  | clearFlushing s' =>
      simp only [step] at hstep
      cases hfl : (st.shards s').flushing with
      | none => simp [hfl] at hstep
      | some fb =>
          simp only [hfl] at hstep
          split at hstep
          · rename_i hdone
            cases hstep
            by_cases hs : appendShard cfg k = s'
            · refine
                { min_lt_next := hinv.min_lt_next
                  gen_wf := hgen'
                  routing := hrout'
                  cuts := hcuts'
                  l1_fresh := hinv.l1_fresh
                  active_flushed_fresh := by
                    dsimp; rw [hs, updateShard_self]
                    exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                      (hs ▸ hinv.active_flushed_fresh)
                  phase := ?_ }
              dsimp; rw [hs, updateShard_self]
              have hphase := hinv.phase; rw [hs] at hphase
              rcases hphase with h1 | ⟨_, fb2, hfl2, _, hfb_suf⟩ | ⟨hact_uf, hidx, _⟩
              · left
                exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
              · rw [hfl] at hfl2; injection hfl2 with hfb_eq; subst hfb_eq
                rw [hdone.2, List.drop_length] at hfb_suf
                cases hfb_suf
              · right; right
                exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                  hidx, by intro fb' hfb'; cases hfb'⟩
            · refine
                { min_lt_next := hinv.min_lt_next
                  gen_wf := hgen'
                  routing := hrout'
                  cuts := hcuts'
                  l1_fresh := hinv.l1_fresh
                  active_flushed_fresh := by
                    dsimp; rw [updateShard_ne _ _ hs]
                    exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                      hinv.active_flushed_fresh
                  phase := ?_ }
              dsimp; rw [updateShard_ne _ _ hs]
              rcases hinv.phase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
              · left
                exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
              · right; left
                exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                  fb2, hfl2,
                  volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
                  hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hfb_suf⟩
              · right; right
                exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx), hidx,
                  fun fb2 hfb2 =>
                    ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) (hfb_all fb2 hfb2).1,
                     fun x hx => volEntryFresh_sameDisk ((hfb_all fb2 hfb2).2 x hx)⟩⟩
          · cases hstep
  | publishActiveStep s' =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      rename_i hfl_none
      cases hget : (st.shards s').active.entries[(st.shards s').active.publishedCut]? with
      | none => simp [hget] at hstep
      | some e =>
          simp only [hget] at hstep; cases hstep
          have he_mem : e ∈ (st.shards s').active.entries := List.mem_of_getElem? hget
          have hdrop_eq := list_drop_eq_getElem_cons
            (st.shards s').active.entries (st.shards s').active.publishedCut e hget
          by_cases hs : appendShard cfg k = s'
          · have hfl_eq : (st.shards s').flushing = none := by
              cases h : (st.shards s').flushing <;> simp [h] at hfl_none ⊢
            refine
              { min_lt_next := hinv.min_lt_next
                gen_wf := hgen'
                routing := hrout'
                cuts := hcuts'
                l1_fresh := hinv.l1_fresh
                active_flushed_fresh := by
                  dsimp; rw [hs, updateShard_self]
                  exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                    (hs ▸ hinv.active_flushed_fresh)
                phase := ?_ }
            dsimp; rw [hs, updateShard_self]
            have hphase := hinv.phase; rw [hs] at hphase
            rcases hphase with h1 | ⟨_, fb2, hfl2, _⟩ | ⟨hact_uf, hidx, _⟩
            · rw [hdrop_eq] at h1
              rcases h1 with hrest_suf | ⟨he_bar, he_vef, htail_uf⟩
              · left
                exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hrest_suf
              · right; right
                exact ⟨fun x hx => volEntryFresh_sameDisk (htail_uf x hx),
                  applyVolEntryToIdx_fresh_of_barrier he_bar he_vef,
                  by intro fb' hfb'; rw [hfl_eq] at hfb'; cases hfb'⟩
            · rw [hfl_eq] at hfl2; cases hfl2
            · have he_drop : e ∈ (st.shards s').active.entries.drop
                  (st.shards s').active.publishedCut := by
                rw [hdrop_eq]; exact List.mem_cons_self ..
              have he_vef := hact_uf e he_drop
              have htail_uf : ∀ x ∈ (st.shards s').active.entries.drop
                  ((st.shards s').active.publishedCut + 1),
                  VolEntryFresh st k minSeq x := by
                intro x hx; apply hact_uf x; rw [hdrop_eq]; exact List.mem_cons_of_mem e hx
              right; right
              exact ⟨fun x hx => volEntryFresh_sameDisk (htail_uf x hx),
                applyVolEntryToIdx_preserves_phase3 he_vef hidx,
                by intro fb' hfb'; rw [hfl_eq] at hfb'; cases hfb'⟩
          · have hek_ne : e.key ≠ k :=
              (hinv.routing s' (Ne.symm hs)).1 e he_mem
            refine
              { min_lt_next := hinv.min_lt_next
                gen_wf := hgen'
                routing := hrout'
                cuts := hcuts'
                l1_fresh := hinv.l1_fresh
                active_flushed_fresh := by
                  dsimp; rw [updateShard_ne _ _ hs]
                  exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                    hinv.active_flushed_fresh
                phase := ?_ }
            dsimp; rw [updateShard_ne _ _ hs]
            rcases hinv.phase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
            · left
              exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
            · right; left
              exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
                fb2, hfl2,
                volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
                hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hfb_suf⟩
            · right; right
              refine ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx), ?_,
                fun fb2 hfb2 =>
                  ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) (hfb_all fb2 hfb2).1,
                   fun x hx => volEntryFresh_sameDisk ((hfb_all fb2 hfb2).2 x hx)⟩⟩
              intro ie hie
              rw [applyVolEntryToIdx_other hek_ne] at hie
              exact hidx ie hie
  | advanceActiveCutStep s' =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
        by_cases hs : appendShard cfg k = s'
        · refine
            { min_lt_next := hinv.min_lt_next
              gen_wf := hgen'
              routing := hrout'
              cuts := hcuts'
              l1_fresh := hinv.l1_fresh
              active_flushed_fresh := by
                dsimp; rw [hs, updateShard_self]
                exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                  (volListFresh_drop_succ (hs ▸ hinv.active_flushed_fresh))
              phase := ?_ }
          dsimp; rw [hs, updateShard_self]
          have hphase := hinv.phase; rw [hs] at hphase
          rcases hphase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
          · left
            exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
          · right; left
            exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
              fb2, hfl2,
              volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
              hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hfb_suf⟩
          · right; right
            exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx), hidx,
              fun fb2 hfb2 =>
                ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) (hfb_all fb2 hfb2).1,
                 fun x hx => volEntryFresh_sameDisk ((hfb_all fb2 hfb2).2 x hx)⟩⟩
        · refine
            { min_lt_next := hinv.min_lt_next
              gen_wf := hgen'
              routing := hrout'
              cuts := hcuts'
              l1_fresh := hinv.l1_fresh
              active_flushed_fresh := by
                dsimp; rw [updateShard_ne _ _ hs]
                exact volListFresh_lift (fun _ => volEntryFresh_sameDisk)
                  hinv.active_flushed_fresh
              phase := ?_ }
          dsimp; rw [updateShard_ne _ _ hs]
          rcases hinv.phase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
          · left
            exact hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) h1
          · right; left
            exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx),
              fb2, hfl2,
              volListFresh_lift (fun _ => volEntryFresh_sameDisk) hfb_vlf,
              hasFreshBarrierSuffix_lift (fun _ => volEntryFresh_sameDisk) hfb_suf⟩
          · right; right
            exact ⟨fun x hx => volEntryFresh_sameDisk (hact_uf x hx), hidx,
              fun fb2 hfb2 =>
                ⟨volListFresh_lift (fun _ => volEntryFresh_sameDisk) (hfb_all fb2 hfb2).1,
                 fun x hx => volEntryFresh_sameDisk ((hfb_all fb2 hfb2).2 x hx)⟩⟩
      · cases hstep
  | guardedReinsert k' v' origSeq prevLoc =>
      simp only [step] at hstep
      split at hstep; · cases hstep
      rename_i hvalid_ne
      have hvalid : readDiskValidated st k' prevLoc = some (v', origSeq) :=
        Classical.not_not.mp hvalid_ne
      by_cases hk : k' = k
      · subst hk
        by_cases hfresh_reins : minSeq ≤ origSeq
        · split at hstep
          · cases hstep
            exact monotonicFreshInv_append_entry hinv hinv.min_lt_next hgen' hrout'
              hinv.l1_fresh
              (fun _ hdf => diskFreshAt_writeDisk_fresh (fun _ => hfresh_reins) hdf)
              (by
                intro _
                refine ⟨hfresh_reins, ?_⟩
                intro v_r s_r hread
                simp only [readDiskValidated_mk, readDiskWithGen, writeDisk_self] at hread
                split at hread; · cases hread
                split at hread
                · injection hread with hp; injection hp with _ hs; subst hs; exact hfresh_reins
                · cases hread)
              (fun hidx ie hie =>
                diskFreshAt_writeDisk_fresh (fun _ => hfresh_reins) (hidx ie hie))
          · cases hstep
            exact monotonicFreshInv_sameShardsSameDisk hinv hinv.min_lt_next hgen' hinv.l1_fresh
              (by
                intro hidx ie hie
                simp only [idxRemoveIfMatch, ↓reduceIte] at hie
                cases hcur : st.idx k' with
                | none => rw [hcur] at hie; cases hie
                | some cur =>
                    rw [hcur] at hie; dsimp at hie
                    split at hie
                    · cases hie
                    · injection hie with heq; subst heq; exact hidx cur hcur)
        · have hstale : origSeq < minSeq := Nat.lt_of_not_le hfresh_reins
          have hg_false := gReinsert_false_of_stale_reinsert hinv hvalid hstale
          simp only [hg_false] at hstep
          cases hstep
          exact monotonicFreshInv_sameShardsSameDisk hinv hinv.min_lt_next hgen' hinv.l1_fresh
            (by
              intro hidx ie hie
              simp only [idxRemoveIfMatch, ↓reduceIte] at hie
              cases hcur : st.idx k' with
              | none => rw [hcur] at hie; cases hie
              | some cur =>
                  rw [hcur] at hie; dsimp at hie
                  split at hie
                  · cases hie
                  · injection hie with heq; subst heq; exact hidx cur hcur)
      · split at hstep
        · cases hstep
          exact monotonicFreshInv_append_entry hinv hinv.min_lt_next hgen' hrout'
            hinv.l1_fresh
            (fun _ hdf => diskFreshAt_writeDisk_fresh (fun h => absurd h hk) hdf)
            (by intro h; exact absurd h hk)
            (fun hidx ie hie =>
              diskFreshAt_writeDisk_fresh (fun h => absurd h hk) (hidx ie hie))
        · cases hstep
          exact monotonicFreshInv_sameShardsSameDisk hinv hinv.min_lt_next hgen' hinv.l1_fresh
            (by
              intro hidx ie hie
              simp [idxRemoveIfMatch, Ne.symm hk] at hie
              exact hidx ie hie)
  | reclaimColdEvict k' loc =>
      simp only [step] at hstep
      cases h : st.idx k' with
      | none => simp [h] at hstep
      | some cur =>
          simp only [h] at hstep
          split at hstep
          · cases hstep
            exact monotonicFreshInv_sameShardsSameDisk hinv hinv.min_lt_next hgen' hinv.l1_fresh
              (by
                intro hidx ie hie
                by_cases hk : k = k'
                · subst hk
                  simp only [idxRemoveIfMatch, ↓reduceIte, h] at hie
                  by_cases hloc : cur.loc = loc
                  · simp [hloc] at hie
                  · simp only [hloc, ↓reduceIte] at hie
                    injection hie with heq; subst heq; exact hidx cur h
                · simp [idxRemoveIfMatch, hk] at hie
                  exact hidx ie hie)
          · cases hstep
  | completeReclaim r =>
      simp only [step] at hstep; cases hstep
      have lift_vef_rec : ∀ x, VolEntryFresh st k minSeq x →
          VolEntryFresh { st with regionGen := updateGen st.regionGen r 0 } k minSeq x := by
        intro x hx
        cases x with
        | tomb _ => trivial
        | live ek _ sq lc =>
            intro hek; rcases hx hek with ⟨hsq, hdf⟩
            exact ⟨hsq, diskFreshAt_completeReclaim hdf⟩
        | reinsert ek _ sq _ lc =>
            intro hek; rcases hx hek with ⟨hsq, hdf⟩
            exact ⟨hsq, diskFreshAt_completeReclaim hdf⟩
      refine
        { min_lt_next := hinv.min_lt_next
          gen_wf := hgen'
          routing := hrout'
          cuts := hcuts'
          l1_fresh := hinv.l1_fresh
          active_flushed_fresh :=
            volListFresh_lift lift_vef_rec hinv.active_flushed_fresh
          phase := ?_ }
      rcases hinv.phase with h1 | ⟨hact_uf, fb2, hfl2, hfb_vlf, hfb_suf⟩ | ⟨hact_uf, hidx, hfb_all⟩
      · left
        exact hasFreshBarrierSuffix_lift lift_vef_rec h1
      · right; left
        exact ⟨fun x hx => lift_vef_rec x (hact_uf x hx),
          fb2, hfl2,
          volListFresh_lift lift_vef_rec hfb_vlf,
          hasFreshBarrierSuffix_lift lift_vef_rec hfb_suf⟩
      · right; right
        exact ⟨fun x hx => lift_vef_rec x (hact_uf x hx),
          fun ie hie => diskFreshAt_completeReclaim (hidx ie hie),
          fun fb2 hfb2 =>
            ⟨volListFresh_lift lift_vef_rec (hfb_all fb2 hfb2).1,
             fun x hx => lift_vef_rec x ((hfb_all fb2 hfb2).2 x hx)⟩⟩

theorem monotonicFreshInv_runSteps
    {cfg : Config} {st st' : State} {k : Key} {minSeq : Seqno} {evs : List Event}
    (hinv : MonotonicFreshInv cfg st k minSeq)
    (hrun : runSteps cfg st evs = some st') :
    MonotonicFreshInv cfg st' k minSeq ∧
    (∀ v_obs seq_obs, evalGet cfg st' k = some (v_obs, seq_obs) → minSeq ≤ seq_obs) := by
  induction evs generalizing st with
  | nil =>
      simp [runSteps] at hrun; subst hrun
      exact ⟨hinv, fun _ _ hget => evalGet_fresh_of_monotonicFreshInv hinv hget⟩
  | cons ev rest ih =>
      simp only [runSteps] at hrun
      cases hstep : step cfg st ev with
      | none => rw [hstep] at hrun; cases hrun
      | some mid =>
          rw [hstep] at hrun
          have hmid := monotonicFreshInv_step hinv hstep
          exact ih hmid hrun

/-- **Theorem C3 (`monotonic_write_and_no_delete_resurrection`)**:
    1. **Post-delete zero resurrection**: once `Delete(k)` succeeds, across any
       interleaving of `flushing` publication, `flushedCut` advance,
       `GuardedCanonicalReinsert`, `L1` promotion, evictions, and other-key
       mutations prior to a new foreground `Put(k)`/`PutL2(k)`, `evalGet` always
       returns `none` and `L1(k)` stays `none`.
    2. **Monotonic write freshness**: once `Put(k, v)` or `PutL2(k, v)` succeeds
       at `seq₂ = st.nextSeq` (even when `active` already contains older
       unpublished `.live`/`.reinsert`/`.tomb` entries for `k`), across any
       subsequent interleaving (including chronological publication of those
       older entries, delayed `flushing` publication, and
       `GuardedCanonicalReinsert` of any older `(v₁, seq₁)` with `seq₁ < seq₂`),
       `evalGet` never returns a stale `seq_obs < seq₂`. -/
theorem monotonic_write_and_no_delete_resurrection
    (cfg : Config) (k : Key) :
    (∀ st st_del st_end contended evs,
      (∀ e, st.l1 k = some e → e.seq < st.nextSeq) →
      CanonicalRoutingWf cfg st.shards k →
      ShardCutsWf (st.shards (appendShard cfg k)) →
      step cfg st (.delete k contended) = some st_del →
      (∀ ev ∈ evs, NotForegroundPutForKey k ev) →
      runSteps cfg st_del evs = some st_end →
      evalGet cfg st_end k = none ∧ st_end.l1 k = none) ∧
    (∀ st st_put st_end v evs v_obs seq_obs,
      DiskGenWf st →
      CanonicalRoutingWf cfg st.shards k →
      ShardCutsWf (st.shards (appendShard cfg k)) →
      (step cfg st (.put k v) = some st_put ∨ step cfg st (.putL2 k v) = some st_put) →
      runSteps cfg st_put evs = some st_end →
      evalGet cfg st_end k = some (v_obs, seq_obs) →
      st.nextSeq ≤ seq_obs) := by
  constructor
  · intro st st_del st_end contended evs hl1 hrout hcuts hdel hall hrun
    have hinv0 := postDeleteInv_after_delete hl1 hrout hcuts hdel
    have hres := postDeleteInv_runSteps hinv0 hall hrun
    exact ⟨hres.2.1, hres.2.2⟩
  · intro st st_put st_end v evs v_obs seq_obs hgen hrout hcuts hwrite hrun hget
    have hinv0 : MonotonicFreshInv cfg st_put k st.nextSeq := by
      rcases hwrite with hput | hputL2
      · exact monotonicFreshInv_after_put (Nat.le_refl _) hgen hrout hcuts hput
      · exact monotonicFreshInv_after_putL2 (Nat.le_refl _) hgen hrout hcuts hputL2
    exact (monotonicFreshInv_runSteps hinv0 hrun).2 v_obs seq_obs hget

/-! ### Explicit Counterexample Witness When `G_reinsert` Is Omitted (Defect C1) -/

/-- Pre-fix unguarded reinsert transition (omitting `G_reinsert`), modeling the
    defect discovered during formal specification where an in-flight reclaim
    hot-candidate read appended `(k, v_old)` unconditionally into volatile
    `active` after a concurrent `Delete(k)`. -/
def unguardedReinsertStep
    (cfg : Config) (st : State) (k : Key) (v : Val) (origSeq : Seqno) (prevLoc : Loc) : State :=
  let s := appendShard cfg k
  let sh := st.shards s
  let loc : Loc := { regionId := sh.active.regionId, offset := sh.nextOffset, sizeClass := 1 }
  let record : DiskRecord :=
    { regionGen := sh.active.regionGen, key := k, val := v, seq := origSeq, crcValid := true }
  let act' : VolBuffer :=
    { sh.active with entries := sh.active.entries ++ [.reinsert k v origSeq prevLoc loc] }
  let sh' : ShardStage := { sh with active := act', nextOffset := sh.nextOffset + 32 }
  { st with
    shards := updateShard st.shards s sh'
    disk := writeDisk st.disk loc record }

private def witnessCfg : Config := { numShards := 2 }
private def witnessPrevLoc : Loc := { regionId := 1, offset := 0, sizeClass := 1 }

private def witnessStDel : State :=
  match runSteps witnessCfg (initState witnessCfg)
      [.put 1 42, .publishActiveStep 1, .advanceActiveCutStep 1, .delete 1 false] with
  | some s => s
  | none => initState witnessCfg

private def witnessStBad : State :=
  match step witnessCfg (unguardedReinsertStep witnessCfg witnessStDel 1 42 3 witnessPrevLoc)
      (.getPromote 1 true false) with
  | some s => s
  | none => initState witnessCfg

private def witnessStGood : State :=
  match runSteps witnessCfg witnessStDel
      [.guardedReinsert 1 42 3 witnessPrevLoc, .getPromote 1 true false] with
  | some s => s
  | none => initState witnessCfg

/-- **Counterexample Witness (`unguarded_reinsert_resurrection_witness`)**:
    When `G_reinsert` is omitted, a key `k` written (`Put(1, 42)`), published to
    `RegionIndex`, and deleted via `NotNeeded` fast-path `Delete(1)` resurrects
    into volatile reads AND permanently re-promotes into `L1` (`some ⟨42, 3⟩`),
    whereas `GuardedCanonicalReinsert` (`step`) rejects the stale candidate and
    preserves `evalGet = none` and `L1(1) = none`. -/
theorem unguarded_reinsert_resurrection_witness :
    let cfg : Config := witnessCfg
    let k : Key := 1
    let vOld : Val := 42
    let prevLoc : Loc := witnessPrevLoc
    ∃ stDel stBad stGood : State,
      runSteps cfg (initState cfg)
        [.put k vOld, .publishActiveStep 1, .advanceActiveCutStep 1, .delete k false] =
        some stDel ∧
      evalGet cfg stDel k = none ∧
      stDel.l1 k = none ∧
      step cfg (unguardedReinsertStep cfg stDel k vOld 3 prevLoc) (.getPromote k true false) =
        some stBad ∧
      evalGet cfg stBad k = some (vOld, 3) ∧
      stBad.l1 k = some { val := vOld, seq := 3 } ∧
      runSteps cfg stDel [.guardedReinsert k vOld 3 prevLoc, .getPromote k true false] =
        some stGood ∧
      evalGet cfg stGood k = none ∧
      stGood.l1 k = none := by
  exact ⟨witnessStDel, witnessStBad, witnessStGood,
    rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-! ### Theorem C4: ABA-Free Lock-Free Point Reads & Zero Cold Payload I/O Reclaim -/

structure FooterScanItem where
  isTombstone : Bool
  key : Key
  loc : Loc
  deriving DecidableEq, Repr

/-- Models `reclaim_prepare_footer_entries`: classifies every footer entry in RAM
    against `RegionIndex`, removing cold live mappings (`hot = false`) with `0`
    payload disk reads and emitting `1` hot point-read candidate only when an
    exact-location mapping has `hot = true`. -/
def reclaimFooterPass
    (idx : Key → Option IdxEntry) :
    List FooterScanItem → (Key → Option IdxEntry) × Nat × List (Key × Loc)
  | [] => (idx, 0, [])
  | item :: rest =>
      if item.isTombstone then
        reclaimFooterPass idx rest
      else
        match idx item.key with
        | none => reclaimFooterPass idx rest
        | some ie =>
            if ie.loc = item.loc then
              if ie.hot then
                let idxCleared := fun k' =>
                  if k' = item.key then some { ie with seen := false, hot := false }
                  else idx k'
                let (idxFinal, readsRest, candsRest) := reclaimFooterPass idxCleared rest
                (idxFinal, readsRest + 1, (item.key, item.loc) :: candsRest)
              else
                let idxRemoved := idxRemoveIfMatch idx item.key item.loc
                reclaimFooterPass idxRemoved rest
            else
              reclaimFooterPass idx rest

theorem reclaimFooterPass_zero_cold_io
    (idx : Key → Option IdxEntry) (items : List FooterScanItem)
    (hcold : ∀ item ∈ items, item.isTombstone = false →
      ∀ ie, idx item.key = some ie → ie.loc = item.loc → ie.hot = false) :
    (reclaimFooterPass idx items).2.1 = 0 ∧
    (reclaimFooterPass idx items).2.2 = [] := by
  induction items generalizing idx with
  | nil =>
      simp [reclaimFooterPass]
  | cons item rest ih =>
      simp only [reclaimFooterPass]
      by_cases htomb : item.isTombstone = true
      · simp only [htomb, ↓reduceIte]
        exact ih idx (fun x hx => hcold x (List.mem_cons_of_mem item hx))
      · have hnot_tomb : item.isTombstone = false := by
          cases h : item.isTombstone <;> simp [h] at htomb ⊢
        simp only [hnot_tomb, Bool.false_eq_true, ↓reduceIte]
        cases hlookup : idx item.key with
        | none =>
            exact ih idx (fun x hx => hcold x (List.mem_cons_of_mem item hx))
        | some ie =>
            dsimp
            by_cases hloc : ie.loc = item.loc
            · have hhot_false :=
                hcold item (List.mem_cons_self ..) hnot_tomb ie hlookup hloc
              simp only [hloc, ↓reduceIte, hhot_false, Bool.false_eq_true]
              apply ih (idxRemoveIfMatch idx item.key item.loc)
              intro x hx hxt ie' hie' hloc'
              by_cases hxk : x.key = item.key
              · rw [hxk] at hie'
                simp [idxRemoveIfMatch, hlookup, hloc] at hie'
              · simp [idxRemoveIfMatch, hxk] at hie'
                exact hcold x (List.mem_cons_of_mem item hx) hxt ie' hie' hloc'
            · simp only [hloc, ↓reduceIte]
              exact ih idx (fun x hx => hcold x (List.mem_cons_of_mem item hx))

/-- **Theorem C4 (`aba_free_read_and_zero_cold_io_reclaim`)**:
    1. **ABA-free cross-lifecycle point reads**: freeing a Region zeroes
       `regionGen := 0` (`readDiskValidated = none`), and any subsequent
       re-activation assigns a strictly newer generation `g_new > g_snap` so a
       point read holding snapshot generation `g_snap > 0` rejects any record
       from a freed or recycled Region lifecycle (`g_rec ≠ g_snap`), another key
       (`rec.key ≠ k`), or corrupt payload (`rec.crcValid = false`).
    2. **Zero cold payload I/O during Footer reclaim**: scanning a sealed Region
       footer whose current `RegionIndex` slots are all cold (`hot = false`)
       performs `0` payload disk reads and emits `[]` hot point-read candidates. -/
theorem aba_free_read_and_zero_cold_io_reclaim :
    (∀ (st : State) (r : RegionId) (k : Key) (loc : Loc),
      loc.regionId = r →
      readDiskValidated { st with regionGen := updateGen st.regionGen r 0 } k loc = none) ∧
    (∀ (disk : Loc → Option DiskRecord) (gSnap : Nat) (k : Key) (loc : Loc) (record : DiskRecord),
      0 < gSnap →
      (record.regionGen > gSnap ∨ record.key ≠ k ∨ record.crcValid = false) →
      readDiskWithGen (writeDisk disk loc record) gSnap k loc = none) ∧
    (∀ (idx : Key → Option IdxEntry) (items : List FooterScanItem),
      (∀ item ∈ items, item.isTombstone = false →
        ∀ ie, idx item.key = some ie → ie.loc = item.loc → ie.hot = false) →
      (reclaimFooterPass idx items).2.1 = 0 ∧
      (reclaimFooterPass idx items).2.2 = []) := by
  refine ⟨?_, ?_, reclaimFooterPass_zero_cold_io⟩
  · intro st r k loc hr
    simp [readDiskValidated, readDiskWithGen, hr]
  · intro disk gSnap k loc record hg_pos hbad
    have hg_ne : gSnap ≠ 0 := Nat.ne_of_gt hg_pos
    simp only [readDiskWithGen, hg_ne, ↓reduceIte, writeDisk_self]
    rcases hbad with hgt | hkne | hcrc
    · have hne : record.regionGen ≠ gSnap := Nat.ne_of_gt hgt
      simp [hne]
    · simp [hkne]
    · simp [hcrc]

end Cache2Protocol.Consistency
