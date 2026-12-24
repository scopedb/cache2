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

namespace Cache2Protocol.Packing

def RECORD_ALIGN : Nat := 32
def FOOTER_ENTRY_BYTES : Nat := 16
def FOOTER_TRAILER_BYTES : Nat := 64
def PAGE_ALIGN : Nat := 4096
def PAGE_ALIGN_RECORD_THRESHOLD : Nat := 65536

def alignUp4k (n : Nat) : Nat :=
  ((n + 4095) / 4096) * 4096

def alignedStart (cursor len : Nat) : Nat :=
  if PAGE_ALIGN_RECORD_THRESHOLD ≤ len then
    alignUp4k cursor
  else
    cursor

def footerLen (entryCount : Nat) : Nat :=
  16 * entryCount + 64

def footerStart (baseOffset entryCount : Nat) : Nat :=
  baseOffset - footerLen entryCount

structure ByteRange where
  start : Nat
  stop : Nat
  deriving DecidableEq, Repr

def ByteRange.valid (r : ByteRange) (bound : Nat) : Prop :=
  r.start < r.stop ∧ r.stop ≤ bound

def ByteRange.disjoint (a b : ByteRange) : Prop :=
  a.stop ≤ b.start ∨ b.stop ≤ a.start

def footerEntryRange (baseOffset idx : Nat) : ByteRange :=
  { start := baseOffset - 64 - 16 * (idx + 1)
    stop := baseOffset - 64 - 16 * idx }

def trailerRange (baseOffset : Nat) : ByteRange :=
  { start := baseOffset - 64
    stop := baseOffset }

theorem le_alignUp4k (n : Nat) : n ≤ alignUp4k n := by
  unfold alignUp4k
  omega

theorem alignUp4k_mod (n : Nat) : alignUp4k n % 4096 = 0 := by
  unfold alignUp4k
  omega

theorem alignUp4k_pos_of_pos {n : Nat} (h : 0 < n) : 4096 ≤ alignUp4k n := by
  unfold alignUp4k
  omega

theorem alignUp4k_le_of_aligned {n R : Nat} (halign : R % 4096 = 0) (hle : n ≤ R) :
    alignUp4k n ≤ R := by
  unfold alignUp4k
  omega

theorem le_alignedStart (cursor len : Nat) : cursor ≤ alignedStart cursor len := by
  unfold alignedStart
  split
  · exact le_alignUp4k cursor
  · exact Nat.le_refl cursor

theorem alignedStart_mod_record {cursor len : Nat} (halign : cursor % 32 = 0) :
    alignedStart cursor len % 32 = 0 := by
  unfold alignedStart
  split
  · have h4k := alignUp4k_mod cursor
    omega
  · exact halign

theorem alignedStart_mod_page {cursor len : Nat} (hlarge : PAGE_ALIGN_RECORD_THRESHOLD ≤ len) :
    alignedStart cursor len % 4096 = 0 := by
  unfold alignedStart
  simp [hlarge]
  exact alignUp4k_mod cursor

structure SealedBaseSafe (base dataEnd entryCount : Nat) (records : List ByteRange) : Prop where
  base_min : 4096 ≤ base
  base_aligned : base % 4096 = 0
  no_collision : dataEnd + footerLen entryCount ≤ base
  data_below_footer : dataEnd ≤ footerStart base entryCount
  trailer_valid : (trailerRange base).valid base
  trailer_aligned : (trailerRange base).start % 64 = 0
  records_disjoint_footer :
    ∀ r ∈ records, ∀ i < entryCount, ByteRange.disjoint r (footerEntryRange base i)
  records_disjoint_trailer :
    ∀ r ∈ records, ByteRange.disjoint r (trailerRange base)
  entries_valid_and_aligned :
    ∀ i < entryCount,
      (footerEntryRange base i).valid base ∧
      (footerEntryRange base i).start % 16 = 0 ∧
      (footerEntryRange base i).stop - (footerEntryRange base i).start = 16 ∧
      ByteRange.disjoint (footerEntryRange base i) (trailerRange base)
  entries_pairwise_disjoint :
    ∀ i j, i < j → j < entryCount →
      ByteRange.disjoint (footerEntryRange base j) (footerEntryRange base i)

theorem sealedBaseSafe_of_bounds
    {base dataEnd entryCount : Nat} {records : List ByteRange}
    (hbase_min : 4096 ≤ base)
    (hbase_align : base % 4096 = 0)
    (hfit : dataEnd + footerLen entryCount ≤ base)
    (hrecs : ∀ r ∈ records, r.stop ≤ dataEnd) :
    SealedBaseSafe base dataEnd entryCount records := by
  refine
    { base_min := hbase_min
      base_aligned := hbase_align
      no_collision := hfit
      data_below_footer := ?_
      trailer_valid := ?_
      trailer_aligned := ?_
      records_disjoint_footer := ?_
      records_disjoint_trailer := ?_
      entries_valid_and_aligned := ?_
      entries_pairwise_disjoint := ?_ }
  · dsimp [footerStart, footerLen] at *; omega
  · dsimp [trailerRange, ByteRange.valid] at *; omega
  · dsimp [trailerRange] at *; omega
  · intro r hr i hi
    have hrstop := hrecs r hr
    left
    dsimp [footerEntryRange, footerLen, ByteRange.disjoint] at *
    omega
  · intro r hr
    have hrstop := hrecs r hr
    left
    dsimp [trailerRange, footerLen, ByteRange.disjoint] at *
    omega
  · intro i hi
    refine ⟨?_, ?_, ?_, ?_⟩
    · dsimp [footerEntryRange, ByteRange.valid, footerLen] at *; omega
    · dsimp [footerEntryRange, footerLen] at *; omega
    · dsimp [footerEntryRange, footerLen] at *; omega
    · left; dsimp [footerEntryRange, trailerRange, footerLen, ByteRange.disjoint] at *; omega
  · intro i j hij hj
    left
    dsimp [footerEntryRange, footerLen, ByteRange.disjoint] at *
    omega

structure MemTableCursor where
  regionSize : Nat
  dataEnd : Nat
  entryCount : Nat
  physicalRecords : Nat
  footerless : Bool
  records : List ByteRange
  deriving DecidableEq, Repr

inductive ReachableCursor : MemTableCursor → Prop where
  | init (R : Nat) (hR_min : 4096 ≤ R) (hR_align : R % 4096 = 0) :
      ReachableCursor
        { regionSize := R
          dataEnd := 0
          entryCount := 0
          physicalRecords := 0
          footerless := false
          records := [] }
  | appendNormal (c : MemTableCursor) (len : Nat)
      (hreach : ReachableCursor c)
      (hnormal : c.footerless = false)
      (hlen_pos : 0 < len)
      (hlen_align : len % 32 = 0)
      (hfit : alignedStart c.dataEnd len + len + footerLen (c.entryCount + 1) ≤ c.regionSize) :
      ReachableCursor
        { c with
          dataEnd := alignedStart c.dataEnd len + len
          entryCount := c.entryCount + 1
          physicalRecords := c.physicalRecords + 1
          records :=
            c.records ++ [{ start := alignedStart c.dataEnd len, stop := alignedStart c.dataEnd len + len }] }
  | appendFooterlessSingle (c : MemTableCursor) (len : Nat)
      (hreach : ReachableCursor c)
      (hnormal : c.footerless = false)
      (hempty_data : c.dataEnd = 0)
      (hempty_entries : c.entryCount = 0)
      (hempty_recs : c.records = [])
      (hlarge : c.regionSize - 80 < len)
      (hle : len ≤ c.regionSize)
      (hlen_pos : 0 < len)
      (hlen_align : len % 32 = 0) :
      ReachableCursor
        { c with
          dataEnd := len
          entryCount := 0
          physicalRecords := 1
          footerless := true
          records := [{ start := 0, stop := len }] }
  | appendTombstone (c : MemTableCursor)
      (hreach : ReachableCursor c)
      (hnormal : c.footerless = false)
      (hfit : c.dataEnd + footerLen (c.entryCount + 1) ≤ c.regionSize) :
      ReachableCursor
        { c with
          entryCount := c.entryCount + 1 }

def RecordAlignedInData (dataEnd : Nat) (r : ByteRange) : Prop :=
  r.start < r.stop ∧
  r.stop ≤ dataEnd ∧
  r.start % 32 = 0 ∧
  (r.stop - r.start) % 32 = 0 ∧
  (PAGE_ALIGN_RECORD_THRESHOLD ≤ r.stop - r.start → r.start % 4096 = 0)

structure TwoEndedSstSafe (c : MemTableCursor) : Prop where
  region_min : 4096 ≤ c.regionSize
  region_aligned : c.regionSize % 4096 = 0
  data_aligned : c.dataEnd % 32 = 0
  data_in_region : c.dataEnd ≤ c.regionSize
  records_valid : ∀ r ∈ c.records, RecordAlignedInData c.dataEnd r
  records_pairwise_disjoint : List.Pairwise ByteRange.disjoint c.records
  normal_layout_safe :
    c.footerless = false →
      SealedBaseSafe c.regionSize c.dataEnd c.entryCount c.records ∧
      (let usedOffset := alignUp4k (c.dataEnd + footerLen c.entryCount)
       usedOffset ≤ c.regionSize ∧
       SealedBaseSafe usedOffset c.dataEnd c.entryCount c.records)
  footerless_layout_safe :
    c.footerless = true →
      c.entryCount = 0 ∧
      c.physicalRecords = 1 ∧
      c.records = [{ start := 0, stop := c.dataEnd }] ∧
      c.regionSize - 80 < c.dataEnd ∧
      alignUp4k c.dataEnd ≤ c.regionSize ∧
      alignUp4k c.dataEnd % 4096 = 0 ∧
      c.dataEnd ≤ alignUp4k c.dataEnd

private theorem pairwise_append_singleton
    {xs : List ByteRange} {x : ByteRange}
    (hpw : List.Pairwise ByteRange.disjoint xs)
    (hall : ∀ r ∈ xs, ByteRange.disjoint r x) :
    List.Pairwise ByteRange.disjoint (xs ++ [x]) := by
  induction xs with
  | nil =>
      simp
  | cons a rest ih =>
      rcases List.pairwise_cons.mp hpw with ⟨hhead, htail⟩
      rw [List.cons_append, List.pairwise_cons]
      refine ⟨?_, ih htail (fun r hr => hall r (List.mem_cons_of_mem a hr))⟩
      intro b hb
      rcases List.mem_append.mp hb with hb_rest | hb_single
      · exact hhead b hb_rest
      · simp at hb_single
        subst hb_single
        exact hall a (List.mem_cons_self ..)

/-- **Theorem C1 (`two_ended_sst_disjoint_and_aligned`)**:
    Across all reachable two-ended MemTable states (upward 32B-aligned records,
    downward 16B `FooterEntry` descriptors, 64B `FooterTrailer`, `FooterlessSingle`
    oversized admission, and `WarmCloseSeal` 4 KiB compaction), payload extents,
    footer entries, and the trailer are pairwise byte-disjoint, bounded within
    the Region, and strictly aligned. -/
theorem two_ended_sst_disjoint_and_aligned
    (c : MemTableCursor) (h : ReachableCursor c) : TwoEndedSstSafe c := by
  induction h with
  | init R hR_min hR_align =>
      refine
        { region_min := hR_min
          region_aligned := hR_align
          data_aligned := by simp
          data_in_region := by dsimp; omega
          records_valid := by intro r hr; cases hr
          records_pairwise_disjoint := List.Pairwise.nil
          normal_layout_safe := ?_
          footerless_layout_safe := by intro hf; cases hf }
      intro _
      have hfit0 : 0 + footerLen 0 ≤ R := by unfold footerLen; omega
      refine ⟨sealedBaseSafe_of_bounds hR_min hR_align hfit0 (by intro r hr; cases hr), ?_⟩
      dsimp
      have hpos : 0 < 0 + footerLen 0 := by unfold footerLen; omega
      have hused_le : alignUp4k (0 + footerLen 0) ≤ R :=
        alignUp4k_le_of_aligned hR_align hfit0
      refine ⟨hused_le, ?_⟩
      exact sealedBaseSafe_of_bounds
        (alignUp4k_pos_of_pos hpos)
        (alignUp4k_mod _)
        (le_alignUp4k _)
        (by intro r hr; cases hr)
  | appendNormal c len _ hnormal hlen_pos hlen_align hfit ih =>
      let start := alignedStart c.dataEnd len
      have hstart_ge : c.dataEnd ≤ start := le_alignedStart c.dataEnd len
      have hstart_align : start % 32 = 0 := alignedStart_mod_record ih.data_aligned
      have hdata_align : (start + len) % 32 = 0 := by
        omega
      have hdata_in : start + len ≤ c.regionSize := by
        unfold footerLen at hfit
        omega
      have hrecs_valid :
          ∀ r ∈ c.records ++ [{ start := start, stop := start + len }],
            RecordAlignedInData (start + len) r := by
        intro r hr
        rcases List.mem_append.mp hr with hr_old | hr_new
        · have hold := ih.records_valid r hr_old
          unfold RecordAlignedInData at *
          refine ⟨hold.1, by omega, hold.2.2.1, hold.2.2.2.1, hold.2.2.2.2⟩
        · simp at hr_new
          subst hr_new
          unfold RecordAlignedInData
          dsimp
          have hdiff : start + len - start = len := by omega
          refine ⟨by omega, by omega, hstart_align, ?_, ?_⟩
          · rw [hdiff]
            exact hlen_align
          · intro hlarge
            rw [hdiff] at hlarge
            exact alignedStart_mod_page hlarge
      have hrecs_stop :
          ∀ r ∈ c.records ++ [{ start := start, stop := start + len }],
            r.stop ≤ start + len := by
        intro r hr
        exact (hrecs_valid r hr).2.1
      have hpw :
          List.Pairwise ByteRange.disjoint
            (c.records ++ [{ start := start, stop := start + len }]) := by
        apply pairwise_append_singleton ih.records_pairwise_disjoint
        intro r hr
        left
        have hr_le : r.stop ≤ c.dataEnd := (ih.records_valid r hr).2.1
        dsimp
        omega
      refine
        { region_min := ih.region_min
          region_aligned := ih.region_aligned
          data_aligned := hdata_align
          data_in_region := hdata_in
          records_valid := hrecs_valid
          records_pairwise_disjoint := hpw
          normal_layout_safe := ?_
          footerless_layout_safe := by
            intro hf
            simp [hnormal] at hf }
      intro _
      refine ⟨sealedBaseSafe_of_bounds ih.region_min ih.region_aligned hfit hrecs_stop, ?_⟩
      dsimp
      have hpos : 0 < start + len + footerLen (c.entryCount + 1) := by
        unfold footerLen; omega
      have hused_le : alignUp4k (start + len + footerLen (c.entryCount + 1)) ≤ c.regionSize :=
        alignUp4k_le_of_aligned ih.region_aligned hfit
      refine ⟨hused_le, ?_⟩
      exact sealedBaseSafe_of_bounds
        (alignUp4k_pos_of_pos hpos)
        (alignUp4k_mod _)
        (le_alignUp4k _)
        hrecs_stop
  | appendFooterlessSingle c len _ _ _ _ _ hlarge hle hlen_pos hlen_align ih =>
      refine
        { region_min := ih.region_min
          region_aligned := ih.region_aligned
          data_aligned := hlen_align
          data_in_region := hle
          records_valid := ?_
          records_pairwise_disjoint := by simp
          normal_layout_safe := by intro hf; simp at hf
          footerless_layout_safe := ?_ }
      · intro r hr
        simp at hr
        subst hr
        unfold RecordAlignedInData
        refine ⟨hlen_pos, Nat.le_refl _, by simp, by simpa using hlen_align, by intro _; simp⟩
      · intro _
        refine ⟨rfl, rfl, rfl, hlarge, ?_, alignUp4k_mod len, le_alignUp4k len⟩
        exact alignUp4k_le_of_aligned ih.region_aligned hle
  | appendTombstone c _ hnormal hfit ih =>
      have hrecs_stop : ∀ r ∈ c.records, r.stop ≤ c.dataEnd := by
        intro r hr
        exact (ih.records_valid r hr).2.1
      refine
        { region_min := ih.region_min
          region_aligned := ih.region_aligned
          data_aligned := ih.data_aligned
          data_in_region := ih.data_in_region
          records_valid := ih.records_valid
          records_pairwise_disjoint := ih.records_pairwise_disjoint
          normal_layout_safe := ?_
          footerless_layout_safe := by
            intro hf
            simp [hnormal] at hf }
      intro _
      refine ⟨sealedBaseSafe_of_bounds ih.region_min ih.region_aligned hfit hrecs_stop, ?_⟩
      dsimp
      have hpos : 0 < c.dataEnd + footerLen (c.entryCount + 1) := by
        unfold footerLen; omega
      have hused_le : alignUp4k (c.dataEnd + footerLen (c.entryCount + 1)) ≤ c.regionSize :=
        alignUp4k_le_of_aligned ih.region_aligned hfit
      refine ⟨hused_le, ?_⟩
      exact sealedBaseSafe_of_bounds
        (alignUp4k_pos_of_pos hpos)
        (alignUp4k_mod _)
        (le_alignUp4k _)
        hrecs_stop

/-- Executable layout predicate used by `cache2-trace-verifier` on packing events. -/
def checkPackingLayout
    (regionSize dataEnd entryCount physicalRecords : Nat)
    (footerless warmClose : Bool) : Bool :=
  (4096 ≤ regionSize) &&
  (regionSize % 4096 == 0) &&
  (dataEnd % 32 == 0) &&
  (dataEnd ≤ regionSize) &&
  if footerless then
    (entryCount == 0) &&
    (physicalRecords == 1) &&
    (regionSize - 80 < dataEnd) &&
    (alignUp4k dataEnd ≤ regionSize)
  else if warmClose && physicalRecords == 0 then
    dataEnd == 0
  else
    let base := if warmClose then alignUp4k (dataEnd + footerLen entryCount) else regionSize
    (4096 ≤ base) &&
    (base % 4096 == 0) &&
    (base ≤ regionSize) &&
    (dataEnd + footerLen entryCount ≤ base)

end Cache2Protocol.Packing
