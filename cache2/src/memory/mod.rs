// Copyright 2026 ScopeDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Bounded shard-local RAM tier for the Cache data path.
//!
//! L1 is process-local and never participates in recovery. Entries are visible
//! immediately, may be discarded at any time, and use a small bounded eviction
//! policy.

use std::hint::spin_loop;
use std::io;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::TryLockError;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use crate::config::runtime::CachePolicy;
use crate::config::runtime::L1EvictionPolicy;
use crate::config::runtime::RuntimeOptions;
use crate::hashing::FixedPrehashedMap;
use crate::hashing::route_hash;
use crate::memory::eviction::DetachedPolicy;
use crate::memory::eviction::EvictionState;
use crate::memory::eviction::MAX_POLICY_SCAN_STEPS;
use crate::memory::eviction::MAX_POLICY_SLOT_INDEX;
use crate::memory::eviction::PolicySlot;
use crate::snapshot::CacheL1Snapshot;

mod eviction;

#[cfg(test)]
mod reuse_tests;

/// Charged retained-value ownership. Fixed entry, policy, and directory
/// storage is planned and allocated separately during open.
pub const MEMORY_ENTRY_OVERHEAD_BYTES: usize = 64;
/// Default limit on the key, value and ownership charge copied or retained
/// during L1 publication and promotion.
pub const DEFAULT_L1_ENTRY_LIMIT: usize = 256 * 1024;
/// Maximum entry charge permitted under [`CachePolicy::HighHitRate`].
pub const HIGH_HIT_RATE_L1_ENTRY_LIMIT: usize = 1024 * 1024;
/// A sequence trailer uses the spare tail of the fixed entry-overhead charge
/// so compact resident slots do not enlarge the hot Arc allocation.
const MEMORY_VALUE_SEQNO_BYTES: usize = size_of::<u64>();
/// Full-key collision work stays bounded for entries sharing one directory
/// fingerprint, including distinct keys with the same 64-bit cache hash.
const MAX_SAME_HASH_ENTRIES: usize = 8;
/// Hash chains use compact slot indices, matching the intrusive compressed
/// links used by the rest of the cache rather than allocating a bucket vector.
const NO_SLOT_INDEX: u32 = u32::MAX;
/// A foreground admission may discard only a small, fixed number of clean
/// entries. Larger compaction work degrades to L1 bypass instead of scaling
/// with shard occupancy.
const MAX_EVICTIONS_PER_INSERT: usize = 16;
const MAX_BUDGET_CAS_ATTEMPTS: usize = 8;
/// Bridge a concurrent lookup's short critical section without waiting behind
/// mutation work; exhausted attempts still fall through to L2 immediately.
const DEFAULT_L1_LOOKUP_ATTEMPTS: usize = 4;
/// Fixed per-shard ring tracking recent invalidations (`delete`, `put_l2`, and
/// oversized L1 bypasses) so preempted publishes or delayed promotions cannot
/// resurrect stale values into L1 (`64 * 16 B = 1 KiB/shard`).
const RECENT_INVALIDATION_SLOTS: usize = 64;

#[derive(Clone, Copy, Default)]
struct InvalidationRecord {
    hash: u64,
    min_live_seqno: u64,
}

struct MemoryBudget {
    capacity_bytes: usize,
    used_bytes: AtomicUsize,
}

impl MemoryBudget {
    fn new(capacity_bytes: usize) -> Self {
        Self {
            capacity_bytes,
            used_bytes: AtomicUsize::new(0),
        }
    }

    fn try_charge(self: &Arc<Self>, bytes: usize) -> MemoryChargeAttempt {
        let mut used = self.used_bytes.load(Ordering::Acquire);
        for _ in 0..MAX_BUDGET_CAS_ATTEMPTS {
            let Some(next) = used.checked_add(bytes) else {
                return MemoryChargeAttempt::Full;
            };
            if next > self.capacity_bytes {
                return MemoryChargeAttempt::Full;
            }
            match self.used_bytes.compare_exchange_weak(
                used,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return MemoryChargeAttempt::Charged(MemoryCharge {
                        budget: Some(Arc::clone(self)),
                        bytes,
                    });
                }
                Err(observed) => used = observed,
            }
        }
        MemoryChargeAttempt::Contended
    }

    fn available_bytes(&self) -> usize {
        self.capacity_bytes
            .saturating_sub(self.used_bytes.load(Ordering::Acquire))
    }

    /// Transfers exclusive victim charges to one candidate before any resident
    /// entry is removed. Net byte changes use CAS; failure leaves both
    /// accounting and the resident set unchanged.
    fn try_transfer_charge(
        self: &Arc<Self>,
        released: usize,
        required: usize,
    ) -> MemoryChargeAttempt {
        let mut used = self.used_bytes.load(Ordering::Acquire);
        for _ in 0..MAX_BUDGET_CAS_ATTEMPTS {
            let Some(next) = used
                .checked_sub(released)
                .and_then(|retained| retained.checked_add(required))
            else {
                return MemoryChargeAttempt::Full;
            };
            if next > self.capacity_bytes {
                return MemoryChargeAttempt::Full;
            }
            // Exclusive victims keep these bytes charged until the caller
            // disarms them. A net-zero transfer needs no counter update.
            if next != used
                && let Err(observed) = self.used_bytes.compare_exchange(
                    used,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
            {
                used = observed;
                continue;
            }
            return MemoryChargeAttempt::Charged(MemoryCharge {
                budget: Some(Arc::clone(self)),
                bytes: required,
            });
        }
        MemoryChargeAttempt::Contended
    }

    fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }
}

enum MemoryChargeAttempt {
    Charged(MemoryCharge),
    Full,
    Contended,
}

struct MemoryCharge {
    budget: Option<Arc<MemoryBudget>>,
    bytes: usize,
}

struct MemoryValueInner {
    bytes: Box<[u8]>,
    key_length: usize,
    charge: MemoryCharge,
}

#[derive(Clone)]
pub struct MemoryValue(Arc<MemoryValueInner>);

impl MemoryValue {
    fn try_new(
        key: &[u8],
        value: &[u8],
        seqno: u64,
        charge: MemoryCharge,
        recycled: Option<Self>,
    ) -> Option<Self> {
        let length = MEMORY_VALUE_SEQNO_BYTES + key.len() + value.len();
        // Reuse only a detached, exclusively owned allocation of the exact
        // size. Caller-held values remain immutable and keep their own charge.
        if let Some(mut recycled) = recycled
            && let Some(inner) = Arc::get_mut(&mut recycled.0)
            && inner.bytes.len() == length
        {
            inner.bytes[..key.len()].copy_from_slice(key);
            inner.bytes[key.len()..key.len() + value.len()].copy_from_slice(value);
            inner.bytes[length - MEMORY_VALUE_SEQNO_BYTES..].copy_from_slice(&seqno.to_le_bytes());
            inner.key_length = key.len();
            inner.charge = charge;
            return Some(recycled);
        }
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(length).ok()?;
        bytes.extend_from_slice(key);
        bytes.extend_from_slice(value);
        bytes.extend_from_slice(&seqno.to_le_bytes());
        Some(Self(Arc::new(MemoryValueInner {
            bytes: bytes.into_boxed_slice(),
            key_length: key.len(),
            charge,
        })))
    }

    fn charged_bytes(&self) -> usize {
        MEMORY_ENTRY_OVERHEAD_BYTES + self.0.bytes.len() - MEMORY_VALUE_SEQNO_BYTES
    }

    fn key(&self) -> &[u8] {
        &self.0.bytes[..self.0.key_length]
    }

    fn seqno(&self) -> u64 {
        let mut encoded = [0_u8; MEMORY_VALUE_SEQNO_BYTES];
        encoded.copy_from_slice(&self.0.bytes[self.0.bytes.len() - MEMORY_VALUE_SEQNO_BYTES..]);
        u64::from_le_bytes(encoded)
    }

    fn value(&self) -> &[u8] {
        &self.0.bytes[self.0.key_length..self.0.bytes.len() - MEMORY_VALUE_SEQNO_BYTES]
    }

    fn releases_charge_on_remove(&self) -> bool {
        Arc::strong_count(&self.0) == 1
    }

    fn disarm_exclusive_charge(&mut self) -> usize {
        let inner = Arc::get_mut(&mut self.0).expect("exclusive resident value gained an owner");
        inner.charge.disarm()
    }
}

impl Deref for MemoryValue {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.value()
    }
}

impl AsRef<[u8]> for MemoryValue {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

impl Drop for MemoryCharge {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            let previous = budget.used_bytes.fetch_sub(self.bytes, Ordering::AcqRel);
            debug_assert!(previous >= self.bytes);
        }
    }
}

impl MemoryCharge {
    fn disarm(&mut self) -> usize {
        let was_charged = self.budget.take().is_some();
        debug_assert!(was_charged);
        self.bytes
    }
}

struct MemoryEntry {
    value: MemoryValue,
    hash_next: u32,
}

const _: () = assert!(size_of::<MemoryEntry>() == 2 * size_of::<usize>());
const _: () = assert!(size_of::<Option<MemoryEntry>>() == 2 * size_of::<usize>());

#[derive(Clone, Copy)]
struct DetachedAdmissionEntry {
    index: usize,
    policy: DetachedPolicy,
    transfers_charge: bool,
}

struct AdmissionVictims {
    victims: [Option<DetachedAdmissionEntry>; MAX_EVICTIONS_PER_INSERT],
    len: usize,
    released_bytes: usize,
}

impl AdmissionVictims {
    const fn new() -> Self {
        Self {
            victims: [None; MAX_EVICTIONS_PER_INSERT],
            len: 0,
            released_bytes: 0,
        }
    }

    fn push(&mut self, victim: DetachedAdmissionEntry) {
        let slot = self
            .victims
            .get_mut(self.len)
            .expect("admission victims exceed their fixed budget");
        *slot = Some(victim);
        self.len += 1;
        self.released_bytes = self.released_bytes.saturating_add(victim.policy.weight());
    }

    fn iter(&self) -> impl Iterator<Item = DetachedAdmissionEntry> + '_ {
        self.victims[..self.len]
            .iter()
            .map(|victim| victim.expect("selected victim slot is populated"))
    }

    fn iter_rev(&self) -> impl Iterator<Item = DetachedAdmissionEntry> + '_ {
        self.victims[..self.len]
            .iter()
            .rev()
            .map(|victim| victim.expect("selected victim slot is populated"))
    }
}

struct MemoryShard {
    budget: Arc<MemoryBudget>,
    eviction: EvictionState,
    directory: FixedPrehashedMap,
    slots: Box<[Option<MemoryEntry>]>,
    policy_slots: Box<[PolicySlot]>,
    free_head: u32,
    free_count: usize,
    resident_bytes: usize,
    invalidation_epoch: u64,
    ring_writes: u64,
    evicted_invalidation_floor: u64,
    recent_invalidations: Box<[InvalidationRecord]>,
    recent_invalidation_cursor: usize,
}

impl MemoryShard {
    fn new(
        capacity_bytes: usize,
        maximum_entries: usize,
        eviction_policy: L1EvictionPolicy,
    ) -> io::Result<Self> {
        let budget = Arc::new(MemoryBudget::new(capacity_bytes));
        let directory = FixedPrehashedMap::try_new(maximum_entries)?;
        let mut slots = Vec::new();
        slots.try_reserve_exact(maximum_entries).map_err(|_| {
            io::Error::new(io::ErrorKind::OutOfMemory, "cannot allocate L1 entry slots")
        })?;
        slots.resize_with(maximum_entries, || None);
        let mut policy_slots = Vec::new();
        policy_slots
            .try_reserve_exact(maximum_entries)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "cannot allocate L1 policy slots",
                )
            })?;
        policy_slots.resize(maximum_entries, PolicySlot::default());
        for (index, slot) in policy_slots.iter_mut().enumerate() {
            let next = if index + 1 == maximum_entries {
                NO_SLOT_INDEX
            } else {
                u32::try_from(index + 1).expect("validated L1 entry capacity exceeds u32")
            };
            *slot = PolicySlot::new_free(next);
        }
        let recent_invalidation_len = if maximum_entries == 0 {
            0
        } else {
            RECENT_INVALIDATION_SLOTS
        };
        let mut recent_invalidations = Vec::new();
        recent_invalidations
            .try_reserve_exact(recent_invalidation_len)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "cannot allocate L1 invalidation ring",
                )
            })?;
        recent_invalidations.resize(recent_invalidation_len, InvalidationRecord::default());
        Ok(Self {
            budget,
            eviction: EvictionState::new(eviction_policy, capacity_bytes, maximum_entries)?,
            directory,
            slots: slots.into_boxed_slice(),
            policy_slots: policy_slots.into_boxed_slice(),
            free_head: if maximum_entries == 0 {
                NO_SLOT_INDEX
            } else {
                0
            },
            free_count: maximum_entries,
            resident_bytes: 0,
            invalidation_epoch: 0,
            ring_writes: 0,
            evicted_invalidation_floor: 0,
            recent_invalidations: recent_invalidations.into_boxed_slice(),
            recent_invalidation_cursor: 0,
        })
    }

    fn record_invalidation(&mut self, hash: u64, min_live_seqno: u64) {
        self.invalidation_epoch = self.invalidation_epoch.wrapping_add(1);
        self.record_hash_floor(hash, min_live_seqno);
    }

    /// Appends `(hash, min_live_seqno)` into the fixed FIFO invalidation ring
    /// in O(1), advancing `evicted_invalidation_floor` whenever a populated
    /// slot is overwritten.
    ///
    /// Pure FIFO ordering establishes two invariants:
    /// 1. Any entry written at `ring_writes = t` remains in the ring while `shard.ring_writes - t <
    ///    RECENT_INVALIDATION_SLOTS`, so `promote` need only check the ring plus `ring_writes -
    ///    token.ring_writes < 64`.
    /// 2. Any entry overwritten out of the ring raises `evicted_invalidation_floor`, so a preempted
    ///    `publish` with an older `seqno` is always rejected even after arbitrarily many ring
    ///    wraps.
    fn record_hash_floor(&mut self, hash: u64, min_live_seqno: u64) {
        if self.recent_invalidations.is_empty() || min_live_seqno == 0 {
            return;
        }
        let cursor = self.recent_invalidation_cursor;
        let overwritten = self.recent_invalidations[cursor];
        if overwritten.min_live_seqno != 0 {
            self.evicted_invalidation_floor = self
                .evicted_invalidation_floor
                .max(overwritten.min_live_seqno);
        }
        self.recent_invalidations[cursor] = InvalidationRecord {
            hash,
            min_live_seqno,
        };
        self.recent_invalidation_cursor = (cursor + 1) % self.recent_invalidations.len();
        self.ring_writes = self.ring_writes.wrapping_add(1);
    }

    fn is_invalidated(&self, hash: u64, seqno: u64) -> bool {
        self.recent_invalidations.iter().any(|record| {
            record.min_live_seqno != 0 && record.hash == hash && seqno < record.min_live_seqno
        })
    }

    fn is_publish_invalidated(&self, hash: u64, seqno: u64) -> bool {
        seqno < self.evicted_invalidation_floor || self.is_invalidated(hash, seqno)
    }

    fn find(&self, hash: u64, key: &[u8]) -> Option<usize> {
        let mut cursor = self.directory.get(hash)?;
        for _ in 0..MAX_SAME_HASH_ENTRIES {
            let index = usize::try_from(cursor).ok()?;
            let entry = self.slots.get(index).and_then(Option::as_ref)?;
            if self.policy_slots.get(index).map(PolicySlot::hash) == Some(hash)
                && entry.value.key() == key
            {
                return Some(index);
            }
            if entry.hash_next == NO_SLOT_INDEX {
                return None;
            }
            cursor = entry.hash_next;
        }
        None
    }

    fn hash_chain_is_full(&self, hash: u64) -> bool {
        let Some(mut cursor) = self.directory.get(hash) else {
            return false;
        };
        for depth in 0..MAX_SAME_HASH_ENTRIES {
            let Ok(index) = usize::try_from(cursor) else {
                return true;
            };
            let Some(entry) = self.slots.get(index).and_then(Option::as_ref) else {
                return true;
            };
            if entry.hash_next == NO_SLOT_INDEX {
                return depth + 1 == MAX_SAME_HASH_ENTRIES;
            }
            cursor = entry.hash_next;
        }
        true
    }

    fn remove_slot(&mut self, index: usize) {
        drop(self.take_slot(index));
    }

    fn take_slot(&mut self, index: usize) -> Option<MemoryValue> {
        self.slots.get(index).and_then(Option::as_ref)?;
        let slot = self.eviction.remove(&mut self.policy_slots, index);
        self.remove_slot_after_policy(index, slot.hash(), false)
    }

    fn remove_slot_after_policy(
        &mut self,
        index: usize,
        hash: u64,
        transfer_charge: bool,
    ) -> Option<MemoryValue> {
        let mut cursor = self.directory.get(hash)?;
        let mut predecessor = None;
        let mut found = false;
        for _ in 0..MAX_SAME_HASH_ENTRIES {
            let Ok(candidate) = usize::try_from(cursor) else {
                break;
            };
            if candidate == index {
                found = true;
                break;
            }
            let Some(entry) = self.slots.get(candidate).and_then(Option::as_ref) else {
                break;
            };
            if entry.hash_next == NO_SLOT_INDEX {
                break;
            }
            predecessor = Some(candidate);
            cursor = entry.hash_next;
        }
        debug_assert!(found, "resident slot must remain in its hash chain");
        if !found {
            return None;
        }

        let mut entry = self.slots[index].take().expect("resident slot disappeared");
        if let Some(predecessor) = predecessor {
            self.slots[predecessor]
                .as_mut()
                .expect("hash-chain predecessor disappeared")
                .hash_next = entry.hash_next;
        } else if entry.hash_next == NO_SLOT_INDEX {
            let removed = self.directory.remove(hash);
            debug_assert_eq!(removed, u32::try_from(index).ok());
        } else {
            let replaced = self
                .directory
                .insert(hash, entry.hash_next)
                .expect("preflighted fixed L1 directory insertion");
            debug_assert!(replaced.is_some());
        }

        let resident_bytes = entry.value.charged_bytes();
        if transfer_charge {
            let released = entry.value.disarm_exclusive_charge();
            debug_assert_eq!(released, resident_bytes);
        }
        self.resident_bytes = self.resident_bytes.saturating_sub(resident_bytes);
        debug_assert!(self.free_count < self.slots.len());
        let packed = u32::try_from(index).expect("memory slot index exceeds u32");
        self.policy_slots[index] = PolicySlot::new_free(self.free_head);
        self.free_head = packed;
        self.free_count += 1;
        Some(entry.value)
    }

    fn detach_for_admission(&mut self, index: usize) -> DetachedAdmissionEntry {
        let entry = self.slots[index]
            .as_ref()
            .expect("resident policy slot has no memory entry");
        let weight = entry.value.charged_bytes();
        let transfers_charge = entry.value.releases_charge_on_remove();
        let policy = self
            .eviction
            .detach_for_admission(&mut self.policy_slots, index, weight);
        DetachedAdmissionEntry {
            index,
            policy,
            transfers_charge,
        }
    }

    fn restore_detached(&mut self, entry: DetachedAdmissionEntry) {
        self.eviction
            .restore_for_admission(&mut self.policy_slots, entry.index, entry.policy);
    }

    fn commit_detached(
        &mut self,
        entry: DetachedAdmissionEntry,
        record_eviction: bool,
    ) -> Option<MemoryValue> {
        let value =
            self.remove_slot_after_policy(entry.index, entry.policy.hash(), entry.transfers_charge);
        if record_eviction {
            if let Some(evicted) = &value {
                self.record_hash_floor(entry.policy.hash(), evicted.seqno());
            }
            self.eviction.commit_eviction(entry.policy);
        }
        value
    }

    fn restore_admission(
        &mut self,
        replacement: Option<DetachedAdmissionEntry>,
        victims: &AdmissionVictims,
    ) {
        for victim in victims.iter_rev() {
            self.restore_detached(victim);
        }
        if let Some(replacement) = replacement {
            self.restore_detached(replacement);
        }
    }

    fn charge_with_eviction(
        &mut self,
        required: usize,
        replacement: Option<usize>,
    ) -> ChargeResult {
        if required > self.budget.capacity_bytes {
            return ChargeResult::Rejected;
        }
        let needs_slot = replacement.is_none() && self.free_head == NO_SLOT_INDEX;
        match self.budget.try_charge(required) {
            MemoryChargeAttempt::Charged(charge) => {
                if needs_slot {
                    return self.charge_with_slot_eviction(charge);
                }
                let recycled = replacement.and_then(|index| self.take_slot(index));
                return ChargeResult::Charged {
                    charge,
                    evictions: 0,
                    recycled,
                };
            }
            MemoryChargeAttempt::Contended => {
                return ChargeResult::Rejected;
            }
            MemoryChargeAttempt::Full => {}
        }

        let replacement = replacement.map(|index| self.detach_for_admission(index));
        let replacement_bytes = replacement
            .filter(|entry| entry.transfers_charge)
            .map_or(0, |entry| entry.policy.weight());
        let mut victims = AdmissionVictims::new();
        let mut remaining_steps = MAX_POLICY_SCAN_STEPS;
        while replacement_bytes.saturating_add(victims.released_bytes)
            < required.saturating_sub(self.budget.available_bytes())
            && victims.len < MAX_EVICTIONS_PER_INSERT
            && remaining_steps > 0
        {
            let candidate = {
                let slots = &self.slots;
                self.eviction
                    .select_victim(&mut self.policy_slots, &mut remaining_steps, |index| {
                        slots[index]
                            .as_ref()
                            .expect("resident policy slot has no memory entry")
                            .value
                            .releases_charge_on_remove()
                    })
            };
            let Some(candidate) = candidate else {
                break;
            };
            let detached = self.detach_for_admission(candidate);
            debug_assert!(detached.transfers_charge);
            victims.push(detached);
        }
        let released = replacement_bytes.saturating_add(victims.released_bytes);
        let required_release = required.saturating_sub(self.budget.available_bytes());
        if released < required_release {
            self.restore_admission(replacement, &victims);
            return ChargeResult::Rejected;
        }

        let charge = match self.budget.try_transfer_charge(released, required) {
            MemoryChargeAttempt::Charged(charge) => charge,
            MemoryChargeAttempt::Full | MemoryChargeAttempt::Contended => {
                self.restore_admission(replacement, &victims);
                return ChargeResult::Rejected;
            }
        };

        let mut recycled = replacement.and_then(|entry| self.commit_detached(entry, false));
        for victim in victims.iter() {
            let value = self.commit_detached(victim, true);
            if recycled.as_ref().is_none_or(|value| {
                value.charged_bytes() != required || !value.releases_charge_on_remove()
            }) {
                recycled = value;
            }
        }
        ChargeResult::Charged {
            charge,
            evictions: victims.len,
            recycled,
        }
    }

    fn charge_with_slot_eviction(&mut self, charge: MemoryCharge) -> ChargeResult {
        let mut remaining_steps = MAX_POLICY_SCAN_STEPS;
        let candidate = {
            self.eviction
                .select_victim(&mut self.policy_slots, &mut remaining_steps, |_| true)
        };
        let Some(candidate) = candidate else {
            return ChargeResult::Rejected;
        };
        let mut victim = self.detach_for_admission(candidate);
        // The candidate was charged independently because byte capacity was
        // available. Let an exclusive victim release its own charge normally.
        victim.transfers_charge = false;
        let recycled = self.commit_detached(victim, true);
        ChargeResult::Charged {
            charge,
            evictions: 1,
            recycled,
        }
    }

    fn insert(
        &mut self,
        hash: u64,
        key: &[u8],
        value: &[u8],
        seqno: u64,
        charged_bytes: usize,
        replacement: Option<usize>,
    ) -> MemoryInsertResult {
        if (replacement.is_none() && self.hash_chain_is_full(hash))
            || !self.directory.can_upsert(hash)
        {
            return MemoryInsertResult::bypassed(0);
        }

        let (charge, evictions, recycled) =
            match self.charge_with_eviction(charged_bytes, replacement) {
                ChargeResult::Charged {
                    charge,
                    evictions,
                    recycled,
                } => (charge, evictions, recycled),
                ChargeResult::Rejected => {
                    return MemoryInsertResult::bypassed(0);
                }
            };
        let packed_index = self.free_head;
        if packed_index == NO_SLOT_INDEX {
            return MemoryInsertResult::bypassed(evictions);
        }
        let Ok(index) = usize::try_from(packed_index) else {
            return MemoryInsertResult::bypassed(evictions);
        };
        let Some(memory_value) = MemoryValue::try_new(key, value, seqno, charge, recycled) else {
            return MemoryInsertResult::bypassed(evictions);
        };
        let previous_head = self
            .directory
            .insert(hash, packed_index)
            .expect("preflighted fixed L1 directory insertion");
        let entry = MemoryEntry {
            value: memory_value,
            hash_next: previous_head.unwrap_or(NO_SLOT_INDEX),
        };
        self.free_head = self.policy_slots[index].free_next();
        debug_assert_ne!(self.free_count, 0);
        self.free_count -= 1;
        self.slots[index] = Some(entry);
        self.resident_bytes = self.resident_bytes.saturating_add(charged_bytes);
        self.eviction
            .insert(&mut self.policy_slots, index, hash, charged_bytes);
        MemoryInsertResult {
            slot: Some(packed_index),
            evictions,
        }
    }
}

enum ChargeResult {
    Charged {
        charge: MemoryCharge,
        evictions: usize,
        recycled: Option<MemoryValue>,
    },
    Rejected,
}

#[derive(Clone, Copy)]
struct MemoryInsertResult {
    slot: Option<u32>,
    evictions: usize,
}

impl MemoryInsertResult {
    const fn bypassed(evictions: usize) -> Self {
        Self {
            slot: None,
            evictions,
        }
    }

    const fn inserted(self) -> bool {
        self.slot.is_some()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemoryReadToken {
    shard_id: usize,
    invalidation_epoch: Option<u64>,
    ring_writes: u64,
}

pub enum MemoryLookup {
    Hit(MemoryValue),
    Miss(MemoryReadToken),
}

pub struct MemoryStore {
    shards: Box<[MemoryShardLock]>,
    metrics: MemoryMetrics,
    max_entry_bytes: usize,
    lookup_attempts: usize,
    entry_capacity: usize,
    metadata_bytes: usize,
}

#[repr(align(64))]
struct MemoryShardLock(Mutex<MemoryShard>);

impl Deref for MemoryShardLock {
    type Target = Mutex<MemoryShard>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

struct MemoryMetrics {
    enabled: bool,
    evictions: AtomicU64,
    bypasses: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MemoryMetricsSnapshot {
    pub evictions: u64,
    pub bypasses: u64,
}

impl MemoryStore {
    pub fn maximum_entry_capacity(capacity_bytes: usize, shard_count: usize) -> usize {
        if shard_count == 0 {
            return 0;
        }
        (0..shard_count).fold(0_usize, |total, shard_id| {
            total.saturating_add(
                (shard_share(capacity_bytes, shard_count, shard_id) / MEMORY_ENTRY_OVERHEAD_BYTES)
                    .min(MAX_POLICY_SLOT_INDEX.saturating_add(1)),
            )
        })
    }

    pub fn for_runtime(options: &RuntimeOptions, entry_capacity: usize) -> io::Result<Self> {
        let mut store = Self::new(
            options.l1_capacity_bytes,
            entry_capacity,
            options.l1_shards,
            options.l1_eviction_policy,
            options.stats.activity_counters,
        )?;
        if options.cache_policy == CachePolicy::HighHitRate {
            // A larger copy holds one shard lock. Keep room for other keys
            // and cap that work even when a shard has gigabytes available.
            let shard_bytes = options.l1_capacity_bytes / options.l1_shards;
            store.max_entry_bytes =
                (shard_bytes / 16).clamp(DEFAULT_L1_ENTRY_LIMIT, HIGH_HIT_RATE_L1_ENTRY_LIMIT);
            store.lookup_attempts = 2 * DEFAULT_L1_LOOKUP_ATTEMPTS;
        }
        Ok(store)
    }

    fn new(
        capacity_bytes: usize,
        entry_capacity: usize,
        shard_count: usize,
        eviction_policy: L1EvictionPolicy,
        activity_counters_enabled: bool,
    ) -> io::Result<Self> {
        let metadata_bytes =
            Self::allocation_bytes(capacity_bytes, entry_capacity, shard_count, eviction_policy)?;
        let mut shards = Vec::new();
        shards.try_reserve_exact(shard_count).map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "cannot allocate memory-tier shards",
            )
        })?;
        let mut actual_entry_capacity = 0_usize;
        for shard_id in 0..shard_count {
            let (shard_capacity, shard_entries) =
                shard_geometry(capacity_bytes, entry_capacity, shard_count, shard_id);
            actual_entry_capacity += shard_entries;
            shards.push(MemoryShardLock(Mutex::new(MemoryShard::new(
                shard_capacity,
                shard_entries,
                eviction_policy,
            )?)));
        }
        Ok(Self {
            shards: shards.into_boxed_slice(),
            metrics: MemoryMetrics {
                enabled: activity_counters_enabled,
                evictions: AtomicU64::new(0),
                bypasses: AtomicU64::new(0),
            },
            max_entry_bytes: DEFAULT_L1_ENTRY_LIMIT,
            lookup_attempts: DEFAULT_L1_LOOKUP_ATTEMPTS,
            entry_capacity: actual_entry_capacity,
            metadata_bytes,
        })
    }

    pub fn allocation_bytes(
        capacity_bytes: usize,
        entry_capacity: usize,
        shard_count: usize,
        eviction_policy: L1EvictionPolicy,
    ) -> io::Result<usize> {
        if shard_count == 0 {
            return Err(invalid_memory_layout(
                "memory tier requires at least one shard",
            ));
        }
        let mut total = 0_usize;
        for shard_id in 0..shard_count {
            let (_, shard_entries) =
                shard_geometry(capacity_bytes, entry_capacity, shard_count, shard_id);
            let fixed_slots = shard_entries
                .checked_mul(size_of::<Option<MemoryEntry>>())
                .and_then(|bytes| {
                    shard_entries
                        .checked_mul(size_of::<PolicySlot>())
                        .and_then(|policy| bytes.checked_add(policy))
                })
                .ok_or_else(|| invalid_memory_layout("L1 slot memory layout overflow"))?;
            let directory = FixedPrehashedMap::allocation_bytes(shard_entries)?;
            let eviction = EvictionState::allocation_bytes(eviction_policy, shard_entries)?;
            let invalidation_ring = if shard_entries == 0 {
                0
            } else {
                RECENT_INVALIDATION_SLOTS
                    .checked_mul(size_of::<InvalidationRecord>())
                    .ok_or_else(|| invalid_memory_layout("L1 invalidation ring layout overflow"))?
            };
            total = total
                .checked_add(fixed_slots)
                .and_then(|bytes| bytes.checked_add(directory))
                .and_then(|bytes| bytes.checked_add(eviction))
                .and_then(|bytes| bytes.checked_add(invalidation_ring))
                .ok_or_else(|| invalid_memory_layout("L1 metadata memory layout overflow"))?;
        }
        Ok(total)
    }

    pub fn publish(&self, hash: u64, key: &[u8], value: &[u8], seqno: u64) -> bool {
        if self.entry_capacity == 0 {
            self.record_insert(MemoryInsertResult::bypassed(0));
            return false;
        }
        let Some(charged_bytes) = memory_entry_bytes(key, value) else {
            self.record_insert(MemoryInsertResult::bypassed(0));
            return false;
        };
        let shard_id = self.route(hash);
        let Some(mut shard) = self.try_lock_shard(shard_id) else {
            self.record_insert(MemoryInsertResult::bypassed(0));
            return false;
        };
        let existing = shard.find(hash, key);
        if existing.is_some_and(|index| {
            shard.slots[index]
                .as_ref()
                .is_some_and(|entry| entry.value.seqno() >= seqno)
        }) {
            return true;
        }
        if shard.is_publish_invalidated(hash, seqno) {
            if let Some(index) = existing {
                shard.remove_slot(index);
            }
            shard.record_invalidation(hash, seqno);
            drop(shard);
            self.record_insert(MemoryInsertResult::bypassed(0));
            return false;
        }
        if charged_bytes > self.max_entry_bytes {
            if let Some(index) = existing {
                shard.remove_slot(index);
            }
            shard.record_invalidation(hash, seqno);
            drop(shard);
            self.record_insert(MemoryInsertResult::bypassed(0));
            return false;
        }
        let result = shard.insert(hash, key, value, seqno, charged_bytes, existing);
        if !result.inserted() && existing.is_none() {
            shard.record_invalidation(hash, seqno);
        }
        drop(shard);
        self.record_insert(result);
        result.inserted()
    }

    /// Best-effort exact-key cleanup for a sequenced delete. Contention
    /// bypasses L1, and a newer resident value is never removed.
    pub fn delete(&self, hash: u64, key: &[u8], seqno: u64) -> bool {
        if self.entry_capacity == 0 {
            return true;
        }
        let shard_id = self.route(hash);
        let Some(mut shard) = self.try_lock_shard(shard_id) else {
            self.record_insert(MemoryInsertResult::bypassed(0));
            return false;
        };
        shard.record_invalidation(hash, seqno.saturating_add(1));
        let Some(index) = shard.find(hash, key) else {
            return true;
        };
        if shard.slots[index]
            .as_ref()
            .is_some_and(|entry| entry.value.seqno() > seqno)
        {
            return true;
        }
        shard.remove_slot(index);
        true
    }

    /// Best-effort exact-key cleanup for an L2-only write (`put_l2`) at
    /// `seqno`. Evicts any strictly older resident entry and blocks stale
    /// promotions/publishes (`< seqno`), while allowing a subsequent `get`
    /// reading `seqno` itself to promote into L1.
    pub fn invalidate_older(&self, hash: u64, key: &[u8], seqno: u64) -> bool {
        if self.entry_capacity == 0 {
            return true;
        }
        let shard_id = self.route(hash);
        let Some(mut shard) = self.try_lock_shard(shard_id) else {
            self.record_insert(MemoryInsertResult::bypassed(0));
            return false;
        };
        shard.record_invalidation(hash, seqno);
        let Some(index) = shard.find(hash, key) else {
            return true;
        };
        if shard.slots[index]
            .as_ref()
            .is_some_and(|entry| entry.value.seqno() >= seqno)
        {
            return true;
        }
        shard.remove_slot(index);
        true
    }

    #[cfg(all(test, feature = "test-utils"))]
    pub fn evict_for_test(&self, hash: u64, key: &[u8]) -> bool {
        if self.entry_capacity == 0 {
            return true;
        }
        let shard_id = self.route(hash);
        let Some(mut shard) = self.try_lock_shard(shard_id) else {
            return false;
        };
        if let Some(index) = shard.find(hash, key) {
            shard.remove_slot(index);
        }
        true
    }

    pub fn lookup(&self, hash: u64, key: &[u8]) -> MemoryLookup {
        let shard_id = self.route(hash);
        if self.entry_capacity == 0 {
            return MemoryLookup::Miss(MemoryReadToken {
                shard_id,
                invalidation_epoch: None,
                ring_writes: 0,
            });
        }
        let mut attempts = 1;
        let mut shard = loop {
            match self.shards[shard_id].try_lock() {
                Ok(shard) => break shard,
                Err(TryLockError::WouldBlock) if attempts < self.lookup_attempts => {
                    attempts += 1;
                    spin_loop();
                }
                Err(TryLockError::WouldBlock | TryLockError::Poisoned(_)) => {
                    return MemoryLookup::Miss(MemoryReadToken {
                        shard_id,
                        invalidation_epoch: None,
                        ring_writes: 0,
                    });
                }
            }
        };
        let Some(index) = shard.find(hash, key) else {
            return MemoryLookup::Miss(MemoryReadToken {
                shard_id,
                invalidation_epoch: Some(shard.invalidation_epoch),
                ring_writes: shard.ring_writes,
            });
        };
        let shard = &mut *shard;
        shard.eviction.record_hit(&mut shard.policy_slots, index);
        let entry = shard.slots[index]
            .as_ref()
            .expect("memory directory points to a live slot");
        MemoryLookup::Hit(entry.value.clone())
    }

    pub fn promote(
        &self,
        token: MemoryReadToken,
        hash: u64,
        key: &[u8],
        value: &[u8],
        seqno: u64,
    ) -> Option<MemoryValue> {
        if token.shard_id != self.route(hash) {
            return None;
        }
        if self.entry_capacity == 0 {
            self.record_insert(MemoryInsertResult::bypassed(0));
            return None;
        }
        let Some(charged_bytes) = memory_entry_bytes(key, value) else {
            self.record_insert(MemoryInsertResult::bypassed(0));
            return None;
        };
        if charged_bytes > self.max_entry_bytes {
            self.record_insert(MemoryInsertResult::bypassed(0));
            return None;
        }
        let mut shard = self.try_lock_shard(token.shard_id)?;
        let existing = shard.find(hash, key);
        if let Some(index) = existing
            && shard.slots[index]
                .as_ref()
                .is_some_and(|entry| entry.value.seqno() >= seqno)
        {
            let shard = &mut *shard;
            shard.eviction.record_hit(&mut shard.policy_slots, index);
            return Some(
                shard.slots[index]
                    .as_ref()
                    .expect("memory directory points to a live slot")
                    .value
                    .clone(),
            );
        }
        if existing.is_none()
            && (token.invalidation_epoch != Some(shard.invalidation_epoch)
                || shard.ring_writes.wrapping_sub(token.ring_writes)
                    >= RECENT_INVALIDATION_SLOTS as u64)
        {
            return None;
        }
        if shard.is_invalidated(hash, seqno) {
            if let Some(index) = existing {
                shard.remove_slot(index);
            }
            return None;
        }
        let result = shard.insert(hash, key, value, seqno, charged_bytes, existing);
        let promoted = result.slot.map(|packed_index| {
            let index = usize::try_from(packed_index).expect("memory slot index exceeds usize");
            shard.slots[index]
                .as_ref()
                .expect("memory directory points to the promoted entry")
                .value
                .clone()
        });
        drop(shard);
        self.record_insert(result);
        promoted
    }

    pub fn metrics_snapshot(&self) -> MemoryMetricsSnapshot {
        MemoryMetricsSnapshot {
            evictions: self.metrics.evictions.load(Ordering::Relaxed),
            bypasses: self.metrics.bypasses.load(Ordering::Relaxed),
        }
    }

    pub fn detailed_snapshot(&self) -> io::Result<CacheL1Snapshot> {
        let mut resident_entries = 0_usize;
        let mut resident_bytes = 0_usize;
        let mut charged_bytes = 0_usize;
        for shard in &self.shards {
            let shard = shard
                .lock()
                .map_err(|_| io::Error::other("L1 shard is poisoned"))?;
            resident_entries += shard.slots.len().saturating_sub(shard.free_count);
            resident_bytes += shard.resident_bytes;
            charged_bytes += shard.budget.used_bytes();
        }
        Ok(CacheL1Snapshot {
            entry_capacity: self.entry_capacity,
            resident_entries,
            resident_bytes,
            retained_bytes: charged_bytes.saturating_sub(resident_bytes),
            metadata_bytes: self.metadata_bytes,
        })
    }

    fn record_insert(&self, result: MemoryInsertResult) {
        if !self.metrics.enabled {
            return;
        }
        if result.evictions != 0 {
            self.metrics.evictions.fetch_add(
                u64::try_from(result.evictions).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
        }
        if !result.inserted() {
            self.metrics.bypasses.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn route(&self, hash: u64) -> usize {
        route_hash(hash, self.shards.len())
    }

    fn try_lock_shard(&self, shard_id: usize) -> Option<MutexGuard<'_, MemoryShard>> {
        self.shards[shard_id].try_lock().ok()
    }
}

fn memory_entry_bytes(key: &[u8], value: &[u8]) -> Option<usize> {
    MEMORY_ENTRY_OVERHEAD_BYTES
        .checked_add(key.len())
        .and_then(|bytes| bytes.checked_add(value.len()))
}

fn shard_geometry(
    capacity_bytes: usize,
    entry_capacity: usize,
    shard_count: usize,
    shard_id: usize,
) -> (usize, usize) {
    let shard_capacity = shard_share(capacity_bytes, shard_count, shard_id);
    let shard_entries = shard_share(entry_capacity, shard_count, shard_id)
        .min(shard_capacity / MEMORY_ENTRY_OVERHEAD_BYTES)
        .min(MAX_POLICY_SLOT_INDEX.saturating_add(1));
    (shard_capacity, shard_entries)
}

fn shard_share(total: usize, shard_count: usize, shard_id: usize) -> usize {
    total / shard_count + usize::from(shard_id < total % shard_count)
}

fn invalid_memory_layout(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread;

    use super::*;
    use crate::fixtures::L1_EVICTION_POLICIES;

    fn store(capacity_bytes: usize, shard_count: usize) -> MemoryStore {
        store_with_policy(capacity_bytes, shard_count, L1EvictionPolicy::default())
    }

    fn store_with_policy(
        capacity_bytes: usize,
        shard_count: usize,
        policy: L1EvictionPolicy,
    ) -> MemoryStore {
        MemoryStore::new(
            capacity_bytes,
            capacity_bytes / MEMORY_ENTRY_OVERHEAD_BYTES,
            shard_count,
            policy,
            true,
        )
        .unwrap()
    }

    fn assert_hit(store: &MemoryStore, hash: u64, key: &[u8]) {
        assert!(matches!(store.lookup(hash, key), MemoryLookup::Hit(_)));
    }

    fn assert_miss(store: &MemoryStore, hash: u64, key: &[u8]) {
        assert!(matches!(store.lookup(hash, key), MemoryLookup::Miss(_)));
    }

    #[test]
    fn explicit_clock_uses_compact_resident_order() {
        let options = RuntimeOptions {
            l1_capacity_bytes: 3 * memory_entry_bytes(b"a", &[]).unwrap(),
            l1_shards: 1,
            l1_eviction_policy: L1EvictionPolicy::Clock,
            ..RuntimeOptions::default()
        };
        let store = MemoryStore::for_runtime(&options, 3).unwrap();
        for id in 0..3_u8 {
            assert!(store.publish(u64::from(id), &[id], &[], 1));
        }
        assert_hit(&store, 1, &[1]);
        for id in 3..5_u8 {
            assert!(store.publish(u64::from(id), &[id], &[], 1));
        }
        // CLOCK moves 2 into the vacated position of 0, then skips 1.
        assert_hit(&store, 2, &[2]);
        assert_miss(&store, 3, &[3]);
    }

    #[test]
    fn sieve_revisits_cold_entries_while_protecting_a_reused_key() {
        const CAPACITY: usize = 8;
        let bytes = CAPACITY * memory_entry_bytes(b"a", &[]).unwrap();
        let store = store_with_policy(bytes, 1, L1EvictionPolicy::Sieve);
        for id in 0..CAPACITY as u8 {
            assert!(store.publish(u64::from(id), &[id], &[], 1));
        }
        assert_hit(&store, 0, &[0]);
        assert_hit(&store, 1, &[1]);
        // Keep hitting 0 across multiple scans, but stop reading 1.
        for id in CAPACITY..16 * CAPACITY {
            if id % CAPACITY == CAPACITY / 2 {
                assert_hit(&store, 0, &[0]);
            }
            assert!(store.publish(id as u64, &[id as u8], &[], 1));
        }
        assert_hit(&store, 0, &[0]);
        assert_miss(&store, 1, &[1]);
    }

    #[test]
    fn recycled_eviction_rewrites_key_and_sequence_with_exact_accounting() {
        for policy in L1_EVICTION_POLICIES {
            let charge = memory_entry_bytes(b"a", &[1; 128]).unwrap();
            // Exercise both byte pressure (transferred charge) and slot
            // pressure with spare byte capacity (independent new charge).
            for capacity in [charge, 2 * charge] {
                let store = MemoryStore::new(capacity, 1, 1, policy, true).unwrap();
                assert!(store.publish(7, b"a", &[1; 128], 1));
                let old_address = match store.lookup(7, b"a") {
                    MemoryLookup::Hit(value) => Arc::as_ptr(&value.0),
                    MemoryLookup::Miss(_) => panic!("initial value must be resident"),
                };
                assert!(store.publish(8, b"bb", &[2; 127], 2));
                assert_miss(&store, 7, b"a");
                let MemoryLookup::Hit(value) = store.lookup(8, b"bb") else {
                    panic!("replacement must be resident");
                };
                assert_eq!(Arc::as_ptr(&value.0), old_address);
                assert_eq!(value.key(), b"bb");
                assert_eq!(value.as_ref(), &[2; 127]);
                assert_eq!(value.seqno(), 2);
                let snapshot = store.detailed_snapshot().unwrap();
                assert_eq!(snapshot.resident_entries, 1);
                assert_eq!(snapshot.resident_bytes, charge);
                assert_eq!(snapshot.retained_bytes, 0);
                assert_eq!(store.shards[0].lock().unwrap().budget.used_bytes(), charge);
                assert_eq!(store.metrics_snapshot().evictions, 1);
            }
        }
    }

    #[test]
    fn recycled_replacement_preserves_caller_owned_values() {
        for policy in L1_EVICTION_POLICIES {
            let charge = memory_entry_bytes(b"key", &[1; 128]).unwrap();
            let store = MemoryStore::new(2 * charge, 2, 1, policy, true).unwrap();
            assert!(store.publish(7, b"key", &[1; 128], 1));
            let MemoryLookup::Hit(held) = store.lookup(7, b"key") else {
                panic!("initial value must be resident");
            };
            assert!(store.publish(7, b"key", &[2; 128], 2));
            let address = match store.lookup(7, b"key") {
                MemoryLookup::Hit(value) => {
                    assert!(!Arc::ptr_eq(&value.0, &held.0));
                    assert_eq!(value.as_ref(), &[2; 128]);
                    Arc::as_ptr(&value.0)
                }
                MemoryLookup::Miss(_) => panic!("newer value must be resident"),
            };
            assert_eq!(held.as_ref(), &[1; 128]);
            assert_eq!(held.seqno(), 1);
            assert_eq!(store.detailed_snapshot().unwrap().retained_bytes, charge);

            // The newer resident allocation is exclusive, while the caller's
            // old value still owns its separate charge. Reuse must not exceed
            // the full budget or alter that old value.
            assert!(store.publish(7, b"key", &[3; 128], 3));
            let MemoryLookup::Hit(value) = store.lookup(7, b"key") else {
                panic!("latest value must be resident");
            };
            assert_eq!(Arc::as_ptr(&value.0), address);
            assert_eq!(value.as_ref(), &[3; 128]);
            assert_eq!(value.seqno(), 3);
            assert_eq!(held.as_ref(), &[1; 128]);
            drop(held);
            assert_eq!(store.detailed_snapshot().unwrap().retained_bytes, 0);
            assert_eq!(store.shards[0].lock().unwrap().budget.used_bytes(), charge);
        }
    }

    #[test]
    fn published_value_is_visible_and_immediately_evictable() {
        let store = store(512, 1);
        assert!(store.publish(7, b"a", b"value-a", 1));
        assert!(matches!(
            store.lookup(7, b"a"),
            MemoryLookup::Hit(value) if value.as_ref() == b"value-a"
        ));

        assert!(store.publish(8, b"b", &[2; 300], 2));
        assert!(matches!(
            store.lookup(8, b"b"),
            MemoryLookup::Hit(value) if value.len() == 300
        ));
    }

    #[test]
    fn entries_above_the_l1_limit_bypass_and_clean_an_older_exact_key() {
        let store = store(2 * DEFAULT_L1_ENTRY_LIMIT, 1);
        assert!(store.publish(7, b"key", b"old", 1));
        let oversized = vec![0xa5; DEFAULT_L1_ENTRY_LIMIT - MEMORY_ENTRY_OVERHEAD_BYTES - 3 + 1];

        assert!(!store.publish(7, b"key", &oversized, 2));
        assert_miss(&store, 7, b"key");
        assert_eq!(store.detailed_snapshot().unwrap().resident_entries, 0);
        assert_eq!(store.metrics_snapshot().bypasses, 1);

        let boundary = vec![0xa5; DEFAULT_L1_ENTRY_LIMIT - MEMORY_ENTRY_OVERHEAD_BYTES - 4];
        assert!(store.publish(8, b"edge", &boundary, 3));
        assert!(matches!(
            store.lookup(8, b"edge"),
            MemoryLookup::Hit(value) if value.len() == boundary.len()
        ));
    }

    #[test]
    fn l2_promotion_bypasses_above_the_l1_entry_limit() {
        let store = store(2 * DEFAULT_L1_ENTRY_LIMIT, 1);
        let MemoryLookup::Miss(token) = store.lookup(9, b"key") else {
            panic!("empty memory tier must miss");
        };
        let oversized = vec![0xa5; DEFAULT_L1_ENTRY_LIMIT - MEMORY_ENTRY_OVERHEAD_BYTES - 3 + 1];

        assert!(store.promote(token, 9, b"key", &oversized, 1).is_none());
        assert_miss(&store, 9, b"key");
        assert_eq!(store.detailed_snapshot().unwrap().resident_entries, 0);
        assert_eq!(store.metrics_snapshot().bypasses, 1);
    }

    #[test]
    fn delete_is_exact_and_does_not_remove_a_newer_value() {
        let store = store(4096, 1);
        assert!(store.publish(7, b"a", b"value-a", 10));
        assert!(store.publish(7, b"b", b"value-b", 11));

        assert!(store.delete(7, b"a", 12));
        assert!(matches!(store.lookup(7, b"a"), MemoryLookup::Miss(_)));
        assert!(matches!(
            store.lookup(7, b"b"),
            MemoryLookup::Hit(value) if value.as_ref() == b"value-b"
        ));

        assert!(store.publish(7, b"a", b"newer", 20));
        assert!(store.delete(7, b"a", 19));
        assert!(matches!(
            store.lookup(7, b"a"),
            MemoryLookup::Hit(value) if value.as_ref() == b"newer"
        ));
    }

    #[test]
    fn delete_bypasses_a_contended_l1_shard() {
        let store = store(4096, 1);
        assert!(store.publish(7, b"a", b"value", 10));
        let shard = store.shards[0].lock().unwrap();
        assert!(!store.delete(7, b"a", 11));
        drop(shard);

        assert_hit(&store, 7, b"a");
        assert_eq!(store.metrics_snapshot().bypasses, 1);
    }

    #[test]
    fn resident_reuses_an_unlinked_slot() {
        let store = MemoryStore::new(4096, 2, 1, L1EvictionPolicy::Clock, true).unwrap();
        {
            let shard = store.shards[0].lock().unwrap();
            assert_eq!(shard.free_head, 0);
            assert_eq!(shard.free_count, 2);
            assert_eq!(shard.policy_slots[0].free_next(), 1);
        }

        assert!(store.publish(1, b"a", b"value-a", 1));
        assert!(store.delete(1, b"a", 2));
        assert!(store.publish(2, b"b", b"value-b", 3));

        let shard = store.shards[0].lock().unwrap();
        assert_eq!(shard.free_head, 1);
        assert_eq!(shard.free_count, 1);
        assert_eq!(
            shard.slots[0]
                .as_ref()
                .expect("released slot must be reused")
                .value
                .key(),
            b"b"
        );
    }

    #[test]
    fn fixed_entry_capacity_replaces_without_growing_metadata() {
        let store = MemoryStore::new(4096, 1, 1, L1EvictionPolicy::Clock, true).unwrap();
        let metadata_bytes = store.metadata_bytes;
        let slot_len = store.shards[0].lock().unwrap().slots.len();

        assert!(store.publish(1, b"a", b"a", 1));
        assert!(store.publish(2, b"b", &[2; 1024], 2));

        assert_miss(&store, 1, b"a");
        assert_hit(&store, 2, b"b");
        let snapshot = store.detailed_snapshot().unwrap();
        assert_eq!(snapshot.entry_capacity, 1);
        assert_eq!(snapshot.resident_entries, 1);
        assert_eq!(snapshot.metadata_bytes, metadata_bytes);
        assert_eq!(store.shards[0].lock().unwrap().slots.len(), slot_len);
        assert_eq!(store.metrics_snapshot().evictions, 1);
    }

    #[test]
    fn retained_eviction_is_visible_in_detailed_memory_accounting() {
        let store = MemoryStore::new(4096, 1, 1, L1EvictionPolicy::Clock, true).unwrap();
        assert!(store.publish(1, b"a", &[1; 128], 1));
        let MemoryLookup::Hit(retained) = store.lookup(1, b"a") else {
            panic!("published value must be visible");
        };
        assert!(store.publish(2, b"b", &[2; 128], 2));

        let snapshot = store.detailed_snapshot().unwrap();
        assert_eq!(snapshot.resident_entries, 1);
        assert_eq!(
            snapshot.retained_bytes,
            MEMORY_ENTRY_OVERHEAD_BYTES + 1 + 128
        );
        drop(retained);
        assert_eq!(store.detailed_snapshot().unwrap().retained_bytes, 0);
    }

    #[test]
    fn l1_contention_bypasses_and_allows_l2_fallback() {
        let store = store(1024, 1);
        assert!(store.publish(7, b"key", b"old", 1));

        let shard = store.shards[0].lock().unwrap();
        assert!(matches!(store.lookup(7, b"key"), MemoryLookup::Miss(_)));
        assert!(!store.publish(7, b"key", b"new", 2));
        drop(shard);

        assert!(matches!(
            store.lookup(7, b"key"),
            MemoryLookup::Hit(value) if value.as_ref() == b"old"
        ));
    }

    #[test]
    fn same_hash_chain_disambiguate_full_key() {
        let store = store(2048, 1);
        let collision_hash = 42;
        assert!(store.publish(collision_hash, b"alpha", b"value-alpha", 1));
        assert!(store.publish(collision_hash, b"beta", b"value-beta", 2));
        assert!(store.publish(collision_hash, b"beta", b"replacement-beta", 3));

        for (key, expected) in [
            (b"alpha".as_slice(), b"value-alpha".as_slice()),
            (b"beta".as_slice(), b"replacement-beta".as_slice()),
        ] {
            assert!(matches!(
                store.lookup(collision_hash, key),
                MemoryLookup::Hit(value) if value.as_ref() == expected
            ));
        }
        assert!(matches!(
            store.lookup(collision_hash, b"foreign"),
            MemoryLookup::Miss(_)
        ));
    }

    #[test]
    fn fingerprint_chain_disambiguate_full_hash_before_key() {
        let store = store(2048, 1);
        let first = 1_u64;
        let colliding = 1_u64 << 45;
        assert!(store.publish(first, b"key", b"first", 1));
        assert!(store.publish(colliding, b"key", b"second", 2));

        assert!(matches!(
            store.lookup(first, b"key"),
            MemoryLookup::Hit(value) if value.as_ref() == b"first"
        ));
        assert!(matches!(
            store.lookup(colliding, b"key"),
            MemoryLookup::Hit(value) if value.as_ref() == b"second"
        ));

        assert!(store.delete(first, b"key", 3));
        assert_miss(&store, first, b"key");
        assert_hit(&store, colliding, b"key");
    }

    #[test]
    fn same_hash_chain_has_a_fixed_admission_limit() {
        let store = store(16 * 1024, 1);
        let collision_hash = 42;
        let keys = (0..=MAX_SAME_HASH_ENTRIES)
            .map(|ordinal| format!("collision-{ordinal}"))
            .collect::<Vec<_>>();

        for (ordinal, key) in keys.iter().take(MAX_SAME_HASH_ENTRIES).enumerate() {
            assert!(store.publish(
                collision_hash,
                key.as_bytes(),
                &[ordinal as u8],
                ordinal as u64 + 1,
            ));
        }
        assert!(!store.publish(
            collision_hash,
            keys[MAX_SAME_HASH_ENTRIES].as_bytes(),
            b"overflow",
            MAX_SAME_HASH_ENTRIES as u64 + 1,
        ));

        for (ordinal, key) in keys.iter().take(MAX_SAME_HASH_ENTRIES).enumerate() {
            assert!(matches!(
                store.lookup(collision_hash, key.as_bytes()),
                MemoryLookup::Hit(value) if value.as_ref() == [ordinal as u8]
            ));
        }
        assert_eq!(store.metrics_snapshot().bypasses, 1);
    }

    #[test]
    fn newer_exact_key_is_reused_for_a_delayed_older_promotion() {
        let store = store(1024, 1);
        let MemoryLookup::Miss(token) = store.lookup(9, b"key") else {
            panic!("empty memory tier must miss");
        };
        assert!(store.publish(9, b"key", b"new", 2));
        assert!(matches!(
            store.promote(token, 9, b"key", b"old", 1),
            Some(value) if value.as_ref() == b"new"
        ));
        assert!(matches!(
            store.lookup(9, b"key"),
            MemoryLookup::Hit(value) if value.as_ref() == b"new"
        ));
    }

    #[test]
    fn newer_l2_promotion_replaces_an_older_concurrent_l1_value() {
        let store = store(1024, 1);
        let MemoryLookup::Miss(token) = store.lookup(9, b"key") else {
            panic!("empty memory tier must miss");
        };
        assert!(store.publish(9, b"key", b"old", 1));

        assert!(matches!(
            store.promote(token, 9, b"key", b"new", 2),
            Some(value) if value.as_ref() == b"new"
        ));
        assert!(matches!(
            store.lookup(9, b"key"),
            MemoryLookup::Hit(value) if value.as_ref() == b"new"
        ));
    }

    #[test]
    fn newer_exact_key_publication_suppresses_a_delayed_older_put() {
        let store = store(1024, 1);
        assert!(store.publish(11, b"key", b"new", 2));
        assert!(store.publish(11, b"key", b"old", 1));
        assert!(matches!(
            store.lookup(11, b"key"),
            MemoryLookup::Hit(value) if value.as_ref() == b"new"
        ));
    }

    #[test]
    fn newer_unrelated_publication_does_not_suppress_an_older_key() {
        let store = store(1024, 1);
        assert!(store.publish(12, b"newer", b"newer", 2));
        assert!(store.publish(11, b"older", b"older", 1));
        assert_hit(&store, 12, b"newer");
        assert_hit(&store, 11, b"older");
    }

    #[test]
    fn failed_admission_preserves_a_retained_value_and_its_charge() {
        let store = store(512, 1);
        assert!(store.publish(21, b"a", &[1; 300], 1));
        let MemoryLookup::Hit(retained) = store.lookup(21, b"a") else {
            panic!("published value must be visible");
        };

        assert!(!store.publish(22, b"b", &[2; 300], 2));
        assert_hit(&store, 21, b"a");
        assert_eq!(
            store.shards[0].lock().unwrap().budget.used_bytes(),
            MEMORY_ENTRY_OVERHEAD_BYTES + 301
        );

        drop(retained);
        assert_eq!(
            store.shards[0].lock().unwrap().budget.used_bytes(),
            MEMORY_ENTRY_OVERHEAD_BYTES + 301
        );
        assert!(store.publish(22, b"b", &[2; 300], 3));
    }

    #[test]
    fn concurrent_retained_value_drops_leave_the_resident_charge_intact() {
        let store = store(512, 1);
        assert!(store.publish(21, b"a", &[1; 300], 1));
        let MemoryLookup::Hit(retained) = store.lookup(21, b"a") else {
            panic!("published value must be visible");
        };
        let clones = (0..8).map(|_| retained.clone()).collect::<Vec<_>>();

        assert!(!store.publish(22, b"b", &[2; 300], 2));
        let barrier = Arc::new(Barrier::new(clones.len() + 1));
        thread::scope(|scope| {
            for value in clones {
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    drop(value);
                });
            }
            drop(retained);
            barrier.wait();
        });

        assert_hit(&store, 21, b"a");
        assert_eq!(
            store.shards[0].lock().unwrap().budget.used_bytes(),
            MEMORY_ENTRY_OVERHEAD_BYTES + 301
        );
        assert!(store.publish(22, b"b", &[2; 300], 3));
    }

    #[test]
    fn multi_victim_admission_honors_the_fixed_eviction_budget() {
        const VICTIM_VALUE_BYTES: usize = 32;
        const VICTIM_BYTES: usize = MEMORY_ENTRY_OVERHEAD_BYTES + 1 + VICTIM_VALUE_BYTES;

        for victim_count in [MAX_EVICTIONS_PER_INSERT, MAX_EVICTIONS_PER_INSERT + 1] {
            let capacity = victim_count * VICTIM_BYTES;
            let store = store(capacity, 1);
            for hash in 1..=victim_count as u64 {
                assert!(store.publish(hash, b"k", &[hash as u8; VICTIM_VALUE_BYTES], hash));
            }
            let candidate = vec![0xa5; capacity - MEMORY_ENTRY_OVERHEAD_BYTES - 1];
            let within_budget = victim_count == MAX_EVICTIONS_PER_INSERT;

            assert_eq!(store.publish(100, b"c", &candidate, 100), within_budget);
            assert_eq!(
                store.shards[0].lock().unwrap().budget.used_bytes(),
                capacity
            );
            let metrics = store.metrics_snapshot();
            if within_budget {
                assert_hit(&store, 100, b"c");
                for hash in 1..=victim_count as u64 {
                    assert_miss(&store, hash, b"k");
                }
                assert_eq!(metrics.evictions, victim_count as u64);
                assert_eq!(metrics.bypasses, 0);
            } else {
                assert_miss(&store, 100, b"c");
                for hash in 1..=victim_count as u64 {
                    assert_hit(&store, hash, b"k");
                }
                assert_eq!(metrics.evictions, 0);
                assert_eq!(metrics.bypasses, 1);
            }
        }
    }

    #[test]
    fn failed_exact_key_expansion_preserves_the_old_value() {
        const ENTRY_COUNT: usize = MAX_EVICTIONS_PER_INSERT + 2;
        const VALUE_BYTES: usize = 32;
        const ENTRY_BYTES: usize = MEMORY_ENTRY_OVERHEAD_BYTES + 1 + VALUE_BYTES;
        const CAPACITY: usize = ENTRY_COUNT * ENTRY_BYTES;

        let store = store(CAPACITY, 1);
        for hash in 1..=ENTRY_COUNT as u64 {
            assert!(store.publish(hash, b"k", &[hash as u8; VALUE_BYTES], hash));
        }
        let replacement = vec![0xa5; CAPACITY - MEMORY_ENTRY_OVERHEAD_BYTES - 1];

        assert!(!store.publish(1, b"k", &replacement, 100));
        assert!(matches!(
            store.lookup(1, b"k"),
            MemoryLookup::Hit(value) if value.as_ref() == [1; VALUE_BYTES]
        ));
        assert_eq!(
            store.shards[0].lock().unwrap().budget.used_bytes(),
            CAPACITY
        );
        assert_eq!(store.metrics_snapshot().evictions, 0);
    }

    #[test]
    fn retained_exact_key_replacement_keeps_the_old_value_until_reclaimable() {
        let store = store(512, 1);
        assert!(store.publish(21, b"a", &[1; 300], 1));
        let MemoryLookup::Hit(retained) = store.lookup(21, b"a") else {
            panic!("expected retained value");
        };

        assert!(!store.publish(21, b"a", &[2; 300], 2));
        assert!(matches!(
            store.lookup(21, b"a"),
            MemoryLookup::Hit(value) if value.as_ref() == [1; 300]
        ));

        drop(retained);
        assert!(store.publish(21, b"a", &[2; 300], 3));
        assert!(matches!(
            store.lookup(21, b"a"),
            MemoryLookup::Hit(value) if value.as_ref() == [2; 300]
        ));
    }

    #[test]
    fn skewed_shard_admission_cannot_consume_another_shards_budget() {
        let store = store(1024, 2);
        assert!(store.publish(2, b"even-a", &[1; 300], 1));
        assert!(store.publish(4, b"even-b", &[2; 300], 2));
        assert!(store.publish(3, b"odd", &[3; 300], 3));
        assert_miss(&store, 2, b"even-a");
        assert_hit(&store, 4, b"even-b");

        assert!(
            store
                .shards
                .iter()
                .all(|shard| { shard.lock().unwrap().budget.used_bytes() <= 512 })
        );
    }

    #[test]
    fn s3fifo_retains_a_reused_hot_set_across_a_one_shot_scan() {
        const ENTRY_BYTES: usize = MEMORY_ENTRY_OVERHEAD_BYTES + 8 + 32;
        const ENTRY_CAPACITY: usize = 100;
        const HOT_ENTRIES: u64 = 60;
        let capacity = ENTRY_BYTES * ENTRY_CAPACITY;
        let clock =
            MemoryStore::new(capacity, ENTRY_CAPACITY, 1, L1EvictionPolicy::Clock, true).unwrap();
        let s3fifo =
            MemoryStore::new(capacity, ENTRY_CAPACITY, 1, L1EvictionPolicy::S3Fifo, true).unwrap();

        for ordinal in 0_u64..ENTRY_CAPACITY as u64 {
            let key = ordinal.to_le_bytes();
            let hash = (ordinal << 32) | ordinal;
            assert!(clock.publish(hash, &key, &[ordinal as u8; 32], ordinal));
            assert!(s3fifo.publish(hash, &key, &[ordinal as u8; 32], ordinal));
        }
        for _ in 0..2 {
            for ordinal in 0_u64..HOT_ENTRIES {
                let key = ordinal.to_le_bytes();
                let hash = (ordinal << 32) | ordinal;
                assert_hit(&clock, hash, &key);
                assert_hit(&s3fifo, hash, &key);
            }
        }
        for ordinal in ENTRY_CAPACITY as u64..1100 {
            let key = ordinal.to_le_bytes();
            let hash = (ordinal << 32) | ordinal;
            assert!(clock.publish(hash, &key, &[ordinal as u8; 32], ordinal));
            assert!(s3fifo.publish(hash, &key, &[ordinal as u8; 32], ordinal));
        }

        let clock_hits = (0_u64..HOT_ENTRIES)
            .filter(|ordinal| {
                matches!(
                    clock.lookup((*ordinal << 32) | *ordinal, &ordinal.to_le_bytes()),
                    MemoryLookup::Hit(_)
                )
            })
            .count();
        let s3fifo_hits = (0_u64..HOT_ENTRIES)
            .filter(|ordinal| {
                matches!(
                    s3fifo.lookup((*ordinal << 32) | *ordinal, &ordinal.to_le_bytes()),
                    MemoryLookup::Hit(_)
                )
            })
            .count();

        assert_eq!(clock_hits, 0);
        assert_eq!(s3fifo_hits, HOT_ENTRIES as usize);
        assert!(
            s3fifo.metadata_bytes > clock.metadata_bytes,
            "S3-FIFO ghost and queue metadata must be included in the memory plan"
        );
    }

    #[test]
    fn stale_promote_and_publish_cannot_resurrect_after_delete_or_oversized_bypass() {
        let store = store(2 * DEFAULT_L1_ENTRY_LIMIT, 1);
        let hash = 0x1234_5678_9abc_def0;
        let key = b"race-key";

        // Case 1: L1 miss captures token before delete(11); delayed L2 promote(10) must be
        // rejected.
        let MemoryLookup::Miss(stale_token) = store.lookup(hash, key) else {
            panic!("empty L1 must miss");
        };
        assert!(store.delete(hash, key, 11));
        assert!(
            store
                .promote(stale_token, hash, key, b"old-10", 10)
                .is_none(),
            "stale L2 promote after delete must not resurrect deleted key into L1"
        );
        assert_miss(&store, hash, key);

        // Case 2: Epoch check still rejects stale token even after > 64 unrelated deletes wrap the
        // ring.
        let MemoryLookup::Miss(epoch_token) = store.lookup(hash, key) else {
            panic!("deleted key must miss");
        };
        assert!(store.delete(hash, key, 20));
        for other in 1_u64..=80 {
            assert!(store.delete(hash.wrapping_add(other), b"other", 20 + other));
        }
        assert!(
            store
                .promote(epoch_token, hash, key, b"old-19", 19)
                .is_none(),
            "invalidation_epoch must still block stale promote after ring wrap"
        );
        assert_miss(&store, hash, key);

        // Case 3: Preempted put(10) arriving at publish after delete(110) must not resurrect into
        // L1.
        assert!(store.delete(hash, key, 110));
        assert!(
            !store.publish(hash, key, b"preempted-109", 109),
            "preempted publish older than recent delete must be rejected"
        );
        assert_miss(&store, hash, key);

        // Newer publish(111) still succeeds.
        assert!(store.publish(hash, key, b"fresh-111", 111));
        assert!(matches!(
            store.lookup(hash, key),
            MemoryLookup::Hit(value) if value.as_ref() == b"fresh-111"
        ));

        // Case 4: Oversized publish(120) evicts resident entry and invalidates older
        // promotes/publishes.
        let oversized =
            vec![0xab; DEFAULT_L1_ENTRY_LIMIT - MEMORY_ENTRY_OVERHEAD_BYTES - key.len() + 1];
        assert!(!store.publish(hash, key, &oversized, 120));
        assert_miss(&store, hash, key);
        assert!(
            !store.publish(hash, key, b"old-119", 119),
            "publish older than oversized L1 bypass must be rejected"
        );
        assert_miss(&store, hash, key);

        // Case 5: Normal capacity eviction records a per-hash seqno floor so an
        // in-flight promote or preempted publish cannot resurrect a superseded value,
        // while a fresh get of the evicted seqno can still re-promote.
        let one_slot = MemoryStore::new(
            MEMORY_ENTRY_OVERHEAD_BYTES + key.len() + 6,
            1,
            1,
            L1EvictionPolicy::Clock,
            true,
        )
        .unwrap();
        let MemoryLookup::Miss(pre_evict_token) = one_slot.lookup(hash, key) else {
            panic!("empty one-slot L1 must miss");
        };
        assert!(one_slot.publish(hash, key, b"new-20", 20));
        assert!(one_slot.publish(hash.wrapping_add(1), b"other-k!", b"val-21", 21));
        assert!(
            one_slot
                .promote(pre_evict_token, hash, key, b"old-10", 10)
                .is_none(),
            "stale promote older than evicted seqno must be rejected"
        );
        assert!(
            !one_slot.publish(hash, key, b"old-10", 10),
            "preempted publish older than evicted seqno must be rejected"
        );
        let MemoryLookup::Miss(fresh_token) = one_slot.lookup(hash, key) else {
            panic!("evicted key must miss before re-promotion");
        };
        assert!(
            one_slot
                .promote(fresh_token, hash, key, b"new-20", 20)
                .is_some(),
            "fresh get of the evicted seqno must still be allowed to promote"
        );

        // Case 6: Ring wrap (> 64 evictions) still blocks a pre-eviction promote
        // while allowing a fresh lookup of a cold L2 key (`seqno = 5`) to promote.
        let one_slot_wrap = MemoryStore::new(
            MEMORY_ENTRY_OVERHEAD_BYTES + key.len() + 6,
            1,
            1,
            L1EvictionPolicy::Clock,
            true,
        )
        .unwrap();
        let MemoryLookup::Miss(old_wrap_token) = one_slot_wrap.lookup(hash, key) else {
            panic!("empty L1 must miss");
        };
        assert!(one_slot_wrap.publish(hash, key, b"new-20", 20));
        for i in 1_u64..=70 {
            assert!(one_slot_wrap.publish(hash.wrapping_add(i), b"other-k!", b"val-xx", 20 + i));
        }
        assert!(
            one_slot_wrap
                .promote(old_wrap_token, hash, key, b"old-10", 10)
                .is_none(),
            "stale promote must remain blocked even after > 64 evictions wrap the ring"
        );
        // Fresh lookup of an older live cold key (`seqno = 5`) still promotes cleanly.
        let cold_hash = hash.wrapping_add(999);
        let MemoryLookup::Miss(cold_token) = one_slot_wrap.lookup(cold_hash, b"cold-key") else {
            panic!("cold key must miss");
        };
        assert!(
            one_slot_wrap
                .promote(cold_token, cold_hash, b"cold-key", b"cold-5", 5)
                .is_some(),
            "fresh get of an old live L2 key must still promote after prior evictions"
        );

        // Case 7: Preempted publish arriving after delete + > 64 evictions/deletes
        // wrap the ring is still blocked by `evicted_invalidation_floor`.
        assert!(one_slot_wrap.delete(hash, key, 100));
        for i in 1_u64..=70 {
            assert!(one_slot_wrap.publish(hash.wrapping_add(i), b"other-k!", b"val-xx", 100 + i));
        }
        assert!(
            !one_slot_wrap.publish(hash, key, b"old-99", 99),
            "preempted publish older than overwritten ring tombstone must be rejected"
        );
        assert_miss(&one_slot_wrap, hash, key);
        assert!(
            one_slot_wrap.publish(hash, key, b"new-2k", 200),
            "fresh monotonic publish above floor must still succeed"
        );

        // Case 8: A put that reserved `seqno = 100` before 65 unrelated deletes
        // raised `evicted_invalidation_floor` to 102 must still record its
        // invalidation on `publish` so a concurrent L2 read of `seqno = 50`
        // (with a post-delete token) cannot resurrect into L1.
        let store_p1 = store_with_policy(4096, 1, L1EvictionPolicy::default());
        for i in 1_u64..=65 {
            assert!(store_p1.delete(hash.wrapping_add(i), b"other", 100 + i));
        }
        let MemoryLookup::Miss(post_delete_token) = store_p1.lookup(hash, key) else {
            panic!("key absent from L1 must miss");
        };
        assert!(!store_p1.publish(hash, key, b"new100", 100));
        assert_eq!(store_p1.metrics_snapshot().bypasses, 1);
        assert!(
            store_p1
                .promote(post_delete_token, hash, key, b"old-50", 50)
                .is_none(),
            "stale L2 promote must be blocked after publish rejected by evicted_invalidation_floor"
        );
        assert_miss(&store_p1, hash, key);
        // Fresh lookup of `seqno = 100` after the bypassed publish can still promote.
        let MemoryLookup::Miss(fresh_after_p1) = store_p1.lookup(hash, key) else {
            panic!("bypassed key must still miss L1");
        };
        assert!(
            store_p1
                .promote(fresh_after_p1, hash, key, b"new100", 100)
                .is_some(),
            "fresh get of seqno 100 must still be allowed to promote into L1"
        );
    }

    #[test]
    fn randomized_memory_store_never_resurrects_deleted_or_stale_values_across_ring_wraps() {
        const KEY_COUNT: usize = 12;
        const STEPS: usize = 1500;

        fn next_u64(state: &mut u64) -> u64 {
            let mut x = *state;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            *state = x;
            x
        }

        for (policy_idx, policy) in L1_EVICTION_POLICIES.into_iter().enumerate() {
            // Test both a tiny 2-slot shard (constant eviction churn) and a
            // roomy KEY_COUNT-slot shard (residents survive across 64-slot
            // invalidation-ring wraps).
            for slot_count in [2_usize, KEY_COUNT] {
                let entry_bytes = MEMORY_ENTRY_OVERHEAD_BYTES + 8 + 8;
                let store = MemoryStore::new(entry_bytes * slot_count, slot_count, 1, policy, true)
                    .unwrap();
                let mut l2_latest: [Option<u64>; KEY_COUNT] = [None; KEY_COUNT];
                let mut min_valid_seqno: [u64; KEY_COUNT] = [0; KEY_COUNT];
                let mut delayed_promotes: Vec<(MemoryReadToken, usize, u64)> = Vec::new();
                let mut preempted_publishes: Vec<(usize, u64)> = Vec::new();
                let mut reserved_unencoded: Vec<(usize, u64)> = Vec::new();
                let mut next_seqno = 1_u64;
                let mut rng = 0x5eed_cafe_u64
                    ^ (policy_idx as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    ^ (slot_count as u64).wrapping_mul(0xbf58_476d_1ce4_e5b9);

                let check_all_residents = |store: &MemoryStore,
                                           min_valid: &[u64; KEY_COUNT],
                                           step: usize| {
                    for (check_k, &floor) in min_valid.iter().enumerate() {
                        let ckey = (check_k as u64).to_le_bytes();
                        let chash = ((check_k as u64 + 1) << 32) | (check_k as u64 + 1);
                        if let MemoryLookup::Hit(hit) = store.lookup(chash, &ckey) {
                            assert!(
                                hit.seqno() >= floor,
                                "policy={policy:?} step={step} key={check_k}: L1 resident {} fell below monotonic floor {floor}",
                                hit.seqno()
                            );
                        }
                    }
                };

                for step in 0..STEPS {
                    let k = (next_u64(&mut rng) as usize) % KEY_COUNT;
                    let key = (k as u64).to_le_bytes();
                    let hash = ((k as u64 + 1) << 32) | (k as u64 + 1);
                    let op = next_u64(&mut rng) % 100;

                    match op {
                        // Fresh put: immediate publish, preempted publish after L2
                        // encode, or preempted between `reserve_append` and
                        // `encode_reserved` (so concurrent reads can still see
                        // the older L2 value after intervening ring wraps).
                        0..=29 => {
                            let seq = next_seqno;
                            next_seqno += 1;
                            let mode = next_u64(&mut rng) % 4;
                            if mode == 0 {
                                reserved_unencoded.push((k, seq));
                            } else {
                                l2_latest[k] = Some(seq);
                                if mode == 1 {
                                    preempted_publishes.push((k, seq));
                                } else {
                                    let val = seq.to_le_bytes();
                                    let _ = store.publish(hash, &key, &val, seq);
                                    min_valid_seqno[k] = min_valid_seqno[k].max(seq);
                                }
                            }
                        }
                        // Fresh put_l2 (invalidate strictly older L1 entries).
                        30..=44 => {
                            let seq = next_seqno;
                            next_seqno += 1;
                            l2_latest[k] = Some(seq);
                            assert!(store.invalidate_older(hash, &key, seq));
                            min_valid_seqno[k] = min_valid_seqno[k].max(seq);
                        }
                        // Fresh delete.
                        45..=64 => {
                            let seq = next_seqno;
                            next_seqno += 1;
                            l2_latest[k] = None;
                            assert!(store.delete(hash, &key, seq));
                            min_valid_seqno[k] = min_valid_seqno[k].max(seq + 1);
                        }
                        // Lookup (and enqueue delayed L2 promote on miss of a live key).
                        65..=79 => match store.lookup(hash, &key) {
                            MemoryLookup::Hit(hit) => {
                                assert!(
                                    hit.seqno() >= min_valid_seqno[k],
                                    "policy={policy:?} step={step}: lookup returned stale/deleted value {} < {}",
                                    hit.seqno(),
                                    min_valid_seqno[k]
                                );
                            }
                            MemoryLookup::Miss(token) => {
                                if let Some(live_seq) = l2_latest[k] {
                                    delayed_promotes.push((token, k, live_seq));
                                }
                            }
                        },
                        // Drain one delayed L2 promote.
                        80..=89 => {
                            if !delayed_promotes.is_empty() {
                                let idx = (next_u64(&mut rng) as usize) % delayed_promotes.len();
                                let (token, pk, read_seq) = delayed_promotes.swap_remove(idx);
                                let pkey = (pk as u64).to_le_bytes();
                                let phash = ((pk as u64 + 1) << 32) | (pk as u64 + 1);
                                let val = read_seq.to_le_bytes();
                                let _ = store.promote(token, phash, &pkey, &val, read_seq);
                            }
                        }
                        // Drain one preempted publish or finish one reserved-unencoded put.
                        _ => {
                            if !reserved_unencoded.is_empty()
                                && next_u64(&mut rng).is_multiple_of(2)
                            {
                                let idx = (next_u64(&mut rng) as usize) % reserved_unencoded.len();
                                let (pk, staged_seq) = reserved_unencoded.swap_remove(idx);
                                let pkey = (pk as u64).to_le_bytes();
                                let phash = ((pk as u64 + 1) << 32) | (pk as u64 + 1);
                                if l2_latest[pk].is_none_or(|cur| staged_seq > cur) {
                                    l2_latest[pk] = Some(staged_seq);
                                }
                                let val = staged_seq.to_le_bytes();
                                let _ = store.publish(phash, &pkey, &val, staged_seq);
                                min_valid_seqno[pk] = min_valid_seqno[pk].max(staged_seq);
                            } else if !preempted_publishes.is_empty() {
                                let idx = (next_u64(&mut rng) as usize) % preempted_publishes.len();
                                let (pk, staged_seq) = preempted_publishes.swap_remove(idx);
                                let pkey = (pk as u64).to_le_bytes();
                                let phash = ((pk as u64 + 1) << 32) | (pk as u64 + 1);
                                let val = staged_seq.to_le_bytes();
                                let _ = store.publish(phash, &pkey, &val, staged_seq);
                                min_valid_seqno[pk] = min_valid_seqno[pk].max(staged_seq);
                            }
                        }
                    }

                    check_all_residents(&store, &min_valid_seqno, step);
                }

                // Drain every remaining reserved put, preempted publish, and delayed promote.
                for (pk, staged_seq) in reserved_unencoded {
                    let pkey = (pk as u64).to_le_bytes();
                    let phash = ((pk as u64 + 1) << 32) | (pk as u64 + 1);
                    if l2_latest[pk].is_none_or(|cur| staged_seq > cur) {
                        l2_latest[pk] = Some(staged_seq);
                    }
                    let val = staged_seq.to_le_bytes();
                    let _ = store.publish(phash, &pkey, &val, staged_seq);
                    min_valid_seqno[pk] = min_valid_seqno[pk].max(staged_seq);
                    check_all_residents(&store, &min_valid_seqno, STEPS);
                }
                for (pk, staged_seq) in preempted_publishes {
                    let pkey = (pk as u64).to_le_bytes();
                    let phash = ((pk as u64 + 1) << 32) | (pk as u64 + 1);
                    let val = staged_seq.to_le_bytes();
                    let _ = store.publish(phash, &pkey, &val, staged_seq);
                    min_valid_seqno[pk] = min_valid_seqno[pk].max(staged_seq);
                    check_all_residents(&store, &min_valid_seqno, STEPS);
                }
                for (token, pk, read_seq) in delayed_promotes {
                    let pkey = (pk as u64).to_le_bytes();
                    let phash = ((pk as u64 + 1) << 32) | (pk as u64 + 1);
                    let val = read_seq.to_le_bytes();
                    let _ = store.promote(token, phash, &pkey, &val, read_seq);
                    check_all_residents(&store, &min_valid_seqno, STEPS + 1);
                }
                for (check_k, expected_seq) in l2_latest.iter().enumerate() {
                    let ckey = (check_k as u64).to_le_bytes();
                    let chash = ((check_k as u64 + 1) << 32) | (check_k as u64 + 1);
                    if let MemoryLookup::Hit(hit) = store.lookup(chash, &ckey) {
                        assert_eq!(
                            *expected_seq,
                            Some(hit.seqno()),
                            "policy={policy:?} slots={slot_count} final key={check_k}: resident {} != {:?}",
                            hit.seqno(),
                            expected_seq
                        );
                    }
                }
            }
        }
    }
}
