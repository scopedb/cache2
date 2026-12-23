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

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Barrier;
use std::thread;
use std::time::Duration;

use super::*;
use crate::fixtures::L1_EVICTION_POLICIES;
use crate::simulation::Seed;
use crate::simulation::Simulation;
use crate::simulation::for_each_seed;

const MIXED_OPERATIONS: u64 = 4_000;
const CONCURRENT_OPERATIONS: usize = 12_000;
const CONCURRENT_WORKERS: usize = 8;
const KEY_COUNT: usize = 64;
const VALUE_LENGTHS: [usize; 11] = [0, 1, 63, 64, 127, 128, 193, 257, 511, 1024, 2048];

#[derive(Clone)]
struct RetainedValueSnapshot {
    value: MemoryValue,
    key: Vec<u8>,
    bytes: Vec<u8>,
    seqno: u64,
}

impl RetainedValueSnapshot {
    fn new(value: MemoryValue) -> Self {
        Self {
            key: value.key().to_vec(),
            bytes: value.as_ref().to_vec(),
            seqno: value.seqno(),
            value,
        }
    }

    fn assert_unchanged(&self) {
        assert_eq!(self.value.key(), self.key);
        assert_eq!(self.value.as_ref(), self.bytes);
        assert_eq!(self.value.seqno(), self.seqno);
    }
}

fn key_and_hash(id: usize) -> (Vec<u8>, u64) {
    let key = format!("key:{id:02}{}", "x".repeat(id % 9)).into_bytes();
    // Deliberate full-hash collisions also exercise removal from hash chains.
    let hash = (id as u64 % 12).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (key, hash)
}

/// Compare charges with unique live allocations after all writers have stopped.
/// Clones shared by residents and callers must contribute only one charge.
fn assert_accounting(store: &MemoryStore, retained: &[RetainedValueSnapshot]) {
    let mut allocations = HashMap::new();
    let mut budgets = HashMap::new();
    let mut total_resident = 0;
    let mut total_entries = 0;
    let mut record = |value: &MemoryValue| {
        let inner = &value.0;
        assert_eq!(inner.charge.bytes, value.charged_bytes());
        let budget = inner
            .charge
            .budget
            .as_ref()
            .expect("live allocation must keep its charge armed");
        allocations.insert(
            Arc::as_ptr(inner),
            (Arc::as_ptr(budget), inner.charge.bytes),
        );
    };
    for shard in &store.shards {
        let shard = shard.lock().unwrap();
        let mut resident = 0;
        let mut entries = 0;
        for (index, entry) in shard.slots.iter().enumerate() {
            if let Some(entry) = entry {
                let hash = shard.policy_slots[index].hash();
                assert_eq!(shard.find(hash, entry.value.key()), Some(index));
                assert!(Arc::ptr_eq(
                    entry.value.0.charge.budget.as_ref().unwrap(),
                    &shard.budget,
                ));
                record(&entry.value);
                resident += entry.value.charged_bytes();
                entries += 1;
            }
        }
        assert_eq!(shard.resident_bytes, resident);
        assert_eq!(shard.free_count + entries, shard.slots.len());
        // A duplicate free slot would form a cycle. Bound traversal even
        // when a stale policy link points back into the free list.
        let mut free = shard.free_head;
        for _ in 0..shard.free_count {
            assert!(shard.slots[free as usize].is_none());
            free = shard.policy_slots[free as usize].free_next();
        }
        assert_eq!(free, NO_SLOT_INDEX);
        assert!(shard.budget.used_bytes() <= shard.budget.capacity_bytes);
        budgets.insert(Arc::as_ptr(&shard.budget), shard.budget.used_bytes());
        total_resident += resident;
        total_entries += entries;
    }
    for value in retained {
        value.assert_unchanged();
        record(&value.value);
    }
    let mut expected = HashMap::<_, usize>::new();
    for (budget, bytes) in allocations.values() {
        assert!(budgets.contains_key(budget));
        *expected.entry(*budget).or_default() += bytes;
    }
    for (budget, used) in budgets {
        assert_eq!(used, expected.get(&budget).copied().unwrap_or(0));
    }
    let snapshot = store.detailed_snapshot().unwrap();
    assert_eq!(snapshot.resident_entries, total_entries);
    assert_eq!(snapshot.resident_bytes, total_resident);
    assert_eq!(
        snapshot.retained_bytes + total_resident,
        expected.values().sum()
    );
}

fn budgets(store: &MemoryStore) -> Vec<Arc<MemoryBudget>> {
    store
        .shards
        .iter()
        .map(|shard| Arc::clone(&shard.lock().unwrap().budget))
        .collect()
}

#[test]
fn sieve_matches_an_ordered_list_under_slot_churn() {
    for_each_seed("sieve_churn", &[42], simulate_sieve_churn);
}

fn simulate_sieve_churn(root: Seed) {
    struct Resident {
        id: u64,
        seqno: u64,
        visited: bool,
    }

    // Model pending entries as a contiguous range in insertion order.
    #[derive(Default)]
    struct Pass {
        pending: Range<usize>,
        hit: bool,
        batches: usize,
    }

    impl Pass {
        fn remove(&mut self, index: usize, len: usize) {
            if index < self.pending.start {
                self.pending.start -= 1;
            }
            if index < self.pending.end {
                self.pending.end -= 1;
            }
            if self.pending.start == len {
                *self = Self::default();
            }
        }

        fn victim(&mut self, order: &mut [Resident]) -> Option<usize> {
            for _ in 0..MAX_POLICY_SCAN_STEPS {
                if self.pending.is_empty() {
                    if self.batches == 1 && self.hit {
                        self.pending = self.pending.end..order.len();
                        self.batches = 2;
                        self.hit = false;
                    } else {
                        self.pending = 0..order.len();
                        self.batches = 1;
                    }
                }
                let index = self.pending.next().unwrap();
                if self.pending.start == order.len() {
                    *self = Self::default();
                }
                if !order[index].visited {
                    return Some(index);
                }
                order[index].visited = false;
            }
            None
        }
    }

    // Keep a dense list in insertion order. Removing from the middle shifts
    // the suffix, independent of the store's intrusive links and slot reuse.
    let charge = memory_entry_bytes(&[0; 8], &[0; 8]).unwrap();
    for capacity in [
        1,
        2,
        3,
        MAX_POLICY_SCAN_STEPS - 1,
        MAX_POLICY_SCAN_STEPS + 1,
    ] {
        let store = MemoryStore::new(
            charge * capacity,
            capacity,
            1,
            L1EvictionPolicy::Sieve,
            true,
        )
        .unwrap();
        let mut order = Vec::<Resident>::new();
        let mut pass = Pass::default();
        let seed = root.child(capacity as u64);
        let keys = seed.fork("keys");
        let operations = seed.fork("operations");
        for seqno in 1..=20_000_u64 {
            let id = keys.child(seqno).index(capacity * 2 + 1) as u64;
            let key = id.to_le_bytes();
            // Multiple distinct keys share each hash.
            let hash = id / 4;
            let existing = order.iter().position(|entry| entry.id == id);
            let operation = operations.child(seqno).index(10);
            if operation < 4 {
                match (existing, store.lookup(hash, &key)) {
                    (Some(index), MemoryLookup::Hit(value)) => {
                        let entry = &mut order[index];
                        assert_eq!(value.as_ref(), entry.seqno.to_le_bytes());
                        entry.visited = true;
                        pass.hit = pass.batches != 0;
                    }
                    (None, MemoryLookup::Miss(_)) => {}
                    _ => panic!("SIEVE lookup diverged at capacity {capacity}, step {seqno}"),
                }
                continue;
            }

            let delete = operation == 4;
            let full = !delete && existing.is_none() && order.len() == capacity;
            let remove = if full {
                pass.victim(&mut order)
            } else {
                existing
            };
            if let Some(index) = remove {
                order.remove(index);
                pass.remove(index, order.len());
            }
            if delete {
                assert!(store.delete(hash, &key, seqno));
            } else {
                let admitted = !full || remove.is_some();
                assert_eq!(
                    store.publish(hash, &key, &seqno.to_le_bytes(), seqno),
                    admitted,
                    "SIEVE admission diverged at capacity {capacity}, step {seqno}"
                );
                if admitted {
                    order.push(Resident {
                        id,
                        seqno,
                        visited: false,
                    });
                }
            }

            if seqno % 97 == 0 {
                assert_accounting(&store, &[]);
                let shard = store.shards[0].lock().unwrap();
                assert_eq!(shard.resident_bytes, charge * order.len());
                for entry in &order {
                    let index = shard.find(entry.id / 4, &entry.id.to_le_bytes()).unwrap();
                    assert_eq!(
                        shard.slots[index].as_ref().unwrap().value.seqno(),
                        entry.seqno
                    );
                }
            }
        }
    }
}

#[test]
fn sieve_with_all_slots_visited_resumes_on_the_scan_boundary() {
    let charge = memory_entry_bytes(&[0; 8], &[]).unwrap();
    for count in [
        MAX_POLICY_SCAN_STEPS - 1,
        MAX_POLICY_SCAN_STEPS,
        MAX_POLICY_SCAN_STEPS + 1,
    ] {
        let store =
            MemoryStore::new(charge * count, count, 1, L1EvictionPolicy::Sieve, true).unwrap();
        for id in 0..count as u64 {
            assert!(store.publish(id, &id.to_le_bytes(), &[], 1));
            assert!(matches!(
                store.lookup(id, &id.to_le_bytes()),
                MemoryLookup::Hit(_)
            ));
        }
        let key = u64::MAX.to_le_bytes();
        if count >= MAX_POLICY_SCAN_STEPS {
            assert!(!store.publish(u64::MAX, &key, &[], 2));
            assert_eq!(store.metrics_snapshot().evictions, 0);
            assert_accounting(&store, &[]);
        }
        assert!(store.publish(u64::MAX, &key, &[], 3));
        assert_eq!(store.metrics_snapshot().evictions, 1);
        assert!(matches!(
            store.lookup(0, &0_u64.to_le_bytes()),
            MemoryLookup::Miss(_)
        ));
        assert_accounting(&store, &[]);
    }
}

#[test]
fn pinned_entry_forces_repeated_multi_victim_rollback_until_released() {
    let charge = memory_entry_bytes(&[0], &[0; 32]).unwrap();
    let capacity = charge * MAX_EVICTIONS_PER_INSERT;
    let large = vec![0xa5; capacity - memory_entry_bytes(b"x", &[]).unwrap()];
    for policy in L1_EVICTION_POLICIES {
        let store = MemoryStore::new(capacity, MAX_EVICTIONS_PER_INSERT, 1, policy, true).unwrap();
        for id in 0..MAX_EVICTIONS_PER_INSERT as u8 {
            assert!(store.publish(u64::from(id / 4), &[id], &[id; 32], 1));
        }
        let MemoryLookup::Hit(held) = store.lookup(0, &[1]) else {
            panic!("missing initial entry");
        };
        // Only one charge cannot transfer. Every other victim must
        // return to the policy, with no changes to its key or value.
        for seqno in 2..=256 {
            assert!(!store.publish(99, b"x", &large, seqno), "{policy:?}");
            assert_eq!(store.metrics_snapshot().evictions, 0);
            assert_accounting(&store, &[]);
        }
        for id in 0..MAX_EVICTIONS_PER_INSERT as u8 {
            assert!(matches!(
                store.lookup(u64::from(id / 4), &[id]),
                MemoryLookup::Hit(value) if value.as_ref() == [id; 32] && value.seqno() == 1
            ));
        }
        drop(held);
        assert!(store.publish(99, b"x", &large, 257), "{policy:?}");
        assert_eq!(
            store.metrics_snapshot().evictions,
            MAX_EVICTIONS_PER_INSERT as u64
        );
        assert!(matches!(store.lookup(99, b"x"), MemoryLookup::Hit(v) if v.as_ref() == large));
        assert_accounting(&store, &[]);
    }
}

#[derive(Clone, Copy, Debug)]
enum MemoryEvent {
    Publish,
    Lookup { promote: bool },
    Promote(MemoryReadToken),
    Delete,
    Clone,
    Release,
}

fn mixed_value(seed: Seed, seqno: u64) -> Vec<u8> {
    let len = VALUE_LENGTHS[seed.child(seqno).index(VALUE_LENGTHS.len())];
    vec![(seqno % 251) as u8; len]
}

fn simulate_memory(store: &MemoryStore, seed: Seed) -> bool {
    let keys = seed.fork("keys");
    let sizes = seed.fork("sizes");
    let operations = seed.fork("operations");
    let latency = seed.fork("latency");
    let contention = seed.fork("contention");
    let owners = seed.fork("owners");
    let mut retained = Vec::<RetainedValueSnapshot>::new();
    let mut saw_multi_victim = false;
    let mut sim = Simulation::new(2 * MIXED_OPERATIONS as usize);
    for seqno in 1..=MIXED_OPERATIONS {
        let event = match operations.child(seqno).index(10) {
            0..=4 => MemoryEvent::Publish,
            5 => MemoryEvent::Lookup { promote: true },
            6 => MemoryEvent::Delete,
            7 => MemoryEvent::Clone,
            8 => MemoryEvent::Release,
            _ => MemoryEvent::Lookup { promote: false },
        };
        sim.after(Duration::from_millis(seqno), (seqno, event));
    }
    sim.run(|clock, (seqno, event)| {
        let id = keys.child(seqno).index(KEY_COUNT);
        let (key, hash) = key_and_hash(id);
        let previous_evictions = store.metrics_snapshot().evictions;
        let busy =
            !matches!(event, MemoryEvent::Promote(_)) && contention.child(seqno).index(16) == 0;
        let guard = busy.then(|| store.shards[store.route(hash)].lock().unwrap());
        let result = match event {
            MemoryEvent::Publish => {
                let admitted = store.publish(hash, &key, &mixed_value(sizes, seqno), seqno);
                assert!(!busy || !admitted);
                None
            }
            MemoryEvent::Lookup { promote } => match store.lookup(hash, &key) {
                MemoryLookup::Hit(hit) => {
                    assert!(!busy);
                    Some(hit)
                }
                MemoryLookup::Miss(token) => {
                    if promote {
                        let delay = Duration::from_millis(latency.child(seqno).0 % 64);
                        clock.after(delay, (seqno, MemoryEvent::Promote(token)));
                    }
                    None
                }
            },
            MemoryEvent::Promote(token) => {
                // An intervening write can win while a disk read is pending.
                let current = {
                    let shard = store.shards[store.route(hash)].lock().unwrap();
                    shard
                        .find(hash, &key)
                        .map(|slot| shard.slots[slot].as_ref().unwrap().value.seqno())
                };
                let result = store.promote(token, hash, &key, &mixed_value(sizes, seqno), seqno);
                if current.is_some_and(|version| version > seqno) {
                    assert_eq!(result.as_ref().map(MemoryValue::seqno), current);
                }
                result
            }
            MemoryEvent::Delete => {
                assert_eq!(store.delete(hash, &key, seqno), !busy);
                None
            }
            MemoryEvent::Clone | MemoryEvent::Release => {
                if !retained.is_empty() {
                    let index = owners.child(seqno).index(retained.len());
                    if matches!(event, MemoryEvent::Clone) {
                        retained.push(retained[index].clone());
                    } else {
                        retained.swap_remove(index);
                    }
                }
                None
            }
        };
        drop(guard);
        if let Some(value) = result {
            assert_eq!(value.key(), key);
            assert_eq!(keys.child(value.seqno()).index(KEY_COUNT), id);
            assert_eq!(value.as_ref(), mixed_value(sizes, value.seqno()));
            retained.push(RetainedValueSnapshot::new(value));
        }
        saw_multi_victim |= store.metrics_snapshot().evictions - previous_evictions > 1;
        if retained.len() > 24 {
            retained.remove(0);
        }
        assert_accounting(store, &retained);
    });
    retained.clear();
    assert_accounting(store, &retained);
    saw_multi_victim
}

#[test]
fn mixed_sizes_and_retained_owners_have_exact_charges() {
    for policy in L1_EVICTION_POLICIES {
        let mut saw_multi_victim = false;
        // Replay the same workload under byte, slot and uneven shard pressure.
        for (capacity, slots, shards) in [(4096, 40, 1), (8192, 7, 3), (8192, 80, 3)] {
            for_each_seed("l1_mixed", &[1, 42, 777], |seed| {
                eprintln!("{policy:?} capacity={capacity} slots={slots} shards={shards}");
                let store = MemoryStore::new(capacity, slots, shards, policy, true).unwrap();
                saw_multi_victim |= simulate_memory(&store, seed);
                let budgets = budgets(&store);
                drop(store);
                for budget in budgets {
                    assert_eq!(budget.used_bytes(), 0);
                }
            });
        }
        assert!(
            saw_multi_victim,
            "{policy:?} must transfer charges from multiple victims"
        );
    }
}

#[test]
fn concurrent_publication_clone_and_drop_preserve_old_values() {
    for policy in L1_EVICTION_POLICIES {
        for shards in [1, 4] {
            let store = Arc::new(MemoryStore::new(32768, 128, shards, policy, true).unwrap());
            for id in 0..KEY_COUNT {
                let (key, hash) = key_and_hash(id);
                assert!(store.publish(hash, &key, &[1; 64], id as u64 + 1));
            }
            let sequence = Arc::new(AtomicU64::new(KEY_COUNT as u64 + 1));
            let start = Arc::new(Barrier::new(CONCURRENT_WORKERS));
            let mut workers = Vec::new();
            for worker in 0..CONCURRENT_WORKERS {
                let store = Arc::clone(&store);
                let sequence = Arc::clone(&sequence);
                let start = Arc::clone(&start);
                // Every worker owns a known old value before mutation starts,
                // even if scheduling makes its later lookups miss.
                let (key, hash) = key_and_hash(worker);
                let MemoryLookup::Hit(value) = store.lookup(hash, &key) else {
                    panic!("preloaded value must be resident before writers start");
                };
                let initial = RetainedValueSnapshot::new(value);
                workers.push(thread::spawn(move || {
                    let seed = Seed(worker as u64);
                    let mut retained: Vec<RetainedValueSnapshot> = Vec::new();
                    start.wait();
                    for iteration in 0..CONCURRENT_OPERATIONS {
                        let step = seed.child(iteration as u64);
                        let (key, hash) = key_and_hash(step.index(KEY_COUNT));
                        let seqno = sequence.fetch_add(1, Ordering::Relaxed);
                        if worker < CONCURRENT_WORKERS / 2 {
                            let value =
                                vec![(seqno % 251) as u8; [64, 128, 512, 2048][iteration % 4]];
                            if iteration % 23 == 0 {
                                store.delete(hash, &key, seqno);
                            } else {
                                store.publish(hash, &key, &value, seqno);
                            }
                        } else if let MemoryLookup::Hit(value) = store.lookup(hash, &key) {
                            assert_eq!(value.key(), key);
                            retained.push(RetainedValueSnapshot::new(value));
                        }
                        if !retained.is_empty() && iteration % 3 == 0 {
                            let index = step.fork("clone").index(retained.len());
                            retained.push(retained[index].clone());
                        }
                        initial.assert_unchanged();
                        for value in &retained {
                            value.assert_unchanged();
                        }
                        while retained.len() > 12 {
                            let index = step
                                .fork("drop")
                                .child(retained.len() as u64)
                                .index(retained.len());
                            retained.swap_remove(index);
                        }
                        if iteration % 31 == 0 {
                            thread::yield_now();
                        }
                    }
                    retained.push(initial);
                    retained
                }));
            }
            let mut retained = Vec::new();
            for worker in workers {
                retained.extend(worker.join().unwrap());
            }
            assert_accounting(&store, &retained);
            retained.clear();
            assert_accounting(&store, &retained);
            let budgets = budgets(&store);
            drop(store);
            for budget in budgets {
                assert_eq!(budget.used_bytes(), 0);
            }
        }
    }
}

#[test]
fn last_external_drop_before_reuse_releases_original_charge_once() {
    for policy in L1_EVICTION_POLICIES {
        let required = memory_entry_bytes(b"old", &[1; 128]).unwrap();
        let mut shard = MemoryShard::new(2 * required, 2, policy).unwrap();
        let result = shard.insert(1, b"old", &[1; 128], 1, required, None);
        let slot = result.slot.unwrap() as usize;
        let held = shard.slots[slot].as_ref().unwrap().value.clone();
        let address = Arc::as_ptr(&held.0);
        let ChargeResult::Charged {
            charge, recycled, ..
        } = shard.charge_with_eviction(required, Some(slot))
        else {
            panic!("independent new charge should fit");
        };
        assert_eq!(shard.budget.used_bytes(), 2 * required);
        assert!(!recycled.as_ref().unwrap().releases_charge_on_remove());

        // Drop the last caller handle after detachment and before exclusivity
        // rechecking. The original charge is still armed.
        drop(held);
        let replacement = MemoryValue::try_new(b"new", &[2; 128], 2, charge, recycled).unwrap();
        assert_eq!(Arc::as_ptr(&replacement.0), address);
        assert_eq!(shard.budget.used_bytes(), required);
        assert_eq!(replacement.key(), b"new");
        assert_eq!(replacement.as_ref(), &[2; 128]);
        assert_eq!(replacement.seqno(), 2);
        drop(replacement);
        assert_eq!(shard.budget.used_bytes(), 0);
    }
}
