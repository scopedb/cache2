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

//! Bounded, ordered transfer of cache mutations to one writer per append shard.

use std::hint::spin_loop;
use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;

use crossbeam_queue::ArrayQueue;

use crate::cache::runtime::CacheRuntime;
use crate::cache::runtime::MutationGuard;
use crate::cache::runtime::RuntimeState;
use crate::cache::runtime::STAGING_RETRY_DELAY;
use crate::cache::runtime::WAKE_DATA;
use crate::cache::runtime::WAKE_ROTATE;
use crate::cache::runtime::WAKE_URGENT;
use crate::cache::runtime::closed_runtime_error;
use crate::cache::runtime::metrics::RuntimeMetrics;
use crate::cache::runtime::should_wake_write;
use crate::cache::runtime::stage_reinsert;
use crate::managed_memory::BUFFER_ALIGNMENT;
use crate::managed_memory::ManagedMemory;
use crate::managed_memory::MemoryReservation;
use crate::region::DeleteOutcome;
use crate::region::RegionReinsertRecord;
use crate::region::RegionStageValue;
use crate::region::ReinsertStageOutcome;
use crate::region::index::packed::PackedLocation;
use crate::region::record::MAX_KEY_SIZE;
use crate::region::record::codec::OwnedRecordPayload;
use crate::region::record::codec::RecordPayload;
use crate::region::record::codec::hash_key;
use crate::region::record::codec::required_record_bytes;

impl CacheRuntime {
    pub fn put(&self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.enqueue_put(key, value, true)
    }

    pub fn put_l2(&self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.enqueue_put(key, value, false)
    }

    pub fn delete(&self, key: &[u8]) -> io::Result<()> {
        validate_key(key)?;
        self.enqueue(key, &[], MutationKind::Delete)
    }

    fn enqueue_put(&self, key: &[u8], value: &[u8], admit_l1: bool) -> io::Result<()> {
        validate_key(key)?;
        let record_bytes = required_record_bytes(key.len(), value.len())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        if u64::from(record_bytes) > self.data.geometry.region_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encoded cache record exceeds one Region",
            ));
        }
        self.enqueue(
            key,
            value,
            MutationKind::Put {
                record_bytes,
                admit_l1,
            },
        )
    }

    fn enqueue(&self, key: &[u8], value: &[u8], kind: MutationKind) -> io::Result<()> {
        let state = &self.state;
        state.ensure_writable()?;
        let is_fill = matches!(kind, MutationKind::Put { .. });
        if is_fill && state.io_recovery.is_recovering() {
            return Err(state.reject_write());
        }
        let operation = state
            .operations
            .try_enter()
            .ok_or_else(|| state.reject_write())?;
        if is_fill
            && let Some(fill) = &state.fill_control
            && !fill.try_admit_fill()
        {
            return Err(state.reject_write());
        }

        let hash = hash_key(self.data.hash_seed, key);
        let queue = &state.mutation_queues[state.regions.append_shard(hash)];
        queue.try_send(state, hash, key, value, kind, operation)?;
        if state.activity_counters {
            let activity = state.metrics.activity_for_hash(hash);
            if is_fill {
                RuntimeMetrics::increment(&activity.puts);
                RuntimeMetrics::add(&activity.written_bytes, value.len());
            } else {
                RuntimeMetrics::increment(&activity.deletes);
            }
        }
        Ok(())
    }
}

fn validate_key(key: &[u8]) -> io::Result<()> {
    if key.len() > MAX_KEY_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cache key exceeds the 4 KiB limit",
        ));
    }
    Ok(())
}

// Producers and the shard writer run on different threads. Recycle
// payloads by size class to avoid growing allocator arenas under turnover.
// Only the writer adds buffers. Producers can only reduce retained bytes.
struct PayloadBuffers {
    bins: Vec<ArrayQueue<Vec<u8>>>,
    retained: AtomicUsize,
    budget: usize,
    #[expect(dead_code, reason = "accounts for idle buffers and free-list slots")]
    reservation: MemoryReservation,
}

impl PayloadBuffers {
    // Common power-of-two values also need space for their key. Keep
    // these in the smaller bin without doubling the payload charge.
    const KEY_SPACE: usize = 256;

    fn allocation(len: usize) -> usize {
        len.saturating_sub(Self::KEY_SPACE)
            .max(Self::KEY_SPACE)
            .next_power_of_two()
            + Self::KEY_SPACE
    }

    fn new(budget: usize, memory: &ManagedMemory) -> Option<Self> {
        if budget < 64 * 1024 {
            return None;
        }
        let sizes = (Self::KEY_SPACE.ilog2()..=budget.ilog2())
            .map(|shift| (1_usize << shift) + Self::KEY_SPACE)
            // Avoid rounding large requests up to a size that would
            // prevent even two such requests from sharing the queue.
            .take_while(|&size| size <= budget / 2);
        let slots = |bytes| MutationQueue::SLOTS.min(budget / bytes);
        // A free-list slot holds a Vec and its publication stamp.
        let descriptors = sizes.clone().count() * size_of::<ArrayQueue<Vec<u8>>>()
            + sizes.clone().map(slots).sum::<usize>() * (size_of::<Vec<u8>>() + size_of::<usize>());
        let reservation = memory.reserve(budget + descriptors).ok()?;
        Some(Self {
            bins: sizes.map(|size| ArrayQueue::new(slots(size))).collect(),
            retained: AtomicUsize::new(0),
            budget,
            reservation,
        })
    }

    fn bin(&self, bytes: usize) -> Option<&ArrayQueue<Vec<u8>>> {
        let shift = (bytes - Self::KEY_SPACE).ilog2() - Self::KEY_SPACE.ilog2();
        self.bins.get(shift as usize)
    }

    fn take(&self, bytes: usize) -> Option<Vec<u8>> {
        let buffer = self.bin(bytes)?.pop()?;
        self.retained
            .fetch_sub(buffer.capacity(), Ordering::Relaxed);
        Some(buffer)
    }

    fn recycle(&self, mut buffer: Vec<u8>) {
        let len = buffer.capacity();
        if len != Self::allocation(len) {
            return;
        }
        let Some(bin) = self.bin(len) else { return };
        if self.retained.load(Ordering::Relaxed) + len > self.budget {
            return;
        }
        buffer.clear();
        self.retained.fetch_add(len, Ordering::Relaxed);
        if bin.push(buffer).is_err() {
            self.retained.fetch_sub(len, Ordering::Relaxed);
        }
    }
}

// Reserve payload bytes and a descriptor before copying. The charge stays
// live while the writer is retrying the head of the FIFO, including on panic.
struct QueueCharge {
    used: Arc<AtomicUsize>,
    bytes: usize,
    excess: Option<MemoryReservation>,
}

impl Drop for QueueCharge {
    fn drop(&mut self) {
        self.used.fetch_sub(self.bytes, Ordering::Release);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MutationKind {
    Put { record_bytes: u32, admit_l1: bool },
    Delete,
}

enum Mutation {
    Request {
        hash: u64,
        bytes: Vec<u8>,
        key_len: usize,
        kind: MutationKind,
        charge: QueueCharge,
        operation: MutationGuard,
    },
    Reinsert {
        hash: u64,
        previous_location: PackedLocation,
        logical_seqno: u64,
        record_bytes: u32,
        payload: OwnedRecordPayload,
        result: mpsc::SyncSender<ReinsertStageOutcome>,
        charge: QueueCharge,
    },
    Stop,
}

const _: () = assert!(size_of::<Mutation>() + size_of::<usize>() <= MutationQueue::SLOT_BYTES);

pub struct MutationQueue {
    sender: mpsc::SyncSender<Mutation>,
    used: Arc<AtomicUsize>,
    capacity: usize,
    fixed_bytes: usize,
    buffers: Option<PayloadBuffers>,
}

impl MutationQueue {
    pub const SLOTS: usize = 4096;
    const SLOT_BYTES: usize = 128;
    const MAX_BYTES: usize = 16 * 1024 * 1024;

    pub fn reservation_bytes(shard_count: usize, region_bytes: usize) -> Option<usize> {
        let per_shard = Self::SLOTS * Self::SLOT_BYTES + Self::payload_reservation(region_bytes);
        per_shard.checked_mul(shard_count)
    }

    pub fn new(
        region_bytes: usize,
        spare: usize,
        memory: &ManagedMemory,
    ) -> (Self, MutationWriter) {
        let (sender, receiver) = mpsc::sync_channel(Self::SLOTS);
        let capacity = region_bytes.min(Self::MAX_BYTES);
        let buffers = PayloadBuffers::new(capacity.min(spare / 4), memory);
        (
            Self {
                sender,
                buffers,
                used: Arc::new(AtomicUsize::new(0)),
                capacity,
                fixed_bytes: Self::payload_reservation(region_bytes),
            },
            MutationWriter { receiver },
        )
    }

    pub fn try_reinsert(
        &self,
        state: &RuntimeState,
        record: RegionReinsertRecord<'_>,
    ) -> io::Result<ReinsertStageOutcome> {
        // Reclaim pins a source Region. Never queue behind a writer that
        // might need that very Region for rotation. Try staging only once.
        let Some(charge) = self.reserve(&state.managed_memory, record.record_bytes as usize, true)
        else {
            return Ok(ReinsertStageOutcome::RejectedPressure);
        };
        let Some(payload) = record.payload.try_copy() else {
            return Ok(ReinsertStageOutcome::RejectedPressure);
        };
        let (result, completion) = mpsc::sync_channel(1);
        self.sender
            .try_send(Mutation::Reinsert {
                hash: record.hash,
                previous_location: record.previous_location,
                logical_seqno: record.logical_seqno,
                record_bytes: record.record_bytes,
                payload,
                result,
                charge,
            })
            .map_err(|_| closed_runtime_error())?;
        completion.recv().map_err(|_| closed_runtime_error())
    }

    pub fn stop(&self) {
        let _ = self.sender.try_send(Mutation::Stop);
    }

    fn payload_reservation(region_bytes: usize) -> usize {
        (region_bytes / 16).clamp(BUFFER_ALIGNMENT, Self::MAX_BYTES)
    }

    fn try_send(
        &self,
        state: &RuntimeState,
        hash: u64,
        key: &[u8],
        value: &[u8],
        kind: MutationKind,
        operation: MutationGuard,
    ) -> io::Result<()> {
        let len = key.len() + value.len();
        let rounded = PayloadBuffers::allocation(len);
        let pool = self
            .buffers
            .as_ref()
            .filter(|buffers| buffers.bin(rounded).is_some());
        let allocation = if pool.is_some() { rounded } else { len };
        let Some(charge) = self.reserve(&state.managed_memory, allocation, false) else {
            if state.activity_counters {
                RuntimeMetrics::increment(&state.metrics.write_buffer_rejections);
            }
            return Err(state.reject_write());
        };
        let mut bytes = pool
            .and_then(|buffers| buffers.take(rounded))
            .unwrap_or_default();
        bytes
            .try_reserve_exact(allocation)
            .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
        bytes.extend_from_slice(key);
        bytes.extend_from_slice(value);
        self.sender
            .try_send(Mutation::Request {
                hash,
                bytes,
                key_len: key.len(),
                kind,
                charge,
                operation,
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => state.reject_write(),
                mpsc::TrySendError::Disconnected(_) => closed_runtime_error(),
            })
    }

    fn reserve(&self, memory: &ManagedMemory, len: usize, exclusive: bool) -> Option<QueueCharge> {
        // The minimum charge reserves one channel slot before copying.
        // Even a Region-sized value can enter an empty queue.
        let bytes = if exclusive {
            self.capacity
        } else {
            len.clamp(self.capacity.div_ceil(Self::SLOTS), self.capacity)
        };
        let previous = self
            .used
            .try_update(Ordering::Acquire, Ordering::Relaxed, |used| {
                (used <= self.capacity - bytes).then_some(used + bytes)
            })
            .ok()?;
        let mut charge = QueueCharge {
            used: Arc::clone(&self.used),
            bytes,
            excess: None,
        };
        // Charge the entire overflow request. Older requests can release
        // their credits in any order before this producer publishes.
        if previous + len > self.fixed_bytes {
            charge.excess = Some(memory.reserve(len).ok()?);
        }
        Some(charge)
    }
}

pub struct MutationWriter {
    receiver: mpsc::Receiver<Mutation>,
}

impl MutationWriter {
    pub fn run(&self, state: &RuntimeState, shard_id: usize) -> io::Result<()> {
        for request in &self.receiver {
            match request {
                Mutation::Stop => return Ok(()),
                Mutation::Reinsert {
                    hash,
                    previous_location,
                    logical_seqno,
                    record_bytes,
                    payload,
                    result,
                    charge,
                } => {
                    let outcome = stage_reinsert(
                        state,
                        RegionReinsertRecord {
                            hash,
                            previous_location,
                            logical_seqno,
                            record_bytes,
                            payload: payload.as_payload(),
                        },
                    )?;
                    drop(payload);
                    drop(charge);
                    let _ = result.send(outcome);
                }
                Mutation::Request {
                    hash,
                    bytes,
                    key_len,
                    kind,
                    charge,
                    operation,
                } => {
                    let (key, value) = bytes.split_at(key_len);
                    Self::apply(state, shard_id, hash, key, value, kind)?;
                    if let Some(buffers) = &state.mutation_queues[shard_id].buffers {
                        buffers.recycle(bytes);
                    } else {
                        drop(bytes);
                    }
                    drop(charge);
                    drop(operation);
                }
            }
        }
        Err(closed_runtime_error())
    }

    fn apply(
        state: &RuntimeState,
        shard_id: usize,
        hash: u64,
        key: &[u8],
        value: &[u8],
        kind: MutationKind,
    ) -> io::Result<()> {
        let control = &state.append_controls[shard_id];
        let put = match kind {
            MutationKind::Put {
                record_bytes,
                admit_l1,
            } => Some((record_bytes, admit_l1, RecordPayload::new(key, value))),
            MutationKind::Delete => None,
        };
        // An accepted request keeps its place through rotation or contention.
        // Only the flush worker waits for device I/O.
        let mut retries = 0;
        loop {
            state.ensure_workers_running()?;
            let flags = if let Some((record_bytes, admit_l1, ref payload)) = put {
                match state.regions.try_stage_payload(
                    &state.staging,
                    shard_id,
                    hash,
                    record_bytes,
                    payload,
                )? {
                    RegionStageValue::Staged {
                        seqno,
                        previous_bytes,
                        current_bytes,
                        footerless_full,
                    } => {
                        if admit_l1 {
                            state.memory.publish(hash, key, value, seqno);
                        } else {
                            state.memory.invalidate_older(hash, key, seqno);
                        }
                        if footerless_full {
                            control.notify(WAKE_ROTATE | WAKE_DATA)?;
                        } else if should_wake_write(
                            previous_bytes,
                            current_bytes,
                            state.write_flush_threshold_bytes,
                        ) {
                            control.notify(WAKE_DATA)?;
                        }
                        return Ok(());
                    }
                    RegionStageValue::Contended => 0,
                    RegionStageValue::NeedsFlush => WAKE_URGENT,
                    RegionStageValue::NeedsRotation => WAKE_ROTATE | WAKE_URGENT,
                }
            } else {
                match state.regions.try_delete_value(&state.staging, hash)? {
                    DeleteOutcome::Deleted {
                        seqno,
                        staged_tombstone,
                    } => {
                        state.memory.delete(hash, key, seqno);
                        if let Some(staged) = staged_tombstone
                            && ((staged.previous_entries == 0 && staged.current_entries > 0)
                                || should_wake_write(
                                    staged.previous_bytes,
                                    staged.current_bytes,
                                    state.write_flush_threshold_bytes,
                                ))
                        {
                            control.notify(WAKE_DATA)?;
                        }
                        return Ok(());
                    }
                    DeleteOutcome::Contended => 0,
                    DeleteOutcome::NeedsRotation { .. } => WAKE_ROTATE | WAKE_URGENT,
                }
            };
            if flags != 0 {
                control.notify(flags)?;
                thread::sleep(STAGING_RETRY_DELAY);
            } else if retries < 8 {
                retries += 1;
                spin_loop();
            } else if retries < 16 {
                retries += 1;
                thread::yield_now();
            } else {
                thread::sleep(STAGING_RETRY_DELAY);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::managed_memory::ManagedMemoryLimits;

    #[test]
    fn idle_payloads_reuse_allocations_and_share_one_budget_across_size_classes() {
        let memory = ManagedMemory::try_new(ManagedMemoryLimits {
            memory_limit_bytes: 256 * 1024,
            reserved_memory_bytes: 0,
        })
        .unwrap();
        let budget = 128 * 1024;
        let pool = PayloadBuffers::new(budget, &memory).unwrap();
        assert!(memory.snapshot().current_bytes >= budget);
        let large = PayloadBuffers::allocation(16 * 1024 + 8);
        let small = PayloadBuffers::allocation(4096 + 8);
        let mut payload = Vec::with_capacity(large);
        payload.extend_from_slice(b"previous");
        let address = payload.as_ptr();
        pool.recycle(payload);
        let reused = pool.take(large).unwrap();
        assert!(reused.is_empty());
        assert_eq!(reused.as_ptr(), address);
        pool.recycle(reused);

        for _ in 0..budget / small {
            pool.recycle(Vec::with_capacity(small));
        }
        let mut retained = pool.take(large).unwrap().capacity();
        while let Some(buffer) = pool.take(small) {
            retained += buffer.capacity();
        }
        assert!(retained <= budget && retained + small > budget);
        drop(pool);
        assert_eq!(memory.snapshot().current_bytes, 0);
    }
}
