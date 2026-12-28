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

//! Cache request execution, L1/L2 coordination, and bounded background workers.
//!
//! Foreground writers encode directly into the fixed per-shard write
//! buffers. Shard workers carry only coalesced control state, so queueing cannot
//! duplicate payload memory. A fixed age deadline publishes partial batches without adding
//! a durability sync; CLEAN remains the only steady-state durability boundary.

use std::io;
use std::mem;
use std::panic;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use asyncband::event::AutoResetEvent;
use asyncband::semaphore::OwnedSemaphorePermit;
use asyncband::semaphore::Semaphore;
use thread::JoinHandle;
use tokio::runtime::Handle;

use crate::IoRole;
use crate::cache::runtime::metrics::RuntimeMetrics;
use crate::checksum::Crc32cHasher;
use crate::checksum::crc32c;
use crate::config::CacheConfig;
use crate::config::runtime::IoMode;
use crate::config::runtime::IoPoolTopology;
use crate::config::runtime::RECLAIM_BUFFER_MAX_BYTES;
use crate::config::runtime::RuntimeOptions;
use crate::config::runtime::read_io_wait_capacity;
use crate::config::runtime::read_io_wait_timeout;
use crate::hashing::route_hash;
use crate::io::background::BackgroundIoAttempt;
use crate::io::background::IoRecovery;
use crate::io::engine::IoBuffer;
use crate::io::engine::IoEngine;
use crate::io::engine::IoOperation;
use crate::io::engine::ReadSlot;
use crate::io::engine::ReadSlotWaiter;
use crate::io::engine::StoredIoError;
use crate::io::engine::build_file_engine;
use crate::io::engine::submit_background_io;
use crate::io::file::DIRECT_IO_ALIGNMENT;
use crate::io::file::DataFileHandles;
use crate::io::fill_control::FLUSH_RETRY;
use crate::io::fill_control::FillController;
use crate::io::fill_control::FlushCharge;
use crate::managed_memory::BufferLease;
use crate::managed_memory::CACHE_THREAD_STACK_BYTES;
use crate::managed_memory::ManagedMemory;
use crate::memory::MemoryLookup;
use crate::memory::MemoryReadToken;
use crate::memory::MemoryStore;
use crate::memory::MemoryValue;
use crate::region::DeleteOutcome;
use crate::region::FlushMode;
use crate::region::HotReclaimCandidate;
use crate::region::RegionReclaimStats;
use crate::region::RegionReinsertRecord;
use crate::region::RegionRotation;
use crate::region::RegionStageReinsert;
use crate::region::RegionStageValue;
use crate::region::RegionStore;
use crate::region::RegionValue;
use crate::region::ReinsertStageOutcome;
use crate::region::footer::FOOTER_ENTRY_SIZE;
use crate::region::footer::FOOTER_TRAILER_SIZE;
use crate::region::footer::FooterTrailer;
use crate::region::is_read_pressure;
use crate::region::manager::RegionReclaimReceipt;
use crate::region::manager::ReinsertBudget;
use crate::region::reader::PendingRead;
use crate::region::reader::ReadCandidate;
use crate::region::reader::ReadCompletion;
use crate::region::reader::ReadDesc;
use crate::region::reader::describe_read;
use crate::region::record::MAX_KEY_SIZE;
use crate::region::record::codec::hash_key;
use crate::region::record::codec::required_record_bytes;
use crate::region::recovery::DataSuperblock;
use crate::region::staging::AppendStaging;
use crate::region::staging::StagingError;
use crate::region::staging::VolatileLookup;
use crate::snapshot::CacheHealth;
use crate::snapshot::CacheIoDirectionSnapshot;
use crate::snapshot::CacheIoSnapshot;
use crate::snapshot::CacheSnapshot;
use crate::snapshot::DetailedCacheSnapshot;
use crate::snapshot::IoPoolPressure;
use crate::snapshot::IoPressureSnapshot;
use crate::stats::recording::Recorder;
use crate::stats::recording::RequestGuard;

pub mod metrics;

#[cfg(test)]
mod shutdown_tests;

const WRITE_FLUSH_DELAY: Duration = Duration::from_millis(1);
const STAGING_RETRY_DELAY: Duration = Duration::from_micros(50);
const HOT_COALESCE_MAX_GAP: u64 = 64 * 1024;
const AHEAD_PACE_MIN_DELAY: Duration = Duration::from_millis(1);
const AHEAD_PACE_MAX_DELAY: Duration = Duration::from_millis(25);
const AHEAD_PACE_IDLE_DELAY: Duration = Duration::from_millis(10);
const WRITE_RATE_SAMPLE_WINDOW: Duration = Duration::from_millis(50);
const WRITE_RATE_IDLE_TIMEOUT: Duration = Duration::from_secs(2);
const LIFECYCLE_RUNNING: u8 = 0;
const LIFECYCLE_DRAINING: u8 = 1;
const LIFECYCLE_FAILED: u8 = 2;
const MUTATION_DRAINING: usize = 1_usize << (usize::BITS - 1);
const MUTATION_CLOSED: usize = 1_usize << (usize::BITS - 2);
const MUTATION_FENCED: usize = MUTATION_DRAINING | MUTATION_CLOSED;
const MUTATION_COUNT_MASK: usize = !MUTATION_FENCED;
const MUTATION_ENTER_ATTEMPTS: usize = 8;

struct LifecycleDrainingGuard<'a> {
    lifecycle: &'a AtomicU8,
    operations: &'a MutationGate,
}

impl<'a> LifecycleDrainingGuard<'a> {
    fn enter(lifecycle: &'a AtomicU8, operations: &'a MutationGate) -> Option<Self> {
        lifecycle
            .compare_exchange(
                LIFECYCLE_RUNNING,
                LIFECYCLE_DRAINING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
            .then_some(Self {
                lifecycle,
                operations,
            })
    }
}

impl Drop for LifecycleDrainingGuard<'_> {
    fn drop(&mut self) {
        if !self.operations.is_closed() {
            let _ = self.lifecycle.compare_exchange(
                LIFECYCLE_DRAINING,
                LIFECYCLE_RUNNING,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
}

struct MutationGate {
    state: AtomicUsize,
    quiescent: Mutex<()>,
    quiescent_changed: Condvar,
    // MutationDrainGuard admits one async drain; synchronous close waits use the condvar.
    async_changed: AutoResetEvent,
}

impl MutationGate {
    fn new() -> Self {
        Self {
            state: AtomicUsize::new(0),
            quiescent: Mutex::new(()),
            quiescent_changed: Condvar::new(),
            async_changed: AutoResetEvent::new(),
        }
    }

    fn try_enter(&self) -> Option<MutationGuard<'_>> {
        let mut state = self.state.load(Ordering::Acquire);
        for _ in 0..MUTATION_ENTER_ATTEMPTS {
            if state & MUTATION_FENCED != 0 || state & MUTATION_COUNT_MASK == MUTATION_COUNT_MASK {
                return None;
            }
            match self.state.compare_exchange_weak(
                state,
                state + 1,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(MutationGuard { gate: self }),
                Err(observed) => state = observed,
            }
        }
        None
    }

    fn begin_drain(&self) -> io::Result<MutationDrainGuard<'_>> {
        let previous = self.state.fetch_or(MUTATION_DRAINING, Ordering::AcqRel);
        if previous & MUTATION_FENCED != 0 {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "cache drain is already in progress",
            ));
        }
        Ok(MutationDrainGuard { gate: self })
    }

    fn start_close(&self) {
        self.state.fetch_or(MUTATION_CLOSED, Ordering::AcqRel);
    }

    fn is_closed(&self) -> bool {
        self.state.load(Ordering::Acquire) & MUTATION_CLOSED != 0
    }

    fn active_mutations(&self) -> usize {
        self.state.load(Ordering::Acquire) & MUTATION_COUNT_MASK
    }

    fn wait_quiescent(&self) -> io::Result<()> {
        let mut quiescent = self
            .quiescent
            .lock()
            .map_err(|_| poisoned_runtime_error())?;
        while self.active_mutations() != 0 {
            quiescent = self
                .quiescent_changed
                .wait(quiescent)
                .map_err(|_| poisoned_runtime_error())?;
        }
        Ok(())
    }

    async fn wait_quiescent_async(&self) {
        // Completion between the check and wait leaves a stored signal. A signal left by a
        // cancelled drain only causes another predicate check.
        while self.active_mutations() != 0 {
            self.async_changed.wait().await;
        }
    }

    fn mutation_finished(&self) {
        let previous = self.state.fetch_sub(1, Ordering::Release);
        debug_assert_ne!(previous & MUTATION_COUNT_MASK, 0);
        if previous & MUTATION_COUNT_MASK == 1 && previous & MUTATION_FENCED != 0 {
            let quiescent = self
                .quiescent
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.quiescent_changed.notify_all();
            drop(quiescent);
            self.async_changed.set();
        }
    }
}

struct MutationGuard<'a> {
    gate: &'a MutationGate,
}

impl Drop for MutationGuard<'_> {
    fn drop(&mut self) {
        self.gate.mutation_finished();
    }
}

struct MutationDrainGuard<'a> {
    gate: &'a MutationGate,
}

impl MutationDrainGuard<'_> {
    #[cfg(test)]
    fn wait(&self) -> io::Result<()> {
        self.gate.wait_quiescent()
    }

    async fn wait_async(&self) {
        self.gate.wait_quiescent_async().await;
    }
}

impl Drop for MutationDrainGuard<'_> {
    fn drop(&mut self) {
        let previous = self
            .gate
            .state
            .fetch_and(!MUTATION_DRAINING, Ordering::Release);
        debug_assert_ne!(previous & MUTATION_DRAINING, 0);
    }
}

const WAKE_DATA: u8 = 1;
const WAKE_URGENT: u8 = 2;
const WAKE_ROTATE: u8 = 4;

pub enum CacheRead {
    L1(MemoryValue),
    L2(RegionValue),
    /// An L2 hit copied into the bounded L1 tier. The public tier remains
    /// L2 because that is where this lookup was served, but the transient
    /// aligned read allocation can be released before `get` returns.
    PromotedL2(MemoryValue),
    /// An unpromoted zero-length L2 hit served directly from the volatile MemTable.
    VolatileL2(Box<[u8]>),
}

enum PreparedGet {
    Complete(Option<CacheRead>),
    Pending(PendingGet),
    Waiting(WaitingGet),
}

struct PendingGet {
    engine: Arc<IoEngine>,
    read: PendingRead,
    read_token: MemoryReadToken,
    hash: u64,
}

struct WaitingGet {
    engine: Arc<IoEngine>,
    slot_waiter: ReadSlotWaiter,
    desc: ReadDesc,
    read_token: MemoryReadToken,
    hash: u64,
    deadline: Instant,
    waiter_permit: OwnedSemaphorePermit,
}

struct ReservedGet {
    engine: Arc<IoEngine>,
    slot: ReadSlot,
    desc: ReadDesc,
    read_token: MemoryReadToken,
    hash: u64,
}

struct CompletedGet {
    read: ReadCompletion,
    read_token: MemoryReadToken,
    hash: u64,
}

impl PendingGet {
    #[cfg(test)]
    fn wait(self) -> CompletedGet {
        let Self {
            engine,
            read,
            read_token,
            hash,
        } = self;
        CompletedGet {
            read: read.wait(engine.as_ref()),
            read_token,
            hash,
        }
    }

    async fn wait_async(self, tokio_handle: &Handle) -> CompletedGet {
        let Self {
            engine,
            read,
            read_token,
            hash,
        } = self;
        CompletedGet {
            read: read.wait_async(engine, tokio_handle).await,
            read_token,
            hash,
        }
    }
}

impl WaitingGet {
    async fn reserve_async(self, tokio_handle: &Handle) -> io::Result<ReservedGet> {
        let Self {
            engine,
            slot_waiter,
            desc,
            read_token,
            hash,
            deadline,
            waiter_permit,
        } = self;
        let slot = slot_waiter.reserve_until(deadline, tokio_handle).await?;
        drop(waiter_permit);
        Ok(ReservedGet {
            engine,
            slot,
            desc,
            read_token,
            hash,
        })
    }
}

impl CacheRead {
    pub fn value(&self) -> &[u8] {
        match self {
            Self::L1(value) | Self::PromotedL2(value) => value.as_ref(),
            Self::L2(value) => value.value(),
            Self::VolatileL2(value) => value,
        }
    }

    pub const fn is_l1(&self) -> bool {
        matches!(self, Self::L1(_))
    }
}

/// Shutdown disposition reported by [`CacheRuntime::shutdown`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShutdownDisposition {
    Quiescent,
    UnfencedWrite,
}

#[derive(Clone)]
pub struct CacheRuntime {
    data: DataSuperblock,
    state: Arc<RuntimeState>,
    workers: Arc<Mutex<Option<RuntimeWorkers>>>,
}

struct RuntimeWorkers {
    state: Arc<RuntimeState>,
    append_workers: Vec<JoinHandle<io::Result<()>>>,
    reclaim_workers: Vec<JoinHandle<io::Result<()>>>,
}

/// Owns all startup resources while the previous CLEAN image is still valid.
/// No request handle escapes and no append or reclaim work can run until
/// the session has made both RUNNING slots durable.
pub struct PreparedRuntime {
    data: DataSuperblock,
    workers: Option<RuntimeWorkers>,
    activation: Arc<OnceLock<bool>>,
}

impl PreparedRuntime {
    pub fn activate(mut self) -> CacheRuntime {
        let workers = self.workers.take().expect("prepared workers");
        let runtime = CacheRuntime {
            data: self.data,
            state: Arc::clone(&workers.state),
            workers: Arc::new(Mutex::new(Some(workers))),
        };
        self.activation.set(true).expect("single activation");
        runtime
    }
}

impl Drop for PreparedRuntime {
    fn drop(&mut self) {
        let Some(workers) = self.workers.take() else {
            return;
        };
        // A partial spawn or failed RUNNING barrier must release all file
        // handles before the session unlocks, without draining or sealing.
        self.activation.set(false).expect("unactivated workers");
        for worker in workers
            .append_workers
            .into_iter()
            .chain(workers.reclaim_workers)
        {
            let _ = worker.join();
        }
    }
}

struct RuntimeState {
    regions: Arc<RegionStore>,
    read_engines: Box<[Arc<IoEngine>]>,
    read_lane_cursor: AtomicUsize,
    read_waiters: Option<Arc<Semaphore>>,
    read_wait_capacity: usize,
    background_io_yield_at_reads: Option<usize>,
    flush_deferrals: AtomicU64,
    reclaim_deferrals: AtomicU64,
    read_wait_timeout: Duration,
    write_engines: Box<[Arc<IoEngine>]>,
    reclaim_engines: Box<[Arc<IoEngine>]>,
    reclaim_control: ReclaimControl,
    reclaim_io_timeout: Duration,
    reclaim_buffer_bytes: usize,
    write_rate: WriteRateTracker,
    io_recovery: IoRecovery,
    fill_control: Option<FillController>,
    managed_memory: Arc<ManagedMemory>,
    metrics: Arc<RuntimeMetrics>,
    memory: Arc<MemoryStore>,
    staging: Arc<AppendStaging>,
    // Fences write admission for drain, flush, and shutdown. Reads do not
    // participate because they cannot extend the set of records being fenced.
    operations: Arc<MutationGate>,
    append_controls: Box<[Arc<AppendWorkerControl>]>,
    write_flush_threshold_bytes: usize,
    align_reads_for_direct_io: bool,
    activity_counters: bool,
    config: CacheConfig,
    #[cfg(test)]
    after_io_snapshot: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[derive(Default)]
struct ReclaimControlState {
    generation: u64,
    stop: bool,
}

struct ReclaimControl {
    state: Mutex<ReclaimControlState>,
    changed: Condvar,
}

impl ReclaimControl {
    fn new() -> Self {
        Self {
            state: Mutex::new(ReclaimControlState::default()),
            changed: Condvar::new(),
        }
    }

    fn notify(&self) -> io::Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned_runtime_error())?;
        state.generation = state.generation.wrapping_add(1);
        self.changed.notify_all();
        Ok(())
    }

    fn stop(&self) -> io::Result<()> {
        let mut state = self.state.lock().map_err(|_| poisoned_runtime_error())?;
        state.stop = true;
        self.changed.notify_all();
        Ok(())
    }

    fn is_stopped(&self) -> io::Result<bool> {
        Ok(self
            .state
            .lock()
            .map_err(|_| poisoned_runtime_error())?
            .stop)
    }

    fn wait(&self, observed_generation: &mut u64) -> io::Result<bool> {
        let mut state = self.state.lock().map_err(|_| poisoned_runtime_error())?;
        while state.generation == *observed_generation && !state.stop {
            state = self
                .changed
                .wait(state)
                .map_err(|_| poisoned_runtime_error())?;
        }
        if state.stop {
            return Ok(false);
        }
        *observed_generation = state.generation;
        Ok(true)
    }

    /// Waits up to `delay` for ahead pacing, waking immediately if shutdown
    /// begins or a rotation notification advances `generation`.
    fn wait_paced(&self, delay: Duration, observed_generation: &mut u64) -> io::Result<bool> {
        let state = self.state.lock().map_err(|_| poisoned_runtime_error())?;
        if state.stop {
            return Ok(false);
        }
        if state.generation != *observed_generation {
            *observed_generation = state.generation;
            return Ok(true);
        }
        let (state, _) = self
            .changed
            .wait_timeout(state, delay)
            .map_err(|_| poisoned_runtime_error())?;
        if state.stop {
            return Ok(false);
        }
        *observed_generation = state.generation;
        Ok(true)
    }
}

struct WriteRateState {
    window_start: Instant,
    window_bytes: u64,
    ewma_bps: u64,
}

struct WriteRateTracker {
    state: Mutex<WriteRateState>,
}

impl WriteRateTracker {
    fn new() -> Self {
        Self {
            state: Mutex::new(WriteRateState {
                window_start: Instant::now(),
                window_bytes: 0,
                ewma_bps: 0,
            }),
        }
    }

    fn record_flushed_bytes(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.window_bytes = state.window_bytes.saturating_add(bytes);
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(state.window_start);
        if elapsed >= WRITE_RATE_SAMPLE_WINDOW {
            let elapsed_ns = elapsed.as_nanos().max(1);
            let inst_bps = u64::try_from(
                u128::from(state.window_bytes).saturating_mul(1_000_000_000) / elapsed_ns,
            )
            .unwrap_or(u64::MAX);
            state.ewma_bps = if state.ewma_bps == 0 {
                inst_bps
            } else {
                state.ewma_bps.saturating_mul(3).saturating_add(inst_bps) / 4
            };
            state.window_start = now;
            state.window_bytes = 0;
        }
    }

    fn pace_delay(&self, read_bytes: u64) -> Duration {
        let state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let elapsed = Instant::now().saturating_duration_since(state.window_start);
        if elapsed > WRITE_RATE_IDLE_TIMEOUT || state.ewma_bps == 0 {
            return AHEAD_PACE_IDLE_DELAY;
        }
        // Pace ahead reclaim reads proportionally to foreground write rate,
        // clamped to 1..=25 ms so cushion stays smooth without I/O bursts.
        let target_bps = state.ewma_bps.max(1);
        let delay_ms = u128::from(read_bytes).saturating_mul(1000)
            / u128::from(target_bps).saturating_mul(4).max(1);
        let delay = Duration::from_millis(u64::try_from(delay_ms).unwrap_or(u64::MAX));
        delay.clamp(AHEAD_PACE_MIN_DELAY, AHEAD_PACE_MAX_DELAY)
    }
}

fn pool_pressure(engines: &[Arc<IoEngine>]) -> IoPoolPressure {
    let mut pool = IoPoolPressure::default();
    for engine in engines {
        pool.capacity += engine.capacity();
        pool.in_flight += engine.in_flight();
    }
    pool
}

impl RuntimeState {
    fn yield_to_reads(&self) -> bool {
        self.background_io_yield_at_reads
            .is_some_and(|threshold| pool_pressure(&self.read_engines).in_flight >= threshold)
    }

    fn background_io_attempt(&self) -> BackgroundIoAttempt<'_> {
        BackgroundIoAttempt::new(&self.io_recovery, self.fill_control.as_ref())
    }

    fn stop_fill_and_recovery(&self) {
        self.io_recovery.stop();
        if let Some(fill) = &self.fill_control {
            fill.stop();
        }
    }

    fn write_engine_for(&self, route: u64) -> &Arc<IoEngine> {
        &self.write_engines[route_hash(route, self.write_engines.len())]
    }

    fn try_reserve_read(&self, route: u64) -> io::Result<(Arc<IoEngine>, ReadSlot)> {
        try_reserve_read_lane(&self.read_engines, route, &self.read_lane_cursor)
    }

    fn ensure_workers_running(&self) -> io::Result<()> {
        // Terminal failure also stops Adaptive and can leave the recovery
        // fence raised. Neither condition can be cleared by retrying a write.
        if self.metrics.lifecycle.load(Ordering::Acquire) == LIFECYCLE_FAILED {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "cache background worker failed",
            ));
        }
        Ok(())
    }

    fn reject_write(&self) -> io::Error {
        if self.activity_counters {
            self.metrics.record_write_rejection();
        }
        io::Error::new(io::ErrorKind::WouldBlock, "write path is busy")
    }

    fn try_queue_read(
        &self,
        route: u64,
        desc: ReadDesc,
        read_token: MemoryReadToken,
    ) -> io::Result<WaitingGet> {
        let waiters = self
            .read_waiters
            .as_ref()
            .expect("non-zero read wait timeout creates a waiter bound");
        let waiter_permit = Arc::clone(waiters).try_acquire_owned(1).ok_or_else(|| {
            io::Error::new(io::ErrorKind::WouldBlock, "L2 read wait queue is full")
        })?;
        let engine = Arc::clone(&self.read_engines[route_hash(route, self.read_engines.len())]);
        let slot_waiter = engine.read_slot_waiter();
        let deadline = Instant::now()
            .checked_add(self.read_wait_timeout)
            .unwrap_or_else(Instant::now);
        Ok(WaitingGet {
            engine,
            slot_waiter,
            desc,
            read_token,
            hash: route,
            deadline,
            waiter_permit,
        })
    }

    fn engines(&self) -> impl Iterator<Item = &Arc<IoEngine>> {
        self.read_engines
            .iter()
            .chain(self.write_engines.iter())
            .chain(self.reclaim_engines.iter())
    }
}

fn try_reserve_read_lane(
    engines: &[Arc<IoEngine>],
    route: u64,
    pressure_cursor: &AtomicUsize,
) -> io::Result<(Arc<IoEngine>, ReadSlot)> {
    let reserve = |lane: usize| -> io::Result<(Arc<IoEngine>, ReadSlot)> {
        let slot = engines[lane].try_reserve_read()?;
        Ok((Arc::clone(&engines[lane]), slot))
    };
    let lane_count = engines.len();
    debug_assert_ne!(lane_count, 0);
    let primary = route_hash(route, lane_count);
    match reserve(primary) {
        Ok(reservation) => Ok(reservation),
        Err(error) if lane_count == 1 || !is_read_pressure(&error) => Err(error),
        Err(primary_error) => {
            // Keep the uncontended route stable, but rotate the one bounded
            // fallback so a hot route can use every physical lane over time.
            let offset = 1 + pressure_cursor.fetch_add(1, Ordering::Relaxed) % (lane_count - 1);
            let alternate = (primary + offset) % lane_count;
            match reserve(alternate) {
                Ok(reservation) => Ok(reservation),
                Err(error) if !is_read_pressure(&error) => Err(error),
                Err(_) => Err(primary_error),
            }
        }
    }
}

fn should_wake_write(previous_bytes: usize, current_bytes: usize, threshold: usize) -> bool {
    previous_bytes == 0 || (previous_bytes < threshold && current_bytes >= threshold)
}

#[derive(Default)]
struct AppendWorkerState {
    wake_flags: u8,
    drain_requested: u64,
    drain_completed: u64,
    stop: bool,
    stop_seal: bool,
    failure: Option<StoredIoError>,
}

struct AppendWorkerControl {
    state: Mutex<AppendWorkerState>,
    changed: Condvar,
    // drain_async holds MutationDrainGuard across every shard wait, so only one async observer
    // consumes signals. Synchronous drain, reclaim, and close waits use the condvar.
    async_changed: AutoResetEvent,
}

impl AppendWorkerControl {
    fn new() -> Self {
        Self {
            state: Mutex::new(AppendWorkerState::default()),
            changed: Condvar::new(),
            async_changed: AutoResetEvent::new(),
        }
    }

    fn notify(&self, flags: u8) -> io::Result<()> {
        self.notify_inner(flags, false)
    }

    fn notify_if_running(&self, flags: u8) -> io::Result<()> {
        self.notify_inner(flags, true)
    }

    fn notify_inner(&self, flags: u8, ignore_stopped: bool) -> io::Result<()> {
        let mut state = self.lock()?;
        if let Some(failure) = &state.failure {
            return Err(failure.restore());
        }
        if state.stop {
            return if ignore_stopped {
                Ok(())
            } else {
                Err(closed_runtime_error())
            };
        }
        let was_idle = state.wake_flags == 0;
        state.wake_flags |= flags;
        if was_idle {
            self.changed.notify_one();
        }
        Ok(())
    }

    fn request_drain(&self) -> io::Result<u64> {
        let mut state = self.lock()?;
        if state.stop {
            return Err(closed_runtime_error());
        }
        state.drain_requested = state
            .drain_requested
            .checked_add(1)
            .ok_or_else(|| io::Error::other("shard drain generation exhausted"))?;
        let generation = state.drain_requested;
        self.changed.notify_one();
        Ok(generation)
    }

    fn stop(&self, seal_footer: bool) -> io::Result<()> {
        let (mut state, poisoned) = match self.state.lock() {
            Ok(state) => (state, false),
            Err(error) => (error.into_inner(), true),
        };
        state.stop = true;
        state.stop_seal |= seal_footer;
        self.changed.notify_all();
        if poisoned {
            Err(poisoned_runtime_error())
        } else if let Some(failure) = &state.failure {
            Err(failure.restore())
        } else {
            Ok(())
        }
    }

    fn wait_for_drain(&self, generation: u64) -> io::Result<()> {
        let mut state = self.lock()?;
        while state.drain_completed < generation && state.failure.is_none() {
            state = self
                .changed
                .wait(state)
                .map_err(|_| poisoned_runtime_error())?;
        }
        if let Some(failure) = &state.failure {
            return Err(failure.restore());
        }
        Ok(())
    }

    async fn wait_for_drain_async(&self, generation: u64) -> io::Result<()> {
        // Completion lives in state; the event only prompts a recheck. Signals from older
        // generations may remain stored but cannot satisfy this generation's predicate.
        loop {
            {
                let state = self.lock()?;
                if let Some(failure) = &state.failure {
                    return Err(failure.restore());
                }
                if state.drain_completed >= generation {
                    return Ok(());
                }
            }
            self.async_changed.wait().await;
        }
    }

    fn fail(&self, error: &io::Error) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state
            .failure
            .get_or_insert_with(|| StoredIoError::capture(error));
        drop(state);
        self.changed.notify_all();
        self.async_changed.set();
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, AppendWorkerState>> {
        self.state.lock().map_err(|_| poisoned_runtime_error())
    }
}

impl CacheRuntime {
    pub fn config(&self) -> &CacheConfig {
        &self.state.config
    }

    pub fn regions(&self) -> &Arc<RegionStore> {
        &self.state.regions
    }

    pub fn stats_recorder(&self) -> &Recorder {
        &self.state.metrics.stats
    }

    pub fn prepare(
        regions: Arc<RegionStore>,
        data: DataSuperblock,
        handles: DataFileHandles,
        config: CacheConfig,
        managed_memory: ManagedMemory,
        staging: AppendStaging,
    ) -> io::Result<PreparedRuntime> {
        // Recovery supplies independently validated metadata. It must still
        // match the configuration selected for this open.
        let storage = config.storage();
        if data.geometry != storage.geometry()
            || regions.region_count() != storage.region_count() as usize
            || regions.index_slot_count() != storage.index_slots()
            || regions.shard_count() != config.runtime().append_shards as usize
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "recovered layout does not match the cache configuration",
            ));
        }
        let options = config.runtime();
        let reclaim_worker_count = IoPoolTopology::reclaim(options.io_engine).max_in_flight();
        regions.configure_reclaim_workers(reclaim_worker_count)?;
        regions.set_index_activity_counters_enabled(options.stats.activity_counters);
        prepare_workers(
            regions,
            data,
            handles,
            config,
            managed_memory,
            staging,
            reclaim_worker_count,
        )
    }

    pub fn start_close(&self) {
        self.state.stop_fill_and_recovery();
        self.state.operations.start_close();
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> io::Result<u64> {
        self.put_with_l1::<true>(key, value)
    }

    pub fn put_l2(&self, key: &[u8], value: &[u8]) -> io::Result<u64> {
        self.put_with_l1::<false>(key, value)
    }

    fn put_with_l1<const ADMIT_L1: bool>(&self, key: &[u8], value: &[u8]) -> io::Result<u64> {
        validate_key(key)?;
        let record_bytes = required_record_bytes(key.len(), value.len())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))?;
        if u64::from(record_bytes) > self.data.geometry.region_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "encoded cache record exceeds one Region",
            ));
        }
        let state = &self.state;
        state.ensure_workers_running()?;
        if state.io_recovery.is_recovering() {
            return Err(state.reject_write());
        }
        let hash = hash_key(self.data.hash_seed, key);
        let shard_id = state.regions.append_shard(hash);
        let control = &state.append_controls[shard_id];
        let activity = state
            .activity_counters
            .then(|| state.metrics.activity_for_hash(hash));
        let Some(operation) = state.operations.try_enter() else {
            return Err(state.reject_write());
        };
        if let Some(fill) = &state.fill_control
            && !fill.try_admit_fill()
        {
            return Err(state.reject_write());
        }
        let staged = state.regions.try_stage_value(
            &state.staging,
            shard_id,
            hash,
            record_bytes,
            key,
            value,
        )?;
        match staged {
            RegionStageValue::Staged {
                seqno,
                previous_bytes,
                current_bytes,
                footerless_full,
            } => {
                if ADMIT_L1 {
                    state.memory.publish(hash, key, value, seqno);
                } else {
                    // Prevent an older exact-key L1 value from indefinitely
                    // shadowing the prefetched L2 record while still allowing
                    // a subsequent `get` of `seqno` to promote into L1.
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
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.puts);
                    RuntimeMetrics::add(&activity.written_bytes, value.len());
                }
                Ok(seqno)
            }
            RegionStageValue::Contended => {
                // The lock owner retains normal flush responsibility. A collision
                // is not buffer pressure and must not force a partial flush.
                drop(operation);
                Err(state.reject_write())
            }
            RegionStageValue::NeedsFlush => {
                reject_staged_write(state, control, WAKE_URGENT, operation)
            }
            RegionStageValue::NeedsRotation => {
                reject_staged_write(state, control, WAKE_ROTATE | WAKE_URGENT, operation)
            }
        }
    }

    pub fn delete(&self, key: &[u8]) -> io::Result<u64> {
        validate_key(key)?;
        let state = &self.state;
        state.ensure_workers_running()?;
        let hash = hash_key(self.data.hash_seed, key);
        let activity = state
            .activity_counters
            .then(|| state.metrics.activity_for_hash(hash));
        let Some(operation) = state.operations.try_enter() else {
            return Err(state.reject_write());
        };
        let (seqno, staged_tombstone) = match state
            .regions
            .try_delete_value(&state.staging, hash)?
        {
            DeleteOutcome::Deleted {
                seqno,
                staged_tombstone,
            } => (seqno, staged_tombstone),
            DeleteOutcome::Contended => {
                drop(operation);
                return Err(state.reject_write());
            }
            DeleteOutcome::NeedsRotation { shard_id } => {
                let control = &state.append_controls[shard_id];
                return reject_staged_write(state, control, WAKE_ROTATE | WAKE_URGENT, operation);
            }
        };
        state.memory.delete(hash, key, seqno);
        if let Some(staged) = staged_tombstone
            && ((staged.previous_entries == 0 && staged.current_entries > 0)
                || should_wake_write(
                    staged.previous_bytes,
                    staged.current_bytes,
                    state.write_flush_threshold_bytes,
                ))
        {
            state.append_controls[staged.shard_id].notify(WAKE_DATA)?;
        }
        if let Some(activity) = activity {
            RuntimeMetrics::increment(&activity.deletes);
        }
        Ok(seqno)
    }

    #[cfg(test)]
    pub fn get(&self, key: &[u8]) -> io::Result<Option<CacheRead>> {
        match self.prepare_get(key, None)? {
            PreparedGet::Complete(value) => Ok(value),
            PreparedGet::Pending(pending) => self.finish_get(pending.wait(), key),
            PreparedGet::Waiting(_) => Err(io::Error::other(
                "bounded read waiting requires the async get path",
            )),
        }
    }

    pub async fn get_async(
        &self,
        key: &[u8],
        tokio_handle: &Handle,
        guard: Option<&mut RequestGuard<'_>>,
    ) -> io::Result<Option<CacheRead>> {
        let mut prepared = self.prepare_get(key, guard)?;
        let mut retry = false;
        loop {
            let pending = match prepared {
                PreparedGet::Complete(value) => return Ok(value),
                PreparedGet::Pending(pending) => pending,
                PreparedGet::Waiting(waiting) => {
                    let wait_started = self.state.activity_counters.then(Instant::now);
                    let reserved = waiting.reserve_async(tokio_handle).await;
                    if let Some(wait_started) = wait_started {
                        self.state.metrics.record_read_wait(wait_started.elapsed());
                    }
                    let reserved =
                        reserved.inspect_err(|error| self.record_read_wait_error(error))?;
                    let Some(pending) = self.submit_reserved_get(reserved)? else {
                        return Ok(None);
                    };
                    pending
                }
            };
            let completed = pending.wait_async(tokio_handle).await;
            prepared = self.finish_or_retry(completed, key, retry)?;
            retry = true;
        }
    }

    fn record_read_wait_error(&self, error: &io::Error) {
        if !self.state.activity_counters {
            return;
        }
        if is_read_pressure(error) {
            self.state.metrics.record_read_overload();
        } else {
            RuntimeMetrics::increment(&self.state.metrics.io_failures);
        }
    }

    fn submit_reserved_get(&self, reserved: ReservedGet) -> io::Result<Option<PendingGet>> {
        let ReservedGet {
            engine,
            slot,
            desc,
            read_token,
            hash,
        } = reserved;
        let state = &self.state;
        let Some(buffer) = state.managed_memory.try_read_buffer(desc.read_len) else {
            if state.activity_counters {
                state.metrics.record_read_overload();
            }
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "L2 read could not reserve its bounded buffer after waiting",
            ));
        };
        match state
            .regions
            .submit_value_read(engine.as_ref(), slot, buffer, desc)
        {
            Ok(read) => Ok(Some(PendingGet {
                engine,
                read,
                read_token,
                hash,
            })),
            Err(_) if !state.regions.is_healthy() => {
                if state.activity_counters {
                    RuntimeMetrics::increment(&state.metrics.io_failures);
                    RuntimeMetrics::increment(&state.metrics.activity_for_hash(hash).l2_misses);
                }
                Ok(None)
            }
            Err(error) => {
                self.record_read_wait_error(&error);
                Err(error)
            }
        }
    }

    fn prepare_get(
        &self,
        key: &[u8],
        guard: Option<&mut RequestGuard<'_>>,
    ) -> io::Result<PreparedGet> {
        let state = &self.state;
        if key.len() > MAX_KEY_SIZE {
            if state.activity_counters {
                let activity = state.metrics.activity(0);
                RuntimeMetrics::increment(&activity.l1_misses);
                RuntimeMetrics::increment(&activity.l2_misses);
            }
            return Ok(PreparedGet::Complete(None));
        }
        let hash = hash_key(self.data.hash_seed, key);
        let activity = state
            .activity_counters
            .then(|| state.metrics.activity_for_hash(hash));
        if !state.regions.is_healthy() {
            if let Some(activity) = activity {
                RuntimeMetrics::increment(&activity.l1_misses);
                RuntimeMetrics::increment(&activity.l2_misses);
            }
            return Ok(PreparedGet::Complete(None));
        }
        // This health observation is the read's availability linearization
        // point. A later one-way transition to miss-only does not invalidate a
        // value that was already resident here.
        let read_token = match state.memory.lookup(hash, key) {
            MemoryLookup::Hit(value) => {
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l1_hits);
                    RuntimeMetrics::add(&activity.served_bytes, value.len());
                }
                return Ok(PreparedGet::Complete(Some(CacheRead::L1(value))));
            }
            MemoryLookup::Miss(token) => {
                if let Some(guard) = guard {
                    guard.enter_l2();
                }
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l1_misses);
                }
                token
            }
        };
        let shard_id = state.regions.append_shard(hash);
        enum VolatileCopy {
            Empty { seqno: u64 },
            Buffered(RegionValue),
        }
        // Keep the volatile slot reader guard strictly bounded to copying out
        // the value bytes; run L1 promotion (shard lock + eviction scan) after
        // `lookup_volatile` returns so slow promotion cannot block slot drain.
        match state
            .staging
            .lookup_volatile(shard_id, hash, key, |value, seqno| {
                if value.is_empty() {
                    return Some(VolatileCopy::Empty { seqno });
                }
                let mut lease = state.managed_memory.try_read_buffer(value.len())?;
                // SAFETY: `lease` is exclusively owned and its capacity is rounded
                // up to `BUFFER_ALIGNMENT >= value.len()`.
                unsafe {
                    lease
                        .as_mut_ptr()
                        .copy_from_nonoverlapping(value.as_ptr(), value.len());
                }
                let initialized = lease.mark_initialized(value.len());
                debug_assert!(initialized);
                Some(VolatileCopy::Buffered(RegionValue::from_volatile_buffer(
                    lease,
                    value.len(),
                    seqno,
                )))
            }) {
            VolatileLookup::Hit(Some(copied)) => {
                let (read, promoted) = match copied {
                    VolatileCopy::Empty { seqno } => {
                        if let Some(promoted) =
                            state.memory.promote(read_token, hash, key, &[], seqno)
                        {
                            (CacheRead::PromotedL2(promoted), true)
                        } else {
                            (CacheRead::VolatileL2(Box::default()), false)
                        }
                    }
                    VolatileCopy::Buffered(region_value) => {
                        let seqno = region_value.seqno();
                        if let Some(promoted) =
                            state
                                .memory
                                .promote(read_token, hash, key, region_value.value(), seqno)
                        {
                            drop(region_value);
                            (CacheRead::PromotedL2(promoted), true)
                        } else {
                            (CacheRead::L2(region_value), false)
                        }
                    }
                };
                if let Some(activity) = activity {
                    if promoted {
                        RuntimeMetrics::increment(&activity.l1_promotions);
                    }
                    RuntimeMetrics::increment(&activity.l2_hits);
                    RuntimeMetrics::add(&activity.served_bytes, read.value().len());
                }
                return Ok(PreparedGet::Complete(Some(read)));
            }
            VolatileLookup::Hit(None) => {
                if !state.read_wait_timeout.is_zero() {
                    if state.activity_counters {
                        state.metrics.record_read_overload();
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "L2 volatile read could not reserve its bounded buffer",
                    ));
                }
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_misses);
                    RuntimeMetrics::increment(&activity.l2_read_memory_misses);
                }
                return Ok(PreparedGet::Complete(None));
            }
            VolatileLookup::Deleted => {
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_misses);
                }
                return Ok(PreparedGet::Complete(None));
            }
            VolatileLookup::Miss => {}
        }
        self.prepare_l2(hash, read_token, false)
    }

    fn prepare_l2(
        &self,
        hash: u64,
        read_token: MemoryReadToken,
        retry: bool,
    ) -> io::Result<PreparedGet> {
        let state = &self.state;
        let activity = state
            .activity_counters
            .then(|| state.metrics.activity_for_hash(hash));
        let Some(candidate) = state.regions.begin_point_read(hash) else {
            if let Some(activity) = activity {
                RuntimeMetrics::increment(&activity.l2_misses);
            }
            return Ok(PreparedGet::Complete(None));
        };
        let desc = match describe_read(
            self.data.geometry,
            hash,
            candidate,
            state.align_reads_for_direct_io,
        ) {
            Ok(desc) => desc,
            Err(error) => {
                state
                    .regions
                    .enter_miss_only_with_error("record_read_descriptor_invalid", &error);
                if state.activity_counters {
                    RuntimeMetrics::increment(&state.metrics.io_failures);
                }
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_misses);
                }
                return Ok(PreparedGet::Complete(None));
            }
        };
        let (engine, slot) = match state.try_reserve_read(hash) {
            Ok(reservation) => reservation,
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    && !state.read_wait_timeout.is_zero() =>
            {
                if retry {
                    self.record_read_wait_error(&error);
                    return Err(error);
                }
                let waiting = state
                    .try_queue_read(hash, desc, read_token)
                    .inspect_err(|_| {
                        if state.activity_counters {
                            state.metrics.record_read_overload();
                        }
                    })?;
                return Ok(PreparedGet::Waiting(waiting));
            }
            Err(error) if is_read_pressure(&error) => {
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_misses);
                    RuntimeMetrics::increment(&activity.l2_read_busy_misses);
                }
                return Ok(PreparedGet::Complete(None));
            }
            Err(error) => {
                state
                    .regions
                    .enter_miss_only_with_error("read_engine_reservation_failed", &error);
                if state.activity_counters {
                    RuntimeMetrics::increment(&state.metrics.io_failures);
                }
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_misses);
                }
                return Ok(PreparedGet::Complete(None));
            }
        };
        let Some(buffer) = state.managed_memory.try_read_buffer(desc.read_len) else {
            if !state.read_wait_timeout.is_zero() {
                if state.activity_counters {
                    state.metrics.record_read_overload();
                }
                return Err(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "L2 read could not reserve its bounded buffer",
                ));
            }
            if let Some(activity) = activity {
                RuntimeMetrics::increment(&activity.l2_misses);
                RuntimeMetrics::increment(&activity.l2_read_memory_misses);
            }
            return Ok(PreparedGet::Complete(None));
        };
        match state
            .regions
            .submit_value_read(engine.as_ref(), slot, buffer, desc)
        {
            Ok(read) => Ok(PreparedGet::Pending(PendingGet {
                engine,
                read,
                read_token,
                hash,
            })),
            // MissOnly is a cache availability state, not an application data
            // error. The operation that trips the one-way health latch and all
            // later reads therefore fail open as cache misses. Resource
            // overload remains explicit while the regions is still healthy.
            Err(_) if !state.regions.is_healthy() => {
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&state.metrics.io_failures);
                    RuntimeMetrics::increment(&activity.l2_misses);
                }
                Ok(PreparedGet::Complete(None))
            }
            Err(error) if is_read_pressure(&error) => {
                if !state.read_wait_timeout.is_zero() {
                    if state.activity_counters {
                        state.metrics.record_read_overload();
                    }
                    return Err(error);
                }
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_misses);
                    RuntimeMetrics::increment(&activity.l2_read_busy_misses);
                }
                Ok(PreparedGet::Complete(None))
            }
            Err(error) => {
                if state.activity_counters {
                    RuntimeMetrics::increment(&state.metrics.io_failures);
                }
                Err(error)
            }
        }
    }

    #[cfg(test)]
    fn finish_get(&self, mut completed: CompletedGet, key: &[u8]) -> io::Result<Option<CacheRead>> {
        let mut retry = false;
        loop {
            match self.finish_or_retry(completed, key, retry)? {
                PreparedGet::Complete(value) => return Ok(value),
                PreparedGet::Pending(pending) => completed = pending.wait(),
                PreparedGet::Waiting(_) => unreachable!("a retry cannot queue again"),
            }
            retry = true;
        }
    }

    fn finish_or_retry(
        &self,
        completed: CompletedGet,
        key: &[u8],
        retry: bool,
    ) -> io::Result<PreparedGet> {
        let state = &self.state;
        let CompletedGet {
            read,
            read_token,
            hash,
        } = completed;
        let activity = state
            .activity_counters
            .then(|| state.metrics.activity_for_hash(hash));
        let previous = ReadCandidate {
            entry: read.desc.entry,
            region_generation: read.desc.region_generation,
        };
        let result = state.regions.finish_value_read(read, key);
        match result {
            Err(_) if !state.regions.is_healthy() => {
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&state.metrics.io_failures);
                    RuntimeMetrics::increment(&activity.l2_misses);
                }
                Ok(PreparedGet::Complete(None))
            }
            Ok(Some(value)) => {
                let promoted =
                    state
                        .memory
                        .promote(read_token, hash, key, value.value(), value.seqno());
                let read = if let Some(promoted) = promoted {
                    if let Some(activity) = activity {
                        RuntimeMetrics::increment(&activity.l1_promotions);
                    }
                    CacheRead::PromotedL2(promoted)
                } else {
                    CacheRead::L2(value)
                };
                // Promotion may select a newer resident value of a different
                // size. Count the payload that the caller actually receives.
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_hits);
                    RuntimeMetrics::add(&activity.served_bytes, read.value().len());
                }
                Ok(PreparedGet::Complete(Some(read)))
            }
            // Only a rejected candidate from a recycled Region can justify a
            // second physical read. Its buffer has been released. Use a fresh
            // mapping without restarting the admission timeout or L1 metrics.
            Ok(None) if !retry && state.regions.should_retry_read(previous) => {
                self.prepare_l2(hash, read_token, true)
            }
            Ok(None) => {
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_misses);
                }
                Ok(PreparedGet::Complete(None))
            }
            Err(error) if is_read_pressure(&error) => {
                if !state.read_wait_timeout.is_zero() {
                    self.record_read_wait_error(&error);
                    return Err(error);
                }
                if let Some(activity) = activity {
                    RuntimeMetrics::increment(&activity.l2_misses);
                    RuntimeMetrics::increment(&activity.l2_read_busy_misses);
                }
                Ok(PreparedGet::Complete(None))
            }
            Err(error) => {
                if state.activity_counters {
                    RuntimeMetrics::increment(&state.metrics.io_failures);
                }
                Err(error)
            }
        }
    }

    /// Waits for accepted writes and index publication without syncing the data file.
    #[cfg(test)]
    pub fn drain(&self) -> io::Result<()> {
        let state = &self.state;
        let operations = state.operations.begin_drain()?;
        operations.wait()?;
        let _draining = LifecycleDrainingGuard::enter(&state.metrics.lifecycle, &state.operations);
        drain_shards(state)
    }

    pub async fn drain_async(&self) -> io::Result<()> {
        let state = &self.state;
        let operations = state.operations.begin_drain()?;
        operations.wait_async().await;
        let _draining = LifecycleDrainingGuard::enter(&state.metrics.lifecycle, &state.operations);
        drain_shards_async(state).await
    }

    pub fn io_pressure(&self) -> IoPressureSnapshot {
        let state = &self.state;
        IoPressureSnapshot {
            read: pool_pressure(&state.read_engines),
            write: pool_pressure(&state.write_engines),
            reclaim: pool_pressure(&state.reclaim_engines),
            read_waiters: state.read_waiters.as_ref().map_or(0, |queue| {
                state
                    .read_wait_capacity
                    .saturating_sub(queue.available_permits())
            }),
            read_wait_capacity: state.read_wait_capacity,
            background_io_yield_at_reads: state.background_io_yield_at_reads,
            flush_deferrals: state.flush_deferrals.load(Ordering::Relaxed),
            reclaim_deferrals: state.reclaim_deferrals.load(Ordering::Relaxed),
        }
    }

    pub fn detailed_snapshot(&self) -> io::Result<DetailedCacheSnapshot> {
        let state = &self.state;
        Ok(DetailedCacheSnapshot {
            summary: self.snapshot(),
            write_buffer_rejections: state
                .metrics
                .write_buffer_rejections
                .load(Ordering::Relaxed),
            l1: state.memory.detailed_snapshot()?,
            index: state.regions.index_snapshot()?,
            region: state.regions.region_snapshot()?,
        })
    }

    pub fn snapshot(&self) -> CacheSnapshot {
        let state = &self.state;
        let mut snapshot = state.metrics.snapshot(
            state.regions.is_healthy(),
            state.activity_counters,
            state.managed_memory.snapshot(),
            state.memory.metrics_snapshot(),
        );
        if snapshot.health == CacheHealth::Running && state.io_recovery.is_recovering() {
            snapshot.health = CacheHealth::Recovering;
        }
        if let Some(fill) = &state.fill_control {
            snapshot.fill_control = fill.snapshot();
        }
        snapshot.io = aggregate_io_stats(
            &state.read_engines,
            &state.write_engines,
            &state.reclaim_engines,
        );
        snapshot
    }

    /// Fences admission, drains all workers, and shuts down the I/O engine.
    /// Returns [`ShutdownDisposition::UnfencedWrite`] when the session must
    /// retain the data lock for process lifetime because an issued write or flush
    /// could not be fenced.
    pub fn shutdown(&self, seal_active_footers: bool) -> io::Result<ShutdownDisposition> {
        self.start_close();
        self.state.operations.wait_quiescent()?;
        let _ = self.state.metrics.lifecycle.compare_exchange(
            LIFECYCLE_RUNNING,
            LIFECYCLE_DRAINING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        let workers = self
            .workers
            .lock()
            .map_err(|_| poisoned_runtime_error())?
            .take()
            .ok_or_else(closed_runtime_error)?;
        stop_workers(workers, seal_active_footers)
    }

    #[cfg(test)]
    pub fn reserve_read_slot_for_test(&self) -> ReadSlot {
        self.state
            .try_reserve_read(0)
            .map(|(_, slot)| slot)
            .expect("test read slot is available")
    }

    #[cfg(test)]
    pub fn poison_append_worker_for_test(&self, shard_id: usize) {
        let shard = self
            .state
            .append_controls
            .get(shard_id)
            .expect("test shard exists");
        let result = panic::catch_unwind(AssertUnwindSafe(|| {
            let _state = shard.state.lock().unwrap();
            panic!("poison shard gate");
        }));
        assert!(result.is_err());
    }
}

fn aggregate_io_stats(
    read_engines: &[Arc<IoEngine>],
    write_engines: &[Arc<IoEngine>],
    reclaim_engines: &[Arc<IoEngine>],
) -> CacheIoSnapshot {
    let mut aggregate = CacheIoSnapshot::default();
    for (engine_index, engine) in read_engines.iter().chain(write_engines).enumerate() {
        let snapshot = engine.stats();
        if engine_index < read_engines.len() {
            add_io_direction(&mut aggregate.read, snapshot.requests);
        } else {
            add_io_direction(&mut aggregate.write, snapshot.requests);
        }
        // File-set clones intentionally share one path counter. Read it once
        // rather than multiplying the same totals by the number of workers.
        if engine_index == 0 {
            aggregate.read.buffered = snapshot.file_io.read.buffered;
            aggregate.read.direct = snapshot.file_io.read.direct;
            aggregate.write.buffered = snapshot.file_io.write.buffered;
            aggregate.write.direct = snapshot.file_io.write.direct;
        }
    }
    for engine in reclaim_engines {
        add_io_direction(&mut aggregate.read, engine.stats().requests);
    }
    aggregate
}

fn add_io_direction(aggregate: &mut CacheIoDirectionSnapshot, snapshot: CacheIoDirectionSnapshot) {
    aggregate.requests_submitted = aggregate
        .requests_submitted
        .saturating_add(snapshot.requests_submitted);
    aggregate.requests_succeeded = aggregate
        .requests_succeeded
        .saturating_add(snapshot.requests_succeeded);
    aggregate.requests_cancelled = aggregate
        .requests_cancelled
        .saturating_add(snapshot.requests_cancelled);
    aggregate.requests_failed = aggregate
        .requests_failed
        .saturating_add(snapshot.requests_failed);
    aggregate.requests_in_flight = aggregate
        .requests_in_flight
        .saturating_add(snapshot.requests_in_flight);
    aggregate.requests_in_flight_peak = aggregate
        .requests_in_flight_peak
        .saturating_add(snapshot.requests_in_flight_peak);
    aggregate.slot_wait_ns = aggregate.slot_wait_ns.saturating_add(snapshot.slot_wait_ns);
    aggregate.request_time_ns = aggregate
        .request_time_ns
        .saturating_add(snapshot.request_time_ns);
}

fn spawn_paused_worker(
    activation: &Arc<OnceLock<bool>>,
    name: String,
    work: impl FnOnce() -> io::Result<()> + Send + 'static,
) -> io::Result<JoinHandle<io::Result<()>>> {
    let activation = Arc::clone(activation);
    thread::Builder::new()
        .name(name)
        .stack_size(CACHE_THREAD_STACK_BYTES)
        .spawn(move || if *activation.wait() { work() } else { Ok(()) })
}

fn prepare_workers(
    regions: Arc<RegionStore>,
    data: DataSuperblock,
    handles: DataFileHandles,
    config: CacheConfig,
    managed_memory: ManagedMemory,
    staging: AppendStaging,
    reclaim_worker_count: usize,
) -> io::Result<PreparedRuntime> {
    let shard_count = regions.shard_count();
    let options = config.runtime();
    let l1_entry_capacity = config.l1_entry_capacity();
    let metrics = Arc::new(RuntimeMetrics::new(
        regions.shard_count(),
        options.stats,
        config.storage().peak_disk_bytes(),
    )?);
    let operations = Arc::new(MutationGate::new());
    let managed_memory = Arc::new(managed_memory);
    let staging = Arc::new(staging);
    let region_bytes = staging.chunk_bytes();
    let memory = Arc::new(MemoryStore::for_runtime(options, l1_entry_capacity)?);
    let reclaim_buffer_bytes = region_bytes.min(RECLAIM_BUFFER_MAX_BYTES);
    let mut reclaim_buffers = Vec::new();
    reclaim_buffers
        .try_reserve_exact(reclaim_worker_count)
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "cannot allocate Region reclaim buffer owners",
            )
        })?;
    for _ in 0..reclaim_worker_count {
        reclaim_buffers.push(
            managed_memory
                .try_read_buffer(reclaim_buffer_bytes)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "cannot allocate a fixed Region reclaim buffer",
                    )
                })?,
        );
    }
    let reclaim_handles = handles.try_clone()?;
    let write_handles = handles.try_clone()?;
    let read_wait_timeout = read_io_wait_timeout(options);
    let read_wait_enabled = !read_wait_timeout.is_zero();
    let read_engines = build_engine_pool(
        handles,
        options,
        IoPoolTopology::read(options.io_engine),
        read_wait_enabled,
    )?;
    let read_waiters =
        read_wait_enabled.then(|| Arc::new(Semaphore::new(read_io_wait_capacity(options))));
    let write_engines = build_engine_pool(
        write_handles,
        options,
        IoPoolTopology::write(options.io_engine),
        false,
    )?;
    let reclaim_engines = build_engine_pool(
        reclaim_handles,
        options,
        IoPoolTopology::reclaim(options.io_engine),
        false,
    )?;
    for (engines, role) in [
        (&read_engines, IoRole::Read),
        (&write_engines, IoRole::Write),
        (&reclaim_engines, IoRole::Reclaim),
    ] {
        for engine in engines.iter() {
            if let Some(timing) = metrics.stats.io_timing(role) {
                engine.set_latency_recorder(timing);
            }
        }
    }
    let mut append_controls = Vec::new();
    append_controls
        .try_reserve_exact(shard_count)
        .map_err(|_| {
            io::Error::new(io::ErrorKind::OutOfMemory, "cannot allocate shard controls")
        })?;
    append_controls.resize_with(shard_count, || Arc::new(AppendWorkerControl::new()));
    for (shard_id, control) in append_controls.iter().enumerate() {
        let control = Arc::clone(control);
        staging.set_spare_ready_notifier(
            shard_id,
            Arc::new(move || {
                let _ = control.notify(WAKE_ROTATE);
            }),
        );
    }
    let fill_control = FillController::new(
        options.fill_control,
        shard_count + reclaim_worker_count,
        data.geometry.region_size,
    )?;
    let state = Arc::new(RuntimeState {
        regions,
        read_engines,
        read_lane_cursor: AtomicUsize::new(0),
        read_waiters,
        read_wait_capacity: read_io_wait_capacity(options),
        background_io_yield_at_reads: options.background_io_yield_at_reads,
        flush_deferrals: AtomicU64::new(0),
        reclaim_deferrals: AtomicU64::new(0),
        read_wait_timeout,
        write_engines,
        reclaim_engines,
        reclaim_control: ReclaimControl::new(),
        reclaim_io_timeout: options.reclaim_io_timeout,
        reclaim_buffer_bytes,
        write_rate: WriteRateTracker::new(),
        io_recovery: IoRecovery::new(options.io_recovery_timeout),
        fill_control,
        managed_memory,
        metrics,
        memory,
        staging,
        operations,
        append_controls: append_controls.into_boxed_slice(),
        write_flush_threshold_bytes: options.write_flush_threshold_bytes,
        align_reads_for_direct_io: options.io_mode == IoMode::Direct,
        activity_counters: options.stats.activity_counters,
        config,
        #[cfg(test)]
        after_io_snapshot: Mutex::new(None),
    });
    // Inspect the recovered queue before workers can contend with foreground
    // mutations. Fresh caches have no sealed Regions and need no wakeup.
    if state.regions.reclaim_needed()? {
        state.reclaim_control.notify()?;
    }
    let mut reclaim_workers = Vec::new();
    reclaim_workers
        .try_reserve_exact(reclaim_worker_count)
        .map_err(|_| {
            io::Error::new(io::ErrorKind::OutOfMemory, "cannot allocate worker handles")
        })?;
    let mut append_workers = Vec::new();
    append_workers.try_reserve_exact(shard_count).map_err(|_| {
        io::Error::new(io::ErrorKind::OutOfMemory, "cannot allocate worker handles")
    })?;
    let mut prepared = PreparedRuntime {
        data,
        workers: Some(RuntimeWorkers {
            state,
            append_workers,
            reclaim_workers,
        }),
        activation: Arc::new(OnceLock::new()),
    };
    let workers = prepared.workers.as_mut().expect("prepared workers");
    for shard_id in 0..shard_count {
        let state = Arc::clone(&workers.state);
        workers.append_workers.push(spawn_paused_worker(
            &prepared.activation,
            format!("cache2-shard-{shard_id}"),
            move || append_worker(state, shard_id),
        )?);
    }
    for (worker_id, buffer) in reclaim_buffers.into_iter().enumerate() {
        let state = Arc::clone(&workers.state);
        workers.reclaim_workers.push(spawn_paused_worker(
            &prepared.activation,
            format!("cache2-reclaim-{worker_id}"),
            move || reclaim_worker(state, buffer, worker_id),
        )?);
    }
    Ok(prepared)
}

fn build_engine_pool(
    handles: DataFileHandles,
    options: &RuntimeOptions,
    topology: IoPoolTopology,
    read_wait_enabled: bool,
) -> io::Result<Box<[Arc<IoEngine>]>> {
    let mut source = Some(handles);
    let engine_count = topology.engine_count();
    let mut engines = Vec::new();
    engines
        .try_reserve_exact(engine_count)
        .map_err(|_| io::Error::new(io::ErrorKind::OutOfMemory, "cannot allocate I/O workers"))?;
    for engine in 0..engine_count {
        let worker_handles = if engine + 1 == engine_count {
            source.take().expect("last I/O worker owns file set")
        } else {
            source.as_ref().expect("I/O file set exists").try_clone()?
        };
        engines.push(build_file_engine(
            worker_handles,
            topology.engine_config(engine),
            options.stats.activity_counters,
            read_wait_enabled,
        )?);
    }
    Ok(engines.into_boxed_slice())
}

fn append_worker(state: Arc<RuntimeState>, shard_id: usize) -> io::Result<()> {
    let control = Arc::clone(&state.append_controls[shard_id]);
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        append_worker_result(&state, shard_id, &control)
    }));
    let error = match result {
        Ok(Ok(())) => return Ok(()),
        Ok(Err(error)) => error,
        Err(_) => io::Error::other("shard worker panicked"),
    };
    if state.activity_counters {
        RuntimeMetrics::increment(&state.metrics.io_failures);
    }
    let first_failure = state
        .metrics
        .lifecycle
        .swap(LIFECYCLE_FAILED, Ordering::AcqRel)
        != LIFECYCLE_FAILED;
    if first_failure {
        log::error!(
            target: "cache2::health",
            event = "cache_append_worker_failed",
            shard_id,
            error:% = error;
            "cache shard worker failed"
        );
    }
    state.regions.enter_miss_only();
    state.stop_fill_and_recovery();
    control.fail(&error);
    for shard in &state.append_controls {
        if !Arc::ptr_eq(shard, &control) {
            shard.fail(&error);
        }
    }
    Err(error)
}

fn reclaim_worker(
    state: Arc<RuntimeState>,
    buffer: BufferLease,
    worker_id: usize,
) -> io::Result<()> {
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        reclaim_worker_result(&state, buffer, worker_id)
    }));
    let error = match result {
        Ok(Ok(())) => return Ok(()),
        Ok(Err(error)) => error,
        Err(_) => io::Error::other("Region reclaim worker panicked"),
    };
    if state.activity_counters {
        RuntimeMetrics::increment(&state.metrics.io_failures);
    }
    state
        .metrics
        .lifecycle
        .store(LIFECYCLE_FAILED, Ordering::Release);
    state.regions.enter_miss_only();
    state.stop_fill_and_recovery();
    log::error!(
        target: "cache2::health",
        event = "cache_reclaim_worker_failed",
        worker_id,
        error:% = error;
        "cache Region reclaim worker failed"
    );
    for shard in &state.append_controls {
        shard.fail(&error);
    }
    Err(error)
}

fn reclaim_read_aligned(
    state: &RuntimeState,
    engine: &IoEngine,
    buffer: BufferLease,
    absolute: u64,
    len: usize,
) -> io::Result<BufferLease> {
    let mut attempt = state.background_io_attempt();
    let io_buffer = match IoBuffer::for_read(buffer, len) {
        Ok(buffer) => buffer,
        Err(error) => return Err(error.error),
    };
    let request = submit_background_io(
        engine,
        IoOperation::read(io_buffer, absolute),
        state.reclaim_io_timeout,
        &mut attempt,
    )
    .map_err(|error| error.into_lease().0)?;
    let completion = request
        .wait_background(engine, &mut attempt)
        .map_err(|error| error.into_lease().0)?;
    let (result, returned) = completion.into_lease();
    let transferred = result?;
    let returned = returned.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "reclaim completion lost its buffer",
        )
    })?;
    if transferred != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "reclaim Region read was short",
        ));
    }
    attempt.finish();
    Ok(returned)
}

/// Paces ahead-reclaim inter-read intervals strictly outside any
/// `BackgroundIoAttempt`. Returns `Ok(())` immediately (0 ms sleep) when free
/// capacity is at or below `low_watermark` or shutdown has started.
fn maybe_pace_reclaim(
    state: &RuntimeState,
    read_bytes: u64,
    observed_generation: &mut u64,
) -> io::Result<()> {
    if state.reclaim_control.is_stopped()? || state.regions.is_reclaim_urgent()? {
        return Ok(());
    }
    let mut delay = state.write_rate.pace_delay(read_bytes);
    if delay < AHEAD_PACE_MAX_DELAY && state.yield_to_reads() {
        state.reclaim_deferrals.fetch_add(1, Ordering::Relaxed);
        delay = AHEAD_PACE_MAX_DELAY;
    }
    let _ = state
        .reclaim_control
        .wait_paced(delay, observed_generation)?;
    Ok(())
}

const MAX_RECLAIM_HOT_CANDIDATES: usize = 4096;
const HOT_CANDIDATE_RETAINED_CAPACITY: usize = 1024;

struct CoalescedHotSpan {
    aligned_start: u64,
    aligned_end: u64,
    count: usize,
}

// Form one read at a time so a successful reinsert in an earlier span
// reduces the budget used to select the next one.
fn next_hot_span(
    candidates: &[HotReclaimCandidate],
    data_end_offset: u64,
    max_span_bytes: usize,
    budget: u64,
) -> Option<CoalescedHotSpan> {
    let mut span: Option<CoalescedHotSpan> = None;
    let align = DIRECT_IO_ALIGNMENT as u64;
    for candidate in candidates {
        let location = candidate.location;
        let start = u64::from(location.offset());
        let end = (start + u64::from(location.record_len())).min(data_end_offset);
        let aligned_start = start & !(align - 1);
        let aligned_end = end.div_ceil(align) * align;
        // Footer lengths are rounded up. Only the class minimum can rule
        // out a rewrite. Keep validating records already covered by this read.
        if u64::from(location.record_len()) > budget
            && u64::from(location.index_size_class_min_len()) > budget
            && span
                .as_ref()
                .is_none_or(|span| aligned_end > span.aligned_end)
        {
            break;
        }
        if let Some(span) = &mut span {
            if aligned_start > span.aligned_end + HOT_COALESCE_MAX_GAP
                || aligned_end - span.aligned_start > max_span_bytes as u64
            {
                break;
            }
            span.aligned_end = span.aligned_end.max(aligned_end);
            span.count += 1;
        } else {
            span = Some(CoalescedHotSpan {
                aligned_start,
                aligned_end,
                count: 1,
            });
        }
    }
    span
}

fn reclaim_worker_result(
    state: &RuntimeState,
    mut buffer: BufferLease,
    worker_id: usize,
) -> io::Result<()> {
    let engine = &state.reclaim_engines[route_hash(worker_id as u64, state.reclaim_engines.len())];
    let mut observed_generation = 0_u64;
    let mut touched_shards = vec![false; state.append_controls.len()];
    let mut drain_requests = Vec::with_capacity(state.append_controls.len());
    let buffer_capacity = state.reclaim_buffer_bytes;
    let align = DIRECT_IO_ALIGNMENT as u64;
    let mut hot_candidates: Vec<HotReclaimCandidate> = Vec::new();
    while state.reclaim_control.wait(&mut observed_generation)? {
        loop {
            // Finish an already-started victim, but do not begin another once
            // shutdown has asked the worker to stop. A large clean-reserve
            // deficit must not turn close into a multi-Region reclaim pass.
            if state.reclaim_control.is_stopped()? {
                return Ok(());
            }
            let Some(receipt) = state.regions.begin_reclaim()? else {
                break;
            };
            touched_shards.fill(false);
            let budget = state.regions.reinsert_budget()?;
            let preserve_hot = budget != ReinsertBudget::Disabled
                && !state
                    .fill_control
                    .as_ref()
                    .is_some_and(|fill| fill.suppress_reinsertion());
            let reinsert_operation = if preserve_hot {
                state.operations.try_enter()
            } else {
                None
            };
            let effective_budget = if reinsert_operation.is_some() {
                budget
            } else {
                ReinsertBudget::Disabled
            };

            let stats = if receipt.used_offset == 0 {
                if receipt.physical_record_count != 0 || receipt.footer_len != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "empty sealed Region has non-zero records or footer",
                    ));
                }
                RegionReclaimStats::default()
            } else if receipt.footer_len == 0 {
                // Single-record footerless full Region: read only 4 KiB header.
                let region_abs = state.regions.reclaim_absolute(receipt)?;
                let read_len = DIRECT_IO_ALIGNMENT.min(receipt.used_offset as usize);
                buffer =
                    reclaim_read_aligned(state, engine.as_ref(), buffer, region_abs, read_len)?;
                let header_bytes = buffer.prepared(read_len).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "reclaim footerless header buffer is not initialized",
                    )
                })?;
                state.regions.reclaim_single_footerless_header(
                    receipt,
                    header_bytes,
                    effective_budget,
                )?
            } else {
                let (footer_stats, returned_buffer) = reclaim_footer_region(
                    state,
                    engine.as_ref(),
                    buffer,
                    buffer_capacity,
                    align,
                    receipt,
                    &mut touched_shards,
                    effective_budget,
                    &mut hot_candidates,
                    &mut observed_generation,
                )?;
                buffer = returned_buffer;
                hot_candidates.clear();
                if hot_candidates.capacity() > HOT_CANDIDATE_RETAINED_CAPACITY {
                    hot_candidates.shrink_to(HOT_CANDIDATE_RETAINED_CAPACITY);
                }
                footer_stats
            };

            let mut touched_shard_count = 0_usize;
            if stats.reinsert_records != 0 {
                drain_requests.clear();
                for (shard_id, &touched) in touched_shards.iter().enumerate() {
                    if touched {
                        touched_shard_count += 1;
                        let generation = state.append_controls[shard_id].request_drain()?;
                        drain_requests.push((shard_id, generation));
                    }
                }
                for &(shard_id, generation) in &drain_requests {
                    state.append_controls[shard_id].wait_for_drain(generation)?;
                }
            }
            state.regions.complete_reclaim(receipt)?;
            drop(reinsert_operation);
            if state.activity_counters {
                state.metrics.record_reclaim(stats);
            }
            log::debug!(
                target: "cache2::reclaim",
                event = "cache_region_reclaimed",
                worker_id,
                region_id = receipt.region_id,
                reinsert_shards = touched_shard_count,
                preserve_hot,
                bytes = stats.bytes_read,
                records_scanned = stats.records_scanned,
                records_removed = stats.records_removed,
                reinsert_records = stats.reinsert_records,
                reinsert_bytes = stats.reinsert_bytes,
                reinsert_skipped = stats.reinsert_skipped,
                reinsert_budget_skipped = stats.reinsert_budget_skipped,
                reinsert_budget_filtered = stats.reinsert_budget_filtered;
                "cache Region reclaimed"
            );
            for shard in &state.append_controls {
                shard.notify_if_running(WAKE_ROTATE)?;
            }
            // Pace between consecutive Regions when operating inside the ahead cushion.
            maybe_pace_reclaim(state, stats.bytes_read, &mut observed_generation)?;
        }
    }
    Ok(())
}

fn stage_hot_reinsert(
    state: &RuntimeState,
    record: RegionReinsertRecord<'_>,
    touched_shards: &mut [bool],
) -> io::Result<ReinsertStageOutcome> {
    let (canonical_shard, outcome) = state.regions.try_stage_reinsert(&state.staging, record)?;
    match outcome {
        RegionStageReinsert::Value(RegionStageValue::Staged {
            previous_bytes,
            current_bytes,
            footerless_full,
            ..
        }) => {
            touched_shards[canonical_shard] = true;
            if footerless_full {
                state.append_controls[canonical_shard]
                    .notify_if_running(WAKE_ROTATE | WAKE_DATA)?;
            } else if should_wake_write(
                previous_bytes,
                current_bytes,
                state.write_flush_threshold_bytes,
            ) {
                state.append_controls[canonical_shard].notify_if_running(WAKE_DATA)?;
            }
            Ok(ReinsertStageOutcome::Staged)
        }
        RegionStageReinsert::SkippedStale { index_removed } => {
            Ok(ReinsertStageOutcome::SkippedStale { index_removed })
        }
        RegionStageReinsert::Value(RegionStageValue::NeedsFlush) => {
            state.append_controls[canonical_shard].notify_if_running(WAKE_URGENT)?;
            Ok(ReinsertStageOutcome::RejectedPressure)
        }
        RegionStageReinsert::Value(RegionStageValue::NeedsRotation) => {
            state.append_controls[canonical_shard].notify_if_running(WAKE_ROTATE | WAKE_URGENT)?;
            Ok(ReinsertStageOutcome::RejectedPressure)
        }
        RegionStageReinsert::Value(RegionStageValue::Contended) => {
            Ok(ReinsertStageOutcome::RejectedPressure)
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "footer-driven reclaim coordinates buffer, budget, hot candidates, and pacing state"
)]
fn reclaim_footer_region(
    state: &RuntimeState,
    engine: &IoEngine,
    mut buffer: BufferLease,
    buffer_capacity: usize,
    align: u64,
    receipt: RegionReclaimReceipt,
    touched_shards: &mut [bool],
    budget: ReinsertBudget,
    hot_candidates: &mut Vec<HotReclaimCandidate>,
    observed_generation: &mut u64,
) -> io::Result<(RegionReclaimStats, BufferLease)> {
    hot_candidates.clear();
    let footer_len = u64::from(receipt.footer_len);
    if !receipt.used_offset.is_multiple_of(align)
        || footer_len < FOOTER_TRAILER_SIZE as u64
        || footer_len > receipt.used_offset
        || !(footer_len - FOOTER_TRAILER_SIZE as u64).is_multiple_of(FOOTER_ENTRY_SIZE as u64)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "reclaim receipt carries invalid footer length or alignment",
        ));
    }
    let max_hot_candidates = if budget == ReinsertBudget::Disabled {
        0
    } else {
        MAX_RECLAIM_HOT_CANDIDATES
    };
    let region_abs = state.regions.reclaim_absolute(receipt)?;
    let footer_start = receipt.used_offset - footer_len;
    let aligned_footer_start = footer_start & !(align - 1);
    let aligned_footer_len = usize::try_from(receipt.used_offset - aligned_footer_start)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "footer length overflow"))?;
    let mut stats = RegionReclaimStats::default();

    let (trailer, total_live) = if aligned_footer_len <= buffer_capacity {
        // Common path: single aligned read for the complete footer tail.
        buffer = reclaim_read_aligned(
            state,
            engine,
            buffer,
            region_abs + aligned_footer_start,
            aligned_footer_len,
        )?;
        stats.bytes_read = stats.bytes_read.saturating_add(aligned_footer_len as u64);
        let raw = buffer.prepared(aligned_footer_len).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim footer buffer is not initialized",
            )
        })?;
        let slice_start = (footer_start - aligned_footer_start) as usize;
        let footer_slice = &raw[slice_start..];
        let entries_len = (footer_len as usize) - FOOTER_TRAILER_SIZE;
        let (entries_bytes, trailer_bytes) = footer_slice.split_at(entries_len);
        let trailer = FooterTrailer::decode(trailer_bytes).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim footer trailer failed validation",
            )
        })?;
        if trailer.region_generation != receipt.created_seqno
            || u64::from(trailer.footer_start_offset) != footer_start
            || trailer.entry_count as usize * FOOTER_ENTRY_SIZE != entries_len
            || u64::from(trailer.physical_record_count) != receipt.physical_record_count
            || crc32c(&[entries_bytes]) != trailer.entries_crc32c
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim footer trailer metadata or entries CRC mismatch",
            ));
        }
        let total_live = state.regions.reclaim_prepare_footer_entries(
            receipt,
            entries_bytes,
            trailer.data_end_offset,
            max_hot_candidates,
            &mut stats,
            hot_candidates,
        )?;
        (trailer, total_live)
    } else {
        // Streamed huge footer (> 1 MiB): read trailer first, then stream aligned
        // chunks of footer entries while computing running CRC32C.
        let trailer_page_start = receipt.used_offset.saturating_sub(align);
        let trailer_page_len = (receipt.used_offset - trailer_page_start) as usize;
        buffer = reclaim_read_aligned(
            state,
            engine,
            buffer,
            region_abs + trailer_page_start,
            trailer_page_len,
        )?;
        stats.bytes_read = stats.bytes_read.saturating_add(trailer_page_len as u64);
        let trailer_page = buffer.prepared(trailer_page_len).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim trailer page is not initialized",
            )
        })?;
        let trailer =
            FooterTrailer::decode(&trailer_page[trailer_page_len - FOOTER_TRAILER_SIZE..])
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "reclaim streamed footer trailer failed validation",
                    )
                })?;
        let entries_total_bytes = footer_len - FOOTER_TRAILER_SIZE as u64;
        if trailer.region_generation != receipt.created_seqno
            || u64::from(trailer.footer_start_offset) != footer_start
            || u64::from(trailer.entry_count) * FOOTER_ENTRY_SIZE as u64 != entries_total_bytes
            || u64::from(trailer.physical_record_count) != receipt.physical_record_count
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim streamed footer trailer metadata mismatch",
            ));
        }

        let entries_end = receipt.used_offset - FOOTER_TRAILER_SIZE as u64;
        let mut cursor = footer_start;
        let mut hasher = Crc32cHasher::new();
        let mut live_acc = 0_u64;
        while cursor < entries_end {
            maybe_pace_reclaim(state, buffer_capacity as u64, observed_generation)?;
            let chunk_aligned_start = cursor & !(align - 1);
            let max_end = (chunk_aligned_start + buffer_capacity as u64).min(receipt.used_offset);
            let chunk_logical_end = if max_end >= entries_end {
                entries_end
            } else {
                // Keep chunk boundary 16-byte aligned relative to `footer_start`.
                let usable = max_end - cursor;
                cursor + usable - (usable % FOOTER_ENTRY_SIZE as u64)
            };
            let chunk_read_end = chunk_logical_end.div_ceil(align) * align;
            let chunk_read_len = (chunk_read_end - chunk_aligned_start) as usize;
            buffer = reclaim_read_aligned(
                state,
                engine,
                buffer,
                region_abs + chunk_aligned_start,
                chunk_read_len,
            )?;
            stats.bytes_read = stats.bytes_read.saturating_add(chunk_read_len as u64);
            let raw = buffer.prepared(chunk_read_len).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "reclaim streamed chunk buffer is not initialized",
                )
            })?;
            let slice_start = (cursor - chunk_aligned_start) as usize;
            let slice_end = (chunk_logical_end - chunk_aligned_start) as usize;
            let chunk_entries = &raw[slice_start..slice_end];
            hasher.update(chunk_entries);
            live_acc = live_acc.saturating_add(state.regions.reclaim_prepare_footer_entries(
                receipt,
                chunk_entries,
                trailer.data_end_offset,
                max_hot_candidates,
                &mut stats,
                hot_candidates,
            )?);
            cursor = chunk_logical_end;
        }
        if hasher.finalize() != trailer.entries_crc32c {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim streamed footer entries CRC mismatch",
            ));
        }
        (trailer, live_acc)
    };

    if total_live != receipt.physical_record_count {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "reclaim footer live record count does not match Region metadata",
        ));
    }

    hot_candidates.sort_unstable_by_key(|candidate| candidate.location.offset());
    let mut pending = hot_candidates.as_slice();
    let mut reinsert_budget =
        RegionStore::reclaim_reinsert_budget_bytes(receipt.used_offset, budget);
    let mut accepting_reinserts = budget != ReinsertBudget::Disabled;
    let data_end = u64::from(trailer.data_end_offset);

    while let Some((&first, rest)) = pending.split_first() {
        if !accepting_reinserts {
            for &candidate in pending {
                state
                    .regions
                    .reclaim_drop_hot_candidate(candidate, &mut stats)?;
            }
            break;
        }
        let Some(span) = next_hot_span(pending, data_end, buffer_capacity, reinsert_budget) else {
            state
                .regions
                .reclaim_drop_hot_candidate(first, &mut stats)?;
            stats.reinsert_budget_filtered += 1;
            pending = rest;
            continue;
        };
        let (candidates, rest) = pending.split_at(span.count);
        pending = rest;
        let span_len = (span.aligned_end - span.aligned_start) as usize;
        maybe_pace_reclaim(state, span_len as u64, observed_generation)?;
        let transient;
        let source = if span_len <= buffer_capacity {
            buffer = reclaim_read_aligned(
                state,
                engine,
                buffer,
                region_abs + span.aligned_start,
                span_len,
            )?;
            &buffer
        } else if let Some(lease) = state.managed_memory.try_read_buffer(span_len) {
            transient = reclaim_read_aligned(
                state,
                engine,
                lease,
                region_abs + span.aligned_start,
                span_len,
            )?;
            &transient
        } else {
            // Later spans may still fit the worker's fixed buffer.
            for &candidate in candidates {
                state
                    .regions
                    .reclaim_drop_hot_candidate(candidate, &mut stats)?;
            }
            continue;
        };
        stats.bytes_read = stats.bytes_read.saturating_add(span_len as u64);
        let raw = source.prepared(span_len).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "reclaim hot span buffer is not initialized",
            )
        })?;
        let max_end = (data_end - span.aligned_start) as usize;
        for &candidate in candidates {
            let rel_start = (u64::from(candidate.location.offset()) - span.aligned_start) as usize;
            state.regions.reclaim_process_hot_candidate(
                receipt,
                candidate,
                &raw[rel_start..max_end.min(raw.len())],
                &mut reinsert_budget,
                &mut accepting_reinserts,
                &mut stats,
                |record| stage_hot_reinsert(state, record, touched_shards),
            )?;
        }
    }
    Ok((stats, buffer))
}

fn append_worker_result(
    state: &RuntimeState,
    shard_id: usize,
    control: &AppendWorkerControl,
) -> io::Result<()> {
    let mut deadline = None;
    let mut rotate_pending = false;
    let mut deferred_for_reads = false;
    loop {
        let (flags, drain_generation, stop, stop_seal, timed_out) =
            wait_for_shard_work(control, deadline)?;
        let draining = drain_generation != 0 || stop;
        let force_flush = flags & WAKE_URGENT != 0 || timed_out || draining || rotate_pending;
        let rotate = flags & WAKE_ROTATE != 0;
        let need_rotation = if stop {
            false
        } else if rotate || rotate_pending {
            rotate_pending || state.regions.rotation_requested(shard_id)?
        } else if draining {
            state.regions.rotation_requested(shard_id)?
        } else {
            false
        };

        if need_rotation {
            deferred_for_reads = false;
            let try_direct_rotate = match state.staging.shard_fill_snapshot(shard_id) {
                Ok(Some(fill)) if fill.has_cursor_entries => {
                    let engine = state.write_engine_for(shard_id as u64);
                    if let Some(outcome) = state.regions.flush_staging_shard(
                        &state.staging,
                        engine.as_ref(),
                        shard_id,
                        FlushMode::FullSeal,
                        state.background_io_attempt(),
                    )? {
                        deadline = None;
                        state.write_rate.record_flushed_bytes(outcome.bytes_written);
                        if outcome.rotated {
                            rotate_pending = false;
                            if state.activity_counters {
                                RuntimeMetrics::increment(&state.metrics.region_rotations);
                            }
                        }
                        if outcome.sealed_completed || outcome.rotated {
                            state.reclaim_control.notify()?;
                        }
                        !outcome.rotated
                    } else {
                        rotate_pending = true;
                        deadline = Some(Instant::now() + STAGING_RETRY_DELAY);
                        false
                    }
                }
                Ok(_) => true,
                Err(StagingError::WouldBlock) => {
                    rotate_pending = true;
                    deadline = Some(Instant::now() + STAGING_RETRY_DELAY);
                    false
                }
                Err(error) => return Err(staging_runtime_error(error)),
            };

            // If free_regions was empty during FullSeal (or staging was already
            // confirmed empty on a warm-reopened finalized Active Region), try
            // rotating now. Never rotate RegionManager while staging still holds
            // a non-empty or in-flight cursor on the outgoing Region.
            if try_direct_rotate {
                match state.regions.rotate_shard(shard_id)? {
                    RegionRotation::Idle => rotate_pending = false,
                    RegionRotation::Pending => {
                        rotate_pending = true;
                        state.reclaim_control.notify()?;
                    }
                    RegionRotation::Rotated => {
                        rotate_pending = false;
                        if state.activity_counters {
                            RuntimeMetrics::increment(&state.metrics.region_rotations);
                        }
                        state.reclaim_control.notify()?;
                    }
                }
            }
        } else if !stop {
            match state.staging.shard_fill_snapshot(shard_id) {
                Ok(Some(fill)) if fill.records > 0 => {
                    if deadline.is_none() {
                        deadline = Some(Instant::now() + WRITE_FLUSH_DELAY);
                    }
                    let unflushed_bytes = fill
                        .bytes
                        .saturating_add(fill.records.saturating_mul(FOOTER_ENTRY_SIZE));
                    if force_flush
                        || fill.footerless_full
                        || unflushed_bytes >= state.write_flush_threshold_bytes
                    {
                        let essential = flags & (WAKE_URGENT | WAKE_ROTATE) != 0
                            || draining
                            || rotate_pending
                            || fill.footerless_full;
                        // Yield once before taking credits or starting the I/O timeout.
                        // A wake can shorten the wait. Retries must not renew it.
                        if !essential && !deferred_for_reads && state.yield_to_reads() {
                            state.flush_deferrals.fetch_add(1, Ordering::Relaxed);
                            deferred_for_reads = true;
                            deadline = Some(Instant::now() + WRITE_FLUSH_DELAY);
                            continue;
                        }
                        let bytes = unflushed_bytes as u64;
                        let records = u32::try_from(fill.records).unwrap_or(u32::MAX);
                        let charge = match &state.fill_control {
                            None => Some(FlushCharge {
                                records: 0,
                                byte_units: 0,
                            }),
                            Some(control) => {
                                control.try_acquire_flush_budget(bytes, records, essential)
                            }
                        };
                        if let Some(charge) = charge {
                            let engine = state.write_engine_for(shard_id as u64);
                            match state.regions.flush_staging_shard(
                                &state.staging,
                                engine.as_ref(),
                                shard_id,
                                FlushMode::Partial,
                                state.background_io_attempt(),
                            )? {
                                Some(outcome) => {
                                    deferred_for_reads = false;
                                    state.write_rate.record_flushed_bytes(outcome.bytes_written);
                                    deadline = match state.staging.shard_fill_snapshot(shard_id) {
                                        Ok(Some(remaining)) if remaining.records > 0 => {
                                            let remaining_bytes = remaining.bytes.saturating_add(
                                                remaining.records.saturating_mul(FOOTER_ENTRY_SIZE),
                                            );
                                            if remaining.footerless_full
                                                || remaining_bytes
                                                    >= state.write_flush_threshold_bytes
                                            {
                                                Some(Instant::now())
                                            } else {
                                                Some(Instant::now() + WRITE_FLUSH_DELAY)
                                            }
                                        }
                                        _ => None,
                                    };
                                }
                                None => {
                                    if let Some(control) = &state.fill_control {
                                        control.refund_flush_budget(charge);
                                    }
                                    deadline = Some(Instant::now() + STAGING_RETRY_DELAY);
                                }
                            }
                        } else {
                            deadline = Some(Instant::now() + FLUSH_RETRY);
                        }
                    }
                }
                Ok(_) => {
                    deferred_for_reads = false;
                    deadline = None;
                }
                Err(StagingError::WouldBlock) => {
                    deadline = Some(Instant::now() + STAGING_RETRY_DELAY);
                }
                Err(error) => return Err(staging_runtime_error(error)),
            }
        }

        if draining {
            if stop && !stop_seal && !state.regions.is_healthy() {
                complete_shard_drain(control, drain_generation)?;
                return Ok(());
            }
            let flush_mode = if stop && stop_seal {
                FlushMode::WarmCloseSeal
            } else {
                FlushMode::Partial
            };
            match state.staging.shard_fill_snapshot(shard_id) {
                Ok(Some(fill))
                    if (flush_mode == FlushMode::WarmCloseSeal
                        && (fill.has_unsealed_footer || fill.records > 0))
                        || fill.records > 0 =>
                {
                    let engine = state.write_engine_for(shard_id as u64);
                    if let Some(outcome) = state.regions.flush_staging_shard(
                        &state.staging,
                        engine.as_ref(),
                        shard_id,
                        flush_mode,
                        state.background_io_attempt(),
                    )? {
                        state.write_rate.record_flushed_bytes(outcome.bytes_written);
                    }
                }
                Ok(_) => {}
                Err(StagingError::WouldBlock) => {
                    deadline = Some(Instant::now() + STAGING_RETRY_DELAY);
                    continue;
                }
                Err(error) => return Err(staging_runtime_error(error)),
            }
            complete_shard_drain(control, drain_generation)?;
            if stop {
                return Ok(());
            }
        }
    }
}

fn wait_for_shard_work(
    control: &AppendWorkerControl,
    deadline: Option<Instant>,
) -> io::Result<(u8, u64, bool, bool, bool)> {
    let mut state = control.lock()?;
    let mut timed_out = false;
    while state.wake_flags == 0
        && state.drain_requested == state.drain_completed
        && !state.stop
        && state.failure.is_none()
    {
        if let Some(deadline) = deadline {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                timed_out = true;
                break;
            };
            let (next, timeout) = control
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| poisoned_runtime_error())?;
            state = next;
            if timeout.timed_out()
                && state.wake_flags == 0
                && state.drain_requested == state.drain_completed
            {
                timed_out = true;
                break;
            }
        } else {
            state = control
                .changed
                .wait(state)
                .map_err(|_| poisoned_runtime_error())?;
        }
    }
    if let Some(failure) = &state.failure {
        return Err(failure.restore());
    }
    let flags = mem::take(&mut state.wake_flags);
    let drain_generation = if state.drain_requested > state.drain_completed {
        state.drain_requested
    } else {
        0
    };
    Ok((
        flags,
        drain_generation,
        state.stop,
        state.stop_seal,
        timed_out,
    ))
}

fn reject_staged_write(
    state: &RuntimeState,
    control: &AppendWorkerControl,
    flags: u8,
    operation: MutationGuard<'_>,
) -> io::Result<u64> {
    control.notify(flags)?;
    drop(operation);
    if state.activity_counters {
        RuntimeMetrics::increment(&state.metrics.write_buffer_rejections);
    }
    Err(state.reject_write())
}

fn complete_shard_drain(control: &AppendWorkerControl, generation: u64) -> io::Result<()> {
    let mut state = control.lock()?;
    state.drain_completed = state.drain_completed.max(generation);
    control.changed.notify_all();
    drop(state);
    control.async_changed.set();
    Ok(())
}

fn request_shard_drains(state: &RuntimeState) -> io::Result<(Vec<Option<u64>>, Option<io::Error>)> {
    let mut generations = Vec::new();
    generations
        .try_reserve_exact(state.append_controls.len())
        .map_err(|_| io::Error::new(io::ErrorKind::OutOfMemory, "cannot allocate drain fence"))?;
    let mut first_error = None;
    for shard in &state.append_controls {
        match shard.request_drain() {
            Ok(generation) => generations.push(Some(generation)),
            Err(error) => {
                first_error.get_or_insert(error);
                generations.push(None);
            }
        }
    }
    Ok((generations, first_error))
}

#[cfg(test)]
fn drain_shards(state: &RuntimeState) -> io::Result<()> {
    let (generations, mut first_error) = request_shard_drains(state)?;
    for (shard, generation) in state.append_controls.iter().zip(generations) {
        if let Some(generation) = generation
            && let Err(error) = shard.wait_for_drain(generation)
        {
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

async fn drain_shards_async(state: &RuntimeState) -> io::Result<()> {
    let (generations, mut first_error) = request_shard_drains(state)?;
    for (shard, generation) in state.append_controls.iter().zip(generations) {
        if let Some(generation) = generation
            && let Err(error) = shard.wait_for_drain_async(generation).await
        {
            first_error.get_or_insert(error);
        }
    }
    first_error.map_or(Ok(()), Err)
}

fn stop_workers(
    mut workers: RuntimeWorkers,
    seal_active_footers: bool,
) -> io::Result<ShutdownDisposition> {
    workers.state.stop_fill_and_recovery();
    // Signal reclaim workers first so any ahead-pacing wait wakes immediately.
    let mut worker_error = None;
    if let Err(error) = workers.state.reclaim_control.stop() {
        worker_error.get_or_insert(error);
    }
    for shard in &workers.state.append_controls {
        if let Err(error) = shard.stop(seal_active_footers) {
            worker_error.get_or_insert(error);
        }
    }
    for worker in workers.append_workers.drain(..) {
        let result = worker
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("shard worker panicked")));
        if let Err(error) = result {
            worker_error.get_or_insert(error);
        }
    }
    for worker in workers.reclaim_workers.drain(..) {
        let result = worker
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("Region reclaim worker panicked")));
        if let Err(error) = result {
            worker_error.get_or_insert(error);
        }
    }
    workers.state.staging.close();
    // Fence submission before observing idle engines. A read that already
    // passed the public close check must not appear between this snapshot
    // and a synchronous engine shutdown.
    for engine in workers.state.engines() {
        engine.stop_accepting_requests();
    }
    let in_flight = workers
        .state
        .engines()
        .map(|engine| engine.in_flight())
        .sum::<usize>();
    #[cfg(test)]
    {
        let after_snapshot = workers.state.after_io_snapshot.lock().unwrap().take();
        if let Some(after_snapshot) = after_snapshot {
            after_snapshot();
        }
    }
    let writes_in_flight = workers
        .state
        .engines()
        .map(|engine| engine.writes_in_flight())
        .sum::<usize>();
    let unfenced_before = workers
        .state
        .engines()
        .any(|engine| engine.has_unfenced_writes());
    // A request that missed its cancellation grace may still own a kernel
    // target and buffer. Joining that engine can wait forever. Retain only the
    // engine Arc; the runtime/regions can still be released normally.
    let skip_shutdown = in_flight != 0 || unfenced_before;
    let shutdown = if skip_shutdown {
        Ok(())
    } else {
        let mut result = Ok(());
        for engine in workers.state.engines() {
            if let Err(error) = engine.shutdown()
                && result.is_ok()
            {
                result = Err(error);
            }
        }
        result
    };
    let unfenced = unfenced_before
        || workers
            .state
            .engines()
            .any(|engine| engine.has_unfenced_writes());
    let mut result = worker_error.map_or(Ok(()), Err).and(shutdown);
    if skip_shutdown || unfenced {
        // A merely pending target gets a detached reaper: close returns now,
        // while eventual target completion still shuts the engine down and
        // reclaims its fd/thread/buffer set. A sticky fatal unfenced write
        // has no trustworthy future fence and remains process-lifetime state.
        if unfenced {
            for engine in workers.state.engines() {
                mem::forget(Arc::clone(engine));
            }
        } else {
            for engine in workers.state.engines() {
                if engine.in_flight() != 0 {
                    reap_engine_after_target_fence(engine);
                } else if let Err(error) = engine.shutdown()
                    && result.is_ok()
                {
                    result = Err(error);
                }
            }
            if workers
                .state
                .engines()
                .any(|engine| engine.has_unfenced_writes())
            {
                for engine in workers.state.engines() {
                    mem::forget(Arc::clone(engine));
                }
                return Ok(ShutdownDisposition::UnfencedWrite);
            }
        }
        if writes_in_flight != 0 || unfenced {
            return Ok(ShutdownDisposition::UnfencedWrite);
        }
    }
    result.map(|()| ShutdownDisposition::Quiescent)
}

fn reap_engine_after_target_fence(engine: &Arc<IoEngine>) {
    let reaper_engine = Arc::clone(engine);
    let spawn = thread::Builder::new()
        .name("cache2-io-reaper".to_owned())
        .stack_size(CACHE_THREAD_STACK_BYTES)
        .spawn(move || {
            let _ = reaper_engine.shutdown();
        });
    if spawn.is_err() {
        // The original workers is still alive while this fallback clone is
        // created, so a failed thread spawn cannot synchronously run the
        // engine's blocking Drop path.
        mem::forget(Arc::clone(engine));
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

fn staging_runtime_error(error: StagingError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

fn poisoned_runtime_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "runtime synchronization is poisoned",
    )
}

fn closed_runtime_error() -> io::Error {
    io::Error::new(io::ErrorKind::NotConnected, "cache runtime is closed")
}

#[cfg(test)]
mod tests {
    use std::pin;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Wake;
    use std::task::Waker;

    use tokio::task;

    use super::*;
    use crate::FillControlOptions;
    use crate::FillLimits;
    use crate::StatsOptions;
    use crate::cache::session::CacheSession;
    use crate::config::runtime::IoEngineOptions;
    use crate::config::runtime::PosixIoOptions;
    use crate::config::runtime::ReadAdmission;
    use crate::fixtures::L1_EVICTION_POLICIES;
    use crate::fixtures::TestDirectory;
    use crate::fixtures::TestFile;
    use crate::fixtures::eventually_admitted;
    use crate::fixtures::test_data_superblock;
    use crate::io::engine::IoEngine;
    use crate::region::index::packed::IndexEntry;
    use crate::region::index::packed::PackedLocation;
    use crate::region::record::RECORD_HEADER_SIZE;
    use crate::region::recovery::DATA_REGION_AREA_OFFSET;

    struct ShardStateLockProbe {
        control: Arc<AppendWorkerControl>,
        observed_unlocked: AtomicBool,
    }

    impl Wake for ShardStateLockProbe {
        fn wake(self: Arc<Self>) {
            self.observed_unlocked
                .store(self.control.state.try_lock().is_ok(), Ordering::Release);
        }
    }

    #[test]
    fn read_lane_uses_one_bounded_alternate_on_primary_pressure() {
        let file = TestFile::new("read-lane");
        let io = file.io();
        let engines: Box<[Arc<IoEngine>]> = vec![
            Arc::new(IoEngine::for_test(Arc::clone(&io), 1).unwrap()),
            Arc::new(IoEngine::for_test(Arc::clone(&io), 1).unwrap()),
        ]
        .into_boxed_slice();
        let pressure_cursor = AtomicUsize::new(0);
        let primary = engines[0].try_reserve_read().unwrap();

        let (selected, alternate) = try_reserve_read_lane(&engines, 0, &pressure_cursor).unwrap();
        assert!(Arc::ptr_eq(&selected, &engines[1]));
        let error = match try_reserve_read_lane(&engines, 0, &pressure_cursor) {
            Ok(_) => panic!("both read lanes are already reserved"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);

        drop(alternate);
        drop(primary);
        drop(selected);

        engines[0].stop_accepting_requests();
        let (selected, alternate) = try_reserve_read_lane(&engines, 0, &pressure_cursor).unwrap();
        assert!(Arc::ptr_eq(&selected, &engines[1]));
        drop(alternate);
        drop(selected);

        for engine in &engines {
            engine.shutdown().unwrap();
        }
        drop(engines);
        drop(io);
    }

    #[test]
    fn hot_read_route_rotates_pressure_fallback_across_all_lanes() {
        let file = TestFile::new("read-lane-rotation");
        let io = file.io();
        let engines: Box<[Arc<IoEngine>]> = (0..4)
            .map(|_| Arc::new(IoEngine::for_test(Arc::clone(&io), 1).unwrap()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let pressure_cursor = AtomicUsize::new(0);
        let primary = engines[0].try_reserve_read().unwrap();

        for expected in 1..4 {
            let (selected, slot) = try_reserve_read_lane(&engines, 0, &pressure_cursor).unwrap();
            assert!(Arc::ptr_eq(&selected, &engines[expected]));
            drop(slot);
            drop(selected);
        }

        drop(primary);
        for engine in &engines {
            engine.shutdown().unwrap();
        }
        drop(engines);
        drop(io);
    }

    #[test]
    fn write_wake_is_only_needed_for_new_batches_and_threshold_crossings() {
        assert!(should_wake_write(0, 64, 4096));
        assert!(!should_wake_write(64, 128, 4096));
        assert!(should_wake_write(4032, 4096, 4096));
        assert!(!should_wake_write(4096, 4160, 4096));
    }

    fn write_pressure_store(region_size: u64, append_shards: u32) -> (CacheSession, TestDirectory) {
        runtime_store(
            region_size,
            RuntimeOptions {
                append_shards,
                l1_capacity_bytes: 0,
                fill_control: FillControlOptions::Adaptive(FillLimits::new(1_048_576, 10_000)),
                stats: StatsOptions {
                    activity_counters: true,
                    ..Default::default()
                },
                ..RuntimeOptions::default()
            },
        )
    }

    fn runtime_store(region_size: u64, options: RuntimeOptions) -> (CacheSession, TestDirectory) {
        let directory = TestDirectory::new("write-pressure");
        let data = test_data_superblock(region_size, 4);
        let store =
            CacheSession::for_test_with_options(directory.paths.clone(), data, 8, options).unwrap();
        (store, directory)
    }

    #[test]
    fn background_workers_yield_without_starving_publication() {
        let (mut store, _directory) = runtime_store(
            16384,
            RuntimeOptions {
                append_shards: 1,
                l1_capacity_bytes: 0,
                background_io_yield_at_reads: Some(2),
                ..RuntimeOptions::default()
            },
        );
        let runtime = store.runtime().unwrap();
        let state = &runtime.state;
        let first = runtime.reserve_read_slot_for_test();
        assert!(!state.yield_to_reads());
        let second = runtime.reserve_read_slot_for_test();
        assert!(state.yield_to_reads());
        assert_eq!(runtime.io_pressure().read.in_flight, 2);
        // Force the paced wait to return via a pending wake instead of sleeping.
        let mut generation = 0;
        state.reclaim_control.notify().unwrap();
        maybe_pace_reclaim(state, 4096, &mut generation).unwrap();
        assert_eq!(runtime.io_pressure().reclaim_deferrals, 1);

        let key = b"publish-under-pressure";
        eventually_admitted(|| runtime.put_l2(key, b"data"));
        let hash = hash_key(runtime.data.hash_seed, key);
        let deadline = Instant::now() + Duration::from_secs(2);
        while runtime.regions().begin_point_read(hash).is_none() {
            assert!(
                Instant::now() < deadline,
                "read pressure starved publication"
            );
            thread::yield_now();
        }
        assert_eq!(runtime.io_pressure().flush_deferrals, 1);
        drop(second);
        assert!(!state.yield_to_reads());
        state.reclaim_control.notify().unwrap();
        maybe_pace_reclaim(state, 4096, &mut generation).unwrap();
        assert_eq!(runtime.io_pressure().reclaim_deferrals, 1);
        drop(first);
        assert_eq!(runtime.io_pressure().read.in_flight, 0);
        store.close_warm().unwrap();
    }

    #[test]
    fn drain_bypasses_read_pressure_on_a_pending_batch() {
        let (mut store, _directory) = runtime_store(
            16384,
            RuntimeOptions {
                append_shards: 1,
                background_io_yield_at_reads: Some(1),
                ..RuntimeOptions::default()
            },
        );
        let runtime = store.runtime().unwrap();
        let held = runtime.reserve_read_slot_for_test();
        let key = b"drain";
        let hash = hash_key(runtime.data.hash_seed, key);
        // Stage without waking the append worker so drain is the first wake.
        let value = vec![7; 4096 - RECORD_HEADER_SIZE - key.len()];
        assert!(matches!(
            runtime
                .regions()
                .try_stage_value(&runtime.state.staging, 0, hash, 4096, key, &value)
                .unwrap(),
            RegionStageValue::Staged { .. }
        ));
        runtime.drain().unwrap();
        assert!(runtime.regions().begin_point_read(hash).is_some());
        assert_eq!(runtime.io_pressure().flush_deferrals, 0);
        drop(held);
        store.close_warm().unwrap();
    }

    #[tokio::test]
    async fn recycled_region_retry_cannot_queue_for_a_second_read_slot() {
        let (mut store, _directory) = runtime_store(
            8192,
            RuntimeOptions {
                append_shards: 1,
                l1_capacity_bytes: 0,
                io_engine: IoEngineOptions::Posix(PosixIoOptions {
                    read_workers: 1,
                    ..PosixIoOptions::default()
                }),
                read_admission: ReadAdmission::Wait {
                    timeout: Duration::from_secs(5),
                    max_waiters: Some(1),
                },
                stats: StatsOptions {
                    activity_counters: true,
                    ..Default::default()
                },
                ..RuntimeOptions::high_hit_rate()
            },
        );
        let runtime = store.runtime().unwrap();
        let key = b"recycled";
        let fill = |version| {
            eventually_admitted(|| runtime.put_l2(key, &[version; 6000]));
            runtime.drain().unwrap();
        };
        fill(0);
        let held = runtime.reserve_read_slot_for_test();
        let PreparedGet::Waiting(waiting) = runtime.prepare_get(key, None).unwrap() else {
            panic!("the first read must queue for the only slot");
        };
        assert_eq!(runtime.io_pressure().read_waiters, 1);
        drop(held);
        let reserved = waiting.reserve_async(&Handle::current()).await.unwrap();
        assert_eq!(runtime.io_pressure().read_waiters, 0);

        // Reuse the candidate's Region before submitting the reserved read.
        for version in 1..=6 {
            fill(version);
        }
        let completed = runtime
            .submit_reserved_get(reserved)
            .unwrap()
            .unwrap()
            .wait();
        let held = runtime.reserve_read_slot_for_test();
        let result = runtime.finish_or_retry(completed, key, false);
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::WouldBlock));
        assert_eq!(runtime.snapshot().l2_read_overloads, 1);
        drop(held);
        store.close_fast().unwrap();
    }

    #[test]
    fn served_bytes_count_the_value_returned_after_promotion() {
        for policy in L1_EVICTION_POLICIES {
            for (l1_capacity, activity_counters, old_length, new_length) in [
                (4096, true, 64, Some(128)),
                (4096, true, 128, Some(64)),
                (4096, true, 64, None),
                (0, true, 64, Some(128)),
                (4096, false, 64, Some(128)),
            ] {
                let (mut store, _directory) = runtime_store(
                    8192,
                    RuntimeOptions {
                        append_shards: 1,
                        l1_capacity_bytes: l1_capacity,
                        l1_shards: 1,
                        l1_eviction_policy: policy,
                        stats: StatsOptions {
                            activity_counters,
                            ..Default::default()
                        },
                        ..RuntimeOptions::default()
                    },
                );
                let plane = store.runtime().unwrap().clone();
                let old_value = vec![1; old_length];
                plane.put_l2(b"key", &old_value).unwrap();
                plane.drain().unwrap();
                let PreparedGet::Pending(pending) = plane.prepare_get(b"key", None).unwrap() else {
                    panic!("the initial value must be read from L2");
                };
                // Complete the disk read, then deterministically publish a
                // newer value before the completion attempts L1 promotion.
                let completed = pending.wait();
                let new_value = new_length.map(|length| vec![2; length]);
                if let Some(value) = &new_value {
                    plane.put(b"key", value).unwrap();
                }
                let observed = plane.finish_get(completed, b"key").unwrap().unwrap();
                let expected = if l1_capacity == 0 {
                    &old_value
                } else {
                    new_value.as_ref().unwrap_or(&old_value)
                };
                assert_eq!(observed.value(), expected);
                assert_eq!(
                    matches!(&observed, CacheRead::PromotedL2(_)),
                    l1_capacity != 0
                );
                let snapshot = plane.snapshot();
                let returned_bytes = observed.value().len() as u64;
                drop(observed);
                store.close_warm().unwrap();
                assert_eq!(snapshot.l1_hits, 0);
                if l1_capacity == 0 {
                    assert_eq!(snapshot.l1_bypasses, 2);
                }
                assert_eq!(snapshot.l2_hits, u64::from(activity_counters));
                assert_eq!(
                    snapshot.served_bytes,
                    if activity_counters { returned_bytes } else { 0 },
                    "served bytes must follow the final value with {policy:?}"
                );
            }
        }
    }

    #[test]
    fn promoted_value_retains_its_bytes_and_charge_during_concurrent_replacement() {
        for policy in L1_EVICTION_POLICIES {
            for activity_counters in [false, true] {
                for (old_length, returned_length, final_length) in
                    [(0, 1, 0), (1, 0, 1), (64, 128, 128), (128, 64, 257)]
                {
                    let (mut store, _directory) = runtime_store(
                        8192,
                        RuntimeOptions {
                            append_shards: 1,
                            l1_capacity_bytes: 4096,
                            l1_shards: 1,
                            l1_eviction_policy: policy,
                            stats: StatsOptions {
                                activity_counters,
                                ..Default::default()
                            },
                            ..RuntimeOptions::default()
                        },
                    );
                    let plane = store.runtime().unwrap().clone();
                    let key = b"key";
                    let old_value = vec![1; old_length];
                    let returned_value = vec![2; returned_length];
                    let final_value = vec![3; final_length];
                    plane.put_l2(key, &old_value).unwrap();
                    plane.drain().unwrap();
                    let PreparedGet::Pending(pending) = plane.prepare_get(key, None).unwrap()
                    else {
                        panic!("the initial value must be read from L2");
                    };
                    let completed = pending.wait();
                    plane.put(key, &returned_value).unwrap();
                    let held = plane.finish_get(completed, key).unwrap().unwrap();
                    let CacheRead::PromotedL2(promoted) = &held else {
                        panic!("promotion must select the newer resident value");
                    };
                    let held_clone = promoted.clone();
                    assert_eq!(held.value(), returned_value);
                    let before = plane.state.memory.detailed_snapshot().unwrap();
                    assert_eq!(before.resident_entries, 1);
                    assert_eq!(before.retained_bytes, 0);
                    let promoted_charge = before.resident_bytes;

                    // Retain both caller references while another thread
                    // replaces the L1 entry. Reserve a real logical sequence
                    // and publish directly to isolate L1 ownership from I/O.
                    let seqno = plane
                        .regions()
                        .lock_manager_for_test()
                        .allocate_seqno()
                        .unwrap();
                    let concurrent = plane.clone();
                    let replacement = final_value.clone();
                    thread::spawn(move || {
                        let hash = hash_key(concurrent.data.hash_seed, key);
                        assert!(
                            concurrent
                                .state
                                .memory
                                .publish(hash, key, &replacement, seqno)
                        );
                    })
                    .join()
                    .unwrap();
                    assert_eq!(held.value(), returned_value);
                    assert_eq!(held_clone.as_ref(), returned_value);
                    let snapshot = plane.snapshot();
                    assert_eq!(
                        snapshot.served_bytes,
                        if activity_counters {
                            returned_length as u64
                        } else {
                            0
                        }
                    );
                    assert_eq!(snapshot.l1_hits, 0);
                    assert_eq!(snapshot.l2_hits, u64::from(activity_counters));
                    let l1 = plane.state.memory.detailed_snapshot().unwrap();
                    assert_eq!(l1.resident_entries, 1);
                    assert_eq!(l1.retained_bytes, promoted_charge);
                    assert_eq!(
                        l1.resident_bytes,
                        promoted_charge - returned_length + final_length
                    );
                    let current = plane.get(key).unwrap().unwrap();
                    assert_eq!(current.value(), final_value);
                    let snapshot = plane.snapshot();
                    assert_eq!(
                        snapshot.served_bytes,
                        if activity_counters {
                            (returned_length + final_length) as u64
                        } else {
                            0
                        }
                    );
                    assert_eq!(snapshot.l1_hits, u64::from(activity_counters));
                    assert_eq!(snapshot.l2_hits, u64::from(activity_counters));
                    drop(current);
                    drop(held);
                    assert_eq!(
                        plane
                            .state
                            .memory
                            .detailed_snapshot()
                            .unwrap()
                            .retained_bytes,
                        promoted_charge
                    );
                    drop(held_clone);
                    let released = plane.state.memory.detailed_snapshot().unwrap();
                    assert_eq!(released.resident_bytes, l1.resident_bytes);
                    assert_eq!(released.retained_bytes, 0);
                    store.close_warm().unwrap();
                }
            }
        }
    }

    #[test]
    fn contention_rejects_without_waking_but_full_buffers_flush_and_publish() {
        let (mut store, _directory) = write_pressure_store(4096, 1);
        let plane = store.runtime().unwrap().clone();
        for manager_contention in [false, true] {
            let shard = (!manager_contention).then(|| plane.regions().lock_append_for_test(0));
            let manager = manager_contention.then(|| plane.regions().lock_manager_for_test());
            // A contended producer must not even acquire the worker's wake
            // mutex. Release it before joining so a regression fails, not hangs.
            let state = plane.state.append_controls[0].lock().unwrap();
            let (send, receive) = mpsc::channel();
            let writer_plane = plane.clone();
            let writer = thread::spawn(move || {
                send.send(writer_plane.put(b"contended", b"value")).unwrap();
            });
            let result = receive.recv_timeout(Duration::from_secs(1));
            assert_eq!(state.wake_flags, 0);
            drop(state);
            drop(manager);
            drop(shard);
            writer.join().unwrap();
            assert!(matches!(result, Ok(Err(error)) if error.kind() == io::ErrorKind::WouldBlock));
        }
        assert_eq!(plane.snapshot().write_rejections, 2);
        assert_eq!(
            plane.detailed_snapshot().unwrap().write_buffer_rejections,
            0
        );
        let controller = plane.state.fill_control.as_ref().unwrap();
        assert_eq!(controller.snapshot().outstanding_operations, 0);

        // Fill without notifying the worker, then make the public path hit
        // actual capacity pressure. It must still wake, flush and publish.
        let key = b"pressure";
        let value = vec![7; 4096 - RECORD_HEADER_SIZE - key.len()];
        assert!(matches!(
            plane
                .regions()
                .try_stage_value(
                    &plane.state.staging,
                    0,
                    hash_key(plane.data.hash_seed, key),
                    4096,
                    key,
                    &value
                )
                .unwrap(),
            RegionStageValue::Staged { .. }
        ));
        assert_eq!(
            plane.put(b"next", b"value").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(
            plane.detailed_snapshot().unwrap().write_buffer_rejections,
            1
        );
        // A drain would wake the worker itself and hide a missing pressure
        // notification. Require automatic completion and publication first.
        let deadline = Instant::now() + Duration::from_secs(2);
        while plane
            .regions()
            .begin_point_read(hash_key(plane.data.hash_seed, key))
            .is_none()
        {
            assert!(
                Instant::now() < deadline,
                "capacity pressure must flush and publish without an explicit drain"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert!(plane.get(key).unwrap().is_some());
        store.close_warm().unwrap();
    }

    #[test]
    fn full_staging_capacity_request_rotates_without_another_put_or_drain() {
        let (mut store, _directory) = write_pressure_store(4096, 1);
        let plane = store.runtime().unwrap().clone();
        let key = b"full";
        let value = vec![7; 4096 - RECORD_HEADER_SIZE - key.len()];
        // Fill the entire Region before the worker is notified. The next
        // public put must preserve rotation despite failing staging preflight.
        assert!(matches!(
            plane
                .regions()
                .try_stage_value(
                    &plane.state.staging,
                    0,
                    hash_key(plane.data.hash_seed, key),
                    4096,
                    key,
                    &value,
                )
                .unwrap(),
            RegionStageValue::Staged { .. }
        ));
        assert_eq!(
            plane.put(b"next", b"value").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let deadline = Instant::now() + Duration::from_secs(2);
        while plane.snapshot().region_rotations == 0 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        let rotations = plane.snapshot().region_rotations;
        assert_eq!(plane.get(key).unwrap().unwrap().value(), value);
        plane.state.append_controls[0].notify(WAKE_ROTATE).unwrap();
        plane.drain().unwrap();
        let snapshot = plane.detailed_snapshot().unwrap();
        store.close_warm().unwrap();
        assert_eq!(
            rotations, 1,
            "one rejection must flush and rotate the full Region"
        );
        assert_eq!(
            snapshot.summary.region_rotations, 1,
            "a duplicate wake must remain idle"
        );
        assert_eq!(snapshot.summary.write_rejections, 1);
        assert_eq!(snapshot.write_buffer_rejections, 1);
    }

    #[test]
    fn two_ended_memtable_admits_over_ten_thousand_tiny_records_without_record_cap() {
        const REGION_BYTES: usize = 1024 * 1024;
        let directory = TestDirectory::new("ten-thousand-tiny-records");
        let data = test_data_superblock(REGION_BYTES as u64, 4);
        let options = RuntimeOptions {
            append_shards: 1,
            l1_capacity_bytes: 0,
            fill_control: FillControlOptions::Disabled,
            stats: StatsOptions {
                activity_counters: true,
                ..Default::default()
            },
            ..RuntimeOptions::default()
        };
        let mut store =
            CacheSession::for_test_with_options(directory.paths.clone(), data, 32_768, options)
                .unwrap();
        let plane = store.runtime().unwrap().clone();
        // Each 64B record + 16B FooterEntry = 80B, so a 1 MiB Region holds
        // (1048576 - 64) / 80 = 13106 records in one Region without any 4096 cap.
        let mut staged = 0_usize;
        for i in 0_usize..10_500 {
            let key = format!("k{i:05}");
            let hash = hash_key(plane.data.hash_seed, key.as_bytes());
            let len = required_record_bytes(key.len(), 1).unwrap();
            assert_eq!(len, 64);
            assert!(matches!(
                plane
                    .regions()
                    .try_stage_value(
                        &plane.state.staging,
                        0,
                        hash,
                        len,
                        key.as_bytes(),
                        &[i as u8]
                    )
                    .unwrap(),
                RegionStageValue::Staged { .. }
            ));
            staged += 1;
        }
        assert_eq!(staged, 10_500);
        // Spot-check lock-free volatile lookup across chained 8192 buckets before drain.
        for probe in [0_usize, 4096, 8192, 10_499] {
            let key = format!("k{probe:05}");
            assert_eq!(
                plane.get(key.as_bytes()).unwrap().unwrap().value(),
                &[probe as u8]
            );
        }
        plane.drain().unwrap();
        // After drain, all 10,500 entries are published in RegionIndex and read from disk.
        for probe in [0_usize, 5000, 10_499] {
            let key = format!("k{probe:05}");
            assert_eq!(
                plane.get(key.as_bytes()).unwrap().unwrap().value(),
                &[probe as u8]
            );
        }
        store.close_warm().unwrap();
    }

    #[test]
    fn concurrent_volatile_memtable_stress_across_active_flushing_and_reclaim() {
        const WRITERS: usize = 3;
        const READERS: usize = 3;
        const KEY_COUNT: usize = 48;
        const WRITES_PER_WRITER: u32 = 240;

        let directory = TestDirectory::new("volatile-tsan-stress");
        let data = test_data_superblock(64 * 1024, 6);
        let options = RuntimeOptions {
            append_shards: 2,
            l1_capacity_bytes: 0,
            write_flush_threshold_bytes: 16 * 1024,
            fill_control: FillControlOptions::Disabled,
            stats: StatsOptions {
                activity_counters: true,
                ..Default::default()
            },
            ..RuntimeOptions::default()
        };
        let mut store =
            CacheSession::for_test_with_options(directory.paths.clone(), data, 2048, options)
                .unwrap();
        let plane = store.runtime().unwrap().clone();
        let writers_left = AtomicUsize::new(WRITERS);
        let ready = Barrier::new(WRITERS + READERS);
        let hits = AtomicUsize::new(0);

        thread::scope(|scope| {
            for writer_id in 0..WRITERS {
                let plane = &plane;
                let writers_left = &writers_left;
                let ready = &ready;
                let hits = &hits;
                scope.spawn(move || {
                    ready.wait();
                    let mut val = vec![0_u8; 512 + 2048];
                    let mut iter = 0_u32;
                    let reader_overlap_deadline = Instant::now() + Duration::from_secs(5);
                    while iter < WRITES_PER_WRITER
                        || (hits.load(Ordering::Acquire) == 0
                            && Instant::now() < reader_overlap_deadline)
                    {
                        let key_id = (writer_id * 37 + iter as usize) % KEY_COUNT;
                        let key = format!("tsan-k-{key_id:03}");
                        let val_len = 512 + (iter as usize % 2048);
                        val[..key.len()].copy_from_slice(key.as_bytes());
                        val[key.len()..val_len].fill((iter & 0xff) as u8);
                        if iter % 5 == 4 && key_id.is_multiple_of(3) {
                            eventually_admitted(|| plane.delete(key.as_bytes()));
                        } else if iter.is_multiple_of(2) {
                            eventually_admitted(|| plane.put_l2(key.as_bytes(), &val[..val_len]));
                        } else {
                            eventually_admitted(|| plane.put(key.as_bytes(), &val[..val_len]));
                        }
                        if iter >= WRITES_PER_WRITER {
                            thread::sleep(Duration::from_millis(1));
                        }
                        iter += 1;
                    }
                    writers_left.fetch_sub(1, Ordering::Release);
                });
            }
            for reader_id in 0..READERS {
                let plane = &plane;
                let writers_left = &writers_left;
                let ready = &ready;
                let hits = &hits;
                scope.spawn(move || {
                    ready.wait();
                    let mut iter = 0_usize;
                    while writers_left.load(Ordering::Acquire) != 0 {
                        let key_id = (reader_id * 19 + iter) % KEY_COUNT;
                        let key = format!("tsan-k-{key_id:03}");
                        if let Some(read) = plane.get(key.as_bytes()).unwrap() {
                            let bytes = read.value();
                            assert!(bytes.len() >= key.len());
                            assert_eq!(&bytes[..key.len()], key.as_bytes());
                            let fill = bytes[key.len()];
                            assert!(bytes[key.len()..].iter().all(|b| *b == fill));
                            hits.fetch_add(1, Ordering::Release);
                        }
                        iter += 1;
                    }
                });
            }
        });
        assert!(hits.load(Ordering::Acquire) > 0);
        plane.drain().unwrap();
        let snapshot = plane.snapshot();
        assert_eq!(snapshot.health, CacheHealth::Running);
        assert_eq!(snapshot.io_failures, 0);
        assert!(snapshot.region_rotations > 0);
        assert!(snapshot.reclaim.regions > 0);
        store.close_warm().unwrap();
    }

    #[test]
    fn capacity_request_flushes_then_rotates_without_another_put_or_drain() {
        let (mut store, _directory) = write_pressure_store(8192, 1);
        let plane = store.runtime().unwrap().clone();
        let first = vec![1; 4096 - RECORD_HEADER_SIZE - b"first".len()];
        plane.put(b"first", &first).unwrap();
        plane.drain().unwrap();

        // Fill up to the two-ended footer boundary (64B trailer + 2 * 16B entries = 96B):
        // 8192 - 4096 - 96 = 4000 bytes fits, and any next record triggers rotation.
        let tail = vec![2; 4000 - RECORD_HEADER_SIZE - b"tail".len()];
        assert!(matches!(
            plane
                .regions()
                .try_stage_value(
                    &plane.state.staging,
                    0,
                    hash_key(plane.data.hash_seed, b"tail"),
                    4000,
                    b"tail",
                    &tail,
                )
                .unwrap(),
            RegionStageValue::Staged { .. }
        ));
        assert_eq!(
            plane.put(b"next", b"value").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let deadline = Instant::now() + Duration::from_secs(2);
        while plane.snapshot().region_rotations == 0 {
            assert!(
                Instant::now() < deadline,
                "one capacity request must flush and rotate without another put or drain"
            );
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(plane.get(b"first").unwrap().unwrap().value(), first);
        assert_eq!(plane.get(b"tail").unwrap().unwrap().value(), tail);
        // A duplicate wake, including reclaim's free-capacity notification,
        // must not rotate the newly empty Active Region.
        plane.state.append_controls[0].notify(WAKE_ROTATE).unwrap();
        plane.drain().unwrap();
        assert_eq!(plane.snapshot().region_rotations, 1);
        assert_eq!(plane.snapshot().write_rejections, 1);
        store.close_warm().unwrap();
    }

    #[test]
    fn primary_contention_rejects_without_probing_other_shards() {
        let (mut store, _directory) = write_pressure_store(8192, 3);
        let plane = store.runtime().unwrap().clone();
        let key = b"fixed-route";
        let value = [7; 64];
        let primary = plane
            .regions()
            .append_shard(hash_key(plane.data.hash_seed, key));
        let primary_gate = plane.regions().lock_append_for_test(primary);
        let primary_wake = plane.state.append_controls[primary].lock().unwrap();
        let (send, receive) = mpsc::channel();
        let writer_plane = plane.clone();
        let writer = thread::spawn(move || {
            send.send(writer_plane.put(key, &value)).unwrap();
        });
        let result = receive.recv_timeout(Duration::from_secs(1));
        assert_eq!(primary_wake.wake_flags, 0);
        drop(primary_wake);
        drop(primary_gate);
        writer.join().unwrap();
        assert_eq!(
            result
                .expect("contention must not wait for a mutation or wake lock")
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        let controller = plane.state.fill_control.as_ref().unwrap();
        assert_eq!(controller.snapshot().outstanding_operations, 0);
        let snapshot = plane.detailed_snapshot().unwrap();
        assert_eq!(snapshot.summary.puts, 0);
        assert_eq!(snapshot.summary.write_rejections, 1);
        assert_eq!(snapshot.write_buffer_rejections, 0);
        assert_eq!(snapshot.summary.fill_control.outstanding_operations, 0);

        plane.put(key, &value).unwrap();
        plane.drain().unwrap();
        assert_eq!(plane.get(key).unwrap().unwrap().value(), value);
        let snapshot = plane.detailed_snapshot().unwrap();
        assert_eq!(snapshot.summary.puts, 1);
        assert_eq!(snapshot.summary.write_rejections, 1);
        assert_eq!(snapshot.write_buffer_rejections, 0);
        store.close_warm().unwrap();
    }

    #[test]
    fn reclaimed_cache_rejects_primary_contention_without_trying_a_free_neighbor() {
        let (mut store, _directory) = write_pressure_store(8192, 3);
        let plane = store.runtime().unwrap().clone();
        let key = b"stable-route";
        let primary = plane
            .regions()
            .append_shard(hash_key(plane.data.hash_seed, key));
        plane
            .regions()
            .lock_manager_for_test()
            .request_rotation_for_test(primary)
            .unwrap();
        assert_eq!(
            plane.regions().rotate_shard(primary).unwrap(),
            RegionRotation::Rotated
        );
        let receipt = plane.regions().begin_reclaim().unwrap().unwrap();
        plane.regions().complete_reclaim(receipt).unwrap();

        let primary_gate = plane.regions().lock_append_for_test(primary);
        let primary_wake = plane.state.append_controls[primary].lock().unwrap();
        let (send, receive) = mpsc::channel();
        let writer_plane = plane.clone();
        let writer = thread::spawn(move || {
            send.send(writer_plane.put(key, &[7; 64])).unwrap();
        });
        let result = receive.recv_timeout(Duration::from_secs(1));
        assert_eq!(primary_wake.wake_flags, 0);
        drop(primary_wake);
        drop(primary_gate);
        writer.join().unwrap();
        assert_eq!(
            result
                .expect("contention must not wait for a mutation or wake lock")
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        let snapshot = plane.detailed_snapshot().unwrap();
        assert_eq!(snapshot.summary.puts, 0);
        assert_eq!(snapshot.summary.write_rejections, 1);
        assert_eq!(snapshot.write_buffer_rejections, 0);
        assert_eq!(snapshot.summary.fill_control.outstanding_operations, 0);
        assert_eq!(
            plane
                .regions()
                .begin_point_read(hash_key(plane.data.hash_seed, key)),
            None
        );
        plane.put(key, &[7; 64]).unwrap();
        plane.drain().unwrap();
        assert_eq!(plane.get(key).unwrap().unwrap().value(), &[7; 64]);
        store.close_warm().unwrap();
    }

    #[test]
    fn existing_alternate_records_survive_reclaim_and_warm_reopen() {
        let (mut store, directory) = write_pressure_store(8192, 3);
        let plane = store.runtime().unwrap().clone();
        let key = b"fallback-route";
        let value = [9; 64];
        let data = plane.data;
        let hash = hash_key(data.hash_seed, key);
        let primary = plane.regions().append_shard(hash);
        let alternate = (primary + 1) % plane.state.append_controls.len();
        let alternate_region = plane.regions().lock_manager_for_test().active_regions()[alternate];

        // Model a record written by an older runtime that used another
        // append shard. Reads must follow the stored address, not today's route.
        let record_bytes = required_record_bytes(key.len(), value.len()).unwrap();
        assert!(matches!(
            plane
                .regions()
                .try_stage_value(
                    &plane.state.staging,
                    alternate,
                    hash,
                    record_bytes,
                    key,
                    &value,
                )
                .unwrap(),
            RegionStageValue::Staged { .. }
        ));
        plane.drain().unwrap();
        assert_eq!(
            plane
                .regions()
                .begin_point_read(hash)
                .unwrap()
                .entry
                .location
                .region_id(),
            alternate_region
        );
        assert_eq!(plane.get(key).unwrap().unwrap().value(), value);

        // Reclaim an empty primary Region while the alternate record remains
        // live. L1 is disabled, so all read assertions exercise the L2 address.
        plane
            .regions()
            .lock_manager_for_test()
            .request_rotation_for_test(primary)
            .unwrap();
        assert_eq!(
            plane.regions().rotate_shard(primary).unwrap(),
            RegionRotation::Rotated
        );
        let receipt = plane.regions().begin_reclaim().unwrap().unwrap();
        assert_ne!(receipt.region_id, alternate_region);
        assert_eq!(receipt.physical_record_count, 0);
        plane.regions().complete_reclaim(receipt).unwrap();
        assert!(!plane.regions().reclaim_needed().unwrap());
        assert_eq!(plane.get(key).unwrap().unwrap().value(), value);
        assert_eq!(
            plane
                .regions()
                .begin_point_read(hash)
                .unwrap()
                .entry
                .location
                .region_id(),
            alternate_region
        );
        store.close_warm().unwrap();
        drop(plane);
        drop(store);

        let options = RuntimeOptions {
            append_shards: 3,
            l1_capacity_bytes: 0,
            fill_control: FillControlOptions::Adaptive(FillLimits::new(1_048_576, 10_000)),
            stats: StatsOptions {
                activity_counters: true,
                ..Default::default()
            },
            ..RuntimeOptions::default()
        };
        let mut reopened =
            CacheSession::for_test_with_options(directory.paths.clone(), data, 8, options).unwrap();
        let plane = reopened.runtime().unwrap().clone();
        // Recovery preserves the old physical address. New foreground writes
        // use the same hash route as they did before reclaim and close.
        assert_eq!(plane.get(key).unwrap().unwrap().value(), value);
        assert_eq!(
            plane
                .regions()
                .begin_point_read(hash)
                .unwrap()
                .entry
                .location
                .region_id(),
            alternate_region
        );
        plane.put_l2(key, &[11; 64]).unwrap();
        plane.drain().unwrap();
        assert_eq!(plane.get(key).unwrap().unwrap().value(), &[11; 64]);
        let primary_region = plane.regions().lock_manager_for_test().active_regions()[primary];
        assert_eq!(
            plane
                .regions()
                .begin_point_read(hash)
                .unwrap()
                .entry
                .location
                .region_id(),
            primary_region
        );
        reopened.close_warm().unwrap();
        drop(plane);
        drop(reopened);
    }

    #[test]
    fn permanent_close_is_not_reopened_by_an_active_drain() {
        let gate = Arc::new(MutationGate::new());
        let mutation = gate.try_enter().unwrap();
        let drain = gate.begin_drain().unwrap();
        let closing_gate = Arc::clone(&gate);
        let close = thread::spawn(move || {
            closing_gate.start_close();
            closing_gate.wait_quiescent().unwrap();
        });

        while gate.state.load(Ordering::Acquire) & MUTATION_CLOSED == 0 {
            thread::yield_now();
        }
        drop(mutation);
        drain.wait().unwrap();
        drop(drain);
        close.join().unwrap();

        assert!(gate.try_enter().is_none());
        assert!(gate.begin_drain().is_err());
    }

    #[test]
    fn closing_during_drain_does_not_restore_running_lifecycle() {
        let lifecycle = AtomicU8::new(LIFECYCLE_RUNNING);
        let operations = MutationGate::new();
        let drain = operations.begin_drain().unwrap();
        let lifecycle_drain = LifecycleDrainingGuard::enter(&lifecycle, &operations);

        operations.start_close();
        operations.wait_quiescent().unwrap();
        drop(lifecycle_drain);
        drop(drain);

        assert_eq!(lifecycle.load(Ordering::Acquire), LIFECYCLE_DRAINING);
        assert!(operations.try_enter().is_none());
    }

    #[tokio::test]
    async fn mutation_gate_wakes_async_drain_without_blocking() {
        let gate = Arc::new(MutationGate::new());
        let mutation = gate.try_enter().unwrap();
        let drain_gate = Arc::clone(&gate);
        let drain = task::spawn(async move {
            let drain = drain_gate.begin_drain().unwrap();
            drain.wait_async().await;
            assert!(drain_gate.try_enter().is_none());
            assert!(
                matches!(drain_gate.begin_drain(), Err(error) if error.kind() == io::ErrorKind::WouldBlock)
            );
        });
        task::yield_now().await;
        assert!(gate.try_enter().is_none());

        drop(mutation);
        drain.await.unwrap();
        assert!(gate.try_enter().is_some());
    }

    #[tokio::test]
    async fn cancelling_async_drain_reopens_mutation_admission() {
        let gate = Arc::new(MutationGate::new());
        // Retry while the previous cancellation may have left an assigned signal.
        for signal_before_cancel in [true, false] {
            let mut mutation = Some(gate.try_enter().unwrap());
            let drain_gate = Arc::clone(&gate);
            let drain = task::spawn(async move {
                let drain = drain_gate.begin_drain().unwrap();
                drain.wait_async().await;
            });
            task::yield_now().await;
            assert!(gate.try_enter().is_none());

            if signal_before_cancel {
                drop(mutation.take());
            }
            drain.abort();
            assert!(drain.await.unwrap_err().is_cancelled());
            assert!(gate.try_enter().is_some());
            drop(mutation);
        }
    }

    #[test]
    fn shard_completion_and_failure_wake_after_releasing_state_lock() {
        for failed in [false, true] {
            let control = Arc::new(AppendWorkerControl::new());
            let probe = Arc::new(ShardStateLockProbe {
                control: Arc::clone(&control),
                observed_unlocked: AtomicBool::new(false),
            });
            let waker = Waker::from(Arc::clone(&probe));
            let mut context = Context::from_waker(&waker);
            let mut wait = pin::pin!(control.wait_for_drain_async(1));

            assert!(wait.as_mut().poll(&mut context).is_pending());
            if failed {
                control.fail(&io::Error::other("test shard failure"));
            } else {
                complete_shard_drain(&control, 1).unwrap();
            }
            assert!(probe.observed_unlocked.load(Ordering::Acquire));
            let Poll::Ready(result) = wait.as_mut().poll(&mut context) else {
                panic!("completion or failure must finish the pending drain");
            };
            assert_eq!(result.is_err(), failed);
        }
    }

    #[test]
    fn urgent_empty_shard_wake_is_consumed() {
        let control = AppendWorkerControl::new();
        control.notify(WAKE_URGENT).unwrap();

        let (flags, drain_generation, stop, stop_seal, timed_out) =
            wait_for_shard_work(&control, None).unwrap();
        assert_eq!(flags, WAKE_URGENT);
        assert_eq!(drain_generation, 0);
        assert!(!stop);
        assert!(!stop_seal);
        assert!(!timed_out);

        let (flags, drain_generation, stop, stop_seal, timed_out) =
            wait_for_shard_work(&control, Some(Instant::now())).unwrap();
        assert_eq!(flags, 0);
        assert_eq!(drain_generation, 0);
        assert!(!stop);
        assert!(!stop_seal);
        assert!(timed_out);
    }

    #[test]
    fn failed_idle_shard_exits_without_another_work_notification() {
        let control = Arc::new(AppendWorkerControl::new());
        control.fail(&io::Error::new(io::ErrorKind::BrokenPipe, "shard failed"));
        let worker_control = Arc::clone(&control);
        let (completed, completion) = mpsc::channel();
        let worker = thread::spawn(move || {
            completed
                .send(wait_for_shard_work(&worker_control, None))
                .unwrap();
        });

        let result = completion.recv_timeout(Duration::from_secs(1));
        // Unblock a regressed worker before asserting so failure cannot hang the suite.
        if result.is_err() {
            control.state.lock().unwrap().wake_flags = WAKE_URGENT;
            control.changed.notify_all();
        }
        worker.join().unwrap();
        assert_eq!(
            result
                .expect("terminal failure must stop an idle worker")
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[test]
    fn close_does_not_need_a_new_drain_generation() {
        let (mut session, _directory) = runtime_store(
            4096,
            RuntimeOptions {
                append_shards: 1,
                ..RuntimeOptions::default()
            },
        );
        let control = Arc::clone(&session.runtime().unwrap().state.append_controls[0]);
        {
            let mut state = control.state.lock().unwrap();
            state.drain_requested = u64::MAX;
            state.drain_completed = u64::MAX;
        }
        let (closed, completion) = mpsc::channel();
        let close = thread::spawn(move || closed.send(session.close_warm()).unwrap());

        let result = completion.recv_timeout(Duration::from_secs(5));
        // Supply a drain only to clean up a regressed close that is stuck joining its worker.
        if result.is_err() {
            let mut state = control.state.lock().unwrap();
            state.stop = true;
            state.drain_requested = 1;
            state.drain_completed = 0;
            drop(state);
            control.changed.notify_all();
        }
        close.join().unwrap();
        result
            .expect("close must stop workers even when drain generations are exhausted")
            .unwrap();
    }

    #[test]
    fn reclaim_progress_does_not_fail_after_a_shard_stops() {
        let control = AppendWorkerControl::new();
        control.stop(false).unwrap();

        control.notify_if_running(WAKE_ROTATE).unwrap();
        assert_eq!(
            control.notify(WAKE_ROTATE).unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
    }

    #[test]
    fn stopped_shard_rejects_new_drains_and_completes_accepted_drains() {
        let control = AppendWorkerControl::new();
        let old = control.request_drain().unwrap();
        complete_shard_drain(&control, old).unwrap();
        let first = control.request_drain().unwrap();
        control.stop(false).unwrap();

        assert_eq!(
            control.request_drain().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        assert_eq!(control.lock().unwrap().drain_requested, first);

        let mut wait = pin::pin!(control.wait_for_drain_async(first));
        let mut context = Context::from_waker(Waker::noop());
        assert!(wait.as_mut().poll(&mut context).is_pending());
        complete_shard_drain(&control, first).unwrap();
        assert!(matches!(
            wait.as_mut().poll(&mut context),
            Poll::Ready(Ok(()))
        ));
    }

    #[test]
    fn one_reclaim_notification_reaches_every_worker() {
        let control = Arc::new(ReclaimControl::new());
        let ready = Arc::new(Barrier::new(3));
        let mut workers = Vec::new();
        for _ in 0..2 {
            let control = Arc::clone(&control);
            let ready = Arc::clone(&ready);
            workers.push(thread::spawn(move || {
                let mut observed_generation = 0;
                ready.wait();
                let notified = control.wait(&mut observed_generation).unwrap();
                (notified, observed_generation)
            }));
        }

        ready.wait();
        control.notify().unwrap();
        for worker in workers {
            assert_eq!(worker.join().unwrap(), (true, 1));
        }
    }

    #[test]
    fn completion_timeouts_follow_read_wait_mode() {
        let directory = TestDirectory::new("completion-timeout");
        let data = test_data_superblock(4096, 2);
        for wait in [Duration::ZERO, Duration::from_millis(1)] {
            let config = RuntimeOptions {
                io_engine: IoEngineOptions::Posix(PosixIoOptions {
                    read_workers: 1,
                    write_workers: 1,
                    reclaim_workers: 1,
                }),
                append_shards: 1,
                l1_capacity_bytes: 0,
                stats: StatsOptions {
                    activity_counters: true,
                    ..Default::default()
                },
                read_admission: if wait.is_zero() {
                    ReadAdmission::Immediate
                } else {
                    ReadAdmission::Wait {
                        timeout: wait,
                        max_waiters: None,
                    }
                },
                ..RuntimeOptions::default()
            };
            let mut session =
                CacheSession::for_test_with_options(directory.paths.clone(), data, 8, config)
                    .unwrap();
            let runtime = session.runtime().unwrap().clone();
            let MemoryLookup::Miss(read_token) = runtime.state.memory.lookup(7, b"key") else {
                panic!("empty L1 must miss");
            };
            let result = runtime.finish_get(
                CompletedGet {
                    read: ReadCompletion {
                        desc: ReadDesc {
                            hash: 7,
                            entry: IndexEntry {
                                location: PackedLocation::new(0, 0, 64).unwrap(),
                            },
                            region_generation: 1,
                            absolute: DATA_REGION_AREA_OFFSET,
                            read_len: 64,
                            record_range: 0..64,
                        },
                        result: Err(io::Error::from(io::ErrorKind::TimedOut)),
                    },
                    read_token,
                    hash: 7,
                },
                b"key",
            );
            let snapshot = runtime.snapshot();
            assert!(runtime.regions().is_healthy());
            session.close_fast().unwrap();
            if wait.is_zero() {
                assert!(matches!(result, Ok(None)));
                assert_eq!(snapshot.l2_read_busy_misses, 1);
                assert_eq!(snapshot.l2_read_overloads, 0);
            } else {
                assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::TimedOut));
                assert_eq!(snapshot.l2_read_busy_misses, 0);
                assert_eq!(snapshot.l2_read_overloads, 1);
            }
        }
    }

    #[test]
    fn reclaim_budget_keeps_shared_pages_without_extending_a_read() {
        let candidate = |offset, len| HotReclaimCandidate {
            key_hash: u64::from(offset),
            location: PackedLocation::new(0, offset, len).unwrap(),
        };
        let page = DIRECT_IO_ALIGNMENT as u32;
        let candidates = [
            candidate(0, 512),
            candidate(512, 2048),
            candidate(page, 2 * page),
            candidate(3 * page, 512),
        ];
        let span = next_hot_span(
            &candidates,
            u64::from(4 * page),
            4 * DIRECT_IO_ALIGNMENT,
            1024,
        )
        .unwrap();
        assert_eq!(span.count, 2);
        assert_eq!(span.aligned_end, u64::from(page));
    }

    #[test]
    fn reclaim_skips_oversized_hot_reads_and_keeps_later_small_records() {
        const MIB: usize = 1024 * 1024;
        let (mut store, _directory) = runtime_store(
            4 * MIB as u64,
            RuntimeOptions {
                append_shards: 2,
                l1_capacity_bytes: 0,
                stats: StatsOptions {
                    activity_counters: true,
                    ..Default::default()
                },
                ..RuntimeOptions::default()
            },
        );
        let runtime = store.runtime().unwrap();
        let keys: Vec<_> = (0_u64..)
            .map(u64::to_le_bytes)
            .filter(|key| {
                runtime
                    .regions()
                    .append_shard(hash_key(runtime.data.hash_seed, key))
                    == 0
            })
            .take(4)
            .collect();
        // The first record fits the 508 KiB budget despite its 512 KiB
        // class. The second never fits, and the third fits only before the
        // first rewrite. The last still fits in the remaining budget.
        let sizes = [504 * 1024, 2 * MIB, 128 * 1024, 1024];
        for (key, size) in keys.iter().zip(sizes) {
            let value = vec![0x53; size];
            eventually_admitted(|| runtime.put_l2(key, &value));
        }
        runtime.drain().unwrap();
        for key in &keys {
            for _ in 0..2 {
                assert!(runtime.get(key).unwrap().is_some());
            }
        }

        // Request a rotation without writing into the next Region or
        // fencing the reinsert worker with a concurrent drain.
        let rotate = vec![0; 4 * MIB - RECORD_HEADER_SIZE - keys[0].len()];
        assert_eq!(
            runtime.put_l2(&keys[0], &rotate).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        let stats = loop {
            let stats = runtime.snapshot().reclaim;
            if stats.reinsert_budget_filtered == 2 && stats.reinsert_records == 2 {
                break stats;
            }
            assert!(Instant::now() < deadline, "reclaim stalled: {stats:?}");
            thread::yield_now();
        };
        assert_eq!(stats.reinsert_budget_skipped, 0);
        assert_eq!(stats.reinsert_skipped, 2);
        assert_eq!(stats.index_entries_removed, 2);
        assert!(
            stats.bytes_read <= 512 * 1024 + 2 * DIRECT_IO_ALIGNMENT as u64,
            "{stats:?}"
        );
        for (i, key) in keys.iter().enumerate() {
            let hit = runtime.get(key).unwrap();
            if i == 0 || i == 3 {
                assert_eq!(hit.unwrap().value(), vec![0x53; sizes[i]]);
            } else {
                assert!(hit.is_none());
            }
        }
        store.close_fast().unwrap();
    }

    #[test]
    fn runtime_reclaim_canonical_reinsert_never_resurrects_deleted_or_stale_keys() {
        let directory = TestDirectory::new("canonical-reinsert-runtime");
        let region_size = 16 * 1024_u64;
        let region_count = 8_u32;
        let data = test_data_superblock(region_size, region_count);
        let options = RuntimeOptions {
            append_shards: 2,
            l1_capacity_bytes: 512 * 1024,
            l1_shards: 4,
            cache_policy: crate::CachePolicy::HighHitRate,
            stats: StatsOptions {
                activity_counters: true,
                ..Default::default()
            },
            ..RuntimeOptions::default()
        };
        let mut session =
            CacheSession::for_test_with_options(directory.paths.clone(), data, 512, options)
                .unwrap();
        let runtime = session.runtime().unwrap().clone();

        // Populate hot keys across both canonical shards using `put_l2`, drain to
        // RegionIndex, and read each twice to set both `seen` and `hot` bits
        // (evicting from L1 or using >L1 / delete+read via put_l2).
        let val_v1 = vec![0x31_u8; 2048];
        let val_v2 = vec![0x62_u8; 2048];
        let hot_delete_key = b"hot-delete-target";
        let hot_overwrite_key = b"hot-overwrite-target";
        let hot_keep_key = b"hot-keep-target";

        for key in [
            hot_delete_key.as_slice(),
            hot_overwrite_key.as_slice(),
            hot_keep_key.as_slice(),
        ] {
            eventually_admitted(|| runtime.put_l2(key, &val_v1));
        }
        runtime.drain().unwrap();

        // Touch twice in L2 (evicting L1 after first promotion so the second
        // read also probes L2 and sets `hot = 1`).
        for key in [
            hot_delete_key.as_slice(),
            hot_overwrite_key.as_slice(),
            hot_keep_key.as_slice(),
        ] {
            let hash = hash_key(data.hash_seed, key);
            assert_eq!(
                runtime.get(key).unwrap().unwrap().value(),
                val_v1.as_slice()
            );
            runtime.state.memory.delete(hash, key, u64::MAX / 2);
            assert_eq!(
                runtime.get(key).unwrap().unwrap().value(),
                val_v1.as_slice()
            );
        }

        // Delete `hot_delete_key` and overwrite `hot_overwrite_key` with `put_l2`,
        // then write filler records to drive Region rotations and background reclaim.
        eventually_admitted(|| runtime.delete(hot_delete_key));
        eventually_admitted(|| runtime.put_l2(hot_overwrite_key, &val_v2));

        let filler = vec![0x99_u8; 3072];
        for idx in 0_u32..48 {
            let filler_key = format!("filler-{idx:03}");
            eventually_admitted(|| runtime.put_l2(filler_key.as_bytes(), &filler));
            if idx % 4 == 3 {
                runtime.drain().unwrap();
            }
            assert!(
                runtime.get(hot_delete_key).unwrap().is_none(),
                "deleted hot key resurrected at filler iteration {idx}"
            );
            if let Some(found) = runtime.get(hot_overwrite_key).unwrap() {
                assert_eq!(
                    found.value(),
                    val_v2.as_slice(),
                    "overwritten hot key returned stale V_old at iteration {idx}"
                );
            }
        }
        runtime.drain().unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        while runtime.snapshot().reclaim.regions == 0 {
            assert!(Instant::now() < deadline, "expected reclaim to run");
            thread::sleep(Duration::from_millis(5));
        }
        assert!(runtime.get(hot_delete_key).unwrap().is_none());
        let del_hash = hash_key(data.hash_seed, hot_delete_key);
        assert!(matches!(
            runtime.state.memory.lookup(del_hash, hot_delete_key),
            MemoryLookup::Miss(_)
        ));
        if let Some(found) = runtime.get(hot_overwrite_key).unwrap() {
            assert_eq!(found.value(), val_v2.as_slice());
        }
        session.close_fast().unwrap();
    }

    #[test]
    fn volatile_hit_promotes_to_l1_after_releasing_staging_guard_and_transient_lease() {
        let region_size = 64 * 1024;
        let (mut session, _dir) = runtime_store(
            region_size,
            RuntimeOptions {
                append_shards: 1,
                l1_capacity_bytes: 1024 * 1024,
                write_flush_threshold_bytes: 32 * 1024,
                ..RuntimeOptions::default()
            },
        );
        let runtime = session.runtime().unwrap();
        let key = b"volatile-promote-key";
        let value = vec![0x7C_u8; 4096];
        eventually_admitted(|| runtime.put_l2(key, &value));
        let _gate = runtime.regions().lock_append_for_test(0);
        let hash = hash_key(runtime.data.hash_seed, key);
        assert!(runtime.state.staging.has_unflushed_hash(0, hash).unwrap());

        let before_bytes = runtime.state.managed_memory.snapshot().current_bytes;
        let read = runtime.get(key).unwrap().unwrap();
        assert!(matches!(read, CacheRead::PromotedL2(_)));
        assert_eq!(read.value(), value.as_slice());
        // The transient volatile read BufferLease must already be released once
        // promotion to L1 succeeds, even while `read` is still held by caller.
        assert_eq!(
            runtime.state.managed_memory.snapshot().current_bytes,
            before_bytes
        );
        drop(read);
        drop(_gate);
        session.close_fast().unwrap();
    }
}
