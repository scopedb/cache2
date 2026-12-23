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

//! Background I/O observation, timeout recovery, and publication boundaries.
//! Fill control and recovery are independent runtime-owned policies borrowed by each attempt.

use std::ops::Deref;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use asyncband::event::ManualResetEvent;

use crate::io::fill_control::FillController;
use crate::io::fill_control::IoObservation;

const SLOW_IO_CHECK_CAP: Duration = Duration::from_millis(500);
const READ_CIRCUIT_MIN_THRESHOLD: u32 = 1;
const READ_CIRCUIT_MAX_THRESHOLD: u32 = 8;
const READ_CIRCUIT_INITIAL_BACKOFF: Duration = Duration::from_secs(5);
const READ_CIRCUIT_MAX_BACKOFF: Duration = Duration::from_secs(30);
const READ_CIRCUIT_MAX_BACKOFF_SHIFT: u32 = 3;

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().min(u128::from(u64::MAX)) as u64
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn read_circuit_backoff(shift: u32) -> Duration {
    let shift = shift.min(READ_CIRCUIT_MAX_BACKOFF_SHIFT);
    let secs = READ_CIRCUIT_INITIAL_BACKOFF
        .as_secs()
        .saturating_mul(1_u64 << shift);
    Duration::from_secs(secs.min(READ_CIRCUIT_MAX_BACKOFF.as_secs()))
}

/// Admission outcome from [`ReadHealthCircuit`].
pub enum ReadCircuitDecision<C: Deref<Target = ReadHealthCircuit>> {
    /// Circuit is closed; proceed with a normal L2 read.
    Admitted,
    /// Circuit is half-open and this caller won the single canary probe slot.
    Canary(ReadCanaryGuard<C>),
    /// Circuit is open (or another canary probe is active); fail open as a miss.
    FastMiss,
}

/// Outcome of recording a foreground L2 read timeout against [`ReadHealthCircuit`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadTimeoutOutcome {
    /// Circuit stayed closed because consecutive timeouts remain below threshold.
    Closed,
    /// Circuit is open (either newly tripped or backoff extended).
    Open,
    /// Configured finite `io_recovery_timeout` elapsed; caller must latch `MissOnly`.
    RecoveryExhausted,
}

/// RAII probe guard for the single half-open canary read.
///
/// Dropping the guard without explicitly reporting completion releases
/// `probe_in_flight` for the guard's epoch, preventing cancelled futures or
/// early errors from stalling future probes.
pub struct ReadCanaryGuard<C: Deref<Target = ReadHealthCircuit>> {
    circuit: Option<C>,
    epoch: u64,
}

impl<C: Deref<Target = ReadHealthCircuit>> ReadCanaryGuard<C> {
    const fn new(circuit: C, epoch: u64) -> Self {
        Self {
            circuit: Some(circuit),
            epoch,
        }
    }

    fn disarm(&mut self) -> u64 {
        self.circuit = None;
        self.epoch
    }
}

impl<C: Deref<Target = ReadHealthCircuit>> Drop for ReadCanaryGuard<C> {
    fn drop(&mut self) {
        if let Some(circuit) = self.circuit.take() {
            circuit.release_canary_probe(self.epoch);
        }
    }
}

struct ReadCircuitTransitionState {
    epoch: u64,
    opened_since_ns: Option<u64>,
    open_until_ns: u64,
    backoff_shift: u32,
    probe_in_flight: bool,
    holding_fill_pause: bool,
}

/// Zero-allocation 3-state circuit breaker for stalled foreground L2 reads.
///
/// The hot paths (`try_admit_read` while Closed or within an Open backoff
/// window, `is_open`, and `record_success`) are lock-free atomic reads/writes.
/// Rare state transitions (`open`, `canary_acquire`, `canary_success`,
/// `canary_timeout`, and `FillController` pause ownership) are serialized by
/// `transition` so multi-field updates and fill-pause refcounts remain exact.
///
/// Anchored to an explicit `origin: Instant` so logical-clock simulations can
/// drive all transitions deterministically. Timestamps are offset by `+1 ns`
/// so `0` unambiguously represents the Closed state.
pub struct ReadHealthCircuit {
    origin: Instant,
    threshold: u32,
    recovery_timeout: Option<Duration>,
    /// Fast-path mirror: `0` while Closed; `timestamp_ns(next_probe_time)` while Open.
    open_until_ns: AtomicU64,
    consecutive_timeouts: AtomicU32,
    transition: Mutex<ReadCircuitTransitionState>,
    opened_event: ManualResetEvent,
}

impl ReadHealthCircuit {
    pub fn new(read_max_in_flight: usize, recovery_timeout: Option<Duration>) -> Self {
        Self::with_origin(Instant::now(), read_max_in_flight, recovery_timeout)
    }

    pub fn with_origin(
        origin: Instant,
        read_max_in_flight: usize,
        recovery_timeout: Option<Duration>,
    ) -> Self {
        let threshold = u32::try_from(read_max_in_flight)
            .unwrap_or(READ_CIRCUIT_MAX_THRESHOLD)
            .clamp(READ_CIRCUIT_MIN_THRESHOLD, READ_CIRCUIT_MAX_THRESHOLD);
        Self {
            origin,
            threshold,
            recovery_timeout,
            open_until_ns: AtomicU64::new(0),
            consecutive_timeouts: AtomicU32::new(0),
            transition: Mutex::new(ReadCircuitTransitionState {
                epoch: 0,
                opened_since_ns: None,
                open_until_ns: 0,
                backoff_shift: 0,
                probe_in_flight: false,
                holding_fill_pause: false,
            }),
            opened_event: ManualResetEvent::new(),
        }
    }

    pub fn is_open(&self) -> bool {
        self.open_until_ns.load(Ordering::Acquire) != 0
    }

    /// Waits until the circuit is open (returns immediately if already open).
    pub async fn wait_until_open(&self) {
        self.opened_event.wait().await;
    }

    pub fn try_admit_read(circuit: &Arc<Self>, now: Instant) -> ReadCircuitDecision<Arc<Self>> {
        circuit.try_admit_with(now, || Arc::clone(circuit))
    }

    #[cfg(test)]
    pub fn try_admit_read_ref(&self, now: Instant) -> ReadCircuitDecision<&Self> {
        self.try_admit_with(now, || self)
    }

    #[cfg(test)]
    pub fn expire_open_window_for_test(&self) {
        let mut state = lock_unpoisoned(&self.transition);
        if state.opened_since_ns.is_some() {
            state.open_until_ns = 1;
            self.open_until_ns.store(1, Ordering::Release);
        }
    }

    fn try_admit_with<C: Deref<Target = Self>>(
        &self,
        now: Instant,
        make_handle: impl FnOnce() -> C,
    ) -> ReadCircuitDecision<C> {
        let open_until = self.open_until_ns.load(Ordering::Acquire);
        if open_until == 0 {
            return ReadCircuitDecision::Admitted;
        }
        let now_ns = self.timestamp_ns(now);
        if now_ns < open_until {
            return ReadCircuitDecision::FastMiss;
        }
        let mut state = lock_unpoisoned(&self.transition);
        if state.opened_since_ns.is_none() {
            return ReadCircuitDecision::Admitted;
        }
        if now_ns < state.open_until_ns || state.probe_in_flight {
            return ReadCircuitDecision::FastMiss;
        }
        state.probe_in_flight = true;
        let epoch = state.epoch;
        drop(state);
        ReadCircuitDecision::Canary(ReadCanaryGuard::new(make_handle(), epoch))
    }

    /// Records a completed non-canary L2 read (including a benign miss where
    /// device I/O itself succeeded).
    pub fn record_success(&self) {
        if self.open_until_ns.load(Ordering::Acquire) != 0 {
            return;
        }
        if self.consecutive_timeouts.load(Ordering::Relaxed) != 0 {
            self.consecutive_timeouts.store(0, Ordering::Release);
        }
    }

    /// Closes the circuit after the half-open canary probe completes without
    /// timing out.
    pub fn record_canary_success<C: Deref<Target = Self>>(
        &self,
        mut guard: ReadCanaryGuard<C>,
        fill_control: Option<&FillController>,
    ) {
        let epoch = guard.disarm();
        let mut state = lock_unpoisoned(&self.transition);
        if state.epoch != epoch || state.opened_since_ns.is_none() {
            return;
        }
        state.epoch = state.epoch.wrapping_add(1);
        state.opened_since_ns = None;
        state.open_until_ns = 0;
        state.backoff_shift = 0;
        state.probe_in_flight = false;
        if state.holding_fill_pause {
            state.holding_fill_pause = false;
            if let Some(fill) = fill_control {
                fill.release_pause();
            }
        }
        self.consecutive_timeouts.store(0, Ordering::Release);
        self.open_until_ns.store(0, Ordering::Release);
        self.opened_event.reset();
        drop(state);
        log::info!(
            target: "cache2::health",
            event = "cache_read_circuit_closed";
            "foreground L2 read circuit closed after successful canary probe"
        );
    }

    /// Records a timeout on a non-canary foreground L2 read.
    pub fn record_timeout(
        &self,
        now: Instant,
        fill_control: Option<&FillController>,
    ) -> ReadTimeoutOutcome {
        if self.open_until_ns.load(Ordering::Acquire) != 0 {
            return ReadTimeoutOutcome::Open;
        }
        let consecutive = self.consecutive_timeouts.fetch_add(1, Ordering::AcqRel) + 1;
        if consecutive < self.threshold {
            return ReadTimeoutOutcome::Closed;
        }
        let mut state = lock_unpoisoned(&self.transition);
        if state.opened_since_ns.is_some() {
            return ReadTimeoutOutcome::Open;
        }
        // Recheck after acquiring the transition mutex so a concurrent success
        // that reset the streak cannot be overturned by a stale timeout.
        let current = self.consecutive_timeouts.load(Ordering::Acquire);
        if current < self.threshold {
            return ReadTimeoutOutcome::Closed;
        }
        let now_ns = self.timestamp_ns(now);
        let open_until = now_ns.saturating_add(nanos(READ_CIRCUIT_INITIAL_BACKOFF));
        state.epoch = state.epoch.wrapping_add(1);
        state.opened_since_ns = Some(now_ns);
        state.open_until_ns = open_until;
        state.backoff_shift = 0;
        state.probe_in_flight = false;
        if !state.holding_fill_pause {
            state.holding_fill_pause = true;
            if let Some(fill) = fill_control {
                fill.hold_pause();
            }
        }
        self.open_until_ns.store(open_until, Ordering::Release);
        self.opened_event.set();
        drop(state);
        log::warn!(
            target: "cache2::health",
            event = "cache_read_circuit_opened",
            consecutive_timeouts = current,
            threshold = self.threshold,
            backoff_secs = READ_CIRCUIT_INITIAL_BACKOFF.as_secs();
            "foreground L2 reads timed out repeatedly; opening read circuit breaker"
        );
        ReadTimeoutOutcome::Open
    }

    /// Records a timeout (or saturated-pool failure) on the single half-open
    /// canary probe, advancing exponential backoff or escalating when
    /// `io_recovery_timeout` expires.
    pub fn record_canary_timeout<C: Deref<Target = Self>>(
        &self,
        mut guard: ReadCanaryGuard<C>,
        now: Instant,
        fill_control: Option<&FillController>,
    ) -> ReadTimeoutOutcome {
        let epoch = guard.disarm();
        let mut state = lock_unpoisoned(&self.transition);
        if state.epoch != epoch {
            return if state.opened_since_ns.is_some() {
                ReadTimeoutOutcome::Open
            } else {
                ReadTimeoutOutcome::Closed
            };
        }
        let Some(opened_since) = state.opened_since_ns else {
            return ReadTimeoutOutcome::Closed;
        };
        let now_ns = self.timestamp_ns(now);
        if let Some(budget) = self.recovery_timeout
            && now_ns.saturating_sub(opened_since) >= nanos(budget)
        {
            state.probe_in_flight = false;
            if state.holding_fill_pause {
                state.holding_fill_pause = false;
                if let Some(fill) = fill_control {
                    fill.release_pause();
                }
            }
            return ReadTimeoutOutcome::RecoveryExhausted;
        }
        state.backoff_shift = state
            .backoff_shift
            .saturating_add(1)
            .min(READ_CIRCUIT_MAX_BACKOFF_SHIFT);
        let backoff = read_circuit_backoff(state.backoff_shift);
        let open_until = now_ns.saturating_add(nanos(backoff));
        state.open_until_ns = open_until;
        state.probe_in_flight = false;
        self.open_until_ns.store(open_until, Ordering::Release);
        ReadTimeoutOutcome::Open
    }

    fn timestamp_ns(&self, now: Instant) -> u64 {
        nanos(now.saturating_duration_since(self.origin)).saturating_add(1)
    }

    fn release_canary_probe(&self, epoch: u64) {
        let mut state = lock_unpoisoned(&self.transition);
        if state.epoch == epoch {
            state.probe_in_flight = false;
        }
    }
}

/// Shared timeout budget and admission fence for background I/O recovery.
/// Restart recovery and terminal Region health are separate concerns.
pub struct IoRecovery {
    timeout: Option<Duration>,
    pending: AtomicUsize,
    stopped: AtomicBool,
}

impl IoRecovery {
    pub const fn new(timeout: Option<Duration>) -> Self {
        Self {
            timeout,
            pending: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
        }
    }

    pub fn is_recovering(&self) -> bool {
        self.pending.load(Ordering::Acquire) != 0
    }

    pub fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    fn next_deadline(&self, original: Instant, now: Instant) -> Option<Instant> {
        if self.stopped.load(Ordering::Acquire) {
            return None;
        }
        let deadline = now.checked_add(Duration::from_secs(1))?;
        let deadline = match self.timeout {
            Some(timeout) => {
                let end = original.checked_add(timeout)?;
                if now >= end {
                    return None;
                }
                deadline.min(end)
            }
            None => deadline,
        };
        Some(deadline)
    }
}

/// Tracks one background operation from admission through validation and publication.
/// Slow I/O pauses fills until completion; timeout recovery keeps its fence until
/// successful publication. Failed recovery deliberately leaves the fence raised.
pub struct BackgroundIoAttempt<'a> {
    io_recovery: &'a IoRecovery,
    fill_control: Option<&'a FillController>,
    recovering: bool,
    slow: bool,
    started: Option<Instant>,
    io_timeout: Duration,
    observation: Option<IoObservation<'a>>,
}

impl<'a> BackgroundIoAttempt<'a> {
    pub const fn new(
        io_recovery: &'a IoRecovery,
        fill_control: Option<&'a FillController>,
    ) -> Self {
        Self {
            io_recovery,
            fill_control,
            recovering: false,
            slow: false,
            started: None,
            io_timeout: Duration::ZERO,
            observation: None,
        }
    }

    pub fn start(&mut self, bytes: u64, timeout: Duration) {
        self.started = Some(Instant::now());
        self.io_timeout = timeout;
        if let Some(fill) = self.fill_control {
            self.observation = fill.observe_io(bytes);
        }
    }

    /// First wait bound: a fill checkpoint before the normal I/O timeout.
    pub fn wait_deadline(&self, original: Instant) -> Instant {
        if self.fill_control.is_none() || self.slow {
            return original;
        }
        let Some(start) = self.started else {
            return original;
        };
        (start + (self.io_timeout / 4).min(SLOW_IO_CHECK_CAP)).min(original)
    }

    pub fn note_slow(&mut self) {
        if self.slow {
            return;
        }
        self.slow = true;
        if let Some(observation) = &mut self.observation {
            observation.note_slow();
        }
    }

    pub fn clear_slow(&mut self) {
        if !self.slow {
            return;
        }
        self.slow = false;
        if let Some(observation) = &mut self.observation {
            observation.clear_slow();
        }
    }

    /// Poll completion/admission at fixed one-second intervals, without extending
    /// a configured total budget. Shutdown also terminates unlimited recovery.
    pub fn next_deadline(&mut self, original: Instant) -> Option<Instant> {
        let deadline = self.io_recovery.next_deadline(original, Instant::now())?;
        if !self.recovering {
            self.recovering = true;
            if let Some(fill) = self.fill_control {
                fill.hold_pause();
            }
            if self.io_recovery.pending.fetch_add(1, Ordering::AcqRel) == 0 {
                log::warn!(target: "cache2::health", event = "cache_io_recovery_started";
                "background I/O timed out; pausing cache fills while retaining owned requests");
            }
        }
        Some(deadline)
    }

    /// Called only after operation-result validation and publication succeed.
    pub fn finish(mut self) {
        if let Some(observation) = self.observation.take() {
            observation.finish();
        }
        if self.recovering {
            let last = self.io_recovery.pending.fetch_sub(1, Ordering::AcqRel) == 1;
            if let Some(fill) = self.fill_control {
                fill.release_pause();
            }
            if last {
                log::info!(target: "cache2::health", event = "cache_io_recovery_completed";
                "all timed-out background operations recovered and passed validation");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FillControlOptions;
    use crate::FillLimits;
    use crate::FillPressure;
    use crate::simulation::Simulation;

    #[test]
    fn recovery_polls_stop_at_the_logical_timeout() {
        let budget = Duration::from_millis(60_500);
        let recovery = IoRecovery::new(Some(budget));
        let original = Instant::now();
        let mut sim = Simulation::new(64);
        let mut polls = 0;
        sim.after(Duration::ZERO, ());
        sim.run(|clock, ()| {
            let now = original + clock.now();
            if clock.now() == budget {
                assert_eq!(recovery.next_deadline(original, now), None);
                return;
            }
            let next = recovery.next_deadline(original, now).unwrap();
            assert!(next > now && next <= original + budget);
            polls += 1;
            clock.after(next - now, ());
        });
        // Sixty full polls followed by the final half-second remainder.
        assert_eq!(polls, 61);
        assert_eq!(sim.now(), budget);
    }

    #[test]
    fn failed_publication_keeps_recovery_fenced_after_io_observation_ends() {
        let fill = FillController::new(
            FillControlOptions::Adaptive(FillLimits::new(64_000, 100)),
            2,
            4096,
        )
        .unwrap()
        .unwrap();
        let recovery = IoRecovery::new(None);
        let mut failed = BackgroundIoAttempt::new(&recovery, Some(&fill));
        failed.start(4096, Duration::from_secs(1));
        failed.note_slow();
        assert_eq!(fill.snapshot().pressure, FillPressure::Paused);
        assert!(!recovery.is_recovering());

        assert!(failed.next_deadline(Instant::now()).is_some());
        failed.clear_slow();
        // I/O completed, but validation/publication failed before finish.
        drop(failed);
        assert_eq!(fill.snapshot().outstanding_operations, 0);
        assert!(recovery.is_recovering());
        assert!(!fill.try_admit_fill());

        let mut successful = BackgroundIoAttempt::new(&recovery, Some(&fill));
        successful.start(4096, Duration::from_secs(1));
        assert!(successful.next_deadline(Instant::now()).is_some());
        successful.finish();
        assert!(recovery.is_recovering());
        assert!(!fill.try_admit_fill());
    }

    #[test]
    fn read_circuit_threshold_clamps_to_one_through_eight() {
        let origin = Instant::now();
        for (max_in_flight, expected) in [
            (0, 1),
            (1, 1),
            (2, 2),
            (3, 3),
            (4, 4),
            (6, 6),
            (8, 8),
            (64, 8),
        ] {
            let circuit = ReadHealthCircuit::with_origin(origin, max_in_flight, None);
            for _ in 0..expected - 1 {
                assert_eq!(
                    circuit.record_timeout(origin, None),
                    ReadTimeoutOutcome::Closed
                );
                assert!(!circuit.is_open());
            }
            assert_eq!(
                circuit.record_timeout(origin, None),
                ReadTimeoutOutcome::Open
            );
            assert!(circuit.is_open());
        }
    }

    #[test]
    fn read_circuit_transitions_backoff_and_closes_on_logical_clock() {
        #[derive(Clone, Copy, Debug)]
        enum Step {
            ResetAndTrip,
            VerifyFastMiss,
            CanaryTimeout(u32),
            CanarySuccess,
        }

        let fill = FillController::new(
            FillControlOptions::Adaptive(FillLimits::new(64_000, 100)),
            2,
            4096,
        )
        .unwrap()
        .unwrap();
        let origin = Instant::now();
        let circuit = ReadHealthCircuit::with_origin(origin, 4, None);
        let mut sim = Simulation::new(64);
        sim.after(Duration::ZERO, Step::ResetAndTrip);

        let expected_backoffs = [
            Duration::from_secs(10),
            Duration::from_secs(20),
            Duration::from_secs(30),
            Duration::from_secs(30),
        ];

        sim.run(|clock, step| {
            let now = origin + clock.now();
            match step {
                Step::ResetAndTrip => {
                    assert!(matches!(
                        circuit.try_admit_read_ref(now),
                        ReadCircuitDecision::Admitted
                    ));
                    // Below threshold: a completed read resets the streak.
                    for _ in 0..3 {
                        assert_eq!(
                            circuit.record_timeout(now, Some(&fill)),
                            ReadTimeoutOutcome::Closed
                        );
                    }
                    circuit.record_success();
                    assert!(!circuit.is_open());
                    assert_eq!(fill.snapshot().pressure, FillPressure::Healthy);

                    // Four consecutive timeouts trip Open with 5s initial backoff.
                    for _ in 0..3 {
                        assert_eq!(
                            circuit.record_timeout(now, Some(&fill)),
                            ReadTimeoutOutcome::Closed
                        );
                    }
                    assert_eq!(
                        circuit.record_timeout(now, Some(&fill)),
                        ReadTimeoutOutcome::Open
                    );
                    assert!(circuit.is_open());
                    assert_eq!(fill.snapshot().pressure, FillPressure::Paused);

                    // Non-canary stale timeouts while already Open do not bump backoff.
                    assert_eq!(
                        circuit.record_timeout(now, Some(&fill)),
                        ReadTimeoutOutcome::Open
                    );
                    clock.after(Duration::from_millis(4999), Step::VerifyFastMiss);
                    clock.after(Duration::from_secs(5), Step::CanaryTimeout(0));
                }
                Step::VerifyFastMiss => {
                    assert!(matches!(
                        circuit.try_admit_read_ref(now),
                        ReadCircuitDecision::FastMiss
                    ));
                }
                Step::CanaryTimeout(attempt) => {
                    let ReadCircuitDecision::Canary(canary) = circuit.try_admit_read_ref(now)
                    else {
                        panic!("expected single canary at attempt {attempt}");
                    };
                    // Concurrent callers must still fast-miss while canary is in flight.
                    assert!(matches!(
                        circuit.try_admit_read_ref(now),
                        ReadCircuitDecision::FastMiss
                    ));
                    assert_eq!(
                        circuit.record_canary_timeout(canary, now, Some(&fill)),
                        ReadTimeoutOutcome::Open
                    );
                    let next_backoff = expected_backoffs[attempt as usize];
                    clock.after(
                        next_backoff - Duration::from_millis(1),
                        Step::VerifyFastMiss,
                    );
                    if (attempt as usize) + 1 < expected_backoffs.len() {
                        clock.after(next_backoff, Step::CanaryTimeout(attempt + 1));
                    } else {
                        clock.after(next_backoff, Step::CanarySuccess);
                    }
                }
                Step::CanarySuccess => {
                    let ReadCircuitDecision::Canary(canary) = circuit.try_admit_read_ref(now)
                    else {
                        panic!("expected canary after capped 30s backoff");
                    };
                    circuit.record_canary_success(canary, Some(&fill));
                    assert!(!circuit.is_open());
                    assert_eq!(fill.snapshot().pressure, FillPressure::Healthy);
                    assert!(matches!(
                        circuit.try_admit_read_ref(now),
                        ReadCircuitDecision::Admitted
                    ));
                }
            }
        });

        // 5s + 10s + 20s + 30s + 30s = 95s logical elapsed.
        assert_eq!(sim.now(), Duration::from_secs(95));
    }

    #[test]
    fn read_circuit_canary_drop_guard_releases_probe_slot() {
        let origin = Instant::now();
        let circuit = Arc::new(ReadHealthCircuit::with_origin(origin, 4, None));
        for _ in 0..4 {
            circuit.record_timeout(origin, None);
        }
        assert!(circuit.is_open());

        let probe_time = origin + Duration::from_secs(5);
        let ReadCircuitDecision::Canary(first_canary) =
            ReadHealthCircuit::try_admit_read(&circuit, probe_time)
        else {
            panic!("first caller after cooldown must win canary");
        };
        assert!(matches!(
            ReadHealthCircuit::try_admit_read(&circuit, probe_time),
            ReadCircuitDecision::FastMiss
        ));

        // Simulates future cancellation / early return before completion.
        drop(first_canary);

        let ReadCircuitDecision::Canary(second_canary) =
            ReadHealthCircuit::try_admit_read(&circuit, probe_time)
        else {
            panic!("dropping the canary guard must release probe_in_flight");
        };
        circuit.record_canary_success(second_canary, None);
        assert!(!circuit.is_open());
    }

    #[test]
    fn read_circuit_escalates_when_finite_recovery_timeout_expires() {
        let fill = FillController::new(
            FillControlOptions::Adaptive(FillLimits::new(64_000, 100)),
            2,
            4096,
        )
        .unwrap()
        .unwrap();
        let origin = Instant::now();
        let circuit = ReadHealthCircuit::with_origin(origin, 4, Some(Duration::from_secs(12)));
        let mut sim = Simulation::new(16);
        let mut escalated_at = None;
        sim.after(Duration::ZERO, 0_u32);
        sim.run(|clock, step| {
            let now = origin + clock.now();
            match step {
                0 => {
                    for _ in 0..4 {
                        circuit.record_timeout(now, Some(&fill));
                    }
                    assert_eq!(fill.snapshot().pressure, FillPressure::Paused);
                    clock.after(Duration::from_secs(5), 1);
                }
                1 => {
                    let ReadCircuitDecision::Canary(canary) = circuit.try_admit_read_ref(now)
                    else {
                        panic!("canary 1 expected at 5s");
                    };
                    // 5s < 12s budget -> backoff doubles to 10s (until 15s).
                    assert_eq!(
                        circuit.record_canary_timeout(canary, now, Some(&fill)),
                        ReadTimeoutOutcome::Open
                    );
                    clock.after(Duration::from_secs(10), 2);
                }
                2 => {
                    let ReadCircuitDecision::Canary(canary) = circuit.try_admit_read_ref(now)
                    else {
                        panic!("canary 2 expected at 15s");
                    };
                    // 15s >= 12s budget -> escalate and release fill pause.
                    assert_eq!(
                        circuit.record_canary_timeout(canary, now, Some(&fill)),
                        ReadTimeoutOutcome::RecoveryExhausted
                    );
                    assert_eq!(fill.snapshot().pressure, FillPressure::Healthy);
                    escalated_at = Some(clock.now());
                }
                _ => unreachable!(),
            }
        });
        assert_eq!(escalated_at, Some(Duration::from_secs(15)));
    }
}
