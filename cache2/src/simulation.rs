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

//! Replayable, single-threaded schedules for private tests.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::env;
use std::fmt::Debug;
use std::num::NonZeroU32;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use hashcrew::xxhash::xxh3_64_with_seed;

use crate::fixtures::splitmix64;

/// Address each choice by scenario, stream and operation. Skipping a branch or
/// injecting an extra fault cannot advance another stream.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Seed(pub u64);

impl Seed {
    pub fn fork(self, name: &str) -> Self {
        Self(xxh3_64_with_seed(name.as_bytes(), self.0))
    }

    pub fn child(self, ordinal: u64) -> Self {
        Self(splitmix64(self.0 ^ splitmix64(ordinal)))
    }

    pub fn index(self, len: usize) -> usize {
        (self.0 % len as u64) as usize
    }
}

pub fn for_each_seed(scenario: &str, defaults: &[u64], mut run: impl FnMut(Seed)) {
    let mut replay = |root| {
        eprintln!("CACHE2_SIM_SEED={root} scenario={scenario}");
        run(Seed(root).fork(scenario));
    };
    match env::var("CACHE2_SIM_SEED") {
        Ok(list) => {
            for root in list.split(',') {
                replay(root.trim().parse().expect("expected a decimal u64 seed"));
            }
        }
        Err(env::VarError::NotPresent) => defaults.iter().copied().for_each(replay),
        Err(error) => panic!("invalid CACHE2_SIM_SEED: {error}"),
    }
}

/// A logical clock that jumps directly to the next event. Insertion order
/// breaks ties, including zero-delay events queued by another handler.
pub struct Simulation<E: Debug> {
    now: Duration,
    scheduled: usize,
    limit: usize,
    queue: BTreeMap<(Duration, usize), E>,
    recent: VecDeque<(Duration, usize, E)>,
}

impl<E: Debug + Copy> Simulation<E> {
    pub fn new(limit: usize) -> Self {
        Self {
            now: Duration::ZERO,
            scheduled: 0,
            limit,
            queue: BTreeMap::new(),
            recent: VecDeque::new(),
        }
    }

    pub fn now(&self) -> Duration {
        self.now
    }

    pub fn after(&mut self, delay: Duration, event: E) {
        assert!(
            self.scheduled < self.limit,
            "simulation event budget exhausted"
        );
        let at = self.now.checked_add(delay).expect("logical clock overflow");
        self.queue.insert((at, self.scheduled), event);
        self.scheduled += 1;
    }

    pub fn run(&mut self, dispatch: impl FnMut(&mut Self, E)) {
        let speed = match env::var("CACHE2_SIM_SPEED") {
            Err(env::VarError::NotPresent) => None,
            Ok(value) if value == "max" => None,
            Ok(value) => Some(
                value
                    .parse()
                    .expect("CACHE2_SIM_SPEED must be max or a positive u32"),
            ),
            Err(error) => panic!("invalid CACHE2_SIM_SPEED: {error}"),
        };
        let Some(speed) = speed else {
            return self.drive(None, |_| {}, dispatch);
        };
        let start = Instant::now();
        let origin = self.now;
        self.drive(
            Some(speed),
            |target| {
                if let Some(remaining) = target.checked_sub(start.elapsed()) {
                    thread::sleep(remaining);
                }
            },
            dispatch,
        );
        eprintln!(
            "target={speed}x logical={:?} elapsed={:?}",
            self.now - origin,
            start.elapsed()
        );
    }

    fn drive(
        &mut self,
        speed: Option<NonZeroU32>,
        mut wait_until: impl FnMut(Duration),
        mut dispatch: impl FnMut(&mut Self, E),
    ) {
        let origin = self.now;
        while let Some(((at, id), event)) = self.queue.pop_first() {
            // Pace absolute offsets so rounding and slow handlers never shift
            // later deadlines. The queue always retains full logical precision.
            if let Some(speed) = speed
                && at > self.now
            {
                wait_until((at - origin) / speed.get());
            }
            self.now = at;
            if self.recent.len() == 12 {
                self.recent.pop_front();
            }
            self.recent.push_back((at, id, event));
            dispatch(self, event);
        }
    }
}

impl<E: Debug> Drop for Simulation<E> {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!("recent events (time, id, event) = {:?}", self.recent);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accelerated_delivery_preserves_sub_tick_order_and_relative_deadlines() {
        let mut sim = Simulation::new(4);
        let second = Duration::from_secs(1);
        let tick = Duration::from_nanos(1);
        sim.after(second + tick, 2);
        sim.after(second, 1);
        let mut targets = Vec::new();
        let mut trace = Vec::new();
        sim.drive(
            NonZeroU32::new(1000),
            |target| targets.push(target),
            |clock, id| {
                trace.push((clock.now(), id));
                if id == 1 {
                    clock.after(tick, 3);
                    clock.after(second, 4);
                }
            },
        );
        assert_eq!(targets, [1, 1, 2].map(Duration::from_millis));
        assert_eq!(
            trace,
            [
                (second, 1),
                (second + tick, 2),
                (second + tick, 3),
                (second * 2, 4)
            ]
        );
    }

    #[test]
    fn replay_keeps_workload_choices_independent_of_faults() {
        fn trace(seed: Seed, inject: bool) -> Vec<(Duration, bool, u64)> {
            let mut sim = Simulation::new(64);
            for id in 0..32 {
                let delay = seed.fork("schedule").child(id).0 % 8;
                sim.after(Duration::from_millis(delay), (false, id));
            }
            let mut trace = Vec::new();
            sim.run(|clock, (fault, id)| {
                let stream = if fault { "fault" } else { "workload" };
                let choice = seed.fork(stream).child(id).0;
                trace.push((clock.now(), fault, choice));
                if inject && !fault {
                    clock.after(Duration::ZERO, (true, id));
                }
            });
            trace
        }

        for root in [Seed(0), Seed(u64::MAX)] {
            let mut injected = trace(root, true);
            assert_eq!(injected, trace(root, true));
            assert_ne!(injected, trace(root.child(1), true));
            injected.retain(|(_, fault, _)| !fault);
            assert_eq!(injected, trace(root, false));
        }
    }

    #[test]
    fn same_time_followups_wait_for_already_queued_events() {
        let mut sim = Simulation::new(4);
        let tick = Duration::from_nanos(1);
        sim.after(tick * 2, 4);
        sim.after(tick, 1);
        sim.after(tick, 2);
        let mut trace = Vec::new();
        sim.run(|clock, id| {
            trace.push((clock.now(), id));
            if id == 1 {
                clock.after(Duration::ZERO, 3);
            }
        });
        assert_eq!(trace, [(tick, 1), (tick, 2), (tick, 3), (tick * 2, 4)]);
    }

    #[test]
    #[should_panic(expected = "simulation event budget exhausted")]
    fn infinite_immediate_retries_exhaust_the_budget() {
        let mut sim = Simulation::new(32);
        sim.after(Duration::ZERO, ());
        sim.run(|clock, ()| clock.after(Duration::ZERO, ()));
    }
}
