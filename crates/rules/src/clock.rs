//! Clock abstraction for deterministic time handling in tests and production.
//!
//! Provides a trait-based abstraction over time access, allowing tests to inject
//! fake clocks while production code uses wall-clock time. This enables deterministic
//! evaluation of time-dependent rules (TimeWindow, cooldowns, idle-rule thresholds)
//! without relying on tokio::time::start_paused or other test-specific infrastructure.

use chrono::{DateTime, Utc};
use std::sync::{Arc, Mutex};

/// Clock abstraction for time-dependent logic.
///
/// Production code uses `RealClock`, while tests inject `FixedClock` or `IncrementingClock`
/// to control the perceived passage of time deterministically.
pub trait Clock: Send + Sync {
    /// Return the current time.
    fn now(&self) -> DateTime<Utc>;
}

/// Real wall-clock implementation using `chrono::Utc::now()`.
#[derive(Clone, Copy, Debug)]
pub struct RealClock;

impl Clock for RealClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// Test clock that always returns a fixed time.
#[derive(Clone, Debug)]
pub struct FixedClock {
    time: DateTime<Utc>,
}

impl FixedClock {
    /// Create a fixed clock that always returns `time`.
    pub fn at(time: DateTime<Utc>) -> Self {
        FixedClock { time }
    }
}

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.time
    }
}

/// Test clock that advances by a fixed amount on each call.
#[derive(Clone, Debug)]
pub struct IncrementingClock {
    start: DateTime<Utc>,
    increment: chrono::Duration,
    state: Arc<Mutex<u64>>,
}

impl IncrementingClock {
    /// Create a clock that starts at `start_time` and advances by `increment` on each call.
    pub fn starting_at(start_time: DateTime<Utc>, increment: chrono::Duration) -> Self {
        IncrementingClock {
            start: start_time,
            increment,
            state: Arc::new(Mutex::new(0)),
        }
    }
}

impl Clock for IncrementingClock {
    fn now(&self) -> DateTime<Utc> {
        let mut count = self.state.lock().unwrap();
        let current = self.start + (self.increment * *count as i32);
        *count += 1;
        current
    }
}

/// Get the default production clock implementation.
pub fn production_clock() -> Arc<dyn Clock> {
    Arc::new(RealClock)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_clock_always_returns_same_time() {
        let time = Utc::now();
        let clock = FixedClock::at(time);

        assert_eq!(clock.now(), time);
        assert_eq!(clock.now(), time);
        assert_eq!(clock.now(), time);
    }

    #[test]
    fn incrementing_clock_advances_by_duration() {
        let start = Utc::now();
        let one_hour = chrono::Duration::hours(1);
        let clock = IncrementingClock::starting_at(start, one_hour);

        assert_eq!(clock.now(), start);
        assert_eq!(clock.now(), start + one_hour);
        assert_eq!(clock.now(), start + one_hour * 2);
    }
}
