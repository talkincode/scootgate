//! Per-backend circuit breaker with a single-probe half-open state and an
//! orthogonal 429 throttle cooldown (draft §9.1).
//!
//! Transport failures (pre-send connect/TLS failures, response-head timeouts,
//! and ambiguous mid-stream failures) count toward opening the circuit.
//! `429` only sets a short throttle cooldown and never counts as a transport
//! failure. Provider business `4xx`/`5xx` responses do not touch the breaker.
//!
//! All timing uses `tokio::time::Instant`, so unit tests drive transitions
//! deterministically under a paused runtime instead of asserting wall-clock
//! seconds.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;

use super::config::CircuitBreakerConfig;

#[derive(Debug)]
enum State {
    Closed {
        failures: VecDeque<Instant>,
    },
    Open {
        until: Instant,
    },
    /// Exactly one probe request may be in flight (draft: 半开单飞).
    HalfOpen {
        probe_inflight: bool,
    },
}

#[derive(Debug)]
struct Inner {
    state: State,
    throttled_until: Option<Instant>,
}

#[derive(Debug)]
pub struct CircuitBreaker {
    inner: Mutex<Inner>,
    failure_threshold: u32,
    failure_window: Duration,
    cooldown: Duration,
    throttle_cooldown: Duration,
}

/// Admission decision for one selection attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// Normal closed-circuit admission.
    Admitted,
    /// Admitted as the single half-open probe; its outcome decides the
    /// open/closed transition.
    AdmittedProbe,
    /// Circuit open, another probe in flight, or throttle cooldown active.
    Rejected,
}

impl CircuitBreaker {
    pub fn new(config: &CircuitBreakerConfig) -> Self {
        CircuitBreaker {
            inner: Mutex::new(Inner {
                state: State::Closed {
                    failures: VecDeque::new(),
                },
                throttled_until: None,
            }),
            failure_threshold: config.failure_threshold,
            failure_window: Duration::from_secs(config.failure_window_secs),
            cooldown: Duration::from_secs(config.cooldown_secs),
            throttle_cooldown: Duration::from_secs(config.throttle_cooldown_secs),
        }
    }

    /// Tries to admit one request. `AdmittedProbe` reserves the half-open
    /// probe slot; the caller must report the outcome (or `release_probe`)
    /// exactly once.
    pub fn try_admit(&self, now: Instant) -> Admission {
        let mut inner = self.inner.lock().expect("circuit lock");
        if let Some(until) = inner.throttled_until {
            if now < until {
                return Admission::Rejected;
            }
            inner.throttled_until = None;
        }
        match &mut inner.state {
            State::Closed { .. } => Admission::Admitted,
            State::Open { until } => {
                if now >= *until {
                    inner.state = State::HalfOpen {
                        probe_inflight: true,
                    };
                    Admission::AdmittedProbe
                } else {
                    Admission::Rejected
                }
            }
            State::HalfOpen { probe_inflight } => {
                if *probe_inflight {
                    Admission::Rejected
                } else {
                    *probe_inflight = true;
                    Admission::AdmittedProbe
                }
            }
        }
    }

    /// Records a successful exchange (a provider response head arrived).
    pub fn on_success(&self, _now: Instant) {
        let mut inner = self.inner.lock().expect("circuit lock");
        match &mut inner.state {
            State::Closed { failures } => failures.clear(),
            State::HalfOpen { .. } => {
                inner.state = State::Closed {
                    failures: VecDeque::new(),
                };
            }
            State::Open { .. } => {}
        }
    }

    /// Records a transport failure. Returns `true` when this failure opened
    /// the circuit.
    pub fn on_transport_failure(&self, now: Instant) -> bool {
        let mut inner = self.inner.lock().expect("circuit lock");
        match &mut inner.state {
            State::Closed { failures } => {
                failures.push_back(now);
                while let Some(first) = failures.front() {
                    if now.duration_since(*first) > self.failure_window {
                        failures.pop_front();
                    } else {
                        break;
                    }
                }
                if failures.len() as u32 >= self.failure_threshold {
                    inner.state = State::Open {
                        until: now + self.cooldown,
                    };
                    true
                } else {
                    false
                }
            }
            State::HalfOpen { .. } => {
                // The probe failed: back to open for another cooldown.
                inner.state = State::Open {
                    until: now + self.cooldown,
                };
                true
            }
            State::Open { .. } => false,
        }
    }

    /// Releases a reserved probe slot without an exchange outcome (e.g. the
    /// permit could not be acquired after admission).
    pub fn release_probe(&self) {
        let mut inner = self.inner.lock().expect("circuit lock");
        if let State::HalfOpen { probe_inflight } = &mut inner.state {
            *probe_inflight = false;
        }
    }

    /// Applies a provider 429: short cooldown, not a transport failure.
    pub fn on_throttle(&self, now: Instant) {
        let mut inner = self.inner.lock().expect("circuit lock");
        inner.throttled_until = Some(now + self.throttle_cooldown);
        // A throttled probe still resolves the half-open state: the backend
        // is reachable, so close the circuit and let the throttle cooldown
        // gate new selections.
        if matches!(inner.state, State::HalfOpen { .. }) {
            inner.state = State::Closed {
                failures: VecDeque::new(),
            };
        }
    }

    /// Whether a selection attempt could currently be admitted; used by the
    /// candidate filter. Does not reserve the probe slot.
    pub fn selectable(&self, now: Instant) -> bool {
        let inner = self.inner.lock().expect("circuit lock");
        if let Some(until) = inner.throttled_until {
            if now < until {
                return false;
            }
        }
        match &inner.state {
            State::Closed { .. } => true,
            State::Open { until } => now >= *until,
            State::HalfOpen { probe_inflight } => !probe_inflight,
        }
    }

    #[cfg(test)]
    fn state_label(&self) -> &'static str {
        match self.inner.lock().expect("circuit lock").state {
            State::Closed { .. } => "closed",
            State::Open { .. } => "open",
            State::HalfOpen { .. } => "half_open",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn breaker() -> CircuitBreaker {
        CircuitBreaker::new(&CircuitBreakerConfig {
            failure_threshold: 3,
            failure_window_secs: 30,
            cooldown_secs: 30,
            half_open_max_requests: 1,
            throttle_cooldown_secs: 10,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn opens_after_threshold_failures_within_window() {
        let cb = breaker();
        let now = Instant::now();
        assert!(!cb.on_transport_failure(now));
        assert!(!cb.on_transport_failure(now));
        assert!(cb.on_transport_failure(now), "third failure must open");
        assert_eq!(cb.state_label(), "open");
        assert_eq!(cb.try_admit(now), Admission::Rejected);
    }

    #[tokio::test(start_paused = true)]
    async fn failures_outside_window_do_not_open() {
        let cb = breaker();
        let start = Instant::now();
        assert!(!cb.on_transport_failure(start));
        assert!(!cb.on_transport_failure(start));
        tokio::time::advance(Duration::from_secs(31)).await;
        let later = Instant::now();
        // The first two failures aged out of the 30s window.
        assert!(!cb.on_transport_failure(later));
        assert_eq!(cb.state_label(), "closed");
    }

    #[tokio::test(start_paused = true)]
    async fn half_open_admits_exactly_one_probe() {
        let cb = breaker();
        let now = Instant::now();
        for _ in 0..3 {
            cb.on_transport_failure(now);
        }
        tokio::time::advance(Duration::from_secs(30)).await;
        let after = Instant::now();
        assert_eq!(cb.try_admit(after), Admission::AdmittedProbe);
        assert_eq!(cb.state_label(), "half_open");
        assert_eq!(
            cb.try_admit(after),
            Admission::Rejected,
            "second probe must be rejected while one is in flight"
        );
        cb.on_success(after);
        assert_eq!(cb.state_label(), "closed");
        assert_eq!(cb.try_admit(after), Admission::Admitted);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_probe_reopens_for_another_cooldown() {
        let cb = breaker();
        let now = Instant::now();
        for _ in 0..3 {
            cb.on_transport_failure(now);
        }
        tokio::time::advance(Duration::from_secs(30)).await;
        let probe_time = Instant::now();
        assert_eq!(cb.try_admit(probe_time), Admission::AdmittedProbe);
        assert!(cb.on_transport_failure(probe_time));
        assert_eq!(cb.state_label(), "open");
        assert_eq!(cb.try_admit(probe_time), Admission::Rejected);
        tokio::time::advance(Duration::from_secs(30)).await;
        assert_eq!(cb.try_admit(Instant::now()), Admission::AdmittedProbe);
    }

    #[tokio::test(start_paused = true)]
    async fn released_probe_slot_can_be_retaken() {
        let cb = breaker();
        let now = Instant::now();
        for _ in 0..3 {
            cb.on_transport_failure(now);
        }
        tokio::time::advance(Duration::from_secs(30)).await;
        let after = Instant::now();
        assert_eq!(cb.try_admit(after), Admission::AdmittedProbe);
        cb.release_probe();
        assert_eq!(cb.try_admit(after), Admission::AdmittedProbe);
    }

    #[tokio::test(start_paused = true)]
    async fn throttle_rejects_without_counting_failures() {
        let cb = breaker();
        let now = Instant::now();
        cb.on_throttle(now);
        assert_eq!(cb.try_admit(now), Admission::Rejected);
        assert!(!cb.selectable(now));
        assert_eq!(cb.state_label(), "closed", "throttle is not open");
        tokio::time::advance(Duration::from_secs(10)).await;
        let after = Instant::now();
        assert_eq!(cb.try_admit(after), Admission::Admitted);
        // Throttles never contributed to the failure window.
        assert!(!cb.on_transport_failure(after));
        assert!(!cb.on_transport_failure(after));
        assert_eq!(cb.state_label(), "closed");
    }

    #[tokio::test(start_paused = true)]
    async fn success_clears_the_failure_window() {
        let cb = breaker();
        let now = Instant::now();
        cb.on_transport_failure(now);
        cb.on_transport_failure(now);
        cb.on_success(now);
        assert!(!cb.on_transport_failure(now));
        assert!(!cb.on_transport_failure(now));
        assert_eq!(cb.state_label(), "closed");
    }
}
