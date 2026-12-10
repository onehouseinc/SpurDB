// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Write rate limiting: one token bucket per writer, answered with 429 and `Retry-After`.

use std::sync::Mutex;
use std::time::{Duration, Instant};

pub use crate::common::config::RateLimitConfig;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Decision {
    Allow {
        remaining: u32,
    },
    Deny {
        retry_after_secs: u64,
        reset_after: Duration,
    },
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

pub struct RateLimiter {
    config: RateLimitConfig,
    bucket: Mutex<Option<Bucket>>,
}

impl RateLimiter {
    pub fn new(config: RateLimitConfig) -> Self {
        Self {
            config,
            bucket: Mutex::new(None),
        }
    }

    pub fn config(&self) -> RateLimitConfig {
        self.config
    }

    pub fn check_at(&self, now: Instant) -> Decision {
        let mut bucket = self.bucket.lock().unwrap();
        let bucket = bucket.get_or_insert(Bucket {
            tokens: self.config.burst,
            last: now,
        });

        let elapsed = now.saturating_duration_since(bucket.last).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.config.per_second).min(self.config.burst);
        bucket.last = now;

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            Decision::Allow {
                remaining: bucket.tokens as u32,
            }
        } else {
            let deficit = 1.0 - bucket.tokens;
            let wait = Duration::from_secs_f64(deficit / self.config.per_second);
            Decision::Deny {
                // Ceil, so a client honouring Retry-After is not denied again.
                retry_after_secs: wait.as_secs_f64().ceil().max(1.0) as u64,
                reset_after: wait,
            }
        }
    }

    pub fn check(&self) -> Decision {
        self.check_at(Instant::now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limiter(per_second: f64, burst: f64) -> RateLimiter {
        RateLimiter::new(RateLimitConfig { per_second, burst })
    }

    #[test]
    fn defaults_scale_with_effective_cores() {
        let config = RateLimitConfig::default();
        assert_eq!(
            config.per_second,
            500.0 * crate::common::compute_resources::available_cores().get() as f64
        );
        assert_eq!(config.burst, config.per_second * 2.0);
    }

    #[test]
    fn a_new_limiter_starts_with_a_full_bucket() {
        let l = limiter(1.0, 5.0);
        let t = Instant::now();
        for i in 0..5 {
            assert!(
                matches!(l.check_at(t), Decision::Allow { .. }),
                "request {i} denied"
            );
        }
    }

    #[test]
    fn burst_is_capped_then_denied() {
        let l = limiter(1.0, 3.0);
        let t = Instant::now();
        for _ in 0..3 {
            assert!(matches!(l.check_at(t), Decision::Allow { .. }));
        }
        let Decision::Deny {
            retry_after_secs, ..
        } = l.check_at(t)
        else {
            panic!("fourth request should be denied")
        };
        assert!(retry_after_secs >= 1, "Retry-After must be at least 1s");
    }

    #[test]
    fn tokens_refill_over_time() {
        let l = limiter(2.0, 2.0);
        let t = Instant::now();
        l.check_at(t);
        l.check_at(t);
        assert!(matches!(l.check_at(t), Decision::Deny { .. }));

        let later = t + Duration::from_secs(1);
        assert!(matches!(l.check_at(later), Decision::Allow { .. }));
        assert!(matches!(l.check_at(later), Decision::Allow { .. }));
        assert!(matches!(l.check_at(later), Decision::Deny { .. }));
    }

    #[test]
    fn refill_never_exceeds_burst() {
        let l = limiter(10.0, 3.0);
        let t = Instant::now();
        let much_later = t + Duration::from_secs(3600);
        for _ in 0..3 {
            assert!(matches!(l.check_at(much_later), Decision::Allow { .. }));
        }
        assert!(matches!(l.check_at(much_later), Decision::Deny { .. }));
    }

    #[test]
    fn honouring_retry_after_succeeds() {
        let l = limiter(2.0, 1.0);
        let t = Instant::now();
        l.check_at(t);
        let Decision::Deny {
            retry_after_secs, ..
        } = l.check_at(t)
        else {
            panic!("should be denied")
        };

        let after_waiting = t + Duration::from_secs(retry_after_secs);
        assert!(
            matches!(l.check_at(after_waiting), Decision::Allow { .. }),
            "a client that waits Retry-After must be admitted"
        );
    }

    #[test]
    fn remaining_counts_down() {
        let l = limiter(1.0, 10.0);
        let t = Instant::now();
        let Decision::Allow { remaining: first } = l.check_at(t) else {
            panic!()
        };
        let Decision::Allow { remaining: second } = l.check_at(t) else {
            panic!()
        };
        assert!(second < first, "{second} should be below {first}");
    }
}
