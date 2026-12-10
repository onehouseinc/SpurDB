// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Random fault injection (`SPURDB_DEBUG_FAILURE_INJECTION=decode:0.01,encode:0.005,put:0.02`),
//! for proving the failure paths lose no data. A bad spec fails startup.
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Stage {
    Decode,
    Encode,
    Put,
}

impl Stage {
    fn parse(s: &str) -> Option<Self> {
        match s {
            "decode" => Some(Stage::Decode),
            "encode" => Some(Stage::Encode),
            "put" => Some(Stage::Put),
            _ => None,
        }
    }
}

/// Parts-per-million, so the hot path compares integers.
#[derive(Debug, Default)]
pub struct Faults {
    decode_ppm: u32,
    encode_ppm: u32,
    put_ppm: u32,
    /// A no-loss result proves nothing if no fault fired.
    fired: [AtomicU64; 3],
}

impl Faults {
    pub fn from_env() -> Result<Self, String> {
        let raw = match std::env::var("SPURDB_DEBUG_FAILURE_INJECTION") {
            Err(_) => return Ok(Self::default()),
            Ok(v) => v,
        };
        let raw = raw.trim();
        if raw.is_empty() || raw == "off" {
            return Ok(Self::default());
        }
        let mut f = Self::default();
        for part in raw.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let (name, prob) = part.split_once(':').ok_or_else(|| {
                format!("SPURDB_DEBUG_FAILURE_INJECTION: expected stage:probability, got {part}")
            })?;
            let stage = Stage::parse(name.trim())
                .ok_or_else(|| format!("SPURDB_DEBUG_FAILURE_INJECTION: unknown stage {name}"))?;
            let p: f64 = prob
                .trim()
                .parse()
                .map_err(|_| format!("SPURDB_DEBUG_FAILURE_INJECTION: bad probability {prob}"))?;
            if !(0.0..=1.0).contains(&p) {
                return Err(format!(
                    "SPURDB_DEBUG_FAILURE_INJECTION: {name} probability {p} not in 0..=1"
                ));
            }
            let ppm = (p * 1_000_000.0).round() as u32;
            match stage {
                Stage::Decode => f.decode_ppm = ppm,
                Stage::Encode => f.encode_ppm = ppm,
                Stage::Put => f.put_ppm = ppm,
            }
        }
        Ok(f)
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn enabled(&self) -> bool {
        self.decode_ppm | self.encode_ppm | self.put_ppm != 0
    }

    fn ppm(&self, stage: Stage) -> u32 {
        match stage {
            Stage::Decode => self.decode_ppm,
            Stage::Encode => self.encode_ppm,
            Stage::Put => self.put_ppm,
        }
    }

    /// No allocation, lock or dependency on the request path.
    pub fn hits(&self, stage: Stage) -> bool {
        let ppm = self.ppm(stage);
        if ppm == 0 {
            return false;
        }
        if next_u32() % 1_000_000 < ppm {
            self.fired[stage as usize].fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn fired(&self, stage: Stage) -> u64 {
        self.fired[stage as usize].load(Ordering::Relaxed)
    }
}

thread_local! {
    static SEED: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

fn next_u32() -> u32 {
    SEED.with(|s| {
        let mut x = s.get();
        if x == 0 {
            let tid = s as *const _ as usize as u32;
            x = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(0x9E37_79B9)
                ^ tid.rotate_left(16);
            if x == 0 {
                x = 0x9E37_79B9;
            }
        }
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        s.set(x);
        x
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Env is process-global; env-reading tests serialise on this.
    static ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn faults(decode: u32, encode: u32, put: u32) -> Faults {
        Faults {
            decode_ppm: decode,
            encode_ppm: encode,
            put_ppm: put,
            ..Default::default()
        }
    }

    #[test]
    fn zero_probability_never_fires() {
        let f = faults(0, 0, 0);
        for _ in 0..10_000 {
            assert!(!f.hits(Stage::Decode));
            assert!(!f.hits(Stage::Put));
        }
        assert!(!f.enabled());
    }

    #[test]
    fn certain_probability_always_fires() {
        let f = faults(1_000_000, 0, 0);
        for _ in 0..1_000 {
            assert!(f.hits(Stage::Decode));
        }
        assert_eq!(f.fired(Stage::Decode), 1_000);
    }

    #[test]
    fn observed_rate_tracks_the_configured_one() {
        let f = faults(50_000, 0, 0); // 5%
        let n = 200_000;
        let hits = (0..n).filter(|_| f.hits(Stage::Decode)).count();
        let rate = hits as f64 / n as f64;
        assert!(
            (0.045..0.055).contains(&rate),
            "5% configured, observed {rate:.4} over {n} draws"
        );
    }

    #[test]
    fn stages_are_independent() {
        let f = faults(1_000_000, 0, 0);
        assert!(f.hits(Stage::Decode));
        assert!(
            !f.hits(Stage::Encode),
            "encode must not inherit decode's rate"
        );
        assert!(!f.hits(Stage::Put), "put must not inherit decode's rate");
    }

    #[test]
    fn bad_config_is_a_hard_error() {
        let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        for bad in [
            "decode",
            "decode:2",
            "decode:-0.1",
            "nosuch:0.1",
            "decode:abc",
        ] {
            unsafe { std::env::set_var("SPURDB_DEBUG_FAILURE_INJECTION", bad) };
            assert!(
                Faults::from_env().is_err(),
                "{bad:?} should be rejected, not silently ignored"
            );
        }
        unsafe { std::env::remove_var("SPURDB_DEBUG_FAILURE_INJECTION") };
    }

    #[test]
    fn parses_a_multi_stage_spec() {
        let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        unsafe { std::env::set_var("SPURDB_DEBUG_FAILURE_INJECTION", "decode:0.01, put:0.5") };
        let f = Faults::from_env().expect("valid spec");
        assert_eq!(f.decode_ppm, 10_000);
        assert_eq!(f.put_ppm, 500_000);
        assert_eq!(f.encode_ppm, 0);
        assert!(f.enabled());
        unsafe { std::env::remove_var("SPURDB_DEBUG_FAILURE_INJECTION") };
    }

    #[test]
    fn absent_and_off_both_disable() {
        let _g = ENV.lock().unwrap_or_else(|e| e.into_inner());
        unsafe { std::env::remove_var("SPURDB_DEBUG_FAILURE_INJECTION") };
        assert!(!Faults::from_env().unwrap().enabled());
        unsafe { std::env::set_var("SPURDB_DEBUG_FAILURE_INJECTION", "off") };
        assert!(!Faults::from_env().unwrap().enabled());
        unsafe { std::env::remove_var("SPURDB_DEBUG_FAILURE_INJECTION") };
    }
}
