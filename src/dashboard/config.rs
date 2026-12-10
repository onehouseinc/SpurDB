// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Dashboard configuration, read once at startup.

use std::path::PathBuf;
use std::time::Duration;

use crate::common::config::{parse, string, ConfigError};

#[derive(Debug, Clone)]
pub struct UiConfig {
    /// `SPURDB_DASHBOARD_HOST`
    pub addr: String,
    /// `SPURDB_DASHBOARD_METRICS_ADDR`
    pub metrics_addr: String,
    /// `SPURDB_DASHBOARD_MODEL_PRICES`
    pub model_prices: Option<PathBuf>,
    /// `SPURDB_DASHBOARD_QUERY_TIMEOUT_MS`: above the reader's default, so its own timeout usually wins.
    pub read_timeout: Duration,
}

pub fn ui_config_from_env() -> Result<UiConfig, ConfigError> {
    let read_timeout_ms: u64 = parse("SPURDB_DASHBOARD_QUERY_TIMEOUT_MS", 75_000)?;
    if read_timeout_ms == 0 {
        return Err(ConfigError::OutOfRange {
            var: "SPURDB_DASHBOARD_QUERY_TIMEOUT_MS",
            message: "must be above 0".into(),
        });
    }
    Ok(UiConfig {
        addr: string("SPURDB_DASHBOARD_HOST", "0.0.0.0:8080"),
        metrics_addr: string("SPURDB_DASHBOARD_METRICS_ADDR", "0.0.0.0:9465"),
        model_prices: Some(string("SPURDB_DASHBOARD_MODEL_PRICES", ""))
            .filter(|p| !p.is_empty())
            .map(PathBuf::from),
        read_timeout: Duration::from_millis(read_timeout_ms),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const VARS: [&str; 4] = [
        "SPURDB_DASHBOARD_QUERY_TIMEOUT_MS",
        "SPURDB_DASHBOARD_HOST",
        "SPURDB_DASHBOARD_METRICS_ADDR",
        "SPURDB_DASHBOARD_MODEL_PRICES",
    ];

    fn env(vars: &[(&str, &str)]) -> Result<UiConfig, ConfigError> {
        let mut all: Vec<(&str, Option<String>)> = VARS.iter().map(|k| (*k, None)).collect();
        for (k, v) in vars {
            all.retain(|(n, _)| n != k);
            all.push((k, Some(v.to_string())));
        }
        temp_env::with_vars(all, ui_config_from_env)
    }

    #[test]
    fn defaults_need_no_settings() {
        let c = env(&[]).expect("config");
        assert_eq!(c.addr, "0.0.0.0:8080");
        assert_eq!(c.metrics_addr, "0.0.0.0:9465");
        assert_eq!(c.model_prices, None);
        assert_eq!(c.read_timeout, Duration::from_secs(75));
    }

    #[test]
    fn overrides_are_taken() {
        let c = env(&[
            ("SPURDB_DASHBOARD_HOST", "127.0.0.1:1"),
            ("SPURDB_DASHBOARD_METRICS_ADDR", "127.0.0.1:2"),
            ("SPURDB_DASHBOARD_MODEL_PRICES", "/etc/prices.toml"),
            ("SPURDB_DASHBOARD_QUERY_TIMEOUT_MS", "1500"),
        ])
        .expect("config");
        assert_eq!(c.read_timeout, Duration::from_millis(1500));
        assert_eq!(
            (c.addr.as_str(), c.metrics_addr.as_str()),
            ("127.0.0.1:1", "127.0.0.1:2")
        );
        assert_eq!(c.model_prices, Some(PathBuf::from("/etc/prices.toml")));
    }

    #[test]
    fn a_zero_read_timeout_is_rejected() {
        let e = env(&[("SPURDB_DASHBOARD_QUERY_TIMEOUT_MS", "0")]).expect_err("zero");
        assert!(
            matches!(
                e,
                ConfigError::OutOfRange {
                    var: "SPURDB_DASHBOARD_QUERY_TIMEOUT_MS",
                    ..
                }
            ),
            "{e}"
        );
    }
}
