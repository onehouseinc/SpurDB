// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    /// A data or schema problem; retrying will not help.
    #[error("encode failed: {0}")]
    Encode(String),
    #[error("flush failed: {0}")]
    Flush(String),
    #[error("storage: {0}")]
    Storage(String),
    /// Another writer took over the Hudi instant, or may have.
    #[cfg(feature = "hudi")]
    #[error("storage: {0}")]
    InstantLost(String),
    #[error("overloaded: {buffered} bytes buffered, limit {limit}")]
    Overloaded { buffered: usize, limit: usize },
}
