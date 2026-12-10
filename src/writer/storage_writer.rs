// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::error::SinkError;

/// Writes encoded bytes to a worker-generated relative path; success means the write completed.
#[async_trait::async_trait]
pub trait StorageWriter: Send + Sync {
    async fn write(&self, path: &str, bytes: Vec<u8>) -> Result<(), SinkError>;
}
