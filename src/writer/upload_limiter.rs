// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::error::SinkError;
use tokio::sync::{Semaphore, SemaphorePermit};

pub struct UploadLimiter {
    slots: Semaphore,
}

impl UploadLimiter {
    pub fn new(maximum: usize) -> Result<Self, SinkError> {
        if maximum == 0 || maximum > Semaphore::MAX_PERMITS {
            return Err(SinkError::Storage(
                "file upload limit is out of range".into(),
            ));
        }
        Ok(Self {
            slots: Semaphore::new(maximum),
        })
    }

    pub async fn acquire(&self) -> Result<SemaphorePermit<'_>, SinkError> {
        self.slots
            .acquire()
            .await
            .map_err(|_| SinkError::Storage("file upload limiter closed".into()))
    }
}

impl Default for UploadLimiter {
    fn default() -> Self {
        Self::new(crate::common::compute_resources::default_max_in_flight_file_uploads())
            .expect("default upload limit is valid")
    }
}

pub(crate) fn is_cloud_upload(path: &str) -> bool {
    path.split_once("://").is_some_and(|(scheme, _)| {
        ["s3", "s3a", "gs", "gcs"]
            .iter()
            .any(|cloud| scheme.eq_ignore_ascii_case(cloud))
    })
}
