// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Durable local file writes.

use crate::common::error::SinkError;
use crate::writer::storage_writer::StorageWriter;
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub struct LocalStorage {
    root: PathBuf,
}

impl LocalStorage {
    pub fn new(root: impl AsRef<Path>) -> Self {
        Self {
            root: root.as_ref().to_path_buf(),
        }
    }
}

#[async_trait::async_trait]
impl StorageWriter for LocalStorage {
    async fn write(&self, name: &str, bytes: Vec<u8>) -> Result<(), SinkError> {
        use tokio::io::AsyncWriteExt;
        let path = self.root.join(name);
        let parent = path.parent().expect("file has a parent");
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(storage_error)?;
        let temporary = path.with_extension("parquet.tmp");
        let result = async {
            let mut file = tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temporary)
                .await?;
            file.write_all(&bytes).await?;
            file.flush().await?;
            file.sync_all().await?;
            drop(file);
            tokio::fs::rename(&temporary, &path).await
        }
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(&temporary).await;
        }
        result.map_err(storage_error)
    }
}

fn storage_error(error: std::io::Error) -> SinkError {
    SinkError::Storage(error.to_string())
}
