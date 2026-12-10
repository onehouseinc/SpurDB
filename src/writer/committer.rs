// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::error::SinkError;
#[cfg(any(test, feature = "test-util"))]
use std::sync::Arc;

#[async_trait::async_trait]
pub trait Committer: Send + Sync {
    type Table: Send + Sync;
    type Catalog: Send + Sync + ?Sized;
    type Ident: Send + Sync;
    type Request: Send;

    fn table(&self) -> Self::Table;
    #[cfg(any(test, feature = "test-util"))]
    fn catalog(&self) -> Arc<Self::Catalog>;
    #[cfg(any(test, feature = "test-util"))]
    fn ident(&self) -> &Self::Ident;

    /// Success confirms ownership handoff; publication may complete later.
    async fn register(&self, request: Self::Request) -> Result<(), SinkError>;
}
