// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

mod writer;

pub(crate) use writer::check_encode_fault;
#[cfg(any(test, feature = "test-util"))]
pub use writer::{encode, encode_traces, encode_with};
pub use writer::{trace_writer_properties, ParquetWriter};
