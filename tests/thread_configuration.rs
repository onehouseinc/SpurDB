// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use spurdb::common::compute_resources;
const IO: &str = "SPURDB_WRITER_NUM_IO_THREADS";
#[test]
fn io_threads_default_to_cores_and_accept_positive_overrides() {
    temp_env::with_vars_unset([IO], || {
        assert_eq!(
            compute_resources::writer_io_threads().unwrap(),
            compute_resources::available_cores()
        )
    });
    for value in ["1", "3", " 5 "] {
        temp_env::with_var(IO, Some(value), || {
            assert_eq!(
                compute_resources::writer_io_threads().unwrap().get(),
                value.trim().parse::<usize>().unwrap()
            )
        });
    }
}
#[test]
fn io_threads_reject_zero_negative_fractional_and_malformed_counts() {
    for value in ["0", "-1", "0.01", "1.5", "abc", "NaN", "inf", ""] {
        temp_env::with_var(IO, Some(value), || {
            assert!(compute_resources::check_env().unwrap_err().contains(IO))
        });
    }
}
