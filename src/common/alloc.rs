// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! jemalloc as the global allocator (`jemalloc` feature). See docs/configurations.md.

use std::ffi::c_char;

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[repr(transparent)]
pub struct MallocConf(*const c_char);
unsafe impl Sync for MallocConf {}

/// Keeps large short-lived flush buffers out of the oversize arena. `_RJEM_MALLOC_CONF` overrides.
pub const DEFAULT_CONF: &std::ffi::CStr =
    c"oversize_threshold:0,dirty_decay_ms:60000,muzzy_decay_ms:60000";

#[allow(non_upper_case_globals)]
#[export_name = "_rjem_malloc_conf"]
pub static malloc_conf: MallocConf = MallocConf(DEFAULT_CONF.as_ptr());

#[cfg(test)]
mod tests {
    use tikv_jemalloc_ctl::raw;

    fn opt<T: Copy>(name: &[u8]) -> T {
        unsafe { raw::read::<T>(name).expect("mallctl read") }
    }

    #[test]
    fn baked_conf_reached_jemalloc() {
        assert_eq!(opt::<usize>(b"opt.oversize_threshold\0"), 0);
        assert_eq!(opt::<isize>(b"opt.dirty_decay_ms\0"), 60_000);
        assert_eq!(opt::<isize>(b"opt.muzzy_decay_ms\0"), 60_000);
    }
}
