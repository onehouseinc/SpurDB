// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Span records, column values and writer file identities.

use std::collections::HashMap;

/// `trace_id:span_id`, stable across re-sends.
#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RecordKey {
    pub trace_id: String,
    pub span_id: String,
}

#[cfg(any(test, feature = "test-util"))]
impl std::fmt::Display for RecordKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.trace_id, self.span_id)
    }
}

#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Table {
    Traces,
}

/// Used in every object name so replicas sharing a prefix never collide.
pub fn writer_id() -> String {
    // Per sink, not per process: two sinks in one process both start at zero.
    static SEQ: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let instance = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{}-{instance:04x}", host_id())
}

fn host_id() -> &'static str {
    static ID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    ID.get_or_init(|| {
        let host = std::env::var("HOSTNAME")
            .ok()
            .map(|h| {
                h.chars()
                    .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
                    .take(40)
                    .collect::<String>()
            })
            .filter(|h| !h.is_empty());

        // Address-derived ids repeat when ASLR is off.
        let entropy = {
            use std::hash::{Hash, Hasher};
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let mut h = std::collections::hash_map::DefaultHasher::new();
            nanos.hash(&mut h);
            std::process::id().hash(&mut h);
            (h.finish() ^ nanos as u64) as u32
        };

        match host {
            Some(h) => format!("{h}-{entropy:08x}"),
            None => format!("{entropy:08x}"),
        }
    })
}

/// Column values by schema position. PartialEq is order-independent; determinism tests rely on it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Columns {
    slots: Vec<Option<Value>>,
    count: usize,
}

impl Columns {
    pub fn new() -> Self {
        Self {
            slots: Vec::new(),
            count: 0,
        }
    }

    /// Returns false when the name is not in the pinned schema.
    pub fn insert(&mut self, name: &'static str, value: Value) -> bool {
        let Some(i) = crate::common::schema::column_index(name) else {
            return false;
        };
        let i = i as usize;
        if self.slots.len() <= i {
            self.slots
                .resize(crate::common::schema::ALL_COLUMNS.len(), None);
        }
        if self.slots[i].is_none() {
            self.count += 1;
        }
        self.slots[i] = Some(value);
        true
    }

    pub fn insert_at(&mut self, i: usize, value: Value) {
        if self.slots.len() <= i {
            self.slots
                .resize(crate::common::schema::ALL_COLUMNS.len(), None);
        }
        if self.slots[i].is_none() {
            self.count += 1;
        }
        self.slots[i] = Some(value);
    }

    pub fn get(&self, name: &str) -> Option<&Value> {
        let i = crate::common::schema::column_index(name)? as usize;
        self.slots.get(i)?.as_ref()
    }

    pub fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn iter(&self) -> impl Iterator<Item = (&'static str, &Value)> + '_ {
        self.slots.iter().enumerate().filter_map(|(i, v)| {
            v.as_ref()
                .map(|v| (crate::common::schema::ALL_COLUMNS[i], v))
        })
    }

    pub fn keys(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.iter().map(|(k, _)| k)
    }
}

pub trait RowOut {
    fn set_str(&mut self, col: usize, v: &str);
    fn set_string(&mut self, col: usize, v: String) {
        self.set_str(col, &v);
    }
    fn set_i64(&mut self, col: usize, v: i64);
    fn set_bool(&mut self, col: usize, v: bool);
    fn set_str_list(&mut self, col: usize, v: Vec<String>);
    fn set_str_map(&mut self, col: usize, v: std::collections::BTreeMap<String, String>);
    fn set_i64_map(&mut self, col: usize, v: HashMap<String, i64>);
    fn set_f64_map(&mut self, col: usize, v: HashMap<String, f64>);
}

impl RowOut for Columns {
    fn set_str(&mut self, col: usize, v: &str) {
        self.insert_at(col, Value::Str(v.to_string()));
    }
    fn set_string(&mut self, col: usize, v: String) {
        self.insert_at(col, Value::Str(v));
    }
    fn set_i64(&mut self, col: usize, v: i64) {
        self.insert_at(col, Value::I64(v));
    }
    fn set_bool(&mut self, col: usize, v: bool) {
        self.insert_at(col, Value::Bool(v));
    }
    fn set_str_list(&mut self, col: usize, v: Vec<String>) {
        self.insert_at(col, Value::StrList(v));
    }
    fn set_str_map(&mut self, col: usize, v: std::collections::BTreeMap<String, String>) {
        self.insert_at(col, Value::StrMap(v));
    }
    fn set_i64_map(&mut self, col: usize, v: HashMap<String, i64>) {
        self.insert_at(col, Value::I64Map(v));
    }
    fn set_f64_map(&mut self, col: usize, v: HashMap<String, f64>) {
        self.insert_at(col, Value::F64Map(v));
    }
}

impl<'a> IntoIterator for &'a Columns {
    type Item = (&'static str, &'a Value);
    type IntoIter = Box<dyn Iterator<Item = (&'static str, &'a Value)> + 'a>;
    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

impl std::ops::Index<&str> for Columns {
    type Output = Value;
    fn index(&self, name: &str) -> &Value {
        self.get(name)
            .unwrap_or_else(|| panic!("column {name:?} is not set"))
    }
}

impl Extend<(&'static str, Value)> for Columns {
    fn extend<T: IntoIterator<Item = (&'static str, Value)>>(&mut self, it: T) {
        for (k, v) in it {
            self.insert(k, v);
        }
    }
}

impl FromIterator<(&'static str, Value)> for Columns {
    fn from_iter<T: IntoIterator<Item = (&'static str, Value)>>(it: T) -> Self {
        let mut c = Columns::new();
        for (k, v) in it {
            c.insert(k, v);
        }
        c
    }
}

#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Clone)]
pub struct SpanRecord {
    pub key: RecordKey,
    pub table: Table,
    /// The version field: newest wins on a duplicate key.
    pub written_at_micros: i64,
    pub columns: Columns,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    I64(i64),
    F64(f64),
    Str(String),
    StrList(Vec<String>),
    StrMap(std::collections::BTreeMap<String, String>),
    I64Map(HashMap<String, i64>),
    F64Map(HashMap<String, f64>),
}

pub use crate::common::error::SinkError;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_key_renders_as_composite_key() {
        let k = RecordKey {
            trace_id: "9f36cbb09e1e0d3dc63e363a6c9a5f1e".into(),
            span_id: "b7ad6b7169203331".into(),
        };
        assert_eq!(
            k.to_string(),
            "9f36cbb09e1e0d3dc63e363a6c9a5f1e:b7ad6b7169203331"
        );
    }
}

#[cfg(test)]
mod writer_id_tests {
    use super::writer_id;

    #[test]
    fn each_call_yields_a_distinct_id() {
        let a = writer_id();
        let b = writer_id();
        assert_ne!(a, b, "two sinks would collide on their first flush");
    }

    #[test]
    fn an_id_is_safe_in_an_object_key() {
        let id = writer_id();
        assert!(
            id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'),
            "id must be key-safe, got {id:?}"
        );
        assert!(!id.is_empty());
    }

    #[test]
    fn the_hostname_appears_when_set() {
        if let Ok(h) = std::env::var("HOSTNAME") {
            let clean: String = h
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
                .take(40)
                .collect();
            if !clean.is_empty() {
                assert!(
                    writer_id().starts_with(&clean),
                    "HOSTNAME should lead the id"
                );
            }
        }
    }
}
