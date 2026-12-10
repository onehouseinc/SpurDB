// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The pinned column schema: columnar writing needs every builder before the first row.

pub fn is_time_column(col: &str) -> bool {
    // Every timestamp column in docs/storage-and-data-models.md belongs here.
    matches!(
        col,
        "start_time" | "end_time" | "written_at" | "completion_start_time"
    )
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind {
    Bool,
    I64,
    Str,
    StrList,
    StrMap,
    JsonMap,
}

pub const VERSION_METADATA_KEY: &str = "spurdb.schema-version";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SchemaVersion {
    #[default]
    V1,
}

impl SchemaVersion {
    pub fn columns(self) -> &'static [(&'static str, Kind)] {
        match self {
            Self::V1 => V1_COLUMNS,
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::V1 => "V1",
        }
    }
}

impl std::str::FromStr for SchemaVersion {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "V1" => Ok(Self::V1),
            _ => Err("V1 is the only supported trace schema version"),
        }
    }
}

pub const V1_COLUMNS: &[(&str, Kind)] = &[
    ("trace_id", Kind::Str),
    ("span_id", Kind::Str),
    ("parent_span_id", Kind::Str),
    ("start_time", Kind::I64),
    ("end_time", Kind::I64),
    ("written_at", Kind::I64),
    ("event_bytes", Kind::I64),
    ("completion_start_time", Kind::I64),
    ("cost_details", Kind::JsonMap),
    ("environment", Kind::Str),
    ("is_app_root", Kind::Bool),
    ("observation_level", Kind::Str),
    ("model_parameters", Kind::Str),
    ("name", Kind::Str),
    ("prompt_name", Kind::Str),
    ("prompt_version", Kind::I64),
    ("provided_cost_details", Kind::JsonMap),
    ("provided_model_name", Kind::Str),
    ("provided_usage_details", Kind::JsonMap),
    ("release", Kind::Str),
    ("scope_name", Kind::Str),
    ("scope_version", Kind::Str),
    ("service_name", Kind::Str),
    ("service_version", Kind::Str),
    ("session_id", Kind::Str),
    ("status_message", Kind::Str),
    ("tags", Kind::StrList),
    ("telemetry_sdk_language", Kind::Str),
    ("telemetry_sdk_name", Kind::Str),
    ("telemetry_sdk_version", Kind::Str),
    ("trace_name", Kind::Str),
    ("type", Kind::Str),
    ("usage_details", Kind::JsonMap),
    ("user_id", Kind::Str),
    ("version", Kind::Str),
    ("input", Kind::Str),
    ("output", Kind::Str),
    ("metadata", Kind::StrMap),
    ("attributes", Kind::StrMap),
    ("resource_attributes", Kind::StrMap),
    ("scope_attributes", Kind::StrMap),
    ("events", Kind::Str),
    ("provider_name", Kind::Str),
];

pub fn v1() -> &'static [(&'static str, Kind)] {
    V1_COLUMNS
}

pub fn arrow_schema(version: SchemaVersion) -> arrow::datatypes::SchemaRef {
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use std::sync::Arc;
    let fields: Vec<Field> = version
        .columns()
        .iter()
        .map(|(name, kind)| {
            let data_type = if is_time_column(name) {
                DataType::Timestamp(TimeUnit::Microsecond, None)
            } else {
                match kind {
                    Kind::I64 => DataType::Int64,
                    Kind::Bool => DataType::Boolean,
                    Kind::StrMap => metadata_type(),
                    Kind::StrList => {
                        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
                    }
                    Kind::Str | Kind::JsonMap => DataType::Utf8,
                }
            };
            Field::new(*name, data_type, true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

pub fn metadata_type() -> arrow::datatypes::DataType {
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("keys", DataType::Utf8, false),
                    Field::new("values", DataType::Utf8, true),
                ]
                .into(),
            ),
            false,
        )),
        false,
    )
}

pub fn validate_arrow_schema(
    actual: &arrow::datatypes::Schema,
    version: SchemaVersion,
) -> Result<(), arrow::error::ArrowError> {
    let expected = arrow_schema(version);
    if actual.fields().len() != expected.fields().len() {
        return Err(arrow::error::ArrowError::SchemaError(format!(
            "{} trace schema requires {} columns, got {}",
            version.as_str(),
            expected.fields().len(),
            actual.fields().len()
        )));
    }
    for (index, (actual, expected)) in actual.fields().iter().zip(expected.fields()).enumerate() {
        if actual.name() != expected.name()
            || !actual.data_type().equals_datatype(expected.data_type())
            || actual.is_nullable() != expected.is_nullable()
        {
            return Err(arrow::error::ArrowError::SchemaError(format!(
                "{} trace schema column {index}: expected {expected:?}, got {actual:?}",
                version.as_str()
            )));
        }
    }
    Ok(())
}

pub fn validate_batches(
    batches: &[arrow::record_batch::RecordBatch],
    version: SchemaVersion,
) -> Result<(), arrow::error::ArrowError> {
    for batch in batches {
        validate_arrow_schema(batch.schema().as_ref(), version)?;
    }
    Ok(())
}

/// Fixed order, so `Columns` can index a flat Vec instead of hashing.
pub static ALL_COLUMNS: std::sync::LazyLock<Vec<&'static str>> =
    std::sync::LazyLock::new(|| V1_COLUMNS.iter().map(|(name, _)| *name).collect());

pub static COLUMN_INDEX: std::sync::LazyLock<std::collections::HashMap<&'static str, u16>> =
    std::sync::LazyLock::new(|| {
        ALL_COLUMNS
            .iter()
            .enumerate()
            .map(|(i, n)| (*n, i as u16))
            .collect()
    });

pub fn column_index(name: &str) -> Option<u16> {
    COLUMN_INDEX.get(name).copied()
}

/// Positions in `ALL_COLUMNS`; `col_consts_match_all_columns` pins them.
pub mod col {
    pub const TRACE_ID: usize = 0;
    pub const SPAN_ID: usize = 1;
    pub const PARENT_SPAN_ID: usize = 2;
    pub const START_TIME: usize = 3;
    pub const END_TIME: usize = 4;
    pub const WRITTEN_AT: usize = 5;
    pub const EVENT_BYTES: usize = 6;
    pub const COMPLETION_START_TIME: usize = 7;
    pub const COST_DETAILS: usize = 8;
    pub const ENVIRONMENT: usize = 9;
    pub const IS_APP_ROOT: usize = 10;
    pub const OBSERVATION_LEVEL: usize = 11;
    pub const MODEL_PARAMETERS: usize = 12;
    pub const NAME: usize = 13;
    pub const PROMPT_NAME: usize = 14;
    pub const PROMPT_VERSION: usize = 15;
    pub const PROVIDED_COST_DETAILS: usize = 16;
    pub const PROVIDED_MODEL_NAME: usize = 17;
    pub const PROVIDED_USAGE_DETAILS: usize = 18;
    pub const RELEASE: usize = 19;
    pub const SCOPE_NAME: usize = 20;
    pub const SCOPE_VERSION: usize = 21;
    pub const SERVICE_NAME: usize = 22;
    pub const SERVICE_VERSION: usize = 23;
    pub const SESSION_ID: usize = 24;
    pub const STATUS_MESSAGE: usize = 25;
    pub const TAGS: usize = 26;
    pub const TELEMETRY_SDK_LANGUAGE: usize = 27;
    pub const TELEMETRY_SDK_NAME: usize = 28;
    pub const TELEMETRY_SDK_VERSION: usize = 29;
    pub const TRACE_NAME: usize = 30;
    pub const TYPE: usize = 31;
    pub const USAGE_DETAILS: usize = 32;
    pub const USER_ID: usize = 33;
    pub const VERSION: usize = 34;
    pub const INPUT: usize = 35;
    pub const OUTPUT: usize = 36;
    pub const METADATA: usize = 37;
    pub const ATTRIBUTES: usize = 38;
    pub const RESOURCE_ATTRIBUTES: usize = 39;
    pub const SCOPE_ATTRIBUTES: usize = 40;
    pub const EVENTS: usize = 41;
    pub const PROVIDER_NAME: usize = 42;
}

pub(crate) fn check_schema_version(
    table: &iceberg::table::Table,
    schema_version: crate::common::schema::SchemaVersion,
) -> Result<(), crate::common::error::SinkError> {
    if let Some(found) = table
        .metadata()
        .properties()
        .get(crate::common::schema::VERSION_METADATA_KEY)
    {
        if found != schema_version.as_str() {
            return Err(crate::common::error::SinkError::Storage(format!(
                "unsupported trace schema version {found}; expected {}",
                schema_version.as_str()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod col_tests {
    #[test]
    fn col_consts_match_all_columns() {
        let pairs: &[(&str, usize)] = &[
            ("trace_id", super::col::TRACE_ID),
            ("span_id", super::col::SPAN_ID),
            ("parent_span_id", super::col::PARENT_SPAN_ID),
            ("start_time", super::col::START_TIME),
            ("end_time", super::col::END_TIME),
            ("written_at", super::col::WRITTEN_AT),
            ("event_bytes", super::col::EVENT_BYTES),
            ("completion_start_time", super::col::COMPLETION_START_TIME),
            ("cost_details", super::col::COST_DETAILS),
            ("environment", super::col::ENVIRONMENT),
            ("is_app_root", super::col::IS_APP_ROOT),
            ("observation_level", super::col::OBSERVATION_LEVEL),
            ("model_parameters", super::col::MODEL_PARAMETERS),
            ("name", super::col::NAME),
            ("prompt_name", super::col::PROMPT_NAME),
            ("prompt_version", super::col::PROMPT_VERSION),
            ("provided_cost_details", super::col::PROVIDED_COST_DETAILS),
            ("provided_model_name", super::col::PROVIDED_MODEL_NAME),
            ("provided_usage_details", super::col::PROVIDED_USAGE_DETAILS),
            ("release", super::col::RELEASE),
            ("scope_name", super::col::SCOPE_NAME),
            ("scope_version", super::col::SCOPE_VERSION),
            ("service_name", super::col::SERVICE_NAME),
            ("service_version", super::col::SERVICE_VERSION),
            ("session_id", super::col::SESSION_ID),
            ("status_message", super::col::STATUS_MESSAGE),
            ("tags", super::col::TAGS),
            ("telemetry_sdk_language", super::col::TELEMETRY_SDK_LANGUAGE),
            ("telemetry_sdk_name", super::col::TELEMETRY_SDK_NAME),
            ("telemetry_sdk_version", super::col::TELEMETRY_SDK_VERSION),
            ("trace_name", super::col::TRACE_NAME),
            ("type", super::col::TYPE),
            ("usage_details", super::col::USAGE_DETAILS),
            ("user_id", super::col::USER_ID),
            ("version", super::col::VERSION),
            ("input", super::col::INPUT),
            ("output", super::col::OUTPUT),
            ("metadata", super::col::METADATA),
            ("attributes", super::col::ATTRIBUTES),
            ("resource_attributes", super::col::RESOURCE_ATTRIBUTES),
            ("scope_attributes", super::col::SCOPE_ATTRIBUTES),
            ("events", super::col::EVENTS),
            ("provider_name", super::col::PROVIDER_NAME),
        ];
        assert_eq!(pairs.len(), super::ALL_COLUMNS.len());
        for (name, idx) in pairs {
            assert_eq!(super::column_index(name), Some(*idx as u16), "{name}");
        }
    }

    #[test]
    fn v1_has_each_column_once() {
        let names: Vec<&str> = super::v1().iter().map(|(n, _)| *n).collect();
        let mut dedup = names.clone();
        dedup.sort();
        dedup.dedup();
        assert_eq!(names.len(), dedup.len(), "duplicate column in v1()");
        assert_eq!(names.len(), 43);
    }
}
