// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Hands record batches between this crate's arrow and hudi-core's through the Arrow C Data
//! Interface, without copying buffers. Delete once both share an arrow version.

use std::sync::Arc;

macro_rules! bridge {
    ($(#[$attr:meta])* $name:ident, $from:ident, $to:ident) => {
        $(#[$attr])*
        pub fn $name(
            batch: $from::record_batch::RecordBatch,
        ) -> Result<$to::record_batch::RecordBatch, String> {
            let metadata = batch.schema().metadata().clone();
            let data = $from::array::Array::into_data($from::array::StructArray::from(batch));
            let (array, schema) = $from::ffi::to_ffi(&data).map_err(|e| e.to_string())?;
            // SAFETY: both are the spec's `#[repr(C)]` ArrowArray and ArrowSchema; the move transfers the release callback.
            let (array, schema) = unsafe {
                (
                    std::mem::transmute::<$from::ffi::FFI_ArrowArray, $to::ffi::FFI_ArrowArray>(
                        array,
                    ),
                    std::mem::transmute::<$from::ffi::FFI_ArrowSchema, $to::ffi::FFI_ArrowSchema>(
                        schema,
                    ),
                )
            };
            // SAFETY: `array` and `schema` were exported together just above.
            let data = unsafe { $to::ffi::from_ffi(array, &schema) }.map_err(|e| e.to_string())?;
            let batch = $to::record_batch::RecordBatch::from($to::array::StructArray::from(data));
            let schema = batch.schema().as_ref().clone().with_metadata(metadata);
            batch
                .with_schema(Arc::new(schema))
                .map_err(|e| e.to_string())
        }
    };
}

bridge!(to_hudi, arrow, arrow59);
bridge!(
    #[cfg(any(test, feature = "test-util"))]
    from_hudi,
    arrow59,
    arrow
);

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int64Array, MapBuilder, StringArray, StringBuilder};
    use arrow::array::{ListBuilder, TimestampMicrosecondArray};
    use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
    use arrow::record_batch::RecordBatch;

    #[test]
    fn round_trips_values_nulls_nested_types_and_metadata() {
        let mut tags = ListBuilder::new(StringBuilder::new());
        tags.append_value([Some("a"), None]);
        tags.append_null();
        tags.append_value([Some("c")]);
        let mut attributes = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        attributes.keys().append_value("k");
        attributes.values().append_value("v");
        attributes.append(true).unwrap();
        attributes.append(false).unwrap();
        attributes.append(true).unwrap();
        let (tags, attributes) = (tags.finish(), attributes.finish());
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false)
                .with_metadata([("k".into(), "v".into())].into()),
            Field::new("n", DataType::Int64, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("tags", tags.data_type().clone(), true),
            Field::new("attributes", attributes.data_type().clone(), true),
        ])
        .with_metadata([("table".into(), "traces".into())].into());
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    None,
                    Some(7),
                    Some(8),
                ])),
                Arc::new(tags),
                Arc::new(attributes),
            ],
        )
        .unwrap();
        let there = to_hudi(batch.clone()).unwrap();
        assert_eq!(there.num_rows(), 3);
        assert_eq!(there.schema().metadata()["table"], "traces");
        assert_eq!(there.schema().field(0).metadata()["k"], "v");
        assert_eq!(there.column(1).null_count(), 1);
        assert_eq!(from_hudi(there).unwrap(), batch);
    }

    #[test]
    fn keeps_the_offset_of_a_sliced_batch() {
        let batch = RecordBatch::try_from_iter([(
            "s",
            Arc::new(StringArray::from(vec!["x", "y", "z"])) as _,
        )])
        .unwrap()
        .slice(1, 2);
        assert_eq!(from_hudi(to_hudi(batch.clone()).unwrap()).unwrap(), batch);
    }
}
