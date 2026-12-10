// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Sizes a real flush against S3 multipart's 5 MiB minimum part size.

use spurdb::writer::convert::convert;
use spurdb::writer::decoder::{decode, Encoding};
use spurdb::writer::otlp::Span;
use spurdb::writer::sink::SpanRecord;
fn export_json(n: usize) -> Vec<u8> {
    let spans: Vec<String> = (0..n)
        .map(|i| {
            format!(
                r#"{{"traceId":"{:032x}","spanId":"{:016x}","name":"llm-call",
                "startTimeUnixNano":"1770757802596000000",
                "endTimeUnixNano":"1770757803796000000",
                "attributes":[
                  {{"key":"gen_ai.request.model","value":{{"stringValue":"gpt-4o"}}}},
                  {{"key":"gen_ai.usage.input_tokens","value":{{"intValue":"{}"}}}},
                  {{"key":"gen_ai.usage.output_tokens","value":{{"intValue":"{}"}}}},
                  {{"key":"trace.observation.type","value":{{"stringValue":"generation"}}}},
                  {{"key":"trace.observation.input","value":{{"stringValue":"{}"}}}},
                  {{"key":"trace.observation.output","value":{{"stringValue":"{}"}}}},
                  {{"key":"trace.observation.metadata.region","value":{{"stringValue":"us-west"}}}},
                  {{"key":"trace.session.id","value":{{"stringValue":"session-{}"}}}},
                  {{"key":"user.id","value":{{"stringValue":"user-{}"}}}}
                ]}}"#,
                // Distinct ids so nothing dedupes or shares a hash bucket.
                (i as u128 + 1) * 2_654_435_761,
                (i as u64 + 1) * 2_654_435_761,
                12 + i % 500,
                9 + i % 500,
                "what is spurdb? ".repeat(8),
                "spurdb is an llm trace store. ".repeat(8),
                i % 100,
                i % 1000,
            )
        })
        .collect();
    format!(
        r#"{{"resourceSpans":[{{
          "resource":{{"attributes":[
            {{"key":"service.name","value":{{"stringValue":"travel-agent"}}}},
            {{"key":"telemetry.sdk.language","value":{{"stringValue":"python"}}}}]}},
          "scopeSpans":[{{"scope":{{"name":"test-sdk","version":"1.0"}},
            "spans":[{}]}}]}}]}}"#,
        spans.join(",")
    )
    .into_bytes()
}

fn spans(n: usize) -> Vec<Span> {
    decode(&export_json(n), Encoding::Json).expect("fixture decodes")
}

fn records(n: usize) -> Vec<SpanRecord> {
    let mut out = Vec::with_capacity(n * 2);
    for s in &spans(n) {
        let c = convert(s, 1_770_757_807_113_000);
        out.push(c.record);
    }
    out
}

#[test]
fn a_full_flush_is_far_below_the_multipart_minimum() {
    use parquet::basic::{Compression, ZstdLevel};
    use spurdb::writer::parquet::encode;
    let recs = records(5000);
    let batches = spurdb::writer::arrow_batch::build(&recs).unwrap();
    for tb in &batches {
        let bytes = encode(
            std::slice::from_ref(&tb.batch),
            Compression::ZSTD(ZstdLevel::default()),
        )
        .unwrap();
        println!(
            "{:?}: {} bytes ({:.2} MiB)",
            tb.table,
            bytes.len(),
            bytes.len() as f64 / 1048576.0
        );
        assert!(
            bytes.len() < 5 * 1024 * 1024,
            "a flush exceeding 5 MiB would justify multipart"
        );
    }
}
