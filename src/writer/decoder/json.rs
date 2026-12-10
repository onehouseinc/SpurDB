// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use super::DecodeError;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use base64::{alphabet, Engine};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value};

#[derive(Clone, Copy)]
enum Message {
    Export,
    Resources,
    Resource,
    Scopes,
    Scope,
    Span,
    Status,
    Attribute,
    AnyValue,
    Array,
    KvList,
    Event,
    Link,
}

#[derive(Clone, Copy)]
enum Field {
    String,
    Bool,
    U32,
    U64,
    I32,
    Enum,
    I64,
    Double,
    Bytes,
    Object(Message),
    List(Message),
}

fn fields(message: Message) -> &'static [(&'static str, Field)] {
    use Field::*;
    match message {
        Message::Export => &[("resourceSpans", List(Message::Resources))],
        Message::Resources => &[
            ("resource", Object(Message::Resource)),
            ("scopeSpans", List(Message::Scopes)),
            ("schemaUrl", String),
        ],
        Message::Resource => &[
            ("attributes", List(Message::Attribute)),
            ("droppedAttributesCount", U32),
        ],
        Message::Scopes => &[
            ("scope", Object(Message::Scope)),
            ("spans", List(Message::Span)),
            ("schemaUrl", String),
        ],
        Message::Scope => &[
            ("name", String),
            ("version", String),
            ("attributes", List(Message::Attribute)),
            ("droppedAttributesCount", U32),
        ],
        Message::Span => &[
            ("traceId", String),
            ("spanId", String),
            ("parentSpanId", String),
            ("traceState", String),
            ("flags", U32),
            ("name", String),
            ("kind", Enum),
            ("startTimeUnixNano", U64),
            ("endTimeUnixNano", U64),
            ("attributes", List(Message::Attribute)),
            ("droppedAttributesCount", U32),
            ("events", List(Message::Event)),
            ("droppedEventsCount", U32),
            ("links", List(Message::Link)),
            ("droppedLinksCount", U32),
            ("status", Object(Message::Status)),
        ],
        Message::Status => &[("code", Enum), ("message", String)],
        Message::Attribute => &[
            ("key", String),
            ("value", Object(Message::AnyValue)),
            ("keyStrindex", I32),
        ],
        Message::AnyValue => &[
            ("stringValue", String),
            ("boolValue", Bool),
            ("intValue", I64),
            ("doubleValue", Double),
            ("bytesValue", Bytes),
            ("arrayValue", Object(Message::Array)),
            ("kvlistValue", Object(Message::KvList)),
            ("stringValueStrindex", I32),
        ],
        Message::Array => &[("values", List(Message::AnyValue))],
        Message::KvList => &[("values", List(Message::Attribute))],
        Message::Event => &[
            ("timeUnixNano", U64),
            ("name", String),
            ("attributes", List(Message::Attribute)),
            ("droppedAttributesCount", U32),
        ],
        Message::Link => &[
            ("traceId", String),
            ("spanId", String),
            ("traceState", String),
            ("flags", U32),
            ("attributes", List(Message::Attribute)),
            ("droppedAttributesCount", U32),
        ],
    }
}

pub(super) fn validate(root: &Value) -> Result<(), DecodeError> {
    validate_message(root, Message::Export, "ExportTraceServiceRequest")
}

fn invalid(field: &str, expected: &str) -> DecodeError {
    DecodeError::Malformed(format!("invalid {field}: expected {expected}"))
}

fn validate_message(value: &Value, message: Message, name: &str) -> Result<(), DecodeError> {
    if !value.is_object() {
        return Err(invalid(name, "an object"));
    }
    let mut present = 0;
    for &(name, field) in fields(message) {
        let Some(value) = value.get(name).filter(|v| !v.is_null()) else {
            continue;
        };
        present += 1;
        let valid = match field {
            Field::String => value.is_str(),
            Field::Bool => value.is_boolean(),
            Field::U32 => integer(value).is_some_and(|v| u32::try_from(v).is_ok()),
            Field::U64 => integer(value).is_some_and(|v| u64::try_from(v).is_ok()),
            Field::I32 => integer(value).is_some_and(|v| i32::try_from(v).is_ok()),
            Field::Enum => {
                !value.is_str() && integer(value).is_some_and(|v| i32::try_from(v).is_ok())
            }
            Field::I64 => integer(value).is_some_and(|v| i64::try_from(v).is_ok()),
            Field::Double => double(value).is_some(),
            Field::Bytes => value.as_str().is_some_and(|s| decode_bytes(s).is_ok()),
            Field::Object(message) => {
                validate_message(value, message, name)?;
                true
            }
            Field::List(message) => {
                let Some(items) = value.as_array() else {
                    return Err(invalid(name, "an array"));
                };
                for item in items {
                    validate_message(item, message, name)?;
                }
                true
            }
        };
        if !valid {
            return Err(invalid(name, "a value matching its OTLP type"));
        }
    }
    if matches!(message, Message::AnyValue) && present > 1 {
        return Err(invalid(name, "at most one AnyValue variant"));
    }
    if matches!(message, Message::Link) {
        for (field, bytes) in [("traceId", 16), ("spanId", 8)] {
            super::validate_hex_id(
                value.get(field).and_then(Value::as_str).unwrap_or(""),
                bytes,
                field,
                false,
            )?;
        }
    }
    Ok(())
}

pub(super) fn decode_bytes(value: &str) -> Result<Vec<u8>, base64::DecodeError> {
    const CONFIG: GeneralPurposeConfig =
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent);
    GeneralPurpose::new(&alphabet::STANDARD, CONFIG)
        .decode(value)
        .or_else(|_| GeneralPurpose::new(&alphabet::URL_SAFE, CONFIG).decode(value))
}

pub(super) fn double(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| match value.as_str()? {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        s => s.parse::<f64>().ok().filter(|n| n.is_finite()),
    })
}

pub(super) fn integer(value: &Value) -> Option<i128> {
    if let Some(n) = value.as_i64() {
        return Some(n.into());
    }
    if let Some(n) = value.as_u64() {
        return Some(n.into());
    }
    if !value.is_number() && !value.is_str() {
        return None;
    }
    let text = value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string());
    let (negative, text) = text
        .strip_prefix('-')
        .map_or((false, text.as_str()), |s| (true, s));
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(index) => (&text[..index], text[index + 1..].parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    let scale = i64::from(exponent) - i64::try_from(fraction.len()).ok()?;
    let number = if scale < 0 {
        let removed = usize::try_from(-scale).ok()?;
        if removed > digits.len() || !digits[digits.len() - removed..].bytes().all(|b| b == b'0') {
            return None;
        }
        digits[..digits.len() - removed].parse::<i128>().ok()?
    } else {
        digits
            .parse::<i128>()
            .ok()?
            .checked_mul(10i128.checked_pow(u32::try_from(scale).ok()?)?)?
    };
    if negative {
        number.checked_neg()
    } else {
        Some(number)
    }
}
