// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Cumulative stage ablation on the real path. `SPURDB_DEBUG_DISABLE_SELECTED_COMPONENTS` takes a LEVEL;
//! each implies every level after it:
//!
//!   off      (default) the whole pipeline
//!   put      skip the S3 PUT
//!   encode   + skip parquet/zstd
//!   arrow    + skip RecordBatch building
//!   convert  + skip Span -> SpanRecord
//!   decode   + skip OTLP decode; the handler reads the body and returns

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ablate {
    Off = 0,
    Put = 1,
    Encode = 2,
    Arrow = 3,
    Convert = 4,
    Decode = 5,
}

impl Ablate {
    pub fn from_env() -> Result<Self, String> {
        match std::env::var("SPURDB_DEBUG_DISABLE_SELECTED_COMPONENTS").as_deref().map(str::trim) {
            Err(_) | Ok("") | Ok("off") => Ok(Ablate::Off),
            Ok("put") => Ok(Ablate::Put),
            Ok("encode") => Ok(Ablate::Encode),
            Ok("arrow") => Ok(Ablate::Arrow),
            Ok("convert") => Ok(Ablate::Convert),
            Ok("decode") => Ok(Ablate::Decode),
            Ok(other) => Err(format!(
                "SPURDB_DEBUG_DISABLE_SELECTED_COMPONENTS: expected off|put|encode|arrow|convert|decode, got {other}"
            )),
        }
    }

    pub fn skips(self, stage: Ablate) -> bool {
        self != Ablate::Off && self >= stage
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Ablate::Off => "off",
            Ablate::Put => "put",
            Ablate::Encode => "encode",
            Ablate::Arrow => "arrow",
            Ablate::Convert => "convert",
            Ablate::Decode => "decode",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_are_cumulative() {
        // `encode` must skip the PUT too, or the sink uploads bytes never produced.
        assert!(Ablate::Encode.skips(Ablate::Put));
        assert!(Ablate::Encode.skips(Ablate::Encode));
        assert!(!Ablate::Encode.skips(Ablate::Arrow));
        assert!(Ablate::Decode.skips(Ablate::Put));
        assert!(Ablate::Decode.skips(Ablate::Convert));
    }

    #[test]
    fn off_skips_nothing() {
        for s in [
            Ablate::Put,
            Ablate::Encode,
            Ablate::Arrow,
            Ablate::Convert,
            Ablate::Decode,
        ] {
            assert!(
                !Ablate::Off.skips(s),
                "off must skip nothing, skipped {s:?}"
            );
        }
    }

    #[test]
    fn an_unknown_level_is_an_error_not_a_silent_off() {
        let prev = std::env::var("SPURDB_DEBUG_DISABLE_SELECTED_COMPONENTS").ok();
        std::env::set_var("SPURDB_DEBUG_DISABLE_SELECTED_COMPONENTS", "encodee");
        let got = Ablate::from_env();
        match prev {
            Some(v) => std::env::set_var("SPURDB_DEBUG_DISABLE_SELECTED_COMPONENTS", v),
            None => std::env::remove_var("SPURDB_DEBUG_DISABLE_SELECTED_COMPONENTS"),
        }
        assert!(
            got.is_err(),
            "a typo'd level must fail, not run the full pipeline"
        );
    }
}
