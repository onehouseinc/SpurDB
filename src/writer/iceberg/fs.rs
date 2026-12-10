// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Listing under an Iceberg table location; upstream `FileIO` has no `list`.

use std::collections::HashMap;
use std::sync::Arc;

use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;

use crate::writer::sink::SinkError;

#[derive(Debug, Clone)]
pub struct Listed {
    pub url: String,
    #[cfg(any(test, feature = "test-util"))]
    pub size: u64,
    pub last_modified_ms: Option<i64>,
}

#[derive(Clone)]
pub struct Lister {
    store: Arc<dyn ObjectStore>,
    root: String,
}

impl Lister {
    pub fn for_url(url: &str) -> Result<Self, SinkError> {
        Self::with_options(url, Vec::new())
    }

    pub fn with_options(url: &str, opts: Vec<(String, String)>) -> Result<Self, SinkError> {
        let (store, _) = crate::writer::object_storage::parse_target_with(url, opts)?;
        Ok(Self {
            store,
            root: root_of(url)?,
        })
    }

    pub fn serves(&self, url: &str) -> bool {
        root_of(url).is_ok_and(|r| r == self.root)
    }

    /// Recursive. An absent prefix is empty.
    pub async fn list_under(&self, url_prefix: &str) -> Result<Vec<Listed>, SinkError> {
        if !self.serves(url_prefix) {
            return Err(SinkError::Storage(format!(
                "list {url_prefix}: not under {}",
                self.root
            )));
        }
        let prefix = prefix_of(url_prefix)?;
        self.store
            .list(Some(&prefix))
            .map_ok(|m| Listed {
                url: format!("{}{}", self.root, m.location.as_ref()),
                #[cfg(any(test, feature = "test-util"))]
                size: m.size,
                last_modified_ms: Some(m.last_modified.timestamp_millis()),
            })
            .try_collect()
            .await
            .map_err(|e| SinkError::Storage(format!("list {url_prefix}: {e}")))
    }
}

/// So listing authenticates as the table's reads and writes do.
pub fn store_options(props: &HashMap<String, String>) -> Vec<(String, String)> {
    use iceberg::io::{
        CLIENT_REGION, S3_ACCESS_KEY_ID, S3_ALLOW_ANONYMOUS, S3_ENDPOINT, S3_PATH_STYLE_ACCESS,
        S3_REGION, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN,
    };
    let get = |k: &str| props.get(k).cloned();
    let flag = |k: &str| get(k).map(|v| v.eq_ignore_ascii_case("true"));
    let mut out = Vec::new();
    let mut put = |k: &str, v: Option<String>| {
        if let Some(v) = v {
            out.push((k.to_string(), v));
        }
    };
    put("aws_access_key_id", get(S3_ACCESS_KEY_ID));
    put("aws_secret_access_key", get(S3_SECRET_ACCESS_KEY));
    put("aws_session_token", get(S3_SESSION_TOKEN));
    put("aws_endpoint", get(S3_ENDPOINT));
    // "region", not "aws_region": parse_target skips bucket-region discovery on it.
    put("region", get(S3_REGION).or_else(|| get(CLIENT_REGION)));
    put(
        "aws_virtual_hosted_style_request",
        flag(S3_PATH_STYLE_ACCESS).map(|path| (!path).to_string()),
    );
    put(
        "aws_skip_signature",
        flag(S3_ALLOW_ANONYMOUS)
            .filter(|a| *a)
            .map(|a| a.to_string()),
    );
    out
}

#[cfg(any(test, feature = "test-util"))]
pub async fn list_under(url_prefix: &str) -> Result<Vec<Listed>, SinkError> {
    Lister::for_url(url_prefix)?.list_under(url_prefix).await
}

fn parse(url: &str) -> Result<url::Url, SinkError> {
    url::Url::parse(url).map_err(|e| SinkError::Storage(format!("bad url {url}: {e}")))
}

fn root_of(url: &str) -> Result<String, SinkError> {
    let u = parse(url)?;
    Ok(format!(
        "{}://{}/",
        u.scheme(),
        u.host_str().unwrap_or_default()
    ))
}

fn prefix_of(url: &str) -> Result<ObjectPath, SinkError> {
    ObjectPath::from_url_path(parse(url)?.path())
        .map_err(|e| SinkError::Storage(format!("bad path in {url}: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listed_urls_keep_the_scheme_and_authority() {
        assert_eq!(root_of("s3://b/t/x").unwrap(), "s3://b/");
        assert_eq!(root_of("s3a://b/t/x").unwrap(), "s3a://b/");
        assert_eq!(root_of("file:///tmp/t").unwrap(), "file:///");
        assert_eq!(prefix_of("s3://b/t/_m/").unwrap().as_ref(), "t/_m");
    }

    #[test]
    fn file_io_s3_props_map_to_store_options() {
        let props: HashMap<String, String> = [
            ("s3.access-key-id", "AKIDVENDED"),
            ("s3.secret-access-key", "sk"),
            ("s3.session-token", "tok"),
            ("s3.endpoint", "http://minio:9000"),
            ("client.region", "eu-west-1"),
            ("s3.path-style-access", "true"),
            ("unrelated", "x"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect();
        let got: HashMap<_, _> = store_options(&props).into_iter().collect();
        let want: HashMap<String, String> = [
            ("aws_access_key_id", "AKIDVENDED"),
            ("aws_secret_access_key", "sk"),
            ("aws_session_token", "tok"),
            ("aws_endpoint", "http://minio:9000"),
            ("region", "eu-west-1"),
            ("aws_virtual_hosted_style_request", "false"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect();
        assert_eq!(got, want);
        assert!(store_options(&HashMap::new()).is_empty());

        let l = Lister::with_options("s3://b/t/", store_options(&props)).unwrap();
        let debug = format!("{:?}", l.store);
        assert!(debug.contains("AKIDVENDED"), "{debug}");
    }

    #[tokio::test]
    async fn an_absent_prefix_lists_empty_and_a_file_lists_by_url() {
        let dir = std::env::temp_dir().join(format!("spurdb-fs-{}", std::process::id()));
        let base = format!("file://{}", dir.display());
        assert!(list_under(&format!("{base}/absent/"))
            .await
            .unwrap()
            .is_empty());

        std::fs::create_dir_all(dir.join("p")).unwrap();
        std::fs::write(dir.join("p/a.txt"), b"abc").unwrap();
        let got = list_under(&format!("{base}/p/")).await.unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].url, format!("{base}/p/a.txt"));
        assert_eq!(got[0].size, 3);
    }
}
