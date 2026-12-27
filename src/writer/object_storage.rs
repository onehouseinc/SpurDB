// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Object-storage clients and asynchronous writes.

use crate::common::error::SinkError;
use crate::writer::upload_limiter::{is_cloud_upload, UploadLimiter};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutPayload};
use std::sync::Arc;

#[derive(Clone)]
enum StorageClient {
    ObjectStore {
        store: Arc<dyn ObjectStore>,
        prefix: ObjectPath,
        multipart_threshold: Option<usize>,
    },
    FileIo(iceberg::io::FileIO),
}

#[derive(Clone)]
pub struct ObjectStorage {
    client: StorageClient,
    uploads: Arc<UploadLimiter>,
    cloud: bool,
}

impl ObjectStorage {
    pub fn from_url(url: &str, multipart_threshold: Option<usize>) -> Result<Self, SinkError> {
        let (store, prefix) = parse_target(url)?;
        Ok(Self {
            uploads: Arc::new(UploadLimiter::default()),
            cloud: is_cloud_upload(url),
            client: StorageClient::ObjectStore {
                store,
                prefix,
                multipart_threshold,
            },
        })
    }
    #[cfg(any(test, feature = "test-util"))]
    pub fn with_store(store: Arc<dyn ObjectStore>, prefix: ObjectPath) -> Self {
        Self {
            uploads: Arc::new(UploadLimiter::default()),
            cloud: true,
            client: StorageClient::ObjectStore {
                store,
                prefix,
                multipart_threshold: None,
            },
        }
    }
    pub fn from_file_io(file_io: iceberg::io::FileIO) -> Self {
        Self {
            client: StorageClient::FileIo(file_io),
            uploads: Arc::new(UploadLimiter::default()),
            cloud: false,
        }
    }

    pub fn with_upload_limiter(mut self, uploads: Arc<UploadLimiter>) -> Self {
        self.uploads = uploads;
        self
    }
}

#[async_trait::async_trait]
impl crate::writer::storage_writer::StorageWriter for ObjectStorage {
    async fn write(&self, name: &str, bytes: Vec<u8>) -> Result<(), SinkError> {
        let cloud = match &self.client {
            StorageClient::FileIo(_) => is_cloud_upload(name),
            StorageClient::ObjectStore { .. } => self.cloud,
        };
        let _permit = if cloud {
            Some(self.uploads.acquire().await?)
        } else {
            None
        };
        match &self.client {
            StorageClient::FileIo(io) => {
                if crate::writer::endpoint::FAULT
                    .hits(crate::writer::diagnostics::fault::Stage::Put)
                {
                    return Err(SinkError::Storage(
                        "injected put fault (SPURDB_DEBUG_FAILURE_INJECTION)".into(),
                    ));
                }
                io.new_output(name)
                    .map_err(|error| SinkError::Storage(error.to_string()))?
                    .write(bytes.into())
                    .await
                    .map_err(|error| SinkError::Storage(error.to_string()))
            }
            StorageClient::ObjectStore {
                store,
                prefix,
                multipart_threshold,
            } => {
                let relative = ObjectPath::parse(name).map_err(|error| {
                    SinkError::Storage(format!("invalid data-file path: {error}"))
                })?;
                let mut path = prefix.clone();
                path.extend(relative.parts());
                if crate::writer::endpoint::FAULT
                    .hits(crate::writer::diagnostics::fault::Stage::Put)
                {
                    return Err(SinkError::Storage(
                        "injected put fault (SPURDB_DEBUG_FAILURE_INJECTION)".into(),
                    ));
                }
                if multipart_threshold.is_some_and(|threshold| bytes.len() >= threshold) {
                    put_multipart(store, &path, bytes).await
                } else {
                    store
                        .put_opts(
                            &path,
                            PutPayload::from(bytes),
                            object_store::PutOptions {
                                mode: object_store::PutMode::Create,
                                ..Default::default()
                            },
                        )
                        .await
                        .map(|_| ())
                }
                .map_err(|error| SinkError::Storage(format!("put: {error}")))
            }
        }
    }
}

pub(crate) fn parse_target(url: &str) -> Result<(Arc<dyn ObjectStore>, ObjectPath), SinkError> {
    parse_target_with(url, Vec::new())
}

pub(crate) fn parse_target_with(
    url: &str,
    extra: Vec<(String, String)>,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath), SinkError> {
    let parsed =
        url::Url::parse(url).map_err(|e| SinkError::Storage(format!("bad sink url {url}: {e}")))?;
    let opts = url_options(url, &parsed, extra)?;
    store_from_env(&parsed, opts)
        .map_err(|error| SinkError::Storage(format!("unsupported sink url {url}: {error}")))
}

/// The URL's `?key=value` options, then `extra`, then for S3 the bucket's region.
pub(crate) fn url_options(
    url: &str,
    parsed: &url::Url,
    extra: Vec<(String, String)>,
) -> Result<Vec<(String, String)>, SinkError> {
    let opts: Vec<(String, String)> = parsed
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    // `parse_url_opts` ignores the AWS environment, so pass it through; the URL still wins.
    let mut opts = opts;
    for (k, v) in extra {
        if !opts.iter().any(|(q, _)| *q == k) {
            opts.push((k, v));
        }
    }
    if matches!(parsed.scheme(), "s3" | "s3a") && !opts.iter().any(|(k, _)| k == "region") {
        let from_env = ["AWS_REGION", "AWS_DEFAULT_REGION"]
            .iter()
            .find_map(|v| std::env::var(v).ok().filter(|s| !s.trim().is_empty()));

        // An unsigned HEAD returns the bucket region even on 403.
        let region = match from_env {
            Some(r) => r,
            None => {
                let bucket = parsed.host_str().unwrap_or_default().to_string();
                // Inside async main, so probe on its own thread.
                std::thread::spawn({
                    let bucket = bucket.clone();
                    move || {
                        tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .ok()?
                            .block_on(discover_bucket_region(&bucket))
                    }
                })
                .join()
                .ok()
                .flatten()
                .ok_or_else(|| {
                    SinkError::Storage(format!(
                        "{url}: could not determine the bucket's region — append \
                         `?region=<aws-region>` to the URL or set AWS_REGION. \
                         Without one, S3 defaults to us-east-1 and every flush \
                         to a bucket elsewhere fails."
                    ))
                })?
            }
        };
        tracing::info!(%region, "s3 region");
        opts.push(("region".to_string(), region));
    }
    Ok(opts)
}

/// Like `object_store::parse_url_opts`, but IRSA, Pod Identity and `AWS_*` keys apply.
fn store_from_env(
    url: &url::Url,
    opts: Vec<(String, String)>,
) -> object_store::Result<(Arc<dyn ObjectStore>, ObjectPath)> {
    use object_store::ObjectStoreScheme as S;
    macro_rules! build {
        ($builder:ty) => {{
            let b = opts.into_iter().fold(
                <$builder>::from_env().with_url(url.to_string()),
                |b, (k, v)| match k.to_ascii_lowercase().parse() {
                    Ok(k) => b.with_config(k, v),
                    Err(_) => b,
                },
            );
            Arc::new(b.build()?) as Arc<dyn ObjectStore>
        }};
    }
    let (scheme, path) = S::parse(url)?;
    let store = match scheme {
        S::AmazonS3 => build!(object_store::aws::AmazonS3Builder),
        S::GoogleCloudStorage => build!(object_store::gcp::GoogleCloudStorageBuilder),
        S::MicrosoftAzure => build!(object_store::azure::MicrosoftAzureBuilder),
        _ => return object_store::parse_url_opts(url, opts).map(|(s, p)| (Arc::from(s), p)),
    };
    Ok((store, path))
}

async fn discover_bucket_region(bucket: &str) -> Option<String> {
    let url = format!("https://{bucket}.s3.amazonaws.com/");
    let resp = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .ok()?
        .head(&url)
        .send()
        .await
        .ok()?;
    resp.headers()
        .get("x-amz-bucket-region")?
        .to_str()
        .ok()
        .map(str::to_owned)
}

pub use crate::common::config::MULTIPART_PART_BYTES as PART_BYTES;
const PART_CONCURRENCY: usize = 8;

/// Loses `PutMode::Create` (completes with Overwrite).
pub(crate) async fn put_multipart(
    store: &Arc<dyn ObjectStore>,
    key: &ObjectPath,
    bytes: Vec<u8>,
) -> Result<(), object_store::Error> {
    let upload = store
        .put_multipart_opts(key, object_store::PutMultipartOptions::default())
        .await?;
    let mut w = object_store::WriteMultipart::new_with_chunk_size(upload, PART_BYTES);
    let bytes = bytes::Bytes::from(bytes);
    for chunk in (0..bytes.len()).step_by(PART_BYTES) {
        w.wait_for_capacity(PART_CONCURRENCY).await?;
        w.put(bytes.slice(chunk..(chunk + PART_BYTES).min(bytes.len())));
    }
    // finish() stops tasks before aborting; a bare abort() orphans parts.
    w.finish().await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    #[test]
    fn an_unusable_url_fails_to_build() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let built = rt.block_on(async { parse_target("wat://bucket/x") });
        assert!(
            matches!(built, Err(SinkError::Storage(_))),
            "an unsupported scheme must not build a sink"
        );
    }

    #[test]
    fn a_region_query_param_configures_the_store_without_entering_the_path() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (_, prefix) = rt
            .block_on(async { parse_target("s3://some-bucket/spurdb/benchmarks?region=us-west-2") })
            .expect("a region query param must be accepted");
        assert_eq!(
            prefix.to_string(),
            "spurdb/benchmarks",
            "the query string must not become part of the object key"
        );
    }

    /// Hits real S3; set `SPURDB_TEST_S3_BUCKET` to run.
    #[test]
    #[ignore = "requires network access to s3.amazonaws.com"]
    fn bucket_region_is_discoverable_from_s3() {
        let Ok(bucket) = std::env::var("SPURDB_TEST_S3_BUCKET") else {
            eprintln!("SPURDB_TEST_S3_BUCKET unset, skipping");
            return;
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        let region = rt.block_on(discover_bucket_region(&bucket));
        assert!(region.is_some(), "no region discovered for {bucket}");
        if let Ok(want) = std::env::var("SPURDB_TEST_S3_BUCKET_REGION") {
            assert_eq!(region.as_deref(), Some(want.as_str()));
        }
    }

    #[test]
    fn the_region_environment_reaches_the_store() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let debug = rt.block_on(async {
            temp_env::with_vars(
                [
                    ("AWS_DEFAULT_REGION", Some("eu-central-1")),
                    ("AWS_REGION", None),
                ],
                || {
                    let (store, _) = parse_target("s3://some-bucket/prefix")
                        .expect("a region from the environment must build a sink");
                    format!("{store:?}")
                },
            )
        });
        assert!(
            debug.contains("eu-central-1"),
            "the environment's region must reach the store, got: {debug}"
        );
    }

    fn store_debug(url: &str, env: &[(&str, Option<&str>)]) -> String {
        let mut vars: Vec<(&str, Option<&str>)> = [
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_WEB_IDENTITY_TOKEN_FILE",
            "AWS_ROLE_ARN",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
        ]
        .into_iter()
        .map(|k| (k, None))
        .collect();
        vars.extend_from_slice(env);
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            temp_env::with_vars(vars, || {
                let (store, _) = parse_target(url).expect("store builds");
                format!("{store:?}")
            })
        })
    }

    /// object_store's `new()` ignores IRSA and silently uses the node role.
    #[test]
    fn the_store_authenticates_with_irsa_from_the_environment() {
        let debug = store_debug(
            "s3://some-bucket/prefix",
            &[
                ("AWS_REGION", Some("us-west-2")),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", Some("/var/run/irsa/token")),
                (
                    "AWS_ROLE_ARN",
                    Some("arn:aws:iam::123456789012:role/spurdb-irsa"),
                ),
            ],
        );
        assert!(debug.contains("role/spurdb-irsa"), "{debug}");
    }

    #[test]
    fn url_options_win_over_the_environment() {
        let debug = store_debug(
            "s3://some-bucket/prefix?region=eu-west-1",
            &[
                ("AWS_REGION", Some("us-west-2")),
                ("AWS_ACCESS_KEY_ID", Some("AKIDFROMENV")),
                ("AWS_SECRET_ACCESS_KEY", Some("sk")),
            ],
        );
        assert!(
            debug.contains("eu-west-1") && !debug.contains("us-west-2"),
            "{debug}"
        );
        assert!(debug.contains("AKIDFROMENV"), "{debug}");
    }

    #[test]
    fn an_unresolvable_bucket_names_the_fix() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let built = rt.block_on(async {
            temp_env::with_vars(
                [
                    ("AWS_DEFAULT_REGION", None::<&str>),
                    ("AWS_REGION", None::<&str>),
                ],
                || parse_target("s3://spurdb-no-such-bucket-8f3a1c92b7e4/prefix"),
            )
        });
        // Wildcard DNS may resolve the name.
        if let Err(SinkError::Storage(m)) = built {
            assert!(
                m.contains("region"),
                "the error must name the missing region, got: {m}"
            );
        }
    }

    #[tokio::test]
    async fn multipart_threshold_routes_small_files_to_create_only_and_large_files_to_multipart() {
        use crate::writer::storage_writer::StorageWriter;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let storage = ObjectStorage {
            uploads: Arc::new(UploadLimiter::default()),
            cloud: true,
            client: StorageClient::ObjectStore {
                store: store.clone(),
                prefix: ObjectPath::from("root"),
                multipart_threshold: Some(2),
            },
        };
        storage.write("data", vec![1]).await.unwrap();
        assert!(storage.write("data", vec![2]).await.is_err());
        let payload = vec![3; PART_BYTES + 137];
        storage.write("data", payload.clone()).await.unwrap();
        assert_eq!(
            store
                .get(&ObjectPath::from("root/data"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            payload.as_slice()
        );
    }
}
