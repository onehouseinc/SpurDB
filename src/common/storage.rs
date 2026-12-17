// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::error::SinkError;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;
use std::sync::Arc;

pub(crate) fn parse_target(url: &str) -> Result<(Arc<dyn ObjectStore>, ObjectPath), SinkError> {
    parse_target_with(url, Vec::new())
}

pub(crate) fn parse_target_with(
    url: &str,
    extra: Vec<(String, String)>,
) -> Result<(Arc<dyn ObjectStore>, ObjectPath), SinkError> {
    let parsed =
        url::Url::parse(url).map_err(|e| SinkError::Storage(format!("bad sink url {url}: {e}")))?;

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

    store_from_env(&parsed, opts)
        .map_err(|error| SinkError::Storage(format!("unsupported sink url {url}: {error}")))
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

pub(crate) async fn discover_bucket_region(bucket: &str) -> Option<String> {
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
