// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

use crate::common::config::Config;
use crate::writer::endpoint::{router, AppState};
use crate::writer::rate_limiter::{RateLimitConfig, RateLimiter};
use std::sync::Arc;

#[cfg(feature = "grpc")]
type GrpcListener = tonic::transport::server::TcpIncoming;
/// A build without the feature never binds one, so the field stays `None`.
#[cfg(not(feature = "grpc"))]
type GrpcListener = ();

pub struct Writer {
    app: axum::Router,
    listener: tokio::net::TcpListener,
    grpc: Option<GrpcListener>,
    state: AppState,
    writer: crate::writer::workers::Workers,
    config: Config,
    #[cfg(feature = "hudi")]
    hudi: Option<Arc<crate::writer::hudi::HudiWriter>>,
}

/// Resolves the configured address once, so the listener is bound before serving starts.
#[cfg(feature = "grpc")]
async fn bind_grpc(addr: &str) -> super::Result<tonic::transport::server::TcpIncoming> {
    let resolved = tokio::net::lookup_host(addr)
        .await
        .map_err(|e| format!("SPURDB_GRPC_ADDR {addr}: {e}"))?
        .next()
        .ok_or_else(|| format!("SPURDB_GRPC_ADDR {addr}: no address to bind"))?;
    let incoming = tonic::transport::server::TcpIncoming::bind(resolved)
        .map_err(|e| format!("SPURDB_GRPC_ADDR {addr}: {e}"))?;
    tracing::info!(addr = %resolved, "spurdb gRPC listening");
    Ok(incoming)
}

pub async fn prepare(
    config: Config,
    metrics: Option<metrics_exporter_prometheus::PrometheusHandle>,
) -> super::Result<Writer> {
    let ablate = crate::writer::diagnostics::ablate::Ablate::from_env()
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { e.into() })?;
    tracing::info!(config = %config.summary(), ablate = ablate.as_str(), "starting");
    if let Some(ice) = &config.sink.iceberg {
        tracing::info!(iceberg = %ice.describe(), "iceberg sink");
    }
    if ablate != crate::writer::diagnostics::ablate::Ablate::Off {
        tracing::warn!(
            level = ablate.as_str(),
            "ABLATION ACTIVE -- pipeline stages are skipped; this is not a product configuration"
        );
    }

    let codec = config.sink.compression.parquet();
    let worker_config = crate::writer::workers::WorkerConfig {
        threads: config.batch.writer_threads,
        max_bytes: config.batch.max_bytes,
        max_delay: config.batch.max_delay,
        max_buffered_bytes: config.batch.max_buffered_bytes,
        schema_version: config.sink.schema_version,
        compression: codec,
        trace_id_bloom_filter: config.sink.trace_id_bloom_filter,
        ablate,
    };
    let uploads = Arc::new(crate::writer::upload_limiter::UploadLimiter::new(
        config.sink.max_in_flight_file_uploads,
    )?);
    let hudi = hudi_writer(&config).await?;
    let workers = if let Some(ice) = &config.sink.iceberg {
        let writer = crate::writer::iceberg::IcebergWriter::from_config(ice)
            .await?
            .with_upload_limiter(uploads);
        crate::writer::workers::Workers::with_table_writer(Arc::new(writer), worker_config)?
    } else if let Some(writer) = hudi.as_ref().map(Hudi::table_writer) {
        crate::writer::workers::Workers::with_table_writer(writer, worker_config)?
    } else {
        let table = &config.sink.table;
        // Rooted one level above the table directory, which the Parquet writer adds.
        let root = table.type_dir();
        let storage: Arc<dyn crate::writer::storage_writer::StorageWriter> =
            if crate::common::config::is_object_url(&root) {
                let url = match &table.options {
                    Some(options) => format!("{root}?{options}"),
                    None => root,
                };
                Arc::new(
                    crate::writer::object_storage::ObjectStorage::from_url(
                        &url,
                        config.sink.multipart_threshold_bytes,
                    )?
                    .with_upload_limiter(uploads),
                )
            } else {
                if let Some(dir) = table.local_path() {
                    std::fs::create_dir_all(dir)?;
                }
                crate::writer::workers::storage_for(&root, None)?
            };
        crate::writer::workers::Workers::for_parquet_table(table, storage, worker_config)?
    };
    tracing::info!(
        writer_threads = config.batch.writer_threads,
        max_in_flight_file_uploads = config.sink.max_in_flight_file_uploads,
        "using worker-owned table flow"
    );
    let writer = workers;
    let state = AppState {
        writer: writer.clone(),
        max_body_bytes: config.limits.max_body_bytes,

        metrics,
        admission: config
            .limits
            .max_in_flight_bytes
            .map(|n| Arc::new(crate::writer::endpoint::Admission::new(n))),
        rate_limiter: Arc::new(RateLimiter::new(RateLimitConfig {
            per_second: config.rate_limit.per_second,
            burst: config.rate_limit.burst,
        })),
    };

    let listener = tokio::net::TcpListener::bind(&config.server.addr).await?;
    // Bound before serving starts; a failure here drops the HTTP listener too.
    let grpc = {
        #[cfg(feature = "grpc")]
        {
            match config.server.grpc_addr.as_deref() {
                Some(addr) => Some(bind_grpc(addr).await?),
                None => None,
            }
        }
        #[cfg(not(feature = "grpc"))]
        {
            // Only an explicit setting is worth warning about; the default is still on.
            if std::env::var_os("SPURDB_GRPC_ADDR").is_some() {
                tracing::warn!(
                    "SPURDB_GRPC_ADDR is set but this build has no `grpc` feature; serving HTTP only"
                );
            }
            None
        }
    };
    tracing::info!(addr = %config.server.addr, "spurdb listening");

    Ok(Writer {
        app: router(state.clone()),
        listener,
        grpc,
        state,
        writer,
        config,
        #[cfg(feature = "hudi")]
        hudi: hudi.map(|hudi| hudi.0),
    })
}

/// The Hudi writer, kept concrete so shutdown can complete its open instant.
#[cfg(feature = "hudi")]
struct Hudi(Arc<crate::writer::hudi::HudiWriter>);
#[cfg(not(feature = "hudi"))]
enum Hudi {}

impl Hudi {
    fn table_writer(&self) -> Arc<dyn crate::writer::table_writer::TableWriter> {
        #[cfg(feature = "hudi")]
        return self.0.clone();
        #[cfg(not(feature = "hudi"))]
        match *self {}
    }
}

#[cfg_attr(not(feature = "hudi"), allow(unused_variables))]
async fn hudi_writer(config: &Config) -> super::Result<Option<Hudi>> {
    #[cfg(feature = "hudi")]
    if config.sink.table.format == crate::common::config::TableFormat::Hudi {
        let sink = &config.sink;
        let writer = crate::writer::hudi::HudiWriter::open(
            &sink.table,
            sink.schema_version,
            sink.compression,
            sink.hudi_commit_interval,
        )
        .await?;
        return Ok(Some(Hudi(Arc::new(writer))));
    }
    Ok(None)
}

fn boxed(
    error: impl std::error::Error + Send + Sync + 'static,
) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(error)
}

#[cfg(feature = "grpc")]
fn merged(
    http: std::io::Result<()>,
    grpc: Result<(), tonic::transport::Error>,
) -> super::Result<()> {
    http.map_err(boxed)?;
    grpc.map_err(boxed)?;
    Ok(())
}

impl Writer {
    pub async fn serve(self, stopped: tokio::sync::watch::Receiver<bool>) -> super::Result<()> {
        let Writer {
            app,
            listener,
            grpc,
            state,
            writer,
            config,
            #[cfg(feature = "hudi")]
            hudi,
        } = self;
        // One stop flag for both listeners: the external signal, or whichever ends first.
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let forwarding = {
            let tx = stop_tx.clone();
            let mut external = stopped;
            tokio::spawn(async move {
                let _ = external.wait_for(|s| *s).await;
                let _ = tx.send(true);
            })
        };
        let http = std::future::IntoFuture::into_future(
            axum::serve(listener, app)
                .with_graceful_shutdown(super::wait_for_shutdown(stop_rx.clone())),
        );
        tokio::pin!(http);
        // Both listeners finish before the drain, even when one of them fails.
        let served: super::Result<()> = {
            #[cfg(feature = "grpc")]
            {
                if let Some(incoming) = grpc {
                    let grpc = crate::writer::grpc::serve(
                        incoming,
                        state,
                        super::wait_for_shutdown(stop_rx.clone()),
                    );
                    tokio::pin!(grpc);
                    // Either listener stopping stops its sibling, then both are awaited.
                    let (http_result, grpc_result) = tokio::select! {
                        r = &mut http => {
                            let _ = stop_tx.send(true);
                            (r, grpc.await)
                        }
                        r = &mut grpc => {
                            let _ = stop_tx.send(true);
                            (http.await, r)
                        }
                    };
                    merged(http_result, grpc_result)
                } else {
                    http.await.map_err(boxed)
                }
            }
            #[cfg(not(feature = "grpc"))]
            {
                let _ = (grpc, state);
                http.await.map_err(boxed)
            }
        };
        forwarding.abort();
        tracing::info!("draining buffered spans");
        let drained = writer.drain().await;
        if let Some(ice) = config.sink.iceberg.as_ref() {
            let budget = ice.commit_interval + std::time::Duration::from_secs(10);
            let pending = crate::writer::iceberg::committer::settle_async_commits(budget).await;
            if pending != 0 {
                tracing::warn!(
                    commits = pending,
                    "background commits still running at exit; marker recovery adopts their files"
                );
            }
        }
        #[cfg(feature = "hudi")]
        if let Some(hudi) = &hudi {
            if let Err(error) = hudi.commit_pending().await {
                tracing::warn!(%error, "hudi instant left pending at exit; the next start completes it");
            }
        }
        let records = drained?;
        tracing::info!(records, "drained");
        served?;
        Ok(())
    }
}
