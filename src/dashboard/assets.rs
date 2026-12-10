// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! The embedded frontend: everything outside `/api/*`. Build it with `npm --prefix dashboard run build` first.

use std::borrow::Cow;

use axum::http::header::{
    CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, REFERRER_POLICY, X_CONTENT_TYPE_OPTIONS,
    X_FRAME_OPTIONS,
};
use axum::http::{HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Json;

/// A missing `dashboard/dist` still compiles and serves `NOT_BUILT`, so Node-less CI builds.
#[derive(rust_embed::Embed)]
#[folder = "dashboard/dist"]
#[allow_missing = true]
struct Assets;

const NOT_BUILT: &str = "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>SpurDB</title></head>\
<body><h1>Frontend not built</h1><p>Run <code>npm --prefix dashboard run build</code>, then rebuild <code>spurdb</code>.</p></body></html>";

fn embedded(path: &str) -> Option<Cow<'static, [u8]>> {
    Assets::get(path).map(|f| f.data)
}

pub async fn serve(method: Method, uri: Uri) -> Response {
    respond(&method, uri.path(), embedded)
}

fn respond(
    method: &Method,
    path: &str,
    get: impl Fn(&str) -> Option<Cow<'static, [u8]>>,
) -> Response {
    let rel = path.trim_start_matches('/');
    if rel == "api" || rel.starts_with("api/") {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "not found" })),
        )
            .into_response();
    }
    if method != Method::GET && method != Method::HEAD {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    if escapes(rel) {
        return StatusCode::NOT_FOUND.into_response();
    }
    if let Some(body) = (!rel.is_empty()).then(|| get(rel)).flatten() {
        let mime = mime_guess::from_path(rel).first_or_octet_stream();
        let cache = if rel.starts_with("assets/") {
            "public, max-age=31536000, immutable"
        } else {
            "no-cache"
        };
        return file(mime.as_ref(), cache, body);
    }
    // A missing file must not come back as HTML, or a stale script tag runs the index as JS.
    if rel
        .rsplit('/')
        .next()
        .is_some_and(|last| last.contains('.'))
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    match get("index.html") {
        Some(body) => file("text/html; charset=utf-8", "no-cache", body),
        None => {
            let mut r = file(
                "text/html; charset=utf-8",
                "no-cache",
                NOT_BUILT.as_bytes().into(),
            );
            *r.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
            r
        }
    }
}

/// A `..` segment, raw or percent-encoded, with `/` or `\` separators; the getter must never see one.
fn escapes(rel: &str) -> bool {
    let norm = rel
        .to_ascii_lowercase()
        .replace("%2e", ".")
        .replace("%2f", "/")
        .replace("%5c", "/")
        .replace('\\', "/");
    norm.split('/').any(|seg| seg == "..")
}

// Recharts sets inline styles; no inline scripts, and nothing loads from another origin.
const CSP: &str =
    "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'";

fn file(mime: &str, cache: &'static str, body: Cow<'static, [u8]>) -> Response {
    let mut r = body.into_owned().into_response();
    let h = r.headers_mut();
    h.insert(
        CONTENT_TYPE,
        HeaderValue::from_str(mime).unwrap_or(HeaderValue::from_static("application/octet-stream")),
    );
    h.insert(CACHE_CONTROL, HeaderValue::from_static(cache));
    h.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    if mime.starts_with("text/html") {
        h.insert(CONTENT_SECURITY_POLICY, HeaderValue::from_static(CSP));
        h.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
        h.insert(X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    }
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    const INDEX: &[u8] = b"<!doctype html><div id=root></div>";

    fn dist(path: &str) -> Option<Cow<'static, [u8]>> {
        match path {
            "index.html" => Some(INDEX.into()),
            "assets/index-abc123.js" => Some(b"console.log(1)".as_slice().into()),
            "assets/index-abc123.css" => Some(b"body{}".as_slice().into()),
            _ => None,
        }
    }

    async fn get(path: &str) -> (StatusCode, String, Vec<u8>) {
        let r = respond(&Method::GET, path, dist);
        let ct = r
            .headers()
            .get(CONTENT_TYPE)
            .map(|v| v.to_str().unwrap().to_string())
            .unwrap_or_default();
        let status = r.status();
        let body = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
        (status, ct, body.to_vec())
    }

    #[tokio::test]
    async fn client_routes_get_the_index() {
        for p in ["/", "/traces", "/sessions", "/observations/deep/link"] {
            let (s, ct, body) = get(p).await;
            assert_eq!(
                (s, ct.as_str()),
                (StatusCode::OK, "text/html; charset=utf-8"),
                "{p}"
            );
            assert_eq!(body, INDEX, "{p}");
        }
    }

    #[tokio::test]
    async fn api_paths_are_never_assets() {
        for p in ["/api/nope", "/api", "/api/traces/x/y"] {
            let (s, ct, body) = get(p).await;
            assert_eq!(s, StatusCode::NOT_FOUND, "{p}");
            assert_eq!(ct, "application/json", "{p}");
            assert_eq!(body, br#"{"error":"not found"}"#, "{p}");
        }
        for p in ["//api/nope", "///api"] {
            let (s, ct, _) = get(p).await;
            assert_eq!(
                (s, ct.as_str()),
                (StatusCode::NOT_FOUND, "application/json"),
                "{p}"
            );
        }
        let (s, _, _) = get("/apix").await;
        assert_eq!(s, StatusCode::OK, "only the /api prefix is reserved");
    }

    #[tokio::test]
    async fn files_carry_their_own_mime_type() {
        let (s, ct, body) = get("/assets/index-abc123.js").await;
        assert_eq!((s, ct.as_str()), (StatusCode::OK, "text/javascript"));
        assert_eq!(body, b"console.log(1)");
        let (_, ct, _) = get("/assets/index-abc123.css").await;
        assert_eq!(ct, "text/css");
        let r = respond(&Method::GET, "/assets/index-abc123.js", dist);
        assert_eq!(r.headers()[X_CONTENT_TYPE_OPTIONS], "nosniff");
        assert!(r.headers()[CACHE_CONTROL]
            .to_str()
            .unwrap()
            .contains("immutable"));
    }

    #[tokio::test]
    async fn a_missing_file_is_404_not_the_index() {
        let (s, _, _) = get("/assets/gone-000.js").await;
        assert_eq!(s, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn without_a_build_every_route_says_so() {
        let r = respond(&Method::GET, "/traces", |_| None);
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
        assert!(std::str::from_utf8(&body)
            .unwrap()
            .contains("Frontend not built"));
    }

    #[tokio::test]
    async fn only_reads_are_served() {
        let r = respond(&Method::POST, "/traces", dist);
        assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
    }

    #[tokio::test]
    async fn html_carries_the_hardening_headers() {
        let not_built = respond(&Method::GET, "/", |_| None);
        for r in [respond(&Method::GET, "/traces", dist), not_built] {
            let h = r.headers();
            assert_eq!(
                h[CONTENT_SECURITY_POLICY],
                "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'"
            );
            assert_eq!(h[REFERRER_POLICY], "no-referrer");
            assert_eq!(h[X_FRAME_OPTIONS], "DENY");
        }
    }

    const SECRET: &[u8] = b"[package] name = \"secret\"";

    fn leaky(path: &str) -> Option<Cow<'static, [u8]>> {
        dist(path).or(Some(SECRET.into()))
    }

    const TRAVERSALS: [&str; 6] = [
        "/../Cargo.toml",
        "/..%2fCargo.toml",
        "/%2e%2e/Cargo.toml",
        "/%2E%2E%2FCargo.toml",
        "/assets/..\\..\\Cargo.toml",
        "/assets/../../Cargo.toml",
    ];

    #[tokio::test]
    async fn traversal_never_reaches_a_file() {
        for p in TRAVERSALS {
            let r = respond(&Method::GET, p, leaky);
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{p}");
            let body = axum::body::to_bytes(r.into_body(), 1 << 16).await.unwrap();
            assert_ne!(body.as_ref(), SECRET, "{p}");
        }
    }

    #[tokio::test]
    async fn traversal_through_the_real_embed_is_404_or_the_index() {
        let index = embedded("index.html").map(|b| b.into_owned());
        for p in TRAVERSALS {
            let r = respond(&Method::GET, p, embedded);
            let status = r.status();
            let body = axum::body::to_bytes(r.into_body(), 1 << 20).await.unwrap();
            assert!(!body.windows(9).any(|w| w == b"[package]"), "{p}");
            assert!(
                status == StatusCode::NOT_FOUND || Some(body.to_vec()) == index,
                "{p}: {status}"
            );
        }
    }
}
