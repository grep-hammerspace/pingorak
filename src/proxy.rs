//! The Pingora `ProxyHttp` implementation: forwards to a single upstream,
//! captures the request body as it streams, and emits one event per request.
//!
//! Pingora calls `new_ctx` for each request, then the hooks below at fixed
//! points in its life. Hooks not written here use Pingora's defaults.

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use bytes::{Bytes, BytesMut};
use pingora::http::RequestHeader;
use pingora::prelude::*;

use crate::event::{new_event_id, now_ms, RequestEvent};
use crate::kafka::KafkaSink;

/// Headers whose values must never leave the proxy.
const REDACTED_HEADERS: &[&str] = &["authorization", "proxy-authorization", "cookie", "set-cookie"];

/// Shared, read-only state for all requests. Pingora calls the hooks from many
/// threads at once, so they only get `&self`.
pub struct Proxy {
    pub upstream: (String, u16),
    pub upstream_tls: bool,
    pub upstream_sni: String,
    pub kafka: Arc<KafkaSink>,
    pub max_body_capture: usize,
}

/// Per-request state, owned by one request, so it can be mutated without locks.
pub struct Ctx {
    started: Instant,
    /// Captured copy of the body, capped at `max_body_capture`.
    body: BytesMut,
    /// The real total body length, even past the cap.
    body_len: usize,
    body_truncated: bool,
}

#[async_trait]
impl ProxyHttp for Proxy {
    type CTX = Ctx;

    fn new_ctx(&self) -> Ctx {
        Ctx {
            started: Instant::now(),
            body: BytesMut::new(),
            body_len: 0,
            body_truncated: false,
        }
    }

    /// Called once per request (and again on each retry). Always the same
    /// upstream, so Pingora reuses pooled connections to it.
    async fn upstream_peer(&self, _session: &mut Session, _ctx: &mut Ctx) -> Result<Box<HttpPeer>> {
        let peer = HttpPeer::new(
            (self.upstream.0.as_str(), self.upstream.1),
            self.upstream_tls,
            self.upstream_sni.clone(),
        );
        Ok(Box::new(peer))
    }

    /// Called for each chunk of the request body as it streams to the upstream.
    /// Copies up to `max_body_capture` bytes and leaves the chunk untouched, so
    /// the upstream still gets the full, unmodified body.
    async fn request_body_filter(
        &self,
        _session: &mut Session,
        body: &mut Option<Bytes>,
        _end_of_stream: bool,
        ctx: &mut Ctx,
    ) -> Result<()> {
        if let Some(chunk) = body {
            ctx.body_len += chunk.len();

            let room = self.max_body_capture.saturating_sub(ctx.body.len());
            if room > 0 {
                ctx.body.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            if chunk.len() > room {
                ctx.body_truncated = true;
            }
        }
        Ok(())
    }

    /// Always runs once per request, after the response has been sent (or the
    /// request failed), so every request produces exactly one Kafka event and
    /// the event carries the final status and latency.
    async fn logging(&self, session: &mut Session, err: Option<&pingora::Error>, ctx: &mut Ctx) {
        let req = session.req_header();

        let host = req
            .headers
            .get("host")
            .and_then(|h| h.to_str().ok())
            .map(str::to_owned);

        let ts_ms = now_ms();
        let event = RequestEvent {
            id: new_event_id(ts_ms),
            ts_ms,
            client_addr: session.client_addr().map(|a| a.to_string()),
            method: req.method.to_string(),
            host: host.clone(),
            uri: req.uri.to_string(),
            http_version: format!("{:?}", req.version),
            headers: redacted_headers(req),
            body_b64: B64.encode(&ctx.body),
            body_len: ctx.body_len,
            body_truncated: ctx.body_truncated,
            response_status: session.response_written().map(|r| r.status.as_u16()),
            duration_ms: ctx.started.elapsed().as_millis(),
            error: err.map(|e| e.to_string()),
        };

        // Partition by host so per-site ordering is preserved. Change to
        // client IP, path, or None for a different distribution.
        let key = host.as_deref().unwrap_or("-");
        self.kafka.publish(key, &event);
    }
}

/// Request headers as (name, value) pairs, with sensitive values replaced.
fn redacted_headers(req: &RequestHeader) -> Vec<(String, String)> {
    req.headers
        .iter()
        .map(|(k, v)| {
            let name = k.as_str().to_string();
            let value = if REDACTED_HEADERS.contains(&name.as_str()) {
                "[redacted]".to_string()
            } else {
                // Header values may not be valid UTF-8.
                String::from_utf8_lossy(v.as_bytes()).into_owned()
            };
            (name, value)
        })
        .collect()
}
