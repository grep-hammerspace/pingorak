//! The Pingora `ProxyHttp` implementation: forwards to a single upstream,
//! captures the request body as it streams, and emits one event per request.
//!
//! How Pingora uses this: for every incoming request it calls `new_ctx` to make
//! fresh per-request state, then calls the trait methods below ("hooks") at
//! fixed points in the request's life. Any hook we don't write uses Pingora's
//! default behaviour.

use std::sync::Arc;
use std::time::Instant; // a monotonic clock, good for measuring durations

use async_trait::async_trait;
// `Engine as _` imports the trait so its methods (like `.encode`) can be used,
// without adding the name `Engine` to this file. `STANDARD as B64` renames on
// import.
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
// `Bytes` is a cheaply cloneable, read-only byte buffer; `BytesMut` is its
// growable, writable sibling. They're the standard byte types in async Rust.
use bytes::{Bytes, BytesMut};
use pingora::http::RequestHeader;
use pingora::prelude::*;

use crate::event::{new_event_id, now_ms, RequestEvent};
use crate::kafka::KafkaSink;

/// Headers whose values must never leave the proxy.
//
// `const` is a compile-time constant. Its type `&[&str]` reads as "a borrowed
// slice of string slices". The data is baked into the binary, so it lives for
// the whole program (its lifetime is `'static`).
const REDACTED_HEADERS: &[&str] = &["authorization", "proxy-authorization", "cookie", "set-cookie"];

// Shared, read-only config for *all* requests. Pingora keeps one `Proxy` and
// calls its methods from many threads at once, which is why each hook takes
// `&self` (a shared borrow) and never `&mut self`.
pub struct Proxy {
    pub upstream: (String, u16), // (host, port); read with .0 and .1
    pub upstream_tls: bool,
    pub upstream_sni: String,
    // `Arc` so main.rs could keep or clone a handle too. All requests use
    // this one KafkaSink.
    pub kafka: Arc<KafkaSink>,
    pub max_body_capture: usize,
}

/// Per-request state.
//
// Unlike `Proxy`, each request gets its *own* `Ctx` and it's passed as
// `&mut Ctx` (an exclusive, writable borrow), so we can change it freely with
// no locks: no one else can touch it at the same time.
pub struct Ctx {
    started: Instant,
    body: BytesMut,       // the captured (possibly truncated) copy of the body
    body_len: usize,      // the *real* total body length, even past the cap
    body_truncated: bool,
}

// Trait methods can't be `async fn` in every situation Pingora needs, so the
// `#[async_trait]` macro rewrites the async methods below into a form that
// works (it boxes the returned futures). Pingora's trait is declared with it,
// so our impl must use it as well.
#[async_trait]
impl ProxyHttp for Proxy {
    // Associated type: tells Pingora "my per-request state type is `Ctx`".
    type CTX = Ctx;

    // Called once at the start of each request to make its state.
    fn new_ctx(&self) -> Ctx {
        Ctx {
            started: Instant::now(),
            body: BytesMut::new(),
            body_len: 0,
            body_truncated: false,
        }
    }

    // Required hook: which server should this request go to?
    //
    // `async fn`: the function can `.await` (pause without blocking the
    // thread). We don't await anything here, but the trait requires async.
    //
    // `Result<Box<HttpPeer>>`: the `Result` here is Pingora's alias with the
    // error type already filled in (from the prelude). `Box` puts the value on
    // the heap; Pingora's API asks for it.
    async fn upstream_peer(&self, _session: &mut Session, _ctx: &mut Ctx) -> Result<Box<HttpPeer>> {
        let peer = HttpPeer::new(
            // `.as_str()` borrows the String as &str; `.1` is the u16 port.
            (self.upstream.0.as_str(), self.upstream.1),
            self.upstream_tls,
            // `HttpPeer` needs an owned String, but we only have `&self` and
            // can't move the field out of a borrow, so we `.clone()` it.
            self.upstream_sni.clone(),
        );
        Ok(Box::new(peer))
    }

    /// Called for each chunk of the request body as it streams to the upstream.
    /// We copy up to `max_body_capture` bytes and leave the chunk untouched, so
    /// the upstream still gets the full, unmodified body.
    //
    // `body: &mut Option<Bytes>`: a writable reference to "maybe a chunk".
    // Pingora passes `&mut` so a filter *could* change or replace the chunk.
    // We only read it.
    async fn request_body_filter(
        &self,
        _session: &mut Session,
        body: &mut Option<Bytes>,
        _end_of_stream: bool,
        ctx: &mut Ctx,
    ) -> Result<()> {
        // Run only if there is a chunk; `chunk` is a reference to the Bytes
        // inside the Option.
        if let Some(chunk) = body {
            ctx.body_len += chunk.len();

            // How much more we may capture. `saturating_sub` stops at 0
            // instead of underflowing. (Plain `a - b` on unsigned ints panics
            // in debug builds if b > a.)
            let room = self.max_body_capture.saturating_sub(ctx.body.len());
            if room > 0 {
                // `&chunk[..n]` is a *slice*: a view of the first n bytes,
                // with no copy. `extend_from_slice` then copies those bytes
                // into our buffer. `.min(room)` caps n.
                ctx.body.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
            if chunk.len() > room {
                ctx.body_truncated = true;
            }
        }
        // `Ok(())`: success, with nothing to return.
        Ok(())
    }

    /// Always runs once per request, after the response has been sent (or the
    /// request failed), so every request produces exactly one Kafka event and
    /// the event carries the final status and latency.
    //
    // `err: Option<&pingora::Error>` is `Some(&error)` if the request failed.
    async fn logging(&self, session: &mut Session, err: Option<&pingora::Error>, ctx: &mut Ctx) {
        // A reference to the request's headers (method, URI, header map...).
        let req = session.req_header();

        // Typical Option chaining, step by step:
        //   .get("host")         -> Option<&HeaderValue>  (header may be absent)
        //   .and_then(...)       -> to_str() returns a Result (non-ASCII values
        //                           fail); `.ok()` turns it into an Option and
        //                           and_then flattens Option<Option<_>> into one.
        //   .map(str::to_owned)  -> &str to an owned String. `str::to_owned` is a
        //                           function passed by name, same as |s| s.to_owned().
        // The result is `Option<String>`.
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
            // `host` is used again below, so we clone it instead of moving it.
            host: host.clone(),
            uri: req.uri.to_string(),
            // `{:?}` uses the `Debug` format, which prints e.g. "HTTP/1.1".
            http_version: format!("{:?}", req.version),
            headers: redacted_headers(req),
            body_b64: B64.encode(&ctx.body),
            body_len: ctx.body_len,
            body_truncated: ctx.body_truncated,
            // `response_written()` is None if no response went out (e.g. the
            // upstream was unreachable before anything was sent).
            response_status: session.response_written().map(|r| r.status.as_u16()),
            duration_ms: ctx.started.elapsed().as_millis(),
            error: err.map(|e| e.to_string()),
        };

        // Partition by host so per-site ordering is preserved. Change to
        // client IP, path, or None for a different distribution.
        //
        // `as_deref()` turns `&Option<String>` into `Option<&str>` (a borrowed
        // view, no copy). `unwrap_or("-")` gives a fallback when there's no
        // Host header.
        let key = host.as_deref().unwrap_or("-");
        self.kafka.publish(key, &event);
    }
}

/// Request headers as (name, value) pairs, with sensitive values replaced.
fn redacted_headers(req: &RequestHeader) -> Vec<(String, String)> {
    // ITERATORS: `.iter()` yields items one by one, `.map(...)` changes each
    // item, and `.collect()` gathers them into a collection. The collection
    // type (Vec<(String, String)>) is inferred from the return type.
    // Iterators are lazy: nothing runs until `.collect()` pulls the items.
    req.headers
        .iter()
        // The closure takes a (name, value) tuple and destructures it into
        // `k` and `v`.
        .map(|(k, v)| {
            let name = k.as_str().to_string();
            // `if` is an expression in Rust, so it produces a value we can
            // assign, much like a ternary `cond ? a : b` in other languages.
            let value = if REDACTED_HEADERS.contains(&name.as_str()) {
                "[redacted]".to_string()
            } else {
                // Header values are raw bytes and may not be valid UTF-8.
                // `from_utf8_lossy` swaps invalid bytes for U+FFFD and doesn't
                // fail; `.into_owned()` turns the result into a String.
                String::from_utf8_lossy(v.as_bytes()).into_owned()
            };
            (name, value) // the closure returns this tuple
        })
        .collect()
}
