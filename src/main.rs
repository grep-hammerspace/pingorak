//! Reverse proxy built on Pingora that forwards traffic to an upstream and
//! mirrors every request (metadata + capped body) to a Kafka topic.
//!
//! The Kafka write is off the hot path: `ThreadedProducer::send` only enqueues
//! into librdkafka's in-memory queue, and a background thread does the I/O.
//! If Kafka is slow or down, the queue fills and events are dropped (counted
//! and logged) instead of adding latency or failing client requests.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use bytes::{Bytes, BytesMut};
use pingora::prelude::*;
use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::producer::{BaseRecord, DeliveryResult, ProducerContext, ThreadedProducer};
use rdkafka::ClientContext;
use serde::Serialize;

// ---------------------------------------------------------------------------
// Kafka side
// ---------------------------------------------------------------------------

/// Receives delivery reports from librdkafka's polling thread.
struct DeliveryLogger {
    failed: Arc<AtomicU64>,
}

impl ClientContext for DeliveryLogger {}

impl ProducerContext for DeliveryLogger {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _opaque: Self::DeliveryOpaque) {
        if let Err((err, _msg)) = result {
            self.failed.fetch_add(1, Ordering::Relaxed);
            log::warn!("kafka delivery failed: {err}");
        }
    }
}

#[derive(Serialize)]
struct RequestEvent {
    id: String,
    ts_ms: u128,
    client_addr: Option<String>,
    method: String,
    host: Option<String>,
    uri: String,
    http_version: String,
    headers: Vec<(String, String)>,
    /// Base64 of the captured request body (possibly truncated).
    body_b64: String,
    body_len: usize,
    body_truncated: bool,
    // Filled in at the end of the request:
    response_status: Option<u16>,
    duration_ms: u128,
    error: Option<String>,
}

struct KafkaSink {
    producer: ThreadedProducer<DeliveryLogger>,
    topic: String,
    dropped: AtomicU64,
}

impl KafkaSink {help: view all installed commands with `cargo --list`
help: find a package to install `rin` with `cargo search cargo-rin`
asad@basalt:~/Projects/personal/rust/pingorak$ cargo run
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.27s
     Running `target/debug/pingora-kafka-proxy`
[2026-12-04T12:56:06Z INFO  pingora_core::server::bootstrap_services] Bootstrap starting
[2026-12-04T12:56:06Z INFO  pingora_core::server::bootstrap_services] Bootstrap done
[2026-12-04T12:56:06Z INFO  pingora_kafka_proxy] listening on 0.0.0.0:6188, mirroring to kafka topic proxy.requests
[2026-12-04T12:56:06Z INFO  pingora_core::server] Server starting
[2026-12-04T12:56:06Z INFO  pingora_core::server] Starting services in dependency order: ["Pingora HTTP Proxy Service"]
[2026-12-04T12:56:06Z INFO  pingora_core::server] Starting service: Pingora HTTP Proxy Service
[2026-12-04T12:56:09Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:10Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:11Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:12Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:13Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:14Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:15Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:16Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:17Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:18Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:19Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
^C[2026-12-04T12:56:20Z INFO  pingora_core::server] SIGINT received, exiting
[2026-12-04T12:56:20Z INFO  pingora_core::server] Waiting for runtimes to exit!
[2026-12-04T12:56:20Z INFO  pingora_core::server] Waiting for service runtime Pingora HTTP Proxy Service to exit
[2026-12-04T12:56:20Z INFO  pingora_core::server] Service runtime Pingora HTTP Proxy Service exited after 86.354µs
[2026-12-04T12:56:20Z INFO  pingora_core::server] All runtimes exited, exiting nowhelp: view all installed commands with `cargo --list`
help: find a package to install `rin` with `cargo search cargo-rin`
asad@basalt:~/Projects/personal/rust/pingorak$ cargo run
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 0.27s
     Running `target/debug/pingora-kafka-proxy`
[2026-12-04T12:56:06Z INFO  pingora_core::server::bootstrap_services] Bootstrap starting
[2026-12-04T12:56:06Z INFO  pingora_core::server::bootstrap_services] Bootstrap done
[2026-12-04T12:56:06Z INFO  pingora_kafka_proxy] listening on 0.0.0.0:6188, mirroring to kafka topic proxy.requests
[2026-12-04T12:56:06Z INFO  pingora_core::server] Server starting
[2026-12-04T12:56:06Z INFO  pingora_core::server] Starting services in dependency order: ["Pingora HTTP Proxy Service"]
[2026-12-04T12:56:06Z INFO  pingora_core::server] Starting service: Pingora HTTP Proxy Service
[2026-12-04T12:56:09Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:10Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:11Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:12Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:13Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:14Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:15Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:16Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:17Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:18Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
[2026-12-04T12:56:19Z ERROR pingora_proxy] Fail to proxy: Upstream ConnectRefused context: Fail to connect to addr: 127.0.0.1:8080, scheme: HTTP, sni: 127.0.0.1 cause:  context: Fail to connect to 127.0.0.1:8080 cause: Connection refused (os error 111), status: 502, tries: 1, retry: false, POST /hello, Host: localhost:6188
^C[2026-12-04T12:56:20Z INFO  pingora_core::server] SIGINT received, exiting
[2026-12-04T12:56:20Z INFO  pingora_core::server] Waiting for runtimes to exit!
[2026-12-04T12:56:20Z INFO  pingora_core::server] Waiting for service runtime Pingora HTTP Proxy Service to exit
[2026-12-04T12:56:20Z INFO  pingora_core::server] Service runtime Pingora HTTP Proxy Service exited after 86.354µs
[2026-12-04T12:56:20Z INFO  pingora_core::server] All runtimes exited, exiting now
    fn new(brokers: &str, topic: &str) -> Result<Self, KafkaError> {
        let producer: ThreadedProducer<DeliveryLogger> = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("client.id", "pingora-kafka-proxy")
            // Throughput / durability trade-offs: tune for your cluster.
            .set("compression.type", "lz4")
            .set("linger.ms", "5")
            .set("batch.num.messages", "1000")
            .set("acks", "1")
            .set("enable.idempotence", "false")
            // Bound memory: when full, `send` returns QueueFull and we drop.
            .set("queue.buffering.max.messages", "100000")
            .set("queue.buffering.max.kbytes", "262144")
            .set("message.timeout.ms", "10000")
            .create_with_context(DeliveryLogger {
                failed: Arc::new(AtomicU64::new(0)),
            })?;
        Ok(Self {
            producer,
            topic: topic.to_string(),
            dropped: AtomicU64::new(0),
        })
    }

    /// Non-blocking. Never fails the request path.
    fn publish(&self, key: &str, event: &RequestEvent) {
        let payload = match serde_json::to_vec(event) {
            Ok(p) => p,
            Err(e) => {
                log::error!("serialize event: {e}");
                return;
            }
        };
        let record = BaseRecord::to(&self.topic).key(key).payload(&payload);
        if let Err((err, _)) = self.producer.send(record) {
            let n = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            // Log sparsely so an outage doesn't flood the logs.
            if n == 1 || n % 1000 == 0 {
                log::warn!("kafka enqueue failed ({n} dropped so far): {err}");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Proxy side
// ---------------------------------------------------------------------------

/// Headers whose values must never leave the proxy.
const REDACTED_HEADERS: &[&str] = &["authorization", "proxy-authorization", "cookie", "set-cookie"];

struct Proxy {
    upstream: (String, u16),
    upstream_tls: bool,
    upstream_sni: String,
    kafka: Arc<KafkaSink>,
    max_body_capture: usize,
}

/// Per-request state.
struct Ctx {
    started: Instant,
    body: BytesMut,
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

    async fn upstream_peer(&self, _session: &mut Session, _ctx: &mut Ctx) -> Result<Box<HttpPeer>> {
        let peer = HttpPeer::new(
            (self.upstream.0.as_str(), self.upstream.1),
            self.upstream_tls,
            self.upstream_sni.clone(),
        );
        Ok(Box::new(peer))
    }

    /// Called for each chunk of the request body as it streams to the upstream.
    /// We copy up to `max_body_capture` bytes and leave the chunk untouched, so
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

        let headers = req
            .headers
            .iter()
            .map(|(k, v)| {
                let name = k.as_str().to_string();
                let value = if REDACTED_HEADERS.contains(&name.as_str()) {
                    "[redacted]".to_string()
                } else {
                    String::from_utf8_lossy(v.as_bytes()).into_owned()
                };
                (name, value)
            })
            .collect();

        let host = req
            .headers
            .get("host")
            .and_then(|h| h.to_str().ok())
            .map(str::to_owned);

        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);

        let event = RequestEvent {
            id: format!("{ts_ms:x}-{:016x}", rand_u64()),
            ts_ms,
            client_addr: session.client_addr().map(|a| a.to_string()),
            method: req.method.to_string(),
            host: host.clone(),
            uri: req.uri.to_string(),
            http_version: format!("{:?}", req.version),
            headers,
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

/// Cheap unique-ish suffix for event ids (no extra dependency).
fn rand_u64() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    RandomState::new().build_hasher().finish()
}

// ---------------------------------------------------------------------------
// Wiring
// ---------------------------------------------------------------------------

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn main() {
    // Load .env from the current directory if present. Real environment
    // variables take precedence over values in the file.
    let _ = dotenvy::dotenv();
    env_logger::init();

    let listen = env_or("LISTEN_ADDR", "0.0.0.0:6188");
    let upstream_host = env_or("UPSTREAM_HOST", "127.0.0.1");
    let upstream_port: u16 = env_or("UPSTREAM_PORT", "8080").parse().expect("UPSTREAM_PORT");
    let upstream_tls = env_or("UPSTREAM_TLS", "false") == "true";
    let upstream_sni = env_or("UPSTREAM_SNI", &upstream_host);
    let brokers = env_or("KAFKA_BROKERS", "localhost:9092");
    let topic = env_or("KAFKA_TOPIC", "proxy.requests");
    let max_body_capture: usize = env_or("MAX_BODY_CAPTURE_BYTES", "65536")
        .parse()
        .expect("MAX_BODY_CAPTURE_BYTES");
    // Pingora's default is a single worker thread per service.
    let threads: usize = match std::env::var("PROXY_THREADS") {
        Ok(v) => v.parse().expect("PROXY_THREADS"),
        Err(_) => std::thread::available_parallelism().map_or(1, |n| n.get()),
    };

    let kafka = Arc::new(KafkaSink::new(&brokers, &topic).expect("create kafka producer"));

    let mut server = Server::new(None).expect("create server");
    server.bootstrap();

    let proxy = Proxy {
        upstream: (upstream_host, upstream_port),
        upstream_tls,
        upstream_sni,
        kafka: kafka.clone(),
        max_body_capture,
    };

    let mut service = http_proxy_service(&server.configuration, proxy);
    service.add_tcp(&listen);
    service.threads = Some(threads);
    server.add_service(service);

    log::info!("listening on {listen} ({threads} threads), mirroring to kafka topic {topic}");
    // Never returns; the process exits on shutdown. ThreadedProducer flushes
    // what it can on drop, but events still queued at SIGKILL are lost.
    server.run_forever();
}