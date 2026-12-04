//! Kafka sink. The write is off the hot path: `ThreadedProducer::send` only
//! enqueues into librdkafka's in-memory queue, and a background thread does
//! the I/O. If Kafka is slow or down, the queue fills and events are dropped
//! (counted and logged) instead of adding latency or failing client requests.

// Atomics are integers that many threads can update at the same time without
// a lock (Mutex). `Ordering` says how strictly those updates are ordered
// relative to other memory operations; see the notes on `Relaxed` below.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

// rdkafka is a Rust wrapper around librdkafka, the C Kafka client.
use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::producer::{BaseRecord, DeliveryResult, ProducerContext, ThreadedProducer};
use rdkafka::ClientContext;

// `crate::` means "starting from the root of this crate (project)".
use crate::event::RequestEvent;

/// Receives delivery reports from librdkafka's polling thread.
//
// This struct is a "context": rdkafka calls its methods (callbacks) when things
// happen, for example when a message is delivered or fails.
//
// `failed` is shared via `Arc` so other code could hold a clone and read the
// count. (Right now only this struct holds it, so a plain AtomicU64 would also
// work; Arc keeps that option open.)
struct DeliveryLogger {
    failed: Arc<AtomicU64>,
}

// TRAITS: a trait is a set of methods a type promises to provide, like an
// interface in other languages. `impl Trait for Type` fulfils that promise.
//
// `ClientContext` has default implementations for all its methods, so an empty
// body `{}` is enough: "use the defaults". rdkafka requires it because
// `ProducerContext` builds on top of it.
impl ClientContext for DeliveryLogger {}

impl ProducerContext for DeliveryLogger {
    // An *associated type*: the trait lets each implementor choose a type for
    // per-message user data. We don't attach any, so we use `()` (unit,
    // "nothing").
    type DeliveryOpaque = ();

    // Called on librdkafka's background thread once per message, after it was
    // delivered or failed for good.
    //
    // `&self`: the method borrows the struct read-only. We can still change the
    // counter because atomics allow mutation through a shared `&` reference
    // ("interior mutability"), and they're safe to do so across threads.
    //
    // `DeliveryResult<'_>`: the `'_` is an elided *lifetime*. It says the
    // result borrows data (the message) that is only valid during this call.
    //
    // The leading `_` in `_opaque` tells the compiler the parameter is
    // deliberately unused, which silences the warning.
    fn delivery(&self, result: &DeliveryResult<'_>, _opaque: Self::DeliveryOpaque) {
        // `if let PATTERN = value` runs the block only when the value matches
        // the pattern. Here: only on error. The pattern also *destructures*
        // the error tuple `(KafkaError, message)` and names its parts.
        if let Err((err, _msg)) = result {
            // `Relaxed` means "just make the increment atomic; no ordering
            // guarantees with other memory". That's enough for a counter.
            self.failed.fetch_add(1, Ordering::Relaxed);
            log::warn!("kafka delivery failed: {err}");
        }
    }
}

// `pub` so main.rs and proxy.rs can use it. The fields have no `pub`, so other
// modules can only interact through the methods below (encapsulation).
pub struct KafkaSink {
    // Generic type: a producer whose callbacks go to our `DeliveryLogger`.
    producer: ThreadedProducer<DeliveryLogger>,
    topic: String,
    // Counts events we couldn't even enqueue. Not wrapped in Arc: it lives
    // inside KafkaSink, and the whole KafkaSink is already shared via Arc.
    dropped: AtomicU64,
}

impl KafkaSink {
    // Returns `Result<Self, KafkaError>`: `Ok(sink)` on success or
    // `Err(kafka_error)` on failure. The caller decides what to do; main.rs
    // uses `.expect` to crash with a message.
    pub fn new(brokers: &str, topic: &str) -> Result<Self, KafkaError> {
        // BUILDER PATTERN: each `.set(...)` returns the builder again, so the
        // calls can be chained, and a final call creates the real object.
        let producer: ThreadedProducer<DeliveryLogger> = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("client.id", "pingora-kafka-proe43b298dc367xy")
            // Throughput / durability trade-offs: tune for your cluster.
            .set("compression.type", "lz4")
            .set("linger.ms", "5")          // wait up to 5ms to fill a batch
            .set("batch.num.messages", "1000")
            .set("acks", "1")               // only the partition leader must confirm
            .set("enable.idempotence", "false")
            // Bound memory: when full, `send` returns QueueFull and we drop.
            .set("queue.buffering.max.messages", "100000")
            .set("queue.buffering.max.kbytes", "262144") // 256 MiB
            .set("message.timeout.ms", "10000")
            // THE `?` OPERATOR: if this returns `Err(e)`, `?` immediately
            // returns `Err(e)` from `new`. If it's `Ok(v)`, `?` unwraps it to
            // `v`. It's Rust's short way to pass errors up to the caller.
            .create_with_context(DeliveryLogger {
                failed: Arc::new(AtomicU64::new(0)),
            })?;

        // Wrap the finished struct in `Ok` to match the `Result` return type.
        Ok(Self {
            producer,
            topic: topic.to_string(), // copy the borrowed &str into an owned String
            dropped: AtomicU64::new(0),
        })
    }

    /// Non-blocking. Never fails the request path.
    //
    // It returns nothing (no `-> ...`) on purpose: errors are logged and
    // counted here instead of being handed to the caller.
    pub fn publish(&self, key: &str, event: &RequestEvent) {
        // `match` is like a switch that must handle every possible case. A
        // Result has exactly two: Ok and Err. Each "arm" can bind the inner
        // value to a name (`p`, `e`).
        let payload = match serde_json::to_vec(event) {
            Ok(p) => p, // the arm's value becomes the value of `payload`
            Err(e) => {
                log::error!("serialize event: {e}");
                return; // leave `publish` early; nothing to send
            }
        };

        // A record borrows the topic, key and payload; nothing is copied yet.
        let record = BaseRecord::to(&self.topic).key(key).payload(&payload);

        // `send` only puts the record on an in-memory queue. It fails right
        // away if that queue is full (e.g. Kafka is down). On failure it hands
        // back `(error, record)`; we ignore the record with `_`.
        if let Err((err, _)) = self.producer.send(record) {
            // `fetch_add` returns the *previous* value, so +1 gives the new total.
            let n = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            // Log sparsely so an outage doesn't flood the logs.
            if n == 1 || n % 1000 == 0 {
                log::warn!("kafka enqueue failed ({n} dropped so far): {err}");
            }
        }
    }
}
