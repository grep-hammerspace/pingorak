//! Kafka sink. The write is off the hot path: `ThreadedProducer::send` only
//! enqueues into librdkafka's in-memory queue, and a background thread does
//! the I/O. If Kafka is slow or down, the queue fills and events are dropped
//! (counted and logged) instead of adding latency or failing client requests.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::producer::{BaseRecord, DeliveryResult, ProducerContext, ThreadedProducer};
use rdkafka::ClientContext;

use crate::event::RequestEvent;

/// Receives delivery reports from librdkafka's polling thread and counts
/// messages that were enqueued but failed to deliver.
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

pub struct KafkaSink {
    producer: ThreadedProducer<DeliveryLogger>,
    topic: String,
    /// Events that couldn't be enqueued (queue full).
    dropped: AtomicU64,
}

impl KafkaSink {
    pub fn new(brokers: &str, topic: &str) -> Result<Self, KafkaError> {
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
            .set("queue.buffering.max.kbytes", "262144") // 256 MiB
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

    /// Non-blocking. Never fails the request path: errors are logged and
    /// counted here.
    pub fn publish(&self, key: &str, event: &RequestEvent) {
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
