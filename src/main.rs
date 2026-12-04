//! Reverse proxy built on Pingora that forwards traffic to an upstream and
//! mirrors every request (metadata + capped body) to a Kafka topic.

mod config;
mod event;
mod kafka;
mod proxy;

use std::sync::Arc;
use pingora::prelude::*;
use config::Config;
use kafka::KafkaSink;
use proxy::Proxy;

fn main() {
    // A missing .env is fine; real environment variables take precedence.
    let _ = dotenvy::dotenv();
    env_logger::init();

    let cfg = Config::from_env();

    // One producer shared by every worker thread: librdkafka is thread-safe and
    // batches better with a single producer.
    let kafka = Arc::new(
        KafkaSink::new(&cfg.kafka_brokers, &cfg.kafka_topic).expect("create kafka producer"),
    );

    let mut server = Server::new(None).expect("create server");
    server.bootstrap();

    let proxy = Proxy {
        upstream: (cfg.upstream_host, cfg.upstream_port),
        upstream_tls: cfg.upstream_tls,
        upstream_sni: cfg.upstream_sni,
        kafka,
        max_body_capture: cfg.max_body_capture,
    };

    let mut service = http_proxy_service(&server.configuration, proxy);
    service.add_tcp(&cfg.listen);
    service.threads = Some(cfg.threads);
    server.add_service(service);

    log::info!(
        "listening on {} with {} threads, mirroring to kafka topic {}",
        cfg.listen, cfg.threads, cfg.kafka_topic
    );
    // Never returns. Events still queued in the producer at SIGKILL are lost.
    server.run_forever();
}
