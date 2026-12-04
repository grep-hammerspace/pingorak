//! Reverse proxy built on Pingora that forwards traffic to an upstream and
//! mirrors every request (metadata + capped body) to a Kafka topic.
//
// RUST NOTE: comments that start with `//!` document the *enclosing* item (here,
// the whole crate). `///` documents the item that follows it. Both show up in
// `cargo doc`. Plain `//` comments, like this one, are just for readers.

// `mod foo;` tells the compiler "there is a module called `foo`; load it from
// `src/foo.rs`". Without these lines the other files would not be compiled.
// Modules are private by default, which is fine: only this crate uses them.
mod config;
mod event;
mod kafka;
mod proxy;

// `use` brings a name into scope so we can write `Arc` instead of
// `std::sync::Arc` everywhere. `std` is Rust's standard library.
use std::sync::Arc;

// A "prelude" is a module that re-exports the names you'll almost always need.
// `*` (a glob import) pulls in all of them: `Server`, `http_proxy_service`, etc.
use pingora::prelude::*;

// These come from our own modules declared above.
use config::Config;
use kafka::KafkaSink;
use proxy::Proxy;

// `main` is the program's entry point. It returns `()` ("unit", i.e. nothing).
// Note this is a normal (synchronous) function: Pingora starts and manages its
// own async runtime internally, so we don't need `#[tokio::main]` here.
fn main() {
    // Load .env from the current directory if present. Real environment
    // variables take precedence over values in the file.
    //
    // `dotenv()` returns a `Result`. Assigning it to `_` explicitly says "I'm
    // ignoring this on purpose" (a missing .env file is fine). Without it the
    // compiler warns that a `Result` was left unused.
    let _ = dotenvy::dotenv();

    // Sets up the `log` macros (`log::info!`, `log::warn!`, ...) to print to
    // stderr. The level is controlled by the `RUST_LOG` env var.
    env_logger::init();

    // `let` creates a variable. Variables are immutable unless declared `let mut`.
    // `Config::from_env()` is an "associated function" (like a static method).
    let cfg = Config::from_env();

    // `KafkaSink::new(...)` returns `Result<KafkaSink, KafkaError>`.
    // `.expect("msg")` unwraps the `Ok` value, or crashes (panics) with "msg"
    // if it was an `Err`. That's acceptable at start-up: without Kafka there's
    // no point running.
    //
    // `&cfg.kafka_brokers` *borrows* the String (passes a reference) instead of
    // moving it, so `cfg` still owns it and we can use `cfg.kafka_topic` later.
    //
    // `Arc::new` wraps the sink so it can be shared by many threads; each
    // worker thread gets a cheap clone of the pointer, not a copy of the sink.
    let kafka = Arc::new(
        KafkaSink::new(&cfg.kafka_brokers, &cfg.kafka_topic).expect("create kafka producer"),
    );

    // `None` = no command-line options; use Pingora's defaults.
    // `mut` because `bootstrap()` and `add_service()` modify the server.
    let mut server = Server::new(None).expect("create server");
    server.bootstrap();

    // Build our `Proxy` struct (defined in src/proxy.rs) using struct-literal
    // syntax. `kafka,` is shorthand for `kafka: kafka,`.
    //
    // OWNERSHIP: `cfg.upstream_host` and `cfg.upstream_sni` are *moved* into
    // `proxy` here (Strings aren't copied implicitly). After this, `cfg` can't
    // use those two fields any more, but its other fields are still usable,
    // which is why `cfg.listen` works below. `kafka` is moved in too.
    let proxy = Proxy {
        upstream: (cfg.upstream_host, cfg.upstream_port), // a tuple: (String, u16)
        upstream_tls: cfg.upstream_tls,
        upstream_sni: cfg.upstream_sni,
        kafka,
        max_body_capture: cfg.max_body_capture,
    };

    // Wrap our `Proxy` (which implements Pingora's `ProxyHttp` trait) in an
    // HTTP proxy service, tell it which address to listen on, and register it.
    let mut service = http_proxy_service(&server.configuration, proxy);
    service.add_tcp(&cfg.listen);
    server.add_service(service);

    // `{}` placeholders are filled in by the arguments that follow, like printf.
    log::info!("listening on {}, mirroring to kafka topic {}", cfg.listen, cfg.kafka_topic);
    // Never returns; the process exits on shutdown. ThreadedProducer flushes
    // what it can on drop, but events still queued at SIGKILL are lost.
    server.run_forever();
}
