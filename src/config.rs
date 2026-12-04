//! Runtime configuration, read from the environment (and `.env` if present).

pub struct Config {
    pub listen: String,
    pub upstream_host: String,
    pub upstream_port: u16,
    pub upstream_tls: bool,
    pub upstream_sni: String,
    pub kafka_brokers: String,
    pub kafka_topic: String,
    pub max_body_capture: usize,
    pub threads: usize,
}

impl Config {
    /// Panics with the variable name if a numeric value fails to parse.
    pub fn from_env() -> Self {
        // Read first: the SNI default below depends on it.
        let upstream_host = env_or("UPSTREAM_HOST", "127.0.0.1");

        Self {
            listen: env_or("LISTEN_ADDR", "0.0.0.0:6188"),
            upstream_port: env_or("UPSTREAM_PORT", "8080").parse().expect("UPSTREAM_PORT"),
            upstream_tls: env_or("UPSTREAM_TLS", "false") == "true",
            upstream_sni: env_or("UPSTREAM_SNI", &upstream_host),
            // Must come after the borrow above, since this moves it.
            upstream_host,
            kafka_brokers: env_or("KAFKA_BROKERS", "localhost:9092"),
            kafka_topic: env_or("KAFKA_TOPIC", "proxy.requests"),
            max_body_capture: env_or("MAX_BODY_CAPTURE_BYTES", "65536")
                .parse()
                .expect("MAX_BODY_CAPTURE_BYTES"),
            // Pingora's own default is 1 worker thread; use every core instead.
            threads: match std::env::var("PROXY_THREADS") {
                Ok(v) => v.parse().expect("PROXY_THREADS"),
                Err(_) => std::thread::available_parallelism().map_or(1, |n| n.get()),
            },
        }
    }
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}
