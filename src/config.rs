//! Runtime configuration, read from the environment (and `.env` if present).

// A `struct` groups named fields, like a class with only data.
// `pub` makes the struct (and each field) visible outside this module; without
// `pub` on a field, other files couldn't read `cfg.listen`, for example.
//
// Types used here:
//   String  - an owned, growable, heap-allocated UTF-8 string.
//   u16     - unsigned 16-bit integer (0..=65535), a natural fit for a port.
//   bool    - true / false.
//   usize   - unsigned integer the size of a pointer (64-bit on most machines);
//             Rust uses it for lengths and indexes.
pub struct Config {
    pub listen: String,
    pub upstream_host: String,
    pub upstream_port: u16,
    pub upstream_tls: bool,
    pub upstream_sni: String,
    pub kafka_brokers: String,
    pub kafka_topic: String,
    pub max_body_capture: usize,
}

// `impl Config { ... }` is where methods and associated functions for `Config`
// live. Rust keeps data (the struct) and behaviour (the impl) separate.
impl Config {
    /// Panics with the variable name if a numeric value fails to parse.
    //
    // `-> Self` means "returns a Config" (`Self` is an alias for the type
    // being implemented). There's no `self` parameter, so this is called as
    // `Config::from_env()` rather than on an existing value.
    pub fn from_env() -> Self {
        // Read this first because the SNI default below depends on it.
        let upstream_host = env_or("UPSTREAM_HOST", "127.0.0.1");

        // The last expression in a function, with no trailing `;`, is its
        // return value. So this `Self { ... }` block is what gets returned;
        // no `return` keyword needed.
        Self {
            listen: env_or("LISTEN_ADDR", "0.0.0.0:6188"),

            // `.parse()` turns a string into another type. Which type? Rust
            // infers it from the field: `upstream_port` is `u16`, so it parses
            // a u16. It returns a `Result` (the text might not be a number),
            // and `.expect(...)` unwraps it or panics with that message.
            upstream_port: env_or("UPSTREAM_PORT", "8080").parse().expect("UPSTREAM_PORT"),

            // Comparing a `String` with a `&str` literal using `==` just works.
            upstream_tls: env_or("UPSTREAM_TLS", "false") == "true",

            // `&upstream_host` borrows the String as a `&str` (a read-only
            // view of the text), which is what `env_or` takes.
            upstream_sni: env_or("UPSTREAM_SNI", &upstream_host),

            // Field-init shorthand: same as `upstream_host: upstream_host`.
            // This *moves* the String into the struct. It has to come after
            // the borrow above: once moved, `upstream_host` can't be used.
            upstream_host,

            kafka_brokers: env_or("KAFKA_BROKERS", "localhost:9092"),
            kafka_topic: env_or("KAFKA_TOPIC", "proxy.requests"),
            max_body_capture: env_or("MAX_BODY_CAPTURE_BYTES", "65536")
                .parse()
                .expect("MAX_BODY_CAPTURE_BYTES"),
        }
    }
}

// A private helper (no `pub`), only usable inside this file.
//
// `&str` vs `String`: `&str` is a borrowed slice of text (it doesn't own the
// memory), and `String` owns its memory. Taking `&str` parameters is idiomatic
// because callers can pass literals ("abc") or borrow a String (&my_string).
fn env_or(key: &str, default: &str) -> String {
    // `std::env::var` returns `Result<String, VarError>`.
    // `.unwrap_or_else(|_| ...)` gives the `Ok` value, or runs the closure on
    // error. `|_| ...` is a closure (an anonymous function); `_` ignores its
    // argument (the error). `.to_string()` makes an owned String from `&str`.
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}
