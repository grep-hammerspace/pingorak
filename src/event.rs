//! The record published to Kafka for every proxied request.

use std::time::{SystemTime, UNIX_EPOCH}; // `{a, b}` imports several names at once

use serde::Serialize;

// `#[derive(Serialize)]` is an *attribute* that runs a macro at compile time.
// serde generates the code that turns this struct into JSON (or another
// format), so we never write the conversion by hand. Field names become the
// JSON keys.
#[derive(Serialize)]
pub struct RequestEvent {
    pub id: String,
    // u128: a 128-bit unsigned int, because `Duration::as_millis()` returns one.
    pub ts_ms: u128,

    // `Option<T>` is how Rust says "maybe a value": either `Some(value)` or
    // `None`. There is no null in Rust, so optional data must be spelled out
    // in the type. serde writes `None` as JSON `null`.
    pub client_addr: Option<String>,
    pub method: String,
    pub host: Option<String>,
    pub uri: String,
    pub http_version: String,

    // `Vec<T>` is a growable array. Each element is a tuple of two Strings.
    // A Vec, rather than a map, keeps the original order and any repeated
    // headers.
    pub headers: Vec<(String, String)>,
    /// Base64 of the captured request body (possibly truncated).
    pub body_b64: String,
    pub body_len: usize,
    pub body_truncated: bool,
    // Filled in at the end of the request:
    pub response_status: Option<u16>, // None if no response was sent
    pub duration_ms: u128,
    pub error: Option<String>, // None if the request succeeded
}

/// Milliseconds since the Unix epoch (0 if the clock is before 1970).
pub fn now_ms() -> u128 {
    // This is a *method chain*: each call works on the result of the last one.
    SystemTime::now()
        // Returns `Result<Duration, SystemTimeError>` (it fails if the clock
        // is set before 1970).
        .duration_since(UNIX_EPOCH)
        // `.map` transforms the `Ok` value and leaves an `Err` untouched.
        // `|d| d.as_millis()` is a closure taking the Duration `d`.
        .map(|d| d.as_millis())
        // If it was an `Err`, use 0 instead.
        .unwrap_or(0)
    // No `;` after the last expression, so its value is returned.
}

/// Event id: hex timestamp plus a random suffix.
pub fn new_event_id(ts_ms: u128) -> String {
    // `format!` builds a String, like `println!` but returning the text.
    // `{ts_ms:x}` inlines the variable `ts_ms` formatted as hex (`:x`).
    // `{:016x}` takes the next argument as hex, zero-padded to 16 characters.
    format!("{ts_ms:x}-{:016x}", rand_u64())
}

/// Cheap unique-ish suffix for event ids (no extra dependency).
fn rand_u64() -> u64 {
    // `use` can also go inside a function, which limits the import to it.
    use std::collections::hash_map::RandomState;
    // `BuildHasher` and `Hasher` are *traits*. A trait's methods can only be
    // called when the trait is in scope, which is why they're imported even
    // though their names aren't written below.
    use std::hash::{BuildHasher, Hasher};
    // The trick: each `RandomState::new()` is seeded with random keys (that's
    // how HashMap defends against hash-flooding). Hashing nothing with it
    // gives a different random-looking u64 each time. This is fine for ids,
    // but it is NOT cryptographically secure.
    RandomState::new().build_hasher().finish()
}
