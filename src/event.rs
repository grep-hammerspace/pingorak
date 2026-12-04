//! The record published to Kafka for every proxied request.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

#[derive(Serialize)]
pub struct RequestEvent {
    pub id: String,
    pub ts_ms: u128,
    pub client_addr: Option<String>,
    pub method: String,
    pub host: Option<String>,
    pub uri: String,
    pub http_version: String,
    /// A Vec rather than a map, to keep header order and repeated headers.
    pub headers: Vec<(String, String)>,
    /// Base64 of the captured request body (possibly truncated).
    pub body_b64: String,
    /// The real body length, even when the capture was truncated.
    pub body_len: usize,
    pub body_truncated: bool,
    /// `None` if no response was sent (e.g. the upstream was unreachable).
    pub response_status: Option<u16>,
    pub duration_ms: u128,
    pub error: Option<String>,
}

/// Milliseconds since the Unix epoch (0 if the clock is before 1970).
pub fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

/// Event id: hex timestamp plus a random suffix.
pub fn new_event_id(ts_ms: u128) -> String {
    format!("{ts_ms:x}-{:016x}", rand_u64())
}

/// Random-looking u64 without an extra dependency: each `RandomState` is
/// seeded with fresh random keys. Fine for ids, not cryptographically secure.
fn rand_u64() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    RandomState::new().build_hasher().finish()
}
