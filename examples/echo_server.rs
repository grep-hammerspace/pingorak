//! Minimal HTTP/1.1 upstream for testing the proxy locally. Answers every
//! request with 200 and echoes it back as JSON.
//!
//!     cargo run --example echo_server              # 127.0.0.1:8080
//!     cargo run --example echo_server -- 0.0.0.0:9000
//!
//! Supports keep-alive (Pingora reuses upstream connections), Content-Length
//! and chunked request bodies, and `Expect: 100-continue`. It is a test tool,
//! not a general-purpose server.
//!
//! Files in `examples/` are separate small programs. They share this crate's
//! dependencies (plus `[dev-dependencies]`) and are run with `--example`.

// BTreeMap is a sorted map, so the JSON headers come out in alphabetical order.
use std::collections::BTreeMap;
use std::io;

use serde::Serialize;
// These *extension traits* add async methods like `.read_buf()`,
// `.write_all()` and `.shutdown()` to tokio streams. They must be in scope for
// those methods to be callable.
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

// Limits that protect the server from huge requests. `64 * 1024` is evaluated
// at compile time.
const MAX_HEAD: usize = 64 * 1024;
const MAX_BODY: usize = 16 * 1024 * 1024;

// `#[tokio::main]` turns `async fn main` into a normal `main` that starts the
// tokio async runtime and runs this function on it. (main.rs doesn't need this
// because Pingora runs its own runtime.)
//
// `io::Result<()>` is shorthand for `Result<(), io::Error>`. If main returns
// an `Err`, Rust prints it and exits with a non-zero status.
#[tokio::main]
async fn main() -> io::Result<()> {
    // `args()` iterates over command-line arguments; `.nth(1)` skips the
    // program name (index 0). That gives an `Option<String>`, so a default is
    // supplied when no address was passed.
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_string());

    // `.await` waits for the async operation to finish without blocking the
    // thread. `?` returns the error from main if binding fails.
    let listener = TcpListener::bind(&addr).await?;
    println!("echo server listening on {addr}");

    // `loop` runs forever (until a `break` or `return`).
    loop {
        // Wait for a client. `accept` returns a tuple, destructured here into
        // the connection and the client's address.
        let (stream, peer) = listener.accept().await?;

        // `tokio::spawn` runs a task concurrently, like a very cheap thread,
        // so one slow client doesn't block the others.
        //
        // `async move { ... }`: `move` makes the block take *ownership* of
        // `stream` and `peer`. That's required because the task may outlive
        // this loop iteration, so it can't merely borrow them.
        tokio::spawn(async move {
            if let Err(e) = serve(stream).await {
                eprintln!("{peer}: {e}"); // eprintln! prints to stderr
            }
        });
    }
}

// The parsed request line and headers ("head") of one request.
struct Head {
    method: String,
    path: String,
    minor_version: u8, // the 1 in HTTP/1.1, or the 0 in HTTP/1.0
    headers: Vec<(String, String)>,
}

impl Head {
    // Case-insensitive header lookup.
    //
    // Return type `Option<&str>`: Rust's *lifetime elision* rules infer that
    // the returned &str borrows from `self`, so it stays valid as long as the
    // `Head` does. No copy is made.
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            // `find` returns the first item where the closure is true.
            // `|(k, _)|` destructures the tuple and ignores the value.
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            // Keep only the value part, as a &str.
            .map(|(_, v)| v.as_str())
    }

    // HTTP/1.1 keeps connections open unless told "close"; HTTP/1.0 closes
    // unless told "keep-alive".
    fn keep_alive(&self) -> bool {
        let conn = self.header("connection").unwrap_or("").to_ascii_lowercase();
        if self.minor_version >= 1 {
            !conn.contains("close")
        } else {
            conn.contains("keep-alive")
        }
    }
}

// LIFETIMES: `Echo<'a>` holds borrowed `&'a str` fields instead of owned
// Strings, to avoid copying. The `'a` is a name for "how long the borrowed
// data lives". The compiler then checks that an `Echo` never outlives the data
// it points to.
#[derive(Serialize)]
struct Echo<'a> {
    method: &'a str,
    path: &'a str,
    version: String,
    /// Repeated headers are joined with ", ".
    headers: BTreeMap<&'a str, String>,
    body: String,
    body_len: usize,
}

/// Serves requests on one connection until the client closes it or asks to.
//
// `mut stream`: we need to read from and write to it, which changes its state.
async fn serve(mut stream: TcpStream) -> io::Result<()> {
    // Bytes received but not yet processed. Pre-allocate 8 KiB.
    let mut buf = Vec::with_capacity(8192);

    // One iteration per request on this connection.
    loop {
        // `loop` can produce a value: `break value` exits the loop and the
        // whole `loop { ... }` expression evaluates to that value. Here we
        // keep reading until a full head has arrived, then break with it.
        let (head_len, head) = loop {
            if let Some(parsed) = parse_head(&buf)? {
                break parsed;
            }
            if buf.len() > MAX_HEAD {
                return Err(invalid("request head too large"));
            }
            // `&mut stream`, `&mut buf`: lend them to the helper with write
            // access; we get them back when it returns.
            if read_more(&mut stream, &mut buf).await? == 0 {
                // A close between requests is normal; mid-request is not.
                return if buf.is_empty() { Ok(()) } else { Err(eof()) };
            }
        };
        // Where the body starts in `buf`.
        let mut pos = head_len;

        // `is_some_and(|v| ...)`: true if Some and the closure returns true.
        if head
            .header("expect")
            .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
        {
            // `b"..."` is a byte-string literal (`&[u8]`), not a `&str`.
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
        }

        let chunked = head
            .header("transfer-encoding")
            .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));

        // `if`/`else` is an expression: both branches produce a Vec<u8>, which
        // becomes `body`.
        let body = if chunked {
            read_chunked(&mut stream, &mut buf, &mut pos).await?
        } else {
            // The `: usize` annotation tells `.parse()` which type to parse into.
            let len: usize = match head.header("content-length") {
                // `map_err` converts the parse error into our io::Error, then
                // `?` returns it if parsing failed.
                Some(v) => v.trim().parse().map_err(|_| invalid("bad content-length"))?,
                None => 0,
            };
            if len > MAX_BODY {
                return Err(invalid("body too large"));
            }
            fill(&mut stream, &mut buf, pos + len).await?;
            // `buf[a..b]` slices bytes a up to (not including) b; `.to_vec()`
            // copies them into a new Vec.
            let body = buf[pos..pos + len].to_vec();
            pos += len;
            body // the value of this `else` block
        };
        // Keep any bytes of a pipelined next request.
        // (`drain(..pos)` removes the first `pos` bytes and shifts the rest down.)
        buf.drain(..pos);

        // Merge repeated headers into one entry, joined with ", ".
        let mut headers: BTreeMap<&str, String> = BTreeMap::new();
        // `&head.headers` iterates by reference, so the Vec isn't consumed.
        for (k, v) in &head.headers {
            // THE ENTRY API: look up a key once, then update it if present
            // (`and_modify`) or insert it if absent (`or_insert_with`).
            headers
                .entry(k.as_str())
                .and_modify(|e| {
                    e.push_str(", ");
                    e.push_str(v);
                })
                .or_insert_with(|| v.clone());
        }

        // Build the response struct and serialize it to pretty-printed JSON
        // bytes. The `&head.method` and similar fields borrow from `head`,
        // which is fine because `head` outlives this statement.
        let json = serde_json::to_vec_pretty(&Echo {
            method: &head.method,
            path: &head.path,
            version: format!("HTTP/1.{}", head.minor_version),
            headers,
            body: String::from_utf8_lossy(&body).into_owned(),
            body_len: body.len(),
        })
        .map_err(|e| invalid(e.to_string()))?;

        let keep_alive = head.keep_alive();
        let response_head = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{}\r\n",
            json.len(),
            if keep_alive { "" } else { "Connection: close\r\n" },
        );
        stream.write_all(response_head.as_bytes()).await?;
        // HEAD responses must not include a body.
        if head.method != "HEAD" {
            stream.write_all(&json).await?;
        }

        if !keep_alive {
            // Ignore any error from shutdown: we're closing anyway.
            let _ = stream.shutdown().await;
            return Ok(());
        }
    }
}

/// Returns the head length and parsed head, or `None` if more bytes are needed.
//
// The return type nests two wrappers. The outer `io::Result` is for "the bytes
// are not valid HTTP"; the inner `Option` is for "not enough bytes yet".
fn parse_head(buf: &[u8]) -> io::Result<Option<(usize, Head)>> {
    // `[X; 100]` creates an array of 100 copies of X, here a fixed-size,
    // stack-allocated slot array that httparse fills in (no heap allocation).
    let mut headers = [httparse::EMPTY_HEADER; 100];
    let mut req = httparse::Request::new(&mut headers);
    match req.parse(buf).map_err(|e| invalid(e.to_string()))? {
        httparse::Status::Partial => Ok(None),
        httparse::Status::Complete(len) => Ok(Some((
            len,
            // httparse's results *borrow* from `buf`. We copy them into owned
            // Strings so `Head` doesn't depend on `buf`, which we're about to
            // modify.
            Head {
                method: req.method.unwrap_or_default().to_string(),
                path: req.path.unwrap_or_default().to_string(),
                minor_version: req.version.unwrap_or(1),
                headers: req
                    .headers
                    .iter()
                    .map(|h| {
                        (
                            h.name.to_string(),
                            String::from_utf8_lossy(h.value).into_owned(),
                        )
                    })
                    .collect(),
            },
        ))),
    }
}

/// Decodes a chunked body starting at `pos`, leaving `pos` after the trailers.
//
// Chunked format: "<size in hex>\r\n<that many bytes>\r\n", repeated, ending
// with a size-0 chunk.
//
// `pos: &mut usize` lets this function update the caller's `pos` variable.
// Read it with `*pos` and write it with `*pos += ...`; `*` *dereferences*
// (follows) the reference.
async fn read_chunked(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    pos: &mut usize,
) -> io::Result<Vec<u8>> {
    let mut body = Vec::new();
    loop {
        let line = read_line(stream, buf, pos).await?;
        // Ignore chunk extensions after ';'.
        let size_hex = line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16).map_err(|_| invalid("bad chunk size"))?;
        if size == 0 {
            // Skip trailer headers up to the blank line.
            // (The empty `{}` body is intended: the loop condition does the work.)
            while !read_line(stream, buf, pos).await?.is_empty() {}
            return Ok(body);
        }
        // Written as `size > MAX - len` rather than `len + size > MAX` so it
        // can't overflow if `size` is huge.
        if size > MAX_BODY - body.len() {
            return Err(invalid("body too large"));
        }
        fill(stream, buf, *pos + size + 2).await?; // +2 for the trailing \r\n
        body.extend_from_slice(&buf[*pos..*pos + size]);
        if &buf[*pos + size..*pos + size + 2] != b"\r\n" {
            return Err(invalid("missing CRLF after chunk"));
        }
        *pos += size + 2;
    }
}

// Returns the next "\r\n"-terminated line starting at `pos` (without the
// \r\n), reading more from the socket if needed.
async fn read_line(stream: &mut TcpStream, buf: &mut Vec<u8>, pos: &mut usize) -> io::Result<String> {
    loop {
        // `.windows(2)` yields every overlapping pair of bytes; `.position`
        // gives the index of the first pair equal to "\r\n".
        if let Some(i) = buf[*pos..].windows(2).position(|w| w == b"\r\n") {
            let line = String::from_utf8_lossy(&buf[*pos..*pos + i]).into_owned();
            *pos += i + 2;
            return Ok(line);
        }
        if buf.len() - *pos > MAX_HEAD {
            return Err(invalid("line too long"));
        }
        if read_more(stream, buf).await? == 0 {
            return Err(eof());
        }
    }
}

/// Reads until `buf` holds at least `need` bytes.
async fn fill(stream: &mut TcpStream, buf: &mut Vec<u8>, need: usize) -> io::Result<()> {
    while buf.len() < need {
        if read_more(stream, buf).await? == 0 {
            return Err(eof());
        }
    }
    Ok(())
}

// Appends whatever bytes are available to `buf`. Returns how many were read;
// 0 means the peer closed the connection.
async fn read_more(stream: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<usize> {
    buf.reserve(8192); // make sure there's spare capacity to read into
    stream.read_buf(buf).await
}

// `impl Into<String>` accepts any type that can be converted into a String
// (both `&str` and `String`), so callers can pass either one.
fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn eof() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed mid-request")
}
