//! Minimal HTTP/1.1 upstream for testing the proxy locally. Answers every
//! request with 200 and echoes it back as JSON.
//!
//!     cargo run --example echo_server              # 127.0.0.1:8080
//!     cargo run --example echo_server -- 0.0.0.0:9000
//!
//! Supports keep-alive (Pingora reuses upstream connections), Content-Length
//! and chunked request bodies, and `Expect: 100-continue`. It is a test tool,
//! not a general-purpose server.

// Sorted, so the JSON headers come out in alphabetical order.
use std::collections::BTreeMap;
use std::io;

use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const MAX_HEAD: usize = 64 * 1024;
const MAX_BODY: usize = 16 * 1024 * 1024;

#[tokio::main]
async fn main() -> io::Result<()> {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_string());

    let listener = TcpListener::bind(&addr).await?;
    println!("echo server listening on {addr}");

    loop {
        let (stream, peer) = listener.accept().await?;
        stream.set_nodelay(true)?;
        tokio::spawn(async move {
            if let Err(e) = serve(stream).await {
                eprintln!("{peer}: {e}");
            }
        });
    }
}

/// The parsed request line and headers of one request.
struct Head {
    method: String,
    path: String,
    minor_version: u8, // the 1 in HTTP/1.1, or the 0 in HTTP/1.0
    headers: Vec<(String, String)>,
}

impl Head {
    /// Case-insensitive header lookup.
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// HTTP/1.1 keeps connections open unless told "close"; HTTP/1.0 closes
    /// unless told "keep-alive".
    fn keep_alive(&self) -> bool {
        let conn = self.header("connection").unwrap_or("").to_ascii_lowercase();
        if self.minor_version >= 1 {
            !conn.contains("close")
        } else {
            conn.contains("keep-alive")
        }
    }
}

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
async fn serve(mut stream: TcpStream) -> io::Result<()> {
    // Bytes received but not yet processed.
    let mut buf = Vec::with_capacity(8192);

    // One iteration per request on this connection.
    loop {
        // Read until a full head has arrived.
        let (head_len, head) = loop {
            if let Some(parsed) = parse_head(&buf)? {
                break parsed;
            }
            if buf.len() > MAX_HEAD {
                return Err(invalid("request head too large"));
            }
            if read_more(&mut stream, &mut buf).await? == 0 {
                // A close between requests is normal; mid-request is not.
                return if buf.is_empty() { Ok(()) } else { Err(eof()) };
            }
        };
        // Where the body starts in `buf`.
        let mut pos = head_len;

        if head
            .header("expect")
            .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
        {
            stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
        }

        let chunked = head
            .header("transfer-encoding")
            .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));

        let body = if chunked {
            read_chunked(&mut stream, &mut buf, &mut pos).await?
        } else {
            let len: usize = match head.header("content-length") {
                Some(v) => v.trim().parse().map_err(|_| invalid("bad content-length"))?,
                None => 0,
            };
            if len > MAX_BODY {
                return Err(invalid("body too large"));
            }
            fill(&mut stream, &mut buf, pos + len).await?;
            let body = buf[pos..pos + len].to_vec();
            pos += len;
            body
        };
        // Keep any bytes of a pipelined next request.
        buf.drain(..pos);

        // Merge repeated headers into one entry, joined with ", ".
        let mut headers: BTreeMap<&str, String> = BTreeMap::new();
        for (k, v) in &head.headers {
            headers
                .entry(k.as_str())
                .and_modify(|e| {
                    e.push_str(", ");
                    e.push_str(v);
                })
                .or_insert_with(|| v.clone());
        }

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
        // One write for head + body: two small writes trigger Nagle's algorithm
        // plus delayed ACK, which stalls every response by ~40ms.
        let mut response = response_head.into_bytes();
        // HEAD responses must not include a body.
        if head.method != "HEAD" {
            response.extend_from_slice(&json);
        }
        stream.write_all(&response).await?;

        if !keep_alive {
            let _ = stream.shutdown().await;
            return Ok(());
        }
    }
}

/// Returns the head length and parsed head, or `None` if more bytes are needed.
fn parse_head(buf: &[u8]) -> io::Result<Option<(usize, Head)>> {
    let mut headers = [httparse::EMPTY_HEADER; 100];
    let mut req = httparse::Request::new(&mut headers);
    match req.parse(buf).map_err(|e| invalid(e.to_string()))? {
        httparse::Status::Partial => Ok(None),
        httparse::Status::Complete(len) => Ok(Some((
            len,
            // Copy out of `buf`, which the caller is about to modify.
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
/// Format: "<size in hex>\r\n<bytes>\r\n", repeated, ending with a size-0 chunk.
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
            while !read_line(stream, buf, pos).await?.is_empty() {}
            return Ok(body);
        }
        // Written this way so a huge `size` can't overflow.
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

/// Returns the next "\r\n"-terminated line starting at `pos` (without the
/// \r\n), reading more from the socket if needed.
async fn read_line(stream: &mut TcpStream, buf: &mut Vec<u8>, pos: &mut usize) -> io::Result<String> {
    loop {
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

/// Appends whatever bytes are available to `buf`. Returns how many were read;
/// 0 means the peer closed the connection.
async fn read_more(stream: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<usize> {
    buf.reserve(8192);
    stream.read_buf(buf).await
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn eof() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed mid-request")
}
