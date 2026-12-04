# pingora-kafka-proxy

An HTTP reverse proxy built on [Pingora](https://github.com/cloudflare/pingora).
It forwards every request to one upstream server and sends a JSON record of
each request (metadata, redacted headers, body capped at 64 KiB by default) to
a Kafka topic.

## Quick start

You need three things running: Kafka, an upstream server, and the proxy.

### 1. Start a Kafka broker (Podman)

A single-node broker in KRaft mode (no ZooKeeper), listening on `localhost:9092`:

```bash
podman run -d --name kafka -p 9092:9092 docker.io/apache/kafka:latest
```

Create the topic the proxy writes to:

```bash
podman exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic proxy.requests --partitions 3
```

Watch events as they arrive (the key is the request's `Host` header):

```bash
podman exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic proxy.requests --from-beginning \
  --property print.key=true
```

Stop and remove the broker when you're done:

```bash
podman rm -f kafka
```

### 2. Start the test upstream

```bash
cargo run --example echo_server        # listens on 127.0.0.1:8080
```

### 3. Start the proxy

```bash
cargo run --release                    # listens on 0.0.0.0:6188
```

### 4. Send traffic

```bash
./requests.sh                          # one POST per second
./load.sh 30 4 50                      # load test: 30s, 4 workers x 50 connections
```

## Benchmarking

`bench.sh` measures the proxy with [oha](https://github.com/hatoo/oha)
(`cargo install oha`). It starts its own release-build echo server and proxy on
ports 18080 and 16188, pins each to separate CPU cores, and compares three
setups at each body size:

| Setup | Path | Shows |
|---|---|---|
| `direct` | oha → echo server | the baseline |
| `proxy` | oha → proxy → echo server | the proxy's cost; `kafka_msgs` should equal `requests` |
| `proxy-nokafka` | same, with the Kafka container stopped | that Kafka being down doesn't slow requests |

```bash
./bench.sh                     # 20s per run, 100 connections
./bench.sh 60s 200             # longer, more connections
RATE=20000 ./bench.sh          # fixed rate: compare latency, not throughput
BODIES="0 1048576" ./bench.sh  # empty and 1 MiB bodies
```

### Load from another machine

Running oha on a second machine keeps it from competing with the proxy for
CPU, and gives the proxy 6 cores instead of 4. The proxy and echo server still
run on this machine; only oha runs on the other one, over ssh.

1. On the load machine, install oha and make sure this machine can ssh to it
   with a key (no password prompt): `ssh-copy-id user@loadhost`.
2. Allow incoming connections on ports 18080 and 16188 on this machine if a
   firewall is on (e.g. `sudo ufw allow from 192.168.1.0/24 to any port 16188,18080 proto tcp`).
3. Run:

   ```bash
   LOAD_HOST=user@loadhost ./bench.sh 30s 200
   ```

The script finds this machine's address from the ssh connection. If that
comes out as a Tailscale address (`100.x`), set `TARGET_IP` to the LAN address
instead. Use wired ethernet on both machines: Wi-Fi caps throughput and makes
latency numbers noisy. At 1 Gbit/s, large bodies hit the network limit first
(a 64 KiB body each way caps out around 1,800 req/s).

Results go to `bench-results/<timestamp>/`: `summary.txt`, the full oha JSON
for every run, and the proxy's log. The script stops the `kafka` container for
the last setup and starts it again when it finishes, even if interrupted.

## Configuration

Settings come from environment variables. A `.env` file in the working
directory is loaded too, but real environment variables take precedence.

| Variable | Default | Meaning |
|---|---|---|
| `LISTEN_ADDR` | `0.0.0.0:6188` | Address the proxy listens on |
| `UPSTREAM_HOST` | `127.0.0.1` | Upstream server host |
| `UPSTREAM_PORT` | `8080` | Upstream server port |
| `UPSTREAM_TLS` | `false` | Use TLS to the upstream (`true`/`false`) |
| `UPSTREAM_SNI` | value of `UPSTREAM_HOST` | TLS SNI name for the upstream |
| `KAFKA_BROKERS` | `localhost:9092` | Kafka bootstrap servers |
| `KAFKA_TOPIC` | `proxy.requests` | Topic events are written to |
| `MAX_BODY_CAPTURE_BYTES` | `65536` | Request-body bytes captured per event |
| `PROXY_THREADS` | number of CPU cores | Pingora worker threads (Pingora's own default is 1) |
| `RUST_LOG` | unset | Log level (`info`, `debug`, ...) |

## Notes

### Body capture

Only the first `MAX_BODY_CAPTURE_BYTES` of each request body go into the Kafka
event. The upstream always receives the full, unmodified body. The cap exists
because:

- **Memory:** each in-flight request holds its copy until the request ends.
  Without a cap, a few large uploads could exhaust the proxy's memory.
- **Kafka's size limit:** messages over about 1 MB are rejected by default, and
  base64 makes the body about 33% larger.
- **The producer queue:** large events fill the 256 MiB queue quickly, and then
  every event gets dropped.

`body_len` (the real total size) and `body_truncated` let consumers tell when a
body was cut short.

### Extracting fields instead of sending the whole body

If you know what the bodies look like, you can parse out just the fields you
need instead of sending the base64 body. The body still has to be buffered
(and capped) first, because it arrives in chunks and a JSON parser needs the
whole document.

```rust
// event.rs: describe only the fields you need; serde ignores the rest.
#[derive(Deserialize, Serialize)]
pub struct BodyFields {
    pub user_id: String,
    pub action: String,
    pub amount: Option<f64>,
}

// in RequestEvent, replacing body_b64:
pub fields: Option<BodyFields>, // None if missing, not JSON, or the wrong shape

// proxy.rs, in logging():
fields: if ctx.body_truncated {
    None
} else {
    serde_json::from_slice(&ctx.body).ok()
},
```

Benefits: much smaller Kafka events, typed fields for consumers, and sensitive
data in the body never leaves the proxy.

Points to decide:

- **When parsing fails** (malformed JSON, a truncated body, a non-JSON
  `Content-Type`): keep `body_len`/`body_truncated` and consider a
  `parse_error` field, so failures don't look like a quiet `null`.
- **Compressed bodies:** with `Content-Encoding: gzip`, decompress before
  parsing.
- **CPU cost:** parsing in `logging` runs after the response is sent, so it
  adds no client latency, but it does use worker-thread time under load.
- **Several request shapes:** choose the struct based on `req.uri.path()`, or
  use an `#[serde(untagged)]` enum.
- **Smaller cap:** if the bodies are known to be small, set
  `MAX_BODY_CAPTURE_BYTES` just above the largest one.

## Layout

| File | Role |
|---|---|
| `src/main.rs` | Wiring: config, Kafka sink, proxy service, server |
| `src/config.rs` | Environment variables to `Config` |
| `src/proxy.rs` | Pingora `ProxyHttp` hooks: upstream choice, body capture, per-request event |
| `src/event.rs` | `RequestEvent`, the JSON record sent to Kafka |
| `src/kafka.rs` | `KafkaSink`: a producer that never blocks; drops events when its queue is full |
| `examples/echo_server.rs` | A test upstream that echoes requests back as JSON |
