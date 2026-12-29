# Arancini 😋

![crates.io](https://img.shields.io/crates/v/arancini.svg)

**Arancini** is an experimental carrier-grade BGP Monitoring Protocol (BMP) collector designed for ultra-high throughput and sub-millisecond telemetry pipelines. Built on a shared-nothing, thread-per-core architecture, it ingests BMP feeds from routers and streams curated BGP updates to **NATS JetStream**.

Issues, pull requests, and CI live on [GitHub](https://github.com/carverauto/arancini).

Arancini is a high-performance fork of [Risotto](https://github.com/nxthdr/risotto), re-engineered for linear scalability and zero-copy data paths.

## Key Features

- **Thread-per-Core Architecture:** Arancini uses `monoio` and `io_uring` and attempts to pin each worker to a CPU core. Each connection stays on one worker.
- **Zero-Copy Ingest:** Utilizes registered buffer rings to DMA packets directly from the kernel to userspace.
- **Shared-Nothing State:** Each worker manages its own RIB for deduplication and synthetic withdrawals.
- **NATS JetStream Native:** Replaces Kafka with high-performance async publishing to NATS, supporting fine-grained subject schemas (e.g., `arancini.updates.v4_192_0_2_1.64512.1_1`).
- **Cloud-Native Persistence:** Supports state snapshots to local storage or NATS Object Store for seamless recovery in Kubernetes environments.

---

## Quick Start

The fastest way to deploy Arancini is via Docker. The following command displays the help menu:
```bash
docker run registry.carverauto.dev/serviceradar/arancini:v0.8.0 --help
```

To run with default parameters (BMP on `:4000`, Metrics on `:8080`):
```bash
docker run \
  -p 4000:4000 \
  -p 8080:8080 \
  registry.carverauto.dev/serviceradar/arancini:v0.8.0
```

Monitoring is available via the Prometheus endpoint at `http://localhost:8080/metrics`.

## Data Curation & Reliability

Arancini maintains a high-fidelity representation of connected routers and their peers to solve common BMP data integrity issues:

- **Duplicate Suppression:** Suppresses redundant prefix announcements caused by BMP session resets or router restarts.
- **Synthetic Withdraws:** Automatically generates withdraw messages when a Peer Down notification is received, even if the router fails to send them.
- **Curation disabled:** `--curation-disable` bypasses duplicate suppression and synthetic withdrawals. [Route decoding](#route-update-format) still uses the connection's negotiated capabilities.

## Architecture: Arancini vs. Risotto

While Risotto provides a robust standard async implementation, Arancini is built for massive scale:

| Feature | Risotto (Legacy) | Arancini |
|---|---|---|
| Async Runtime | Tokio (Work-Stealing) | Monoio (Thread-per-Core) |
| I/O Driver | Epoll / Kqueue | Linux `io_uring` |
| State Locking | Global `Arc<Mutex>` | One mutex per worker shard |
| Messaging | Kafka / Redpanda | NATS JetStream |
| Memory Path | Heap-allocated `Vec` | Registered `BufRing` |

## Kernel Tuning for High Load

To achieve maximum throughput (>500k updates/sec), ensure your Linux host is tuned for high-concurrency I/O:
```bash
# Increase file descriptor limits
ulimit -n 1048576

# Tune TCP receive buffers for large bursts
sysctl -w net.core.rmem_max=33554432
sysctl -w net.ipv4.tcp_rmem="4096 87380 33554432"
```

## Contributing & Development

To test the full pipeline locally, refer to the Integration Tests. The setup uses Docker Compose to spin up:

1. **Routers:** BIRD and GoBGP instances.
2. **Infrastructure:** NATS JetStream and ClickHouse.
3. **Collector:** Arancini running in worker mode.

## Running Tests
```bash
docker compose -f integration/compose.yml up -d --build
```

---

Refer to the Docker Compose [integration](./integration/) tests to try Arancini locally. The setup includes BIRD and GoBGP routers announcing BGP updates between them, and transmitting BMP messages to Arancini.

## Linux Performance Validation

For Arancini deployments, run the tuning/socket validation checks:

```bash
bash integration/bench/run_2_6_linux_tuning_validation.sh
```

This validates:
- Runtime socket option enforcement in code (`SO_REUSEPORT`, `TCP_NODELAY`, backlog and `SO_RCVBUF` wiring).
- Linux host tuning guidance (`sysctl`, file descriptor limits, and RSS/IRQ readiness checks).

## Runtime Benchmark (Arancini)

Use this script to benchmark Arancini runtime throughput with producer paths disabled:

```bash
ROUTE_COUNT_PER_BIRD=2000 TARGET_RX_DELTA=2000 TIMEOUT_SECONDS=180 ARANCINI_WORKERS=4 \
  integration/bench/run_bird_saturating_runtime_benchmark.sh
```

The script writes the report to:

```bash
integration/bench/risotto-vs-arancini-bird-saturating-report.md
```

Use the report to capture current throughput and latency numbers for your target profile and host.

## Route update format

Each NATS message carries one unpacked, stream-framed
[Cap'n Proto Update](arancini/schemas/update.capnp). The default subject is
`arancini.updates.<router>.<peer-asn>.<afi>_<safi>`.
Router, peer, prefix and next-hop addresses use 16 bytes, with IPv4 mapped
to IPv6. A missing next hop has a null data pointer. An explicit `::` has
16 zero bytes. An IPv6 network with a mapped-looking address and a prefix
length greater than 32 stays IPv6. The collector clears bits beyond the
prefix length before matching or encoding a route. If one BGP UPDATE
both announces and withdraws the same network in the same AFI/SAFI
with the same optional path ID, the announcement takes precedence.
Withdrawals for other path IDs still apply.

Read `pathId` only when `hasPathId` is set. Zero is a valid identifier.
Keep a `RouteSession` for each BMP connection and pass it to
`process_bmp_message`. For BMP v3, it remembers the ADD-PATH families negotiated by
both OPENs for each direction. Without a Peer Up, routes are decoded as
ordinary prefixes without ADD-PATH. Send a Peer Up before routing updates
on a new session. If your collector decodes peer lifecycle messages itself,
pass Peer Up (including both OPENs), Peer Down and Termination to
`RouteSession::observe` in arrival order. Use `RouteSession::decode` for
Route Monitoring frames.

Within each router, identify a peer by `peerType`, `peerDistinguisher`,
peer address, ASN and BGP ID. Two routing instances can reuse the same
peer address, prefix and path identifier. Match withdrawals to announcements
by peer, `isPostPolicy`, `isAdjRibOut`, AFI/SAFI, network and optional path ID.
Use the subject's AFI/SAFI or read the MP_REACH fields for announcements
and the MP_UNREACH fields for withdrawals. Classic IPv4 unicast uses
`1_1` and omits both sets of MP fields.

Curation tracks the address family and optional path identifier for each
route and preserves both in snapshots and synthetic withdrawals. Each
worker restores its table from a `v2` local file or NATS snapshot when
available. On upgrade from older snapshots, workers start empty and
rebuild from incoming routes because the old format lacks path identifiers.

Synthetic withdrawals set `synthetic = true` and `announced = false`.
They carry the triggering BMP message's timestamp in `timeBmpHeaderNs`.
If the router timestamp is missing, this field stays zero even when the
receiver uses `timeReceivedNs` to order events.

Read each optional scalar only when its corresponding `has...` bit is set.
For example, `hasMultiExitDisc = true` with `multiExitDisc = 0` is an explicit
MED of zero. The aggregation AS and BGP identifier have separate presence
bits. Enable the matching producer and reader together. A frame produced
without presence bits cannot distinguish an omitted attribute from zero.

Run `cargo test --locked -p arancini --test route` to exercise the wire
contract and `cargo bench --locked -p arancini --bench encode_update` to
compare owned frames and buffer reuse across different path lengths.

## NATS JetStream mTLS

The standalone Arancini collector supports TLS and PEM-based mutual TLS for
NATS JetStream. With TLS 1.3, it prefers the hybrid `X25519MLKEM768` key
exchange and retains classical groups for brokers that require them.
ServiceRadar's BMP collector uses a separate NATS transport and requires no
`arancini-lib` upgrade for this rollout.

Example:

```bash
./target/release/arancini \
  --nats-enable \
  --nats-server nats://nats.example.net:4222 \
  --nats-tls-required \
  --nats-tls-ca-cert-path /etc/arancini/nats/ca.pem \
  --nats-tls-client-cert-path /etc/arancini/nats/client.pem \
  --nats-tls-client-key-path /etc/arancini/nats/client-key.pem
```

Optional:
- `--nats-tls-first` enables handshake-first mode when the NATS server is configured for it.
