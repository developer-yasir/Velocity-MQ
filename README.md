# Velocity-MQ

[![Rust CI](https://github.com/developer-yasir/Velocity-MQ/actions/workflows/ci.yml/badge.svg)](https://github.com/developer-yasir/Velocity-MQ/actions/workflows/ci.yml)
[![License: AGPL-3.0](https://img.shields.io/badge/License-AGPL%20v3-blue.svg)](LICENSE)

**A high-throughput, low-latency distributed message broker & WAL storage engine written in Rust.**  
Built around page-aligned `io_uring` + `O_DIRECT` write-ahead log (WAL) segments, CRC32 record integrity, Raft consensus, Kafka binary wire-protocol framing, and Prometheus telemetry.

**[Live Docs &amp; Benchmarks](https://developer-yasir.github.io/velocity-mq/)** · **[Releases](https://github.com/developer-yasir/Velocity-MQ/releases/tag/latest)** · **[Machine Summary (`llms.txt`)](llms.txt)**

---

## Architecture & Module Status

Velocity-MQ separates its low-level storage, consensus, and networking subsystems into modular Rust components so each layer can be benchmarked and chaos-tested independently:

| Component | Source | Role & Current Status |
| :--- | :--- | :--- |
| **WAL Engine** | [`src/wal.rs`](src/wal.rs) | Page-aligned (`4 KB`) buffer pool, CRC32 checksums, `O_DIRECT` + `io_uring` async batch flush with `EPERM`/`ENOMEM` fallback. |
| **Segmented Log & Index** | [`src/segment.rs`](src/segment.rs) | Multi-segment rolling WAL with sparse binary offset index for `O(log N)` seeks. |
| **Broker Entrypoint** | [`src/main.rs`](src/main.rs) | Standalone TCP server (`127.0.0.1:9092` / `19092`) handling Kafka `ProduceRequest` frames, appending to `SegmentedLog`, and exposing `/metrics` on `:9093`. |
| **Kafka Wire Codec** | [`src/protocol.rs`](src/protocol.rs) | Binary framing for `Produce`, `Fetch`, `ListOffsets`, `Metadata`, `OffsetCommit`, `OffsetFetch`, `FindCoordinator`, `JoinGroup`, `Heartbeat`, `LeaveGroup`, `SyncGroup`, and `ApiVersions`. |
| **Thread-per-Core Reactor** | [`src/server.rs`](src/server.rs) | `io_uring` shard reactor (`NetworkRing`) with graceful fallback when `ulimit -l` prevents fixed-buffer registration. *(Module-tested; integration into `main.rs` ongoing)* |
| **Raft Consensus** | [`src/raft.rs`](src/raft.rs) | Multi-node election, quorum replication, and failover engine. *(Verified in chaos integration suite)* |
| **Consumer Coordinator** | [`src/coordinator.rs`](src/coordinator.rs) | Consumer group membership, heartbeats, and offset state management. *(Verified in integration suite)* |
| **Tiered S3 Archiver** | [`src/reaper.rs`](src/reaper.rs), [`src/s3_archiver.rs`](src/s3_archiver.rs) | Background retention reaper that streams sealed WAL segments to S3-compatible object storage before local unlinking. |

---

## Verified Live Benchmark (Single-Node Standalone)

Measured live against `./target/release/velocity_mq` on a 4-vCPU Linux VM (`Linux 6.18.65`, `CLUSTER_MODE=false`, `REPLICATION_FACTOR=1`) using [`cto_benchmark.py`](cto_benchmark.py) over TCP (`127.0.0.1:19092`) with 50,000 sequential `acks=-1` produce roundtrips from a single Python client:

| Metric | Measured Result |
| :--- | :--- |
| **Messages Produced & Acked** | **50,000 / 50,000 (100.0%)** |
| **Total Elapsed Time** | **5.0929 s** |
| **Sequential Roundtrip Throughput** | **9,817 msg/s** (`1.49 MB/s`) |
| **Latency (Min / Mean)** | **26.5 µs** / **85.3 µs** |
| **Latency (P50 / P90 / P95)** | **71.1 µs** / **123.3 µs** / **152.4 µs** |
| **Latency (P99 / Max)** | **227.0 µs** / **3,550.9 µs** |
| **WAL Bytes Committed (`/metrics`)** | **+4,033,290 bytes** (`+50,000` messages) |
| **Process RSS Memory** | **6,324 KB (~6.2 MB)** |

> **Reproducibility:** Sequential single-connection roundtrip latency reflects full TCP + Kafka frame parse + WAL append + ack per message. Multi-connection pipelining and `io_uring` reactor wiring are tracked separately.

### Reproduce the Benchmark Yourself

```bash
# 1. Build the release binary
cargo build --release --bin velocity_mq

# 2. Start Velocity-MQ in standalone mode (port 19092, metrics on 9093)
CLUSTER_MODE=false REPLICATION_FACTOR=1 DATA_DIR=/tmp/vmq_bench ./target/release/velocity_mq

# 3. Run the 50,000-message TCP roundtrip benchmark
python3 cto_benchmark.py 50000
```

---

## Quick Start (Run in Seconds)

### Option 1: Docker Compose / Pre-built Image (No Compile)

```bash
curl -O https://raw.githubusercontent.com/developer-yasir/Velocity-MQ/main/docker-compose.yml
docker compose up -d
```

Or run directly with `docker run`:

```bash
docker run -d --name velocitymq --privileged \
  -p 9092:9092 -p 9093:9093 \
  ghcr.io/developer-yasir/velocity-mq:latest
```

Verify health & Prometheus metrics:

```bash
curl -s http://localhost:9093/health
curl -s http://localhost:9093/metrics | head -n 20
```

### Option 2: Pre-built Linux Binary (No Docker, No Rust Compile)

```bash
curl -fsSL https://github.com/developer-yasir/Velocity-MQ/releases/download/latest/velocity_mq-linux-x86_64.tar.gz | tar -xz
CLUSTER_MODE=false REPLICATION_FACTOR=1 DATA_DIR=/tmp/vmq_data ./velocity_mq
```

### Option 3: Build & Test from Source

* **Prerequisites:** Linux kernel (`io_uring` supported with automatic fallback when `RLIMIT_MEMLOCK` is restricted), Rust `1.75+`, Python 3.8+ (optional for `cto_benchmark.py`).

```bash
git clone https://github.com/developer-yasir/Velocity-MQ.git
cd Velocity-MQ

# Run all unit & integration tests
cargo test -- --test-threads=1

# Build release broker
cargo build --release --bin velocity_mq
```

### Runtime Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DATA_DIR` | `./data` | Directory for WAL `.log` and `.index` segments |
| `CLUSTER_MODE` | `false` | Enable Raft cluster configuration |
| `REPLICATION_FACTOR` | `1` | Replication factor across broker nodes |
| `PORT` / Kafka bind | `19092` (`9092` in Docker) | Broker TCP listener port |
| Prometheus Metrics | `:9093/metrics` | Live throughput, committed bytes, and latency gauges |

---

## Frequently Asked Questions (FAQ)

* **What is Velocity-MQ?** Velocity-MQ is a Rust message broker and write-ahead log (WAL) storage engine (`AGPL-3.0`) combining page-aligned `io_uring` + `O_DIRECT` disk persistence, CRC32 record verification, Kafka wire framing, Raft consensus, and Prometheus metrics.
* **What can you run today out of the box?** Running `velocity_mq` starts a single-node TCP Kafka-framed produce server (`127.0.0.1:19092`) backed by `SegmentedLog` and a Prometheus `/metrics` endpoint (`:9093`). It handles `50,000` sequential `acks=-1` Python client roundtrips at `9,817 msg/s` (`85.3 µs` mean / `227.0 µs` P99 latency, `~6.2 MB` RSS) on a 4-vCPU Linux VM.
* **Are Raft, consumer groups, and S3 tiering implemented?** Yes — `src/raft.rs`, `src/coordinator.rs`, `src/server.rs`, `src/reaper.rs`, and `src/s3_archiver.rs` are implemented and verified in the Rust test suite (`cargo test -- --test-threads=1`: 63 tests passing), with full wiring into `main.rs` ongoing.

---

## Contributing

Contributions, bug reports, and performance benchmarks are welcome. Please read [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request.

## License

Velocity-MQ is dual-licensed:
- Open-source under **GNU Affero General Public License v3.0 (AGPL-3.0)** — see [LICENSE](LICENSE).
- Commercial / proprietary OEM licenses without AGPL-3.0 copyleft obligations are available — see [COMMERCIAL.md](COMMERCIAL.md).

## Contact

- **Author:** Yasir Saleem
- **Email:** [engyasirkhan383@gmail.com](mailto:engyasirkhan383@gmail.com)
- **GitHub:** [@developer-yasir](https://github.com/developer-yasir)
