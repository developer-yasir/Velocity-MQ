# Contributing to VelocityMQ

Contributions, bug reports, benchmarks, and pull requests are welcome!

## Development Setup

```bash
# Run unit and integration tests
cargo test

# Build release binary
cargo build --release --bin velocity_mq
```

## Good Areas to Contribute

- **Kafka Wire Protocol:** Expand Kafka API key coverage (`Metadata`, `Fetch`, `OffsetCommit`, `FindCoordinator`) in `src/protocol.rs`.
- **Network Runtime Integration:** Wire `src/server.rs` (`io_uring` thread-per-core loop) cleanly into `src/main.rs` alongside the segmented WAL (`src/wal.rs`).
- **Raft Multi-Node Testing:** Expand multi-process integration tests for leader failover and log replication (`src/raft.rs`).
- **Benchmarks:** Add reproducible throughput and latency benchmarks against Apache Kafka / Redpanda using standard Kafka producers.

## Pull Request Checklist

1. Run `cargo test` and verify all tests pass.
2. Keep benchmarks reproducible with scripts and raw command output.
3. Describe your change clearly and link any related issue.
