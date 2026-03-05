# SpacetimeDB Fair Benchmark

A fair, apple-to-apple benchmark comparing SpacetimeDB against traditional database architectures.

## Why?

The original keynote-2 benchmark was unfair: SpacetimeDB was benchmarked via a **Rust client over WebSocket**, while alternatives used **TypeScript/Bun over HTTP**. This conflated language overhead, transport protocol, and database performance.

This benchmark fixes that by comparing systems within groups that share the same language and transport protocol.

## Comparison Groups

| Group | Targets |
|-------|---------|
| **I. TypeScript + HTTP** | Node.js + HTTP + Postgres, SpacetimeDB HTTP (TS reducer), Bun + HTTP + Postgres |
| **II. TypeScript + WebSocket** | Node.js + WS + Postgres, SpacetimeDB WS (TS reducer), Bun + WS + Postgres |
| **III. Rust + HTTP** | Rust + HTTP + Postgres, SpacetimeDB HTTP (Rust reducer) |
| **IV. Rust + WebSocket** | Rust + WS + Postgres, SpacetimeDB WS (Rust reducer) |

## Quick Start

### 1. Start all services

```bash
docker compose up -d
```

This starts: Postgres, SpacetimeDB, Node.js HTTP/WS servers, Bun HTTP/WS servers, Rust HTTP/WS servers.

### 2. Run automated setup (Publish modules & Init DB)

```bash
docker compose --profile setup up spacetimedb-setup
```

This will:
- Wait for SpacetimeDB and Postgres to be ready.
- Publish the TypeScript and Rust benchmark modules to SpacetimeDB.
- Initialize the Postgres database schemas and indexes.

### 3. Run the benchmark

```bash
# Run all groups
cargo run --release -- --group all --seconds 10 --concurrency 50

# Run a specific group
cargo run --release -- --group ts-http --seconds 10 --concurrency 50

# Run multiple groups
cargo run --release -- --group ts-http,rust-http --seconds 10 --concurrency 50

# Skip seeding (if already seeded)
cargo run --release -- --group all --skip-seed
```

### CLI Options

| Flag | Default | Description |
|------|---------|-------------|
| `--group` | `all` | Benchmark group: `ts-http`, `ts-ws`, `rust-http`, `rust-ws`, or `all` |
| `--seconds` | `10` | Duration of each benchmark run |
| `--concurrency` | `50` | Number of concurrent connections/tasks |
| `--accounts` | `100000` | Number of accounts to seed |
| `--alpha` | `1.5` | Zipf alpha parameter for account distribution |
| `--amount` | `1` | Transfer amount per transaction |
| `--skip-seed` | `false` | Skip seeding (assume already seeded) |

## Architecture

```
┌──────────────────────────────┐
│   Rust Benchmark Runner      │
│   (reqwest + tungstenite)    │
├──────────────────────────────┤
│  HTTP Client  │  WS Client   │
└──────┬────────┴──────┬───────┘
       │               │
  ┌────▼────┐    ┌─────▼─────┐
  │ HTTP    │    │ WebSocket │
  │ Servers │    │ Servers   │
  ├─────────┤    ├───────────┤
  │ Node.js │    │ Node.js   │
  │ Bun     │    │ Bun       │
  │ Rust    │    │ Rust      │
  └────┬────┘    └─────┬─────┘
       │               │
       └───────┬───────┘
               │
         ┌─────▼─────┐
         │ PostgreSQL │
         └───────────┘

  ┌────────────────────────────┐
  │     SpacetimeDB            │
  │  TS Module │ Rust Module   │
  │  HTTP API  │ WebSocket API │
  └────────────────────────────┘
```

## Scenario

The benchmark uses a **bank transfer** scenario:
- 100,000 accounts seeded with 10M balance each
- Transfers pick random source/destination accounts using Zipf distribution (alpha=1.5)
- Each transfer: `SELECT FOR UPDATE` → check balance → `UPDATE` two rows → `COMMIT`
- Measures throughput (TPS) under concurrent load

## Benchmark Results

Latest results (Conurrency=16, Duration=10s):

| Target | TPS | Mean | p50 | p90 | p95 | p99 | Max | Success % |
|--------|-----|------|-----|-----|-----|-----|-----|-----------|
| node-http | 10193.25 | 1.56ms | 1.43ms | 2.16ms | 2.79ms | 3.91ms | 53.31ms | 100.00% |
| stdb-ts-http | 26099.20 | 0.61ms | 0.50ms | 0.95ms | 1.19ms | 1.97ms | 211.55ms | 100.00% |
| bun-http | 10732.48 | 1.49ms | 1.43ms | 2.01ms | 2.31ms | 2.83ms | 5.39ms | 100.00% |
| node-ws | 5675.60 | 1.24ms | 1.03ms | 2.02ms | 2.31ms | 3.13ms | 47.61ms | 100.00% |
| stdb-ts-ws | 51870.31 | 0.31ms | 0.22ms | 0.48ms | 0.70ms | 1.69ms | 124.65ms | 100.00% |
| bun-ws | 7351.32 | 1.15ms | 1.08ms | 1.71ms | 2.02ms | 2.81ms | 17.22ms | 100.00% |
| rust-http | 21111.80 | 0.75ms | 0.73ms | 0.84ms | 0.94ms | 1.65ms | 4.17ms | 100.00% |
| stdb-rust-http | 29597.85 | 0.54ms | 0.52ms | 0.69ms | 0.76ms | 0.94ms | 3.33ms | 100.00% |
| rust-ws | 20578.16 | 0.78ms | 0.75ms | 0.86ms | 0.93ms | 1.22ms | 4.43ms | 100.00% |
| stdb-rust-ws | 61398.97 | 0.26ms | 0.24ms | 0.34ms | 0.39ms | 0.50ms | 41.35ms | 100.00% |

## Teardown

```bash
docker compose down -v
```
