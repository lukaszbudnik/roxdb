# RoxDB

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0) [![Java CI](https://github.com/lukaszbudnik/roxdb/actions/workflows/gradle.yml/badge.svg)](https://github.com/lukaszbudnik/roxdb/actions/workflows/gradle.yml) [![Docker Image CI](https://github.com/lukaszbudnik/roxdb/actions/workflows/docker-image.yml/badge.svg)](https://github.com/lukaszbudnik/roxdb/actions/workflows/docker-image.yml) [![GitHub Issues](https://img.shields.io/github/issues/lukaszbudnik/roxdb)](https://github.com/lukaszbudnik/roxdb/issues)

**A lightweight, DynamoDB-like key-value and range-query server built on RocksDB over gRPC.**

RoxDB exposes core DynamoDB-style operations (`PutItem`, `UpdateItem`, `DeleteItem`, `GetItem`, `Query`, `TransactWriteItems`) over bidirectional gRPC streaming using RocksDB `TransactionDB` for persistent storage, with built-in TLS/mTLS, OpenTelemetry metrics export, multi-arch Docker images, and Kubernetes manifests.

```mermaid
flowchart LR
    Client["gRPC Client (grpcurl / stub)"] -->|"TLS / mTLS (optional)<br/>ProcessItems bidi stream"| Server["RoxDBServer (:50051)"]
    Server --> Service["RoxDBGrpcService<br/>HealthStatusManager · Reflection"]
    Service --> Engine["RoxDBImpl<br/>RocksDB TransactionDB"]
    subgraph Storage["RocksDB on Disk"]
        CF1[("CF: users<br/>pk ␟ sk → attributes")]
        CF2[("CF: accounts<br/>pk ␟ sk → attributes")]
    end
    Engine --> CF1
    Engine --> CF2
    Engine -.->|"OTLP gRPC (optional)"| OTel["OpenTelemetry Collector"]
    OTel -.-> Prom["Prometheus"]
```

## 🤖 AI-Assisted PRs Welcome

Contributions — whether handcrafted, AI-assisted, or AI-generated — are most welcome.

1. Pick any `⬜ todo` item from [ROADMAP.md](ROADMAP.md) (each has a **Problem**, **Proposal**, and **Acceptance criteria**).
2. Read [AGENTS.md](AGENTS.md) and [CONTRIBUTING.md](CONTRIBUTING.md) (or point your coding agent straight at them).
3. Run `./gradlew spotlessApply && ./gradlew build` locally — CI enforces Google Java Style, JUnit tests, and **≥80% overall / ≥60% changed-file** JaCoCo coverage.

## 🤔 Why RoxDB?

RoxDB started as a fun exploration of DynamoDB-style data modeling on top of RocksDB over gRPC instead of HTTP JSON. Today it gives you a small, self-hostable, Apache 2.0 server with:

- **📦 DynamoDB-style data model:** Composite `(partition_key, sort_key)` keys with lexicographical sort-key range queries (`INCLUSIVE` / `EXCLUSIVE` bounds) and atomic multi-item writes (`TransactWriteItems`).
- **⚡ Bidirectional gRPC streaming:** Pipeline mixed operations (`PutItem`, `UpdateItem`, `GetItem`, `DeleteItem`, `Query`, `TransactWriteItems`) over a single `ProcessItems` stream with `correlation_id` matching, gRPC Health Checking, and Server Reflection.
- **🔒 Transport security built in:** Run plaintext locally, enable server TLS, or enforce mutual TLS (mTLS) client certificate verification via environment variables.
- **📊 RocksDB observability:** Export any RocksDB `TickerType` and `HistogramType` statistics over OpenTelemetry OTLP gRPC to Prometheus.
- **🐳 Cloud-native packaging:** Multi-arch (`linux/amd64` and `linux/arm64`) Docker images on GHCR and ready-to-run Kubernetes manifests (`StatefulSet`, TLS secret, OTel Collector, Prometheus).
- **🆓 Apache 2.0:** Fully open source, small Java 21 codebase (~25 source classes), easy to read and extend.

### Current Limitations (Honest Status)

RoxDB is an early, experimental single-node server — not a drop-in production replacement for Amazon DynamoDB:

- **Single-node only:** Embedded RocksDB on local disk/PVC; no clustering or replication.
- **gRPC streaming API only:** Only `RoxDB.ProcessItems` bidirectional streaming is implemented today (no unary RPCs or AWS DynamoDB HTTP JSON compatibility yet).
- **Subset of DynamoDB features:** No Global/Local Secondary Indexes (GSI/LSI) or TTL.

## ⚖️ How it compares

|                                | RoxDB                                  | DynamoDB Local             | ScyllaDB Alternator            | Embedded RocksDB          |
| ------------------------------ | -------------------------------------- | -------------------------- | ------------------------------ | ------------------------- |
| Wire protocol                  | gRPC (Protobuf streaming)              | HTTP JSON (AWS SDK)        | HTTP JSON (AWS SDK)            | In-process library only   |
| Storage engine                 | RocksDB (`TransactionDB`)              | SQLite                     | ScyllaDB (distributed C++)     | RocksDB                   |
| Built-in TLS / mTLS            | ✅                                     | ❌ (needs reverse proxy)   | ✅                             | n/a                       |
| OpenTelemetry metrics          | ✅ RocksDB OTLP export                 | ❌                         | ⚠️ Prometheus native           | Manual wiring             |
| `TransactWriteItems`           | ✅ (Put / Update / Delete)             | ✅                         | ⚠️ Limited (LWT)               | Manual (`TransactionDB`)  |
| Secondary indexes (GSI / LSI)  | 🗺️ [roadmap](ROADMAP.md)               | ✅                         | ✅                             | ❌                        |
| Clustering / HA                | ❌ single-node                         | ❌ single-node             | ✅ multi-node                  | ❌ single-node            |
| Licence                        | Apache 2.0                             | Proprietary (Amazon)       | Source-available / Enterprise  | Apache 2.0 / GPLv2        |

Choose **DynamoDB Local** or **ScyllaDB Alternator** if you need drop-in AWS SDK HTTP JSON compatibility today. Choose **RoxDB** if you want a minimal gRPC + RocksDB server to experiment with, learn from, or contribute to.

## 📋 Table of Contents

- [🚀 Quick Start](#-quick-start)
- [🧩 Core Concepts](#-core-concepts)
- [⚙️ Configuration](#-configuration)
- [☸️ Kubernetes Deployment](#-kubernetes-deployment)
- [🛠️ Building Locally](#-building-locally)
- [🗺️ Roadmap](#-roadmap)
- [🤝 Contributing](#-contributing)
- [📄 License](#-license)

## 🚀 Quick Start

### 1. Start the Docker container

```bash
docker pull ghcr.io/lukaszbudnik/roxdb:edge
docker run -d --name roxdb -p 50051:50051 ghcr.io/lukaszbudnik/roxdb:edge
```

### 2. Inspect & health-check with `grpcurl`

Using [grpcurl](https://github.com/fullstorydev/grpcurl):

```bash
export ROXDB_ENDPOINT=localhost:50051

# Describe the service via gRPC Server Reflection
grpcurl -plaintext ${ROXDB_ENDPOINT} describe com.github.lukaszbudnik.roxdb.v1.RoxDB

# Check service health (both "" and full service name are supported; Watch is also enabled)
grpcurl -plaintext -d '{"service": ""}' ${ROXDB_ENDPOINT} grpc.health.v1.Health/Check
grpcurl -plaintext -d '{"service": "com.github.lukaszbudnik.roxdb.v1.RoxDB"}' \
  ${ROXDB_ENDPOINT} grpc.health.v1.Health/Check
```

### 3. Put, Get, and Query items

```bash
grpcurl -d @ -plaintext ${ROXDB_ENDPOINT} com.github.lukaszbudnik.roxdb.v1.RoxDB/ProcessItems << 'EOM'
{
  "correlation_id": "put-1",
  "put_item": {
    "table": "users",
    "item": {
      "key": { "partition_key": "user#123", "sort_key": "settings" },
      "attributes": { "theme": "dark", "retries": 3 }
    }
  }
}
{
  "correlation_id": "get-1",
  "get_item": {
    "table": "users",
    "key": { "partition_key": "user#123", "sort_key": "settings" }
  }
}
{
  "correlation_id": "query-1",
  "query": {
    "table": "users",
    "partition_key": "user#123",
    "limit": 10
  }
}
EOM
```

<details>
<summary>Full streaming example (PutItem, UpdateItem, Query with SortKeyRange, DeleteItem, TransactWriteItems)</summary>

```bash
grpcurl -d @ -plaintext ${ROXDB_ENDPOINT} com.github.lukaszbudnik.roxdb.v1.RoxDB/ProcessItems << 'EOM'
{
  "correlation_id": "put-1",
  "put_item": {
    "table": "users",
    "item": {
      "key": { "partition_key": "user#123", "sort_key": "settings" },
      "attributes": { "field1": "value1", "field2": 123 }
    }
  }
}
{
  "correlation_id": "put-2",
  "put_item": {
    "table": "users",
    "item": {
      "key": { "partition_key": "user#123", "sort_key": "address" },
      "attributes": { "country": "Poland", "city": "Wejherowo" }
    }
  }
}
{
  "correlation_id": "update-1",
  "update_item": {
    "table": "users",
    "item": {
      "key": { "partition_key": "user#123", "sort_key": "settings" },
      "attributes": { "field1": "new value for field1", "field3": "brand new field" }
    }
  }
}
{
  "correlation_id": "get-1",
  "get_item": {
    "table": "users",
    "key": { "partition_key": "user#123", "sort_key": "settings" }
  }
}
{
  "correlation_id": "query-all",
  "query": {
    "table": "users",
    "partition_key": "user#123",
    "limit": 10
  }
}
{
  "correlation_id": "query-range",
  "query": {
    "table": "users",
    "partition_key": "user#123",
    "limit": 10,
    "sort_key_range": {
      "start": { "value": "address", "type": "INCLUSIVE" },
      "end": { "value": "settings", "type": "EXCLUSIVE" }
    }
  }
}
{
  "correlation_id": "delete-1",
  "delete_item": {
    "table": "users",
    "key": { "partition_key": "user#123", "sort_key": "settings" }
  }
}
{
  "correlation_id": "delete-2",
  "delete_item": {
    "table": "users",
    "key": { "partition_key": "user#123", "sort_key": "address" }
  }
}
{
  "correlation_id": "get-2",
  "get_item": {
    "table": "users",
    "key": { "partition_key": "user#123", "sort_key": "settings" }
  }
}
{
  "correlation_id": "txn-1",
  "transact_write_items": {
    "items": [
      {
        "put": {
          "table": "accounts",
          "item": {
            "key": { "partition_key": "user#1", "sort_key": "account" },
            "attributes": { "value": 30 }
          }
        }
      },
      {
        "put": {
          "table": "accounts",
          "item": {
            "key": { "partition_key": "user#2", "sort_key": "account" },
            "attributes": { "value": 70 }
          }
        }
      }
    ]
  }
}
EOM
```

</details>

<details>
<summary>Conditional writes example (create-if-not-exists PutItem & optimistic-concurrency UpdateItem)</summary>

```bash
grpcurl -d @ -plaintext ${ROXDB_ENDPOINT} com.github.lukaszbudnik.roxdb.v1.RoxDB/ProcessItems << 'EOM'
{
  "correlation_id": "put-if-absent",
  "put_item": {
    "table": "users",
    "condition_expression": "item_not_exists()",
    "item": {
      "key": { "partition_key": "user#456", "sort_key": "profile" },
      "attributes": { "status": "OPEN", "version": 1 }
    }
  }
}
{
  "correlation_id": "update-cas",
  "update_item": {
    "table": "users",
    "condition_expression": "version == params.expected && status == 'OPEN'",
    "condition_params": { "expected": 1 },
    "item": {
      "key": { "partition_key": "user#456", "sort_key": "profile" },
      "attributes": { "version": 2, "owner": "alice" }
    }
  }
}
EOM
```

</details>

<details>
<summary>Attribute removal &amp; batch operations example (UpdateItem remove_attributes, BatchWriteItems, BatchGetItems)</summary>

```bash
grpcurl -d @ -plaintext ${ROXDB_ENDPOINT} com.github.lukaszbudnik.roxdb.v1.RoxDB/ProcessItems << 'EOM'
{
  "correlation_id": "batch-write-1",
  "batch_write_items": {
    "items": [
      {
        "put": {
          "table": "users",
          "item": {
            "key": { "partition_key": "user#1", "sort_key": "profile" },
            "attributes": { "name": "Alice", "legacy_flag": true }
          }
        }
      },
      {
        "put": {
          "table": "orders",
          "item": {
            "key": { "partition_key": "user#1", "sort_key": "order#0001" },
            "attributes": { "status": "PAID" }
          }
        }
      }
    ]
  }
}
{
  "correlation_id": "update-remove-1",
  "update_item": {
    "table": "users",
    "item": {
      "key": { "partition_key": "user#1", "sort_key": "profile" },
      "attributes": { "tier": "PRO" }
    },
    "remove_attributes": ["legacy_flag"]
  }
}
{
  "correlation_id": "batch-get-1",
  "batch_get_items": {
    "items": [
      {
        "table": "users",
        "key": { "partition_key": "user#1", "sort_key": "profile" }
      },
      {
        "table": "orders",
        "key": { "partition_key": "user#1", "sort_key": "order#0001" }
      }
    ]
  }
}
EOM
```

</details>

## 🧩 Core Concepts

- **Tables & Column Families:** Each logical `table` maps 1:1 to a RocksDB Column Family. `PutItem`, `UpdateItem`, and `TransactWriteItems` create the column family of a table that does not exist yet. A `put`, `update`, or `delete` item of `TransactWriteItems` does so too. The Java engine's transactional `get` can also create a missing table, but gRPC clients cannot send a `get` item. Non-transactional `GetItem` and `Query` on a table that does not exist return not-found or an empty list. Non-transactional `DeleteItem` on such a table returns the requested key as usual, removes nothing, and creates no column family. A table name must be 3-255 characters from letters, digits, `_`, `.`, and `-`, and must not be `default` in any letter case (`Default` and `DEFAULT` are rejected too). Any other name makes the request return `ItemResponse.Errors`, and nothing is written. A column family already on disk with a name that breaks this rule is kept as is: it is never deleted or renamed, but requests for it return `ItemResponse.Errors`, so its items are not reachable over gRPC. Rolling back to the previous release makes them reachable again. See [ROADMAP.md](ROADMAP.md), item 1.2.
- **Composite Keys & Ordering:** Every item is addressed by `(partition_key, sort_key)` — both must be non-empty strings and must not contain the internal separator character `U+001F`. Keys are stored in RocksDB as `partition_key + "\u001F" + sort_key` (UTF-8), so `Query` returns items sorted lexicographically by `sort_key` (zero-pad numeric suffixes such as `order#0001` if you want numeric order).
- **Dynamic Attributes:** Attributes use `google.protobuf.Struct` (`string`, `number`, `boolean`, `null`, nested objects, lists). *(Downgrade note: releases before the fix for [ROADMAP.md](ROADMAP.md) item 1.1 cannot read items that contain lists. On such a release, every operation that reads a list item fails with `Status.INTERNAL`: `GetItem` and `UpdateItem` of that item, `update` of it in `TransactWriteItems`, and any `Query` that reaches it. Items without lists keep the same stored bytes, so older releases still read them. Downgrade is safe only if no list item was written. Otherwise, first delete those items with `DeleteItem`, which never reads the stored value, or rewrite them without lists. To recover from a downgrade that already fails, redeploy a release with the fix: it reads both old and new items.)*
- **Operations ([roxdb.proto](src/main/proto/roxdb.proto)):**
  - `PutItem`: inserts or completely replaces the item at `(partition_key, sort_key)`.
  - `UpdateItem`: atomically merges provided attributes into the existing item inside a RocksDB `TransactionDB` transaction with exclusive locking (preventing lost updates under concurrency), or creates the item if it does not exist (upsert semantics). Optional `remove_attributes` atomically removes existing attributes in the same call (empty names and attributes both updated and removed in one request return `ItemResponse.Errors` with `code = 3`).
  - `GetItem`: returns the `Item` or `ItemNotFound`.
  - `BatchGetItems`: reads multiple `(table, key)` pairs across one or more tables in a single RocksDB `multiGetAsList` call, returning results in request order (`item` or `item_not_found`) without creating column families for unknown tables.
  - `BatchWriteItems`: applies a mixed batch of `put` and `delete` operations across one or more tables atomically via RocksDB `WriteBatch` (deletes on unknown tables are no-ops and do not create column families).
  - `DeleteItem`: deletes a single item by exact key.
  - `DeleteByPartition`: deletes all items belonging to a `partition_key` in a table without affecting sibling partitions (e.g. deleting `user#1` leaves `user#10` and `user#2` intact) and without creating a column family if the table does not exist. Because RocksDB `PessimisticTransactionDB` does not support `DeleteRangeCF`, it scans only keys in `[partitionKey + U+001F, partitionKey + U+0020)` via `iterateUpperBound` and removes them atomically with a `WriteBatch`.
  - `Query`: scans a `partition_key` in ascending (or descending when `reverse: true`) UTF-8 byte `sort_key` order with an optional `sort_key_range` (`start` and/or `end`, each `INCLUSIVE` or `EXCLUSIVE`) up to `limit` items. Peeks one item past `limit` and returns `last_evaluated_key` in `QueryResponse` when more items remain (pass it back as an `EXCLUSIVE` `start` boundary for forward pagination, or `EXCLUSIVE` `end` boundary for reverse pagination). Omitting `limit` (or sending `limit: 0`) returns up to `ROXDB_QUERY_DEFAULT_LIMIT` items (`100` by default); positive limits above `ROXDB_QUERY_MAX_LIMIT` (`1000` by default) are capped at that maximum; negative limits return `ItemResponse.Errors` (`code = 3`). *(Behavioral note: releases before [ROADMAP.md](ROADMAP.md) item 1.3 returned 0 items when `limit` was `0` and did not cap large limits — set `ROXDB_QUERY_MAX_LIMIT` if your workload requests pages larger than `1000`.)*
  - `TransactWriteItems`: applies a list of `put`, `update`, and `delete` writes atomically across one or more tables via RocksDB `TransactionDB`, rolling back all writes on failure. A successful response lists the key of every `put`, `update`, and `delete` item in `modifiedKeys`, including deletes of items that did not exist.
- **Conditional Writes & Condition Expressions:** `PutItem`, `UpdateItem`, and `DeleteItem` (both standalone and inside `TransactWriteItems`) accept optional `condition_expression` (`string`) and optional `condition_params` (`google.protobuf.Struct`, exposed as `params.<name>`). Every conditional write runs atomically inside a RocksDB `TransactionDB` transaction using exclusive `getForUpdate` locking; a conditional `DeleteItem` against a non-existent table evaluates against a missing item without creating a column family.
  - **Supported operators:** `=` / `==`, `!=` / `<>`, `<`, `<=`, `>`, `>=`, `AND` / `&&`, `OR` / `||`, `NOT` / `!`, parentheses, unary/infix `+` and `-`, plus string (`'...'` or `"..."`), number, boolean, and `null` literals.
  - **Supported paths & functions:** case-sensitive top-level and nested paths (`profile.address.city`, `orders[0].amount`), `item_exists()`, `item_not_exists()`, `attribute_exists(path)`, `attribute_not_exists(path)`, `begins_with(path, prefix)`, `contains(path, operand)` (string substring or list element equality), `size(path)` (string length, list size, map size), and `attr("seg1", "seg2", ...)` for keys with hyphens or reserved words (`and`, `or`, `not`).
  - **Null vs missing semantics:** Missing attributes evaluate to `undefined` (`attribute_not_exists(x)` is `true`, `x == null` is `false`, `x == x` is `false`, ordered comparisons return `false`), whereas explicit JSON `null` attributes satisfy `attribute_exists(x)` and `x == null`.
  - **Error handling:** Malformed expressions (syntax errors, empty/oversized > 4096 chars, `condition_params` without an expression, literal arguments to `attribute_exists`/`attribute_not_exists`, or unsupported functions/operators) return `ItemResponse.Errors` with `code = 3` (`INVALID_ARGUMENT`). When a valid condition evaluates to `false`, the write is rejected (and the entire `TransactWriteItems` transaction is rolled back) with `ItemResponse.Errors` carrying `code = 9` (`FAILED_PRECONDITION`). In both cases, the `ProcessItems` bidirectional stream remains open for subsequent requests.
  - Powered by a sandboxed, deterministic [EvalEx](https://github.com/ezylang/EvalEx) (`3.8.0`, zero transitive runtime dependencies) configuration with no reflection, regex, or non-deterministic functions. See [ROADMAP.md](ROADMAP.md), item 2.3.
- **Stream Multiplexing & Errors:** Each `ItemRequest` carries a `correlation_id` echoed back in the matching `ItemResponse`. Key, table-name, condition-syntax, missing-operation, and malformed-request validation failures return `ItemResponse.Errors` (`code = 3`, `INVALID_ARGUMENT`) without closing the stream, and failed condition checks return `ItemResponse.Errors` (`code = 9`, `FAILED_PRECONDITION`). Unexpected/storage errors close the stream with gRPC `Status.INTERNAL` and `correlationId` / `exception` trailing metadata. *(Compatibility note: releases before [ROADMAP.md](ROADMAP.md) item 1.6 left `ItemResponse.Error.code` unset/`0` on validation errors and closed the stream on unset `oneof` operations.)*

## ⚙️ Configuration

RoxDB is configured via environment variables:

| Environment Variable               | Description                                                                                             | Required | Default        |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------- | -------- | -------------- |
| `ROXDB_PORT`                       | Port on which the gRPC server listens (`1`–`65535`).                                                    | No       | `50051`        |
| `ROXDB_DB_PATH`                    | Directory where RocksDB stores its data files (created automatically if missing).                       | No       | `/tmp/rocksdb` |
| `ROXDB_TLS_PRIVATE_KEY_PATH`       | Path to PEM TLS private key file. Required when TLS is enabled.                                         | No\*     | —              |
| `ROXDB_TLS_CERTIFICATE_PATH`       | Path to PEM TLS server certificate file. Required when TLS is enabled.                                  | No\*     | —              |
| `ROXDB_TLS_CERTIFICATE_CHAIN_PATH` | Path to PEM CA/trust chain file used to verify client certificates. Enables mutual TLS (`REQUIRE`).     | No\*\*   | —              |
| `ROXDB_OPENTELEMETRY_CONFIG`       | Path to the OpenTelemetry YAML configuration file for exporting RocksDB metrics over OTLP gRPC.         | No       | —              |
| `ROXDB_QUERY_DEFAULT_LIMIT`        | Default page size applied when a `Query` omits `limit` or sets `limit: 0` (`>= 1`, `<= max`).           | No       | `100`          |
| `ROXDB_QUERY_MAX_LIMIT`            | Maximum page size cap applied to `Query` requests (`>= 1`, `>= default`).                               | No       | `1000`         |

\* `ROXDB_TLS_PRIVATE_KEY_PATH` and `ROXDB_TLS_CERTIFICATE_PATH` must either both be set (enables TLS) or both be empty (runs plaintext).

\*\* `ROXDB_TLS_CERTIFICATE_CHAIN_PATH` requires both TLS certificate and private key paths to be set; when provided, mTLS client authentication is required.

### Example Configuration

```bash
# Basic setup
export ROXDB_PORT=8080
export ROXDB_DB_PATH=/data/roxdb

# TLS / mTLS configuration
export ROXDB_TLS_PRIVATE_KEY_PATH=/etc/roxdb/tls/private.key
export ROXDB_TLS_CERTIFICATE_PATH=/etc/roxdb/tls/certificate.crt
export ROXDB_TLS_CERTIFICATE_CHAIN_PATH=/etc/roxdb/tls/chain.crt

# Observability
export ROXDB_OPENTELEMETRY_CONFIG=/etc/roxdb/otel-config.yaml
```

### OpenTelemetry YAML Schema

When `ROXDB_OPENTELEMETRY_CONFIG` is set, it must point to a YAML file with the following fields (`tickers` and `histograms` are optional and default to empty lists; unrecognized names log a warning):

```yaml
# gRPC OTLP endpoint for sending metrics
otlpEndpoint: http://localhost:4317
# Metric export interval in seconds
interval: 1
# List of org.rocksdb.TickerType names, or ["*"] for all (200+ tickers)
tickers:
  - "NUMBER_KEYS_WRITTEN"
  - "NUMBER_KEYS_READ"
  - "BYTES_WRITTEN"
  - "BYTES_READ"
  - "NO_FILE_OPENS"
  - "NO_FILE_ERRORS"
  - "STALL_MICROS"
# List of org.rocksdb.HistogramType names, or ["*"] for all (60+ histograms)
histograms:
  - "DB_GET"
  - "DB_WRITE"
  - "COMPACTION_TIME"
  - "COMPACTION_CPU_TIME"
  - "WAL_FILE_SYNC_MICROS"
  - "MANIFEST_FILE_SYNC_MICROS"
```

## ☸️ Kubernetes Deployment

Ready-to-run Minikube/Kubernetes manifests — including a `StatefulSet`, `PersistentVolumeClaim`, self-signed TLS setup, OpenTelemetry Collector, and Prometheus — are documented in [kubernetes/README.md](kubernetes/README.md).

## 🛠️ Building Locally

### Prerequisites

- **Java 21+** (Gradle and `protoc` are downloaded automatically by `./gradlew`)
- **Docker** (optional, for running containers)

### Build & Run

```bash
# 1. Clone the repository
git clone git@github.com:lukaszbudnik/roxdb.git
cd roxdb

# 2. Format (Google Java Style) and build (protos, Spotless check, JUnit tests, JaCoCo, shadow JAR)
./gradlew spotlessApply
./gradlew build

# 3. Start the RoxDB server
java -jar build/libs/roxdb-1.0-SNAPSHOT-all.jar

# Or override port and DB path
ROXDB_PORT=50052 ROXDB_DB_PATH=/data/roxdb java -jar build/libs/roxdb-1.0-SNAPSHOT-all.jar
```

### Building the Docker Image Locally

The multi-stage [Dockerfile](Dockerfile) compiles the Linux shadow JAR (`-ProcksdbClassifier=linux64`, which bundles both `x86_64` and `aarch64` Linux native libraries) inside the builder stage and copies it into the BellSoft Liberica OpenJRE 21 runtime image. It works standalone on macOS (Apple Silicon and Intel), Linux, and Windows — no host `./gradlew build` is required, and host-OS `build/` artifacts are ignored via `.dockerignore`:

```bash
docker build --build-arg ROXDB_VERSION=1.0-SNAPSHOT -t roxdb .
docker run -d --name roxdb -e JAVA_OPTS="-Xmx256m" -p 50051:50051 roxdb
```

The entrypoint runs `exec java $JAVA_OPTS -jar roxdb.jar`, so Java runs as PID 1, honors `JAVA_OPTS`, and handles `docker stop` (`SIGTERM`) via `ShutdownManager` for clean RocksDB shutdown.

## 🗺️ Roadmap

Planned correctness fixes, API enhancements, observability improvements, benchmarks, and backlog ideas are tracked in [ROADMAP.md](ROADMAP.md). Feedback and pull requests are welcome.

## 🤝 Contributing

Contributions — human-written or AI-assisted — are welcome!

See [CONTRIBUTING.md](CONTRIBUTING.md) for local build/test/formatting commands and CI coverage gates, and [AGENTS.md](AGENTS.md) for a concise repo map and checklist tailored for coding agents.

## 📄 License

This project is licensed under the Apache 2.0 License. See [LICENSE](LICENSE) for details.

## Acknowledgments

- [RocksDB](https://rocksdb.org/)
- [gRPC](https://grpc.io/)
- [OpenTelemetry](https://opentelemetry.io/)
- Early prototype exploration assisted by [Amazon Q](https://aws.amazon.com/amazon-q/) and [Google Gemini](https://gemini.google.com)
