# roxdb roadmap

Living document tracking planned improvements. Items are addressed top to bottom.
Each item has: **Problem**, **Proposal**, **Acceptance criteria**, and a **Status**.

Status legend: ⬜ todo · 🟨 in progress · ✅ (YYYY-MM-DD) done · ⏸️ parked

---

## Phase 0 — README rework (visibility & contributor readiness)

### 0.1 Reposition the project & welcome AI-assisted PRs ✅ (2026-11-28)

**Problem:** [README.md](README.md) currently reads like a 2024 AI code-generation demo ("Code Generation with Amazon Q", "Consultation with Google Gemini") rather than a focused database project, buries the architecture behind a 150-line `grpcurl` snippet, has factual inaccuracies (`ROXDB_PORT` default listed as `50501` instead of `50051`, missing step `3.` in Getting Started, Gradle/`protoc` listed as manual prerequisites despite `./gradlew`, duplicate `correlation_id: "123"` in examples), and offers only two vague bullets under Future Work.

**Proposal:**
- Reframe the tagline & opening pitch around what RoxDB actually is: a lightweight, self-hostable DynamoDB-style key-value & range-query server built on RocksDB over gRPC, with mTLS, OpenTelemetry, and Kubernetes manifests.
- Add a clear **"🤖 AI-assisted & AI-generated PRs are most welcome!"** note near the top linking directly to [ROADMAP.md](ROADMAP.md), [AGENTS.md](AGENTS.md), and [CONTRIBUTING.md](CONTRIBUTING.md) so human contributors and coding agents know how to pick an item and submit a mergeable PR.
- Add a 30-second Mermaid architecture diagram (`gRPC client (mTLS)` → `ProcessItems stream` → `RocksDB TransactionDB (Column Family per table)` → `OTLP → Prometheus`).
- Add an honest **"How it compares"** table vs DynamoDB Local, ScyllaDB Alternator, LocalStack, and embedded RocksDB (explicitly calling out what RoxDB does *not* do yet, e.g. GSIs, HTTP JSON API, multi-node HA).
- Document the data model clearly (tables = Column Families, composite `(partition_key, sort_key)` with `\u001F` separator, lexicographical range queries, upsert/merge semantics of `UpdateItem`, `correlation_id` multiplexing).
- Shorten Quick Start above the fold (compact `PutItem` + `GetItem` + `Query` example; move the full streaming showcase into a collapsible `<details>` block).
- Fix all inaccuracies: `ROXDB_PORT` default `50051`, step numbering, prerequisites (only JDK 21 + optional Docker), unique `correlation_id` values, and replace Future Work with a link to [ROADMAP.md](ROADMAP.md).
- Add a Table of Contents and highlight Apache 2.0 licensing.

**Acceptance criteria:**
- [x] A new visitor understands within the first screen what RoxDB is, how it works, and how to contribute (including via AI coding agents).
- [x] All documented defaults, commands, and prerequisites match the actual code and build.
- [x] Architecture diagram and honest comparison table are present and factually verified.
- [x] README links directly to [ROADMAP.md](ROADMAP.md) and [kubernetes/README.md](kubernetes/README.md).

### 0.2 Contributor & AI-agent guardrails (`CONTRIBUTING.md`, `AGENTS.md`, formatting CI) ✅ (2026-11-29)

**Problem:** [README.md](README.md) asks contributors to *"Format the code to comply with Google Java Style"*, but [build.gradle.kts](build.gradle.kts) has no formatter or linter configured — leaving humans and AI agents with no automated way to verify style. There is also no `CONTRIBUTING.md` or `AGENTS.md` documenting local test commands, architecture boundaries, or CI gates (like the existing JaCoCo 80% overall / 60% changed-files check in [.github/workflows/gradle.yml](.github/workflows/gradle.yml)).

**Proposal:**
- Add the Spotless Gradle plugin with `googleJavaFormat()` so `./gradlew spotlessApply` formats code and `./gradlew check` enforces Google Java Style in CI.
- Add `CONTRIBUTING.md` explaining the PR workflow, how to pick items from [ROADMAP.md](ROADMAP.md), local build/test/format/coverage commands, and PR expectations.
- Add `AGENTS.md` giving coding agents a concise repo map, build/test commands, invariants (e.g. proto backward compatibility, RocksDB resource cleanup, JaCoCo thresholds), and PR checklist.
- Add a lightweight `.github/pull_request_template.md` with checkboxes for roadmap item ID, acceptance criteria, `./gradlew build`, and optional AI-tools-used note.

**Acceptance criteria:**
- [x] `./gradlew check` fails on Google Java Style violations and `./gradlew spotlessApply` fixes them automatically.
- [x] `CONTRIBUTING.md`, `AGENTS.md`, and `.github/pull_request_template.md` exist and are linked from [README.md](README.md).
- [x] Existing codebase passes `./gradlew build` cleanly after formatting is enabled.

---

## Phase 1 — Correctness & thread-safety fixes

### 1.1 Fix Kryo thread-safety & missing collection registrations ✅ (2026-12-08)

**Problem:** [SerDeUtils.java](src/main/java/com/github/lukaszbudnik/roxdb/rocksdb/SerDeUtils.java) shares a single `static final Kryo` instance across all gRPC worker threads, even though Kryo is not thread-safe — concurrent requests can corrupt attribute payloads or throw `KryoException`. In addition, Kryo 5 defaults to `registrationRequired = true` and only `HashMap.class` is registered: any item containing a JSON array (`ArrayList` produced by `ProtoUtils.valueToObject`) fails serialization at runtime (`Class is not registered: java.util.ArrayList`).

**Proposal:**
- Option A (minimal): Isolate Kryo per thread using `ThreadLocal<Kryo>` (or Kryo's `Pool<Kryo>`) and register all `Struct`-derived collection types (`HashMap`, `ArrayList`, `LinkedHashMap`, etc.) or explicitly configure registration.
- Option B (cleaner): Serialize `google.protobuf.Struct` directly using Protobuf wire format (`Struct.toByteArray()` / `Struct.parseFrom()`), removing Kryo entirely and avoiding the `Struct ↔ Map ↔ Kryo` double conversion on the hot path (document storage-format compatibility note if chosen).

**Acceptance criteria:**
- [x] Round-trip `PutItem` → `GetItem` with nested maps, lists, strings, numbers, booleans, and `null` passes in both unit and gRPC tests.
- [x] Concurrency test: N threads executing parallel `PutItem` / `GetItem` / `UpdateItem` with nested attributes completes with zero exceptions or data corruption.

### 1.2 Thread-safe column family management & no table creation on reads ✅ (2026-12-12)

**Problem:** In [RoxDBImpl.java](src/main/java/com/github/lukaszbudnik/roxdb/rocksdb/RoxDBImpl.java), `columnFamilies` (`HashMap`) and `columnFamilyHandles` (`ArrayList`) are read and mutated without synchronization in `getOrCreateColumnFamily()`. Two concurrent requests to a new table race on `db.createColumnFamily()` (throwing `RocksDBException: Column family already exists`) and risk corrupting the `HashMap`. Furthermore, `getItem()`, `query()`, and `deleteItem()` all call `getOrCreateColumnFamily()`, creating persistent RocksDB column families on disk for reads against non-existent or misspelled tables. Table names are also never validated (blank names or `"default"` collisions are accepted).

**Proposal:**
- Replace `columnFamilies` with a `ConcurrentHashMap<String, ColumnFamilyHandle>` and synchronize column-family creation cleanly (e.g. `computeIfAbsent` or lock around `db.createColumnFamily` + handle tracking).
- Split lookup (`getColumnFamily`, returning `Optional.empty()` when absent) from creation (`getOrCreateColumnFamily`, used only by writes): `getItem` returns `null`, `query` returns an empty list, and `deleteItem` is a no-op if the table does not exist.
- Validate `table` names at the gRPC boundary (non-blank, sensible character/length constraints, disallow reserved `"default"` collision).

**Acceptance criteria:**
- [x] Concurrency test: N threads writing to the same brand-new table simultaneously all succeed and create exactly one column family.
- [x] Calling `GetItem`, `Query`, or `DeleteItem` on an unknown table returns empty/not-found without creating a column family on disk.
- [x] Blank or invalid table names return an item-level validation error.

### 1.3 Fix `Query` exclusive start boundary bug & `limit` edge cases ✅ (2026-12-29)

**Problem:** In [RoxDBImpl.java](src/main/java/com/github/lukaszbudnik/roxdb/rocksdb/RoxDBImpl.java), `query()` unconditionally calls `iterator.next()` when `startSortKey` has `RangeType.EXCLUSIVE`. If the exact boundary sort key does not exist (e.g. querying `> "b"` when only `"a"` and `"c"` exist), `iterator.seek()` lands on `"c"` and `iterator.next()` silently skips `"c"`. Worse, if `iterator.isValid()` is `false` (seeking past the end of the DB), calling `iterator.next()` invokes undefined behavior in RocksDB JNI. Separately, omitting `limit` in proto3 sends `limit = 0`, which silently returns zero items (`results.size() < 0` is false).

**Proposal:**
- Check `iterator.isValid()` after `iterator.seek(seekKeyBytes)`, and for `RangeType.EXCLUSIVE` advance via `iterator.next()` **only** when `Arrays.equals(iterator.key(), seekKeyBytes)` (exact boundary match).
- Define and enforce `limit` semantics: reject `limit < 0` with a validation error; treat `limit == 0` as a sensible default (e.g. `100`, configurable/capped at a max page size) and document it.
- Use `StandardCharsets.UTF_8` explicitly for all key/table byte conversions and replace `currentKey.split(...)` with `currentKey.substring(partitionPrefix.length())`.

**Acceptance criteria:**
- [x] Unit test: `EXCLUSIVE` start boundary for a non-existent key returns the immediately following item instead of skipping it.
- [x] Unit test: `EXCLUSIVE` start boundary greater than all keys in the table returns an empty list safely.
- [x] Unit test: `limit == 0` and `limit < 0` behave according to the documented contract.

### 1.4 Atomic `UpdateItem` & fix native RocksDB JNI leaks ✅ (2026-12-29)

**Problem:** Two storage-engine defects:
- **Lost updates:** `RoxDBImpl.updateItem()` performs a non-transactional `getItem()` → Java map merge → `putItem()`. Two concurrent `UpdateItem` calls modifying different attributes of the same key silently overwrite each other.
- **Native memory leaks & lock upgrades:** `RoxDBImpl` constructor allocates `new Options()`, `executeTransaction()` allocates `new WriteOptions()`, and [TransactionContext.java](src/main/java/com/github/lukaszbudnik/roxdb/rocksdb/TransactionContext.java) allocates `new ReadOptions()` on every call without ever closing them — leaking off-heap C++ memory in RocksDB JNI. Also `TransactionContext.get()` calls `transaction.getForUpdate(..., false)` (shared lock), which risks lock-upgrade deadlocks under concurrent updates to the same key.

**Proposal:**
- Execute `RoxDBImpl.updateItem()` inside `executeTransaction()` so read-modify-write is atomic under concurrency.
- Use `exclusive = true` in `TransactionContext.get()` when acquiring locks for update.
- Wrap all `Options`, `ReadOptions`, and `WriteOptions` in `try`-with-resources (or reuse shared instances closed in `RoxDBImpl.close()`).

**Acceptance criteria:**
- [x] Concurrency test: N threads updating distinct attributes on the same key concurrently preserve all N attributes with zero lost updates.
- [x] Concurrent transactions updating the same key resolve cleanly without deadlocking.
- [x] Zero unclosed `Options` / `ReadOptions` / `WriteOptions` allocations remain in `src/main/java`.

### 1.5 Fix Docker graceful shutdown, `JAVA_OPTS`, and local multi-OS builds ✅ (2026-12-29)

**Problem:** In [Dockerfile](Dockerfile), `ENV JAVA_OPTS="-Xms512m -Xmx512m"` is defined but never passed to `java` in `ENTRYPOINT ["sh", "-c", "java -jar roxdb.jar"]`. Running `java` as a child of `sh` (without `exec`) also prevents `SIGTERM` from reaching the JVM in Docker/Kubernetes, bypassing [ShutdownManager.java](src/main/java/com/github/lukaszbudnik/roxdb/application/ShutdownManager.java) and risking unclean RocksDB shutdown. Additionally, [build.gradle.kts](build.gradle.kts) selects the `rocksdbjni` classifier from the host OS (`osx`/`win64`/`linux64`), so running `./gradlew build && docker build ...` locally on macOS or Windows packages a non-Linux native library into the Linux container and fails at startup with `UnsatisfiedLinkError`.

**Proposal:**
- Change `ENTRYPOINT` to `["sh", "-c", "exec java $JAVA_OPTS -jar roxdb.jar"]` so Java runs as PID 1, receives `SIGTERM`, and honours `JAVA_OPTS`.
- Convert [Dockerfile](Dockerfile) to a multi-stage build (or add a `-ProcksdbClassifier` Gradle property used by Docker builds) so `docker build` always packages Linux native libraries regardless of developer OS.
- Update [README.md](README.md) and [.github/workflows/docker-image.yml](.github/workflows/docker-image.yml) / [.github/workflows/docker-publish.yml](.github/workflows/docker-publish.yml) accordingly.

**Acceptance criteria:**
- [x] `docker stop` triggers `ShutdownManager` ("Initiating graceful shutdown" → "RocksDB instance closed successfully") cleanly without waiting for `SIGKILL`.
- [x] Passing `-e JAVA_OPTS="-Xmx256m"` takes effect in the running JVM.
- [x] Local `docker build` + `docker run` works on macOS (Apple Silicon), Linux, and Windows.

### 1.6 gRPC stream error isolation, health check compliance & OTel lifecycle ✅ (2026-12-30)

**Problem:** Several server and observability edge cases:
- In [RoxDBGrpcService.java](src/main/java/com/github/lukaszbudnik/roxdb/grpc/RoxDBGrpcService.java), missing `oneof` operations throw `IllegalArgumentException`, tearing down the entire bidirectional stream with `Status.INTERNAL` instead of returning an `ItemResponse.Errors` message; client `onError(Throwable)` calls `responseObserver.onError()` back on an already-failed stream; `ItemResponse.Error.code` is never populated.
- In [HealthService.java](src/main/java/com/github/lukaszbudnik/roxdb/grpc/HealthService.java), `servingStatusMap` is an unsynchronized `HashMap`, empty service `""` (required by gRPC Health Checking v1 & Kubernetes probes) returns `SERVICE_UNKNOWN`, and `watch()` is unimplemented. In [RoxDBServer.java](src/main/java/com/github/lukaszbudnik/roxdb/grpc/RoxDBServer.java), `stop()` calls `server.shutdown()` before setting status to `NOT_SERVING`.
- In [MetricsConfigProcessor.java](src/main/java/com/github/lukaszbudnik/roxdb/metrics/MetricsConfigProcessor.java), omitting `tickers` or `histograms` in YAML throws a `NullPointerException`, and unknown names are silently dropped without logging. In [ShutdownManager.java](src/main/java/com/github/lukaszbudnik/roxdb/application/ShutdownManager.java), `OpenTelemetrySdk` / `SdkMeterProvider` is never closed (only `MetricExporter`), leaking the periodic reader thread. In [RocksDBMetricsCollector.java](src/main/java/com/github/lukaszbudnik/roxdb/metrics/RocksDBMetricsCollector.java), each histogram triggers 9 separate JNI `getHistogramData()` calls per scrape.

**Proposal:**
- Return per-item `ItemResponse.Errors` (with documented error codes) for validation/client errors without terminating the stream, and fix stream `onError` handling on client cancellation.
- Replace custom `HealthService` with gRPC's standard `HealthStatusManager`, setting both `""` and `RoxDB` service status, and mark `NOT_SERVING` *before* calling `server.shutdown()`.
- Null-guard `tickers`/`histograms` and log warnings for unrecognized names in `MetricsConfigProcessor`; close `OpenTelemetrySdk` cleanly in `ShutdownManager`; use `meter.batchCallback(...)` in `RocksDBMetricsCollector` so each histogram makes 1 JNI call per scrape.

**Acceptance criteria:**
- [x] A malformed request on `ProcessItems` returns `ItemResponse.Errors` (with non-zero error code) and keeps the stream open for subsequent valid requests.
- [x] `grpc.health.v1.Health/Check` with `{"service": ""}` returns `SERVING` and `Health/Watch` works.
- [x] YAML metrics config with omitted `tickers` or `histograms` loads without NPE, logs warnings on typos, and shuts down cleanly without leaked threads.

---

## Phase 2 — API usability & DynamoDB parity

### 2.1 Unary gRPC RPCs alongside `ProcessItems` streaming ⬜

**Problem:** [roxdb.proto](src/main/proto/roxdb.proto) exposes only a single bidirectional streaming RPC (`ProcessItems`). While ideal for high-throughput pipelining, simple request-response callers, per-RPC deadlines, standard gRPC retry policies, and L7 load balancers are much easier to use with unary RPCs. The proto file also has an unused `import "google/protobuf/any.proto";`.

**Proposal:**
- Add unary RPCs (`PutItem`, `UpdateItem`, `GetItem`, `DeleteItem`, `Query`, `TransactWriteItems`) to `service RoxDB` in [roxdb.proto](src/main/proto/roxdb.proto), reusing the same validation and `RoxDB` execution layer.
- Map validation/not-found/conflict/internal errors to standard gRPC status codes (`INVALID_ARGUMENT`, `NOT_FOUND`, `FAILED_PRECONDITION`, `INTERNAL`).
- Keep `ProcessItems` 100% backward-compatible and clean up unused imports/comments in `roxdb.proto`.

**Acceptance criteria:**
- [ ] All 6 unary RPCs have unit & in-process gRPC tests and work via `grpcurl`.
- [ ] Existing `ProcessItems` streaming tests pass unchanged.
- [ ] README Quick Start updated with concise unary examples alongside streaming.

### 2.2 Query enhancements: pagination cursor, reverse scan & `DeleteByPartition` ✅ (2026-12-30)

**Problem:** `Query` only scans ascending, gives callers no `has_more` / `last_evaluated_key` signal for pagination, and there is no way to delete all items in a partition without querying and deleting item-by-item (previously listed in README Future Work).

**Proposal:**
- Add `optional bool reverse` (or `scan_index_forward`) to `Query`, implemented with `iterator.seekForPrev(...)` / `iterator.prev()`.
- Peek one item past `limit` so `QueryResponse` includes `optional Key last_evaluated_key` when more items remain.
- Add `DeleteByPartition` (both in `RoxDB` and gRPC) backed by RocksDB `deleteRange()` over `[partitionKey + SEP, partitionKey + (char)(SEP + 1))` (or exact UTF-8 upper bound) so deleting large partitions is fast and does not touch sibling partitions.

**Acceptance criteria:**
- [x] Forward & reverse pagination tests cover empty partitions, exact page-size boundaries, and inclusive/exclusive `SortKeyRange` combinations.
- [x] `DeleteByPartition` removes all items for `user#1` without affecting `user#10` or `user#2`.

### 2.3 Condition expressions & atomic conditional writes ✅ (2026-12-29)

**Problem:** [README.md](README.md) calls out the lack of DynamoDB-style conditional writes under **Current Limitations**. Without server-side condition expressions evaluated atomically against the current stored item inside RocksDB `TransactionDB`, callers cannot implement optimistic concurrency control, idempotent create-if-not-exists (`PutItem`), guarded state transitions (`UpdateItem`), or safe conditional deletes (`DeleteItem` and `TransactWriteItems`) without external locking or lost-update races.

**Proposal:**
- Add optional `condition_expression` (`string`) and optional `condition_params` (`google.protobuf.Struct` bound under `params.<name>`) fields to `PutItem`, `UpdateItem`, and `DeleteItem` in [roxdb.proto](src/main/proto/roxdb.proto) (automatically enabling per-item conditions inside `TransactWriteItems` while preserving 100% wire compatibility when omitted).
- Implement a sandboxed, deterministic condition expression evaluator (using `com.ezylang:EvalEx`, zero transitive runtime dependencies) supporting an initial DynamoDB-like subset:
  - Comparisons & logical operators: `=` / `==`, `!=` / `<>`, `<`, `<=`, `>`, `>=`, `AND` / `&&`, `OR` / `||`, `NOT` / `!`, parentheses, `+` / `-`, and string, number, boolean, and `null` literals.
  - Attribute paths & functions: top-level and nested map/list paths (`a.b`, `list[0]`), `item_exists()`, `item_not_exists()`, `attribute_exists(path)`, `attribute_not_exists(path)`, `begins_with(path, prefix)`, `contains(path, operand)`, `size(path)`, and `attr("special-name", ...)` for non-identifier attribute keys.
- Evaluate conditions atomically inside RocksDB `TransactionDB` transactions using exclusive `getForUpdate` locking across `PutItem`, `UpdateItem`, `DeleteItem`, and `TransactWriteItems` (rolling back all writes in the transaction on condition failure, without creating a column family on conditional `DeleteItem` against a non-existent table, and closing native `WriteOptions` / `ReadOptions` deterministically).
- Validate condition expression syntax upfront (returning `ItemResponse.Errors` on malformed expressions) and return `ItemResponse.Errors` with `code = 9` (`FAILED_PRECONDITION`) when a condition check fails at execution time, keeping the `ProcessItems` bidirectional stream open.

**Acceptance criteria:**
- [x] Unit tests cover condition expression parsing, validation errors, parameterized `params.<name>` bindings, nested map/list paths, missing/`null` attribute semantics, and all supported operators and functions (`item_exists`, `item_not_exists`, `attribute_exists`, `attribute_not_exists`, `begins_with`, `contains`, `size`, `attr`).
- [x] Multi-threaded concurrency tests prove N concurrent conditional writers (`PutItem` / `UpdateItem` / `DeleteItem`) on the same key serialize cleanly via `TransactionDB` with zero lost updates (e.g., 1 winner and N-1 `ConditionCheckFailedException` failures on create-if-not-exists or compare-and-swap version updates).
- [x] `TransactWriteItems` rolls back all operations in the transaction when any item's condition fails, and in-process gRPC `ProcessItems` tests verify `ItemResponse.Errors` (`code = 9` on failed conditions, `code = 0` on invalid syntax) while keeping the stream open for subsequent requests.
- [x] Unconditional `PutItem`, `UpdateItem`, `DeleteItem`, and `TransactWriteItems` requests remain 100% backward compatible, and [README.md](README.md) documents condition expression syntax, examples, and removes "conditional writes" from **Current Limitations**.

### 2.4 Attribute removal & batch operations ✅ (2027-01-02)

**Problem:** `UpdateItem` currently only merges new or updated attributes and cannot remove existing attributes from an item, and callers reading or writing many items must send individual operations instead of batched `BatchGetItems` / `BatchWriteItems` requests.

**Proposal:**
- Add `repeated string remove_attributes` to `UpdateItem` so callers can atomically merge and remove attributes in one call.
- Add `BatchGetItems` (using RocksDB `multiGetAsList`) and `BatchWriteItems` (using RocksDB `WriteBatch`).

**Acceptance criteria:**
- [x] `UpdateItem` atomically adds/updates and removes specified attributes.
- [x] `BatchGetItems` and `BatchWriteItems` tests pass across multiple tables.

---

## Phase 3 — Observability, Kubernetes & operational maturity

### 3.1 gRPC RPC metrics, distributed tracing & Docker Compose observability stack ⬜

**Problem:** OpenTelemetry currently exports only RocksDB engine statistics; there are no gRPC RPC metrics (request rate, latency histograms, error counts per operation/table) and no distributed tracing spans. Local developers also need Minikube to see metrics in action — there is no one-command Docker Compose stack.

**Proposal:**
- Add a gRPC `ServerInterceptor` exporting OpenTelemetry RPC metrics (`roxdb.rpc.requests`, `roxdb.rpc.duration`, `roxdb.rpc.errors`) and optional OTLP trace spans.
- Add an optional structured JSON log format toggle (`ROXDB_LOG_FORMAT=json`) for production log aggregation.
- Add a `docker-compose.yaml` (RoxDB + OTel Collector + Prometheus + pre-provisioned Grafana dashboard) for one-command local observability.

**Acceptance criteria:**
- [ ] Per-operation RPC count, error count, and latency metrics verified with `opentelemetry-sdk-testing`.
- [ ] `docker compose up` starts RoxDB + OTel + Prometheus + Grafana with live metrics visible.

### 3.2 Production-ready Kubernetes manifests & CI validation ⬜

**Problem:** [kubernetes/roxdb-deployment.yaml](kubernetes/roxdb-deployment.yaml) omits `serviceName` on the `StatefulSet`, binds a single static PVC instead of `volumeClaimTemplates`, uses mutable `:edge` / `:latest` image tags, defines no resource requests/limits or `securityContext`, and falls back to TCP probes when TLS is enabled.

**Proposal:**
- Harden the manifests: add `serviceName`, `volumeClaimTemplates`, CPU/memory requests & limits, `securityContext` (`runAsNonRoot`, drop capabilities), and `terminationGracePeriodSeconds`.
- Document TLS-compatible health checking options (e.g. `grpc_health_probe` exec probe or optional plaintext health port).
- Validate manifests in CI (e.g. `kubeconform`) and optionally provide a Kustomize base or Helm chart.

**Acceptance criteria:**
- [ ] All Kubernetes YAML manifests pass schema validation in CI.
- [ ] Tested on kind/minikube: pod restart preserves data on PVC and passes liveness/readiness probes.

### 3.3 RocksDB tuning, table admin RPCs & online checkpoints ⬜

**Problem:** RocksDB opens with default `DBOptions`/`ColumnFamilyOptions` (no Bloom filters, configurable block cache, compression, or WAL sync options), tables cannot be listed or dropped via the API, and there is no online backup mechanism.

**Proposal:**
- Expose essential RocksDB tuning parameters via environment variables or optional YAML config (block cache size, Bloom filter bits per key, compression type, write buffer size, `sync` WAL toggle).
- Add table management RPCs (`ListTables`, `DeleteTable`) dropping the corresponding RocksDB Column Family safely.
- Add online snapshot/checkpoint support using RocksDB `Checkpoint.createCheckpoint(...)` so consistent backups can be taken without downtime.

**Acceptance criteria:**
- [ ] Configured RocksDB options are applied and verified by unit tests.
- [ ] `ListTables` / `DeleteTable` tests verify safe cleanup of column family handles.
- [ ] Checkpoint test writes concurrently while creating a checkpoint and restores a valid DB from the checkpoint directory.

---

## Phase 4 — Benchmarks & client ecosystem

### 4.1 Reproducible benchmark suite ⬜

**Problem:** [README.md](README.md) highlights gRPC and RocksDB performance, but there is no benchmark harness to measure real throughput/latency or catch performance regressions.

**Proposal:**
- Add a reproducible benchmark harness under `benchmarks/` (Docker-based) testing `PutItem`, `GetItem`, `Query`, and `TransactWriteItems` across unary vs streaming RPCs and plaintext vs mTLS.
- Publish hardware, JVM flags, RocksDB config, methodology, and results in `BENCHMARKS.md` (with optional comparison vs DynamoDB Local).

**Acceptance criteria:**
- [ ] Single command runs the benchmark suite and prints reproducible throughput & p50/p95/p99 latency tables.
- [ ] Methodology and results documented in `BENCHMARKS.md`.

### 4.2 Example clients & lightweight CLI ⬜

**Problem:** Trying RoxDB today requires hand-crafting verbose `grpcurl` JSON payloads.

**Proposal:**
- Add minimal, runnable example clients under `examples/` (e.g. Java, Go, Python) generated from [roxdb.proto](src/main/proto/roxdb.proto).
- Optionally add a small CLI subcommand/tool (`roxdb-cli`) for quick `put`, `get`, `query`, `delete`, and `health` operations.

**Acceptance criteria:**
- [ ] At least two runnable client examples documented and smoke-tested in CI.

---

## Phase 5 — Backlog (to be prioritised)

| # | Idea | Notes |
|---|------|-------|
| B1 | Global Secondary Indexes (GSI) | Maintain index entries atomically inside RocksDB `TransactionDB` writes on `Put`/`Update`/`Delete`; query by index name. (Previously in README Future Work.) |
| B2 | Item TTL (Time-To-Live) | Optional expiration timestamp per item; filter expired items on read/query and reclaim space via RocksDB `CompactionFilter` or scheduled sweep. |
| B3 | Filter & projection expressions | Server-side attribute filtering (`FilterExpression`) and field projection (`ProjectionExpression`) to reduce response payload sizes. |
| B4 | Change Data Capture (Streams) | Server-streaming RPC tailing RocksDB WAL / `TransactionLogIterator` (DynamoDB Streams-like). |
| B5 | DynamoDB HTTP JSON compatibility shim | Optional adapter translating standard AWS SDK DynamoDB HTTP JSON requests into RoxDB gRPC calls for drop-in local testing. |
| B6 | Authentication & per-table RBAC | Bearer/OIDC JWT auth or mTLS client certificate CN/SAN-to-table authorization policies. |
| B7 | TLS certificate hot-reload | Watch cert/key/CA files and reload gRPC TLS credentials without pod restarts (ideal for Kubernetes `cert-manager`). |
| B8 | Multi-node HA / Raft replication | Single-node RocksDB fits edge/dev/lightweight workloads; explore Raft (e.g. Apache Ratis) or WAL replication for multi-node HA. |
| B9 | Slimmer container image (`jlink`) | Build a custom minimal JRE with `jlink` (or distroless/alpine runtime) to significantly reduce Docker image footprint. |
| B10 | Per-table metrics & storage stats | Export read/write/latency metrics per table and RocksDB `rocksdb.estimate-num-keys` / SST size per column family. |
| B11 | `TransactGetItems` | Atomic multi-key / multi-table snapshot reads using RocksDB `Snapshot`. |
