# Agent Engineering Rules — roxdb

Single-node, DynamoDB-like key-value and range-query server built on RocksDB (`TransactionDB`) over gRPC in Java 21 (Gradle, Protocol Buffers, Kryo, optional TLS/mTLS, OpenTelemetry OTLP metrics, Docker, Kubernetes).

## Repository Map

- `src/main/proto/roxdb.proto` — gRPC service (`RoxDB.ProcessItems`) and Protobuf v1 schema (`com.github.lukaszbudnik.roxdb.v1`)
- `src/main/java/com/github/lukaszbudnik/roxdb/application/` — entrypoint (`Application`), `ROXDB_*` env config (`EnvironmentConfigReader`, default port `50051`), validation (`ConfigurationValidator`), shutdown hook (`ShutdownManager`)
- `src/main/java/com/github/lukaszbudnik/roxdb/grpc/` — gRPC server with TLS/mTLS, standard `HealthStatusManager` & reflection (`RoxDBServer`), bidirectional stream handler (`RoxDBGrpcService`), Protobuf `Struct`/range mapping (`ProtoUtils`)
- `src/main/java/com/github/lukaszbudnik/roxdb/condition/` — sandboxed EvalEx condition expression validator/evaluator (`ConditionExpressionEvaluator`, `ConditionFunctions`, `ConditionOperators`, `ConditionValues`, `ItemEvaluationDataAccessor`), `Condition` record, and `ConditionCheckFailedException`
- `src/main/java/com/github/lukaszbudnik/roxdb/rocksdb/` — `RoxDB` interface, `TransactionDB` implementation (`RoxDBImpl`, 1 Column Family per table, composite key `partitionKey + '\u001F' + sortKey`), `TransactionContext`, Kryo `SerDeUtils`, `KeyValidator`, `TableNameValidator`, and domain records. Writes and transactions create a column family; non-transactional reads and deletes on an unknown table never do.
- `src/main/java/com/github/lukaszbudnik/roxdb/metrics/` — YAML OTel config reader/processor (`MetricsConfig*`), OTLP gRPC exporter (`OtlpMetricsExporterFactory`), and RocksDB `Statistics` gauge collector (`RocksDBMetricsCollector`)
- `src/test/java/com/github/lukaszbudnik/roxdb/` — JUnit unit, in-process gRPC, TLS/mTLS, metrics, and RocksDB tests mirroring main packages
- `build.gradle.kts`, `gradle/libs.versions.toml` — Java 21 target, Protobuf/gRPC codegen, Spotless (`googleJavaFormat`), JaCoCo XML report, Shadow fat JAR, and centralized dependency versions
- `Dockerfile`, `kubernetes/` — BellSoft Liberica OpenJRE 21 Debian container image (`ghcr.io/bell-sw/liberica-openjre-debian:21`) and Minikube/K8s manifests (RoxDB `StatefulSet`, OTel Collector, Prometheus)
- `.github/workflows/` — `gradle.yml` (`Java Build and Test` + JaCoCo PR gate), `docker-image.yml` (`Docker Image Build`), `docker-publish.yml`, `automerge.yml`
- `ROADMAP.md` — prioritized backlog with acceptance criteria and inline `✅ (YYYY-MM-DD)` status

## Non-Negotiable Principles

1. **Backward compatibility first:** Existing `ROXDB_*` environment variables, OpenTelemetry YAML config schema, `src/main/proto/roxdb.proto` wire format (never renumber or change types of existing fields; keep `ProcessItems` compatible), and on-disk RocksDB key/value layout must keep working with zero surprises for operators. Any unavoidable behavioral or serialization change must provide an explicit config escape hatch or documented migration/operator steps in `README.md`.
2. **Java 21 target, version catalog & no generated-code edits:** Target Java 21 (`build.gradle.kts`, CI, and `Dockerfile`). Add or bump dependencies in `gradle/libs.versions.toml` rather than hardcoding versions in `build.gradle.kts`. Never edit generated Protobuf/gRPC stubs under `build/generated/source/proto/`.
3. **Storage integrity, concurrency & JNI resource safety:** Close every native RocksDB JNI object (`Options`, `DBOptions`, `ReadOptions`, `WriteOptions`, `RocksIterator`, `Transaction`, `ColumnFamilyHandle`, `Statistics`, `TransactionDB`) deterministically (prefer `try`-with-resources). Preserve thread safety across concurrent gRPC worker threads (serialization, column-family handles, atomic read-modify-write updates, health status). Keep the host-OS `rocksdbjni` classifier selection in `build.gradle.kts` in mind when touching Gradle or `Dockerfile`.
4. **One logical change per PR:** Never bundle unrelated refactors. Always sync `main` before creating a feature/fix branch (`feat/`, `fix/`, `perf/`, `ci/`, `docs/`, `chore/`). Use Conventional Commits. Never commit directly to `main`.
5. **Clean working tree:** Never commit generated build outputs, local RocksDB data directories, or stray temp files (`build/`, `.gradle/`, `/tmp/rocksdb`).

## Mandatory Verification Gates

Run all applicable checks before finishing any code change:

1. `./gradlew spotlessCheck` — zero Google Java Style violations (auto-format with `./gradlew spotlessApply`)
2. `./gradlew build` — generates Protobuf/gRPC stubs, compiles for Java 21, runs `spotlessCheck`, passes all JUnit tests, generates JaCoCo XML report, and builds the Shadow fat JAR (`build/libs/roxdb-1.0-SNAPSHOT-all.jar`)
3. Verify JaCoCo coverage satisfies CI gates (**>= 80% overall** and **>= 60% changed files**; generated `com.github.lukaszbudnik.roxdb.v1` classes excluded) in `build/reports/jacoco/test/jacocoTestReport.xml`
4. If `Dockerfile`, `build.gradle.kts`, `Application`/`ShutdownManager`, or packaging changed: verify the Docker image builds cleanly (`docker build --build-arg ROXDB_VERSION=1.0-SNAPSHOT --file Dockerfile --tag roxdb:latest .`); on Linux hosts (or once multi-stage Docker build from Roadmap `1.5` lands), also verify container startup and `SIGTERM` graceful shutdown
5. If `kubernetes/` manifests changed: validate YAML/Kubernetes schema (`kubectl apply --dry-run=client` where available)
6. Update `README.md` (API/`grpcurl` examples, env vars, current limitations, or operator notes) and `ROADMAP.md` (acceptance checkboxes and inline heading status `✅ (YYYY-MM-DD)`) for roadmap work

## Required CI Checks on `main`

- `Java Build and Test` (`.github/workflows/gradle.yml` — runs `./gradlew build` on Corretto JDK 21 and enforces JaCoCo >= 80% overall / >= 60% changed files)
- `Docker Image Build` (`.github/workflows/docker-image.yml` — runs `./gradlew build` and builds `Dockerfile`)
- CodeQL analysis (`Analyze (java-kotlin)` and `Analyze (actions)`)
