---
name: implement-roadmap-item
description: >-
  Implements a single item from ROADMAP.md end-to-end following roxdb's
  backward-compatibility, Protobuf/RocksDB invariants, Java 21/Gradle and
  Docker verification, documentation, and PR workflow. Use when asked to
  implement, build, or ship a specific roadmap item (e.g., "1.1", "1.3", "2.1")
  or the next pending item in ROADMAP.md.
---

# Implement Roadmap Item

Follow this procedure for **one** `ROADMAP.md` item per branch/PR. Always enforce `AGENTS.md`.

## Steps

1. **Sync and branch**
   - Run `git fetch origin && git checkout main && git merge --ff-only origin/main`.
   - Select the requested item ID in `ROADMAP.md` (or the first `⬜` item top-to-bottom if none was specified; parked `⏸️` items are only picked when explicitly requested).
   - Create a branch off `main` using a descriptive prefix (`feat/<slug>`, `fix/<slug>`, `perf/<slug>`, `ci/<slug>`, `docs/<slug>`, `chore/<slug>`).

2. **Design and compatibility check**
   - Read the item's **Problem**, **Proposal**, and **Acceptance criteria** in `ROADMAP.md`, then inspect all affected files across `src/main/proto/roxdb.proto`, `application/`, `grpc/`, `rocksdb/`, `metrics/`, `Dockerfile`, and `kubernetes/`.
   - Verify backward compatibility for existing `ROXDB_*` env vars, OpenTelemetry YAML config, `roxdb.proto` fields and `ProcessItems` streaming API, and on-disk RocksDB key/value layout.
   - If a requirement has unresolved design ambiguity (e.g., Option A vs Option B in `1.1`, or `limit == 0` semantics in `1.3`) or a breaking change not settled in `ROADMAP.md`, clarify with the user before coding (interactive mode) or choose the safest backward-compatible default and document the rationale and escape hatch in the PR description (unattended mode).

3. **Mark in progress and implement**
   - Update the item's status in `ROADMAP.md` to `🟨`.
   - Implement the minimal, cohesive solution plus focused JUnit tests covering every acceptance criterion (happy path, invalid-input/error path, multi-threaded concurrency path, RocksDB persistence/reopen path, and in-process gRPC/TLS path as applicable).
   - Never leave disabled or no-op tests in touched test classes.

4. **Run mandatory local verification gates**
   - Format Java sources if needed: `./gradlew spotlessApply`.
   - Run and verify zero errors/warnings:
     - `./gradlew spotlessCheck`
     - `./gradlew build` (generates protos, compiles for Java 21, runs `spotlessCheck`, passes all JUnit tests, generates JaCoCo XML report, and builds the Shadow fat JAR)
   - Verify JaCoCo coverage satisfies CI thresholds (**>= 80% overall** and **>= 60% changed files**; generated `com.github.lukaszbudnik.roxdb.v1` classes excluded).
   - If `Dockerfile`, `build.gradle.kts`, `Application`/`ShutdownManager`, or packaging changed: run `docker build --build-arg ROXDB_VERSION=1.0-SNAPSHOT --file Dockerfile --tag roxdb:latest .` and verify container behavior (on Linux, or after multi-stage Docker builds in `1.5`, also verify startup and `SIGTERM` graceful shutdown).
   - If `kubernetes/` manifests changed: validate YAML/Kubernetes schema.
   - For benchmark work (`4.1`), document hardware, JVM flags, RocksDB options, and reproducible commands in `BENCHMARKS.md`.
   - Confirm no untracked build outputs or temporary RocksDB directories remain in the working tree.

5. **Adversarial self-review**
   - Inspect `git diff main...HEAD` and check specifically for:
     - Protobuf wire incompatibilities (renumbered or retyped fields) or broken `ROXDB_*` / OTel YAML defaults
     - Unclosed native RocksDB JNI objects (`Options`, `DBOptions`, `ReadOptions`, `WriteOptions`, `RocksIterator`, `Transaction`, `ColumnFamilyHandle`, `Statistics`, `TransactionDB`)
     - Concurrency hazards across gRPC worker threads (`SerDeUtils`, `columnFamilies`, `HealthService`, non-atomic read-modify-write updates, `StreamObserver` error handling)
     - RocksDB `Query` boundary edge cases (missing exclusive start key, EOF invalid iterator, UTF-8 encoding, partition prefix collisions such as `user#1` vs `user#10`, `limit <= 0`)
     - Missing tests, weak coverage on changed files (< 60%), or skipped acceptance criteria

6. **Update documentation and `ROADMAP.md`**
   - Update `README.md` (API/`grpcurl` examples, configuration, Core Concepts, and removing resolved items under **Current Limitations**) and `AGENTS.md` if architecture, files, or verification commands changed.
   - Check off completed acceptance criteria in `ROADMAP.md`, flip the item status to `✅`, and append a concise row to the **Work log** table.

7. **Commit and hand off**
   - Verify `git status` contains only intended tracked changes.
   - Commit locally using Conventional Commits (e.g., `fix(rocksdb): ...`, `feat(grpc): ...`, `ci(docker): ...`).
   - If the user asked for unattended PR creation and `gh` is installed and authenticated: push the branch, open a PR via `gh pr create` (listing summary, verification results, and compatibility notes), and monitor `gh pr checks --watch` (`Java Build and Test`, `Docker Image Build`).
   - Otherwise, do not push; provide the exact `git push -u origin <branch>` command and a concise summary of changes and verification results.
