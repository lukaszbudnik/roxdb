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

1. **Sync, branch, and start metrics timer**
   - Run `git fetch origin && git checkout main && git merge --ff-only origin/main`.
   - Select the requested item ID in `ROADMAP.md` (or the first `⬜` item top-to-bottom if none was specified; parked `⏸️` items are only picked when explicitly requested).
   - Create a branch off `main` using a descriptive prefix (`feat/<slug>`, `fix/<slug>`, `perf/<slug>`, `ci/<slug>`, `docs/<slug>`, `chore/<slug>`).
   - Start deterministic development metrics tracking (stored in `/tmp`, keeping the repo working tree clean):
     ```bash
     python3 .agents/skills/implement-roadmap-item/scripts/collect_dev_metrics.py start \
       --item <ID> [--conversation-id <id>]
     ```
     *(Pass `--conversation-id <id>` in Antigravity or `--transcript <path>` in Claude Code so exact token counts are scoped strictly to this task; other agent runtimes simply omit those flags.)*

2. **Design and compatibility check**
   - Read the item's **Problem**, **Proposal**, and **Acceptance criteria** in `ROADMAP.md`, then inspect all affected files across `src/main/proto/roxdb.proto`, `application/`, `grpc/`, `rocksdb/`, `metrics/`, `Dockerfile`, and `kubernetes/`.
   - Verify backward compatibility for existing `ROXDB_*` env vars, OpenTelemetry YAML config, `roxdb.proto` fields and `ProcessItems` streaming API, and on-disk RocksDB key/value layout.
   - If a requirement has unresolved design ambiguity (e.g., Option A vs Option B in `1.1`, or `limit == 0` semantics in `1.3`) or a breaking change not settled in `ROADMAP.md`, clarify with the user before coding (interactive mode) or choose the safest backward-compatible default and document the rationale and escape hatch in the PR description (unattended mode).

3. **Mark in progress and implement**
   - Update the item's status in `ROADMAP.md` to `🟨`.
   - Implement the minimal, cohesive solution plus focused JUnit tests covering every acceptance criterion (happy path, invalid-input/error path, multi-threaded concurrency path, RocksDB persistence/reopen path, and in-process gRPC/TLS path as applicable).
   - Never leave disabled or no-op tests in touched test classes.

4. **Run mandatory local verification gates**
   - Wrap every `./gradlew` invocation with `collect_dev_metrics.py run -- ...` so exact verification rounds, failures, and Gradle execution time are recorded automatically:
     - Format Java sources if needed: `python3 .agents/skills/implement-roadmap-item/scripts/collect_dev_metrics.py run -- ./gradlew spotlessApply`
     - Run and verify zero errors/warnings:
       - `python3 .agents/skills/implement-roadmap-item/scripts/collect_dev_metrics.py run -- ./gradlew spotlessCheck`
       - `python3 .agents/skills/implement-roadmap-item/scripts/collect_dev_metrics.py run -- ./gradlew build` (generates protos, compiles for Java 21, runs `spotlessCheck`, passes all JUnit tests, generates JaCoCo XML report, and builds the Shadow fat JAR)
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
   - Check off completed acceptance criteria in `ROADMAP.md` and flip the item heading status to `✅ (YYYY-MM-DD)`.

7. **Collect metrics, commit, and hand off**
   - Verify `git status` contains only intended tracked changes.
   - Commit locally using Conventional Commits (title + concise, informative body highlighting key changes, tradeoffs, and verification results — e.g., `fix(rocksdb): ...`, `feat(grpc): ...`, `ci(docker): ...`).
   - Generate the deterministic metrics block right after the final green build and commit (never estimate or fabricate numbers; report `n/a` when token logs are unavailable in your agent runtime):
     ```bash
     python3 .agents/skills/implement-roadmap-item/scripts/collect_dev_metrics.py report \
       [--conversation-id <id>]
     ```
   - Always fill out `.github/pull_request_template.md` completely (including `AI Agent / Model Used` as `<AI Agent tool> / <Exact model + reasoning/effort>`, honest compatibility checkboxes, and pasting the generated `<details>` metrics block into the **Development & Verification Metrics** section).
   - If the user asked for unattended PR creation and `gh` is installed and authenticated: push the branch, open a PR via `gh pr create --label ai-generated --body-file -` (if creating from an external fork without label permissions, retry without `--label` and let the maintainer review workflow reconcile `ai-generated`), and monitor `gh pr checks --watch` (`Java Build and Test`, `Docker Image Build`).
   - Otherwise, do not push; provide the exact `git push -u origin <branch>` command, the ready-to-paste PR description (with metrics), and a concise summary of changes and verification results.

## Addressing Review Feedback (Rework Rounds)

When a PR receives review comments or requested changes (from a human maintainer or automated review such as `review-roadmap-prs`), follow this procedure to keep commits, review scorecards, and per-round metrics chronologically traceable:

1. **Checkout the existing PR branch and read all feedback**
   - Stay on the open PR branch (`git checkout <branch> && git pull --ff-only`); do **not** create a new branch off `main`.
   - Read all PR comments (`gh pr view <PR> --comments` and `gh api repos/<owner>/<repo>/pulls/<PR>/comments`) and list every `[P0]`/blocking item.

2. **Start a fresh rework metrics session**
   - Run a fresh `start` command on the PR branch so wall-clock duration, `./gradlew` rounds, and token usage measure **this rework round** cleanly (excluding idle review wait time):
     ```bash
     python3 .agents/skills/implement-roadmap-item/scripts/collect_dev_metrics.py start \
       --item <ID> [--conversation-id <id>]
     ```

3. **Implement fixes, add regression tests, and re-verify**
   - Address every blocking (`[P0]`) finding first with the smallest safe, well-tested fix, preserving backward compatibility (`AGENTS.md`). Avoid speculative refactors during rework rounds that expand blast radius.
   - Add targeted JUnit regression tests covering every raised finding and run all verification gates wrapped in `collect_dev_metrics.py run -- ...`.

4. **Commit as a new commit, push, and post a chronological rework comment**
   - Commit the rework as a **new commit** on the existing PR branch (do **not** amend or force-push previously audited commits).
   - Generate the rework metrics block (`collect_dev_metrics.py report`), push (`git push`), monitor `gh pr checks --watch`, and post a new PR comment (`gh pr comment <PR> --body-file -`) summarizing how each finding was resolved and pasting the rework round's `<details>` metrics block.
