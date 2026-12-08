## Roadmap Item

- **Roadmap Item ID:** <!-- e.g. 1.1, 1.3, 2.1, B1, or N/A (must match an ID in ROADMAP.md) -->
- **AI Agent / Model Used:** <!-- optional: e.g. Antigravity (Gemini Pro), Claude Code, Cursor, Copilot, Codex, or Human-only -->

## Summary

<!-- Describe what this PR implements and how it satisfies the Proposal in ROADMAP.md. -->

## Backward Compatibility & Operational Impact

- [ ] 100% backward compatible with existing `ROXDB_*` env vars, OTel YAML config, `roxdb.proto` / `ProcessItems` API, and on-disk RocksDB data (zero surprises for operators)
- [ ] Unavoidable behavioral or storage-format change documented below **and** in `README.md` with an explicit config escape hatch or migration notes

<!-- Briefly note how compatibility is preserved, or detail any operator/migration steps. -->

## Verification Checklist

- [ ] Follows [`AGENTS.md`](AGENTS.md) rules (single logical change, no unrelated refactors, native RocksDB resources closed)
- [ ] All acceptance criteria in [`ROADMAP.md`](ROADMAP.md) satisfied and covered by JUnit tests (meets CI JaCoCo >= 80% overall / >= 60% changed-files thresholds)
- [ ] Local quality gates passed (`./gradlew spotlessCheck`, `./gradlew build`, and `docker build --build-arg ROXDB_VERSION=1.0-SNAPSHOT --file Dockerfile --tag roxdb:latest .` if Docker/build/packaging changed)
- [ ] Documentation updated (`README.md` and `ROADMAP.md` checkboxes + `✅ (YYYY-MM-DD)` status)

## Development & Verification Metrics *(optional — recommended for AI agents)*

<!-- Paste output of: python3 .agents/skills/implement-roadmap-item/scripts/collect_dev_metrics.py report -->
<!-- Captures wall-clock time, ./gradlew verification rounds, JUnit/JaCoCo results, diff footprint, and (when exposed by runtime) token usage. -->
