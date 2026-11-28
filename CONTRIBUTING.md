# Contributing to RoxDB

Contributions — human-written, AI-assisted, or fully AI-generated — are most welcome! Clear specs and automated CI checks make great PRs regardless of how they are written.

## Finding Something to Work On

1. Check [ROADMAP.md](ROADMAP.md) and pick an open `⬜ todo` item (Phase 1 correctness fixes are great self-contained starting points).
2. Check existing [Pull Requests](https://github.com/lukaszbudnik/roxdb/pulls) and [Issues](https://github.com/lukaszbudnik/roxdb/issues) so you don't duplicate work already in flight.
3. Have another bug fix or idea? Open an issue or send a focused PR directly.

## Local Development & Verification

Only **JDK 21+** is required locally — Gradle and `protoc` are handled automatically by `./gradlew`.

```bash
# Format Java sources to Google Java Style
./gradlew spotlessApply

# Full verification: compile protos, check formatting, run tests, generate JaCoCo report, build shadow JAR
./gradlew build
```

After `./gradlew build`, you can inspect the HTML coverage report at `build/reports/jacoco/test/html/index.html`.

## CI Checks Your PR Must Pass

Every pull request runs two workflows automatically:

1. **Java CI** ([.github/workflows/gradle.yml](.github/workflows/gradle.yml)):
   - Runs `./gradlew build` on JDK 21 (including `spotlessCheck` for Google Java Style and all JUnit tests).
   - Enforces JaCoCo code coverage thresholds: **≥80% overall** and **≥60% on changed files** (generated protobuf classes under `com.github.lukaszbudnik.roxdb.v1` are excluded).
2. **Docker Image CI** ([.github/workflows/docker-image.yml](.github/workflows/docker-image.yml)):
   - Runs `./gradlew build` and builds the [Dockerfile](Dockerfile).

## Pull Request Guidelines

- **One item per PR:** Keep each PR scoped to a single roadmap item or bug fix so it is easy to review and merge.
- **Test the acceptance criteria:** Add or update JUnit tests that directly prove the fix or feature works (especially concurrency/edge-case tests for Phase 1 items).
- **Keep docs accurate:** If you change behavior, environment variables, proto definitions, or complete a roadmap item, update [README.md](README.md) and [ROADMAP.md](ROADMAP.md) in the same PR.
- **Format before pushing:** Run `./gradlew spotlessApply` and verify `./gradlew build` passes cleanly.
- **AI tool note (optional):** If you used an AI coding assistant or model, feel free to mention which one in the PR description.

> Using a coding agent? Point it at [AGENTS.md](AGENTS.md) and [ROADMAP.md](ROADMAP.md) first.
