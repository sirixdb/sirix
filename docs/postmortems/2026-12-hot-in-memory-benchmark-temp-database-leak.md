# Bug: HOT in-memory read benchmark retained trial databases

- Fix / issue: HOT benchmark temporary database cleanup.
- Symptom: each trial left its `hot-inmem-read*` directory in the system temporary directory.
- Trigger: run a HOT in-memory read trial, including one whose setup fails after creating the database.
- Root cause: trial teardown closed database handles but never removed the temporary database path; setup exceptions bypassed teardown.
- Why tests missed it: the smoke ran the benchmark stages but never checked the temporary directory or exercised failed setup.
- Regression test: `HotInMemoryReadBenchmarkSmoke`; `./gradlew :sirix-benchmarks:verifyHotSmallCorpus` verifies successful teardown and cleanup after a failed setup.
- Lesson: benchmark fixtures that create temporary databases must assert cleanup on both normal teardown and partial setup failure; see [LESSONS.md](../LESSONS.md).
