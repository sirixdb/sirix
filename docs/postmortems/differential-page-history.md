# Bug: Differential updates rewrote unchanged records

- Fix / issue: [VER-301](../../spec/VER-versioning-bitemporal.md#ver-301--versioning-strategy-equivalence), differential record-page writes in `VersioningType`.
- Symptom: Three successive edits of distinct scalar values each persisted 102 occupied slots on a populated page. The second and third deltas pointed to the preceding edit. Only one, two and three slots respectively were needed, all relative to the same full image.
- Trigger: Select DIFFERENTIAL with a full period of four, fill an array, and change one different value per commit through two full dumps.
- Root cause: The writer treated the last full image like a cumulative delta, preserving every slot and overflow reference. Each new reference then stepped forward to the most recent image. Redundant copies masked the loss of the original base.
- Why tests missed it: Reopening and comparing logical values succeeds even if each change stores a full page. The regression now checks the persisted slot count, anchor revision and overflow membership as well as the reconstructed values.
- Regression test: `./gradlew :sirix-core:test --tests '*DifferentialPageHistoryTest'`. Both persistent backends failed the full-page independence assertion before the change. The overflow case checks that a large record stays in its base until edited and remains in subsequent deltas until the next dump.
- Lesson: Test the shape of the stored chain independently of the visible data. See [Lessons](../LESSONS.md).
