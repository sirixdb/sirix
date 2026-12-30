# Bug: failed resource creation confused with a collision

- Fix / issue: R1; JAPI-311 and TXN-617.
- Symptom: a failed resource attempt could request write authorization for nonexistent foreign data or leave the database name occupied after cleanup failed.
- Trigger: fail resource persistence and its first cleanup rename, or fail creation of the resource structure.
- Root cause: NewDatabase interpreted every false return as a collision and recorded ownership only on success. Announcing another batch also removed already-owned unfinished resources from the ownership set.
- Why tests missed it: import failures were injected after successful resource creation, rather than while its structure or settings were being created.
- Regression test: TakenDatabaseNameTest exercises JSON and XML I/O failures, structure failures, cleanup failures, a resource winning the creation race with two revisions, and repeated loader announcements. Focused before/after results are recorded as review evidence.
- Lesson: [fragment](../lessons.d/resource-creation-ownership.md), for collection into [LESSONS.md](../LESSONS.md).
- Vision check: preserves foreign history, releases failed names and retains causes without adding work per record or a new default.
