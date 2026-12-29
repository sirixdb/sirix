# Bug: vector digest regression inherited database identity claims

- Fix / issue: combined docs/CI/corpus validation, `CorpusVectorDigestTest`.
- Symptom: the corpus suite expected only `json-vector-index/answers.txt` to differ, but four
  `store/dbsetting.obj` files also differed.
- Trigger: run `./gradlew :sirix-core:test --tests 'io.sirix.format.corpus.*'` in one test JVM;
  the freeze tests reopen deterministic histories at archive paths before the digest comparison.
- Root cause: database identity claims survive closing a database. The generator clears caches
  in its own child JVM, but that cannot clear claims held by the parent test JVM. Opening the
  same deterministic database id at a different path legitimately re-keys the database settings.
  The answer comparison accidentally measured that unrelated identity collision.
- Why tests missed it: running the digest regression alone does not populate the parent's claims.
- Regression test: the existing `CorpusVectorDigestTest` assertion failed during the complete
  focused corpus run before the fix. Open each store with the normal reader before taking the comparison snapshot, settling
  its identity while retaining the exact one-file assertion. Clearing global caches was
  insufficient because database identity claims intentionally survive it. Rerun the same corpus group.
- Lesson: [settle reader identity before comparing answer modes](../lessons.d/corpus-vector-digest-isolation.md).
