# Bug: caller-owned indexes and per-part CI evidence were lost

- Root cause: vector reading assumed catalogue ownership although the explicit vector API leaves
  ownership with its caller. The corpus now keeps the definitions on its member and resolves that
  member by persisted resource identity, including relocated archives.
- Root cause: the verdict expanded aggregate matrix results into individual check outcomes. It now
  consumes the current run attempt's individual job conclusions; absent evidence is not judged.
- Root cause: mutation part identity covered lines but imported effective scopes without comparison.
  The judge now independently resolves the expected scope and rejects missing or differing fields.
- Regression checks: reopened vector histories, independent exhaustive distance comparisons and
  repeated writes; mixed matrix outcomes and missing/cancelled siblings; altered part scope fields.
- Lesson: preserve caller ownership and evidence granularity through each producer/consumer boundary.

## Files changed in this review round

- `.github/scripts/ci_scope.py`
- `.github/scripts/pr_mutation.py`
- `.github/scripts/tests/test_ci_scope.py`
- `.github/scripts/tests/test_pr_mutation_parts.py`
- `.github/workflows/gradle.yml`
- `bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusIndexAnswersTest.java`
- `bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusMember.java`
- `bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusMembers.java`
- `bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusReader.java`
- `bundles/sirix-core/src/test/java/io/sirix/format/corpus/CorpusVectorDigestTest.java`
- `docs/lessons.d/corpus-vector-and-ci-evidence.md`
- `docs/postmortems/corpus-index-answer-coverage.md`
- `docs/postmortems/corpus-vector-and-ci-evidence.md`
- `spec/FMT-disk-format.md`

## Focused verification result

- CI scope: 46 tests passed, including absent evidence through direct and CLI entry points.
- Mutation parts: 31 tests passed, including scope disagreement for every effective analysis field.
- Spotless applied successfully to the changed Java test files.
- Error Prone-enabled Gradle verification passed for
  `CorpusIndexAnswersTest.everyVectorDistanceAnswersAfterReopening` and `CorpusVectorDigestTest`.
  The temporary verification init script disabled unrelated prerequisite test forks and set the
  test allocator allowance to 256 MiB.
- Three independent vector stores produced equal recorded answers; L2 and cosine matched an
  exhaustive forty-point oracle. Inner-product candidates had independently checked distances,
  live keys and no deleted key; their approximate identities are intentionally not frozen.
- The digest comparison used the same generated stores with the reader's explicit definitions
  present and absent, retaining the prior aggregate correction in both cases. Of 62 members,
  only `json-vector-index/answers.txt` changed; every other file and all other 61 members retained
  their digests. No frozen archive or open inventory row was changed.

The first digest check exposed a test-harness newline on empty answer files; after matching the
existing empty-file serialization, the focused Gradle check passed. The repository-wide validation
and live Actions API integration remain owned by the outer pipeline.
