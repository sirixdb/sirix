# Bug: an import that was stored was reported as failed because its close failed

- Fix / issue: the pull request that adds this file; requirements
  [TXN-307](../../spec/TXN-transactions-durability.md#txn-307--known-durable-commit-survives-cleanup-failure),
  [JAPI-118](../../spec/JAPI-java-api.md#japi-118--a-new-version-in-one-call) rule 2 and
  [JAPI-310](../../spec/JAPI-java-api.md#japi-310--an-import-ends-and-holds-exactly-the-imported-document) rule 6.
- Symptom: `JsonNewVersion.store`, `jn:import` or `xn:import` threw although the new revision was stored. A
  caller who did what one does after a failure, and called again, stored the document a second time. The
  same held for the REST requests that change an existing resource (status 500) and for the write tools
  of the MCP server ("Operation failed").
- Trigger: the commit succeeds and the close of the write transaction fails, for example because the
  storage cannot close its file or a last force fails.
- Root cause: TXN-307 says that a failure after the commit point is no failure of the commit, and
  `commit()` keeps to it. `close()` reports its own failure on purpose, because a program that calls both
  knows that its commit returned. Each of these calls does both for its caller and let the second failure
  replace the first result. The staged document was closed and removed after the commit as well, with the
  same effect.
- Fix: `CommittedWriter.close` ends a writer whose commit returned. It logs a failure with the number of
  the revision and returns that number; the close itself has flagged the resource for repair. A close
  that is refused and leaves the writer open is still thrown. A failure to give up the staged document is
  logged. If the revision is stored and only the difference cannot be read, the exception of
  `JsonNewVersion.store` names the stored revision.
- Neighbours checked:

  | Place | Result |
  | --- | --- |
  | REST insertion, node deletion, revert; MCP insert, update, delete, revert, creation over an existing resource | the same fault, repaired |
  | REST deletion and update when the cleanup of the commit itself failed | the `ETag` was computed from the writer's revision, which such a writer does not move on, and named the revision before; it names the stored one now |
  | A creation, a `PUT` that replaces, the `create` of the library stores | not affected: when they fail they remove what they wrote, so the failure is true |
  | `CommitOutcomeUnknownException` (TXN-705) | not affected: the commit throws it, before the close |
  | Updating expressions of a query, `sdb:commit` | the writer stays open for the query and the store closes it later; not changed |
  | `WikipediaImport` and other command-line loaders | commit many times and end with the program; not changed |

- Why tests missed it: tests failed each operation of a commit, and the last close was not among them,
  because a commit closes its writer and goes on with a new one. The test of the failed barriers met the
  close and accepted both answers.
- Regression test: `CommittedWriterTest`, `JsonNewVersionFailureTest`, `ImportCommitFailureTest`,
  `ImportCloseFailureTest`, `CloseFailureRestTest`, `CloseFailureToolTest`.

  ```sh
  ./gradlew :sirix-core:test --tests '*CommittedWriterTest' --tests '*JsonNewVersion*Test' --tests '*ImportCommitFailureTest'
  ./gradlew :sirix-query:test --tests '*ImportCloseFailureTest'
  ./gradlew :sirix-rest-api:offlineTest --tests '*CloseFailureRestTest'
  ./gradlew :sirix-mcp:test --tests '*CloseFailureToolTest'
  ```

- Lesson: a call that commits for its caller has succeeded when the commit returns; whatever fails
  afterwards is logged and never thrown. The permanent destination is [LESSONS.md](../LESSONS.md), added
  through [the lesson fragment](../lessons.d/import-close-hides-the-stored-revision.md).

## CI follow-up: staged database ownership

The staged-storage close fault exposed a second teardown boundary: database close stops when
session close reports a failure, even when that session has finished closing. Logging that
failure and deleting the staging directory left the database registered and its lock owned.
The next cache-metrics test could not reinitialize the buffer manager on Linux, ARM or macOS
(and Windows reported the same failure). XML and JSON imports now close their staged session
independently before closing the database. Session close still owns its readers; a reported
storage-close failure cannot prevent database retirement. The ordinary path closes the same
objects in the same dependency order. Commit failures still abort the target writer and both
staging cleanup steps run before directory removal.

The existing staged-close regressions now also call the public buffer-manager reinitialization
interface after the target closes. TXN-615 supplies the oracle: a completed teardown must release
database ownership. A leaked staging handle makes that operation fail, as it did in CI.

Windows also exposed an independently opened storage in the commit-metadata byte regression.
Closing its reader did not close the storage's revision-index mapping. The test now closes both
before replacing the resource for its second measurement; the byte-count oracle is unchanged.
The Python tooling failure was the missing registration of both import budgets in the executable
inventory. Both are now registered alongside the existing documented budget commands.

Verification of the CI follow-up: 174 focused core tests passed, including both staged-close
regressions, commit metadata, cache metrics and import work budgets (including projection
imports). Both import allocation cases, Spotless and all five budget-tooling tests passed.
Changed-line PIT generated two removal mutants for the independent session cleanup calls;
both were killed by the staged-close ownership regressions. The broader local core command
stopped in the storage-epoch prerequisite with a test-process execution failure; the full
Python tooling run was limited by missing Hypothesis, and a local virtual environment could
not be created because ensurepip was unavailable. Cross-platform confirmation remains with CI.
