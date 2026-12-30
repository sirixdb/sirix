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
