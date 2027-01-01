# Bug: a commit without a message showed the message of an older revision

- Fix / issue: reported by a user who loaded law texts; fixed by the pull request that adds this file.
- Symptom: the history repeated a commit message that nobody gave. A resource created with the message
  `first` and changed twice without one showed `first` three times. A revert without a message showed
  the message of the revision it went back to, the first commit after a truncate showed that of the
  revision which was kept, an explicit commit after automatic ones showed `autoCommit`, and the retry
  of a failed commit showed the message of the attempt that failed. Seen through
  `ResourceSession.getHistory`, `getCommitCredentials`, REST `history`, the shell's history dump and
  the MCP `history` tool. JSON and XML alike.
- Trigger: `commit("first")`, change, `commit()`.
- Root cause: the root page of a new revision starts as a copy of an older root, because it takes over
  the index and document references. The copy constructor also copies the commit's author and message.
  The commit then replaced each of them only when it had a new value
  (`setCommitMessageAndTimestampIfRequired`, `setUserIfPresent`), so "no message" was treated as "no
  change". That is right for the content of a revision and wrong for a statement about a commit. The
  copy itself has to keep the message, since the page cache copies roots of the same revision for its
  readers.
- Fix: `assignCommitMetadata` assigns author, message and timestamp of every commit, absent or not.
- Why tests missed it: no requirement said whom a message belongs to. The tests that read a message
  gave one to every commit, and the tests that commit without a message never read it.
- Checked with the same question, what does a new root copy that belongs to one commit:

  | Field of the root | Before | Now |
  | --- | --- | --- |
  | Commit message | copied unless given | assigned by every commit |
  | Author | replaced, since the public API requires a user | assigned by every commit |
  | Commit timestamp, commit-attempt time | assigned by every commit | unchanged |
  | Last-revert revision (FMT-209) | carried on purpose, state of the resource | unchanged |
  | Counters, references, features | content of the revision | unchanged |

  The interfaces only pass on what the root holds. REST and the shell write an absent message as `""`,
  MCP leaves the field out, and the Java API answers an empty `Optional`.
- Existing histories: a revision keeps the message that was stored with it. Nothing is rewritten, and
  a copied message cannot be told from one that was given twice. New commits are right from the first
  one on, also in an old resource.
- Cost: one assignment in place of one branch per commit, and one small object less (the capturing
  method reference for the author). A commit without a message no longer stores the old one again: an
  empty commit after a message of 32 KiB took 33,232 bytes (JSON) or 34,648 (XML) and takes 432 or 1,848,
  the same as after no message.

  | Allocation per commit for author and message | Before | Now |
  | --- | ---: | ---: |
  | Objects | 1 (`Consumer`, 16 bytes) | 0 |

- Decision taken here, open to the maintainer: automatic commits keep their label `autoCommit`. The
  alternative is to leave them without a message as well. A reader of the history could then not tell
  an automatic commit from one the application made, and there is no other place that says so.
- Regression test: `CommitMetadataConformanceTest` and `CommitMetadataPropertyTest` (core),
  `CommitMessageFunctionTest` (query), a case in `ToolHandlersIntegrationTest` (MCP) and an assertion
  in `RevertHandlerTest` (REST). With only the two production files reverted they fail (18 of 22
  core cases and the property, both query tests, the MCP case); with the fix all pass.

  ```sh
  ./gradlew :sirix-core:test --tests '*CommitMetadata*'
  ./gradlew :sirix-query:test --tests '*CommitMessageFunctionTest'
  ```

- Lesson: for each field of a page that is copied into a new revision, say whether it is content or a
  statement about the commit, and assign the second kind every time. The permanent destination is
  [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/commit-message-inherited.md).
