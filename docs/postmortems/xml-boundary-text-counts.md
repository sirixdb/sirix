# Bug: a joined import boundary counted twice

- Symptom: a text-only fragment inserted before an existing text left its parent and
  every ancestor with one excess descendant, persisted by the next commit.
- Trigger: counts enabled, HashType.NONE, no automatic commits; insert a queue containing
  one space into `<r>right</r>` as first child, or after an element before that text.
- Invariant: TXN-901 requires stored descendant counts to equal a walk of the reachable
  tree, independently of hashing and commit thresholds. Child counts remain exact too.
- Root cause: bulk insertion suppresses per-record count maintenance. The protected
  boundary join removes the old text, but the import pass counts the surviving new text
  without subtracting that removed record. The shared join now reports the suppressed
  removal, and the import pass remains inside the count bracket so ancestors receive
  one net delta. Hash maintenance and per-record count maintenance retain their paths.
- Scope: first-child and both sibling directions share the boundary join. Left-sibling
  insertion can remove its own text anchor, so its count pass starts from the surviving
  preceding sibling or parent and walks forward like the other directions; direct shredder and query-builder insertions maintain counts per record.
  Replacement uses the same join outside suppressed bulk maintenance.
- Why tests missed it: previous queue fixtures followed the text with an element,
  separating the new run from the old right text. Text-only and comment/text fragments
  expose the missing subtraction.
- Regression: `SubtreeImportPositionCountTest#aJoinedBoundaryTextIsCountedOnce` checks
  hand-counted totals and CountOracle for all three positions, both hash kinds,
  thresholds 0 and 2, in the writer and committed reader. The generated
  `fragmentHistoriesKeepCountsExact` checks descendant and child counts after three
  insertions and in every revision. Its event queues deliberately omit START_DOCUMENT;
  JAPI-318 still ends their consumption at the first element. Adjacent fixture texts
  normalize into one run before insertion, as required by the XML model.
- Verification command: `./gradlew --no-daemon :sirix-core:test --tests
  io.sirix.access.trx.node.SubtreeImportPositionCountTest`.
- Evidence: the focused class passed after the repair, including 48 generated histories
  (144 insertions, 11 following-text joins; seed `1447111329129257871`). A temporary
  Gradle init script restricted the test task dependencies to test compilation, excluding
  unrelated startup/allocation suites. The failing-before run and mutation validation
  remain with their dedicated pipeline gates.
- Lesson: [fragment](../lessons.d/xml-boundary-text-counts.md), collected into
  [LESSONS.md](../LESSONS.md).
