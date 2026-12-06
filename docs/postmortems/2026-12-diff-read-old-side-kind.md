# Bug: the diff read decoded the old endpoint with the new node's kind

- Fix / issue: review round 5 of the diff-annotated read; REST-302/304/305.
- Symptom: latent, not reachable today. `DiffReadTree` passed the kind of the node it serialized
  into every old-side read, so had one key ever carried two kinds the read would have emitted
  `"oldType": "OBJECT_NAMED_NUMBER"` beside an `"oldValue"` rendered as a JSON string, thrown
  `IllegalStateException("Current node is no number node.")` for the reverse pair, or reported
  `oldSize` 1 for a container that held several records. No input reaches those states; see
  Reachability.
- Trigger: none over any public interface. The code defect is reached only by comparing two
  revisions in which one node key has different kinds.
- Root cause: `DiffReadValues.changed` guards on `kind != newReader.getKind()`. Its parameter named
  only "kind" did not say which side it meant, and the two callers disagreed:
  `DiffReadPageCandidates` passed `oldReader.getKind()`, which makes the guard meaningful, while
  `DiffReadTree.buildNode` passed the new reader's kind, which makes it trivially false. The same
  new-side kind then selected the old side's container test and value accessor in
  `DiffReadTree` (`oldSize`) and in `DiffReadSerializer.oldSide`'s UPDATED branch. One ambiguous
  parameter, not a mistyped line.
- Reachability, with evidence: JAPI-301 ends a node's identity when its JSON type changes, so a
  forward lineage never gives one key two kinds, and REST-302 clause 4 states that premise. The
  review proposed that `revertTo` breaks it, because `RevisionRootPage`'s copy constructor
  inherits `maxNodeKeyInDocumentIndex`. Executed, that sequence does not reuse the key: inserting
  `"a": 1` (revision 2), reverting to 1 and committing (revision 3), then inserting `"a": "x"`
  (revision 4) yields key 3 for the string, not the number's key 2. The assertion that caught this
  reads `expected: <2> but was: <3>`. Node keys stay monotonic across a revert, so the premise
  holds and the symptoms above are unreachable.
- Why tests missed it: nothing was missing at the behaviour level, because no behaviour differs.
  What was missing was a test of the premise itself: no case asserted that a kind change receives a
  fresh key, so a future change that rewound the key counter would have silently armed this defect.
- Regression test:
  `CoreDiffReadPayloadTest.aRevertIssuesAFreshKeyForAnotherKindAndTheReplacementKeepsItsOldSide`,
  run with `./gradlew :sirix-core:test --tests 'io.sirix.service.json.serialize.CoreDiffReadPayloadTest'`.
  It pins that the reverted insert receives a fresh key and that the resulting `replaced` pair
  reports its old side from the old revision. It does not fail before the kind fix, because no
  reachable input distinguishes the two versions; it fails if the key counter is ever rewound,
  which is the condition that would make the defect reachable.
- Known limitation: were one key ever to carry a container kind on the old side and a primitive on
  the new one, the old children would be `deleted` entries under REST-302 clause 2, yet a record
  whose new kind is a primitive carries a scalar `value` and cannot hold child records. The old
  child count is therefore left out of the comparison rather than counted into entries the format
  would drop. Representing both sides of a kind change needs a specification decision.
- Lesson: name the side in the parameter and read each endpoint with its own kind; test the premise
  a requirement leans on, not only the behaviour it produces. See ../LESSONS.md (fragment
  `docs/lessons.d/diff-read-old-side-kind.md`).
