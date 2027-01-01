# CI: XML import cleanup and root-diff lookup

- Fix / issue: PR #1744; CI run 53072736264.
- Symptom: the aggregate verdict failed on PIT and Sonar's new-code reliability gate.
- Trigger: Sonar S2095 at the private staging allocations in both XML and JSON imports;
  PIT removed `oldPositions.defaultReturnValue(-1)` in `XmlDiffScript.replaceRootElement`.
- Root cause: Sonar does not follow the cleanup method reference passed to
  `StagedDatabase.release` from `finally`. Both imports already close staging on success and
  failure, while release logs cleanup errors so they cannot hide a committed revision (TXN-307).
  The root-diff lookup's missing-key guard overlaps the inserted/replaced classifications:
  a new document child absent from the old document children cannot be a retained neighbour.
- Resolution: suppress S2095 only at the two allocations, with the cleanup invariant beside
  each. Record the exact surviving PIT identity with its QRY-901 equivalence argument and
  CONV-201 boundary-cost qualification. No import or diff behavior changes.
- Why tests missed it: these are analysis findings, not an observed persistence failure.
  The unchanged tests intentionally cannot distinguish equivalent diff scripts.
- Regression evidence: `XmlDiffScriptTest` compares emitted operations and replays scripts
  against the independently stored target revision, including root replacement and both diff
  directions. `ImportCommitFailureTest` checks the stored revision, released ownership and
  staging cleanup after injected failures; `StagedDatabaseTest` checks cleanup and failure
  preservation. Run them with `:sirix-query:test` and `:sirix-core:test` test filters.
- Lesson: follow cleanup through the shared release boundary before replacing it with
  try-with-resources: a throwing close after publication can conceal success. See the
  accompanying lesson fragment.
