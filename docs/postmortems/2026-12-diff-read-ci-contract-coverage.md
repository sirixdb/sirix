# Bug: diff-read public contracts missing from mutation verification

- Fix / issue: PR #1552, CI fix round; REST-301/302/306/307/309/310 and CONV-202/204.
- Symptom: the completed [PIT run](https://github.com/sirixdb/sirix/actions/runs/47604278066)
  reported 243 undetected changed-line core mutants and 122 REST mutants. Among them,
  incorrect cursor results, missing observer notifications and a broken borrowed-byte
  builder were not detected. Ordinary tests were green.
- Trigger: exercise the new public work/cursor boundary directly, borrow a parked reader
  for UTF-8 serialization, rename a retained member without changing its value, or scope
  an unchanged primitive while another sibling changes.
- Invariant: tracking preserves every reader result, position, Dewey ID and ownership
  transition while reporting the requested work and honoring cancellation. A scoped diff
  classifies names and primitive values from its endpoints and validates its input limits
  before emitting bytes.
- Sibling sites: tracked document-root, parent, first-child, left/right-sibling and key
  movements, successful and unsuccessful; default and explicit work purposes; comparison,
  file-read, file-written, absent-operation and reader-lifetime callbacks; cancellation
  before and during callbacks and during cursor work; borrowed byte output from document,
  member and nested-value positions, compact and pretty; both scope sides and both
  computed/recorded sources; all primitive and container member kinds for renames;
  revision order, scope key, depth, budget, run minimum and both incomplete-range directions.
- Root cause: endpoint conformance tests exercised these helpers indirectly. The cursor
  test in `CoreDiffReadOracleTest` checks the test fixture's counting decorator, rather
  than the production tracked cursor. Existing borrowing tests used the Appendable
  constructor, leaving the new OutputStream factory untested. Value-update tests changed
  names and values together, hiding a missing name comparison, and lacked equal scoped
  decimal values. These are distinct public contracts, not proof supplied by endpoint
  success alone.
- Regression tests: `DiffReadWorkContractTest`, `CoreDiffReadBoundaryTest` and the rename
  and equal-scope cases of `CoreDiffReadPayloadTest`. They use real committed cursors,
  explicit fixture values, the input limits of REST-301/306/307 and the observer's public
  event contract as independent oracles. Missing events, false-success movements,
  lost reader ownership, a null factory result, an ignored rename and a false decimal
  update are plausible wrong behaviors they reject.
- Before/after evidence: compare exact PIT identities in the downloaded complete CI
  core report with `.ci-evidence/focused-pit/report/mutations.xml`. Twenty-one identities
  that were `SURVIVED` or `NO_COVERAGE` are now `KILLED`. The subsequent
  `.ci-evidence/values-pit/report/mutations.xml` also kills the original false-update
  decimal mutant, giving 22 confirmed original failures detected by the new tests.
  These are test-gap regressions: production code is unchanged. Two other executed
  survivors have individual equivalence arguments in `mutation-dispositions.toml`:
  the private masked counter's increment/decrement and the always-successful document-root
  return. No uncovered mutant is dispositioned.
- Verification: 37 core diff-read and public-work tests passed in the focused task;
  the ordinary core diff-read run passed its 32 cases and all attached auxiliary tasks.
  The focused PIT run completed with 278 mutants, 243 killed, 33 survived, one uncovered
  and one timed out. The final values-only rerun completed with 23 mutants, 16 killed,
  six survived and one uncovered. These scoped runs do **not** establish a green full
  mutation check. Reproduction commands and logs are under `.ci-evidence/`; the added
  test associations ensure the ordinary PR lane selects the new public-boundary tests.
  The association consumer validates the file and selects both new suites with no
  unresolved sources. The disposition checker accepts both added identities against
  the original complete CI artifacts; its overall command still fails on the original
  undetected mutants and existing CLI entries whose module is not compiled locally.
- Remaining conflict: `DiffReadValues.changed`'s kind-mismatch return remains uncovered.
  The earlier human fix decision requires retaining this check, while the subsequent
  identity investigation established that valid engine histories cannot retain one key
  across a JSON-kind change. Preserve that decision: a fabricated cursor is not an
  engine regression, and CONV-202 forbids an uncovered-code disposition. Other page,
  display and REST mutants also remain unresolved; this round does not waive them.
- Separate smoke finding: the [smoke artifact](https://github.com/sirixdb/sirix/actions/runs/47604278115/artifacts/15968273865)
  shows Maven Central HTTP 429 responses during Gradle plugin dependency resolution,
  before compilation or native-image execution. This is external to the PR's code;
  no source change or dependency/retry workaround is warranted for that failure.
- Vision check: strengthens the observable correctness of historical reads without
  changing defaults, persisted data, hot-path work or public response behavior.
- Lesson: [exercise public adapters themselves](../lessons.d/diff-read-public-adapter-contracts.md),
  following the [lesson fragment convention](../../changelog.d/README.md).
