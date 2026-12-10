# Bug: removed overflow helpers retained mutation dispositions

- Fix / issue: review R1; CONV-201 and CONV-202 disposition maintenance.
- Symptom: the mutation reporter rejects three stale entries regardless of test results.
- Trigger: token-scan validation replaced `framedOverflowPayloadSize` and
  `maxProducibleOverflowPayload`, but their three mutation identities remained in the ledger.
- Root cause: the refactor removed the methods without removing their associated disposition
  records or revisiting a surviving rationale that depended on the deleted size helper.
- Why tests missed it: behavior tests validate overflow reads, while disposition existence is
  checked against compiled methods by the mutation reporter.
- Regression check: run the reporter's `parse_dispositions` and `static_staleness` consumers
  against the actual ledger and compiled `PageKind`. The old ledger must report all three
  missing-method identities; the updated overflow dispositions must name existing methods.
  Compare normalized records to require that only those three entries are removed and only
  the surviving zero-length rationale changes. Existing reporter regression:
  `test_pr_mutation_dispositions.py#test_stale_entries_fail_with_an_actionable_remedy`.
- Verification: passed the focused consumer check. The original ledger produced three
  missing-method diagnoses; all five remaining `PageKind` dispositions target existing methods,
  and every unrelated normalized record is unchanged. Evidence:
  `build/review-overflow-dispositions/result.json`. This checks schema, method existence and
  edit scope; the outer mutation phase owns PIT identity and verdict confirmation.
- Rationale review: traced zero stored length through ordinary/projection reads and codecs
  0, 2 and 3. Run-token validation rejects the consumed-header position; LZ77 rejects a positive
  decoded length at its literal bound and a zero decoded length at the decoder's marker check.
  The surviving rationale now describes these current checks.
- Vision check: keeps mutation evidence auditable without changing production behavior,
  defaults, work budgets or any unrelated disposition.
- Lesson: include associated mutation identities and dependent equivalence arguments when
  removing a method. See the [lesson fragment](../lessons.d/overflow-stale-dispositions.md)
  and [LESSONS.md](../LESSONS.md).
