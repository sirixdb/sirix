# Bug: JSON diff requests serialize unrelated work and retain abandoned readers

- Fix / issue: [SRV-7](https://github.com/sirixdb/sirix/issues/1522), REST-310.
- Symptom: a slow flat diff can hold up a second independent request, including across
  resources. Disconnecting its client does not stop the computation. A comparison that exits
  without reaching the normal completion path can retain its readers.
- Trigger: hold one revision comparison at its entry, then request the same pair, a different
  pair of that resource and a pair of another resource. Close the held request's HTTP connection
  before releasing the comparison.
- Root cause: the static monitor on `DiffFactory.invokeJsonDiff` guarded the entire computation;
  the REST handler also used ordered worker dispatch and coalesced identical requests behind a
  shared future. The comparison owned two immutable cursors, but closed them only on its normal
  completion path. Neither the worker nor the cursor traversal received a request cancellation
  token. These mechanisms erroneously coupled independent read-only requests and their lifetimes.
- Why tests missed it: serial diff tests checked the flat response and cursor traversal cost,
  not independent simultaneous progress or the connection's lifetime; the hash skip could
  conceal long-running comparisons on small fixtures.
- Regression test: independent REST-310 `DiffReadConcurrencyTest`. Its held-comparison case
  completes other requests of both forms while one comparison remains held. Its cancellation
  case observes the close event, the remaining record-read budget and released readers; the
  accumulated arm also observes remaining sidecar file reads. The held-comparison case passed
  locally with the feature condition enabled for that selected method. Complete cancellation
  acceptance, including its accumulated arm, depends on the recorded-source prerequisite.
- Lesson: a diff is a read-only request-owned computation. Never guard the comparison with a
  process- or resource-wide monitor or await another request's result; check cancellation on
  bounded cursor steps, including serialization, and release readers on every exit.
