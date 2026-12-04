# Bug: Diff metadata allocates three copies of the response body

- Fix / issue: [REST-309](../../spec/REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read), [SRV-2](https://github.com/sirixdb/sirix/issues/1517).
- Symptom: serializing one more unchanged collapsed array increased worker allocations by
  roughly 960 bytes, about three times the extra output, on both storage backends.
- Trigger: compare recorded diff reads of `[0,[7]]` and `[0,[7],[7]]` after changing the
  leading value to 1. The independent allocation test permits only the extra output bytes.
- Root cause: the UTF-8 serializer flushed into a growing ByteArrayOutputStream, then
  `toByteArray()` cloned its entire content, then construction of the HTTP Buffer copied the
  body again. All three arrays grew with the additional record; no tree-node allocation was
  required to violate the allocation invariant.
- Why tests missed it: previous correctness and traversal-budget cases counted reads and records,
  not bytes allocated by the worker constructing the HTTP response.
- Regression test: `DiffReadWorkBudgetTest.additionalCollapsedChildCostsOnlyItsOutput` in
  `offlineTest`, both FILE_CHANNEL and MEMORY_MAPPED. Both failed before the change; both passed
  after writing UTF-8 chunks directly into the response Buffer. With fixed diff scratch chunk
  capacity, ordinary warm samples for the two record counts now allocate the same number of bytes
  (within small fixed request overhead); the ordinary read buffer policy is unchanged.
- Lesson: a streaming writer does not make its downstream pipeline allocation-free. Audit every
  complete-body materialization, including byte-to-HTTP buffer conversion. Pin the marginal
  output-record cost on the real request path.
