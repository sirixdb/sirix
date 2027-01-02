# Bug: a truncation leaves the running process with lost or stale revisions

- Fix / issue: TXN-404, TXN-705 clause 1; found by `FailedTruncationConformanceTest`, which named the cases as an open
  fault.
- Symptom: `truncateTo` met an ordinary write or truncate error and threw. The next commit of the same process then
  extended the truncated history although the resource still showed the whole one, so revisions 3 and 4 were lost (4 of
  288 cases), or the reissued revision 3 answered with the content that had been truncated away until the process
  ended (24 of 288). After a truncation that succeeded, a path summary, a shared read-only transaction and the answers
  a compile chain had kept could still belong to the removed revision.
- Trigger: a store with four revisions, `truncateTo(2)`, one file operation that is refused, cut short or finds a full
  disk; then a commit of the same writer or of a new one. For the successful case: read revision 3 through two
  handles or one compile chain, truncate, commit other content as revision 3, read again.
- Root cause: the outcome was judged by the kind of the error and not by the point the truncation had reached. Only a
  failed barrier of the beacons left the history in doubt; a beacon write that was cut short did not, although the
  device then held either one. After the beacons the truncation has happened, but a failure of shortening a file threw
  past the steps that make the process forget the removed revisions, and each of these steps stood in front of the
  next. Some memories were on no list: the global path-summary cache, the pool of path-summary readers and the shared read-only transactions of
  another handle, the query executors, and the pages a scan may skip.
- Why tests missed it: the sweep over file operations left out operation 0, the success, and compared contents
  only, through readers that were opened afterwards. Tests of single caches existed for names and projections, each
  written after its own fault.
- Regression test: `FailedTruncationConformanceTest` (undisturbed and every fault at every operation, three next
  writers, JSON and XML), `VectorizedAnswersAfterTruncateTest`.
- Lesson: see [LESSONS.md](../LESSONS.md), "A truncation has three outcomes".
