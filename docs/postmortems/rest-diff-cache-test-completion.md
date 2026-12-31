# Bug: diff cache assertions raced request completion

- Symptom: the REST PIT baseline failed `enrichedAndCompactDiffsFollowTheLiveTimelineAfterTruncate` before mutation.
- Trigger: an enriched HTTP diff returns its body before the request publishes its cache.
- Root cause: the test treated response receipt as completion of post-response cache publication. It could read a missing cache, or edit/truncate state while publication was still running.
- Why tests missed it: normal runs usually finished publication before the next assertion; PIT instrumentation exposed the ordering assumption.
- Regression test: `./gradlew :sirix-rest-api:offlineTest --tests '*DiffCacheIdentityHttpTest' --tests '*DiffReadRequestTest'` passed all 29 tests. The existing HTTP cache identity suite checks FMT-218 against persisted cache bytes and reissued revision contents. Its shared request helper now awaits the existing request-completion observation before returning, while callers supplying an observation retain ownership of that wait. No sleep or timing threshold is used.
- Related coverage gap: REST-301's whitespace contract was checked for pretty responses only. `selectsOneRevisionAndReportsItsEnvelope` now also checks that the default response is compact for NONE and ROLLING hashes, rejecting an always-pretty response while retaining JSON equality checks.
- Lesson: [fragment](../lessons.d/rest-diff-cache-test-completion.md): response delivery is not completion of deferred request work.

Focused PIT verification of `DiffReadHandler$Request` with `TRUE_RETURNS` and `DiffReadRequestTest` completed successfully: `getPretty` returning true was KILLED by `selectsOneRevisionAndReportsItsEnvelope`. This is a focused check of the reported mutation, not a rerun of the full REST mutation lane.
