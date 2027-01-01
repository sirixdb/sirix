# Bug: two queries that named the same resources in opposite orders waited for each other

- Fix / issue: [QRY-815](../../spec/QRY-query-execution.md#qry-815--the-updates-of-one-query-take-their-writers-in-one-order), reported as open when the lost update was repaired
- Symptom: two updating queries over the same two resources stood still for five seconds. Then one of them
  failed with "No read-write transaction available", although nobody else was writing.
- Trigger: overlapping queries that change the same resources and name them in opposite orders.
- Root cause: a writer was taken when the update that needs it was applied, so the order of the query text was
  the order of the locks. The bounded wait ended the circle, which hid it as a slow request. The last attempt of
  a request had an order of its own, by directory, which protected such attempts only from each other.
- Why tests missed it: every test of overlapping queries had both name the resources in the same order, or
  change one resource.
- Regression test: `WriterOrderTest` (`whoWaitsHoldsNothingThatComesLater`, `oppositeOrdersDoNotBlockEachOther`
  failed before) and `WriterOrderOfAttemptTest`.
- Lesson: see [the lesson](../lessons.d/opposite-writer-orders.md).
