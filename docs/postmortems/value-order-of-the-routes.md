# Bug: scans and projections ordered zeros and grouped numbers by rules of their own

- Fix / issue: the commit that adds this file; QRY-210.
- Symptom: a vectorized scan and a projection index put -0.0 below 0.0, so that `lt 0` found a stored -0.0 and `eq 0`
  missed it. `min` and `max` of mixed numbers gave a value of another type than the interpreter. Group keys of whole
  doubles and decimals lost their type. A float, a -0.0 or a mixed group key ended in `BIDY0300`, a made-up error.
- Trigger: `ValueOrderPropertyTest`; by hand a -0.0 stored through `setNumberValue`, or `1` beside `1e0` as group keys.
- Root cause: the kernels used `Double.compare`, a total order for sorting, where the language asks for a comparison.
  The grouping named its keys by their numeric space and not by their type. A refusal that a worker thread threw came
  back wrapped, and the caller took it for a failure of the query.
- Why tests missed it: JSON text loses the sign of a zero, so a test of -0.0 stored 0.0. Other tests fixed the error of
  the route as its expected answer.
- Regression test: `ProjectionDoubleAggregateServingTest` (1 of 5 cases failed before), `TypedGroupByDifferentialTest`
  (2 of 129), `FpCmpIntegralRewriteTest` (1 of 5), `ValueOrderPropertyTest`.
- Lesson: the interpreter's answer is the only oracle of a route, and a fixture has to be read back
  ([lesson](../lessons.d/value-order-of-the-routes.md)).
