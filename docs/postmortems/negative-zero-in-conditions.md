# Bug: a scan took -0.0 for less than 0

- Fix / issue: the commit that adds this file.
- Symptom: `where $r.i ne -0.0e0` selected the records whose value is 0, and `where $r.n ge 0` missed a stored `-0.0`.
- Trigger: a scan of columns evaluates the condition.
- Root cause: the scan compares doubles by `Double.compare`, as the query engine did. The engine compares them by
  op:numeric-equal and op:numeric-less-than now, for which both zeros are equal.
- Why tests missed it: no test compares the routes for `-0.0`.
- Repair: values and literals lose the sign of zero when they enter the scan, by one addition and without a branch.
- Regression test: `ValueRoutesTest`.
- Lesson: keep one definition of equality ([lesson](../lessons.d/negative-zero-in-conditions.md)).
