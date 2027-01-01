# Bug: two implicit timezones in one query

- Fix / issue: the commit that adds this file.
- Symptom: on a machine in India `adjust-time-to-timezone(xs:time('12:00:00'))` was `12:00:00+05:30`, which is not equal
  to `xs:time('12:00:00')`, and `implicit-timezone()` was `PT5H30M`, although comparisons and indexes read a value without
  a timezone in UTC.
- Trigger: a machine whose timezone is not UTC.
- Root cause: `SirixQueryContext` took the offset of the machine; the comparisons of the engine and the keys of an index
  do not know the context and take UTC.
- Why tests missed it: a test fixed the offset of the machine as the requirement, and the build machines are in UTC.
- Regression test: `SirixQueryContextTimeTest.theImplicitTimezoneIsUtcOnEveryMachine`.
- Lesson: test dates and times with a default timezone that is not UTC
  ([lesson](../lessons.d/implicit-timezone.md)).
