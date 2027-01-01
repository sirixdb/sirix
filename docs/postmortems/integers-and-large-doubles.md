# Bug: integers and large doubles were compared exactly

- Fix / issue: the commit that adds this file.
- Symptom: `count(for $r in $doc[] where $r.n le 9007199254740992e0 return $r)` did not count 9007199254740993.
- Trigger: a literal of type `xs:double` from 2^53 on, and a page whose numbers are stored as integers.
- Root cause: the scan turns the condition into an interval of integers. An integer is converted to a double for the
  comparison, and from 2^53 on several integers have the same one, so the bounds of the interval were wrong. The limit
  in the code was 9·10^18, where the conversion of the literal overflows.
- Why tests missed it: the tests of this range use integer literals, which are compared exactly.
- Repair: from 2^53 on the records are compared one by one.
- Regression test: `ValueRoutesTest`; `ValueRoutesPropertyTest` found it.
- Lesson: name the range in which a translation is exact
  ([lesson](../lessons.d/integers-and-large-doubles.md)).
