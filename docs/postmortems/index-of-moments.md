# Bug: an index over dates, times or parts of dates gave other nodes than the values

- Fix / issue: the commit that adds this file.
- Symptom: `jn:scan-cas-index($d, 0, xs:date('2019-12-31-10:00'), '==', ())` found none of five dates that are equal to
  the probe, and for `xs:time` a node that is not. With an `xs:gYear` index a search for `2020Z` left out `2020`.
  A dateTime whose moment lies in the year 32768 in UTC could not be stored in an indexed field at all.
- Trigger: a search that compares decoded keys (the whole index or several paths) and a date or time with a timezone; an
  equality search of a part of a date; a year at the end of what the type holds.
- Root cause: the key of a date or time is a moment in UTC and is right. The decoder left out the time of day of a date
  and the day of a time, so that the value it returned was another one. A part of a date is stored as its text, and the
  search for one key missed the other text of an equal value.
- Why tests missed it: they asked an index for one path, where the bytes decide, and compared keys, not decoded values.
- Regression test: `CASMomentDifferentialTest` (eight of its eleven types failed before),
  `CASKeySerializerEdgeCaseTest.Instants.keysAgreeWithTheValues`.
- Lesson: a codec is tested in both directions, with the equality of the language
  ([lesson](../lessons.d/index-of-moments.md)).
