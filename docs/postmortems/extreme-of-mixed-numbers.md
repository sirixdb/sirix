# Bug: the extreme of mixed numbers became a double

- Fix / issue: the commit that adds this file.
- Symptom: `max` of `5000000` and `1e0` was `5.0E6`; `max` of `9007199254740993` and `1e0` was another number,
  `9.007199254740992E15`.
- Trigger: a scan of columns folds a field that holds a double and another number.
- Root cause: the fold keeps an extreme for each type and converted all of them to doubles at the end.
- Why tests missed it: they used numbers below one million, whose text is the same as a double.
- Repair: the extreme that wins is returned. If a double and another number with a different text win together, the
  interpreter answers, because the first of them counts.
- Regression test: `ValueRoutesTest`.
- Lesson: a result that is one of the values is returned as it is
  ([lesson](../lessons.d/extreme-of-mixed-numbers.md)).
