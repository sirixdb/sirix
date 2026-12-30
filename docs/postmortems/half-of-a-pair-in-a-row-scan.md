# Bug: a scan of rows compared a question mark instead of half of a surrogate pair

- Fix / issue: the commit that adds this file. The fault was never on main.
- Symptom: over a store of row pages `count(for $u in ... where $u.url lt "\uD800" return $u)` gave 1,765 of 1,777
  records, and all of them match. `where $u.t eq "\uD800"` matched the text `"?"`.
- Trigger: a comparison of a text field with a constant that has half of a surrogate pair, on a page of rows.
- Root cause: the scan compares the bytes of a stored text with the UTF-8 form of the constant. Half of a pair has no
  UTF-8 form, and `String.getBytes` writes a question mark for it, which is another text with another place in the order.
  The scan over projections has declined such constants from its beginning (`hasLossyStringLiteral`). `RowPredicate` got
  the same bytes and did not ask.
- Why tests missed it: the model test of `RowPredicate` compares with texts that a store can hold. The test with halves of
  pairs, `StringPredicateDifferentialTest`, stands with the projections. It ran on slotted pages as long as only the switch
  of the tests made rows, and failed in the first run with the scans and the choice of the writer together.
- Regression test: `RowPredicateConformanceTest.halfOfASurrogatePairIsNotComparedAsBytes`.
- Lesson: whoever compares bytes instead of texts has to ask first whether the constant has bytes, see
  [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
