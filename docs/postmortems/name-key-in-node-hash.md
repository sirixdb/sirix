# Bug: a rename that no hash and no diff shows

- Fix / issue: case 8 of the [loss search](../../LOSS-SEARCH.md); TXN-909 clauses 7 to 9.
- Symptom: a member, element, attribute, namespace or processing instruction gets another name, the commit succeeds,
  and the stored hashes of the record and of all its ancestors are the ones from before. The hashed diff, the full diff
  and the flat diff between the two revisions report nothing. Whoever copies or synchronises by hash or by diff
  keeps the old name.
- Trigger: two names with the same Java string hash, as "AaBB" and "BBBB". Rename the record from the first one to any
  other name and from there to the second one, in one transaction or in several.
- Root cause: the own hash covered the 32-bit key of the name, and the comparisons of two revisions compared the keys.
  A key identifies a name within one revision only. The entry of a removed name is released (FMT-503), and the next
  name with the same string hash gets its key. A direct rename was right since the new name gets its key before the old
  one is released; with a name in between, the key was free again. In the other direction a name that came back with
  another key changed the hashes of a document that was the same as before.
- Why tests missed it: the tests of renames used names with different string hashes, where the key tells them apart. The
  tests of colliding names checked the dictionary and the path classes within a revision, and never compared two
  revisions. The recomputation that the hash tests use read the same keys as the code.
- Regression test: `NameInNodeHashTest` (80 cases; each fails before) and
  `LossSearchFindingsTest.aNameThatGetsTheKeyOfARemovedOneIsADifference`. The recomputation in `RollingHashOracle`
  now takes the texts of the names from the dictionary and the formula from the specification.
- Lesson: a key that can be given away again identifies something only together with its revision. Whatever is stored for
  comparison with another revision, or compares two, takes the text
  ([lesson](../LESSONS.md), fragment `name-key-in-node-hash`).
