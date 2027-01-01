# Bug: the decoder of packed histories accepted an outlier without high bits

- Fix / issue: `RevisionListCodec.putHighBits`; found while reading a mutation report, before any
  release.
- Symptom: a list whose outlier lane names a gap that the common width holds was decoded, although
  FMT-241 puts only gaps of more than w bits there and FMT-242 requires a lookup to refuse what breaks
  the rules. The revisions were right and no writer makes such bytes, so no stored history was affected.
- Trigger: the bytes `02 05 20 01 01 00`: two revisions, one outlier of width 1 whose high bit is 0.
- Root cause: the decoder checked the order and the range of the positions and not the bits above them.
- Why tests missed it: the refusal tests had no case for the words "of more than w bits". The mutant
  that refuses a sum of high bits of 0 survived, which is how it was found.
- Found in the same report: the test for a sum of gaps beyond 32 bits had a list of 33 revisions. Since
  vectors begin at 64, it no longer reached the vector code, whose arithmetic it protects. A
  repetition that ends exactly at revision 2^31 - 1 had no test either. The code was right in both.
- Regression test: `whatIsNoPackedHistoryIsRefused` (two new cases, the first failed before the fix),
  `aWholeBlockBeyondAnIntIsRefused` with 97 revisions, `aRepetitionUpToTheLargestRevisionIsRead` and
  `theNumberOfRevisionsIsBoundedByTheBytes`.
- Lesson: see the fragment `history-outlier-without-high-bits.md` in
  [lessons.d](../lessons.d/README.md).
