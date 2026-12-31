# Bug: the corpus inventory was checked against the wrong byte

- Fix / issue: `core: read the form of a key column from its own byte in the corpus check`.
- Symptom: `everyMemberHoldsWhatTheInventorySays` was green while no member of the corpus held five of
  the six forms of a key column. The inventory of FMT-405 named members for all of them. A corpus frozen
  like this would not have noticed a later release that no longer reads these forms, which an array of
  2,500 numbers already stores.
- Trigger: any member. A column of keys is `[length: i32][form: u8][records: u16 BE]`, one of paths
  `[length: i32][0][form: u8][paths: u8]`.
- Root cause: `StoredForms.structuralColumn` read the byte at offset 6, the low byte of the number of
  records, and the path branch read byte 2 of its column, the number of paths. Forms are single bits, so
  nearly every count contained the bits of some form. The two places decoded the layout by hand, and no
  document states it.
- Why tests missed it: the check is one-sided. A form that is seen by mistake and has a row is no
  contradiction, and the rows were filled in from what the scanner reported. No test said which forms a
  member does *not* hold, and nothing outside the scanner had read the same bytes.
- Regression test: `FrozenStoreCorpusConformanceTest.aMemberHoldsNoColumnFormBeyondItsOwn`, which expects
  the exact set that `tools/format-reader` finds. With the old offsets it fails; with the offsets
  corrected and the old rows, `everyMemberHoldsWhatTheInventorySays` reports 11 false statements.
- Lesson: a scanner that proves coverage needs a test for absence, and an oracle that shares no code with
  it ([lessons](../LESSONS.md)).
