# Bug: a stored length could reach into the next record

- Fix / issue: no issue. Findings S1 and S2 of [the last look at the format](../FORMAT_LAST_LOOK.md#should-change).
  Requirements: [FMT-246](../../spec/FMT-disk-format.md#fmt-246--a-length-is-compared-with-the-bytes-that-remain) and
  [FMT-245](../../spec/FMT-disk-format.md#fmt-245--the-head-of-a-record-page).
- Symptom: with a wrong length in a record, a read of its value ended in `NegativeArraySizeException`, allocated up to 2 GiB,
  or gave a value with bytes of the next record at its end and no message. A header that named a wrong heap size was accepted.
- Trigger: a record whose stored length is negative or larger than what remains of the record, in a page whose
  checksum is right. Only a faulty writer makes such a page.
- Root cause: FMT-246 asks for the comparison "in any page" but named the metadata pages only, and only these had
  it. The readers of a record know its page, whose end is far behind the end of the record, so the bounds check of the memory
  did not find the next record either. An XML element kept two half-read lists after a refusal: it set its flag
  "read" first, and the second read gave an empty list.
- Why tests missed it: they damaged lengths of metadata pages, not of records. The corpus and every round trip hold correct lengths only.
- Regression test: `StoredRecordLengthsConformanceTest`, `RecordLengthsInPageConformanceTest`, `StoredLengthConformanceTest`, `PathStatsLengthsConformanceTest`,
  `LargestPathNumberConformanceTest` and two tests of `RecordPageHeadConformanceTest`:
  `./gradlew :sirix-core:test --tests '*RecordLengths*' --tests '*StoredLength*' --tests '*PathStatsLengths*' --tests '*LargestPathNumber*' --tests '*RecordPageHead*'`.
  26 of them fail before the change; in 11 of these nothing was thrown.
- Second fault, found on the way: three property tests of this change never ran. jqwik skips a property that has a
  JUnit annotation such as `@DisplayName`, and the report counts it as skipped and not as failed. They have `@Label` now; a
  scan of all 182 properties found no other.
- Lesson: see [Lessons](../LESSONS.md). The bound of a length is the end of the smallest thing that holds it.
