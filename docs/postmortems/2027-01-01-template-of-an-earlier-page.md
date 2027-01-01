# Bug: a record could take the offsets of an earlier page

- Fix / issue: no issue; found while the check of record lengths was made cheaper. Requirement:
  [FMT-253](../../spec/FMT-disk-format.md#fmt-253--slot-directory-templates-and-heap).
- Symptom: a record with a template number that its page does not have was decoded without a message, with the offsets that a page
  decoded earlier by the same thread had under that number. Also accepted: a template with more or fewer fields
  than its kind, offsets that do not ascend, and the bit of a left out hash on a kind without a hash.
- Trigger: a page with a wrong template number in it and a right checksum. Only a faulty writer makes one.
- Root cause: the arrays of the decoder are kept between pages, because a decode must not allocate. They were filled for
  the templates a page has, and the number in a record was not compared with that count, so the entries behind it were
  those of an earlier page.
- Why tests missed it: a damaged page was always the first or only page that a test decoded. Then the entry is empty
  and the record fails on another check. Nothing decoded a page with many templates first.
- Regression test: `RecordPageTemplatesConformanceTest`:
  `./gradlew :sirix-core:test --tests '*RecordPageTemplates*'`. `unknownTemplate` reads a page with two templates before
  the one with a wrong number.
- Lesson: see [Lessons](../LESSONS.md). Test reused buffers with a larger input in front of the damaged one.
