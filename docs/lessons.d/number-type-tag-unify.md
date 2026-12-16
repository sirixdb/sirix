---
kind: row
---
| Two node classes each kept a private numbering of the same persisted number tags; round trips through each class passed, and a shared page reader decoded one kind with the other's table. | Give every persisted enumeration one definition that all writers and readers reference, and pin it with a test that compares the written byte against a table written by hand, never only a round trip. | [NUMBER_VALUE heap tag table](postmortems/2026-12-06-number-value-heap-tag-table.md), `NumberTypeTagConformanceTest`, `ColumnarPageExtractorTest.numberValueRecordsDecodeWithTheOneTagTable`; strengthens the reader-side rule of the [numeric-tag postmortem](postmortems/2026-12-diff-read-lazy-number-tags.md), which compared representations instead of retiring the second numbering |
