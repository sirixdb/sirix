# Bug: every XML commit counted the type name again

- Fix / issue: [FMT-505](../../spec/FMT-disk-format.md#fmt-505--the-type-name-of-an-xml-resource)
- Symptom: a commit that changed one text of an XML document wrote a name page, although no name had changed. The
  count of `xs:untyped` was 2 after the first commit and grew with each commit, in all four name dictionaries.
- Trigger: any write transaction on an XML resource, and every commit after which it went on.
- Root cause: the node factory enters the type name in its constructor by counting one occurrence of it. A factory is
  built for each write transaction and again after each commit and rollback, and it did not ask whether the resource
  had the name already. A count is a record, so four dictionaries changed each time.
- Why tests missed it: the number of pages per commit was tested with JSON, whose factory enters no name. The cost was
  known ([VALUE_PAGE.md](../VALUE_PAGE.md)) and taken for a property of XML. No test asked for the count itself.
- Fix: the factory enters the name only in a dictionary that has never had an entry. The highest key of a dictionary,
  which the name page holds in memory, says so without reading a page.
- Cost, bytes and pages of a commit that changes one text, before and after: see the table of FMT-505.
- Regression test: `XmlTypeNameEntryTest`, `StoredHistoryPowerLossTest.theTypeNameIsEnteredOnceAfterACrashAtAnyWrite`.
  All of them failed before the repair: revision 0 had the count 1, as it has now, and the first commit had 2.
- Lesson: see the fragment `xml-type-name-count.md` in [lessons.d](../lessons.d/README.md).
