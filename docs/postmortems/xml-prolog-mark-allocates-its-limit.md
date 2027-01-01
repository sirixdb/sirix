# Bug: a small document from a reader asks for four gigabytes

- Fix / issue: the commit that adds this file; requirement
  [JAPI-320](../../spec/JAPI-java-api.md#japi-320--one-interpretation-of-a-document-type-definition),
  *Work*. The defect was on the branch of that requirement only and was never released.
- Symptom: `OutOfMemoryError` for a document of a few characters, or 4,294,968,416 bytes allocated for
  it where the heap was large enough.
- Trigger: `XmlDocumentReaders.open(new InputSource(new BufferedReader(new StringReader("<p/>"))))`, and
  so a Brackit `DocumentParser` over a `Reader` that a program hands to a store. Files, bytes and strings
  were not affected, and neither were the query functions, REST, MCP and the command line.
- Root cause: `XmlDocumentReaders` marks the start of a document, looks for a declaration and goes back.
  The length of what precedes the root element is not known, so the limit of the mark was the largest
  there is. `BufferedInputStream` grows towards such a limit. `BufferedReader` allocates it at once, at
  the first read behind the mark; the contract of `mark` allows both.
- Why tests missed it: the tests of the stores passed a `Reader`, but the test JVM had a heap of 5 to 12
  GiB, and 4 GiB of short life went unnoticed. The allocation tests counted strings, bytes and files, not
  a `Reader`. The mutation lane runs the same tests with 3 GiB and stopped there.
- Regression test: `XmlDocumentReadersTest.aSourceIsAskedForLittleAtOnce`, `PrologReaderTest` and the two
  sources added to `XmlReaderAllocationBudgetTest`. Before the repair the first test class ended its JVM of
  3 GiB with an `OutOfMemoryError`.
- Lesson: an allocation test names every kind of source its interface takes; a read-ahead limit is an
  amount of memory, never "as much as it needs". See
  [LESSONS](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
