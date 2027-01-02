# Bug: the copy of an element counted its attributes in a page that was given back

- Fix / issue: FMT-272, rule 8; found by the planted faults for the rows of XML, before any release. Branch of the row form for XML only; `main` has no such copies.
- Symptom: a node that a read transaction got from `getRecord` for an element in a row page could answer `getAttributeCount` and
  `getNamespaceCount` out of memory that belonged to another page by then: with an `ArrayIndexOutOfBoundsException`, or with the number of another
  element if the bytes led to one. The specification wants the refusal that the page was given back. Nothing wrong was stored: a write transaction
  reads all of a record at once, while it holds the page.
- Trigger: another thread gives the page back, as the eviction of the cache does, after the copy has found it open and before it has read the place of the
  shape entry. The reader has to have gone to another page, because it holds the one it stands on.
- Root cause: a copy does not hold its page, so each question has to look whether the page is open before it reads and again after it. All methods of
  `RowPage` for copies do both but `attributesOfCopy` and `namespacesOfCopy`, which were written as short forms of `addKeysOfCopy`. They looked first,
  in `entryAt`, and not last, and did not translate what a read of foreign memory throws.
- Why tests missed it: `RowCopyConformanceTest` gives the page back at each read of each question, for JSON. The test class for XML was written after
  it and took over the question "before", not the question "while". The random histories have one thread for each store.
- Regression test: `XmlRowCopyConformanceTest.aCopySaysThatItsPageWasGivenBackWhileItWasRead`. It failed with "ELEMENT 1, getAttributeCount, given back at
  read 1" before the change, for the page with its old bytes (an answer without a refusal) and for other bytes (the exception above), and passes after it.
- Lesson: [a second user of a protocol gets the tests of the first](../lessons.d/xml-row-copy-key-counts.md).
