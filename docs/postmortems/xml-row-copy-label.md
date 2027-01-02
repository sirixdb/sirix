# Bug: the label of a copy was read without an end from a page that was given back

- Fix / issue: FMT-272, rule 8; found by the planted faults for the rows of XML, before any release. Branch of the row form for XML only; `main` has no such copies.
- Symptom: `getDeweyID` of a node that a read transaction got from `getRecord` could run forever, or take up to 2 GB of memory for an array, where it
  has to say that the page was given back. Only for a resource with labels. Nothing wrong was stored: a write transaction reads all of a record at once, while it holds the page.
- Trigger: another thread gives the page back, as the eviction of the cache does, and another page takes its memory, while the copy reads its label. The reader has to have gone to
  another page, because it holds the one it stands on.
- Root cause: `RowPage.label` goes from the step of a record to that of its parent until there is none. In a page each parent stands in front of its child, so that ends. In other memory a
  step can lead to itself. The check whether the page is still open came behind the loop, where it was never reached. The length of the label comes out of the page too, and the array was made before the check.
  `textAt` has the check before its array; `label` was written for readers that hold their page, and was then used for copies as it was.
- Why tests missed it: the tests give a page back at the places where the page counts its reads, and the steps of a label were not counted. So the page was always given back before the first
  step or behind the last one. The planted fault that removes the check in front of the whole read was found by no test, and the reason why led here.
- Regression tests: `XmlRowCopyConformanceTest.aCopySaysThatItsPageWasGivenBackWhileItWasRead` failed with "ELEMENT 1, getDeweyID, given back at read 2" after 100,000 reads once the steps were counted;
  `XmlRowCopyConformanceTest.aLabelThatIsGivenBackWhileItWasReadMakesNoArrayOfAnyLength` failed for an array of 2^30 bytes. Both pass with the two checks.
- Lesson: [what ends a loop has to be checked inside it](../lessons.d/xml-row-copy-label.md).
