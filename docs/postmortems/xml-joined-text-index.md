# A joined text stayed in the CAS index

- **Fix / issue:** no issue; found by the random histories of
  [JAPI-304](../../spec/JAPI-java-api.md#japi-304--an-xml-document-has-at-most-one-root-element). The
  requirement is [JAPI-316](../../spec/JAPI-java-api.md#japi-316--a-text-that-joins-its-neighbour-leaves-the-indexes).
- **Symptom:** after `<b/>` was removed from `<a>1<b/>2</a>`, a CAS index still answered a search for `2`
  with the key of a text that no longer exists. The path statistics counted that text too.
- **Trigger:** a removal between two texts, on a resource with a CAS index. Every versioning type,
  with and without hashes.
- **Root cause:** the removal joins the two texts. It gave the left one the joined value through
  `setValue`, which updates the indexes, and removed the record of the right one directly at the
  storage writer, which does not. A move joins texts by a real removal of the right one, so it was
  right.
- **Repair:** the right text's value leaves the indexes and the statistics before its record does, by the
  same step a removed text takes. Only a removal that joins two texts does this work.
- **Why tests missed it:** the tests of joined texts look at the document, its counts and hashes; the
  tests of the indexes remove nodes whose neighbours are elements. None compared an index with a new
  build after arbitrary edits.
- **Existing resources:** an index keeps such an entry until it is dropped and created again.
- **Regression test:** `XmlJoinedTextIndexTest` (`REMOVE` failed before);
  `./gradlew :sirix-core:test --tests 'io.sirix.access.node.xml.XmlJoinedTextIndexTest'`.
- **Lesson:** a record that ends as a side effect needs the same bookkeeping as one that is removed by name.
  See [LESSONS](../LESSONS.md).
