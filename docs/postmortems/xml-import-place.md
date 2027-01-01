# The first comment of an XML import went below its neighbour

- **Fix / issue:** no issue; first repaired in
  [#1679](https://github.com/sirixdb/sirix/pull/1679), taken over from there as
  [JAPI-315](../../spec/JAPI-java-api.md#japi-315--the-content-of-an-xml-import-stands-at-the-asked-place).
- **Symptom:** content that starts with a comment, a processing instruction or a text, inserted beside
  a node, became the first children of that node. `XmlDBNode.append` with a parser put an element
  beside an element without children instead of into it. The calls that take a parser returned another
  node than the first new one.
- **Trigger:** `insertSubtreeAsRightSibling` on `<b/>` with `<!--x--><s/>`, or
  `insertBefore`/`insertAfter` of an `XmlDBNode` with such a parser.
- **Root cause:** only `AbstractShredder.processStartTag` looked at the asked position. The other three
  kinds asked whether a node had been inserted before, and took "none" for "first child". The import
  dropped one event at a sibling position to get past the start of the document, and its count of
  imported nodes had a second walk for the records that had gone to the wrong place.
- **Why tests missed it:** the test of the counts saw the wrong place and described it as given. No
  test compared the document after such an import with the expected one.
- **Regression test:** `SubtreeImportPositionCountTest` and `XmlDBNodeContentPlaceTest`; 17 of 57 and
  8 of 8 cases failed before,
  `./gradlew :sirix-query:test --tests '*XmlDBNodeContentPlaceTest'`.
- **Lesson:** decide the place of the first node in one method that every kind of node goes through.
  See [LESSONS](../LESSONS.md).
