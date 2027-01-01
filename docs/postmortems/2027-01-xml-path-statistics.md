# Bug: the path statistics of an XML resource did not follow its edits

- **Fix/issue:** no public issue. Requirement:
  [JAPI-321](../../spec/JAPI-java-api.md#japi-321--the-statistics-of-an-xml-path-are-about-the-values-it-has).
- **Symptom:** After a move or a rename the values of the nodes were still counted for their former path and not for the
  new one. After a comment was removed, the path of its parent counted one value too few; after the value of a comment
  was changed, that value could be the smallest or largest of the path.
- **Trigger:** An XML resource with path statistics, which are off by default, and one of these edits. Each versioning
  type, since the numbers are wrong before they are stored. No query reads them for XML, so no answer was wrong.
- **Root cause:** Two gaps. Moves and renames adapted the path summary and the indexes, and had no step for the
  statistics; the JSON writer has one since an earlier repair. And each edit decided for itself which kinds of node
  are counted: insertions counted texts and attributes, removals and changes of a value all four kinds with a value.
- **Why tests missed it:** One test compared the statistics of an XML path, after a text joined its neighbour. The random
  histories had no statistics.
- **Fix:** A move and a rename take the values of the subtree off before the path classes change and add them afterwards,
  as for JSON. Removals, changes, moves and renames ask one method which kinds are counted. Without path statistics
  this costs one check per edit.
- **Regression test:** `XmlPathStatisticsTest` (11 of 20 cases failed before); the random histories compare the counts of
  every stored revision with the document.
- **Lesson:** A repair of one document kind is not finished before the other one has been tested for the same fault.
