# Bug: an XML import put its nodes below the place it was asked for, and could drop the first one

- Fix / issue: found by the mutation lane of the storage base. A mutant of the condition that skipped one
  event at the start of `XmlNodeTrxImpl.insertSubtree` survived.
- Symptom: importing `<!--c--><x/>` as the right or left sibling of `<m/>` gave `<m><!--c--><x/></m>`: the
  comment became the first child of `m` and `x` followed it there. `replaceNode(XMLEventReader)` and the REST
  update with `asRightSibling` or `asLeftSibling` did the same. With node hashes the hashes of the ancestors
  were wrong as well. A reader that already stood on the comment lost it without an error.
- Trigger: an XML text with a comment or a processing instruction before its root element (a licence header, a
  stylesheet instruction), imported beside a node.
- Root cause: `AbstractShredder` applied the requested position to elements only. A comment, an instruction or
  a text at the start of an import had one case, "first child". And `insertSubtree` skipped any first event that
  is no element, where only the document start was meant; the shredder ignores that one anyway.
- Why tests missed it: it was known. `SubtreeImportPositionCountTest` said that such an import lands below the
  anchor, left the hashes out for that reason and asserted counts "wherever it was placed", and the import
  had a second counting walk that followed the nodes to the wrong place. No issue, no gap in the
  specification and no failing test said that the place itself is wrong.
- Fix: the first node of an import takes the requested position, whatever its kind. The skipped event and the
  second counting walk are gone, and the cursor ends on the root element, as the API says.
- Not changed: JAPI-303 names the import rules for white space and empty comments; they stay.
- Regression test: `XmlImportPositionTest`; `SubtreeImportPositionCountTest` covers node hashes too.
- Lesson: see the fragment `xml-import-sibling-placement.md` in [lessons.d](../lessons.d/README.md).
