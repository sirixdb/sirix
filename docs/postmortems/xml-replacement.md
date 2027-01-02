# An XML replacement that kept the old text or removed another node

- **Fix / issue:** no issue. [#1679](https://github.com/sirixdb/sirix/pull/1679) had a first version;
  its review found three faults in the replacement, which this design avoids. The requirement is
  [JAPI-314](../../spec/JAPI-java-api.md#japi-314--an-xml-replacement-is-one-change).
- **Symptom:** four ways to a wrong document.
  1. A text replaced by content that starts with a text became both texts. So did a neighbour: between
     `left` and `right`, an element replaced by a comment gave `leftright<!--c-->`.
  2. `XmlDBNode.replaceWith` with a node kind, on a node without a left sibling, put the new node beside
     the parent and removed the node behind the parent.
  3. The same call on an attribute removed the new attribute.
  4. A replacement whose content broke off could be committed: with the old node, a part of the new one,
     or neither.
- **Trigger:** `<r>old</r>` and `replaceWith(TEXT, null, "new")`; `<x><b/><a><old/></a><d/></x>` and
  `replaceWith(ELEMENT, new, null)` on `old`, which removed `d`.
- **Root cause:** there were five ways to replace a node, each a sequence of public inserts and a public
  `remove`. All but one inserted beside the old node first, where a new text joins an old one, and then
  looked for the old node "to the right of the new one", which holds only if the new node is one node
  and stands beside it. `remove` in turn joins the texts around the old node, so a later insert no
  longer has a place between them. No scope told the transaction that the steps belong together.
- **Repair:** one operation, `replaceCurrentNode`. It checks what it can, removes the node, inserts the
  content at the place and joins texts last. Until then the text on the right is kept apart, by its
  key: one comparison where a removal or a text insert looks at that neighbour. The two forms of
  `replaceNode` and the three forms of `replaceWith` only say how the content is inserted.
- **Why tests missed it:** `replaceWith` was tested through update expressions, with neighbours that
  are elements. The tests of the cursor and of the result used different documents, and no test let the
  content fail.
- **Regression test:** `XmlReplacementTest` (14 of 16 cases failed before) and
  `XmlDBNodeReplacementTest`: every kind replaced by every kind between every kind of neighbour,
  compared with a list;
  `./gradlew :sirix-core:test --tests 'io.sirix.access.node.xml.XmlReplacementTest'`.
- **Lesson:** build an edit of several steps from one operation that keeps the place, and do the
  normalization of the result last. See [LESSONS](../LESSONS.md).
