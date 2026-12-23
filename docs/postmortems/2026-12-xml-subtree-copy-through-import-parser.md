# Bug: XML subtree copies lost white space, empty comments and attribute order

- Fix / issue: [#1648](https://github.com/sirixdb/sirix/issues/1648), fixed by the pull request that
  adds this file; found while specifying the valid-time split, whose pieces must be exact copies of
  the original record.
- Symptom: a copied XML subtree differed from its source. Leading and trailing white space of every
  text was trimmed, a text that held only white space was missing, an empty comment was missing, and
  the attributes of an element came back in another order. No error was raised. The copy was
  committed like any other change, so the loss was permanent in the copy; the source was never
  touched. Affected: `copySubtreeAsFirstChild`, `copySubtreeAsLeftSibling`,
  `copySubtreeAsRightSibling`, `replaceNode(XmlNodeReadOnlyTrx)` and, through it,
  `XmlDBNode.replaceWith(Node)`, and the element inserts of the XML `FMSE` import.
- Trigger: copy an element that was written through the update API. `<r>` with the text `"  a  "`
  is copied as `<r>` with `"a"`; with the text `"   "` it is copied without a child.
- Root cause: `XmlNodeTrxImpl.copyNode` had no copy of its own for elements. It serialized the source
  into StAX events (`StAXSerializer`) and gave them to `XmlShredder`, the document importer. An
  import normalizes on purpose: `XmlShredder` trims each run of character data, and
  `AbstractShredder` skips an empty text and an empty comment. The attributes travelled inside a
  `StartElement` event of the JDK, which keeps them in a hash map. An operation that must preserve
  was routed through one that must normalize, and nothing in the code or the specification said that
  the two differ. A copy whose root is a text, comment or processing instruction had its own path and
  was exact.
- Fix: the copy walks the source and inserts each node through the update operations, with namespaces
  and attributes in stored order. It uses neither the serializer nor the importer, so no importer
  rule can reach it, and the importer is unchanged. The walk keeps no state per level.
- Why tests missed it: the sources of the copy tests were imported documents, or values without
  surrounding white space (`oops1`, `foo`), and trimming a trimmed text changes nothing. The tests
  compared chosen values and keys, or only counts; the one test for special characters has a single
  attribute, so it could not see an order. No test compared a copy with its source.
- Regression test: `XmlSubtreeCopyTest` compares every node of a copy for each insert position,
  within one resource and between two, from the head and from an older revision.
  `XmlSubtreeCopyPropertyTest` does it for random trees built through the update API.
  `XmlSubtreeCopyFidelityTest`, taken from #1661, covers the boundary white space of a text, a
  text of white space only and the order of the attributes, and `XmlNodeReplacementCopyTest`
  covers the replacement through the query module's node API. With only `XmlNodeTrxImpl` reverted,
  20 of the 30 core tests and the query test fail; with the fix all pass:

  ```sh
  ./gradlew :sirix-core:test --tests '*XmlSubtreeCopy*' :sirix-query:test --tests '*XmlNodeReplacementCopyTest'
  ```

- Callers checked: none relies on the trimming. The `FMSE` import copies from a resource that an
  import has already trimmed. Moves relink the stored nodes, and a revert re-publishes a revision.
  REST, the CLI and the XML update shredder insert parsed documents and never copy. XQuery's
  `replace node` and `insert node` build their content in Brackit and insert that.
- Lesson: compare a copy with its source over everything the model stores, and build that source with
  the API that can hold what an import cannot. The permanent destination is
  [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/xml-subtree-copy-exact.md).
