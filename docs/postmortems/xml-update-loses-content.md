# Bug: XML content lost or changed between an update and the next read

- Fix / issue: #1686; QRY-908, JAPI-308, JAPI-309.
- Symptom: four ways in stored something else than they were given, or something that no XML document
  can hold.
  1. `insert nodes <a>x<!---->y</a> into …` stored `<a>` without the comment and with two text nodes side
     by side.
  2. `insert nodes attribute {QName('urn:x','p:a')} {''} into …` stored the name without a declaration
     of `p`, so the serialized document was not well-formed, or `p` stood for another namespace. An
     attribute with a namespace and no prefix lost its namespace. An element without a namespace,
     constructed inside one with a default namespace, was in that namespace after the next read.
  3. `insertPIAsFirstChild("t", "a?>b")` was accepted; the serialized document held the instruction
     `<?t a?>` and the text `b?>`. The target `xml` was accepted too.
  4. `createStringReader("<?xml version='1.0' encoding='ISO-8859-1'?><a>é</a>")` delivered `Ã©`.
- Trigger: the calls above on any XML resource with default settings.
- Root cause:
  1. `AbstractShredder.processComment` skipped an empty value. That is a rule of the document import, but
     `SubtreeBuilder`, which stores the content of a query, extends the same class.
  2. `XmlDBNode.setAttribute` and `SubtreeBuilder` passed names on without a look at the bindings in scope.
     The query engine declares the names of constructed elements, but an attribute on its own has no
     element that could carry its declaration.
  3. The check looked for `?>-`, a slip for `?>`, and `setValue` had none.
  4. The method encoded the string as UTF-8 and gave the parser the bytes, which it decoded as the
     declaration said.
- Why tests missed it: copies had a property over random trees (JAPI-303), queries and imports had single
  examples without empty comments. No test read serialized XML back with a parser of another origin and
  compared the nodes, so a document that was not well-formed went unnoticed. The property of `xn:diff`
  had met the first fault and stopped generating empty comments.
- Regression test: `XmlQueryInsertTest`, `XmlQueryInsertPropertyTest`, `XmlWritableContentTest`,
  `XmlRoundTripPropertyTest`, `XmlInsertedFragmentProperty` and, with empty comments again,
  `XmlDiffScriptPropertyTest`. Run `./gradlew :sirix-core:test --tests '*XmlWritableContentTest' --tests
  '*XmlRoundTripPropertyTest' :sirix-query:test --tests '*XmlQueryInsert*' --tests
  '*XmlDiffScriptPropertyTest' :sirix-rest-api:offlineTest --tests '*XmlInsertedFragmentProperty'`. The
  evidence manifest `.github/evidence/xml-content-exact.json` records that they fail before the change.
- Lesson: compare every way in, and the way out, with one plain model of the tree; a generator that leaves
  out a value because it fails hides the fault. See the
  [lesson fragment](../lessons.d/xml-content-exact.md), collected into [LESSONS.md](../LESSONS.md).
