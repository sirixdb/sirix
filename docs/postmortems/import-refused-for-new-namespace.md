# Bug: an import was refused because an element changed its namespace

- Fix / issue: [JAPI-310](../../spec/JAPI-java-api.md#japi-310--an-import-ends-and-holds-exactly-the-imported-document)
- Symptom: the import of `<l><p xmlns="urn:2" id="1">a</p></l>` over `<l><p xmlns="urn:1" id="1">a</p></l>`, matched by
  the attribute `id`, failed with an `XmlNameConflictException`. Both documents are valid. Nothing was stored.
- Trigger: an element that the id attribute matches, whose prefix, or an attribute's prefix on it, belongs to another
  namespace than before. Without an id attribute such elements are not matched and the import is right.
- Root cause: an edit script changes the name of an element, its declarations and its attributes one after the other.
  `setName` refuses a prefix that another name on the element binds to another namespace. That check is right for a
  rename that a caller asks for. It is wrong between two steps of a script, where names of both documents stand on one
  element. The check and the scripts that match by an id came from two branches; each was right by itself.
- Why tests missed it: the property test for imports finds it, and did so in the first run on the merged code. Each of
  the two branches had passed without the other.
- Fix: the check waits while an edit script runs, as the rule of one root element does. Another order of the steps is no
  repair: an element and its attribute may exchange their prefixes, and then each first step is a conflict. To
  remove an attribute and insert it again would avoid the conflict, but it would change the node key.
- Regression test: `ImportConformanceTest.anImportStoresNamesThatAreBoundAnew` (7 of its 9 examples failed),
  `ImportExactnessPropertyTest`, `ImportIndexPropertyTest`.
- Follow-up: the first repair let the check wait, but nothing made it up when the script ended. An import whose source
  was written name by name through the API, with `<m:p xmlns:m="urn:1">` and an element `m:p` of `urn:2`, stored it.
  The writer now notes the elements that a script names and checks them at the end; a contradiction fails the import and
  leaves the transaction rollback-only. An element that the script does not touch is not read. Regression test:
  `XmlNamesOfAnImportTest` (10 of its 11 cases failed). The random documents of `XmlModel` had such elements themselves
  and have none now.
- Second follow-up: the check compared the namespace of the element with that of its declaration as they are read. An
  element without a namespace has no URI at all (`null`), its declaration `xmlns=""` an empty one. So an import failed
  with "Prefix conflicts with the owning element" as soon as the new document had `xmlns=""` on an element that the
  script named, and so did a rename of a declaration to `xmlns=""` on such an element. Both mean the same now. Regression
  tests: `ImportConformanceTest.anImportStoresNamesThatAreBoundAnew` (three examples) and
  `XmlStartTagNamesTest`, whose model of a start tag had every declaration but this one; `XmlContentPropertyTest` found
  it on the joined branches.
- Lesson: see the fragment `import-refused-for-new-namespace.md` in [lessons.d](../lessons.d/README.md).
