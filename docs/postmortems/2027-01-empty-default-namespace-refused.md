# Bug: `xmlns=""` counted as a contradiction to an element without a namespace

- **Fix/issue:** no public issue. Requirement: [JAPI-310](../../spec/JAPI-java-api.md#japi-310--an-import-ends-and-holds-exactly-the-imported-document).
- **Symptom:** A declaration could not be renamed to `xmlns=""` on an element without a prefix and without a
  namespace, nor replaced by it: "Prefix conflicts with the owning element". While the check of all names at
  the end of an import was being added, before any release, every import of a document such as
  `<r><a xmlns=""/></r>` failed in the same way.
- **Trigger:** An element in no namespace that carries `xmlns=""`.
- **Root cause:** A node that has no namespace answers in two ways. An element stores no key for it, so
  `getNamespaceURI()` is `null`; an attribute and a declaration store the key of the empty string, so it is `""`.
  The comparison of two bindings took the two for different namespaces.
- **Why tests missed it:** The model test of renames had no `xmlns=""` among its declarations. The test of the new
  check had nine documents that must be refused and one that must be accepted. The property test that imports
  random documents found it, but runs in the storage lane and was not run before the
  commit.
- **Fix:** The comparison takes a missing namespace for the empty one.
- **Regression test:** `XmlStartTagNamesTest` has `xmlns=""` among its declarations and its new names;
  `XmlNamesOfAnImportTest.anImportTakesEveryNameOfADocument` imports six documents. Both failed before.
- **Lesson:** A new refusal needs as many examples that must pass as examples that must fail. Run every test that
  goes through the changed operation before the commit, whatever lane it is in.
