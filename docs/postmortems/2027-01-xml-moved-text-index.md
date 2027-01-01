# Bug: a moved text stayed in the CAS index under its former path

- **Fix/issue:** no public issue. Requirement:
  [JAPI-316](../../spec/JAPI-java-api.md#japi-316--a-text-that-joins-its-neighbour-leaves-the-indexes).
- **Symptom:** After `moved` in `<r><t>moved</t><p>left</p></r>` had been moved behind `left`, a CAS index found
  `leftmoved` below `/r/p` and also below `/r/t`. A search over all paths returned the text twice. The document
  itself was right.
- **Trigger:** A text that is moved next to a text below another element, on a resource with a CAS index. Every
  versioning type, with and without hashes.
- **Root cause:** A move takes the values of the subtree out of the indexes, changes the links and enters the values
  under the new path. While it changed the links it joined the two texts with `setValue`, which enters the new value
  into the indexes as well. At that moment the text still had its former parent, so the value went in under the former
  path, and nothing took it out again.
- **Why tests missed it:** The tests of joined texts moved elements away from between two texts; none moved a text. The
  random histories compare each index with one built anew, but only 1 of about 1,900 histories met the case. It was
  found when they ran with 3,000 tries instead of 120.
- **Fix:** A moved text takes the joined value by a step that changes the record and its hash and no index. The move
  enters the value afterwards, as it did before. This is less work than before.
- **Existing resources:** An index keeps such an entry until it is dropped and created again.
- **Regression test:** `XmlMovedTextIndexTest`: four places at which a text joins (failed before) and the same places
  without a join (passed).
- **Lesson:** While a node is out of the indexes, nothing may call an operation that maintains them.
