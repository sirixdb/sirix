# Bug: an import that matches by an id attribute never ended, and XML imports lost nodes

- Fix / issue: reported by a user who loaded law texts; fixed by the pull request that adds this file.
- Symptom: `FMSEImport.xmlDataImport(database, document, new QNm("id"))` ran for ever at full load as
  soon as a text below an element with an id was compared. Three paragraphs with ids were enough. The
  property written for the requirement then showed more, without any id:
  - `IllegalStateException: Child should be already inserted!` for ordinary edits,
  - comments, processing instructions and namespace declarations missing or at another place,
  - a changed prefix that was not stored,
  - `FMSEImport` and `JsonFMSEImport` only logged a `SirixException` or an `IOException`, so the caller
    saw a success (found by reading), and left their temporary database behind.
- Trigger: `<l><p id="1">alpha</p>…</l>` imported over a version of itself; for the rest, any random
  pair of documents with comments or instructions.
- Root cause:
  1. `checkIfAncestorIdsMatch` climbs from two nodes to the start and looks for the id of each
     ancestor with `moveToAttributeByName`. That call moves the cursor to the attribute. The parent of
     the attribute is the element it was found on, so the next `moveToParent` returned to the same
     element and the loop started again. The comparison of inner nodes left its cursors on the
     attribute in the same way and then compared an attribute instead of the element.
  2. The edit script was written for elements, texts and attributes. It searched the place of a node by
     walking the siblings of its partner and relied on flags (`inOrder`, `alreadyInserted`) that two
     steps kept separately. Kinds the matching never looked at (comments, instructions, namespaces) had
     no partner and no step for them.
  3. `QNm.equals` leaves the prefix out, and `setName` returned early for equal names.
- Fix: `idOf` reads an id and puts the cursor back (the class went away with [the next repair](import-changes-identity.md)). The edit script is new and is shared by XML and
  JSON (`EditScript`): it reads both trees once into arrays, takes the new nodes in document order, and
  places each child directly behind its left neighbour. That gives the new document for any matching,
  so a poor matching can cost identity, but never content. A longest increasing subsequence of the
  children that stay with their parent is not moved. `setName` compares the prefix as well. The
  importers of the Java API pass every failure on and remove their temporary database.
- Why tests missed it: the only tests with an id compared two documents whose elements were found by
  other means first. The import tests compared fixed pairs of files with elements, attributes and
  texts. No test had a time limit, and none compared an import with the document it was given over
  random trees.
- Neighbours checked:

  | Place | Result |
  | --- | --- |
  | JSON import, matching | has no ids and never climbs from an attribute; not affected |
  | JSON import, script | exact on main in the property; uses the shared script now |
  | `xn:import`, `jn:import`, REST, shell, MCP | call the same two classes and pass no id; they had the lost nodes, not the loop |
  | `WikipediaImport` | calls the same class without an id; as above |
  | Other callers of `moveToAttributeByName` (`XmlDBNode`, `XmlDiffScript`) | do not climb afterwards |

- Decisions taken here, open to the maintainer:
  - An id decides alone: with the same nearest id two texts match, with different ids, or an id on one
    side only, they do not. The other way, to go on with the comparison of the content, costs that a
    text keeps its identity although the element that identifies it was replaced. The matching that
    [the next repair](import-changes-identity.md) brought keeps this for two different ids; an id on
    one side only decides nothing there, because giving ids to a document does not replace its texts.
  - The order of attributes and namespace declarations is not restored when an element is kept,
    because XML gives it no meaning (XML 1.0, section 3.1). To restore it, attributes would have to be
    removed and inserted again and would lose their history.
  - Not repaired: what the XML loader (`XmlShredder`) drops on every load, first load and import alike.
    It trims the white space at both ends of each text, so `<p>see <b>section 5</b> of</p>` is stored as
    `<p>see<b>section 5</b>of</p>`, and it stops at the end of the root element, so comments and
    processing instructions after it are not stored. An import therefore holds the document as a load
    holds it (JAPI-310, clause 2), not byte for byte. For texts with mixed content, such as laws, this
    is a loss. To keep the white space changes what every load stores, and existing tests and stored
    data rest on the trimmed form; it needs a decision of its own.
  - `FMSEImport.xmlDataImport` and `JsonFMSEImport.jsonDataImport` throw in the two cases in which
    they logged. Callers that relied on silence have to catch; the price of the old way is data that is missing unnoticed.
- Regression test: `ImportExactnessPropertyTest`, `ImportConformanceTest`, `XmlPrefixRenameTest`.

  ```sh
  ./gradlew :sirix-core:test --tests '*ImportExactnessPropertyTest' --tests '*ImportConformanceTest'
  ```

- Lesson: a cursor call that finds something also moves. The permanent destination is
  [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/import-with-id-never-ends.md).
