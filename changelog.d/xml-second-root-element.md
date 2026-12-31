---
section: Fixed
---
- **An XML document has at most one root element, whichever call inserts.** `insertElementAsFirstChild`
  on the document node, `insertElementAsLeftSibling` and `insertElementAsRightSibling` beside the root
  element, `moveSubtreeToLeftSibling` and `moveSubtreeToRightSibling`, copies and imports at the first
  place, and `append`, `prepend`, `insertBefore` and `insertAfter` of `XmlDBNode` could store a second
  root element. They now throw `SecondRootElementException`, an
  `IllegalStateException`, and change nothing; the REST server answers 400 with the reason. So does
  `XmlDBCollection.add` or `importResource` under the name of a resource that has a root element. An
  element is accepted at every place of a document that has none, also beside a comment, where an
  import and a copy refused it before
  ([JAPI-304](spec/JAPI-java-api.md#japi-304--an-xml-document-has-at-most-one-root-element),
  [write-up](docs/postmortems/xml-second-root-element.md)).
- **After a rename or a new value, `remove` leaves the cursor where it is documented to be.** It could
  end on another node, for an only child on the document node, and the next insert went there
  ([JAPI-317](spec/JAPI-java-api.md#japi-317--the-cursor-after-an-xml-removal)).
- **A failed call on a stored XML node releases the writer it opened.** After a refusal the writer stayed
  open and the resource could not be written any more. `append` and `prepend` with a node kind work on
  a node of a read transaction.
