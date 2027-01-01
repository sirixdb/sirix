# Bug: an XML update without a node key acted on a comment

- **Fix/issue:** no public issue. Requirement:
  [REST-223](../../spec/REST-api.md#rest-223--commit-metadata-of-an-update).
- **Symptom:** `POST /{database}/{resource}?insert=replace` with the body `<s/>` was answered 400, "The document already
  has a root element", for the document `<!--c--><r/>`. `insert=asFirstChild` was answered 500. `nodeId=0` did the same.
- **Trigger:** A comment or a processing instruction before the root element.
- **Root cause:** The handler moved to the first child of the document node and took it for the root element. That is
  true only for a document that begins with its root element. The requirement names the root element.
- **Why tests missed it:** All documents of the update tests began with their root element.
- **Fix:** The handler moves on to the root element. A document without one offers its first node, as before.
- **Regression test:** `XmlRootElementUpdateTest.aRequestWithoutANodeActsOnTheRootElement`, 4 of 4 cases failed before.
- **Lesson:** The first child of a document is not its root element. Test every request that finds its node by itself on a
  document with nodes around the root element.
