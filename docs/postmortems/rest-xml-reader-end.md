# Bug: XML request fails after a complete document has been read

- Symptom: A valid XML creation or insertion returns HTTP 500 after parsing.
- Trigger: A complete XML document sent to the REST server, including one with a processing instruction after the root.
- Root cause: The document shredder now consumes the prolog, root, epilog and END_DOCUMENT. REST's additional validation assumed the reader was positioned before END_DOCUMENT. Calling nextEvent on an exhausted reader throws NoSuchElementException.
- Why tests missed it: The two changes were developed separately. The existing exact-XML REST tests failed when the branches were combined.
- Regression test: `XmlContentRestTest.aCompleteDocumentWithAnEpilogIsAcceptedAndAnExtraRootIsRefused` checks both creation routes, document content, refusal of a second root and preservation of the stored revision. The merged baseline failed the existing `XmlContentRestTest` with NoSuchElementException.
- Lesson: At a parser handoff, account for the parser's documented final position. Validate any remaining events, including errors raised while reading them. See [LESSONS](../LESSONS.md).
