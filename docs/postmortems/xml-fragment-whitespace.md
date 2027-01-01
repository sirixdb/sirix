# Bug: whitespace-only XML fragments disappeared

- Fix / issue: R2 of the XML fidelity review; JAPI-318.
- Symptom: inserting a whitespace-only event reader inside an element stored nothing;
  replacing a child with that reader removed the child without storing its replacement text.
- Trigger: a queue reader with character data `" "`, without `START_DOCUMENT`, passed to
  first-child, left-sibling, right-sibling insertion or reader replacement.
- Root cause: the text-run boundary equated depth zero in the reader with being outside a
  document's root. A fragment starts at depth zero even when its destination is inside an
  element. Both the single-event and accumulated-run paths inherited this incorrect test.
- Repair: suppress whitespace at depth zero only for whole-document readers or a document-node
  destination, determined from the requested insertion position. All fragment callers share this
  boundary; explicit whitespace filtering remains unchanged. No storage format changes.
- Why tests missed it: fragment tests exercised non-whitespace text; document whitespace tests
  did not distinguish document events from fragment events.
- Regression test: `XmlFragmentWhitespaceTest` checks all three insertion positions and reader
  replacement, text-only and element-leading whitespace, split character/CDATA runs, explicit
  filtering, document destinations and whole-document readers. It closes and reopens the database,
  compares both revisions against literal XML parsed independently by SAX, checks removed node
  identity, and rejects adjacent unjoined texts through the stored item sequence. The old guard
  drops the whitespace in the unfiltered fragment cases. Focused command:
  `./gradlew :sirix-core:test --tests io.sirix.service.xml.content.XmlFragmentWhitespaceTest`.
  Content ordering is also checked with text neighbours for all insertion directions. Content scopes
  reuse replacement's separated right boundary and atomic publication guard only when the following
  node is text, then join at completion;
  left-sibling text insertion respects the protected text anchor. Failed protected scopes restore the boundary and become rollback-only only after a mutation;
  unchanged refusals leave the writer usable; unprotected calls retain
  normal failure semantics and automatic commits.
  Query parser calls use the same boundary, including parsers without lifecycle callbacks.
  `XmlContentInsertionTest` checks automatic publication, a forked-JVM crash after the leading
  text, rollback and reuse, all insertion directions, text anchors, and unchanged old revisions.
  `XmlContentBoundaryWorkTest` compares counted page-read overhead for 32 and 128 imported nodes
  against the same unscoped primitive insertions; the overhead must remain constant.
  `XmlDBNodeContentPlaceTest` checks literal spaces through DocumentParser append, prepend,
  insertBefore, insertAfter and replacement after reopening. Whitespace adaptation lives in build,
  rather than only in store and collection callers. Revision-count tests compare protected loads
  with empty-resource, element-boundary and end insertions in both synchronous and asynchronous
  commit modes. Storage-only epochs bound the live intent log on FILE_CHANNEL and MEMORY_MAPPED
  except for KEEP_OPEN_ASYNC_COMMIT; async-flush uses its own storage-epoch threshold. Where these
  storage epochs are unavailable, including asynchronous commits held back by a text boundary,
  retained memory can grow with the content until the scope completes.
- Lesson: [reader scope and insertion scope are independent](../lessons.d/xml-fragment-whitespace.md).
