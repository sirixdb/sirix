# Bug: a refused XML subtree copy left its read transaction open

- Fix / issue: found by review, no issue;
  [JAPI-303](../../spec/JAPI-java-api.md#japi-303--xml-subtree-copies-are-exact).
- Symptom: `XmlNodeTrx.copySubtreeAsFirstChild`, `copySubtreeAsLeftSibling` and
  `copySubtreeAsRightSibling` with a source cursor on an attribute or a namespace threw
  `IllegalStateException`, correctly, and left one read transaction and its storage reader open on
  the source's resource session, one per refused call, until that session closed. The regression
  test measures 4 open transactions growing to 10 after six refused copies. An embedder that retries
  or probes copies in a long-lived session grows without bound; a closed session reclaimed them.
- Trigger: a writer on any node, a reader moved to an element's attribute (`moveToAttribute(0)`) or
  namespace (`moveToNamespace(0)`), then `writer.copySubtreeAsFirstChild(reader)`.
- Root cause: `XmlNodeTrxImpl.copy` opens its own read transaction on the source's revision so that
  the caller's cursor does not move. The `try`/`finally` that closes it began only after the check
  that the source is a structural node, so the one refusal raised between opening and that `try`
  bypassed the close. The ownership rule - the reader is the copy's own and every exit closes it - was
  implemented for the success and the copy-failure paths only. The sibling-of-root refusal is raised
  inside `copyNode`, within the `try`, and never leaked.
- Why tests missed it: the refusal tests asserted the exception and that nothing was inserted, never
  what the call left open. A per-call resource is invisible in one call, and every test closed its
  session right after, which closed the reader with it.
- Regression test: `XmlSubtreeCopyTest.aCopyLeavesTheSourceSessionsReadersAsItFoundThem`, for each
  insert position: six refused copies (attribute and namespace sources) and one accepted copy leave
  `activeTrxCount()` and `activeStorageEngineReaderCount()` unchanged.
  `./gradlew :sirix-core:test --tests 'io.sirix.access.node.xml.XmlSubtreeCopyTest'`. Before the fix
  all three positions fail with `expected: <4> but was: <10>`.
- Fix: open the `try` directly after the reader is opened. The accepted path runs the same
  statements as before; no allocation or page read is added.
- Siblings examined: the JSON copy (`JsonNodeTrxImpl.copy`) opens its reader the same way, but has no
  refusal between opening it and its `try`, so it is unchanged. `replaceNode(XmlNodeReadOnlyTrx)`
  reaches `copy` only for structural sources. `revertTo` opens no node reader. `FMSE` copies only
  elements.
- Lesson: open the `try` that closes a resource on the line after the resource is opened, before any
  check that can throw; see [LESSONS.md](../LESSONS.md).
