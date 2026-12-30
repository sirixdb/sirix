# Bug: an XML collection answers with a document of a removed revision

- Fix / issue: found while looking for state that outlives a truncation; requirement
  [QRY-805](../../spec/QRY-query-execution.md#qry-805--a-document-a-collection-keeps-is-the-one-its-selection-names-now).
- Symptom: three selections were answered wrongly for as long as the store stayed open. After
  `truncateTo(1)` and a commit, `xn:doc('c','r',2)` and `xn:open` with an instant answered the removed
  revision 2. An instant after the last commit went on answering the revision that was the last one at
  its first use, although later commits lie before that instant. A document whose reader had been
  closed was answered again and failed with "Transaction is already closed." A new store read
  everything correctly; stored data was not affected.
- Trigger: `getDocument(r, 2)`, `truncateTo(1)`, a commit, `getDocument(r, 2)`. For the instant:
  `getDocument(r, 2100-01-01)`, a commit, `getDocument(r, 2100-01-01)`.
- Root cause: `XmlDBCollectionImpl` kept documents in two maps, by revision number and by instant, and
  dropped them only when the collection closed the resource session. Both keys were taken for the
  identity of a revision. A truncation lets the next commit reuse a number (VER-101), and what an
  instant selects (VER-202) depends on the history at the time of the question.
- Why tests missed it: the tests of the collection commit and read, and none truncates. The tests of
  truncation are in sirix-core, which does not know this cache.
- Regression test: `XmlKeptDocumentTest` and the property `XmlKeptDocumentPropertyTest`:
  `./gradlew :sirix-query:test --tests '*XmlKeptDocument*'`. Failing-before run:
  original [fail-before proof](https://github.com/sirixdb/sirix/pull/1705). On current main, instant resolution, closed-reader rejection and resource-session cache release are already present; the incarnation check is still needed.
- Lesson: neither a revision number nor an instant identifies a revision. State kept across queries is
  keyed by the number and the incarnation id, an instant is resolved at every use, and a change that
  reuses numbers is checked against the caches of every module ([lessons](../LESSONS.md)).
