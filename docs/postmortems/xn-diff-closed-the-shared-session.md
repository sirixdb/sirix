# Bug: `xn:diff` closed the session it shared with the rest of the query context

- Fix / issue: #1617, QRY-902; found while [failed shell queries](shell-query-failure-recovery.md) were examined.
- Symptom: `xn:doc('db','r',1)`, then `xn:diff('db','r',1,2)`, then `xn:doc('db','r',1)` again in one
  query context fails with `Transaction is already closed.` No error is involved before that. A writer
  open during the diff could not commit either.
- Trigger: any document of the resource that the collection had cached: a fixed revision or a
  point in time. A document without a revision is opened anew each time and hid the defect.
- Root cause: `Diff.execute` took the session from the document and held it in a try-with-resources
  block. `Database.beginResourceSession` hands out one session per resource, so the block closed the
  session of the collection's cache, of other queries on the store and of a writer. The call that
  looked like cleanup was the only thing that released the reader of the function's own document
  lookup, so removing it alone would have leaked one reader per diff.
- Why tests missed it: every diff test read documents after the diff, never the same one before it, so
  each read opened a new session. `DiffShellLifecycleTest` runs two diffs in one query and passes,
  because each diff looks its document up anew.
- Fix: the function borrows the session from the database and opens no document. Whether the resource
  holds one at the revision the query reads is the store's resolver's answer (QRY-801). Closing the
  document's transaction instead would have repeated the mistake: `ThreadSafeXmlReadOnlyTrx.close`
  also closes the transactions other threads share for that revision.
- Regression test: `XmlDiffSessionTest`, 5 of its 6 cases fail before the fix. It reads each kind of
  cached document before and after two diffs, counts the open transactions after 20 diffs and after
  refused ones, and commits a writer that was open during a diff.
- Lesson: close what you opened, and nothing you were handed. See [LESSONS.md](../LESSONS.md).
