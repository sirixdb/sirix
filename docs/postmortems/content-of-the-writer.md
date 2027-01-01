# Bug: an item of the writer could not be inserted

- Fix / issue: the commit that adds this file.
- Symptom: with `$d` bound to an object of an open writer, `append json $d into $d.l` failed with "Insert is not allowed
  if current node is not an array-node", `insert json $d.o into $d` stored empty members, and other queries recursed until
  the stack was full.
- Trigger: a program makes an item from a `JsonNodeTrx` and a query inserts it, or something that holds it. Items that a
  query reads belong to a committed revision and were not affected.
- Root cause: a transaction has one cursor. Reading the content moved the cursor that the insertion stood on, and what
  was inserted became part of the content.
- Why tests missed it: no test gave an item of a writer to an update.
- Repair: such content is copied before the update. Only if the target is an item of a writer, too, the inside of the
  content is searched for one, so other updates cost two type checks more.
- Regression test: `JsonUpdatesTest`.
- Lesson: test an update with content from each kind of transaction
  ([lesson](../lessons.d/content-of-the-writer.md)).
