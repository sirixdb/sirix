# Bug: a close reports a whole page as unreadable

- Fix / issue: found by a repeated run while the repairs for 1.0 were joined; the commit that adds this file
- Symptom: `ResourceSession.close()` throws `SirixIOException`: "Page at offset 13872 ... cannot be read: Expected record page 0 of index
  type DOCUMENT but found record page 0 of index type PATH_SUMMARY". The page and every reference to it are whole; the store opens again
  and nothing is lost.
- Trigger: one thread closes a session with uncommitted changes, and the owner of the writer moves its cursor between two changes.
  `SessionCloseDuringLongChangeTest` met it in about one of six runs on a busy machine, on each of the joined branches.
- Root cause: a close that discards changes was a whole rollback. That makes a new storage writer, gives it to the cursor, reads the
  path summary and the names through it and moves the cursor back, all for a transaction that ends in the same call. A move takes no lock,
  so the owner's move read through the same writer at the same time, and both wrote the one key object of the reader: one thread asked for
  a page of the document and compared what it got with the key of the other.
- Why tests missed it: the owner stops at its first refused move, and between the close of the old writer and the hand-over of the new one
  every move is refused. Only a thread that was suspended in that window met the new one. The failure looks like damage, not like a race.
- Repair: a close takes the discarded pages out of the file as before, but the cursor stays on the closed writer, and nothing is read or
  made ready for a next change. A rollback is unchanged.
- Regression test: `SessionCloseDuringMovesTest`: the owner goes on moving until the close has ended. JSON and XML fail before at the first closes and
  pass after.
- Lesson: [A close must not make the object ready again](../lessons.d/close-moves-the-cursor.md)
