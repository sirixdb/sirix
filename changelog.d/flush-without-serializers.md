---
section: Fixed
---
- **A lost serializer thread no longer blocks a resource for writers.** With `KEEP_OPEN_ASYNC_FLUSH` a thread of
  the serializer pool that died before it took its work left a writer that could be neither rolled back nor closed. The thread
  that writes the flush now encodes every page that no serializer has taken, so the flush succeeds. A serializer that
  stands still inside a page is given up after `sirix.asyncFlush.stallTimeoutMillis`, and the writer can be closed as soon
  as it has left ([write-up](docs/postmortems/flush-waits-for-a-lost-serializer.md)).
- **A background flush whose writing thread is lost before it starts no longer fails after two minutes.** The call that waits for the
  flush writes it itself ([write-up](docs/postmortems/flush-writer-lost-before-its-start.md)).
- **A writer no longer fails because other writers hold every place for a background flush.** If no thread works on the flushes that hold
  the places, the writer writes its own flush without one ([write-up](docs/postmortems/flush-places-held-by-idle-writers.md)).
