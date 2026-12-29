---
section: Fixed
---
- **A failed `jn:import` no longer blocks the resource.** When its commit failed, the write transaction
  stayed open and every later writer was refused until the session was closed. The import rolls back now
  ([write-up](docs/postmortems/failed-import-keeps-the-writer.md)).
