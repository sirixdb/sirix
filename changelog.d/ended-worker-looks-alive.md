---
section: Fixed
---
- **Closing a database no longer fails by chance.** `close()` could throw "Derived maintainer did not stop;
  sessions remain open" after a few milliseconds although the background worker had ended, and left the
  database open. It now fails only when the worker really did not end within 30 seconds, and can then be
  repeated ([write-up](docs/postmortems/2026-12-29-ended-worker-looks-alive.md)).
