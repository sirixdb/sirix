---
kind: row
---
| `jn:diff` asked the collection for a document only to reach the resource session, and dropped the document; each call left its read transaction open until the session closed. | Reach a session through the database, not through a document. When a function opens a reader it does not return, close it in the same scope, and test any reader-opening function by counting the session's open transactions before and after more than one call, refusals included. | [jn:diff open reader](postmortems/2026-12-24-jn-diff-open-reader.md), `DiffReaderReleaseTest` |
