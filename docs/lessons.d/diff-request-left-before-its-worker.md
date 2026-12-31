---
kind: row
---
| A diff handler set its close handler after authentication, so a client that had already left was never noticed and its comparison ran in full; the lock removed from the JSON diff entry point stayed on both XML ones. | A close handler reports only later closes: register it, then ask whether the connection is closed already. When a lock leaves one entry point of a family, check every sibling and hold one of them in a test. | [Diff request left before its worker](postmortems/2026-12-diff-request-left-before-its-worker.md), `DiffEarlyDisconnectTest`, `ConcurrentXmlDiffTest` |
