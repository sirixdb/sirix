---
kind: row
---
| A call that waited for the writer held a lock, a turn or a thread that the call it waited for needed: the session's monitor, the permit itself while only asking for it, the server's event loop, its ordered queue of blocking tasks. | For each blocking wait, list what the waiting call holds, threads included, and what the call it waits for still needs; test each such pair by letting the first wait and requiring the second to finish before the wait may end. | [Waiting writer](postmortems/2026-12-waiting-writer.md), `WriterAdmissionWaitTest`, `WriterPermitOrderPropertyTest`, `WaitingWriteRequestTest` |
