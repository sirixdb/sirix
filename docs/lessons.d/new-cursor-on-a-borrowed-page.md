---
kind: row
---
| A new cursor stood on a record whose page only its reader held, and the reader lets go of a page on its next read. Every move took a guard; the first record was not reached by a move. | When an object must hold a resource in every state, check the state its constructor leaves it in, before any operation. Hand the resource over together with the reference into it. | [New cursor on a borrowed page](postmortems/2026-12-29-new-cursor-on-a-borrowed-page.md), `CursorPageGuardTest` |
