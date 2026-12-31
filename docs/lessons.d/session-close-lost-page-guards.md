---
kind: row
---
| A session closed on one thread while another read in it released a guard twice, taking one from an unrelated reader, and left another guard behind for good. | What a second thread may close is given back exactly once: test and set in one step. Whoever stores a resource in a field looks at the close latch afterwards; the close sets the latch before it reads the field. | [The close that lost page guards](postmortems/session-close-lost-page-guards.md), `SessionCloseDuringReadTest` |
