---
kind: row
---
| A failed page read was caught where it was read and turned into "no record", so damage looked like missing data, and a traversal that ignored a failed move never ended. | Keep "absent" and "unreadable" apart: catch a read failure only where the answer is then computed exactly another way. Check the result of every cursor move in a loop. Test readers on a store with one flipped bit, and with a page of another kind in the place of the right one. | [Unreadable pages](postmortems/unreadable-page-read-as-absent.md), `UnreadablePageConformanceTest`, `UnreadablePagePropertyTest` |
