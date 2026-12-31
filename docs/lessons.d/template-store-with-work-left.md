---
kind: row
---
| A test copied a store for each case that had been closed while a background worker still had a revision to do. On a busy machine the worker of the copy did it before the test paused it, and the case had fewer writes than the list of writes it followed. | Bring a store that others are copied from to rest before it is closed, by doing the background work in the thread of the test. When a sweep "was not reached", look first at what the runs that passed did not have to do. | [A sweep lost operations](postmortems/template-store-with-work-left.md) |
