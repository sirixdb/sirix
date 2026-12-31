---
kind: row
---
| A session closed on one thread freed the pages into which another thread was still writing. The frames went to other transactions, and committed data of other databases was damaged. The lock that orders the two existed, but only self-committing writers had it. | Whoever frees memory first takes the same lock as everyone who writes to it, in every configuration. An "optional" lock for "single-threaded" use has to count the close as a second thread. | [The close beside a writer](postmortems/session-close-beside-a-writer.md), `SessionCloseDuringWriteTest`, `SessionCloseDuringLongChangeTest` |
