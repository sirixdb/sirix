---
kind: row
---
| A cache sweep raised the generation under a lock and removed the pages after it. An admission with the new generation copied a page the sweep had not reached yet, and the old entries came back. | A generation keeps out work that began before it. Work that begins after it and *copies* old state needs the removal under the same lock. | [The sweep that kept old entries](postmortems/mini-page-sweep-kept-old-entries.md), `HOTMiniPageSweepRaceTest` |
