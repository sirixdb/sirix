---
kind: row
---
| A page was freed under a reader's guard: the release saw the count at zero, then the retirement mark, and a new guard had been taken in between. A commit could lose index entries that way. | When a count and a mark decide together, either keep both in one word or lock, or read the count again *after* the mark. Search every counted owner for the same order when one is wrong. | [A HOT leaf freed under a guard](postmortems/hot-leaf-freed-under-a-guard.md), `HOTLeafGuardRetireRaceTest` |
