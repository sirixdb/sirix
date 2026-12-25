---
kind: row
---
| Removing a name freed its key in the middle of a probe chain, so a name behind the gap was given a second key. | In open addressing a removal needs a mark, or proof that nothing stands behind it. Test dictionaries with random insertions and removals over names with equal and neighbouring hashes. | [A gap in the name dictionary](postmortems/removed-name-gap.md), `RemovedNameSlotPropertyTest` |
