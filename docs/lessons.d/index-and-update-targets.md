---
kind: row
---
| A rewrite replaced a path by an index lookup also where the path was the target of a rename, whose compiler reads the parts of the path and not its value. | Before an expression is replaced, look at what its parent takes from it, and run each kind of statement, updates included, with and without the rewrite. | [Update targets](postmortems/index-and-update-targets.md), `IndexUpdatesPropertyTest` |
