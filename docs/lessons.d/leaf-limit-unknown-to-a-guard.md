---
kind: row
---
| A limit made an index split its leaves before the page was full. A guard that decides whether an insert may go below a node still counted the room up to the end of the page, so it let an insert through that then split the leaf where the node has no place for the halves. | A new limit has to reach every question about room, not only the one that splits. Search for the old limit's constant and give each use the new one or a reason. Give the property test of the structure the new limit as an input, with few entries per page. | [Leaf limit unknown to a guard](postmortems/leaf-limit-unknown-to-a-guard.md), `HOTLargeValuePropertyTest`, `HOTStraddlingLastChildTest` |
