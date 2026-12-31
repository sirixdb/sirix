---
kind: row
---
| A rename freed the old name's dictionary key before the path summary had let go of it. A new name with the same hash code took the key, and the old path node answered with the new name: a `ClassCastException`, or a path with split counts in a committed revision. The property test never saw it, because its names all had different hash codes. | Release a reusable key last, after every structure that resolves through it. Give a generator of names, keys or hashes a small alphabet that collides on purpose (`Aa` and `BB`), and remove the last user of one while the other stays. | [Path node under a reused name key](postmortems/path-summary-name-key-reuse.md), `PathSummaryNameReuseTest`, `PathSummaryHistoryPropertyTest`, `CopiedNameKeysPropertyTest` |
