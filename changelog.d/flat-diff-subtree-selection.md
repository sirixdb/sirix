---
section: Fixed
---
- **Flat diff subtree selection.** A `/diff` or `jn:diff` filtered by a start node and a depth now
  includes changes exactly that many levels below the start node, and nothing outside its subtree,
  whether the stored update operations or the computed comparison serves it. A start node that was
  deleted or inserted between the two revisions yields only its own delete or insert.
