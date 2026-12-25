---
kind: row
---
| The computed diff reported a node whose value had changed as moved when the node before it had moved away, and the replay property did not notice: its check for needless moves compared names and values too. | Identify a node by its key alone. Let a check for a needless operation compare only what that operation is about, and let a second person write a second oracle without reading the first. | [Changed sibling](postmortems/changed-sibling-behind-a-moved-node.md), `JsonDiffChangedSiblingTest`, `JsonDiffReplay` |
