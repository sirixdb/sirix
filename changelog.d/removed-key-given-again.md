---
section: Changed
---
- `JsonNodeTrx.copyNodeWithKey` refuses a key that a committed revision of the target has used. Before, a removed node could come
  back with its key and lost its history by that. Revert to a revision that holds the node, or insert its content as a new node.
