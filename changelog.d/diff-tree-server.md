---
section: Added
---
- **`GET /{database}/{resource}/diff?format=tree` answers a JSON diff as one tree.** The tree holds
  every child of each changed node, unchanged subtrees as single records with their size, deleted
  nodes at their old position, and exact change counts on every record. It is the diff-annotated
  read in another envelope: same comparison, same sources, same cost. Any other value of `format` is
  now refused with 400 instead of being ignored (REST-312).
