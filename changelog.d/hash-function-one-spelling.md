---
section: Removed
---
- **Other spellings of the node hash function in resource settings.** The member `hashFunction` must be exactly
  `XX3`, which every 1.0 writer emits. Before, any text that contains `xx3` was read as the same function. Every other
  text is refused by name, and the file stays as it is (CONF-102).
