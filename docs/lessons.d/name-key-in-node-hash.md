---
kind: row
---
| A rename between two names with the same Java string hash changed no stored hash and appeared in no diff, because hashes and comparisons used the key of the name, and the key had gone from the one name to the other. | A key that can be reused identifies something within its revision only. Store or compare the text, or its full hash, for everything that is compared across revisions; and let the test's recomputation read the text, not the key. | [Write-up](postmortems/name-key-in-node-hash.md), `NameInNodeHashTest` |
