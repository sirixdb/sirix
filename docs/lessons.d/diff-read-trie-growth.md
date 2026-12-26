---
kind: row
---
| The diff read fell back to a full comparison whenever the document trie had grown, and read every removed record. The fixtures asserted one trie height as a precondition, so the fallback was documented but never measured. | A precondition that a fixture asserts is a case without a test: add the case that breaks it, with a work budget and a control. | [Trie growth](postmortems/diff-read-full-comparison-after-trie-growth.md), `DiffReadTrieHeightWorkBudgetTest` |
