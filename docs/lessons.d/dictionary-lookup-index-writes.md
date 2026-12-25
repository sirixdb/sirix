---
kind: row
---
| Every flush of a load copied most of a copy-on-write lookup index for a few hundred new entries. All answers were right, so no suite noticed that half of a store was unreachable copies. | For a structure that is written with copy-on-write, bound the records a transaction leaves in the store per entry it adds, count unreachable ones too, and run the same load with many and with few flushes. Assert the flush counts, and use keys whose hashes are spread evenly. | [Dictionary lookup index](postmortems/dictionary-lookup-index-rewritten-per-flush.md), `GlobalValueDictionaryWriteWorkBudgetTest` |
