---
kind: row
---
| Reset left the checksum list from an old record page on the reused instance. | Reset every field tied to page identity or restore history; exercise reuse through serialization and its storable-page validator. | [Reused page write-up](postmortems/reused-page-fragment-checksums.md), `OlderFragmentChecksumsWireTest` |
| A refused projection key write prepared the value root before checking the reservation. | Validate allocator bounds against the current read view before preparing a writable page; test the first write and a later rejected write across commit. | [Unreserved projection value write-up](postmortems/unreserved-projection-value.md), `ValuePageStoreConformanceTest` |
| A refused name, value or duplicate namespace could count as a mutation and publish pending edits. | Validate inputs before the mutation preflight, including checks that read existing state; test both sides of the auto-commit threshold. | [Refused mutation write-up](postmortems/refused-mutation-auto-commit.md), `HalfSurrogatePairTest`, `XmlImportExactnessTest` |
