---
kind: row
---
| A metadata read wrote `[{}]` for the empty object of a member: the opening brackets were written before it was known whether a member follows, and a sweep only checked that the answer parses. | Decide whether a child follows before writing the opening bracket. Test a serializer over the product of its parameters and compare each answer with one derived from the stored document. Do not widen a schema to accept a fault. Give a limit test values beyond 32 bits, and check the indentation of a pretty-printed answer, not only that it parses. | [JSON metadata empty containers](postmortems/json-metadata-empty-containers.md), `JsonReadTableTest`, `JsonReadPropertyTest` |
