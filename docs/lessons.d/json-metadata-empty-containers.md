---
kind: row
---
| A metadata read wrote `[{}]` for an empty object and `[{]` when the node limit cut an object's first member: the opening brackets were written before it was known whether a member follows. | Decide whether a child follows, every limit included, before writing the opening bracket. Test a serializer over the product of its parameters: parse each answer and compare it with one derived from the stored document. Do not widen a schema or a generator to accept a fault. | [JSON metadata empty containers](postmortems/json-metadata-empty-containers.md), `JsonReadTableTest`, `JsonReadPropertyTest` |
