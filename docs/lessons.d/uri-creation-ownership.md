---
kind: row
---
| URI acquisition ran after an incomplete existence check but before target ownership. | Acquire store-owned inputs only inside the atomic creation and rollback boundary; test refusal using an observable input on an incomplete target. | [URI creation ownership](postmortems/2026-12-29-uri-creation-ownership.md), `UriCreationOwnershipTest` |
