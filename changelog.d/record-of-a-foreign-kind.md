---
section: Fixed
---
- **A move to a document record whose stored kind belongs to another index throws.** It returned
  `false`, so damage to the kind of a record read as an absent node. A kind that does not exist
  already threw ([JAPI-119](spec/JAPI-java-api.md#japi-119--a-cursor-holds-the-page-of-its-record),
  [write-up](docs/postmortems/2026-12-29-record-of-a-foreign-kind.md)).
