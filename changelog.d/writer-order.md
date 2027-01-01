---
section: Fixed
---
- **Queries that change the same resources in opposite orders no longer wait for each other.** A query that
  changes several resources takes their writers in one fixed order, by the ids of database and resource, before
  it applies the first change. Before, two such queries could each hold what the other one needed for up to
  five seconds, and then one of them failed. A query that changes one resource does nothing more than before
  ([QRY-815](spec/QRY-query-execution.md#qry-815--the-updates-of-one-query-take-their-writers-in-one-order),
  [write-up](docs/postmortems/2027-01-opposite-writer-orders.md)).
