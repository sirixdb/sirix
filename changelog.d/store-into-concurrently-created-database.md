---
section: Fixed
---
- **Concurrent REST stores no longer replace each other's database** — when two REST queries called
  `jn:store`, `jn:load`, `xn:store` or `xn:load` on a missing database at the same time, the second
  deleted the database the first had just created if its caller held DELETE, and failed with 403
  otherwise. Every such call now adds its resource, and a name taken meanwhile is refused with
  `SIRIXDBF0006` ([write-up](docs/postmortems/2026-12-concurrent-rest-store-replaces-database.md)).
