---
kind: row
---
| A request-scoped store decorator written with Kotlin `by` did not forward a Java default method, so stores over REST skipped the hold that makes "create only if missing" atomic, and one request deleted the database another had just created. The race was tested on the library store only. | Test a concurrency contract through every store that production calls use, not only the innermost one. In a decorator, override each Java default method explicitly and let a test enumerate them. | [Concurrent REST store write-up](postmortems/2026-12-concurrent-rest-store-replaces-database.md), `ConcurrentStoreIntoMissingDatabaseTest`, `SessionStoreDelegationTest` |
