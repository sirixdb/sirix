---
kind: row
---
| A read-ahead thread opened its reader after the database was closed and removed. The reader created the missing data file, so the removed name was taken again and a replacement failed. | Opening for reading creates nothing, and a closed owner refuses under the lock its close takes. Test a removal with a reader held on its way to the storage. | [Late reader](postmortems/2026-12-29-late-reader-recreates-removed-database.md), `LateReaderAfterRemovalTest` |
| `createJsonDatabase` answered `false` for "taken" and for every I/O failure, and a store removed the existing database on either. | A `false` has one documented meaning; everything else is raised with its path and cause. Never delete on an answer that may mean "I could not look". | [Late reader](postmortems/2026-12-29-late-reader-recreates-removed-database.md), `DatabaseCreationFailureTest`, `StoreCreationFailureTest` |
