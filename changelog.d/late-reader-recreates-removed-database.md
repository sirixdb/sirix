---
section: Fixed
---
- **A removed database or resource stays removed.** A query that reads ahead could open a reader after
  the database was closed and removed. That reader put the data file and its directories back, so the
  name was taken again and a store could fail with "Could not create document with name …". A closed
  resource now refuses the reader
  ([TXN-206](spec/TXN-transactions-durability.md#txn-206--a-closed-resource-opens-and-creates-nothing)).
- **Creating a database says why it failed.** `Databases.createJsonDatabase` and `createXmlDatabase`
  return `false` only if the directory already has contents. A filesystem failure, which was also
  answered with `false`, is now a `SirixIOException` with the path and the cause. The stores name what
  takes the path, and no longer remove an existing database because they could not read its directory.
  A crash while a database is created no longer leaves one that can be neither opened nor removed
  ([TXN-617](spec/TXN-transactions-durability.md#txn-617--creating-a-database-says-why-it-failed)).
