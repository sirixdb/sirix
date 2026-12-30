# Bug: a reader opened late puts a removed database back

- Fix / issue: seen once in CI, [run 52470701377](https://github.com/sirixdb/sirix/actions/runs/52470701377);
  [TXN-206](../../spec/TXN-transactions-durability.md#txn-206--a-closed-resource-opens-and-creates-nothing),
  [TXN-617](../../spec/TXN-transactions-durability.md#txn-617--creating-a-database-says-why-it-failed).
- Symptom: a store that replaced an existing database failed with `Could not create document with name bt`,
  without a cause. The old database was removed and the new one was not there. The same leftover blocks
  the name after a removal somebody asked for, of a database or of a resource.
- Trigger: a query walks a long array, which starts read-ahead threads. The store is closed and the
  database removed while one of these threads has not yet opened its reader.
- Root cause: two broken assumptions that need each other.
  - Read-ahead is not waited for when a scan ends, on purpose. A worker opens its own transaction, and
    `AbstractResourceSession.beginStorageEngineReader` does not ask whether the session is closed.
  - `createReader` of both file storages did not ask whether the storage was closed, and it created a
    missing data file together with its directories. So a *reader* wrote
    `bt/resources/contracts/data/sirix.data` into a database that no longer existed. The next creation
    found a directory with contents and answered `false`.
  - `createJsonDatabase` answered `false` for every I/O failure too, and the store turned both into one
    message. Nobody could see which of them had happened. A store also took a failure to *look at* an
    existing database for "it exists" and removed it.
  - Found while proving the repair: a creation made an *empty* `dbsetting.obj` first and replaced it by the
    finished one later. A crash in between left files that pass for a database, but opening and removing
    both failed on the empty settings, so the name was stuck.
- Fix: a closed storage refuses a reader, decided under the lock that `close` takes. A close that has
  returned is therefore final. Creating a database raises an I/O failure with its path and cause, and
  `false` means only that the directory is taken; a store names what it found there. The settings file
  appears complete and last. The loss itself
  needed no late reader: any failed creation, unreadable input or crash after the removal had the same
  end. So a store no longer replaces a database at all
  ([JAPI-311](../../spec/JAPI-java-api.md#japi-311--a-store-creates-only-a-database-that-is-not-there)).
- Why tests missed it: the window is the moment between the removal and the next creation. No test
  removed a database while a reader was on its way to the storage.
- Regression test: `LateReaderAfterRemovalTest` holds a reader at the storage until the removal is done.
  On the code before, it fails with "the late reader put the directory of the removed database back", for
  both storages, and for a removed resource. `DatabaseCreationFailureTest` and
  `StoreCreationFailureTest` cover the reason and the untouched old database, `TakenDatabaseNameTest`
  and `TakenShredderTargetTest` the refusal of a taken name.
- Evidence for the CI failure: the failing test method itself, with its read-ahead workers held until the
  directory was gone, failed 5 of 5 times, twice with the message and stack of the CI run. With the
  repair, held in the same way, it passed 5 of 5 times.
- Lesson: see the [lesson fragment](../lessons.d/late-reader-recreates-removed-database.md), for
  collection into [LESSONS.md](../LESSONS.md).
