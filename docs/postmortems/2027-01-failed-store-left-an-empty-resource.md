# Bug: a failed store left a resource behind and kept its name

- Fix / issue: [TXN-406](../../spec/TXN-transactions-durability.md#txn-406--a-store-adds-its-resources-complete-or-not-at-all), found while REST-229 was written
- Symptom: `jn:store('db','new','[1')` into an existing database failed, and the database had an empty
  resource `new` afterwards. The same store with correct content was then refused with `SIRIXDBF0006`,
  because the name was taken. `xn:load` and the collection calls left even the part of the document that an
  intermediate commit had already saved, and of several inputs every one before the malformed one.
- Trigger: any failure after the resource was created: malformed content, a failing source, a full disk, or
  a process that ended.
- Root cause: two steps that belong together were two durable operations. The name was claimed by creating
  the resource under it, and the content was committed afterwards. Between the two the resource existed for
  everybody. The failure path closed the session and did not know whether the call had created the resource.
  A new database was removed again on a failure since JAPI-311; a resource in an existing one was not.
- Why tests missed it: the tests of a failed store looked at the error and at the resources that existed
  before. None listed the resources afterwards or repeated the store. The gap had been written into the text
  of REST-229 as the behaviour, and a test confirmed it.
- Regression test: `FailedStoreTest` (33 of 37 cases failed before, all pass), `ResourceCreationTest` (a cold
  open after a power loss at every barrier of a store), `FailedQueryRequestHttpTest.aFailedStoreLeavesNothing`.
- Lesson: see [the lesson](../lessons.d/failed-store-left-a-resource.md).
