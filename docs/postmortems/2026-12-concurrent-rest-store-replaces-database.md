# Bug: concurrent REST stores into a missing database replaced each other's database

- Fix / issue: follow-up to [#1384](https://github.com/sirixdb/sirix/issues/1384) and finding R1 of
  the review of [#1341](https://github.com/sirixdb/sirix/pull/1341).
- Symptom: two REST queries that called `jn:store`, `jn:load`, `xn:store` or `xn:load` on the same
  missing database could lose a resource. The second caller deleted the database the first had just
  created, with everything in it, and kept only its own resource. A caller without DELETE got 403
  instead of adding its resource.
- Trigger: the second request looks the database up before the first has created it, and creates it
  afterwards. A name that both callers use replaced the first caller's content instead of being
  refused with `SIRIXDBF0006`.
- Root cause: the store functions look the database up again while holding the exclusive database
  hold, so a database created meanwhile is seen (#1384). They take that hold on
  `store.databaseDirectory(name)` and skip it when the answer is `null`, the default of that
  interface method. `JsonSessionDBStore` and `XmlSessionDBStore` wrap the library store with Kotlin
  `by` delegation, which forwards abstract members only. The default answered `null`, the hold was
  skipped, and the call went on to the store's `create`, which removes an existing database first.
- Why tests missed it: `aDatabaseCreatedByARacingCallerIsKept` runs the race on the library stores.
  The REST suites covered permissions and existing databases, but no two callers at once.
- Regression tests, run as
  `./gradlew :sirix-rest-api:offlineTest --tests '*ConcurrentStoreIntoMissingDatabase*'
  --tests '*SessionStoreDelegationTest'`:
  - `ConcurrentStoreIntoMissingDatabaseTest` parks a request after it found the database missing,
    creates the database, and lets the request finish. It covers both functions, both document
    models, and callers with and without DELETE.
  - `ConcurrentStoreIntoMissingDatabaseProperty` does this with two to five requests and random
    names: each name holds what exactly one caller stored, and the others are refused.
  - All 17 cases fail without the fix. With DELETE, the first resource is gone; without it, the
    call answers `Forbidden`.
  - `SessionStoreDelegationTest` invokes every default method of the store interface on the session
    store and compares the wrapped store's invocation record with the call it expects, so it fails
    both for a default method left unforwarded and for an override that answers without asking the
    wrapped store.
- Lesson: see [Lessons](../LESSONS.md). Test a concurrency contract through every store production
  calls use, and forward default methods explicitly in a `by` decorator.
