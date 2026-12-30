---
section: Changed
---
- **A store no longer replaces a database that exists.** `create` with content, `createFromPaths`,
  `createFromUris`, `createFromJsonStrings` and `createParallel` of `BasicJsonDBStore`, and every
  `create` of `BasicXmlDBStore`, removed an existing database of that name with its whole history
  before they read their input. They now refuse the name with "already exists", as `create(name)`
  always did, and so do the tools `JsonShredder`, `JacksonJsonShredder`, `XmlShredder` and
  `WikipediaImport` for their target. Write `store.drop(name); store.create(name, ...)` to replace a
  database, or `store.lookup(name).add(...)` to add a resource to it. A creation that fails now
  removes what it made, so its name is free again, and it no longer writes into a resource that
  somebody else has put into the new database meanwhile
  ([JAPI-311](spec/JAPI-java-api.md#japi-311--a-store-creates-only-a-database-that-is-not-there)).
