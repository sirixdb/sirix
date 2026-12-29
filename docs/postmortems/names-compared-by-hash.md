# Bug: names compared by their hash

- Fix / issue:
  [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails), clause 4
- Symptom: `getNameCount("BB", ...)` answered for `Aa`. An axis filter for a prefix or a name chose the wrong node or
  threw a `NullPointerException`. An aggregate query over a field that shares its hash with an earlier one read the other
  field. The serializer wrote revision metadata under a prefix that was bound to another namespace.
- Trigger: two names with the same `String.hashCode()`, such as `Aa` and `BB`, `rest` and `sFst`, `id` and `jE`.
- Root cause: the dictionary gives the second of two such names the next free key, and stores both correctly. These
  readers did not ask the dictionary but took the hash for the key.
- Why tests missed it: `HashCollidingNamesTest` covers documents, the path summary and the name index of JSON. The other
  readers had no test with such names.
- Regression test: `CollidingXmlNamesTest`, `XmlRevisionMetadataNamespaceTest`, `CollidingFieldNamesQueryTest`.
- Lesson: see [the lesson](../LESSONS.md). The hash of a name is where the search for its key begins.
