# Bug: Stored query results could not be located in the views

- Symptom: The web GUI's “Show in views” did not highlight stored nodes returned by ordinary queries on the demo.
- Trigger: A JSONiq query returned a stored node and the GUI sent `"nodeIdentity": true`.
- Root cause: The JSON query handler did not read the option. The serializer already knew the node's key and revision, but sent only the revision number, timestamp and value. The value alone could not identify its location or distinguish equal values at different locations.
- Why tests missed it: Existing response tests asserted revision wrappers without an opt-in identity field to compare against `sdb:nodekey`.
- Regression test: `./gradlew :sirix-rest-api:offlineTest --tests 'io.sirix.rest.crud.QueryNodeIdentityTest.storedNodesCarryTheirTransactionIdentity'`. At `6ffd42068` the response lacks `database`, `resource` and `nodeKey`. The test also checks that the original wrapper members keep their values.
- Lesson: Test an opt-in query result field through both response writers, using the query-level identity operation as an independent oracle. See [Lessons](../LESSONS.md) and the [lesson fragment](../lessons.d/rest-query-node-identity.md).
