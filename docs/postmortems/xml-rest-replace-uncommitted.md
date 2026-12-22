# Bug: an XML replace through the REST update route answered 500 and replaced nothing

- Fix / issue: found while implementing the conditional-write token
  ([#1614](https://github.com/sirixdb/sirix/issues/1614)); fixed in the same change.
- Symptom: `POST /{database}/{resource}?nodeId=N` on an XML resource with `insert=replace`, or
  with no `insert` at all, returned `500 Internal server error`. The node was not replaced and no
  revision was committed. The schema documents this request as the replace mode of the XML update.
- Trigger: any XML update in replace mode. The three insert modes were not affected.
- Root cause: the handler ran every mode inside one write transaction and closed it afterwards.
  `insertSubtreeAsFirstChild`, `insertSubtreeAsLeftSibling` and `insertSubtreeAsRightSibling`
  commit by default, so the insert modes left nothing pending. `replaceNode` stages the replacement
  and commits nothing. Closing a write transaction with pending changes fails with
  `SirixUsageException: Must commit/rollback transaction first!`, which the failure mapping answers
  as a server error. The handler treated four operations with two different commit contracts as one.
- Why tests missed it: no test sent an XML update in replace mode over HTTP. The Keycloak-backed
  suite updates with `insert=asFirstChild` only, and the offline suites cover the insert modes.
- Regression test: `ConditionalWriteRouteTest.anInsertionModeIsAcceptedAfterAChangeElsewhereAndRefusedAfterAWriteAtItsPoint`,
  cases `insert=replace` and no `insert`, both hash modes. All four failed with
  `{"statusCode":500,"message":"Internal server error"}` instead of 200 before the fix and pass
  after. Run with `./gradlew :sirix-rest-api:offlineTest --tests io.sirix.rest.crud.ConditionalWriteRouteTest`.
- Lesson: when one handler dispatches to several engine operations, test every mode through the
  route once and assert the committed result; do not assume they share a commit contract
  ([LESSONS](../LESSONS.md)).
