# Bug: `POST` of a JSON update answered 500 for a body that is not JSON, and dropped what followed a scalar

- Fix / issue: found by the mutation lane of the REST module, when it ran with Keycloak: `SirixVerticleJsonTest`, "Testing the update of a
  resource", failed without a mutant.
- Symptom: `POST /{database}/{resource}?nodeId=…&insert=…` with the body `foobar`, `[1` or `[2] x` answered 500. With `44 x` or
  `"a" "b"` it answered 200, stored the first value and dropped the rest. Without a body it answered 500.
- Trigger: any update of a JSON resource whose body is not exactly one JSON document.
- Root cause: three places.
  - `JsonShredder.createStringReader` was lenient and read a bare word as a string; `d731ecb18` made it strict, as
    [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails) clause 2 demands. `JsonUpdate`
    uses it, and let its `IOException` go to the failure handler, for which that is a fault of the server.
  - Each scalar was committed by the method that inserted it, before anyone looked at the rest of the body.
  - `AbstractUpdateHandler` took a body for granted (`buffer()!!`).
- Why tests missed it: `aBodyThatIsNotUtf8OrNotJsonIsRefusedOnEveryRoute` sent text that is not JSON to `PUT` only. `SirixVerticleJsonTest` sent it to
  `POST`, demanded the old answer, and had not run since, because it needs Docker.
- Fix: the insert modes no longer commit; the handler looks behind the document first and commits then. After a failed insert it reads the text
  once more to tell a syntax error, which is a 400, from a fault of the store, which stays a 500.
- Cost: one look at the end of the body for each scalar. The second reading happens after a failure only.
- Regression test: `ExactTextRouteTest#anUpdateWhoseBodyIsNotOneJsonDocumentIsRefusedAndChangesNothing`, 14 bodies on 3 insert modes. Before the fix the
  first 13 of them, 39 requests, answered 500 in 33 cases and stored a value in 6; the blank was added with the fix. `SirixVerticleJsonTest` demands the refusal and sends the string with quotes.
- Not repaired: XML has the same faults and no requirement that names them. `PUT` and `POST` of `<a>` answer 500, and of `<a/><b/>` the second
  element is dropped.
- Lesson: see the fragment `post-refuses-a-bare-word.md` in [lessons.d](../lessons.d/README.md).
