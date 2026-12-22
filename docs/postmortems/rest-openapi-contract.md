# Bug: the REST schema described a server that does not exist

- Fix / issue: [#1388](https://github.com/sirixdb/sirix/issues/1388); REST-101, REST-208, REST-218.
- Symptom: `openapi.yaml` promised the literal `null` for a diff of an XML resource, which is refused
  with 400. It did not say that `ETag` writes a node hash in decimal and `metadata.hash` in
  hexadecimal, so a client that sent `metadata.hash` back as `If-Match` got a 400 that did not name
  the expected form. A `1.0.0-beta7` server called itself `1.0.0-alpha22`.
- Trigger: `GET /{database}/{resource}/diff` on an XML resource; a node update or delete with
  `If-Match: <metadata.hash>` on a resource created with `hashType=ROLLING`; `GET /openapi.yaml`.
- Root cause: the schema is written by hand beside the handlers and nothing connected the two. The
  XML refusal replaced the `null` in the handler alone, the release step did not know the version in
  the schema, and the hash refusals named the header but not its form. A hash whose hexadecimal
  digits hold no letter is even a valid decimal number, so it was reported as a stale hash.
- Why tests missed it: tests asserted responses and, separately, parts of the schema. No test held a
  response against the schema. The first run of that check also found that the alternatives of a
  resource read were exclusive although stored JSON can match several, that the metadata forms of an
  empty object (`{}`, `[{}]`) were undocumented, and that `POST /token` sent no `Content-Type`.
- Regression test: `./gradlew :sirix-rest-api:offlineTest --tests '*OpenApi*' --tests '*NodeHashForm*'
  --tests '*XmlDiffRefusalTest' --tests '*MissingNodePreconditionTest' --tests '*TokenJsonObjectBodyTest'`.
  With the production code and schema from before the change 20 of the 35 cases failed; all 35 passed.
  The node-hash half of that set (`*NodeHashForm*`, `MissingNodePreconditionTest`) went with REST-218
  when the revision token replaced the hash precondition; run what is left as
  `./gradlew :sirix-rest-api:offlineTest --tests '*OpenApi*' --tests '*XmlDiffRefusalTest'
  --tests '*TokenJsonObjectBodyTest'`, and the token's own form check as
  `--tests io.sirix.rest.crud.ConditionalWriteGrammarTest`.
- Lesson: validate real responses against the schema in the suites that already receive them, and
  let the build supply every value the build owns
  ([lessons](../LESSONS.md), `docs/lessons.d/rest-openapi-contract.md`).
