---
section: Fixed
---
- **The served `openapi.yaml` describes what the server does.** A diff of an XML resource is
  documented as the 400 it always was, not as a literal `null`. The two encodings of a node hash are
  documented: decimal in the `ETag` response header and on `If-Match`, 16 hexadecimal digits in
  `metadata.hash`. Every 400 for a missing, malformed or stale `If-Match` now states the accepted
  form. `info.version` is the version of the build instead of `1.0.0-alpha22`. `POST /token` sends the
  documented `Content-Type: application/json`. The `withMetaData` schema declares the `all` and
  `false` its own description always named and the server always served. `plan` and `planStage`,
  and the `{"results": …, "plan": …}` body they produce, are documented on the two GET query routes
  that have always honoured them. `POST /` declares the database listing it has always answered for
  an empty `query`. The REST test suites check every response against the schema
  ([REST-101](spec/REST-api.md#rest-101--one-rest-schema-baseline),
  [REST-208](spec/REST-api.md#rest-208--json-only-diff),
  REST-218, retired in [spec/RETIRED.md](spec/RETIRED.md)). The node-hash half is superseded in the
  same release by the revision token: `ETag` and `If-Match` carry `"<incarnation-hex>.<revision>"`
  and `metadata.hash` is no longer read as a precondition in any form.
