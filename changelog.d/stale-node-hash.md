---
section: Fixed
---
- **A stale node hash now identifies the failed `If-Match` precondition.** JSON and XML
  updates and deletes still return 400 without committing a revision. The message
  distinguishes a mismatched hash from a missing header. Superseded in the same release by the
  revision token: a node hash in `If-Match` is a malformed token (400) and a stale token answers
  412 ([REST-204](spec/REST-api.md#rest-204--conditional-write-token-preconditions); the
  retired hash wording is in [spec/RETIRED.md](spec/RETIRED.md)).
