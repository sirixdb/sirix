---
section: Fixed
---
- **A missing `If-Match` on a hashed resource now answers 400, not 500.** A JSON or XML update
  or delete of a non-root node on a resource that stores node hashes and carries neither `If-Match`
  nor the legacy `ETag` header failed with `500 Internal server error`, although the OpenAPI schema documents
  400. The failure now has its own exception type that the failure handler maps to 400 with the
  error object, and nothing is committed; other `IllegalStateException`s stay 500
  (REST-218, retired in [spec/RETIRED.md](spec/RETIRED.md)). Superseded in the same release by
  the revision token: `If-Match` is optional on such a resource unless it sets
  `requirePreconditions`, where a missing one answers 428.
