---
section: Added
---
- **A REST route changes or deletes JSON records for a part of their valid time.** `POST /{database}/{resource}/valid-time/split` takes the operation, the node keys, the range and, for an update, a patch, commits one revision and answers with which record became which pieces and the new `ETag`. One `If-Match` token is checked for every named record. A record or resource that cannot be split is answered with 422, a status this server did not use before; nothing is changed then.
