---
section: Fixed
---
- **Refuse unrecordable query timestamps before evaluation.** Every REST query route, for GET and POST including read-only queries, now refuses malformed, future and out-of-range `commitTimestamp` values with 400 before store functions can create or commit anything. Updates and `PUT` likewise refuse before changes. A query refusal because an updated resource takes no custom timestamps precedes pending updates, but resources already committed by store functions in that query remain committed ([REST-223](spec/REST-api.md#rest-223--commit-metadata-of-an-update)).
