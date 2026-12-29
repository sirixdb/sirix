---
section: Fixed
---
- **A refused `commitTimestamp` changes nothing.** An updating query whose `commitTimestamp` lies in the future, or whose resource takes no custom commit timestamps, answered 500 and still published its changes in a JSON resource; `PUT` with such a value left an empty database behind. Both now answer 400 before anything is created or changed ([REST-223](spec/REST-api.md#rest-223--commit-metadata-of-an-update)).
