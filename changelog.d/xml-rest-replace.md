---
section: Fixed
---
- **An XML replace through REST works.** `POST /{database}/{resource}?nodeId=N` with `insert=replace`, or with no `insert`, on an XML resource answered 500 and replaced nothing, because the replacement was never committed. It now commits a revision, honours `commitMessage` and `commitTimestamp`, and takes the same `If-Match` precondition as a delete.
