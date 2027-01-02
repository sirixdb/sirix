---
section: Fixed
---
- **`truncateTo` no longer leaves the running process with lost or stale revisions.** When a file operation of a
  truncation failed, the next commit of the same process could drop revisions the resource still showed, or a
  reissued revision answered with the content that had been truncated away. After a failure while the beacons are
  written, writes are now refused until the resource has been reopened. Once they are written the truncation has
  happened, also when shortening the files fails; the next writer removes what is left. Path summaries,
  shared read-only transactions and query executors no longer answer for a removed revision
  ([write-up](docs/postmortems/truncation-in-the-running-process.md)).
