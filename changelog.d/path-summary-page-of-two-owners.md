---
section: Fixed
---
- **Opening a path summary while a transaction writes no longer fails now and then.** When a reader and a write transaction loaded the same page of
  the path summary at the same time, each could take the page away from the other: the reader failed with "The path summary is damaged: node ... does
  not exist" or "Node couldn't be fetched from persistent storage!", the writer with an error about a page that cannot be read. The stored data was
  right ([write-up](docs/postmortems/path-summary-page-of-two-owners.md)).
