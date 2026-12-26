---
section: Fixed
---
- **An unreadable page is an error, not missing data (FMT-701).** When a page of the data file could
  not be read, for example an overflow page with a damaged bit, the value on it was reported as
  absent: `moveTo` returned `false`, `sdb:valid-from` and `sdb:valid-to` answered nothing, an index
  build could leave out entries, and opening a path summary could run for ever. These reads now fail
  with a `SirixCorruptionException`, itself or as the cause, whose message names the page's offset,
  the resource and the database. The cursor stays where it was and other nodes stay readable. REST
  answers 500 with that message; the MCP tools answer `unreadable_page` with the page and the message.
  A caller that took `false` from `moveTo` for a damaged value now sees the exception. The stored
  form does not change.
