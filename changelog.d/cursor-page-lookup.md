---
section: Changed
---
- **A move of a read cursor to another page costs less and allocates nothing.** The cursor asked for
  a slot and got a page guard twice, a view of the record it did not read and five wrapper objects.
  It now asks for the page, takes one guard without an object and finds the record there once. JSON
  and XML cursors share the change; no stored byte changes
  ([JAPI-114](spec/JAPI-java-api.md#japi-114--a-cursor-holds-the-page-of-its-record),
  [measurements](docs/CURSOR_PAGE_LOOKUP.md)).
