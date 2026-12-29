---
section: Fixed
---
- **A read cursor that has not moved yet holds the page of the document root.** The page was held by
  the storage engine reader only, which lets go of it on its next read; after an eviction the cursor
  could have read freed memory. The cursor now takes the guard over when it is created, at no cost
  ([JAPI-119](spec/JAPI-java-api.md#japi-119--a-cursor-holds-the-page-of-its-record),
  [write-up](docs/postmortems/2026-12-29-new-cursor-on-a-borrowed-page.md)).
