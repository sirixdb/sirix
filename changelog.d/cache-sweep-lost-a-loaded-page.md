---
section: Fixed
---
- **Clearing the caches of a resource or database no longer loses the memory of a page that is loaded at
  the same moment.** Each such page kept 4 to 256 KiB of the page memory until the process ended. No
  answer was wrong and no data was lost
  ([write-up](docs/postmortems/cache-sweep-lost-a-loaded-page.md)).
