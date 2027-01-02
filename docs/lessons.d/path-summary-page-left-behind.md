---
kind: row
---
| A reader asserted that the path summary page it had just left was open if the cache had an entry for it. The guard was gone, the page evicted, and the entry was the copy that another reader had loaded since. | State nothing about a page whose guard was given back, not in an assertion either: an entry of a cache under the same key is not the same page. Let a test evict the page between two reads. | [Path summary page left behind](postmortems/path-summary-page-left-behind.md), `RecordPageGuardOwnershipTest` |
