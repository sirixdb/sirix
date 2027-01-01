---
kind: row
---
| A store claimed its name by creating the resource and committed the content afterwards. A failure or a crash between the two left an empty or half-filled resource, and the name was taken for the next attempt. | Write first, name last: fill a new thing under an internal name and give it its own in one durable step; for several things, one record is the decision for all. A test of a failed creation lists what is there afterwards and repeats the call under the same name. | [Write-up](postmortems/2027-01-failed-store-left-an-empty-resource.md), `FailedStoreTest`, `ResourceCreationTest` |
