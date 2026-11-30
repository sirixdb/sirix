---
kind: row
---
| Multipart CI and REST mutation discovery failed on a creating PUT in test setup; recovery witnesses could mask rollback records and displaced cache retention. | Identify the exact route of each failing assertion before changing response semantics. Check rollback cleanup before reopening, preserve companion UUID and history at split moves, and measure zero cache owners at displaced paths. Remove recovery branches that no legal durable sequence reaches. Re-review coroutine guards at their invocation boundary: a dispatched block inherits cancellation, while a private fresh-runBlocking writer starts with Unit. | [Store API CI contracts](postmortems/store-api-ci-contracts.md), `MultipartResourceUploadTest`, `ResourceReplacementTest` |
