---
kind: row
---
| Every answer the tests received was held against the schema, yet the schema documented a logout body and a form login the server refuses. | Check a contract in both directions: each answer is described, and each description has a live request that provokes it, enumerated from the contract so that an uncovered entry fails. | [Schema write-up](postmortems/2026-12-25-openapi-promises-the-server-does-not-keep.md), `RestOpenApiConformance` |
| A Mockito spy of `Vertx` handed the router a second event-loop context, so handlers ran in an order no deployment has; a workaround in the harness hid it. | When a test harness needs a workaround the deployment does not, find what the harness changed before trusting its results. | [Schema write-up](postmortems/2026-12-25-openapi-promises-the-server-does-not-keep.md), `OfflineRestServer` |
