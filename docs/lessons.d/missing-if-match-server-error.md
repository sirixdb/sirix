---
kind: row
---
| A missing precondition header was signalled with `IllegalStateException`, which the failure mapping deliberately treats as a server error, so a client mistake answered 500 while the schema promised 400. | Give each client-visible refusal its own exception type and map that type; never map a shared base type such as `IllegalStateException` to a 4xx, and test every refusal the schema documents, including the omitted-input case. | [Missing If-Match answered 500](postmortems/missing-if-match-server-error.md), `ConditionalWriteTokenTest`, `RequestFailureHandlingTest.preconditionFailureKeepsStatusAndTokenWhileIllegalStateStays500` |
