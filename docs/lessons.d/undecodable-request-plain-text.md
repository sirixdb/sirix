---
kind: row
---
| A request with broken percent-encoding was refused by the router in plain text, because the JSON error body was written by a route failure handler and the router failed before it had chosen a route. | An error contract for "every" request needs a handler at the router as well as on the routes; test it with a request that fails before routing. | [Undecodable request write-up](postmortems/undecodable-request-plain-text.md), `UndecodableRequestTest` |
