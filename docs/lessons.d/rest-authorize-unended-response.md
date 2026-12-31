---
kind: row
---
| A route set the status 400 and returned; the request hung because nothing ended the response. | Setting a status is no answer: refuse by throwing into the shared failure handler. Ask "does it answer?" of every route from one generated table, never of the reported route alone. | [Authorize write-up](postmortems/2026-12-25-rest-authorize-unended-response.md), `RouteTerminationTest` |
