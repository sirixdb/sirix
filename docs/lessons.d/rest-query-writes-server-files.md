---
kind: row
---
| A REST caller who may only view overwrote a resource's data file with `io:write`: every function that changes a database checked the caller's right by a call of its own, and a function of the query library that opens files was nobody's to check | Put a right where the effect happens, not in the functions that are known to have it. Then prove it with a function the server has never heard of, for every set of rights; a list of known functions proves only the list. Ask separately which effects never reach that place | [REST-226](../spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes), `QueryRightsHttpTest`, [post-mortem](postmortems/2026-12-rest-query-writes-server-files.md) |
