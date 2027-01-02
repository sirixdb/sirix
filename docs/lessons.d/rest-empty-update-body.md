---
kind: row
---
| The request body buffer can be absent, even on a document update route. The null assertion hid a malformed request behind a server error. | Check required bodies before admitting a writer and exercise absent and zero-length bodies through the actual HTTP routes. | [Empty update body](postmortems/rest-empty-update-body.md), `RefusalStatusHttpTest` |
