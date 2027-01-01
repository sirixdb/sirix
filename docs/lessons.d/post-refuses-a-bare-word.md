---
kind: row
---
| The JSON reader of the core became strict, and `POST` of an update answered 500 for a bare word. The test of the route "on every route" had this body for `PUT` only, and the one test that sent it to `POST` needs Docker and had not run. | A rule for every route is tested with the same table of inputs on every route. If the tests that need a container cannot run, that is an open point of the report. | [Body of a `POST`](postmortems/post-refuses-a-bare-word.md), `ExactTextRouteTest` |
