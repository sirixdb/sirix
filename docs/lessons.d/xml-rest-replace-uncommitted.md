---
kind: row
---
| An XML replace through the REST update route answered 500: `replaceNode` commits nothing, unlike the subtree inserts the same handler dispatches to. | When one handler dispatches to several engine operations, test every mode through the route and assert the committed result. | [XML REST replace](postmortems/xml-rest-replace-uncommitted.md), `ConditionalWriteRouteTest` |
