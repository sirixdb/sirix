---
kind: row
---
| The first page of rows after a start loaded every shape with a lower number than its own: 0.35 MB for one or two shapes, for each cold query. The budget asked for the first shapes only, and the counts of cold queries ran on stores without the index that answers them. | A cost that shall depend on what is asked for needs a test that asks for the last element and for a few far apart. Count a workload in the store that its own loader makes: beside thousands of pages a fixed cost of a cold start cannot be seen. | [Post-mortem](postmortems/cold-query-loaded-the-shapes-in-front.md), `ShapeLoadingConformanceTest` |
