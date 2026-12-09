---
kind: row
---
| Paging re-evaluated the query for every window, and an updating query applied and committed its updates once per page. | A stateless continuation that re-executes its request is safe only for side-effect-free requests: refuse or separate the side effect where re-execution is decided, and test continuation with a mutating request while counting revisions. | [Write-up](postmortems/paged-updating-query-recommits.md), `UpdatingQueryResultWindowTest` |
| The CORS handler exposed no response header, so the documented `ETag` and `Sirix-Diff-Source` were unreadable to cross-origin browsers; server-side test clients ignore CORS. | Check CORS exposure against the published schema's response headers, so a newly documented header that is not exposed fails a test; send an `Origin` in at least one HTTP test. | [Write-up](postmortems/cors-unexposed-response-headers.md), `CorsExposedHeadersTest` |
