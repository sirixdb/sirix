---
kind: row
---
| Names, path summaries, projections, query answers and page bitmaps were kept by revision number. A truncation reissues the number, so a warm process answered for the new revision from the removed one; the page bitmap was wrong after a plain commit too, because it was validated by a page count. | A cache key identifies what was read: the incarnation id and the revision, never a number that can be reissued or a count that happens to match. Test it with a warm process: read, truncate, reuse the number, and compare with a model. | [State kept by revision number](postmortems/2026-12-state-kept-by-revision-number.md), `TruncatedHistoryReadPropertyTest` |
