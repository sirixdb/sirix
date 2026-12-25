---
section: Fixed
---
- **A vector index finds every vector that is not deleted.** Vectors inserted after deletions were stored but
  not found, all of them if the index had been emptied before. A deletion now links the vectors around the
  deleted one with each other. A search whose `efSearch` is at least the number of vectors left is
  exact, and vectors deleted before no longer slow searches and insertions down. A deletion costs more than before.
  An index with deletions written by an earlier development version has to be built again.
- **Searching a revision that has no vector index yet finds nothing** instead of throwing
  `IllegalArgumentException: Negative position`. Inserting into or deleting from an index that was not created
  throws an `IllegalStateException` that names it. An index with `M` 1, which never took a vector, is
  refused with a message that says so.
