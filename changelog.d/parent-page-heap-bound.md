---
section: Fixed
---
- **Cached parent pages no longer fill the Java heap.** The page cache counted an indirect page as one
  entry whatever it kept alive, so a long history at a large `maxNumberOfRevisionsToRestore` could end
  with `OutOfMemoryError`. Its pages now keep at most one eighth of the maximum heap alive, beside the
  entry limit, and the fragment lists of a full indirect page at a window of 32 take a third of the
  heap they took. Indirect pages of HOT indexes that read-only transactions load count too. Reading a
  history that does not fit into that part of the heap over and over loads parent pages from storage
  again, where they stayed in memory before; a larger `-Xmx` raises the limit. There is no new setting
  and the stored format is unchanged
  ([MEM-303](spec/MEM-memory-pool.md#mem-303--heap-of-cached-parent-pages-is-bounded-in-bytes),
  [write-up](docs/postmortems/parent-page-heap-unbounded.md)).
- **`PageReference` holds its fragments as `PageFragments`.** The immutable list replaces
  `List<PageFragmentKey>`; the interface `PageFragmentKey` and the record `PageFragmentKeyImpl` are
  removed. `PageReference.addPageFragment` takes the revision and the key, and
  `PageFragments.revision(i)` and `PageFragments.key(i)` read an entry.
