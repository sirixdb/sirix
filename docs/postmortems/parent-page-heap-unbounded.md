# Bug: cached parent pages could fill the Java heap

- Fix / issue: no issue; the requirement is
  [MEM-303](../../spec/MEM-memory-pool.md#mem-303--heap-of-cached-parent-pages-is-bounded-in-bytes).
- Symptom: a process that commits and reads a long history at a large restore window ends with
  `OutOfMemoryError: Java heap space`, with the page cache far below its 50,000 entries.
- Trigger: 256 record pages, `maxNumberOfRevisionsToRestore` 32, one record page changed in each of
  600 commits, then one read in every revision, under `-Xmx128m`: the process died after reading 232
  revisions. Window 8 died too; window 3 kept 33,513,616 bytes alive, twice the present bound.
- Root cause: `PageCache` counted a page as one, whatever it kept alive. An indirect page has up to
  1,024 references, and each reference had a list with one 40-byte object for every older fragment of
  its child. Counted by object layout, one full indirect page kept 217,136 bytes at window 3, 454,704
  at window 8 and 1,568,816 at window 32. Every revision has its own indirect page, so 200 revisions
  at window 32 kept 314,006,416 bytes with 400 of 50,000 entries used.
- Siblings with the same cause, fixed here:
  - A swizzled reference in a cached page kept the page it pointed at alive after the cache had
    evicted, replaced or removed that page. The cache's count did not include such pages at all.
  - Indirect pages of HOT index tries were never in the page cache. They hung on the swizzled
    references of the index-root page, so neither the count nor any byte limit saw them: after 100
    revisions of a CAS index, cached pages kept 2,359,616 bytes themselves and 7,229,576 with the pages
    behind their references. Read-only transactions now share these pages through the page cache.
  - The first keys that lookups remember in a cached HOT indirect page grew it after it was put in.
- Fix: a fragment list is one immutable `int` array, 12 bytes an entry and no object per entry; a full
  indirect page keeps 143,408, 208,944 and 503,856 bytes at windows 3, 8 and 32. The size still grows with the
  window, so the page cache also has a budget of one eighth of the maximum heap, owned by
  `HeapCacheBudget`. The stored form of the lists is unchanged.
- Rejected: one shared list for neighbouring children. The entries are storage offsets of each child's
  own fragments, so the lists of two children are never equal.
- Why tests missed it: the tests of the page cache asserted its entry count and its admission policy.
  None measured what an entry keeps alive, none used a window above the default with a long history,
  and the build's test heaps are larger than what the histories in the tests retain.
- Regression test: `ParentPageHeapBoundTest` counts the retained objects at windows 3, 8 and 32 in a
  process of its own with a 128 MB heap, and `HOTIndirectPageCacheTest` that no indirect page is alive
  outside the cache. On `main` window 3 is over the bound, windows 8 and 32 end with
  `OutOfMemoryError`, and all 96 HOT indirect pages are outside the cache.
- Lesson: bound a cache by what its entries keep alive, pointers to other pages included, and test the
  bound by counting objects. See [Lessons](../LESSONS.md).
