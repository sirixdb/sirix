# What a process remembers of a history, and when it must forget

`truncateTo(r)` gives the numbers after `r`, and the places in the file behind them, to other content.
A process keeps names, paths, pages and query answers under such numbers, and it keeps them after the
store closes. This page says why none of them answers for the new content
([TXN-404](../spec/TXN-transactions-durability.md#txn-404--explicit-truncate)).

## The rule

**A key names the history, not only the resource.** Every resource has an incarnation id. A truncation
draws a new one and stores it before it removes anything; a new resource has its own. Whatever
outlives one reader has the id in its key, or is bound to an object that has it. An entry of the
removed history can then never be found: clearing a cache frees memory, and forgetting to clear it
costs memory and no wrong answer.

- The caches of the buffer manager have a resource number in their keys. It holds the *cache identity*
  of the resource, which is the incarnation id. A reader takes it once, when it opens. A truncation
  puts the new one into use after the files are cut (`ResourceConfiguration.startCacheIdentity`), so a
  page that an old reader still loads goes under the old identity.
- The caches with a path in their keys have the incarnation id next to it.
- The metadata of the revisions (where each one lies, when it was committed, which records are durable)
  belongs to a view of one history. `StorageType.revisionFileDataCache` makes a new view when a store
  opens with another identity than it had here.
- A reader kept for a thread holds its revision: the truncation is refused until it is closed, and a
  closed one is never handed out again.

## Who clears what

*Truncation*, *rollback* and *replaced* (removed and created again under the same name) say what this
process does. *Elsewhere* is another process that truncates or replaces the store while it is closed
here, before it opens here again: nobody can clear anything then, so the key alone has to do it.
"Key" means that no old entry matches, whether it was cleared or not.

| State | Named by | Truncation | Rollback | Replaced | Elsewhere |
|---|---|---|---|---|---|
| Pages: records, fragments, general, HOT leaves, HOT fragments, mini pages, revision roots, overflow records | identity, offset or revision | Key; cleared | Cleared, if the writer had written pages | Key; cleared | Key |
| Names of a revision (`NamesCache`) | identity, revision | Key; cleared | Nothing of an uncommitted revision is in it | Key; cleared | Key |
| Path summaries (`PathSummaryCache`) | identity, revision | Key; cleared | As the names: a writer builds its own | Key; cleared | Key |
| Remembered lookups, valid-time reads, projection segments (`HOTLookupCache`, `ValidTimeReadCache`, `ProjectionBlobCache`) | identity, revision | Key; cleared | Cleared with the pages | Key; cleared | Key |
| Dictionary records, verdicts and warm markers | identity, revision | Key; cleared | Cleared with the pages | Key; cleared | Key |
| Revision list (`REVISION_INFO_CACHE`) | identity, revision | Key; cleared | Cleared with the pages | Key; cleared | Key |
| Path classes (`JsonPCRCollector`) | identity, revision, paths | Key; cleared | Not written by a writer | Key | Key |
| Merged open row groups (`ProjectionOpenRowGroupTail`) | identity, hash and length of the descriptor | Key | Same content, same key | Key | Key |
| Projections: definitions, probes, columns, statistics (`ProjectionIndexCatalog`) | path, incarnation, revision | Key; cleared | Not written by a writer | Key; cleared | Key |
| Pages without a field (`PageSkipRegistry`) | path, incarnation, revision | Key; cleared | Not written by a writer | Key | Key |
| Offsets and times of the revisions (`StorageType`), highest durable record (`RevisionRecordDurability`) | view of one history | Cleared by the writer that cut the files | Cleared for the numbers given back | Cleared | **New view** |
| Shape tables of row pages (`ResourceShapes`) | session, place and checksum of the newest page | Key: the checksum names all older pages of the table too | Shapes of an uncommitted revision are in no table | Gone with the session | Gone with the session |
| Accounts of shapes that no page has paid for (`ShapeCredits`) | session, hash of the shape | **Kept**: they can change the form of a page, and never an answer (FMT-265) | Kept | Gone with the session | Gone with the session |
| Parsed index definitions, index controllers, valid-time proofs in them | session, revision | Removed above `r`; one that is built meanwhile is not kept | A revision that does not exist is not kept | Gone with the session | Gone with the session |
| Readers kept for a thread (`getOrCreateSharedReadOnlyTrx`, the cursors of a compile chain) | session, revision | **Refused while one is open**; a closed one is replaced | Read committed revisions only | Gone with the session | Gone with the session |
| Executors of a compile chain and their answers (`StoreBoundExecutorCache`, `SirixCompileChain`) | database, resource, revision, incarnation | Key | Committed revisions only | Key | Key |
| Ranges of valid time (`ValidTimeRangeCache`), packed join sides, masked columns | the controller or the column store they were read from | Gone with it | Committed revisions only | Gone with it | Gone with it |
| Cached XML document (`XmlDBCollectionImpl`) | session, incarnation | Key | Committed revisions only | Key | Key |
| Derived stores (`DerivedIndexMaintainer`) | source directory | Truncated with the source | Folded after a commit only | Removed | Registered at every opening |
| Superblock seen (`SuperblockValidator`), parsed database settings | path; path, time and size of the file | Same file | Same file | Forgotten | The layout version cannot differ; the settings are read again |
| Optimizer statistics (`StatisticsCatalog`) | names, revision | **Kept** | Kept | Forgotten with the database | Kept |
| Plans (`PlanCache`) | text of the query and the version of the index definitions | Kept; a plan looks its index up when it runs | Kept | Kept | Kept |
| Named snapshots of the MCP server | label, revision | **Kept**: the label names the revision that has the number now | Kept | Kept | Kept |

`ProjectionIndexRegistry` is filled by tests and benchmarks only; no product path installs into it.

The statistics of a removed revision can choose a slower plan for the revision that took its number.
They never decide an answer, so they stay as they are. The snapshots of the MCP server are a gap that
TXN-404 names.

## What was wrong

| State | What a warm process said after a truncation |
|---|---|
| Path summaries | `count($d[].a[])` gave 2 for 4, a PATH lookup found records of a path that no longer exists, and the summary listed the removed paths |
| Cursor of a compile chain for each thread | The second query failed with `Corrupt page reference` |
| Shared reader of a session | Gave the removed content, or failed with a checksum error |
| Pool of readers behind `openPathSummary` | Read the new revision through the old root and failed with a checksum error |
| Path classes, query executors, skipped pages | Found by the repairs named below |
| Index controller of a revision that does not exist yet | Kept the definitions of the time it was asked; needs no truncation |
| Offsets of the revisions, truncated elsewhere | `Corrupt page reference` in every revision after `r` |
| Times of the revisions, truncated elsewhere | `getRevisionNumber(time)` gave revision 5 for 3, if the store had as many revisions as before |

Names and projections were already cleared on this branch.

## What it costs

Instructions of one operation while the process knows the resource, counted with Valgrind, code of the first
compiler. Before is `1a6c4f747`. An operation runs over the three revisions of a store with 3,000 records.

| Operation | Before | After |
|---|---:|---:|
| Open and close a reader of a revision | 51,461 | 43,124 |
| The same, and a hit in the page cache for 8 record pages | 104,911 | 104,832 |
| The same, and a hit in the names cache | 60,113 | 59,431 |
| Open a path summary that is cached | 54,437 | 24,217 |
| The newest revision at a point in time | 1,809 | 1,564 |
| A compiled query with `where` over 3,000 records | 34,484,835 | 34,410,515 |

No operation allocates more, but for the path summary: 3,202 bytes instead of 3,121, for the reader of its own that
the pool lent before. `SharedTrxKey` writes out its `hashCode` and `equals`, because the generated ones of a
record call one method handle for each component at each hit.

## Choices

- **Readers that are open.** A reader of a revision that stays goes on with right answers while another
  thread truncates (`ReadersDuringTruncationTest`). While a reader of a revision that would be removed is
  open, the truncation is refused and names it (TXN-404; `156a073d6`, `b0e5a9e80`). The keys on this page
  are needed beside that refusal: what a process keeps after the last reader has closed is no reader.
- **A truncation empties the page cache of the whole resource**, also of the revisions that stay,
  because their pages change identity. To keep them would need the revision of every cached page.
- **The view of a history is an object**, and the key holds the object. With the incarnation id as a
  third field of the key each hit would hash and compare one more number; now it compares one reference
  where it compared a path.
