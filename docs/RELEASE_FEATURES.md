# Backup, export, API manifest and path summary on the storage base

Four pull requests written against the older format, brought onto the [storage base](STORAGE_BASE.md) and the REST bundle
(#1742). This page records what was taken over, what the base had solved already, the counts against the base, the mutants,
the proof of the backup and the choices that a maintainer may decide otherwise. Everything is counted; no time was measured.

## Parts

Each part has its own commits with its number in the message, so that one can be taken out alone.

| Part | Requirements | Commits | Document |
|---|---|---|---|
| #1675, a backup of the resources and revisions current at the start | TXN-614 | `ca2c62c8d`, `8ba381757`, `ba695639c` | [BACKUP.md](BACKUP.md) |
| #1677, a truncation is refused while a reader holds a revision it removes. #1675 is built on it | TXN-404 | `156a073d6`, `4f76db460` and *Check the access to a revision once* | [write-up](postmortems/2026-12-truncate-under-open-readers.md) |
| #1725, export and import of a JSON database with its history | FMT-701 to FMT-705 | `f6780483e`, `0ab4231c9`, `9cb27b23e`, `c388e531f` | [EXPORT_IMPORT.md](EXPORT_IMPORT.md) |
| #1710, the API manifest is generated from the compiled classes | JAPI-119, JAPI-120 | `c2d8dfae2` | [VERIFICATION.md](VERIFICATION.md#public-api-manifest) |
| #1687, typed path-summary rows of a named revision | REST-501 to REST-504, TXN-911 | `bd557f580`, `6a87467d4`, `99464ebd8` | [REST-api.md](../spec/REST-api.md#rest-501--path-summary-request-and-revision-selection) |

## Solved by the base already

| Claim of a pull request | On the base |
|---|---|
| #1677: names and decoded projections of a removed revision | The base drops them at a truncation. Its repair stays; only the incarnation id in the keys of the projections is added |
| #1687: caches after a truncation, and the page-skip bitmap of another revision | Solved by the base and by #1677 (TXN-404, QRY-403). The tests are kept where they add to those of the base |
| #1687: the answer for a pruned revision | The failure handler of #1742 gives the 410 |

## Found on the way

- **`POST` of a JSON update answered 500 for a body that is not JSON, and stored the first of two values** ([write-up](postmortems/post-refuses-a-bare-word.md)).
  The storage base made the JSON reader strict, and this route did not expect its error. The test that shows it needs Keycloak and had not run
  since. Every such body gets 400 now, and nothing is stored. The storage base has the same fault.
- **XML has the same fault, and it is open.** `PUT` and `POST` of `<a>` answer 500; of `<a/><b/>` the second element is dropped without a word. No
  requirement names these cases. To refuse both is the proposal; the price is that a client which sends two roots today gets a 400.

## Counts

The base is `50ac2ba71`; `611ff9cd6`, taken in later, changes only the refusal of an XML move or rename. One JSON store of 2,000 records with a number and a text, with a value index on the number, the path and the name
index, and 20 commits of 100 changes; sliding snapshot with a restore window of three. Each count is for one operation, after a warm-up,
with the simple compiler alone, so that the code is the same in every run.

### Bytes allocated, reads and writes

The median of the calling thread's bytes. Reads and writes are system calls and bytes of the whole process (`/proc/self/io`).

| Operation | Bytes, base | Bytes, now | Read calls / bytes, base | Read calls / bytes, now | Bytes written, both |
|---|---:|---:|---:|---:|---:|
| Point read | 144 | 144 | 0 | 0 | 0 |
| Moves through all records | 2,208 | 2,208 | 0 | 0 | 0 |
| New reader and one read | 3,152 | 3,152 | 0 | 0 | 0 |
| New reader of an old revision | 3,152 | 3,152 | 0 | 0 | 0 |
| Path summary opened | 2,168 | 2,168 | 0 | 0 | 0 |
| Session opened, one read | 55,504 | 55,256 | 39.1 / 8,285 | 39.1 / 8,285 | 0 |
| Empty caches, one read | 220,168 | 219,920 | 52.0 / 72,870 | 52.0 / 72,866 | 0 |
| Empty caches, path summary | 113,648 | 113,400 | 51.1 / 16,104 | 51.1 / 16,099 | 0 |
| Commit of 1 change | 582,384 | 581,360 | 47.5 / 65,456 | 47.5 / 65,456 | 26,412 |
| Commit of 100 changes | 7,930,536 | 7,930,152 | 72.0 / 90,867 | 72.0 / 90,867 | 402,285 |
| Commit of a new name | 801,136 | 801,272 | 43.4 to 43.8 / 48,714 | 43.4 to 43.8 / 48,714 | 24,684 |

The 136 bytes more for a new name are between two medians; the means are 801,849 and 801,836. A session has no pool of
readers any more, which is where the 248 bytes went. `ReaderAdmissionAllocationBudgetTest` holds the fence of #1677 at no
allocation for each opened reader, `ReaderOpenWorkBudgetTest` the storage reads of an open, `HistoryTransferWorkBudgetTest` the
work of an export and an import, and `RestPathSummaryWorkBudgetTest` that of the path summary's answer.

### Instructions

Counted with callgrind.

| Operation | Base | Now | |
|---|---:|---:|---:|
| Point read | 7,861 | 7,860 | 0.0 % |
| Moves through all records | 18,214,460 | 18,214,460 | 0.0 % |
| New reader and one read | 32,697 | 32,668 | −0.1 % |
| New reader of an old revision | 32,409 | 32,354 | −0.2 % |
| Path summary opened | 21,108 | 20,556 | −2.6 % |
| Session opened, one read | 724,111 | 723,555 | −0.1 % |
| Empty caches, one read | 59,639,499 | 59,636,856 | 0.0 % |
| Empty caches, path summary | 2,612,419 | 2,604,819 | −0.3 % |
| Commit of 1 change, all threads | 73,848,179 | 73,897,661 | +0.1 % |
| Commits of 1 change and of a new name, all threads, two runs | 75,402,087, 75,224,043 | 75,402,186, 75,070,845 | 0.0 %, −0.2 % |
| Commit of 100 changes, all threads | 334,297,016 | 334,271,233 | 0.0 % |

- **A commit is counted over all its threads.** The calling thread serialises some pages itself and leaves the others to a
  pool, and which ones changes from run to run. That thread alone showed 2 % more in each run, and the pool the same amount
  less: the difference was in the methods that copy the slots of a page (`KeyValueLeafPage.copySlotFromPage`).
- **The fence of #1677 is paid for.** It added 48 to 700 instructions to an opened reader. The access to the revision was checked twice
  on that path, before the reader was asked for and when it was opened; now it is checked once.

## Tests

| Run | Tests | Failed | Left out |
|---|---:|---:|---:|
| REST server, complete, with Keycloak | 1,731 | 0 | 2 |
| REST server without Docker, with the budgets | 1,567 | 0 | 2 |
| Budgets of the core with their own JVM flags | 230 | 0 | 1 |
| Budgets of the query module, all tasks | 373 | 0 | 10 |
| Budgets of the MCP server | 3 | 0 | 0 |
| Backup, truncation and the proof below with seed 1 | 465 | 0 | 0 |

The work budgets of the core that need no flags of their own pass as well. Run on `59d13ff58`, the first row on `76b69b5e6`. Between the two an insert that no
request reaches was taken out of the REST server; what came after changes one test and documents. No budget was widened.

## Mutants of the added lines

The mutation lane ran over the lines that stand in neither base: 5,376 in the core, 225 in the REST server, 132 in the command line, 77 in the query
module.

| Lines | Mutants | Killed | Detected otherwise | Equivalent, with an entry | Killed by hand |
|---|---:|---:|---:|---:|---:|
| Core: backup and the XML parts | 122 | 117 | 5 | 0 | 0 |
| Core: `TruncationFence`, `TransactionImpl` | 40 | 29 | 9 | 1 | 1 |
| Core: `AbstractResourceSession`, `InternalResourceSession` | 33 | 21 | 11 | 0 | 1 |
| Core: path summary, names, mapped storage, the two sessions | 9 | 9 | 0 | 0 | 0 |
| Core: `DerivedIndexMaintainer` | 4 | 3 | 1 | 0 | 0 |
| Core: `NodeStorageEngineReader` | 1 | 1 | 0 | 0 | 0 |
| Query | 28 | 19 | 0 | 0 | 9 |
| REST | 60 | 54 | 0 | 6 | 0 |
| Command line | 21 | 21 | 0 | 0 | 0 |

`NodeTrx` and `ProjectionSortedRunSpill` changed only in comments, an import and the visibility of a constant.

- **Detected otherwise** means here that the tests ran into an endless wait, and PIT stopped them. Each is the effect of the mutant: a lock of the fence that is never released, an admission that no reader ever gets, a reader
  that is opened over and over, or a signal of a commit that never comes. The five of
  the backup and the XML parts are from the run before this merge.
- **An index controller that is not kept** survived the lane. `DatabaseOwnershipTest` fails with it; the lane did not know that test and does now.
- **The incarnation id of a session that is always 0** survived a run with a narrower choice of tests than the lane makes itself.
  `ProjectionTruncateRaceConformanceTest`, which the lane has for this class, fails with it.
- **The six of the path-summary route** are closes that the session does anyway, a digit test that the parser repeats, and checks that the Kotlin compiler
  adds. #1687 brought their entries; two of them follow the places that the merges moved.
- **Two handlers of the REST server** were run again after their repair: an insert that no request reaches is taken out, and a test inserts a scalar of every
  kind. All 12 mutants are killed.
- **The order of a truncation's announcement and its look at the readers** (`VarHandle.fullFence`) is equivalent on the supported
  runtimes; the entry in `mutation-dispositions.toml` was there and holds.

### `SirixVectorizedExecutor`, by hand

PIT 1.30.2 cannot instrument this class (`Too many operations`), and reports its nine mutants as not covered. The rules allow no entry for such a
mutant ([dispositions](VERIFICATION.md#reviewed-dispositions)), so each was put into the code, with *always `false`* as a tenth, and
the suites were run: 70 tests, all of which pass without a mutant.

| Method | Mutant | Tests that fail | One of them |
|---|---|---:|---|
| `answersFor` | the revision must differ | 1 | `AutoWiredExecutorTest#resolutionIsMemoisedPerResourceAndRevision` |
| `answersFor` | the key must be missing | 1 | `AutoWiredExecutorTest#resolutionIsMemoisedPerResourceAndRevision` |
| `answersFor` | the incarnation must differ | 3 | `TruncatedHistoryQueryConformanceTest#aSessionBoundChainAnswersFromTheReissuedRevision` |
| `answersFor` | always `true` | 2 | `TruncatedHistoryQueryConformanceTest#aSessionBoundChainAnswersFromTheReissuedRevision` |
| `answersFor` | always `false` | 1 | `AutoWiredExecutorTest#resolutionIsMemoisedPerResourceAndRevision` |
| Constructor | condition of the key negated | 26 | `PageSkipRevisionPropertyTest#aRevisionKeepsThePagesOfEveryFieldScanned` |
| Constructor | condition of the incarnation id negated | 17 | `AutoWiredExecutorTest#resolutionIsMemoisedPerResourceAndRevision` |
| `configurationOf` | first condition negated | 10 | `PageSkipRevisionPropertyTest#aRevisionKeepsThePagesOfEveryFieldScanned` |
| `configurationOf` | second condition negated | 10 | `PageSkipRevisionPropertyTest#aRevisionKeepsThePagesOfEveryFieldScanned` |
| `configurationOf` | returns `null` | 10 | `PageSkipRevisionPropertyTest#aRevisionKeepsThePagesOfEveryFieldScanned` |

## Proof of the backup

Made on `658fc4e78`, and once more with one seed on `59d13ff58`. In between and after it only two handlers of the REST server changed (the item *Found on the way*), nothing below them.
types.

| Test | Seeds | What was done | Result |
|---|---|---|---|
| `BackupOfHistoriesTest` | 1, 101 to 104, 201 to 203 | 64 stores were backed up while a writer went on committing, and restored. Every revision of the copy was asked the same questions as the original | 10,116,242 answers, none different; the 4 truncations tried below a pin were refused |
| `KilledBackupTest` | 101 to 104 | 160 backups and 96 restores ended by killing the process, at named steps and at random moments. The original, or the backup, must be whole, and what is left must not pass for a database | 72 of 72 tests passed |

`-Dsirix.history.seed=N` on the JVM of the test takes another history.

## Where other branches change the same place

Two branches repair truncation and commit faults at the same time. Neither is merged here. The state read is
`67e0ae475` of `claude/sirixdb-writer-faults-xetkco` and `4e3b9bf55` of `claude/sirixdb-commit-protocol-faults-kdiijl`.

**`commit-protocol-faults`** has taken #1677 over from here (`b0e5a9e80`): `TruncationFence` and `TransactionImpl` are the same byte for byte,
and so is the single check of the access. It has also merged `writer-faults`, and dropped its `HistoryCut` for the fence. It goes on from there, and its side is the one to keep:

| Place | Here | There |
|---|---|---|
| `NodeStorageEngineWriter`, the steps after the beacons name the target | One after the other; a failure skips the rest | Every step runs, whatever the others did |
| Keys of the process-wide caches | The resource's persistent id; a truncation sweeps them | The *cache identity*, new after each truncation. So a page load that outlives its closed session is not found later. **That gap is open here** |
| `AbstractResourceSession` | `openPathSummary` and `REVISION_INFO_CACHE` as here | The key of that cache, the writer's permit (`awaitWriterPermit`), and readers of a revision that was checked already |
| `SirixRevisionInUseException` | Names a running backup among those that close their readers | Without the backup, which that branch does not have: keep the sentence |

**`writer-faults`** does not have #1677, and it answers one question the other way round:

| Place | Here | There |
|---|---|---|
| A session's shared and pooled readers of a removed revision | They are readers: the truncation is refused and names them. The pool is gone | `HistoryCut`: the truncation goes on and every handle closes them at its next use |
| `NodeStorageEngineWriter`, after the beacons | As above | The same list of steps, with `endRevisionsAfter` as the first |
| `BufferManagerImpl` | `clearRevisionStateForResource` drops names and path summaries together | Two calls of `removeIf` for the same entries |
| `SirixCompileChain`, `StoreBoundExecutorCache`, `SirixVectorizedExecutor` | `answersFor` with the incarnation id | A check of its own for the same fault |

TXN-404 says that a truncation fails at once while any open reader holds a removed revision, so a merge should keep the fence and
drop `HistoryCut`, the pool and the check of its own; the list of steps and the three outcomes of a truncation (known not to have happened, in
doubt, happened) belong inside `removeRevisionsAbove`. Both branches also changed the old copy of `BackupManager`
(`copyResource`, #1701), which #1675 replaced: there this side is to be kept. What they repaired, an interrupt that is lost while the
backup waits for a writer's permit, `BackupSnapshot.start` handles already, and `BackupStartSnapshotConformanceTest` holds it.

## Choices a maintainer may decide otherwise

The choices inside one part, each with the price of the other way, stand in the document of that part.

| Part | Choice | Price of the other way |
|---|---|---|
| #1675 | [Four choices](BACKUP.md#choices-and-their-price): writers go on during the copy, a drop and a truncation fail at once, a killed run is started again, a restore opens only the newest revision | in that table |
| #1725 | [Four choices](EXPORT_IMPORT.md#choices-and-their-price): lines for kept name keys, names checked at import, a vector index is refused, database settings are only named | in that table |
| #1710 | Every declaration that nobody had classified has a [proposed tier](../spec/JAPI-stable-api-manifest.md#proposed-tiers-japi-109). No maintainer has confirmed them | in that table |
| #1687 | `references` is a JSON integer | A string is exact above 2^53 in clients whose numbers are doubles, and breaks every present reader of the field |
| #1677 | A session's kept readers count as readers, and the pool of readers is gone | Closing them under their users lets the truncation go on, and a read then fails in the middle |
| All | The commits of the four pull requests lie on the storage base with merges in between, not rebased | One line of commits reads better, and needs a force push |
