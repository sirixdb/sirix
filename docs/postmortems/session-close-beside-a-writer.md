# Bug: a session closed beside its writer damaged committed data

- Fix / issue: found by model checking a session close; `TransactionExecutionLock`,
  `AbstractNodeTrxImpl`, `JsonResourceSessionImpl`, `XmlResourceSessionImpl`. Requirements:
  [TXN-506](../../spec/TXN-transactions-durability.md#txn-506--a-close-waits-for-the-change-in-progress)
  (new), [TXN-504](../../spec/TXN-transactions-durability.md#txn-504--worker-ownership-fence),
  [JAPI-104](../../spec/JAPI-java-api.md#japi-104--transaction-threading-boundary).
- Symptom: **a commit of another transaction, also of another database, stores what its writer did not
  write.** Seven searches found it after 774 to 126,282 closes. Twice a number came back changed without
  an error (`1000134` for `1000130`), three times the committed revision could not be read, and twice a
  transaction of the other database failed. The damage is on disk. The closed session's own document is
  not harmed: its work is discarded. The close itself can fail with a `ConcurrentModificationException`.
- Exposure: never reported from use. It needs a session, a database or the process shut down through the
  library while another thread is inside a change, for example a shutdown under a running import. The
  released 1.0.0-beta7 lacks the same lock; that was read in its source, not tried.
- Trigger: `ResourceSession.close`, `NodeTrx.abort` or the close of the database on one thread while
  another thread inserts, updates or removes through the writer.
- Root cause: the close gives the memory of all changed pages back, and the running change goes on
  writing into it. By then another transaction can own the memory. A lock for this existed. But changes
  took it only in writers that commit by themselves; for all others the field was null, since "a
  transaction without a lock is used by one thread". The close is the second thread, and JAPI-104 allows
  sharing a session. The invariant is: whoever frees the pages of a writer holds what each change holds.
- Why tests missed it: tests closed a session after its writer had stopped, and the tests of the close
  beside a commit passed, because a commit always took the lock.
- Regression tests in `:sirix-core:test`: `SessionCloseDuringWriteTest` looks for writes into memory that
  has a new owner; before the fix it fails within some ten closes, fixed, 2,000 pass.
  `SessionCloseDuringLongChangeTest` checks what TXN-506 says for JSON and XML: the change after the
  close, a close that waits, times out and is repeated, an idle writer, eight ways to load a document,
  asynchronous commits, and input that stalls. `TransactionExecutionLockTest` checks the lock.
  `SessionCloseNeighbourDatabaseTest` is the search for the damage, on demand
  (`-Dsirix.sessionClose.neighbourSeconds=500`).
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/session-close-beside-a-writer.md).

## The form of the lock

Every writer has the lock now. Two forms were built and counted:

- (a) the `ReentrantLock` that self-committing writers had, given to every writer;
- (b) one word in the lock that holds the thread: a change takes it with one compare-and-set and gives it
  back with a release store, and what the change calls counts in a plain field.

(b) is in the code. It is cheaper on four of the five single changes counted and one instruction dearer on
the fifth, the update. And it lets a waiting close go first, which (a) does not: a `ReentrantLock` may give
itself to the busy writer again and again. Since (b) wakes nobody, a thread that waits looks again after
pauses of 5 µs to 1 ms. Only the close and the timed commit pay that. A self-committing writer takes this
lock instead of the old one and not both.

A load takes the lock once, not for each record: the subtree insertions, `JsonShredder`,
`JacksonJsonShredder`, `XmlShredder`, `BulkJsonTreeAssembler`, `ParallelBulkJsonImporter`, and the
creation and removal of indexes. The bulk importers and the index builds wrote past the lock until now,
also beside a timed commit. A shredder that is called on its own reads between two records whether a close
or a timed commit waits, and gives the lock back only then; else an import would hold up the timed
commits that keep its log small. The streaming import of the REST server does the same, and gives the
lock back before it waits for the network.

`jn:load` and the other functions that load JSON from a URI read the network in the middle of a load. The
first version of this repair held the lock there too: a cancelled load with a stalled connection could not
be closed, and the database it was creating stayed (`LoadReaderOwnershipTest` in the query module). They
use `WaitingJsonReader` now. It puts the change on hold while it waits for the next block of input. Then a
close can go first, but no commit, which could store half a subtree. This costs a store and one compare-and-set
for each block of the network input and nothing for text and files.

Counted on one JVM with the compiler made repeatable (`-Xbatch -XX:-TieredCompilation`) and all pages in
memory; "main" is `14c66cae`:

| Operation | Instructions: main | (a) | (b), the code now | (b) against main | Bytes allocated: main | now |
|---|---|---|---|---|---|---|
| insert of a number | 5,912 | 5,946 | 5,924 | +0.20 % | 88 | 88 |
| the same, writer that commits by itself | 6,194 | not counted | 6,212 | +0.29 % | 88 | 88 |
| update of a number | 9,506 | 9,497 | 9,498 | −0.08 % | 1,464 | 1,464 |
| removal of a number | 13,408 | 13,438 | 13,419 | +0.09 % | 784 | 784 |
| insert of an object field | 19,821 | 19,824 | 19,803 | −0.09 % | 657 | 657 |
| insert of an attribute | 17,225 | 17,267 | 17,265 | +0.23 % | 1,112 | 1,112 |
| shredding, per node | 9,734 | not counted | 9,790 | +0.57 % | 168.9 | 168.9 |
| commit of 200 records | 22.35 million | 22.18 million | 22.33 million | −0.07 % | 1,260,331 | 1,260,324 |
| insert and commit of one number, 4 runs | 10.27 to 10.38 million | 10.47 million, 1 run | 10.33 to 10.45 million | +0.6 % of the mean | 357,505 to 357,730 | 357,235 to 357,545 |
| the same with the first compiler only | 50.919 million | not counted | 50.909 million | −0.02 % | 419,348 to 419,490 | 419,303 to 419,489 |
| read of a number on the same page | 654 | not counted | 654 | 0 | 40 | 40 |
| read of a number on another page | 1,737 | not counted | 1,733 | −0.23 % | 199.75 | 199.75 |
| navigation, per move | 504 | not counted | 504 | 0 | 0 | 0 |
| scan with `DescendantAxis`, per node | 826.5 | not counted | 826.5 | 0 | 0.49 | 0.49 |
| lookup in a CAS index, one hit | 15,357 | not counted | 15,319 | −0.25 % | 4,576 | 4,576 |

The commit of one number differs from run to run by about 1 % on the same code, since the optimising
compiler decides differently; the first compiler does not, and shows no difference. The bytes of its row
come from six runs of each version, with equal means. The reads do not touch the lock: their differences
belong to the other repairs of this branch. The object field, the attribute, the commits and the reads were
counted before a load gave way between two records; only loads run that code. The object field and the
attribute were counted again with the final code, with more warm-up on both sides: −0.20 % and +0.24 %.

## What it costs the caller

- A close beside a change that takes longer than the close timeout, 5 seconds by default, fails with
  `SirixThreadedException` and has closed nothing. It has to be called again. The alternative is to wait
  without a limit; then a shutdown would hang behind an import of an hour, and nobody would learn why.
- A thread that closes a transaction from inside its own `runLocked` or atomic operation gets an
  `IllegalStateException` for every writer, no longer for self-committing ones only. For the other
  sessions and handles nothing changes: inside a change of a self-committing writer no session of its
  resource can be closed, inside a change of another writer all but its own can. A load may read its
  input from another session of the same resource and close that (`AppendMutationBoundaryTest` in the
  query module, `SharedCallbackLifetimeTest`).
- A load whose own reader stalls holds up a close until the timeout, unless the reader is a
  `WaitingJsonReader`. The Jackson, bulk and XML loads have no such reader yet; SirixDB itself gives them
  no network input.
- Code that takes the `StorageEngineWriter` out of a transaction and writes through it is not seen by the
  close, unless it does so inside `runLocked`. The Javadoc says so.
- A commit callback that changes a writer waits while another thread is inside a change or a commit of
  that writer. XML writers and those with a timed commit always did; a JSON writer went on beside the other
  thread. Two callbacks that change each other's committing writers wait for each other without end. A
  commit or a close from a callback is refused at once, as before (TXN-804).
