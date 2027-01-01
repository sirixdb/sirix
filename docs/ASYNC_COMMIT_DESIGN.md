# Asynchronous Durable Commits (`KEEP_OPEN_ASYNC_COMMIT`) — Design

Status: **phase 1 implemented** (pipelined hardening); phase 2 (fully
backgrounded serialization) is future work.

## Motivation — the missing middle ground

| Mode | Revisions | Writer blocks on | Crash loses |
|---|---|---|---|
| `KEEP_OPEN` (sync auto-commit) | one per eligible threshold, durable+queryable | full commit protocol per epoch | ≤ 1 epoch |
| `KEEP_OPEN_ASYNC_FLUSH` | none until final `commit()` | ~nothing (leaf I/O backgrounded) | everything since last real commit |
| **`KEEP_OPEN_ASYNC_COMMIT`** | **one per eligible threshold, durable+queryable** | **serialization; prior hardening when the depth-1 pipeline is full** | ≤ 1 in-flight epoch + working set |

XML publication scopes defer revision-producing thresholds; their contract is owned by
[`XmlNodeTrx.beginAtomicOperation()`](../bundles/sirix-core/src/main/java/io/sirix/api/xml/XmlNodeTrx.java).
A bulk load defers them as well ([TXN-309](../spec/TXN-transactions-durability.md#txn-309--compound-mutation-boundary)): it
is one revision, and a crash inside it loses the load. While the scope is open, `KEEP_OPEN_ASYNC_COMMIT` writes its
pages as `KEEP_OPEN_ASYNC_FLUSH` does, so that its memory stays bounded.
Query application semantics are documented in [Query Updates](../README.md#query-updates).

Micro-benchmark context (100k inserts, threshold 8k, this repo's bench
environment): sync auto-commit 556 ms, async flush 141 ms, single commit
106 ms. The sync-commit overhead is dominated by per-epoch durability
barriers in the [commit protocol](DISK_FORMAT.md#1-files) — exactly the part
this mode moves off the writer thread.

## Design: split the commit at the durability barrier

`NodeStorageEngineWriter.commit()` decomposes into two phases:

**Phase 1 — write pages (synchronous, writer thread).**
Create the commit marker file, set user/message/timestamp,
`parallelSerializationOfKeyValuePages()`, `uberPage.commit(this)` (walks the
TIL-backed reference tree, writes every modified page through the buffered
data channel and assigns every reference its disk key). After phase 1 the
revision's page trie is fully addressed in memory and fully written into OS
buffers — nothing references TIL-only state anymore. This phase mutates TIL
pages during serialization and therefore MUST run on the writer thread (the
async-flush path solves the same race with deep copies; doing that for the
whole trie is the phase-2 roadmap item below).

**Phase 2 — harden (background thread).**
`serializeIndexDefinitions(revision)` (writes only when required by the
[catalogue persistence rules](ARCHITECTURE.md#index-catalogues); any write must be durable
before the beacon), `writeUberPageReference(...)` (flushes the
buffered tail, forces the data file, and publishes both uber beacons through
the writer's durability protocol;
its return is the commit acknowledge), clear the TIL and local caches,
delete the commit marker, **then** publish
`session.setLastCommittedUberPage(...)` and close the superseded page
transaction (releasing its writer channels).

The public synchronous `commit()` runs both storage phases inline; callback delivery
follows the [database hook contract](hooks.md).

`asyncCommit()` = acquire the single commit permit (depth-1 pipeline), run
phase 1 inline, submit phase 2 to a background thread, return. The node
transaction immediately re-instantiates onto a **new page transaction based
on the pending uber page** and keeps inserting while phase 2's barriers run.
After successful hardening, `awaitPendingAsyncCommit()` reconciles the successor's
catalogue persistence baseline with the predecessor through
[`Indexes.acknowledgePersisted()`](../bundles/sirix-core/src/main/java/io/sirix/index/Indexes.java),
preserving changes the successor made while hardening was in flight.

## Why this is safe

- **No concurrent file appends.** Only phase 1 writes data pages, and a new
  epoch's phase 1 cannot start before acquiring the permit that the previous
  epoch's phase 2 releases. Inserts (pure in-memory) are the only thing that
  overlaps hardening.
- **Reads of the pending revision are ordinary reads.** Phase 1 assigned
  disk keys everywhere, so the successor page transaction reads revision N
  through the normal buffer-manager/disk path (OS page cache serves
  not-yet-forced bytes). No frozen-TIL indirection, no forwarding links —
  the stale-reference machinery of the async *flush* path is not involved.
- **Durable-before-visible.** Readers resolve "latest" through
  `lastCommittedUberPage`, which phase 2 publishes only after
  `writeUberPageReference(...)` returns with durable beacons. A revision can never
  be opened and then lost to a crash.
- **Crash semantics unchanged.** A crash during/after phase 1 but before the
  beacon leaves the commit marker file present and no beacon for revision N:
  the existing truncate-to-last-committed recovery discards the partial
  epoch, exactly as for a crashed synchronous commit.
- **Commit-marker gating.** While an async commit is in flight the marker
  file legitimately exists; the successor page transaction's
  recovery check is skipped only for pipelined creation with a known pending
  base. Ordinary writer admission follows [marker recovery](operations.md#marker-recovery),
  including after an in-process failure.
- **Failure classification.** The
  [`NodeTrx.commit()` contract](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java)
  owns the implemented durability outcomes and terminal-writer restrictions.
  For resolving an unknown outcome, see the
  [operations guide](operations.md#a-commit-with-an-unknown-outcome).
- **Lineage.** Epoch N+1's page transaction is created from the pending
  (phase-1-complete, canonical in memory) uber page of revision N, not from
  `lastCommittedUberPage`. The depth-1 pipeline makes the pending chain at
  most one deep.

## Failure and teardown ownership

Background hardening and both inline fallbacks (successor setup failure or
task-submission failure) release their acquired async permit exactly once.
When inline hardening fails before acknowledging durability, it preserves the
setup/submission error and suppresses the hardening error. When it succeeds, the
setup/submission failure follows the commit outcome contract linked above.
All routes close the detached predecessor and
retire its pending root even when hardening fails; a hardening failure remains
terminal after the permit is released.

### A part that dies or stands still

[TXN-707](../spec/TXN-transactions-durability.md#txn-707--a-commit-in-the-background-ends-in-bounded-time)
owns the rules. `BackgroundCommit` is the task that phase 2 is handed over as. It records which thread has
claimed it and which step it has reached. A call that waits for the slot therefore does one of three things.

- No thread has claimed the task: the caller claims it and hardens. A pool whose threads died, or are all busy,
  costs no commit.
- A thread is inside: the caller waits as long as the part goes on from step to step, and gives it up after the
  stall time. Giving up and going on to the next step exclude each other, so a part that was given up before the
  hardening never hardens, and one that was given up while hardening never publishes.
- The thread has ended without giving the slot back: the caller takes its place at once.

A resource whose commit outcome is unknown is fenced before the committing storage writer is closed. That close
publishes the revision that the beacons name, which must not happen for an uncertain one.

Phase 1 shares its page serialization with the common pool through `BoundedParallelPass`. The caller takes elements
like every helper and waits only for helpers that are inside the pass. A parallel stream cannot be used here: a pool
thread that runs out of memory while it records its task's failure leaves the task unfinished, and the terminal
operation waits for it forever.

The flush of `KEEP_OPEN_ASYNC_FLUSH` uses the same pass for each window of pages that its serializers encode in advance
([TXN-708](../spec/TXN-transactions-durability.md#txn-708--a-background-flush-depends-on-no-serializer-thread)): the thread that
writes the flush starts the pass, writes the window before it, and then takes whatever no serializer has taken. A call that waits for
a flush looks whether a thread is going to write it. If a thread has taken it and not begun, or it is queued and no thread of the pool is at
work, and this is still so 50 milliseconds later, the call writes the flush itself. A flush that waits behind the flushes of other writers
stays with the pool, whose size bounds the appends at one time. Its stall time starts again with each step of the pool; if no thread there advances for that
long, the call writes the flush.

A flush needs one of the few places of the pool's queue, and a lost flush keeps its place until its own writer waits for it. A writer that finds
none free within 50 milliseconds looks twice at the pool. If no thread is at work and none has ended a flush in between, or if none
advances for the stall time, it writes its flush without a place on its own thread. Its inserts then wait for each flush, about 100
milliseconds longer than the flush itself takes, until the idle writers go on or end.

A commit that builds a projection or another index in bulk sorts the entries with `BoundedParallelSort`, a sequence of such passes:
each splits the ranges of the one before in two, and the last one sorts them. The parts together cost the comparisons of one
quicksort, and on average the largest is no more than the share of one thread (`BoundedParallelSortTest`). `IntArrays.parallelQuickSort` joins the parts it
has forked and would wait forever for a lost one. No other work of a commit joins tasks of a pool.

Choices that could be made differently:

| Choice | Price of the other one |
| --- | --- |
| The caller runs a task that no thread has started, and the commit succeeds. | Reporting an error instead would end a healthy writer and lose the revision because a pool was busy. |
| The stall time is 120 s, for each step (`sirix.commit.stallTimeoutMillis`). | A shorter one takes a slow disk for a dead one and forces a reopen; none is the wait without end. |
| A failure before the hardening starts is a known one, and fences nothing. The writer still ends, because its open epoch builds on the lost revision. | Treating it as unknown would refuse every write until a reopen, although nothing is in doubt. |
| The thread that writes a flush encodes pages as well, whenever it would wait. | Encoding only when no serializer has begun keeps the number of encoding threads at the size of the pool, but leaves the pages of a serializer that is slow to start to nobody. |
| A waiting call takes a flush from a lost thread after seeing it twice without one, at looks 50 ms apart. | Writing it at once would do the work on the thread of the writer whenever the pool is a moment late, and end the parallelism. A longer time delays a writer whose thread is lost. |
| The parts of a bulk sort are found level by level, each range split at a median of nine. | One split into many parts needs a second array, or an exchange between threads, and more allocation. |
| A close is refused while a thread is still inside the part. | Releasing the writer would let a successor, or another process, write into files that the thread still writes. |

### What an ordinary operation costs

Whole process, per operation, on a JSON resource with `FILE_CHANNEL`: one value inserted per explicit commit, ten
per pipelined one, 50,000 per transaction with a background flush after every 1,000 changes. Each cell is the range of
two runs, each the smallest of five rounds. "Before" is the storage base at `fc127dff`; "after" includes TXN-105,
TXN-404, TXN-620, TXN-707 and TXN-708. Allocation is that of all threads, calls and bytes are those of
`/proc/self/io`.

| Operation | Allocated bytes, before | after | Read calls, before | after | Bytes written, before | after |
| --- | --- | --- | --- | --- | --- | --- |
| explicit commit | 230,982 to 231,078 | 230,468 to 230,624 | 20.2 | 20.2 | 13,728 | 13,728 |
| pipelined commit | 265,984 to 266,461 | 265,910 to 266,151 | 22.5 | 22.5 | 14,668 | 14,632 to 14,730 |
| transaction with background flushes | 252,751,976 to 252,757,875 | 252,733,229 to 252,767,771 | 134 to 135 | 135 | 7,314,984 | 7,314,984 |
| open and close a writer | 153,363 to 153,384 | 153,428 to 153,492 | 7.0 | 7.0 | 0 | 0 |
| open a reader, 50 moves, close | 3,416 | 3,416 | 0 | 0 | 0 | 0 |
| open a reader at an old revision, 2 moves, close | 3,320 | 3,320 | 0 | 0 | 0 | 0 |

A commit makes 7.0 write calls on both sides, a transaction with background flushes 920, and the data files have the
same length to the byte. The ranges overlap or differ by less than 0.3 percent in either direction, which is what two
runs of one tree differ by.
Budgets: `BoundedParallelPassAllocationBudgetTest` (at most 128 bytes for a pass, none for a page),
`BoundedParallelSortAllocationBudgetTest` (the same bytes for any number of entries),
`CommitsInProgressAllocationBudgetTest` (none for an announcement), `GuardedChannelAllocationBudgetTest` (none for a
guarded transfer).

Public transaction close follows the terminal-writer rules of the commit contract linked above.
Resource-session close can explicitly abort a dirty successor after fencing the failed predecessor;
see [`ResourceSession.close()`](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java).
The [database hook contract](hooks.md) owns callback timing, error handling, retirement,
capacity and lock order. All hardening paths, including inline setup/submission
fallbacks, schedule notifications after durable publication. Dispatcher read-only views resolve
durable revision roots; only writer readers with intent logs can use unpublished pending roots.

Node close acquires execution with a bound, preserves physical worker termination fences, then
removes its registry ownership and releases P exactly once after scheduler termination. Session
close snapshots outside node cleanup and retains every unfinished node owner's page writers and
ordinary reader dependencies. Independent owners still receive close; the first failure is
preserved and later failures are suppressed. A close-attempt count excludes new writers during
unlocked cleanup, while admitted reads remain available to active callbacks. Marker-driven recovery
at the next exclusive admission remains the sole aborted-offset reuse barrier.

`NodeTransactionAbortLifecycleTest` covers paired setup/submission and hardening
faults, retained causes, dirty successors and paused workers in XML and JSON.

## Constraints

- `FILE_CHANNEL` storage backend only. (The plain async pre-flush,
  `KEEP_OPEN_ASYNC_FLUSH`, additionally supports `MEMORY_MAPPED` — both
  backends append through `FileChannelWriter`, and a write transaction's
  internal reads use `FileChannelReader` on both; async *durable commits*
  stay `FILE_CHANNEL`-only until the mid-transaction revision publication
  is validated against concurrently remapping memory-mapped readers.)
- Count-based auto-commit only (no timed trigger).
- One in-flight hardening per transaction (permit); an explicit `commit()`
  or `close()` first drains the pipeline.

## What phase 2 (future) adds

Backgrounding phase 1 as well — deep-copying the frozen generation's pages
(leaf *and* structural) so serialization runs off-thread, the way
`asyncFlush` already does for leaves. That removes the last synchronous cost
(CPU serialization) from the writer thread at the price of copying the trie
spine, and requires the successor transaction to read revision N through the
frozen generation until keys are assigned (the TIL generation/forwarding
machinery is the intended vehicle). The interface (`asyncCommit()`) is
unchanged by that evolution, which is why the mode ships now with pipelined
hardening only.

## Interaction with ledger mode (`TAMPER_EVIDENCE_PLAN.md`)

Each async commit is a full revision with a commit record, so the chain
gains one link per epoch, in pipeline order (depth-1 ⇒ order preserved).
Chain-hash computation and (later) signing belong to phase 2 — off the
writer thread by construction.

## Store/import guidance

Bulk imports that want one semantically meaningful revision should keep
using `KEEP_OPEN_ASYNC_FLUSH` (see the shredding discussion in
`ARCHITECTURE.md`); `KEEP_OPEN_ASYNC_COMMIT` is for ingest that needs
periodic *queryable* checkpoints without paying synchronous barriers.
