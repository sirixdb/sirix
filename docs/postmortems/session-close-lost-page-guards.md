# Bug: closing a session took guards of other readers and kept its own

- Fix / issue: found by model checking a session close;
  `AbstractNodeReadOnlyTrx.replaceCurrentPageGuard`, `NodeStorageEngineReader.holdPageGuard`.
  Requirements: [MEM-104](../../spec/MEM-memory-pool.md#mem-104--release-protocol-and-reader-safety),
  [TXN-201](../../spec/TXN-transactions-durability.md#txn-201--snapshot-reads),
  [JAPI-104](../../spec/JAPI-java-api.md#japi-104--transaction-threading-boundary).
- Symptom: three, when one thread closes a session while another reads in it.
  - **A reader of another session gets a wrong answer.** It lost its guard, its page was evicted and the
    frame was filled with other data. Seen after 15,120 closes; the lost guard itself after some 20.
  - A page stays in memory until the process ends, because the closed session never gives it back. Seen
    at nearly every such close.
  - Once in about 100,000 closes, `close` itself throws a `NullPointerException`; the revision of that
    reader then stays registered and its channel open.
  Nothing on disk is affected.
- Trigger: `ResourceSession.close` with a transaction left open that another thread is using.
- Root cause: three, all from two threads using fields that were written for one.
  - The two threads close the same `PageGuard`. Both find its flag unset, and two guards are released
    for one that was taken. The second belongs to somebody else.
  - The reader stores the guard of its next page after the close has looked for one.
  - The close tests the guard field and reads it again; the reader clears it in between.
  The invariant is: every guard taken is given back exactly once, whoever closes.
- Why tests missed it: tests closed a session after its readers had stopped.
- Regression test: `SessionCloseDuringReadTest` in `:sirix-core:test`; the lost guard, the kept guard with
  a reader that goes on and with one that never comes back, and the wrong answer
  (`-Dsirix.sessionClose.rounds=80000` for the long search). Before the fix they fail at closes 22, 0, 6
  and, in the long search, 15,120; fixed, 80,000 closes pass.
  `RecordPageGuardOwnershipTest` closes a reader at chosen points on one thread, and checks for each way
  to a page that its guard is given back.
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/session-close-lost-page-guards.md).

## What the fix costs and what it does not promise

A thread now takes the guard out of its field with one atomic exchange and gives back what it got, so
one of the two threads gets it and never both. The reader stores the guard of a *new page* with the same
exchange and then looks at the close latch once. The close sets the latch, then takes the guard with an
exchange. Both exchanges are ordered, so at least one thread sees the other. A move within a page is
unchanged.

Counted on one JVM with the compiler made repeatable (`-Xbatch -XX:-TieredCompilation`), for all repairs
of this branch together; "main" is `266721b0`:

| Operation, all pages in memory | Instructions: main | now | Bytes allocated: main | now |
|---|---|---|---|---|
| read of a number on the page the cursor is on | 654 | 654 | 40.00 | 40.00 |
| read of a number on another page | 1,737 | 1,733 | 199.75 | 199.75 |
| navigation, per move | 504 | 504 | 0 | 0 |
| scan with `DescendantAxis`, per node | 826.5 | 826.5 | 0.49 | 0.49 |
| lookup in a CAS index, one hit | 15,372 | 15,367 | 3,720 | 3,720 |
| insert and commit of one number, 3 runs each | 11.21 to 11.29 million | 11.25 to 11.30 million | 391,481 to 391,634 | 391,644 to 391,685 |

The instructions of a commit are equal within the spread of the runs. Its bytes are some 50 higher (0.013 %)
when compiled, and that is the compiler's choice, not an object of the repair: interpreted, both versions
allocate 392,876 to 392,920 bytes, and without escape analysis the repaired one is not above main.

A first version that closed the guard under the page's monitor needed some 65 instructions more for each
change of the page and was dropped. The storage reader now takes the guard of the next page before it gives
the old one back, which saves the second exchange.

A read that is running while its own session is closed can still lose its page before it ends, and its
answer is then worth nothing. JAPI-103 says so now. The alternative is to leave the guard with the thread
that reads. Then a session closed over an idle transaction keeps the page until that thread comes back or
the garbage collector finds the transaction, and programs that rely on the session to close their
transactions would hold page memory for an unknown time. A close that waits for running reads needs a
mark at each operation, which every move would pay for.
