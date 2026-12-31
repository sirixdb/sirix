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
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/session-close-lost-page-guards.md).

## What the fix costs and what it does not promise

A thread now takes the guard out of its field with one atomic exchange and gives back what it got, so
one of the two threads gets it and never both. The reader stores the guard of a *new page* with the same
exchange and then looks at the close latch once. A move within a page is unchanged.

Counted for one read of a number on another page that is in memory, on the same JVM with the compiler
made repeatable (`-Xbatch -XX:-TieredCompilation`): 1,733 instructions, 1,737 before; 199.75 bytes
allocated, as before. A first version that closed the guard under the page's monitor needed some 65
more and was dropped. The storage reader now takes the guard of the next page before it gives the old
one back, which saves the second exchange.

A read that is running while its own session is closed can still lose its page before it ends, and its
answer is then worth nothing. JAPI-103 says so now. The alternative is to leave the guard with the thread
that reads. Then a session closed over an idle transaction keeps the page until that thread comes back or
the garbage collector finds the transaction, and programs that rely on the session to close their
transactions would hold page memory for an unknown time. A close that waits for running reads needs a
mark at each operation, which every move would pay for.
