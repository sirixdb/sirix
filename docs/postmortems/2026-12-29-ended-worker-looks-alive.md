# Bug: a close was refused because a worker that had ended looked alive

- Fix / issue: the commit that adds this file; requirement
  [TXN-618](../../spec/TXN-transactions-durability.md#txn-618--a-close-gives-up-only-on-a-worker-that-has-not-ended).
- Symptom: `Database.close()` threw "Derived maintainer did not stop; sessions remain open" after a few
  milliseconds, although it may wait 30 seconds. The database stayed open and locked until somebody closed it
  again. No data was lost. Seen on the Windows runners on 2026-12-25 and 2026-12-29, by chance.
- Trigger: the closing thread asks at the moment in which the worker ends.
- Root cause: `close` called `worker.join(Duration)`, ignored its answer, and then asked `worker.isAlive()`. The two
  read different things. `join(Duration)` returns `true` at once when the state of the thread is `TERMINATED`.
  `isAlive()` reads whether the JVM still has a native thread for it (`Thread.eetop`). An ending thread gets the
  state first and loses the native thread a moment later. Between the two a thread has ended and is alive.
- Fix: `close` uses the answer of `join`.
- Numbers: a program that starts threads and joins each while it ends, 12 seconds per row, JDK 25.0.3, bound to four
  processors of a loaded Linux machine:

  | Joining threads | Joined | Alive after `join` said "ended" | `join` said "not ended" |
  |---|---|---|---|
  | 1 | 75,197 | 1 | 0 |
  | 3 | 112,228 | 2 | 0 |
  | 16 | 71,443 | 2 | 0 |
  | 64 | 48,935 | 1 | 0 |

  An earlier, independent program had 19 in 218,314. The window is a few instructions wide; it takes a thread
  that is suspended inside it, so a busy machine makes it likelier.
- Neighbours: the repository was searched for every `join(Duration)` and `isAlive()`. The same question stood in one more place, the
  test helper `ConcurrentStoreFixture.kt`; it uses the answer now. `join(long)` is not affected: it returns only when
  `isAlive()` is false or the time is up.
- Why tests missed it: nothing tested a close that gives up. The race shows once in some ten thousand closes.
- Regression test: `DerivedMaintainerCloseTest`. It covers what does not depend on luck: a worker that holds on longer
  than the limit is refused, nothing is released, and the next close finishes; the same for an interrupted close. It
  passes without the fix too, because the window cannot be opened from Java.
- Lesson: when a wait returns an answer, use it and do not ask a second source ([lessons](../LESSONS.md)).
