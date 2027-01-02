package io.sirix.access.trx.node;

import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import io.sirix.access.trx.node.TransactionExecutionLock.Admission;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A lock that is broken makes these tests wait for ever, so each one runs on a thread that is given
 * up. The limit lies below the ten seconds that mutation testing adds to a test: beyond them it
 * starts a new process, which costs minutes.
 */
@Verifies("TXN-506")
@Timeout(value = 9, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class TransactionExecutionLockTest {
  @Test
  void enclosingExecutionRejectsCloseUntilEveryAcquisitionReturns() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    execution.lock();
    execution.lock();
    assertThrows(IllegalStateException.class, execution::assertCanClose);
    execution.unlock();
    assertThrows(IllegalStateException.class, execution::assertCanClose);
    final CompletableFuture<Boolean> blocked = new CompletableFuture<>();
    final Thread contender = new Thread(() -> blocked.complete(execution.tryLock()));
    contender.start();
    assertFalse(blocked.get(10, TimeUnit.SECONDS));
    contender.join(10000);
    execution.unlock();
    execution.assertCanClose();
    assertTrue(execution.tryLock());
    execution.unlock();
  }

  @Test
  void aThreadThatHoldsTheLockCanTryToTakeItAgain() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    execution.lock();
    assertTrue(execution.tryLock());
    execution.unlock();
    assertTrue(execution.isHeldByCurrentThread(), "it was taken twice");
    execution.unlock();
    assertEquals(true, onAnotherThread(() -> execution.tryLock()));
  }

  @Test
  void scheduledMutationUsesOrdinaryExecutionOwnership() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    final ScheduledExecutorService scheduler = execution.newScheduler(Thread::new);
    final CompletableFuture<Void> completed = new CompletableFuture<>();
    try {
      scheduler.execute(() -> {
        execution.lock();
        try {
          assertThrows(IllegalStateException.class, execution::assertCanClose);
        } finally {
          execution.unlock();
        }
        execution.assertCanClose();
        completed.complete(null);
      });
      completed.get(10, TimeUnit.SECONDS);
    } finally {
      scheduler.shutdown();
      assertTrue(scheduler.awaitTermination(10, TimeUnit.SECONDS));
    }
  }

  @Test
  void changesOfSeveralThreadsNeverOverlap() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    final int[] plain = new int[1];
    final Thread[] threads = new Thread[4];
    for (int t = 0; t < threads.length; t++) {
      threads[t] = new Thread(() -> {
        for (int i = 0; i < 50_000; i++) {
          execution.lock();
          execution.lock();
          plain[0]++;
          execution.unlock();
          plain[0]++;
          execution.unlock();
        }
      });
      threads[t].start();
    }
    for (final Thread thread : threads) {
      thread.join();
    }
    assertEquals(4 * 50_000 * 2, plain[0]);
    assertFalse(execution.isAwaited());
  }

  @Test
  void onlyTheHolderGivesTheLockBack() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    assertThrows(IllegalMonitorStateException.class, execution::unlock);
    execution.lock();
    onAnotherThread(() -> {
      assertThrows(IllegalMonitorStateException.class, execution::unlock);
      assertThrows(IllegalMonitorStateException.class, execution::close);
      return null;
    });
    execution.lock();
    assertThrows(IllegalMonitorStateException.class, execution::close, "a change is still open on this thread");
    execution.unlock();
    execution.unlock();
    assertThrows(IllegalMonitorStateException.class, execution::unlock);
  }

  /** Clause 3: a writer that changes without a break cannot hold up a close. */
  @Test
  void aWaitingCloseGoesBeforeTheNextChange() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    final AtomicInteger changesWhileAwaited = new AtomicInteger();
    final AtomicBoolean refused = new AtomicBoolean();
    final Thread writer = new Thread(() -> {
      try {
        while (true) {
          final boolean awaited = execution.isAwaited();
          execution.lock();
          if (awaited) {
            changesWhileAwaited.incrementAndGet();
          }
          execution.unlock();
        }
      } catch (final IllegalStateException closed) {
        refused.set(true);
      }
    });
    writer.start();
    assertEquals(Admission.TAKEN, execution.tryLock(TimeUnit.SECONDS.toNanos(30)));
    execution.close();
    writer.join();
    assertTrue(refused.get());
    assertEquals(0, changesWhileAwaited.get(), "a change began although a close had asked before");
  }

  @Test
  void aLimitedWaitEndsAndLeavesNoTrace() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    execution.lock();
    final long waited = onAnotherThread(() -> {
      final long start = System.nanoTime();
      assertEquals(Admission.TIMED_OUT, execution.tryLock(TimeUnit.MILLISECONDS.toNanos(30)));
      return System.nanoTime() - start;
    });
    assertTrue(waited >= TimeUnit.MILLISECONDS.toNanos(30), "it gave up after " + waited + " ns");
    assertFalse(execution.isAwaited(), "a wait that is over must not hold up the next change");
    assertTrue(execution.isHeldByCurrentThread());
    execution.unlock();
    execution.lock();
    execution.unlock();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aSecondWaitingThreadWaitsForItsTurn(final boolean close) throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    execution.lock();
    final CompletableFuture<Admission> first = waiting(execution);
    awaitAwaited(execution);
    final long limit = TimeUnit.MILLISECONDS.toNanos(20);
    assertEquals(Admission.TIMED_OUT, onAnotherThread(() -> close
        ? execution.tryLockToClose(limit)
        : execution.tryLock(limit)));
    assertTrue(execution.isAwaited(), "the second one must not take the turn of the first with it");
    assertEquals(false, onAnotherThread(() -> execution.tryLock()));
    execution.unlock();
    assertEquals(Admission.TAKEN, first.get(30, TimeUnit.SECONDS));
  }

  @Test
  void anInterruptEndsALimitedWaitAndNotAChange() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    execution.lock();
    final CompletableFuture<Throwable> close = new CompletableFuture<>();
    final Thread closer = new Thread(() -> {
      try {
        execution.tryLock(TimeUnit.SECONDS.toNanos(60));
        close.complete(null);
      } catch (final InterruptedException interrupted) {
        close.complete(interrupted);
      }
    });
    closer.start();
    awaitAwaited(execution);
    closer.interrupt();
    assertEquals(InterruptedException.class, close.get(30, TimeUnit.SECONDS).getClass());
    assertFalse(execution.isAwaited());

    final CompletableFuture<Boolean> change = new CompletableFuture<>();
    final Thread changer = new Thread(() -> {
      execution.lock();
      change.complete(Thread.currentThread().isInterrupted());
      execution.unlock();
    });
    changer.start();
    awaitAwaited(execution);
    changer.interrupt();
    Thread.sleep(20);
    assertFalse(change.isDone(), "an interrupt must not let a change begin beside another one");
    execution.unlock();
    assertTrue(change.get(30, TimeUnit.SECONDS), "the caller must learn of the interrupt");
  }

  @Test
  void nobodyTakesAClosedLock() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    execution.lock();
    final CompletableFuture<Admission> second = waiting(execution);
    awaitAwaited(execution);
    execution.close();
    assertEquals(Admission.CLOSED, second.get(30, TimeUnit.SECONDS));
    assertFalse(execution.isHeldByCurrentThread());
    assertThrows(IllegalStateException.class, execution::lock);
    assertFalse(execution.tryLock());
    assertEquals(Admission.CLOSED, execution.tryLock(TimeUnit.SECONDS.toNanos(60)));
    assertFalse(execution.isAwaited());
    execution.assertCanClose();
  }

  /**
   * Clause 3: a load gives way between two records; what it calls does not, and nobody waits for
   * nothing.
   */
  @Test
  void aLongChangeGivesWayToAWaitingThreadOnlyFromOutside() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    execution.lock();
    execution.letWaitingGoFirst();
    assertTrue(execution.isHeldByCurrentThread(), "nobody waited");
    final CompletableFuture<Admission> other = waiting(execution);
    awaitAwaited(execution);
    execution.lock();
    execution.letWaitingGoFirst();
    assertFalse(other.isDone(), "a change inside a change must not give way");
    execution.unlock();
    execution.letWaitingGoFirst();
    assertTrue(execution.isHeldByCurrentThread());
    assertEquals(Admission.TAKEN, other.get(30, TimeUnit.SECONDS));
    execution.unlock();
  }

  /**
   * Clause 3: while a change waits for its input a close gets the lock at once, and nobody else does.
   */
  @Test
  void onlyACloseTakesTheLockFromAChangeThatWaitsForItsInput() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    assertFalse(execution.pause(), "there is no change to put on hold");
    execution.lock();
    execution.lock();
    final CompletableFuture<Admission> commit = waiting(execution);
    awaitAwaited(execution);
    assertTrue(execution.pause());
    assertThrows(IllegalStateException.class, execution::assertCanClose, "its own input cannot close it");
    assertThrows(IllegalStateException.class, execution::lock, "its own input would wait for it for ever");
    assertThrows(IllegalStateException.class, () -> execution.tryLock(1));
    assertEquals(Admission.TIMED_OUT, onAnotherThread(() -> execution.tryLock(TimeUnit.MILLISECONDS.toNanos(20))));

    // A close that does not succeed leaves the change as it was, with its depth.
    assertEquals(Admission.TAKEN, onAnotherThread(() -> {
      final Admission admission = execution.tryLockToClose(TimeUnit.SECONDS.toNanos(30));
      execution.lock();
      execution.unlock();
      execution.endClose();
      return admission;
    }));
    execution.resume();
    execution.unlock();
    assertTrue(execution.isHeldByCurrentThread(), "the change was two deep");
    assertFalse(commit.isDone());

    assertTrue(execution.pause());
    assertEquals(Admission.TAKEN, onAnotherThread(() -> {
      final Admission admission = execution.tryLockToClose(TimeUnit.SECONDS.toNanos(30));
      execution.close();
      return admission;
    }));
    assertThrows(IllegalStateException.class, execution::resume);
    execution.unlock();
    assertEquals(Admission.CLOSED, commit.get(30, TimeUnit.SECONDS));
  }

  /** Clause 2: a close that is refused leaves an idle writer as it was. */
  @Test
  void aCloseThatFailsGivesTheLockBack() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    assertEquals(Admission.TAKEN, execution.tryLockToClose(1));
    execution.endClose();
    assertFalse(execution.isHeldByCurrentThread());
    assertEquals(true, onAnotherThread(() -> execution.tryLock()));
  }

  /** Clause 1: input that arrives during a close does not let the load go on beside it. */
  @Test
  void aLoadGoesOnOnlyAfterTheCloseThatWentFirst() throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    final CountDownLatch paused = new CountDownLatch(1);
    final CountDownLatch closing = new CountDownLatch(1);
    final CompletableFuture<Boolean> resumed = new CompletableFuture<>();
    final Thread load = new Thread(() -> {
      try {
        execution.lock();
        execution.pause();
        paused.countDown();
        closing.await();
        execution.resume();
        resumed.complete(Thread.currentThread().isInterrupted());
      } catch (final InterruptedException | RuntimeException failure) {
        resumed.completeExceptionally(failure);
      }
    });
    load.start();
    paused.await();
    assertEquals(Admission.TAKEN, execution.tryLockToClose(1));
    closing.countDown();
    awaitAsleep(load, execution);
    load.interrupt();
    Thread.sleep(20);
    assertFalse(resumed.isDone(), "neither the input nor an interrupt ends the wait for the close");
    execution.endClose();
    assertTrue(resumed.get(), "the caller must learn of the interrupt");
  }

  /** A thread that waits for a long change sleeps between its looks at the lock. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aThreadThatWaitsSleeps(final boolean limited) throws Exception {
    final TransactionExecutionLock execution = new TransactionExecutionLock();
    execution.lock();
    final Thread waiting = new Thread(() -> {
      try {
        if (limited) {
          execution.tryLock(TimeUnit.SECONDS.toNanos(60));
        } else {
          execution.lock();
        }
        execution.unlock();
      } catch (final InterruptedException failure) {
        throw new IllegalStateException(failure);
      }
    });
    waiting.start();
    for (int i = 0; i < 100; i++) {
      awaitAsleep(waiting, execution);
      Thread.sleep(1);
    }
    execution.unlock();
    waiting.join();
  }

  private static void awaitAsleep(final Thread thread, final TransactionExecutionLock execution)
      throws InterruptedException {
    while (LockSupport.getBlocker(thread) != execution) {
      Thread.sleep(0, 100_000);
    }
  }

  private static CompletableFuture<Admission> waiting(final TransactionExecutionLock execution) {
    final CompletableFuture<Admission> result = new CompletableFuture<>();
    new Thread(() -> {
      try {
        final Admission admission = execution.tryLock(TimeUnit.SECONDS.toNanos(60));
        if (admission == Admission.TAKEN) {
          execution.unlock();
        }
        result.complete(admission);
      } catch (final InterruptedException | RuntimeException failure) {
        result.completeExceptionally(failure);
      }
    }).start();
    return result;
  }

  private static void awaitAwaited(final TransactionExecutionLock execution) {
    while (!execution.isAwaited()) {
      if (Thread.currentThread().isInterrupted()) {
        throw new IllegalStateException("the test was given up");
      }
      Thread.onSpinWait();
    }
  }

  private static <T> T onAnotherThread(final Callable<T> work) throws Exception {
    final CompletableFuture<T> result = new CompletableFuture<>();
    new Thread(() -> {
      try {
        result.complete(work.call());
      } catch (final Exception | AssertionError failure) {
        result.completeExceptionally(failure);
      }
    }).start();
    return result.get(30, TimeUnit.SECONDS);
  }
}
