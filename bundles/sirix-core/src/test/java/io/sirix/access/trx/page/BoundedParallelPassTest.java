/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.exception.SirixIOException;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The page serialization that a commit or a flush shares with a pool ends whatever the pool does
 * (TXN-707 clause 6, TXN-708).
 */
@Isolated
@Timeout(value = 120, threadMode = ThreadMode.SEPARATE_THREAD)
@Verifies("TXN-707")
@Verifies("TXN-708")
final class BoundedParallelPassTest {

  private static final Executor THREADS = task -> Thread.ofPlatform().daemon().start(task);

  private static final long STALL_NANOS = TimeUnit.SECONDS.toNanos(60);

  @AfterEach
  void restore() {
    System.clearProperty(CommitStallTime.PROPERTY);
  }

  @Property(tries = 200)
  void everyElementIsHandedOutOnce(@ForAll @IntRange(max = 300) final int size,
      @ForAll @IntRange(max = 6) final int helpers) {
    final AtomicIntegerArray seen = new AtomicIntegerArray(size);
    final BoundedParallelPass pass = new BoundedParallelPass(size, seen::incrementAndGet);
    pass.run(THREADS, helpers);
    for (int index = 0; index < size; index++) {
      assertEquals(1, seen.get(index));
    }
    assertTrue(pass.isQuiescent());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 5})
  void noMoreHelpersAreAskedForThanThereAreElementsToShare(final int size) {
    final AtomicInteger asked = new AtomicInteger();
    new BoundedParallelPass(size, _ -> {
    }).run(_ -> asked.incrementAndGet(), 3);
    assertEquals(Math.clamp(size - 1L, 0, 3), asked.get());
  }

  /** The caller neither waits for a helper that never starts nor lets one in that starts too late. */
  @Test
  void aHelperThatIsNeverRunIsNotWaitedForAndFindsTheDoorClosed() {
    final List<Runnable> kept = new ArrayList<>();
    final AtomicInteger done = new AtomicInteger();
    final BoundedParallelPass pass = new BoundedParallelPass(10, _ -> done.incrementAndGet());
    pass.run(kept::add, 4);
    assertEquals(10, done.get());
    assertEquals(4, kept.size());
    kept.forEach(Runnable::run);
    assertEquals(10, done.get());
    assertTrue(pass.isQuiescent());
  }

  @Test
  void aPoolThatRefusesLeavesTheWorkToTheCaller() {
    final AtomicInteger asked = new AtomicInteger();
    for (final Throwable refusal : new Throwable[] {new RejectedExecutionException(), new OutOfMemoryError()}) {
      asked.set(0);
      final AtomicInteger done = new AtomicInteger();
      new BoundedParallelPass(10, _ -> done.incrementAndGet()).run(task -> {
        if (asked.incrementAndGet() == 2) {
          if (refusal instanceof final Error error) {
            throw error;
          }
          throw (RuntimeException) refusal;
        }
        THREADS.execute(task);
      }, 4);
      assertEquals(10, done.get());
      assertEquals(2, asked.get(), "a pool that refused is not asked again");
    }
  }

  /**
   * Whoever fails, the first failure is thrown, as it is, and nothing works on the elements any more.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theFirstFailureIsThrownAfterEveryHelperHasLeft(final boolean helperFails) {
    for (final Throwable injected : new Throwable[] {new IllegalStateException(), new OutOfMemoryError(),
        new IOException()}) {
      final Thread caller = Thread.currentThread();
      final AtomicInteger inside = new AtomicInteger();
      final CountDownLatch bothInside = new CountDownLatch(2);
      final AtomicBoolean failed = new AtomicBoolean();
      final BoundedParallelPass pass = new BoundedParallelPass(1000, _ -> {
        inside.incrementAndGet();
        try {
          bothInside.countDown();
          bothInside.await();
          if (Thread.currentThread() == caller != helperFails) {
            failed.set(true);
            BoundedParallelPassTest.<RuntimeException>sneakyThrow(injected);
          }
          while (!failed.get()) {
            Thread.onSpinWait();
          }
          Thread.sleep(20L);
        } catch (final InterruptedException interrupted) {
          throw new AssertionError(interrupted);
        } finally {
          inside.decrementAndGet();
        }
      });
      final Throwable thrown = assertThrows(Throwable.class, () -> pass.run(THREADS, 1));
      assertEquals(0, inside.get());
      assertTrue(pass.isQuiescent());
      if (injected instanceof IOException) {
        assertTrue(thrown instanceof SirixIOException);
        assertSame(injected, thrown.getCause());
      } else {
        assertSame(injected, thrown);
      }
    }
  }

  /** After a failure no further element is started. */
  @Test
  void aFailureEndsThePass() {
    final AtomicInteger started = new AtomicInteger();
    assertThrows(IllegalStateException.class, () -> new BoundedParallelPass(100, number -> {
      started.incrementAndGet();
      if (number == 3) {
        throw new IllegalStateException();
      }
    }).run(_ -> {
    }, 2));
    assertEquals(4, started.get());
  }

  @Test
  void aHelperThatStandsStillIsGivenUpAndThePassTellsWhenItHasLeft() throws Exception {
    System.setProperty(CommitStallTime.PROPERTY, "40");
    final Thread caller = Thread.currentThread();
    final CountDownLatch helperInside = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicReference<Thread> helper = new AtomicReference<>();
    final BoundedParallelPass pass = new BoundedParallelPass(50, _ -> {
      try {
        if (Thread.currentThread() == caller) {
          helperInside.await();
        } else {
          helper.set(Thread.currentThread());
          helperInside.countDown();
          release.await();
        }
      } catch (final InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
    });
    final SirixIOException stalled = assertThrows(SirixIOException.class, () -> pass.run(THREADS, 1));
    assertTrue(stalled.getMessage().contains("40 ms"), stalled::getMessage);
    assertNull(stalled.getCause());
    assertFalse(pass.isQuiescent());
    release.countDown();
    helper.get().join();
    assertTrue(pass.isQuiescent());
  }

  @Test
  void aSizeBelowZeroIsRefused() {
    assertThrows(IllegalArgumentException.class, () -> new BoundedParallelPass(-1, _ -> {
    }));
  }

  /** While the caller does something else, the helpers can do everything. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2, 5})
  void helpersThatBeginEarlyDoTheWorkOfTheCaller(final int size) {
    final AtomicInteger asked = new AtomicInteger();
    final AtomicIntegerArray seen = new AtomicIntegerArray(size);
    final BoundedParallelPass pass = new BoundedParallelPass(size, seen::incrementAndGet);
    pass.start(helper -> {
      asked.incrementAndGet();
      helper.run();
    }, 3);
    assertEquals(Math.min(size, 3), asked.get());
    for (int index = 0; index < size; index++) {
      assertEquals(1, seen.get(index));
    }
    assertFalse(pass.isQuiescent(), "a helper could still enter");
    pass.finish(STALL_NANOS);
    for (int index = 0; index < size; index++) {
      assertEquals(1, seen.get(index));
    }
    assertTrue(pass.isQuiescent());
  }

  /** The failure of a helper is not lost while the caller does something else. */
  @Test
  void aFailureBeforeTheCallerFinishesIsReportedByItsFinish() {
    final AtomicInteger started = new AtomicInteger();
    final IllegalStateException injected = new IllegalStateException();
    final BoundedParallelPass pass = new BoundedParallelPass(10, _ -> {
      started.incrementAndGet();
      throw injected;
    });
    pass.start(Runnable::run, 2);
    assertSame(injected, assertThrows(IllegalStateException.class, () -> pass.finish(STALL_NANOS)));
    assertEquals(1, started.get());
  }

  /**
   * An abandoned pass starts no further element, not even one of a helper that comes late, and its
   * end finds nobody inside.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anAbandonedPassWaitsForTheHelperInsideAndTakesNothingMore(final boolean fails) throws Exception {
    final AtomicInteger started = new AtomicInteger();
    final AtomicBoolean left = new AtomicBoolean();
    final CountDownLatch inside = new CountDownLatch(1);
    final CountDownLatch abandoned = new CountDownLatch(1);
    final BoundedParallelPass pass = new BoundedParallelPass(10, _ -> {
      started.incrementAndGet();
      inside.countDown();
      try {
        abandoned.await();
        Thread.sleep(50L);
      } catch (final InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
      left.set(true);
      if (fails) {
        throw new IllegalStateException("nobody asks for it");
      }
    });
    final List<Runnable> late = new ArrayList<>();
    pass.start(helper -> {
      if (late.isEmpty()) {
        THREADS.execute(helper);
      }
      late.add(helper);
    }, 2);
    inside.await();
    abandoned.countDown();
    pass.abandon(STALL_NANOS);
    assertTrue(left.get(), "the helper was inside");
    assertTrue(pass.isQuiescent());
    late.getLast().run();
    assertEquals(1, started.get());
  }

  @Test
  void aPassThatHasEndedCannotBeAbandonedAgain() {
    final AtomicInteger done = new AtomicInteger();
    final BoundedParallelPass pass = new BoundedParallelPass(3, _ -> done.incrementAndGet());
    pass.finish(STALL_NANOS);
    pass.abandon(STALL_NANOS);
    assertTrue(pass.isQuiescent());
    assertEquals(3, done.get());
  }

  /** The caller sleeps up to the end of the stall time; every helper that leaves wakes it. */
  @Test
  @Timeout(value = 20, threadMode = ThreadMode.SEPARATE_THREAD)
  void aHelperThatLeavesWakesTheCaller() throws Exception {
    final Thread caller = Thread.currentThread();
    final CountDownLatch inside = new CountDownLatch(3);
    final BoundedParallelPass pass = new BoundedParallelPass(3, _ -> {
      inside.countDown();
      while (caller.getState() != Thread.State.TIMED_WAITING) {
        Thread.onSpinWait();
      }
    });
    pass.start(THREADS, 3);
    inside.await();
    pass.finish(TimeUnit.DAYS.toNanos(1));
    assertTrue(pass.isQuiescent());
  }

  /** Helpers that leave one by one are progress, and an interrupt does not end the wait. */
  @Test
  void slowHelpersAreWaitedForAndAnInterruptIsKept() {
    System.setProperty(CommitStallTime.PROPERTY, "3000");
    final Thread caller = Thread.currentThread();
    final CountDownLatch helpersInside = new CountDownLatch(3);
    final AtomicInteger done = new AtomicInteger();
    final AtomicInteger order = new AtomicInteger();
    new BoundedParallelPass(4, _ -> {
      try {
        if (Thread.currentThread() == caller) {
          helpersInside.await();
          caller.interrupt();
        } else {
          helpersInside.countDown();
          Thread.sleep(80L * order.incrementAndGet());
        }
        done.incrementAndGet();
      } catch (final InterruptedException interrupted) {
        throw new AssertionError(interrupted);
      }
    }).run(THREADS, 3);
    assertTrue(Thread.interrupted());
    assertEquals(4, done.get());
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "-1", "soon", ""})
  void aStallTimeThatIsNoPositiveNumberIsTheDefault(final String configured) {
    System.setProperty(CommitStallTime.PROPERTY, configured);
    assertEquals(120_000_000_000L, CommitStallTime.nanos());
  }

  @Test
  void aLookIsNeverLongerThanTheStallTime() {
    System.setProperty(CommitStallTime.PROPERTY, "7");
    assertEquals(7_000_000L, CommitStallTime.nanos());
    assertEquals(7_000_000L, CommitStallTime.lookNanos(CommitStallTime.nanos()));
    assertEquals(50_000_000L, CommitStallTime.lookNanos(120_000_000_000L));
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(final Throwable failure) throws T {
    throw (T) failure;
  }
}
