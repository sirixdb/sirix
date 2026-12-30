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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The page serialization that a commit shares with a pool ends whatever the pool does (TXN-707
 * clause 6).
 */
@Isolated
@Timeout(value = 120, threadMode = ThreadMode.SEPARATE_THREAD)
@Verifies("TXN-707")
final class BoundedParallelPassTest {

  private static final Executor THREADS = task -> Thread.ofPlatform().daemon().start(task);

  @AfterEach
  void restore() {
    System.clearProperty(CommitStallTime.PROPERTY);
  }

  private static List<Integer> numbers(final int size) {
    return IntStream.range(0, size).boxed().toList();
  }

  @Property(tries = 200)
  void everyElementIsHandedOutOnce(@ForAll @IntRange(max = 300) final int size,
      @ForAll @IntRange(max = 6) final int helpers) {
    final AtomicIntegerArray seen = new AtomicIntegerArray(size);
    final BoundedParallelPass<Integer> pass = new BoundedParallelPass<>(numbers(size), seen::incrementAndGet);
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
    new BoundedParallelPass<>(numbers(size), _ -> {
    }).run(_ -> asked.incrementAndGet(), 3);
    assertEquals(Math.clamp(size - 1L, 0, 3), asked.get());
  }

  /** The caller neither waits for a helper that never starts nor lets one in that starts too late. */
  @Test
  void aHelperThatIsNeverRunIsNotWaitedForAndFindsTheDoorClosed() {
    final List<Runnable> kept = new ArrayList<>();
    final AtomicInteger done = new AtomicInteger();
    final BoundedParallelPass<Integer> pass = new BoundedParallelPass<>(numbers(10), _ -> done.incrementAndGet());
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
      new BoundedParallelPass<>(numbers(10), _ -> done.incrementAndGet()).run(task -> {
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
      final BoundedParallelPass<Integer> pass = new BoundedParallelPass<>(numbers(1000), _ -> {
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
    assertThrows(IllegalStateException.class, () -> new BoundedParallelPass<>(numbers(100), number -> {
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
    final BoundedParallelPass<Integer> pass = new BoundedParallelPass<>(numbers(50), _ -> {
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

  /** Helpers that leave one by one are progress, and an interrupt does not end the wait. */
  @Test
  void slowHelpersAreWaitedForAndAnInterruptIsKept() {
    System.setProperty(CommitStallTime.PROPERTY, "3000");
    final Thread caller = Thread.currentThread();
    final CountDownLatch helpersInside = new CountDownLatch(3);
    final AtomicInteger done = new AtomicInteger();
    final AtomicInteger order = new AtomicInteger();
    new BoundedParallelPass<>(numbers(4), _ -> {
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
