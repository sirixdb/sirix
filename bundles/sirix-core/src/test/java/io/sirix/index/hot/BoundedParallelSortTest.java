/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.ints.IntComparator;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The order of a bulk build does not depend on the threads that help to find it (TXN-707). */
@Verifies("TXN-707")
final class BoundedParallelSortTest {

  private static final Executor THREADS = task -> Thread.ofPlatform().daemon().start(task);

  private enum Shape {
    RANDOM, FEW_VALUES, ASCENDING, DESCENDING, EQUAL, ORGAN_PIPE;

    int[] values(final int size, final long seed) {
      final Random random = new Random(seed);
      final int[] values = new int[size];
      for (int i = 0; i < size; i++) {
        values[i] = switch (this) {
          case RANDOM -> random.nextInt();
          case FEW_VALUES -> random.nextInt(3);
          case ASCENDING -> i;
          case DESCENDING -> -i;
          case EQUAL -> 7;
          case ORGAN_PIPE -> Math.min(i, size - i);
        };
      }
      return values;
    }
  }

  private enum Pool {
    HEALTHY {
      @Override
      Executor pool() {
        return THREADS;
      }
    },
    LOSES_EVERY_TASK {
      @Override
      Executor pool() {
        return _ -> {
        };
      }
    },
    LOSES_EVERY_SECOND_TASK {
      @Override
      Executor pool() {
        final AtomicInteger tasks = new AtomicInteger();
        return task -> {
          if (tasks.getAndIncrement() % 2 == 0) {
            THREADS.execute(task);
          }
        };
      }
    },
    REFUSES {
      @Override
      Executor pool() {
        return _ -> {
          throw new RejectedExecutionException("injected");
        };
      }
    };

    abstract Executor pool();
  }

  /** The model is the sort of the JDK. */
  @Property(tries = 300)
  void itSortsWhateverBecomesOfTheHelpers(@ForAll final Shape shape, @ForAll final Pool pool,
      @ForAll @IntRange(max = 100_000) final int size, @ForAll @IntRange(max = 16) final int helpers,
      @ForAll final long seed) {
    final int[] values = shape.values(size, seed);
    final int[] expected = values.clone();
    Arrays.sort(expected);
    BoundedParallelSort.sort(values, Integer::compare, pool.pool(), helpers);
    assertArrayEquals(expected, values);
  }

  @Property(tries = 40)
  void sizesAroundTheLimitsAreSorted(@ForAll final Shape shape, @ForAll @IntRange(min = -2, max = 2) final int off,
      @ForAll @IntRange(min = 1, max = 5) final int parts) {
    final int[] values = shape.values(BoundedParallelSort.SEQUENTIAL_SIZE * parts + off, 1L);
    final int[] expected = values.clone();
    Arrays.sort(expected);
    BoundedParallelSort.sort(values, Integer::compare, THREADS, 3);
    assertArrayEquals(expected, values);
  }

  /** The failure of a helper reaches the caller, after every helper has left. */
  @Test
  void theFailureOfTheOrderIsReported() {
    final IllegalStateException failure = new IllegalStateException("injected");
    final AtomicInteger comparisons = new AtomicInteger();
    final IntComparator failing = (a, b) -> {
      if (comparisons.incrementAndGet() == 200_000) {
        throw failure;
      }
      return Integer.compare(a, b);
    };
    assertSame(failure, assertThrows(IllegalStateException.class,
        () -> BoundedParallelSort.sort(Shape.RANDOM.values(100_000, 3L), failing, THREADS, 3)));
    final int after = comparisons.get();
    Thread.yield();
    assertTrue(comparisons.get() == after, "no helper goes on");
  }

  /** A sort that helpers share is one that several threads really do. */
  @Test
  void helpersTakePart() {
    final Thread caller = Thread.currentThread();
    final CountDownLatch helped = new CountDownLatch(1);
    final IntComparator order = (a, b) -> {
      if (Thread.currentThread() != caller) {
        helped.countDown();
      } else if (helped.getCount() != 0 && comparisonsOfTheCaller++ > 150_000) {
        Thread.yield();
      }
      return Integer.compare(a, b);
    };
    final int[] values = Shape.RANDOM.values(1 << 20, 5L);
    BoundedParallelSort.sort(values, order, THREADS, 3);
    assertTrue(helped.getCount() == 0, "a helper took a part");
  }

  private int comparisonsOfTheCaller;
}
