/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.trx.page.BoundedParallelPass;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.ints.IntComparator;

import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;

/**
 * Sorts the entries of a bulk build together with threads of the common pool, without depending on
 * them. {@code spec: TXN-707} clause 6
 *
 * <p>
 * The parallel sort of fastutil forks a part and joins it; a pool thread that dies with the part
 * leaves the build, and the commit it belongs to, waiting forever. Here each step is a
 * {@link BoundedParallelPass}: the range is split in two, the halves are split at the same time,
 * and so on, and then the parts are sorted. That is the work of the same quicksort in another
 * order.
 */
final class BoundedParallelSort {

  /** Up to this size one thread sorts a range alone. */
  static final int SEQUENTIAL_SIZE = 12_288;

  /** More parts than threads, so that an uneven split leaves no thread idle. */
  private static final int PARTS_PER_THREAD = 4;

  /** So many values of a range vote for the value that splits it. */
  private static final int SAMPLE = 9;

  private BoundedParallelSort() {
    throw new AssertionError("static utility");
  }

  /**
   * Sorts an array with the help of the common pool.
   *
   * @param values the array
   * @param order a total order that several threads may ask at the same time. Values that it holds
   *        for equal are sorted, but at more cost than by a quicksort that sets them aside; an index
   *        has none.
   */
  static void sort(final int[] values, final IntComparator order) {
    sort(values, order, ForkJoinPool.commonPool(), ForkJoinPool.getCommonPoolParallelism());
  }

  /**
   * Sorts an array.
   *
   * @param values the array
   * @param order a total order that several threads may ask at the same time
   * @param pool runs the helpers; whatever it does with them, the array is sorted
   * @param helpers how many threads of the pool may take part
   */
  static void sort(final int[] values, final IntComparator order, final Executor pool, final int helpers) {
    final int size = values.length;
    int parts = 1;
    while (parts <= helpers * PARTS_PER_THREAD && size / parts > SEQUENTIAL_SIZE) {
      parts <<= 1;
    }
    if (parts == 1) {
      IntArrays.quickSort(values, order);
      return;
    }
    final int[] starts = new int[parts + 1];
    starts[parts] = size;
    // The first split is one element, which needs no pass.
    starts[parts >> 1] = split(values, 0, size, order);
    for (int width = parts >> 1; width > 1; width >>= 1) {
      final int parent = width;
      new BoundedParallelPass(parts / parent, range -> {
        final int first = range * parent;
        starts[first + (parent >> 1)] = split(values, starts[first], starts[first + parent], order);
      }).run(pool, helpers);
    }
    new BoundedParallelPass(parts, part -> IntArrays.quickSort(values, starts[part], starts[part + 1], order)).run(pool,
        helpers);
  }

  /**
   * Moves the values of a range so that none in front of the returned index comes after one behind
   * it.
   */
  private static int split(final int[] values, final int from, final int to, final IntComparator order) {
    final int step = (to - from) / SAMPLE;
    if (step == 0) {
      return to; // too few to split: the part behind stays empty
    }
    // The median of three medians of three, as in the quicksort of fastutil.
    final int median =
        median(medianOfThree(values, from, step, order), medianOfThree(values, from + 3 * step, step, order),
            medianOfThree(values, from + 6 * step, step, order), order);
    int left = from;
    int right = to - 1;
    while (left <= right) {
      while (order.compare(values[left], median) < 0) {
        left++;
      }
      while (order.compare(values[right], median) > 0) {
        right--;
      }
      if (left <= right) {
        final int value = values[left];
        values[left++] = values[right];
        values[right--] = value;
      }
    }
    return left;
  }

  private static int medianOfThree(final int[] values, final int from, final int step, final IntComparator order) {
    return median(values[from], values[from + step], values[from + 2 * step], order);
  }

  private static int median(final int a, final int b, final int c, final IntComparator order) {
    return last(first(a, b, order), first(last(a, b, order), c, order), order);
  }

  private static int first(final int a, final int b, final IntComparator order) {
    return order.compare(a, b) < 0
        ? a
        : b;
  }

  private static int last(final int a, final int b, final IntComparator order) {
    return order.compare(a, b) < 0
        ? b
        : a;
  }
}
