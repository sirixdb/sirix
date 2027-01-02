/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import org.jspecify.annotations.Nullable;

/**
 * What pages that were declined because of their new shapes would have saved, for each of these shapes
 * (FMT-265). A shape is stored once this pays for it.
 *
 * <p>
 * Shapes are told apart by 51 bits of their hash, and the table forgets when it is full. Both can only
 * change when a shape is stored and never what is read. It takes no memory before a page is declined.
 */
public final class ShapeCredits {

  private static final int WAYS = 4;
  private static final int BUCKETS = 1 << 11;
  /** The low bits of an entry are the credit in bytes, the others are those of the hash. */
  private static final long CREDIT = (1L << 24) - 1;

  private long @Nullable [] entries;

  /** What is left to pay for a shape of so many bytes. */
  synchronized int missing(final long hash, final int bytes) {
    final long[] table = entries;
    if (table == null) {
      return bytes;
    }
    final int at = find(table, hash);
    return at < 0
        ? bytes
        : (int) Math.max(0, bytes - (table[at] & CREDIT));
  }

  /** Whether there is an account with something on it. */
  synchronized boolean has(final long hash) {
    final long[] table = entries;
    if (table == null) {
      return false;
    }
    final int at = find(table, hash);
    return at >= 0 && (table[at] & CREDIT) != 0;
  }

  /** Put an amount on the account of a shape. */
  synchronized void add(final long hash, final int bytes) {
    long[] table = entries;
    if (table == null) {
      table = new long[BUCKETS * WAYS];
      entries = table;
    }
    int at = find(table, hash);
    long credit = bytes;
    if (at < 0) {
      at = smallest(table, bucket(hash));
    } else {
      credit += table[at] & CREDIT;
    }
    table[at] = hash & ~CREDIT | Math.min(credit, CREDIT);
  }

  private static int bucket(final long hash) {
    return ((int) hash & BUCKETS - 1) * WAYS;
  }

  private static int find(final long[] table, final long hash) {
    final int first = bucket(hash);
    for (int at = first; at < first + WAYS; at++) {
      // An empty place equals a hash whose high bits are 0. It holds nothing, and it is where that shape goes.
      if ((table[at] & ~CREDIT) == (hash & ~CREDIT)) {
        return at;
      }
    }
    return -1;
  }

  /** The place in a bucket with the smallest credit, which an empty one has. */
  private static int smallest(final long[] table, final int first) {
    int smallest = first;
    for (int at = first + 1; at < first + WAYS; at++) {
      if ((table[at] & CREDIT) < (table[smallest] & CREDIT)) {
        smallest = at;
      }
    }
    return smallest;
  }
}
