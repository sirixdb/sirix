/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import java.util.concurrent.TimeUnit;

/**
 * How long a commit waits for another thread that makes no progress before it gives up on it.
 * {@code spec: TXN-707}
 */
public final class CommitStallTime {

  /** The system property that sets the time in milliseconds; it is read when a wait begins. */
  public static final String PROPERTY = "sirix.commit.stallTimeoutMillis";

  /** The limit of the asynchronous flush, too. */
  static final long DEFAULT_MILLIS = 120_000L;

  /** How often a waiting thread looks whether the other one has ended or has got further. */
  private static final long LONGEST_LOOK_NANOS = TimeUnit.MILLISECONDS.toNanos(50L);

  private CommitStallTime() {
    throw new AssertionError("static utility");
  }

  /**
   * The time in nanoseconds.
   *
   * @return the configured time; the default for a value that is no positive number
   */
  public static long nanos() {
    final long millis = Long.getLong(PROPERTY, DEFAULT_MILLIS);
    return TimeUnit.MILLISECONDS.toNanos(millis > 0L
        ? millis
        : DEFAULT_MILLIS);
  }

  /**
   * How long to wait before looking at the other thread again.
   *
   * @param stallNanos the time {@link #nanos()} returned
   * @return at most {@code stallNanos}
   */
  public static long lookNanos(final long stallNanos) {
    return Math.min(stallNanos, LONGEST_LOOK_NANOS);
  }
}
