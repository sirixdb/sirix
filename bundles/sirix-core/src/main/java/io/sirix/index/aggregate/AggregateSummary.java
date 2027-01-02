package io.sirix.index.aggregate;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

/** Exact integer summaries. Signed 128-bit sums cover every long lane over a long record count. */
public final class AggregateSummary {
  /** The values of one lane among the totals: present values, low and high half of the sum. */
  private static final int TOTALS = 3;

  private final int lanes;
  /**
   * The record count, then the totals of each lane. A point read adds the totals of its parts here,
   * in the order of the stored rows, so that an answer is not copied from one array into three.
   */
  private final long[] totals;
  /** Minimum and maximum of each lane. */
  private final long[] extrema;

  public AggregateSummary(final int lanes) {
    if (lanes < 0 || lanes > 16) {
      throw new IllegalArgumentException("Invalid aggregate lane count: " + lanes);
    }
    this.lanes = lanes;
    totals = new long[1 + TOTALS * lanes];
    extrema = new long[2 * lanes];
    for (int lane = 0; lane < lanes; lane++) {
      extrema[2 * lane] = Long.MAX_VALUE;
      extrema[2 * lane + 1] = Long.MIN_VALUE;
    }
  }

  /**
   * The record count and the totals of each lane, for a reader in this package that adds in place.
   */
  long[] totals() {
    return totals;
  }

  void setExtrema(final int lane, final long minimum, final long maximum) {
    extrema[2 * lane] = minimum;
    extrema[2 * lane + 1] = maximum;
  }

  public int lanes() {
    return lanes;
  }

  public long count() {
    return totals[0];
  }

  // A lane is checked before its place is computed: the place of a lane far outside wraps around and
  // lies in the arrays again, at the record count or at another lane.
  public long present(final int lane) {
    return totals[1 + TOTALS * Objects.checkIndex(lane, lanes)];
  }

  public long min(final int lane) {
    return extrema[2 * Objects.checkIndex(lane, lanes)];
  }

  public long max(final int lane) {
    return extrema[2 * Objects.checkIndex(lane, lanes) + 1];
  }

  private long low(final int lane) {
    return totals[2 + TOTALS * lane];
  }

  private long high(final int lane) {
    return totals[3 + TOTALS * Objects.checkIndex(lane, lanes)];
  }

  public BigInteger sum(final int lane) {
    final byte[] bytes = new byte[16];
    ByteBuffer.wrap(bytes).putLong(high(lane)).putLong(low(lane));
    return new BigInteger(bytes);
  }

  public boolean sumFitsLong(final int lane) {
    return high(lane) == (low(lane) < 0
        ? -1
        : 0);
  }

  public long sumLongExact(final int lane) {
    if (!sumFitsLong(lane)) {
      throw new ArithmeticException("Aggregate sum exceeds a long");
    }
    return low(lane);
  }

  /** Merge into this caller-owned accumulator without allocation. */
  public void add(final AggregateSummary other) {
    if (other.lanes() != lanes()) {
      throw new IllegalArgumentException("Incompatible aggregate lane counts");
    }
    final long[] added = other.totals;
    totals[0] = Math.addExact(totals[0], added[0]);
    for (int lane = 0, at = 1; lane < lanes; lane++, at += TOTALS) {
      totals[at] = Math.addExact(totals[at], added[at]);
      final long previous = totals[at + 1];
      final long next = previous + added[at + 1];
      final long carry = Long.compareUnsigned(next, previous) < 0
          ? 1
          : 0;
      totals[at + 2] = totals[at + 2] + added[at + 2] + carry;
      totals[at + 1] = next;
      extrema[2 * lane] = Math.min(extrema[2 * lane], other.extrema[2 * lane]);
      extrema[2 * lane + 1] = Math.max(extrema[2 * lane + 1], other.extrema[2 * lane + 1]);
    }
  }

  /** Scan-owned packed rows share a backing array instead of per-group summaries and lane arrays. */
  public static final class Table {
    private final int lanes;
    private final int stride;
    private long[] data;
    private int size;

    public Table(final int lanes, final int initialCapacity) {
      if (lanes < 0 || lanes > 16 || initialCapacity < 0) {
        throw new IllegalArgumentException("Invalid aggregate table dimensions");
      }
      this.lanes = lanes;
      stride = 1 + 5 * lanes;
      if (initialCapacity > Integer.MAX_VALUE / stride) {
        throw new IllegalArgumentException("Aggregate table capacity is too large");
      }
      data = new long[initialCapacity * stride];
    }

    public int size() {
      return size;
    }

    public int lanes() {
      return lanes;
    }

    public int append(final AggregateSummary summary) {
      checkLanes(summary);
      if (size == Integer.MAX_VALUE / stride) {
        throw new IllegalStateException("Too many aggregate groups");
      }
      final int required = (size + 1) * stride;
      if (required > data.length) {
        final int capacity = (int) Math.min(Integer.MAX_VALUE / stride,
            Math.max((long) size + 1, Math.max(1L, (long) data.length / stride * 2)));
        data = Arrays.copyOf(data, capacity * stride);
      }
      final int row = size++;
      int offset = row * stride;
      data[offset++] = summary.totals[0];
      for (int lane = 0, at = 1; lane < lanes; lane++, at += TOTALS) {
        data[offset++] = summary.totals[at];
        data[offset++] = summary.totals[at + 1];
        data[offset++] = summary.totals[at + 2];
        data[offset++] = summary.extrema[2 * lane];
        data[offset++] = summary.extrema[2 * lane + 1];
      }
      return row;
    }

    /** Merge a transient summary before its caller reuses it for the next dictionary group. */
    public void add(final int row, final AggregateSummary summary) {
      checkLanes(summary);
      int offset = Objects.checkIndex(row, size) * stride;
      final long[] added = summary.totals;
      data[offset] = Math.addExact(data[offset], added[0]);
      offset++;
      for (int lane = 0, at = 1; lane < lanes; lane++, at += TOTALS, offset += 5) {
        data[offset] = Math.addExact(data[offset], added[at]);
        final long previous = data[offset + 1];
        final long next = previous + added[at + 1];
        final long carry = Long.compareUnsigned(next, previous) < 0
            ? 1
            : 0;
        data[offset + 1] = next;
        data[offset + 2] += added[at + 2] + carry;
        data[offset + 3] = Math.min(data[offset + 3], summary.extrema[2 * lane]);
        data[offset + 4] = Math.max(data[offset + 4], summary.extrema[2 * lane + 1]);
      }
    }

    /** Copy into caller-owned scratch; neither the row nor its backing array escapes. */
    public void read(final int row, final AggregateSummary destination) {
      checkLanes(destination);
      int offset = Objects.checkIndex(row, size) * stride;
      destination.totals[0] = data[offset++];
      for (int lane = 0, at = 1; lane < lanes; lane++, at += TOTALS) {
        destination.totals[at] = data[offset++];
        destination.totals[at + 1] = data[offset++];
        destination.totals[at + 2] = data[offset++];
        destination.extrema[2 * lane] = data[offset++];
        destination.extrema[2 * lane + 1] = data[offset++];
      }
    }

    private void checkLanes(final AggregateSummary summary) {
      if (summary.lanes() != lanes) {
        throw new IllegalArgumentException("Incompatible aggregate lane counts");
      }
    }
  }
}
