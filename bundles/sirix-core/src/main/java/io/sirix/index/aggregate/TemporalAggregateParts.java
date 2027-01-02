package io.sirix.index.aggregate;

import io.sirix.index.changelog.TemporalAggregateCatchUpBudget;
import it.unimi.dsi.fastutil.objects.Object2LongOpenHashMap;
import java.io.ByteArrayOutputStream;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrays;
import it.unimi.dsi.fastutil.longs.Long2LongRBTreeMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectRBTreeMap;
import io.sirix.index.aggregate.TemporalAggregatePacking.Output;
import io.sirix.page.pax.HeapBits;
import io.sirix.page.pax.HeapBits.Appender;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static io.sirix.index.aggregate.TemporalAggregatePacking.bits;
import static io.sirix.index.aggregate.TemporalAggregatePacking.countThrough;
import static io.sirix.index.aggregate.TemporalAggregatePacking.fieldAt;
import static io.sirix.index.aggregate.TemporalAggregatePacking.halfSum;
import static io.sirix.index.aggregate.TemporalAggregatePacking.numberBefore;
import static io.sirix.index.aggregate.TemporalAggregatePacking.numberSize;
import static io.sirix.index.aggregate.TemporalAggregatePacking.octetAt;
import static io.sirix.index.aggregate.TemporalAggregatePacking.wordAt;
import static io.sirix.index.aggregate.TemporalAggregatePacking.zigzag;

/**
 * Immutable group parts: endpoint prefix sums and compact, signed extrema-frequency vectors.
 *
 * <p>
 * FMT-601 and FMT-604 own the stored bytes. Every number is a base and a difference of just enough
 * bits, and every read decodes the one field it needs where it lies. The widths and the lengths of
 * the bases lie at places that the kind of the part and the declared lanes fix ({@link Layout}), so
 * a read finds the columns it was asked for without decoding the others.
 */
public final class TemporalAggregateParts {
  public static final int CHUNK_BYTES = 2048;
  public static final int FAN_IN = 16;
  public static final int MAX_TIERS = 6;
  public static final int MAX_PARTS = 1 + (FAN_IN - 1) * MAX_TIERS;
  /** Neighbouring chunks share eight bytes, so a field of up to 64 bits never needs both. */
  private static final int CHUNK_STRIDE = CHUNK_BYTES - Long.BYTES;
  private static final long STRIDE_BITS = (long) CHUNK_STRIDE << 3;
  /**
   * Largest shift and widest column of coordinates and identities, for a domain of 2^62 (FMT-604).
   */
  private static final int MAX_SHIFT = 62;
  private static final int COORDINATE_BITS = 63;
  private static final byte[] NO_BYTES = {};
  private static final long[] NO_VALUES = {};
  private static final int TREE = 1;
  private static final int CANDIDATES = 2;
  public static final int MAX_RAW_CHANGES = 64;
  private static final int CANDIDATE_LIMIT = 32;
  private static final int[] NO_POSITIONS = {};
  /** Limits of the octets of a part (FMT-604). */
  private static final int NUMBER_BITS = Long.SIZE;
  private static final int SUM_BITS = 2 * Long.SIZE;
  private static final int SIZE_BITS = Integer.SIZE - 1;
  private static final String TRUNCATED = "Truncated temporal aggregate part";
  private static final String ABOVE_LIMIT = "Temporal aggregate width or count above its limit";
  private static final String OUTSIDE_DOMAIN = "Temporal aggregate endpoint outside the domain";
  /** What {@link #totals} found: a first chunk of full size, no row at or before the point, a row. */
  private static final int FULL_CHUNK = 0;
  private static final int NO_ROW = 1;
  private static final int ROW = 2;
  /** Reads of a lent chunk before a leaf that keeps changing hands is given up. */
  private static final int LENT_ATTEMPTS = 16;
  /** Every lane, for a read that asks for all of them. */
  public static final long ALL_LANES = -1L;

  @FunctionalInterface
  public interface Store {
    /** The bytes of one chunk, or null if it is not stored; a reader refuses the part then. */
    byte @Nullable [] read(long part, int chunk);
  }

  /**
   * A store that also lends the first chunk of a part where it is stored, so that a read of totals
   * copies nothing. What is read from a lent chunk counts only after {@link #lentIsStored()} said
   * yes: the page behind it may have been given to other content meanwhile.
   */
  public interface LendingStore extends Store {
    /** The first chunk of a part, to be read until the next call of this store, or null. */
    @Nullable
    MemorySegment lend(long part);

    /** Whether every byte read from the chunk lent last was a stored byte of that chunk. */
    boolean lentIsStored();
  }

  /** Number of chunks that hold a part of this length. */
  public static int chunkCount(final int length) {
    return Math.max(1, (int) (((long) length - Long.BYTES + CHUNK_STRIDE - 1) / CHUNK_STRIDE));
  }

  /** The bytes of one chunk of an encoded part. */
  public static byte[] chunk(final byte[] part, final int chunk) {
    final int start = Math.multiplyExact(chunk, CHUNK_STRIDE);
    return Arrays.copyOfRange(part, start, (int) Math.min(part.length, (long) start + CHUNK_BYTES));
  }

  private final int height;
  private final int lanes;
  /** Whether a lane keeps extrema. */
  private final boolean[] extrema;
  /** Whether a lane keeps a sum. */
  private final boolean[] summed;
  private final int extremaLanes;
  /** Totals of all lanes at one endpoint: one for each lane, and two more for its sum. */
  private final int totalsPerEndpoint;
  /** One bit for each declared lane, and of these the lanes that keep extrema. */
  private final long declaredLanes;
  private final long extremaLanesMask;
  private final Layout treeLayout;
  private final Layout candidateLayout;

  public TemporalAggregateParts(final TemporalAggregateSpec spec, final int height) {
    Objects.requireNonNull(spec);
    if (height < 2 || height > 62) {
      throw new IllegalArgumentException("Invalid aggregate domain height");
    }
    this.height = height;
    lanes = spec.lanes().size();
    extrema = new boolean[lanes];
    summed = new boolean[lanes];
    int withExtrema = 0;
    int totals = lanes;
    for (int lane = 0; lane < lanes; lane++) {
      extrema[lane] = spec.lanes().get(lane).hasExtrema();
      if (extrema[lane]) {
        withExtrema++;
      }
      summed[lane] = (spec.lanes().get(lane).operations() & TemporalAggregateSpec.SUM) != 0;
      if (summed[lane]) {
        totals += 2;
      }
    }
    extremaLanes = withExtrema;
    totalsPerEndpoint = totals;
    long kept = 0;
    for (int lane = 0; lane < lanes; lane++) {
      if (extrema[lane]) {
        kept |= 1L << lane;
      }
    }
    extremaLanesMask = kept;
    declaredLanes = lanes == Long.SIZE
        ? ALL_LANES
        : (1L << lanes) - 1;
    treeLayout = new Layout(TREE, height, summed, extrema);
    candidateLayout = new Layout(CANDIDATES, height, summed, extrema);
  }

  /**
   * Where the octets and the lengths of one kind of part lie (FMT-601). Both follow from the kind and
   * the declared lanes alone, so one layout serves every part of its kind, and a reader needs neither
   * the fields before the one it wants nor a table of positions.
   *
   * <p>
   * The lengths are taken sixteen at a time, as the half bytes of one word: one test says whether any
   * of them is above 8, one multiplication adds them up, and a shift gives each of them.
   */
  private static final class Layout {
    private static final long LOW_THREE = 0x7777777777777777L;
    private static final long HALF_TOPS = 0x8888888888888888L;
    private static final int PRELUDE_BYTES = 3;
    /** Lengths in one word. */
    private static final int WORD_NUMBERS = 2 * Long.BYTES;
    /** Kind, height and lane count as the low three bytes of the first word. */
    private final long prelude;
    private final int octets;
    private final int numbers;
    /** The first byte of the lengths, and the first byte behind them, where the numbers start. */
    private final int lengths;
    private final int fixed;
    /** Words of lengths, and the half bytes of the last of them that belong to no number. */
    private final int lengthWords;
    private final long unusedHalves;
    /** For each lane the place of its missing values width; the width of its sum follows it. */
    private final int[] totals;
    /** For each extrema lane the place of its first octet: the vector size width or the candidates. */
    private final int[] vectors;
    private final int identity;
    /** The number of the record count base, and of the first number behind the totals of the lanes. */
    private final int countNumber;
    private final int vectorNumber;

    private Layout(final int kind, final int height, final boolean[] summed, final boolean[] extrema) {
      final int lanes = summed.length;
      final boolean tree = kind == TREE;
      int withExtrema = 0;
      for (final boolean kept : extrema) {
        if (kept) {
          withExtrema++;
        }
      }
      int octet = PRELUDE_BYTES + 3;
      // Endpoints, in a tree with extrema nodes and vector bits, then the base of the coordinates.
      int number = tree && withExtrema != 0
          ? 4
          : 2;
      countNumber = number++;
      totals = new int[lanes];
      vectors = new int[lanes];
      for (int lane = 0; lane < lanes; lane++) {
        totals[lane] = octet++;
        number++;
        if (summed[lane]) {
          octet++;
          number += 2;
        }
      }
      vectorNumber = number;
      if (tree && withExtrema != 0) {
        identity = octet++;
        number++;
      } else {
        identity = -1;
      }
      for (int lane = 0; lane < lanes; lane++) {
        if (!extrema[lane]) {
          vectors[lane] = -1;
          continue;
        }
        vectors[lane] = octet;
        octet += tree
            ? 3
            : 2;
        number += tree
            ? 2
            : 1;
      }
      octets = octet - PRELUDE_BYTES;
      numbers = number;
      lengths = octet;
      fixed = lengths + (numbers + 1 >>> 1);
      lengthWords = fixed - lengths + Long.BYTES - 1 >>> 3;
      final int last = numbers - (lengthWords - 1) * WORD_NUMBERS;
      unusedHalves = last == WORD_NUMBERS
          ? 0
          : -1L << (last << 2);
      prelude = kind | (long) height << Byte.SIZE | (long) lanes << 2 * Byte.SIZE;
    }

    /**
     * The lengths of sixteen numbers, from number {@code 16 * index} on, the first in the lowest half
     * byte. The last word is shorter: it is loaded so that it ends with the lengths, and what lies
     * before them is shifted out. A part has at least eight bytes before its numbers.
     */
    private long lengths(final byte[] bytes, final int index) {
      final int start = lengths + (index << 3);
      final int beyond = start + Long.BYTES - fixed;
      return beyond <= 0
          ? wordAt(bytes, start)
          : wordAt(bytes, fixed - Long.BYTES) >>> (beyond << 3);
    }

    /**
     * Checks every length of a part that has {@link #fixed} bytes at least and returns the bytes of all
     * of its numbers.
     *
     * @param first the first word of lengths
     */
    private int check(final byte[] bytes, final long first) {
      long word = first;
      int total = 0;
      for (int index = 1; index < lengthWords; index++) {
        total += checked(word);
        word = lengths(bytes, index);
      }
      if ((word & unusedHalves) != 0) {
        throw new IllegalStateException("Temporal aggregate length without a number");
      }
      return total + checked(word);
    }

    /** The sum of sixteen lengths, none of which is above 8. */
    private static int checked(final long word) {
      // The top bit of a half byte: its low three bits are not all zero. With its own top bit it is 9 or
      // more.
      if (((word & LOW_THREE) + LOW_THREE & word & HALF_TOPS) != 0) {
        throw new IllegalStateException("Temporal aggregate length above 8");
      }
      return halfSum(word);
    }

    /**
     * Bytes of a number, 0 to 8: its half byte among the lengths.
     *
     * @param first the first word of lengths, which has the numbers 0 to 15
     */
    private int length(final byte[] bytes, final long first, final int number) {
      return number < WORD_NUMBERS
          ? (int) (first >>> (number << 2)) & 0xF
          : bytes[lengths + (number >>> 1)] >>> ((number & 1) << 2) & 0xF;
    }

    /** The first byte of a number: the lengths before it, added up a word at a time. */
    private int start(final byte[] bytes, final long first, final int number) {
      if (number < WORD_NUMBERS) {
        return fixed + halfSum(first & (1L << (number << 2)) - 1);
      }
      int total = fixed + halfSum(first);
      final int last = number >>> 4;
      for (int index = 1; index < last; index++) {
        total += halfSum(lengths(bytes, index));
      }
      final int inside = (number & WORD_NUMBERS - 1) << 2;
      return inside == 0
          ? total
          : total + halfSum(lengths(bytes, last) & (1L << inside) - 1);
    }

    /** {@link #lengths(byte[], int)} of a lent chunk. */
    private long lengths(final MemorySegment bytes, final int index) {
      final int start = lengths + (index << 3);
      final int beyond = start + Long.BYTES - fixed;
      return beyond <= 0
          ? wordAt(bytes, start)
          : wordAt(bytes, (long) fixed - Long.BYTES) >>> (beyond << 3);
    }

    /** {@link #check(byte[], long)} of a lent chunk. */
    private int check(final MemorySegment bytes, final long first) {
      long word = first;
      int total = 0;
      for (int index = 1; index < lengthWords; index++) {
        total += checked(word);
        word = lengths(bytes, index);
      }
      if ((word & unusedHalves) != 0) {
        throw new IllegalStateException("Temporal aggregate length without a number");
      }
      return total + checked(word);
    }

    /** {@link #length(byte[], long, int)} of a lent chunk. */
    private int length(final MemorySegment bytes, final long first, final int number) {
      return number < WORD_NUMBERS
          ? (int) (first >>> (number << 2)) & 0xF
          : octetAt(bytes, (long) lengths + (number >>> 1)) >>> ((number & 1) << 2) & 0xF;
    }
  }

  /**
   * The octets and the numbers of one part in the order of FMT-601, kept until the size of the slot
   * is known. What is not given is 0, as a column without rows has it.
   */
  private static final class Descriptor {
    private final Layout layout;
    private final byte[] octets;
    private final long[] numbers;
    private int octetCount;
    private int numberCount;

    private Descriptor(final Layout layout) {
      this.layout = layout;
      octets = new byte[layout.octets];
      numbers = new long[layout.numbers];
    }

    private Descriptor octet(final int value) {
      octets[octetCount++] = (byte) value;
      return this;
    }

    private Descriptor unsigned(final long value) {
      numbers[numberCount++] = value;
      return this;
    }

    private Descriptor signed(final long value) {
      return unsigned(zigzag(value));
    }

    /** A slot of the final size, filled up to its packed region. */
    private Output open(final long packedBits) {
      int size = layout.fixed;
      for (final long number : numbers) {
        size += numberSize(number);
      }
      final Output out = new Output(size, packedBits).octet((int) layout.prelude)
                                                     .octet((int) (layout.prelude >>> Byte.SIZE))
                                                     .octet((int) (layout.prelude >>> 2 * Byte.SIZE));
      for (final byte octet : octets) {
        out.octet(octet);
      }
      for (int number = 0; number < numbers.length; number += 2) {
        out.octet(numberSize(numbers[number]) | (number + 1 < numbers.length
            ? numberSize(numbers[number + 1]) << 4
            : 0));
      }
      for (final long number : numbers) {
        out.number(number);
      }
      return out;
    }
  }

  /** Signed prefix arithmetic; only a final checkpoint or query result needs nonnegative counts. */
  private final class Sums {
    private final long[] data;

    private Sums() {
      data = new long[1 + 3 * lanes];
    }

    /** Totals that are added where the answer of a point read keeps them. */
    private Sums(final long[] totals) {
      data = totals;
    }

    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private void row(final long[] values, final long mask, final int sign) {
      data[0] = Math.addExact(data[0], sign);
      for (int lane = 0; lane < lanes; lane++) {
        if ((mask & (1L << lane)) == 0) {
          continue;
        }
        final int offset = 1 + 3 * lane;
        data[offset] = Math.addExact(data[offset], sign);
        if (summed[lane]) {
          final long value = values[lane];
          addWide(offset + 1, sign > 0
              ? value
              : -value,
              sign > 0
                  ? (value < 0
                      ? -1
                      : 0)
                  : (value == Long.MIN_VALUE
                      ? 0
                      : value > 0
                          ? -1
                          : 0));
        }
      }
    }

    /** Adds a row that {@link #totals} read, as far as it was asked for. */
    private void addRow(final long[] row, final long asked, final long askedSums) {
      data[0] = Math.addExact(data[0], row[0]);
      for (int lane = 0; lane < lanes; lane++) {
        final int offset = 1 + 3 * lane;
        if ((asked >>> lane & 1) != 0) {
          data[offset] = Math.addExact(data[offset], row[offset]);
        }
        if ((askedSums >>> lane & 1) != 0 && summed[lane]) {
          addWide(offset + 1, row[offset + 1], row[offset + 2]);
        }
      }
    }

    private void addWide(final int offset, final long low, final long high) {
      final long previous = data[offset];
      data[offset] += low;
      data[offset + 1] += high + (Long.compareUnsigned(data[offset], previous) < 0
          ? 1
          : 0);
    }

    private void add(final Sums other, final boolean subtract) {
      data[0] = subtract
          ? Math.subtractExact(data[0], other.data[0])
          : Math.addExact(data[0], other.data[0]);
      for (int lane = 0; lane < lanes; lane++) {
        final int offset = 1 + 3 * lane;
        data[offset] = subtract
            ? Math.subtractExact(data[offset], other.data[offset])
            : Math.addExact(data[offset], other.data[offset]);
        if (subtract) {
          final long low = -other.data[offset + 1];
          addWide(offset + 1, low, ~other.data[offset + 2] + (low == 0
              ? 1
              : 0));
        } else {
          addWide(offset + 1, other.data[offset + 1], other.data[offset + 2]);
        }
      }
    }

    /**
     * Clears the present values of every lane outside the first set, and the sums outside the second.
     */
    private void keep(final long present, final long sums) {
      for (int lane = 0; lane < lanes; lane++) {
        final int offset = 1 + 3 * lane;
        if ((present >>> lane & 1) == 0) {
          data[offset] = 0;
        }
        if ((sums >>> lane & 1) == 0) {
          data[offset + 1] = 0;
          data[offset + 2] = 0;
        }
      }
    }

    private Sums copy() {
      final Sums result = new Sums();
      System.arraycopy(data, 0, result.data, 0, data.length);
      return result;
    }

    private void validate() {
      if (data[0] < 0) {
        throw new IllegalStateException("Negative aggregate checkpoint count");
      }
      for (int lane = 0; lane < lanes; lane++) {
        final long present = data[1 + 3 * lane];
        if (present < 0 || present > data[0]) {
          throw new IllegalStateException("Invalid aggregate checkpoint presence");
        }
      }
    }
  }

  private static final class Node {
    private final long id;
    private final Long2LongRBTreeMap[] frequencies;
    private long head;
    private long left;
    private long right;

    private Node(final long id, final int lanes) {
      this.id = id;
      frequencies = new Long2LongRBTreeMap[lanes];
    }

    private boolean hasValues() {
      for (final Long2LongRBTreeMap values : frequencies) {
        if (values != null && !values.isEmpty()) {
          return true;
        }
      }
      return false;
    }
  }

  private record SignedInterval(int lane, long from, long to, long value) {
  }

  /**
   * Small commit operand: endpoint sums and coalesced value/interval multiplicities, no time tree.
   */
  public final class SummaryBuilder {
    private final Long2ObjectRBTreeMap<Sums> endpoints = new Long2ObjectRBTreeMap<>();
    private final Object2LongOpenHashMap<SignedInterval> intervals = new Object2LongOpenHashMap<>();
    private boolean oversized;

    public void add(final long from, final long to, final long[] values, final long mask, final int sign) {
      if (from < 0 || from >= to || to > (1L << height) || values.length != lanes || (mask >>> lanes) != 0
          || (sign != -1 && sign != 1)) {
        throw new IllegalArgumentException("Invalid temporal summary interval");
      }
      if (oversized) {
        return;
      }
      endpoint(from).row(values, mask, sign);
      endpoint(to).row(values, mask, -sign);
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane] && (mask & (1L << lane)) != 0) {
          frequency(new SignedInterval(lane, from, to, values[lane]), sign);
        }
      }
      if ((long) endpoints.size() + intervals.size() > 4096) {
        oversized = true;
        endpoints.clear();
        intervals.clear();
      }
    }

    private Sums endpoint(final long coordinate) {
      Sums sums = endpoints.get(coordinate);
      if (sums == null) {
        sums = new Sums();
        endpoints.put(coordinate, sums);
      }
      return sums;
    }

    private void frequency(final SignedInterval interval, final long delta) {
      final long count = Math.addExact(intervals.getLong(interval), delta);
      if (count == 0) {
        intervals.removeLong(interval);
      } else {
        intervals.put(interval, count);
      }
    }

    /** Null is a persisted oversized-operand marker; never allocate an unbounded encoding. */
    public byte @Nullable [] encode(final int limit) {
      if (limit < 16 || limit > 4096) {
        throw new IllegalArgumentException("Invalid summary byte limit");
      }
      return encodeSummary(limit);
    }

    /** Maintainer-owned folds are chunked by their store, independently of source operand limits. */
    public byte[] encodeFolded() {
      return Objects.requireNonNull(encodeSummary(Integer.MAX_VALUE));
    }

    private byte @Nullable [] encodeSummary(final int limit) {
      if (oversized) {
        return null;
      }
      endpoints.values().removeIf(sums -> allZero(sums.data));
      if (endpoints.isEmpty() && intervals.isEmpty()) {
        return new byte[0];
      }
      if ((long) endpoints.size() + intervals.size() > limit) {
        return null;
      }
      final ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(limit, 256));
      unsigned(out, endpoints.size());
      unsigned(out, intervals.size());
      long previous = 0;
      for (final var entry : endpoints.long2ObjectEntrySet()) {
        unsigned(out, entry.getLongKey() - previous);
        previous = entry.getLongKey();
        writeSums(out, entry.getValue());
        if (out.size() > limit) {
          return null;
        }
      }
      for (final var entry : intervals.object2LongEntrySet()) {
        final SignedInterval interval = entry.getKey();
        unsigned(out, interval.lane());
        unsigned(out, interval.from());
        unsigned(out, interval.to() - interval.from());
        signed(out, interval.value());
        signed(out, entry.getLongValue());
        if (out.size() > limit) {
          return null;
        }
      }
      return out.toByteArray();
    }

    /** Merge already-aggregated values; never reconstruct rows or canonical time-cover nodes. */
    public void merge(final byte[] encoded, final TemporalAggregateCatchUpBudget.Budget budget) {
      if (encoded.length == 0 || encoded.length > 4096) {
        throw new TemporalAggregateCatchUpBudget.LimitExceeded();
      }
      mergeFolded(encoded, budget);
    }

    /** Decode a folded operand with the same exact arithmetic as a source operand. */
    public void mergeFolded(final byte[] encoded, final TemporalAggregateCatchUpBudget.Budget budget) {
      final ByteBuffer in = ByteBuffer.wrap(encoded);
      final int points = boundedUnsigned(in, encoded.length);
      final int values = boundedUnsigned(in, encoded.length);
      budget.summary(points, values, lanes);
      mergeEndpoints(in, points);
      mergeIntervals(in, values);
      if (in.hasRemaining()) {
        throw new IllegalStateException("Trailing temporal summary bytes");
      }
    }

    private void mergeEndpoints(final ByteBuffer in, final int points) {
      long coordinate = 0;
      for (int at = 0; at < points; at++) {
        final long delta = unsigned(in);
        if (delta < 0 || (at > 0 && delta == 0) || delta > (1L << height) - coordinate) {
          throw new IllegalStateException("Invalid temporal summary coordinate");
        }
        coordinate += delta;
        endpoint(coordinate).add(readSums(in), false);
      }
    }

    private void mergeIntervals(final ByteBuffer in, final int values) {
      for (int at = 0; at < values; at++) {
        final int lane = boundedUnsigned(in, lanes - 1);
        final long from = unsigned(in);
        final long length = unsigned(in);
        final long value = signed(in);
        final long count = signed(in);
        // An interval that starts at or after the end of the domain leaves no positive length.
        if (!extrema[lane] || from < 0 || length <= 0 || length > (1L << height) - from || count == 0) {
          throw new IllegalStateException("Invalid temporal summary multiplicity");
        }
        frequency(new SignedInterval(lane, from, from + length, value), count);
      }
    }

    public Delta snapshot() {
      endpoints.values().removeIf(sums -> allZero(sums.data));
      return snapshotWithoutCompaction();
    }

    /** A single decoded source operand was compacted before publication; no merge can cancel it. */
    Delta snapshotWithoutCompaction() {
      if (oversized) {
        throw new TemporalAggregateCatchUpBudget.LimitExceeded();
      }
      return new Delta(this);
    }
  }

  public SummaryBuilder summaryBuilder() {
    return new SummaryBuilder();
  }

  private static boolean allZero(final long[] data) {
    for (final long value : data) {
      if (value != 0) {
        return false;
      }
    }
    return true;
  }

  private void writeSums(final ByteArrayOutputStream out, final Sums sums) {
    signed(out, sums.data[0]);
    for (int lane = 0; lane < lanes; lane++) {
      final int offset = 1 + 3 * lane;
      signed(out, sums.data[offset]);
      if (summed[lane]) {
        signed(out, sums.data[offset + 1]);
        signed(out, sums.data[offset + 2]);
      }
    }
  }

  private Sums readSums(final ByteBuffer in) {
    final Sums sums = new Sums();
    sums.data[0] = signed(in);
    for (int lane = 0; lane < lanes; lane++) {
      final int offset = 1 + 3 * lane;
      sums.data[offset] = signed(in);
      if (summed[lane]) {
        sums.data[offset + 1] = signed(in);
        sums.data[offset + 2] = signed(in);
      }
    }
    return sums;
  }

  private static void signed(final ByteArrayOutputStream out, final long value) {
    unsigned(out, (value << 1) ^ (value >> 63));
  }

  private static void unsigned(final ByteArrayOutputStream out, long value) {
    while ((value & ~127L) != 0) {
      out.write(((int) value & 127) | 128);
      value >>>= 7;
    }
    out.write((int) value);
  }

  private static long signed(final ByteBuffer in) {
    final long value = unsigned(in);
    return (value >>> 1) ^ -(value & 1);
  }

  private static int boundedUnsigned(final ByteBuffer in, final int maximum) {
    final long value = unsigned(in);
    if (value < 0 || value > maximum) {
      throw new IllegalStateException("Invalid temporal summary length");
    }
    return (int) value;
  }

  private static long unsigned(final ByteBuffer in) {
    long value = 0;
    for (int shift = 0; shift < 64; shift += 7) {
      final int next = Byte.toUnsignedInt(in.get());
      if (shift == 63 && (next & ~1) != 0) {
        throw new IllegalStateException("Temporal summary varint overflow");
      }
      value |= (long) (next & 127) << shift;
      if ((next & 128) == 0) {
        if (shift != 0 && next == 0) {
          throw new IllegalStateException("Noncanonical temporal summary varint");
        }
        return value;
      }
    }
    throw new IllegalStateException("Truncated temporal summary varint");
  }

  /** Commit-local builder. All row changes are combined before any part is persisted. */
  public final class Builder {
    private final Long2ObjectRBTreeMap<Sums> endpoints = new Long2ObjectRBTreeMap<>();
    private final Long2ObjectRBTreeMap<Node> nodes = new Long2ObjectRBTreeMap<>();
    private @Nullable List<IntervalChange> raw = new ArrayList<>();
    private long endpointsRead;
    private long endpointsWritten;
    private long summaryNodesRead;
    private long summaryNodesWritten;
    private long weight;
    /** The part merged last. A tier merge reads up to sixteen parts through it. */
    private @Nullable Part merged;

    /**
     * Numbers that make up the content of the part encoded last: every coordinate, total, identity,
     * link, vector reference, value and frequency counts as one, a 128-bit sum as two. The weight does
     * not depend on the widths, so narrower columns do not make parts merge more or less often.
     */
    public long weight() {
      return weight;
    }

    public long endpointsRead() {
      return endpointsRead;
    }

    public long endpointsWritten() {
      return endpointsWritten;
    }

    /** How often the merged parts looked up a chunk because a field was not in the current one. */
    long chunkTurns() {
      return merged == null
          ? 0
          : merged.turns;
    }

    public long summaryNodesRead() {
      return summaryNodesRead;
    }

    public long summaryNodesWritten() {
      return summaryNodesWritten;
    }

    public void add(final long from, final long to, final long[] values, final long mask, final int sign) {
      if (from < 0 || from >= to || to > (1L << height) || values.length != lanes || (mask >>> lanes) != 0
          || (sign != -1 && sign != 1)) {
        throw new IllegalArgumentException("Invalid temporal aggregate interval delta");
      }
      endpoint(from).row(values, mask, sign);
      endpoint(to).row(values, mask, -sign);
      boolean candidate = false;
      for (int lane = 0; lane < lanes; lane++) {
        candidate |= extrema[lane] && (mask & (1L << lane)) != 0;
      }
      if (!candidate) {
        return;
      }
      if (raw != null && raw.size() < MAX_RAW_CHANGES) {
        raw.add(new IntervalChange(from, to, values.clone(), mask, sign));
        return;
      }
      materializeRaw();
      frequencies(from, to, values, mask, sign);
    }

    private void materializeRaw() {
      if (raw != null) {
        for (final IntervalChange change : raw) {
          frequencies(change.from, change.to, change.values, change.mask, change.sign);
        }
        raw = null;
      }
    }

    private void frequencies(final long from, final long to, final long[] values, final long mask, final int sign) {
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane] && (mask & (1L << lane)) != 0) {
          frequencyInterval(from, to, lane, values[lane], sign);
        }
      }
    }

    private void frequencyInterval(final long from, final long to, final int lane, final long value, final long sign) {
      long left = (1L << height) + from;
      long right = (1L << height) + to - 1;
      while (left <= right) {
        if ((left & 1) != 0) {
          frequency(node(left++), lane, value, sign);
        }
        if ((right & 1) == 0) {
          frequency(node(right--), lane, value, sign);
        }
        left >>>= 1;
        right >>>= 1;
      }
    }

    private Sums endpoint(final long point) {
      Sums sums = endpoints.get(point);
      if (sums == null) {
        sums = new Sums();
        endpoints.put(point, sums);
      }
      return sums;
    }

    private Node node(final long id) {
      Node node = nodes.get(id);
      if (node == null) {
        node = new Node(id, lanes);
        nodes.put(id, node);
      }
      return node;
    }

    private void frequency(final Node node, final int lane, final long value, final long delta) {
      Long2LongRBTreeMap values = node.frequencies[lane];
      if (values == null) {
        values = new Long2LongRBTreeMap();
        node.frequencies[lane] = values;
      }
      final long count = Math.addExact(values.get(value), delta);
      if (count == 0) {
        values.remove(value);
      } else {
        values.put(value, count);
      }
    }

    public void merge(final Store store, final long partId) {
      Part part = merged;
      if (part == null) {
        part = new Part();
        merged = part;
      }
      try {
        part.open(store, partId);
        part.describe();
        mergeOpened(part);
      } finally {
        // The part stays for the next merge, but not the bytes it read.
        part.release();
      }
    }

    private void mergeOpened(final Part part) {
      materializeRaw();
      // Prefixes become differences again. The first row has no predecessor to subtract or allocate.
      Sums previous = null;
      Sums current = new Sums();
      final Sums difference = part.endpointCount > 1
          ? new Sums()
          : current;
      endpointsRead += part.endpointCount;
      long before = -1;
      for (int row = 0; row < part.endpointCount; row++) {
        final long coordinate = part.coordinate(row);
        if (coordinate <= before || coordinate > (1L << height)) {
          throw new IllegalStateException("Temporal aggregate endpoints do not ascend within the domain");
        }
        before = coordinate;
        Arrays.fill(current.data, 0);
        part.addSums(row, current, ALL_LANES, ALL_LANES);
        final Sums target = endpoint(coordinate);
        final Sums spare;
        if (previous == null) {
          target.add(current, false);
          spare = part.endpointCount == 1
              ? current
              : new Sums();
        } else {
          // The difference of the part first, which fits because the part was built from it. A prefix
          // added before the one in front of it is taken away can pass a limit that the sum keeps.
          System.arraycopy(current.data, 0, difference.data, 0, current.data.length);
          difference.add(previous, true);
          target.add(difference, false);
          spare = previous;
        }
        previous = current;
        current = spare;
      }
      if (part.raw) {
        mergeCandidates(part);
      } else {
        mergeNodes(part);
      }
    }

    private void mergeCandidates(final Part part) {
      for (int lane = 0; lane < lanes; lane++) {
        if (!extrema[lane]) {
          continue;
        }
        final int size = part.columns[lane].candidates;
        summaryNodesRead += size;
        for (int at = 0; at < size; at++) {
          part.candidate(part.columns[lane], at);
          frequencyInterval(part.coordinate(part.candidateFrom), part.coordinate(part.candidateTo), lane,
              part.candidateValue, part.candidateSign);
        }
      }
    }

    private void mergeNodes(final Part part) {
      summaryNodesRead += part.nodeCount;
      for (int row = 0; row < part.nodeCount; row++) {
        final long node = part.nodeStart(row);
        final long id = part.identity(node);
        Node target = null;
        for (int lane = 0; lane < lanes; lane++) {
          if (!extrema[lane]) {
            continue;
          }
          final Vector vector = part.vector(node, lane);
          if (vector == null) {
            continue;
          }
          if (target == null) {
            target = node(id);
          }
          long previousCount = 0;
          for (int at = 0; at < vector.size; at++) {
            final long prefix = vector.prefix(at);
            frequency(target, lane, vector.value(at), Math.subtractExact(prefix, previousCount));
            previousCount = prefix;
          }
        }
      }
    }

    /** Whether this publication cancels completely before any persistent work is needed. */
    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    public boolean isEmpty() {
      for (final Sums sums : endpoints.values()) {
        for (final long value : sums.data) {
          if (value != 0) {
            return false;
          }
        }
      }
      if (raw != null) {
        // Endpoint counts can cancel while a replacement changes only min/max. Compare the
        // bounded raw multiset without expanding it into canonical time nodes.
        for (final IntervalChange change : raw) {
          for (int lane = 0; lane < lanes; lane++) {
            if (!extrema[lane]) {
              continue;
            }
            long count = 0;
            for (final IntervalChange candidate : raw) {
              if (candidate.from == change.from && candidate.to == change.to && (candidate.mask & (1L << lane)) != 0
                  && candidate.values[lane] == change.values[lane]) {
                count += candidate.sign;
              }
            }
            if (count != 0) {
              return false;
            }
          }
        }
        return true;
      }
      for (final Node node : nodes.values()) {
        if (node.hasValues()) {
          return false;
        }
      }
      return true;
    }

    /**
     * The bytes of FMT-601. Totals, nodes and vectors are laid out in full before the first byte is
     * written.
     */
    public byte[] encode(final boolean checkpoint) {
      final Totals totals = totals(checkpoint);
      endpointsWritten += totals.size;
      if (!checkpoint && raw != null && !raw.isEmpty()) {
        return encodeCandidates(totals, raw);
      }
      materializeRaw();
      return encodeTree(totals, checkpoint);
    }

    /** Prefix sums at every endpoint that changes them or ends a candidate of a small delta. */
    private Totals totals(final boolean checkpoint) {
      final long[] ends = checkpoint || raw == null
          ? NO_VALUES
          : ends(raw);
      int next = 0;
      final Totals totals = new Totals(endpoints.size());
      final Sums accumulated = new Sums();
      long[] previous = new long[accumulated.data.length];
      for (final var entry : endpoints.long2ObjectEntrySet()) {
        accumulated.add(entry.getValue(), false);
        if (checkpoint) {
          accumulated.validate();
        }
        final long coordinate = entry.getLongKey();
        if (next < ends.length && ends[next] == coordinate || !Arrays.equals(previous, accumulated.data)) {
          final Sums prefix = accumulated.copy();
          totals.add(coordinate, prefix);
          previous = prefix.data;
        }
        while (next < ends.length && ends[next] <= coordinate) {
          next++;
        }
      }
      totals.settle();
      return totals;
    }

    /** The ends of all candidates in ascending order, the order in which the endpoints are visited. */
    private static long[] ends(final List<IntervalChange> candidates) {
      final long[] ends = new long[2 * candidates.size()];
      int at = 0;
      for (final IntervalChange candidate : candidates) {
        ends[at++] = candidate.from;
        ends[at++] = candidate.to;
      }
      Arrays.sort(ends);
      return ends;
    }

    /** Nodes with values, and the nodes above two halves that both have some, by ascending identity. */
    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private List<Node> compactTree() {
      final long[] existing = nodes.keySet().toLongArray();
      for (final long id : existing) {
        if (!nodes.get(id).hasValues()) {
          nodes.remove(id);
          continue;
        }
        for (long parent = id >>> 1; parent != 0; parent >>>= 1) {
          node(parent);
        }
      }
      final long[] ordered = nodes.keySet().toLongArray();
      for (int at = ordered.length - 1; at >= 0; at--) {
        final Node node = nodes.get(ordered[at]);
        final boolean leaf = Long.SIZE - 1 - Long.numberOfLeadingZeros(node.id) == height;
        final Node left = leaf
            ? null
            : nodes.get(node.id << 1);
        final Node right = leaf
            ? null
            : nodes.get((node.id << 1) | 1);
        node.left = left == null
            ? 0
            : left.head;
        node.right = right == null
            ? 0
            : right.head;
        node.head = node.hasValues() || (node.left != 0 && node.right != 0)
            ? node.id
            : node.left != 0
                ? node.left
                : node.right;
      }
      final List<Node> compact = new ArrayList<>(nodes.size());
      for (final Node node : nodes.values()) {
        if (node.head == node.id) {
          compact.add(node);
        }
      }
      summaryNodesWritten += compact.size();
      return compact;
    }

    private byte[] encodeTree(final Totals totals, final boolean checkpoint) {
      final List<Node> compact = compactTree();
      final Descriptor descriptor = new Descriptor(treeLayout).unsigned(totals.size);
      if (compact.isEmpty()) {
        // The node and vector columns have no rows: their octets and numbers stay 0.
        weight = totals.weight();
        if (extremaLanes != 0) {
          descriptor.unsigned(0).unsigned(0);
        }
        totals.describe(descriptor);
        final Output out = descriptor.open(totals.bits());
        final Appender packed = out.packed();
        totals.write(packed);
        packed.finish();
        return out.bytes();
      }
      final TreeVectors vectors = new TreeVectors(compact.size());
      final Long2IntOpenHashMap links = new Long2IntOpenHashMap(compact.size());
      final Range identities = new Range();
      for (int row = 0; row < compact.size(); row++) {
        final Node node = compact.get(row);
        links.put(node.id, row + 1);
        identities.include(node.id);
        for (int lane = 0; lane < lanes; lane++) {
          final Long2LongRBTreeMap values = node.frequencies[lane];
          if (values != null && !values.isEmpty()) {
            vectors.add(row, lane, values, checkpoint);
          }
        }
      }
      vectors.place();
      weight = totals.weight() + compact.size() * (2 + 2L * extremaLanes) + 2 * vectors.entryCount;
      final int linkWidth = bits(compact.size());
      final int identityWidth = identities.width();
      final long rowBits = identityWidth + 2L * linkWidth + vectors.rowBits();
      descriptor.unsigned(compact.size()).unsigned(vectors.bits);
      totals.describe(descriptor);
      descriptor.octet(identityWidth).unsigned(identities.base());
      vectors.describe(descriptor);
      final Output out = descriptor.open(totals.bits() + compact.size() * rowBits + vectors.bits);
      final Appender packed = out.packed();
      totals.write(packed);
      for (int row = 0; row < compact.size(); row++) {
        final Node node = compact.get(row);
        // No stored node has the identity 0, so a missing child gives the link 0.
        packed.append(node.id - identities.base(), identityWidth)
              .append(links.get(node.left), linkWidth)
              .append(links.get(node.right), linkWidth);
        vectors.writeRow(packed, row);
      }
      vectors.writeEntries(packed);
      packed.finish();
      return out.bytes();
    }

    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private byte[] encodeCandidates(final Totals totals, final List<IntervalChange> changes) {
      final Range[] values = new Range[lanes];
      final int[] counts = new int[lanes];
      final int rankWidth = bits(totals.size - 1L);
      long size = totals.bits();
      int candidates = 0;
      for (int lane = 0; lane < lanes; lane++) {
        if (!extrema[lane]) {
          continue;
        }
        final Range range = new Range();
        int count = 0;
        for (final IntervalChange change : changes) {
          if ((change.mask & (1L << lane)) != 0) {
            count++;
            range.include(change.values[lane]);
          }
        }
        values[lane] = range;
        counts[lane] = count;
        candidates += count;
        size += count * (2L * rankWidth + range.width() + 1);
      }
      summaryNodesWritten += candidates;
      weight = totals.weight() + 2L * extremaLanes + 4L * candidates;
      final Descriptor descriptor = new Descriptor(candidateLayout).unsigned(totals.size);
      totals.describe(descriptor);
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          descriptor.octet(counts[lane]).octet(values[lane].width()).signed(values[lane].base());
        }
      }
      final Output out = descriptor.open(size);
      final Appender packed = out.packed();
      totals.write(packed);
      for (int lane = 0; lane < lanes; lane++) {
        if (counts[lane] == 0) {
          continue;
        }
        final int column = lane;
        changes.sort(Comparator.<IntervalChange>comparingLong(change -> change.values[column])
                               .thenComparingLong(IntervalChange::from)
                               .thenComparingLong(IntervalChange::to)
                               .thenComparing(IntervalChange::sign, Comparator.reverseOrder()));
        final long base = values[lane].base();
        final int width = values[lane].width();
        for (final IntervalChange change : changes) {
          if ((change.mask & (1L << lane)) != 0) {
            packed.append(totals.rank(change.from), rankWidth)
                  .append(totals.rank(change.to), rankWidth)
                  .append(change.values[lane] - base, width)
                  .append(change.sign >>> Integer.SIZE - 1, 1);
          }
        }
      }
      packed.finish();
      return out.bytes();
    }
  }

  /** Smallest value and needed width of one column of 64-bit numbers. */
  private static final class Range {
    private long smallest = Long.MAX_VALUE;
    private long largest = Long.MIN_VALUE;

    private void include(final long value) {
      smallest = Math.min(smallest, value);
      largest = Math.max(largest, value);
    }

    /** An empty column, which stores no row, has the base 0 and no width. */
    private long base() {
      return smallest > largest
          ? 0
          : smallest;
    }

    private int width() {
      return smallest > largest
          ? 0
          : bits(largest - smallest);
    }

  }

  /**
   * The endpoint and sums tables of one part. {@link #settle()} passes over one column after the
   * other with local variables, so a part of many lanes needs no object for each of its columns.
   */
  private final class Totals {
    private final long[] coordinates;
    private final Sums[] prefixes;
    private int size;
    private long union;
    private int shift;
    private int coordinateWidth;
    private long coordinateBase;
    private int countWidth;
    private long countBase;
    private int rowBits;
    /**
     * For each lane the smallest number of missing values, then the low and the high word of the
     * smallest sum.
     */
    private final long[] bases = new long[3 * lanes];
    /** For each lane the width of the numbers of missing values, then the width of the sums. */
    private final byte[] widths = new byte[2 * lanes];

    private Totals(final int capacity) {
      coordinates = new long[capacity];
      prefixes = new Sums[capacity];
    }

    private void add(final long coordinate, final Sums prefix) {
      coordinates[size] = coordinate;
      prefixes[size++] = prefix;
      union |= coordinate;
    }

    /** The header counts as four numbers. */
    private long weight() {
      return 4 + (long) size * (2 + totalsPerEndpoint);
    }

    private int rank(final long coordinate) {
      return Arrays.binarySearch(coordinates, 0, size, coordinate);
    }

    /** Fixes shift, bases and widths after the last endpoint. */
    private void settle() {
      if (size == 0) {
        return;
      }
      shift = union == 0
          ? 0
          : Long.numberOfTrailingZeros(union);
      coordinateBase = coordinates[0] >>> shift;
      coordinateWidth = TemporalAggregatePacking.bits((coordinates[size - 1] >>> shift) - coordinateBase);
      long smallest = Long.MAX_VALUE;
      long largest = Long.MIN_VALUE;
      for (int row = 0; row < size; row++) {
        final long count = prefixes[row].data[0];
        smallest = Math.min(smallest, count);
        largest = Math.max(largest, count);
      }
      countBase = smallest;
      countWidth = TemporalAggregatePacking.bits(largest - smallest);
      rowBits = coordinateWidth + countWidth;
      for (int lane = 0; lane < lanes; lane++) {
        settleMissing(lane);
        if (summed[lane]) {
          settleSums(lane);
        }
      }
    }

    private void settleMissing(final int lane) {
      final int offset = 1 + 3 * lane;
      long smallest = Long.MAX_VALUE;
      long largest = Long.MIN_VALUE;
      for (int row = 0; row < size; row++) {
        final long[] data = prefixes[row].data;
        final long missing = Math.subtractExact(data[0], data[offset]);
        smallest = Math.min(smallest, missing);
        largest = Math.max(largest, missing);
      }
      final int width = TemporalAggregatePacking.bits(largest - smallest);
      bases[3 * lane] = smallest;
      widths[2 * lane] = (byte) width;
      rowBits += width;
    }

    /** The sums have 128 bits, each a high and a low word. */
    private void settleSums(final int lane) {
      final int offset = 2 + 3 * lane;
      final long[] first = prefixes[0].data;
      long smallestLow = first[offset];
      long smallestHigh = first[offset + 1];
      long largestLow = smallestLow;
      long largestHigh = smallestHigh;
      for (int row = 1; row < size; row++) {
        final long[] data = prefixes[row].data;
        final long low = data[offset];
        final long high = data[offset + 1];
        if (compare(high, low, smallestHigh, smallestLow) < 0) {
          smallestHigh = high;
          smallestLow = low;
        } else if (compare(high, low, largestHigh, largestLow) > 0) {
          largestHigh = high;
          largestLow = low;
        }
      }
      final long high = highDifference(largestHigh, largestLow, smallestHigh, smallestLow);
      final int width = high == 0
          ? TemporalAggregatePacking.bits(largestLow - smallestLow)
          : Long.SIZE + TemporalAggregatePacking.bits(high);
      bases[3 * lane + 1] = smallestLow;
      bases[3 * lane + 2] = smallestHigh;
      widths[2 * lane + 1] = (byte) width;
      rowBits += width;
    }

    private static int compare(final long leftHigh, final long leftLow, final long rightHigh, final long rightLow) {
      return leftHigh == rightHigh
          ? Long.compareUnsigned(leftLow, rightLow)
          : Long.compare(leftHigh, rightHigh);
    }

    private static long highDifference(final long high, final long low, final long baseHigh, final long baseLow) {
      return high - baseHigh - (Long.compareUnsigned(low, baseLow) < 0
          ? 1
          : 0);
    }

    /** The high word of the smallest sum, less what the sign of its low word says already. */
    private static long describedHigh(final long high, final long low) {
      return high - (low >> 63);
    }

    /**
     * Without endpoints every width and every base is 0, as the form has it for a column without rows.
     */
    private void describe(final Descriptor out) {
      out.octet(shift).octet(coordinateWidth).unsigned(coordinateBase).octet(countWidth).signed(countBase);
      for (int lane = 0; lane < lanes; lane++) {
        out.octet(widths[2 * lane]).signed(bases[3 * lane]);
        if (summed[lane]) {
          final long low = bases[3 * lane + 1];
          out.octet(widths[2 * lane + 1] & 0xFF).signed(low).signed(describedHigh(bases[3 * lane + 2], low));
        }
      }
    }

    /** Bits of both tables. */
    private long bits() {
      return (long) rowBits * size;
    }

    private void write(final Appender packed) {
      for (int row = 0; row < size; row++) {
        packed.append((coordinates[row] >>> shift) - coordinateBase, coordinateWidth);
      }
      for (int row = 0; row < size; row++) {
        final long[] data = prefixes[row].data;
        final long count = data[0];
        packed.append(count - countBase, countWidth);
        for (int lane = 0; lane < lanes; lane++) {
          final int offset = 3 * lane;
          packed.append(count - data[offset + 1] - bases[offset], widths[2 * lane]);
          if (summed[lane]) {
            writeSum(packed, data, lane);
          }
        }
      }
    }

    private void writeSum(final Appender packed, final long[] data, final int lane) {
      final int offset = 3 * lane + 1;
      final long low = data[offset + 1];
      final long baseLow = bases[offset];
      final int width = widths[2 * lane + 1] & 0xFF;
      if (width < Long.SIZE + 1) {
        packed.append(low - baseLow, width);
      } else {
        packed.append(low - baseLow, Long.SIZE)
              .append(highDifference(data[offset + 2], low, bases[offset + 1], baseLow), width - Long.SIZE);
      }
    }
  }

  /** The frequency vectors of a tree part. Equal vectors of one lane share their entries. */
  private final class TreeVectors {
    private final FrequencyValues[][] rows;
    private final Map<FrequencyValues, FrequencyValues> unique = new HashMap<>();
    /** Distinct vectors in the order of their first use. */
    private final List<FrequencyValues> distinct = new ArrayList<>();
    private final Range[] sizes = new Range[lanes];
    private final Range[] values = new Range[lanes];
    private final Range[] excess = new Range[lanes];
    private long bits;
    private long entryCount;

    private TreeVectors(final int nodeCount) {
      rows = new FrequencyValues[nodeCount][lanes];
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          sizes[lane] = new Range();
          sizes[lane].include(0);
          values[lane] = new Range();
          excess[lane] = new Range();
        }
      }
    }

    private void add(final int row, final int lane, final Long2LongRBTreeMap frequencies, final boolean checkpoint) {
      final long[] entries = new long[Math.multiplyExact(frequencies.size(), 2)];
      int at = 0;
      long count = 0;
      for (final var entry : frequencies.long2LongEntrySet()) {
        if (checkpoint && entry.getLongValue() < 0) {
          throw new IllegalStateException("Negative checkpoint value frequency");
        }
        count = Math.addExact(count, entry.getLongValue());
        entries[at++] = entry.getLongKey();
        // Values that occur once each count up by one, so only what goes beyond that is stored.
        entries[at] = count - (at >>> 1) - 1;
        at++;
      }
      final FrequencyValues candidate = new FrequencyValues(lane, entries);
      final FrequencyValues known = unique.putIfAbsent(candidate, candidate);
      if (known != null) {
        rows[row][lane] = known;
        return;
      }
      rows[row][lane] = candidate;
      distinct.add(candidate);
      sizes[lane].include(entries.length / 2);
      entryCount += entries.length / 2;
      for (int entry = 0; entry < entries.length; entry += 2) {
        values[lane].include(entries[entry]);
        excess[lane].include(entries[entry + 1]);
      }
    }

    /** Gives every distinct vector its bit offset, now that all widths are known. */
    private void place() {
      final int[] widths = new int[lanes];
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          widths[lane] = values[lane].width() + excess[lane].width();
        }
      }
      for (final FrequencyValues vector : distinct) {
        vector.start = bits;
        bits += (long) widths[vector.lane] * (vector.entries.length / 2);
      }
    }

    /** Bits of the vector fields of one node row. */
    private int rowBits() {
      int rowBits = 0;
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          rowBits += TemporalAggregatePacking.bits(bits) + sizes[lane].width();
        }
      }
      return rowBits;
    }

    private void describe(final Descriptor out) {
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          out.octet(sizes[lane].width())
             .octet(values[lane].width())
             .signed(values[lane].base())
             .octet(excess[lane].width())
             .signed(excess[lane].base());
        }
      }
    }

    private void writeRow(final Appender packed, final int row) {
      final int startWidth = TemporalAggregatePacking.bits(bits);
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          final FrequencyValues vector = rows[row][lane];
          if (vector == null) {
            packed.append(0, startWidth).append(0, sizes[lane].width());
          } else {
            packed.append(vector.start, startWidth).append(vector.entries.length / 2, sizes[lane].width());
          }
        }
      }
    }

    private void writeEntries(final Appender packed) {
      for (final FrequencyValues vector : distinct) {
        final long valueBase = values[vector.lane].base();
        final int valueWidth = values[vector.lane].width();
        final long excessBase = excess[vector.lane].base();
        final int excessWidth = excess[vector.lane].width();
        final long[] entries = vector.entries;
        for (int entry = 0; entry < entries.length; entry += 2) {
          packed.append(entries[entry] - valueBase, valueWidth).append(entries[entry + 1] - excessBase, excessWidth);
        }
      }
    }
  }

  // The builder owns these primitive lanes and orders changes by endpoints, not record equality.
  @SuppressWarnings("ArrayRecordComponent")
  private record IntervalChange(long from, long to, long[] values, long mask, int sign) {
  }

  private static final class FrequencyValues {
    private final int lane;
    /** For each value, ascending, the value and its excess count. */
    private final long[] entries;
    private final int hash;
    /** Bit offset of the first entry in the vector table. */
    private long start;

    private FrequencyValues(final int lane, final long[] entries) {
      this.lane = lane;
      this.entries = entries;
      hash = Arrays.hashCode(entries);
    }

    @Override
    public int hashCode() {
      return hash;
    }

    @Override
    public boolean equals(final Object other) {
      return other instanceof FrequencyValues vector && lane == vector.lane && Arrays.equals(entries, vector.entries);
    }
  }

  /** Where the columns of one lane lie in the open part, and how to decode them. */
  private static final class LaneColumns {
    // No width exceeds 128. Merging a part of 16 lanes allocates 16 of these objects, so they stay
    // small.
    private short missingWidth;
    private long missingBase;
    private short sumWidth;
    private long sumLow;
    private long sumHigh;
    /** Distance of the vector reference from the start of a node row. */
    private int reference;
    private short sizeWidth;
    private short valueWidth;
    private long valueBase;
    private short excessWidth;
    private long excessBase;
    private int candidates;
    private long candidateStart;
    /** Values and frequency prefixes of the candidates at one coordinate; reused by every read. */
    private long[] selected = NO_VALUES;
  }

  /**
   * One stored part, read where it lies. The object is reused for the parts of later reads, so a read
   * allocates neither columns nor headers. All positions are bit offsets from the start of the part.
   */
  private final class Part {
    private @Nullable Store store;
    private final LaneColumns[] columns = new LaneColumns[lanes];
    private long id;
    private byte @Nullable [] first;
    /** The layout of the open part's kind, and the lengths of its first sixteen numbers. */
    private @Nullable Layout layout;
    private long lengths;
    /**
     * The first byte behind the base of the coordinates, where the base of the record counts starts.
     */
    private int totalsAt;
    /** Chunks after the first one. Most parts have none, and most reads of the others need one. */
    private @Nullable Int2ObjectOpenHashMap<byte[]> later;
    private int length;
    private int lastChunk;
    /** The chunk of the last field, and the positions at which a field may start in it. */
    private byte[] window = NO_BYTES;
    private long windowStart;
    /** Counted beside a lookup only, never for a field in the current chunk. */
    private long turns;
    private boolean raw;
    private int endpointCount;
    private int nodeCount;
    private long endpointsStart;
    private int shift;
    private int coordinateWidth;
    private long coordinateBase;
    /** The largest stored coordinate that lies in the domain, as the difference to the base. */
    private long coordinateSpan;
    private long sumsStart;
    private int sumsRow;
    private int countWidth;
    private long countBase;
    private long nodesStart;
    private int nodeRow;
    private int identityWidth;
    private long identityBase;
    private int linkWidth;
    private int startWidth;
    private long vectorsStart;
    private long vectorBits;
    private int rankWidth;
    private int candidateFrom;
    private int candidateTo;
    private long candidateValue;
    private int candidateSign;

    private Part() {
      for (int lane = 0; lane < lanes; lane++) {
        columns[lane] = new LaneColumns();
      }
    }

    /**
     * Checks the part and finds its tables. Of the numbers it reads the counts and the base of the
     * coordinates, which every read needs; the other bases wait for {@link #describeTotals},
     * {@link #describeTree} and {@link #describeCandidates}.
     */
    private void open(final Store source, final long part) {
      open(source, part, firstChunk(source, part));
    }

    /**
     * Opens a part whose first chunk is read already.
     *
     * @param bytes the first chunk of the part
     */
    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private void open(final Store source, final long part, final byte[] bytes) {
      store = source;
      id = part;
      first = bytes;
      if (bytes.length < Long.BYTES) {
        throw new IllegalStateException(TRUNCATED);
      }
      // Kind, height, lanes, and the widths of coordinates and record counts lie in the first word.
      final long head = wordAt(bytes, 0);
      raw = (head & 0xFF) == CANDIDATES;
      final Layout form = raw
          ? candidateLayout
          : treeLayout;
      layout = form;
      if ((head & 0xFF_FFFFL) != form.prelude) {
        throw new IllegalStateException("Invalid temporal aggregate part format, domain or lanes");
      }
      if (bytes.length < form.fixed) {
        throw new IllegalStateException(TRUNCATED);
      }
      final long sizes = form.lengths(bytes, 0);
      lengths = sizes;
      final int tables = form.fixed + form.check(bytes, sizes);
      if (tables > bytes.length) {
        throw new IllegalStateException(TRUNCATED);
      }
      // The numbers 0 to 3 lie in the first word of lengths, and their places follow by addition.
      int size = (int) sizes & 0xF;
      int at = form.fixed + size;
      endpointCount = (int) limited(numberBefore(bytes, at, size), Integer.MAX_VALUE);
      nodeCount = 0;
      vectorBits = 0;
      long rest = sizes >>> 4;
      if (raw) {
        if (endpointCount < 2) {
          throw new IllegalStateException("Temporal aggregate candidates without endpoints");
        }
      } else if (extremaLanes != 0) {
        size = (int) rest & 0xF;
        at += size;
        nodeCount = (int) limited(numberBefore(bytes, at, size), Integer.MAX_VALUE);
        size = (int) (rest >>> 4) & 0xF;
        at += size;
        vectorBits = limited(numberBefore(bytes, at, size), (long) Integer.MAX_VALUE * Byte.SIZE);
        rest >>>= 8;
      }
      size = (int) rest & 0xF;
      at += size;
      coordinateBase = limited(numberBefore(bytes, at, size), Long.MAX_VALUE);
      totalsAt = at;
      shift = (int) (head >>> 3 * Byte.SIZE) & 0xFF;
      coordinateWidth = (int) (head >>> 4 * Byte.SIZE) & 0xFF;
      countWidth = (int) (head >>> 5 * Byte.SIZE) & 0xFF;
      if (shift > MAX_SHIFT || coordinateWidth > COORDINATE_BITS || countWidth > NUMBER_BITS) {
        throw new IllegalStateException(ABOVE_LIMIT);
      }
      // What a stored coordinate may add to the base before it leaves the domain. A shift above the
      // height leaves the coordinate 0 alone.
      coordinateSpan = ((1L << height) >>> shift) - coordinateBase;
      if (coordinateSpan < 0) {
        throw new IllegalStateException(OUTSIDE_DOMAIN);
      }
      rows(bytes, form);
      locate(bytes, (long) tables << 3);
    }

    /** One octet, which is a width or a count of at most {@code limit}. */
    private static int octet(final byte[] bytes, final int at, final int limit) {
      final int value = bytes[at] & 0xFF;
      if (value > limit) {
        throw new IllegalStateException(ABOVE_LIMIT);
      }
      return value;
    }

    /** Every octet of the lanes with its limit, and from them the widths of all rows. */
    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private void rows(final byte[] bytes, final Layout form) {
      int row = countWidth;
      for (int lane = 0; lane < lanes; lane++) {
        final LaneColumns column = columns[lane];
        final int at = form.totals[lane];
        final int missingWidth = octet(bytes, at, NUMBER_BITS);
        column.missingWidth = (short) missingWidth;
        row += missingWidth;
        if (summed[lane]) {
          final int sumWidth = octet(bytes, at + 1, SUM_BITS);
          column.sumWidth = (short) sumWidth;
          row += sumWidth;
        }
      }
      sumsRow = row;
      if (extremaLanes == 0) {
        nodeRow = 0;
        return;
      }
      if (raw) {
        for (int lane = 0; lane < lanes; lane++) {
          if (extrema[lane]) {
            final LaneColumns column = columns[lane];
            final int at = form.vectors[lane];
            column.candidates = octet(bytes, at, MAX_RAW_CHANGES);
            column.valueWidth = (short) octet(bytes, at + 1, NUMBER_BITS);
          }
        }
        return;
      }
      identityWidth = octet(bytes, form.identity, COORDINATE_BITS);
      linkWidth = bits(nodeCount);
      startWidth = bits(vectorBits);
      row = identityWidth + 2 * linkWidth;
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          final LaneColumns column = columns[lane];
          final int at = form.vectors[lane];
          column.reference = row;
          column.sizeWidth = (short) octet(bytes, at, SIZE_BITS);
          column.valueWidth = (short) octet(bytes, at + 1, NUMBER_BITS);
          column.excessWidth = (short) octet(bytes, at + 2, NUMBER_BITS);
          row += startWidth + column.sizeWidth;
        }
      }
      nodeRow = row;
    }

    /** Derives from the counts and the widths where every table starts and where the part ends. */
    private void locate(final byte[] stored, final long tables) {
      endpointsStart = tables;
      sumsStart = endpointsStart + (long) endpointCount * coordinateWidth;
      nodesStart = sumsStart + (long) endpointCount * sumsRow;
      vectorsStart = nodesStart + (long) nodeCount * nodeRow;
      long end = vectorsStart + vectorBits;
      if (raw) {
        rankWidth = bits(endpointCount - 1L);
        for (int lane = 0; lane < lanes; lane++) {
          final LaneColumns column = columns[lane];
          if (extrema[lane]) {
            column.candidateStart = end;
            end += (long) column.candidates * candidateRow(column);
          }
        }
      }
      final long bytes = (end + 7) >>> 3;
      if (bytes > Integer.MAX_VALUE || stored.length != Math.min(bytes, CHUNK_BYTES)) {
        throw new IllegalStateException("Invalid temporal aggregate part length");
      }
      length = (int) bytes;
      // Most parts are one chunk; the count of the others needs a division.
      lastChunk = bytes <= CHUNK_BYTES
          ? 0
          : chunkCount(length) - 1;
      select(0, stored);
    }

    /** Every base of the part, for a fold, which reads every column. */
    private void describe() {
      describeTotals(ALL_LANES, ALL_LANES);
      if (raw) {
        describeCandidates(ALL_LANES);
      } else if (extremaLanes != 0) {
        describeTree(ALL_LANES);
      }
    }

    /**
     * The bases of the record counts, of the missing values of the asked lanes and of the sums that
     * were asked. The numbers lie one behind the other, so the lengths of the others are added and
     * their bytes left alone.
     */
    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private void describeTotals(final long asked, final long askedSums) {
      final byte[] bytes = Objects.requireNonNull(first);
      final Layout form = Objects.requireNonNull(layout);
      final long sizes = lengths;
      int number = form.countNumber;
      int size = form.length(bytes, sizes, number++);
      int at = totalsAt + size;
      countBase = unzigzag(numberBefore(bytes, at, size));
      for (int lane = 0; lane < lanes; lane++) {
        final LaneColumns column = columns[lane];
        size = form.length(bytes, sizes, number++);
        at += size;
        if ((asked >>> lane & 1) != 0) {
          column.missingBase = unzigzag(numberBefore(bytes, at, size));
        }
        if (summed[lane]) {
          final int low = form.length(bytes, sizes, number++);
          final int high = form.length(bytes, sizes, number++);
          at += low + high;
          if ((askedSums >>> lane & 1) != 0) {
            final long sumLow = unzigzag(numberBefore(bytes, at - high, low));
            column.sumLow = sumLow;
            column.sumHigh = unzigzag(numberBefore(bytes, at, high)) + (sumLow >> 63);
          }
        }
      }
    }

    /** The base of the identities and, for the asked extrema lanes, of values and excess counts. */
    private void describeTree(final long asked) {
      final byte[] bytes = Objects.requireNonNull(first);
      final Layout form = Objects.requireNonNull(layout);
      final long sizes = lengths;
      int number = form.vectorNumber;
      final int size = form.length(bytes, sizes, number);
      int at = form.start(bytes, sizes, number++) + size;
      identityBase = limited(numberBefore(bytes, at, size), Long.MAX_VALUE);
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          final int value = form.length(bytes, sizes, number++);
          final int excess = form.length(bytes, sizes, number++);
          at += value + excess;
          if ((asked >>> lane & 1) != 0) {
            final LaneColumns column = columns[lane];
            column.valueBase = unzigzag(numberBefore(bytes, at - excess, value));
            column.excessBase = unzigzag(numberBefore(bytes, at, excess));
          }
        }
      }
    }

    /** The base of the candidate values of the asked extrema lanes. */
    private void describeCandidates(final long asked) {
      final byte[] bytes = Objects.requireNonNull(first);
      final Layout form = Objects.requireNonNull(layout);
      final long sizes = lengths;
      int number = form.vectorNumber;
      int at = form.start(bytes, sizes, number);
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          final int size = form.length(bytes, sizes, number++);
          at += size;
          if ((asked >>> lane & 1) != 0) {
            columns[lane].valueBase = unzigzag(numberBefore(bytes, at, size));
          }
        }
      }
    }

    /** The signed number behind a stored one. */
    private static long unzigzag(final long number) {
      return TemporalAggregatePacking.signed(number);
    }

    private static long limited(final long value, final long limit) {
      // Unsigned: a number of 2^63 or more is above every limit.
      if (Long.compareUnsigned(value, limit) > 0) {
        throw new IllegalStateException("Temporal aggregate number above its limit");
      }
      return value;
    }

    /** Drops every chunk, so that a reader kept between reads holds no stored bytes. */
    private void release() {
      first = null;
      layout = null;
      window = NO_BYTES;
      windowStart = 0;
      if (later != null) {
        later.clear();
      }
    }

    private void select(final int chunk, final byte[] bytes) {
      window = bytes;
      windowStart = (long) chunk * CHUNK_STRIDE << 3;
    }

    /** One packed field. A column without width reads nothing, not even its chunk. */
    private long field(final long position, final int width) {
      if (width == 0) {
        return 0;
      }
      long offset = position - windowStart;
      // Only the last chunk has fields that start in its last eight bytes; turning to it again is cheap.
      if (Long.compareUnsigned(offset, STRIDE_BITS) >= 0) {
        turnTo((int) Math.min((position >>> 3) / CHUNK_STRIDE, lastChunk));
        offset = position - windowStart;
      }
      return HeapBits.decodeAt(window, offset, width);
    }

    private void turnTo(final int chunk) {
      turns++;
      if (chunk == 0) {
        select(0, Objects.requireNonNull(first));
        return;
      }
      if (later == null) {
        later = new Int2ObjectOpenHashMap<>();
      }
      byte[] bytes = later.get(chunk);
      if (bytes == null) {
        bytes = Objects.requireNonNull(store).read(id, chunk);
        if (bytes == null || bytes.length != Math.min(CHUNK_BYTES, length - chunk * CHUNK_STRIDE)) {
          throw new IllegalStateException("Missing temporal aggregate chunk or invalid chunk length");
        }
        later.put(chunk, bytes);
      }
      select(chunk, bytes);
    }

    /**
     * The coordinate of an endpoint, for a fold. A point read compares what is stored and never shifts
     * it; here an endpoint beyond the domain would lose its upper bits to the shift and come back as a
     * coordinate inside it.
     */
    private long coordinate(final int row) {
      final long stored = field(endpointsStart + (long) row * coordinateWidth, coordinateWidth);
      if (Long.compareUnsigned(stored, coordinateSpan) > 0) {
        throw new IllegalStateException(OUTSIDE_DOMAIN);
      }
      return (coordinateBase + stored) << shift;
    }

    /** Number of endpoints at or before a coordinate. The part has just been opened. */
    private int endpointsThrough(final long point) {
      // Comparing stored differences saves the addition and the shift for every probed endpoint.
      final long target = (point >>> shift) - coordinateBase;
      if (target < 0) {
        return 0;
      }
      int from = 0;
      int to = endpointCount;
      final long lastStart = endpointsStart + (endpointCount - 1L) * coordinateWidth;
      // An endpoint that starts in the last eight bytes of the part lies in the last chunk: the place
      // of a further one begins there, but nothing is stored of it.
      final int last = (int) Math.min((lastStart - 1) / STRIDE_BITS, lastChunk);
      if (last > 0) {
        final int chunk = chunkThrough(target, last);
        from = chunk == 0
            ? 0
            : firstEndpoint(chunk);
        to = chunk == last
            ? endpointCount
            : firstEndpoint(chunk + 1);
        turnTo(chunk);
      }
      return from + HeapBits.countThrough(window, endpointsStart + (long) from * coordinateWidth - windowStart,
          coordinateWidth, to - from, target);
    }

    /** The last chunk whose first endpoint is at or before a stored difference, or chunk 0. */
    private int chunkThrough(final long target, final int last) {
      int low = 0;
      int high = last;
      while (low < high) {
        final int middle = (low + high + 1) >>> 1;
        if (field(endpointsStart + (long) firstEndpoint(middle) * coordinateWidth, coordinateWidth) <= target) {
          low = middle;
        } else {
          high = middle - 1;
        }
      }
      return low;
    }

    /**
     * The first endpoint after the start of a later chunk. One that starts with the chunk is whole in
     * the chunk before, too, and is counted there.
     */
    private int firstEndpoint(final int chunk) {
      return (int) ((chunk * STRIDE_BITS - endpointsStart) / coordinateWidth) + 1;
    }

    /**
     * Adds the record count of a row, the present values of the asked lanes and the sums that were
     * asked. Their bases are described.
     */
    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private void addSums(final int row, final Sums target, final long asked, final long askedSums) {
      final long[] data = target.data;
      long position = sumsStart + (long) row * sumsRow;
      final long count = countBase + field(position, countWidth);
      position += countWidth;
      data[0] = Math.addExact(data[0], count);
      for (int lane = 0; lane < lanes; lane++) {
        final LaneColumns column = columns[lane];
        final int offset = 1 + 3 * lane;
        if ((asked >>> lane & 1) != 0) {
          final long missing = column.missingBase + field(position, column.missingWidth);
          data[offset] = Math.addExact(data[offset], count - missing);
        }
        position += column.missingWidth;
        if (!summed[lane]) {
          continue;
        }
        if ((askedSums >>> lane & 1) == 0) {
          position += column.sumWidth;
        } else {
          final int width = column.sumWidth;
          final long low = column.sumLow + field(position, Math.min(width, Long.SIZE));
          final long carry = Long.compareUnsigned(low, column.sumLow) < 0
              ? 1
              : 0;
          final long high = column.sumHigh + carry + field(position + Long.SIZE, Math.max(0, width - Long.SIZE));
          position += width;
          target.addWide(offset + 1, low, high);
        }
      }
    }

    private long nodeStart(final int row) {
      return nodesStart + (long) row * nodeRow;
    }

    private long identity(final long node) {
      final long identity = identityBase + field(node, identityWidth);
      if (identity <= 0 || identity >>> height > 1) {
        throw new IllegalStateException("Invalid temporal aggregate segment identity");
      }
      return identity;
    }

    private @Nullable Vector vector(final long node, final int lane) {
      final LaneColumns column = columns[lane];
      final long position = node + column.reference;
      final int sizeWidth = column.sizeWidth;
      final int size;
      final long start;
      if (startWidth + sizeWidth <= Long.SIZE) {
        // Start and size of a vector lie next to each other: one load gives both.
        final long both = field(position, startWidth + sizeWidth);
        size = (int) (both >>> startWidth);
        if (size == 0) {
          return null;
        }
        start = both & HeapBits.maskFor(startWidth);
      } else {
        size = (int) field(position + startWidth, sizeWidth);
        if (size == 0) {
          return null;
        }
        start = field(position, startWidth);
      }
      final int entry = column.valueWidth + column.excessWidth;
      if ((entry == 0 && size > 1) || start + (long) size * entry > vectorBits) {
        throw new IllegalStateException("Invalid temporal aggregate frequency vector");
      }
      return new Vector(this, column, vectorsStart + start, size);
    }

    private int candidateRow(final LaneColumns column) {
      return 2 * rankWidth + column.valueWidth + 1;
    }

    /** Loads one candidate of a lane. A lane is read from its first candidate on. */
    private void candidate(final LaneColumns column, final int index) {
      final long position = column.candidateStart + (long) index * candidateRow(column);
      final long previous = candidateValue;
      // A point read looks at every candidate, so fields that fit into one number are read together: the
      // whole candidate where it has 64 bits at most.
      final int rankBits = 2 * rankWidth;
      final int width = column.valueWidth;
      final long ranks;
      final long sign;
      if (rankBits + width < Long.SIZE) {
        final long row = field(position, rankBits + width + 1);
        ranks = row & (1L << rankBits) - 1;
        candidateValue = column.valueBase + (row >>> rankBits & (1L << width) - 1);
        sign = row >>> rankBits + width;
      } else {
        ranks = field(position, rankBits);
        final long start = position + rankBits;
        if (width < Long.SIZE) {
          final long value = field(start, width + 1);
          candidateValue = column.valueBase + (value & (1L << width) - 1);
          sign = value >>> width;
        } else {
          candidateValue = column.valueBase + field(start, width);
          sign = field(start + width, 1);
        }
      }
      candidateFrom = (int) (ranks & (1L << rankWidth) - 1);
      candidateTo = (int) (ranks >>> rankWidth);
      candidateSign = 1 - 2 * (int) sign;
      if (candidateFrom >= candidateTo || candidateTo >= endpointCount) {
        throw new IllegalStateException("Invalid temporal aggregate candidate interval");
      }
      if (index != 0 && candidateValue < previous) {
        throw new IllegalStateException("Unsorted temporal aggregate candidates");
      }
    }

    /** Candidates that cover a coordinate, given the number of endpoints at or before it. */
    private @Nullable Vector candidatesAt(final LaneColumns column, final int through) {
      final int count = column.candidates;
      column.selected = LongArrays.ensureCapacity(column.selected, 2 * count, 0);
      final long[] selected = column.selected;
      int size = 0;
      long prefix = 0;
      for (int index = 0; index < count; index++) {
        candidate(column, index);
        if (candidateFrom < through && candidateTo >= through) {
          prefix += candidateSign;
          if (size == 0 || selected[(size - 1) * 2] != candidateValue) {
            selected[size++ * 2] = candidateValue;
          }
          selected[(size - 1) * 2 + 1] = prefix;
        }
      }
      return size == 0
          ? null
          : new Vector(selected, size);
    }

    /**
     * The totals and the vectors of one coordinate, as far as they were asked (FMT-605). Before the
     * first endpoint the part has no totals, and no candidate covers the coordinate.
     *
     * @param asked the lanes whose present values are read
     * @param askedSums the lanes whose sums are read
     * @param askedExtrema the lanes whose vectors or candidates are read
     */
    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private void point(final long point, final Sums sums, final List<List<Vector>> vectors, final long asked,
        final long askedSums, final long askedExtrema) {
      final int through = endpointsThrough(point);
      if (through != 0) {
        describeTotals(asked, askedSums);
        addSums(through - 1, sums, asked, askedSums);
      }
      if (askedExtrema == 0) {
        return;
      }
      if (raw) {
        if (through == 0) {
          return;
        }
        describeCandidates(askedExtrema);
        for (int lane = 0; lane < lanes; lane++) {
          if ((askedExtrema >>> lane & 1) != 0) {
            final Vector vector = candidatesAt(columns[lane], through);
            if (vector != null) {
              vectors.get(lane).add(vector);
            }
          }
        }
      } else if (nodeCount != 0) {
        describeTree(askedExtrema);
        descend(point, vectors, askedExtrema);
      }
    }

    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private void descend(final long point, final List<List<Vector>> vectors, final long askedExtrema) {
      // A node begins with its identity and its two links. Where they fit into 64 bits, one load gives
      // all three: a descent then reads each node once and not twice.
      final int identityBits = identityWidth;
      final int linkBits = linkWidth;
      final int headBits = identityBits + 2 * linkBits;
      final boolean joined = headBits <= Long.SIZE;
      final long identityMask = HeapBits.maskFor(identityBits);
      final long linkMask = (1L << linkBits) - 1;
      int row = 0;
      for (int visited = 0; visited <= height; visited++) {
        final long node = nodeStart(row);
        final long head = field(node, joined
            ? headBits
            : identityBits);
        final long identity = identityBase + (head & identityMask);
        if (identity <= 0 || identity >>> height > 1) {
          throw new IllegalStateException("Invalid temporal aggregate segment identity");
        }
        final int depth = Long.SIZE - 1 - Long.numberOfLeadingZeros(identity);
        final int below = height - depth;
        final long lower = (identity - (1L << depth)) << below;
        if (point < lower || point - lower >= (1L << below)) {
          return;
        }
        for (int lane = 0; lane < lanes; lane++) {
          if ((askedExtrema >>> lane & 1) != 0) {
            final Vector vector = vector(node, lane);
            if (vector != null) {
              vectors.get(lane).add(vector);
            }
          }
        }
        if (below == 0) {
          return;
        }
        final int side = (int) ((point >>> (below - 1)) & 1);
        final long link = joined
            ? head >>> identityBits + side * linkBits & linkMask
            : field(node + identityBits + (long) side * linkBits, linkBits);
        if (link == 0) {
          return;
        }
        if (link > nodeCount) {
          throw new IllegalStateException("Invalid temporal aggregate node index");
        }
        row = (int) link - 1;
      }
      throw new IllegalStateException("Cyclic temporal aggregate part");
    }
  }

  private static final class Vector {
    private final @Nullable Part part;
    private final @Nullable LaneColumns column;
    private final long @Nullable [] selected;
    private final long start;
    private final int size;

    private Vector(final Part part, final LaneColumns column, final long start, final int size) {
      this.part = part;
      this.column = column;
      this.start = start;
      this.size = size;
      selected = null;
    }

    private Vector(final long[] selected, final int size) {
      this.selected = selected;
      this.size = size;
      part = null;
      column = null;
      start = 0;
    }

    private long value(final int index) {
      if (selected != null) {
        return selected[2 * index];
      }
      final LaneColumns lane = Objects.requireNonNull(column);
      return lane.valueBase
          + Objects.requireNonNull(part)
                   .field(start + (long) index * (lane.valueWidth + lane.excessWidth), lane.valueWidth);
    }

    private long prefix(final int index) {
      if (selected != null) {
        return selected[2 * index + 1];
      }
      final LaneColumns lane = Objects.requireNonNull(column);
      return lane.excessBase + index + 1
          + Objects.requireNonNull(part)
                   .field(start + (long) index * (lane.valueWidth + lane.excessWidth) + lane.valueWidth,
                       lane.excessWidth);
    }

    private long frequency(final int index) {
      return Math.subtractExact(prefix(index), index == 0
          ? 0
          : prefix(index - 1));
    }

    private long through(final long value) {
      int low = 0;
      int high = size;
      while (low < high) {
        final int mid = (low + high) >>> 1;
        if (value(mid) <= value) {
          low = mid + 1;
        } else {
          high = mid;
        }
      }
      return low == 0
          ? 0
          : prefix(low - 1);
    }
  }

  private static byte[] firstChunk(final Store source, final long part) {
    final byte[] bytes = source.read(part, 0);
    if (bytes == null) {
      throw new IllegalStateException("Missing temporal aggregate part");
    }
    return bytes;
  }

  /** An octet of a lent chunk that has a limit. */
  private static int octet(final MemorySegment bytes, final int at, final int limit) {
    final int value = octetAt(bytes, at);
    if (value > limit) {
      throw new IllegalStateException(ABOVE_LIMIT);
    }
    return value;
  }

  /**
   * The totals of a part of one chunk at a coordinate, read where the chunk is stored or in an array
   * that holds it. It makes the checks of {@link Part#open} and keeps nothing, so a read that asks
   * for no extrema needs neither an open part nor a copy: no field is written, and a base is read
   * just before its value. The row is not added here, because bytes that were lent count only after
   * the store confirmed them.
   *
   * @param bytes the first chunk of the part
   * @param row receives the record count and, of each asked lane, the present values and the sum
   * @return {@link #ROW}, {@link #NO_ROW} if the part has no row at or before the coordinate, or
   *         {@link #FULL_CHUNK} with nothing read: such a chunk is the first of several or all of a
   *         part of exactly that size, and an open part reads the totals of either
   */
  // Sonar S3776: on the path of every read of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  private int totals(final MemorySegment bytes, final long point, final long[] row, final long asked,
      final long askedSums) {
    final long stored = bytes.byteSize();
    if (stored < Long.BYTES) {
      throw new IllegalStateException(TRUNCATED);
    }
    if (stored >= CHUNK_BYTES) {
      // Before any word of it is read: an open part would read the same words again.
      return FULL_CHUNK;
    }
    final long head = wordAt(bytes, 0);
    final boolean raw = (head & 0xFF) == CANDIDATES;
    final Layout form = raw
        ? candidateLayout
        : treeLayout;
    if ((head & 0xFF_FFFFL) != form.prelude) {
      throw new IllegalStateException("Invalid temporal aggregate part format, domain or lanes");
    }
    if (stored < form.fixed) {
      throw new IllegalStateException(TRUNCATED);
    }
    final long sizes = form.lengths(bytes, 0);
    final int tables = form.fixed + form.check(bytes, sizes);
    if (tables > stored) {
      throw new IllegalStateException(TRUNCATED);
    }
    int size = (int) sizes & 0xF;
    int at = form.fixed + size;
    final int endpoints = (int) Part.limited(numberBefore(bytes, at, size), Integer.MAX_VALUE);
    long rest = sizes >>> 4;
    int nodes = 0;
    long vectorBits = 0;
    if (raw) {
      if (endpoints < 2) {
        throw new IllegalStateException("Temporal aggregate candidates without endpoints");
      }
    } else if (extremaLanes != 0) {
      size = (int) rest & 0xF;
      at += size;
      nodes = (int) Part.limited(numberBefore(bytes, at, size), Integer.MAX_VALUE);
      size = (int) (rest >>> 4) & 0xF;
      at += size;
      vectorBits = Part.limited(numberBefore(bytes, at, size), (long) Integer.MAX_VALUE * Byte.SIZE);
      rest >>>= 8;
    }
    size = (int) rest & 0xF;
    at += size;
    final long coordinateBase = Part.limited(numberBefore(bytes, at, size), Long.MAX_VALUE);
    final int shift = (int) (head >>> 3 * Byte.SIZE) & 0xFF;
    final int coordinateWidth = (int) (head >>> 4 * Byte.SIZE) & 0xFF;
    final int countWidth = (int) (head >>> 5 * Byte.SIZE) & 0xFF;
    if (shift > MAX_SHIFT || coordinateWidth > COORDINATE_BITS || countWidth > NUMBER_BITS) {
      throw new IllegalStateException(ABOVE_LIMIT);
    }
    if (coordinateBase > (1L << height) >>> shift) {
      throw new IllegalStateException(OUTSIDE_DOMAIN);
    }
    int rowBits = countWidth;
    for (int lane = 0; lane < lanes; lane++) {
      final int octet = form.totals[lane];
      rowBits += octet(bytes, octet, NUMBER_BITS);
      if (summed[lane]) {
        rowBits += octet(bytes, octet + 1, SUM_BITS);
      }
    }
    final long endpointsStart = (long) tables << 3;
    final long sumsStart = endpointsStart + (long) endpoints * coordinateWidth;
    long end = sumsStart + (long) endpoints * rowBits;
    if (extremaLanes != 0) {
      end += raw
          ? candidateBits(bytes, form, endpoints)
          : treeBits(bytes, form, nodes, vectorBits);
    }
    // The chunk is shorter than a full one, so it is all of its part.
    if (end + 7 >>> 3 != stored) {
      throw new IllegalStateException("Invalid temporal aggregate part length");
    }
    final long target = (point >>> shift) - coordinateBase;
    if (target < 0) {
      return NO_ROW;
    }
    final int through = countThrough(bytes, endpointsStart, coordinateWidth, endpoints, target);
    if (through == 0) {
      return NO_ROW;
    }
    long position = sumsStart + (through - 1L) * rowBits;
    int number = form.countNumber;
    size = form.length(bytes, sizes, number++);
    at += size;
    final long count =
        TemporalAggregatePacking.signed(numberBefore(bytes, at, size)) + fieldAt(bytes, position, countWidth);
    position += countWidth;
    row[0] = count;
    for (int lane = 0; lane < lanes; lane++) {
      final int octet = form.totals[lane];
      final int offset = 1 + 3 * lane;
      final int missingWidth = octetAt(bytes, octet);
      size = form.length(bytes, sizes, number++);
      at += size;
      if ((asked >>> lane & 1) != 0) {
        final long missing =
            TemporalAggregatePacking.signed(numberBefore(bytes, at, size)) + fieldAt(bytes, position, missingWidth);
        row[offset] = count - missing;
      }
      position += missingWidth;
      if (!summed[lane]) {
        continue;
      }
      final int width = octetAt(bytes, octet + 1L);
      final int low = form.length(bytes, sizes, number++);
      final int high = form.length(bytes, sizes, number++);
      at += low + high;
      if ((askedSums >>> lane & 1) != 0) {
        final long baseLow = TemporalAggregatePacking.signed(numberBefore(bytes, (long) at - high, low));
        final long sumLow = baseLow + fieldAt(bytes, position, Math.min(width, Long.SIZE));
        long sumHigh = TemporalAggregatePacking.signed(numberBefore(bytes, at, high)) + (baseLow >> 63)
            + (Long.compareUnsigned(sumLow, baseLow) < 0
                ? 1
                : 0);
        if (width > Long.SIZE) {
          sumHigh += fieldAt(bytes, position + Long.SIZE, width - Long.SIZE);
        }
        row[offset + 1] = sumLow;
        row[offset + 2] = sumHigh;
      }
      position += width;
    }
    return ROW;
  }

  /** Bits of the nodes and vectors of a tree part, with the limit of each of their octets. */
  private long treeBits(final MemorySegment bytes, final Layout form, final int nodes, final long vectorBits) {
    final int startWidth = bits(vectorBits);
    long row = octet(bytes, form.identity, COORDINATE_BITS) + 2L * bits(nodes);
    for (int lane = 0; lane < lanes; lane++) {
      if (extrema[lane]) {
        final int octet = form.vectors[lane];
        row += startWidth + octet(bytes, octet, SIZE_BITS);
        octet(bytes, octet + 1, NUMBER_BITS);
        octet(bytes, octet + 2, NUMBER_BITS);
      }
    }
    return nodes * row + vectorBits;
  }

  /** Bits of the candidates of a candidate part, with the limit of each of their octets. */
  private long candidateBits(final MemorySegment bytes, final Layout form, final int endpoints) {
    final int ranks = 2 * bits(endpoints - 1L);
    long total = 0;
    for (int lane = 0; lane < lanes; lane++) {
      if (extrema[lane]) {
        final int octet = form.vectors[lane];
        final long candidates = octet(bytes, octet, MAX_RAW_CHANGES);
        total += candidates * (ranks + octet(bytes, octet + 1, NUMBER_BITS) + 1);
      }
    }
    return total;
  }

  public Builder builder() {
    return new Builder();
  }

  /** Immutable, unencoded tail. Signed counts are validated only after combining stored parts. */
  public final class Delta {
    private final long[] coordinates;
    private final Sums[] prefixes;
    private final long[][] intervals;

    public boolean isEmpty() {
      if (coordinates.length != 0) {
        return false;
      }
      for (final long[] lane : intervals) {
        if (lane != null) {
          return false;
        }
      }
      return true;
    }

    private Delta(final SummaryBuilder builder) {
      coordinates = builder.endpoints.keySet().toLongArray();
      prefixes = new Sums[coordinates.length];
      final Sums prefix = new Sums();
      int offset = 0;
      for (final Sums change : builder.endpoints.values()) {
        prefix.add(change, false);
        prefixes[offset++] = prefix.copy();
      }
      intervals = new long[lanes][];
      final SignedInterval[] ordered = builder.intervals.keySet().toArray(SignedInterval[]::new);
      Arrays.sort(ordered, Comparator.comparingInt(SignedInterval::lane).thenComparingLong(SignedInterval::value));
      for (int start = 0; start < ordered.length;) {
        final int lane = ordered[start].lane();
        int end = start + 1;
        while (end < ordered.length && ordered[end].lane() == lane) {
          end++;
        }
        final long[] values = new long[4 * (end - start)];
        int at = 0;
        for (int i = start; i < end; i++) {
          final SignedInterval interval = ordered[i];
          values[at++] = interval.from();
          values[at++] = interval.to();
          values[at++] = interval.value();
          values[at++] = builder.intervals.getLong(interval);
        }
        intervals[lane] = values;
        start = end;
      }
    }

    private void intervalPoint(final long point, final List<List<Vector>> vectors) {
      for (int lane = 0; lane < lanes; lane++) {
        final long[] values = intervals[lane];
        if (values == null) {
          continue;
        }
        final long[] selected = new long[values.length / 2];
        int size = 0;
        long count = 0;
        for (int at = 0; at < values.length; at += 4) {
          if (values[at] <= point && point < values[at + 1]) {
            count = Math.addExact(count, values[at + 3]);
            if (size > 0 && selected[2 * size - 2] == values[at + 2]) {
              selected[2 * size - 1] = count;
            } else {
              selected[2 * size] = values[at + 2];
              selected[2 * size + 1] = count;
              size++;
            }
          }
        }
        if (size != 0) {
          vectors.get(lane).add(new Vector(selected, size));
        }
      }
    }

    private void point(final long point, final Sums sums, final List<List<Vector>> vectors) {
      int position = Arrays.binarySearch(coordinates, point);
      if (position < 0) {
        position = -position - 2;
      }
      if (position >= 0) {
        sums.add(prefixes[position], false);
      }
      intervalPoint(point, vectors);
    }
  }

  public AggregateSummary point(final Store store, final long[] parts, final long point) {
    return reader(store).point(parts, point);
  }

  public AggregateSummary point(final Store store, final long[] parts, final long point, final @Nullable Delta tail) {
    return reader(store).point(parts, point, tail);
  }

  /**
   * One answer, as far as it is asked for; see
   * {@link PointReader#point(long[], long, Delta, long, long, long)}.
   */
  public AggregateSummary point(final Store store, final long[] parts, final long point, final @Nullable Delta tail,
      final long counted, final long added, final long extremes) {
    return reader(store).point(parts, point, tail, counted, added, extremes);
  }

  public PointReader reader(final Store store) {
    return new PointReader(Objects.requireNonNull(store));
  }

  /**
   * Single-scan scratch, confined to one thread. A point result is valid only until this reader
   * evaluates another point; copy it into caller-owned storage before retaining it across calls.
   */
  public final class PointReader {
    private final Store store;
    private final AggregateSummary summary = new AggregateSummary(lanes);
    /** The totals of the answer itself: a read adds them in place. */
    private final Sums sums = new Sums(summary.totals());
    private final List<Part> opened = new ArrayList<>();
    private final List<List<Vector>> vectors = new ArrayList<>(lanes);
    /** The store, if it lends chunks. */
    private final @Nullable LendingStore lender;
    /** The row of totals of one part, between reading it and adding it. */
    private final long[] row = new long[1 + 3 * lanes];
    /**
     * Where the search for an extremum stands in each vector of a lane, and the value it read there.
     * Kept between reads, so that the search allocates nothing and reads each value once.
     */
    private int[] positions = NO_POSITIONS;
    private long[] candidates = NO_VALUES;

    private PointReader(final Store store) {
      this.store = store;
      lender = store instanceof final LendingStore lending
          ? lending
          : null;
      for (int lane = 0; lane < lanes; lane++) {
        vectors.add(new ArrayList<>());
      }
    }

    /**
     * Adds the totals of a part to the answer if its first chunk is shorter than a full one, and so all
     * of it. Of a full first chunk it adds nothing and returns the chunk, for an open part.
     */
    private byte @Nullable [] totalsOrChunk(final long part, final long point, final long asked, final long askedSums) {
      final LendingStore lending = lender;
      if (lending == null) {
        final byte[] bytes = firstChunk(store, part);
        final int found = totals(MemorySegment.ofArray(bytes), point, row, asked, askedSums);
        if (found == FULL_CHUNK) {
          return bytes;
        }
        if (found == ROW) {
          sums.addRow(row, asked, askedSums);
        }
        return null;
      }
      for (int attempt = 0; attempt < LENT_ATTEMPTS; attempt++) {
        final MemorySegment lent = lending.lend(part);
        if (lent == null) {
          throw new IllegalStateException("Missing temporal aggregate part");
        }
        final int found;
        byte[] copy = null;
        try {
          found = totals(lent, point, row, asked, askedSums);
          if (found == FULL_CHUNK) {
            copy = lent.toArray(ValueLayout.JAVA_BYTE);
          }
        } catch (final RuntimeException failure) {
          // Bytes of other content can break any rule of a part: only stored bytes are refused.
          if (lending.lentIsStored()) {
            throw failure;
          }
          continue;
        }
        if (lending.lentIsStored()) {
          if (found == ROW) {
            sums.addRow(row, asked, askedSums);
          }
          return copy;
        }
      }
      throw new IllegalStateException("Temporal aggregate leaf did not stabilize");
    }

    public AggregateSummary point(final long[] parts, final long point) {
      return point(parts, point, null);
    }

    public AggregateSummary point(final long[] parts, final long point, final @Nullable Delta tail) {
      return point(parts, point, tail, ALL_LANES, ALL_LANES, ALL_LANES);
    }

    /**
     * The answer at one coordinate, as far as it is asked for (FMT-605). Each argument has one bit for
     * each lane, the lowest for the first declared lane. The record count is always exact. What was not
     * asked is not read: such a lane has no present values, the sum 0 and no extrema, except that its
     * present values are read for its sum or its extrema.
     *
     * @param counted the lanes whose number of present values is answered
     * @param added the lanes whose sum is answered
     * @param extremes the lanes whose minimum and maximum are answered
     */
    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there. Error Prone 2.50.0 crashes on this
    // method's literals.
    @SuppressWarnings({"StringConcatToTextBlock", "java:S3776"})
    public AggregateSummary point(final long[] parts, final long point, final @Nullable Delta tail, final long counted,
        final long added, final long extremes) {
      if (parts.length > MAX_PARTS || point < 0 || point >= (1L << height)) {
        throw new IllegalArgumentException("Invalid aggregate point or part count");
      }
      final long asked = (counted | added | extremes) & declaredLanes;
      final long askedSums = added & declaredLanes;
      final long askedExtrema = extremes & extremaLanesMask;
      Arrays.fill(sums.data, 0L);
      int open = 0;
      try {
        for (int at = 0; at < parts.length; at++) {
          // Without extrema a part of one chunk gives its totals without being opened or copied.
          final byte[] bytes = askedExtrema == 0
              ? totalsOrChunk(parts[at], point, asked, askedSums)
              : firstChunk(store, parts[at]);
          if (bytes == null) {
            continue;
          }
          if (open == opened.size()) {
            opened.add(new Part());
          }
          final Part part = opened.get(open++);
          part.open(store, parts[at], bytes);
          part.point(point, sums, vectors, asked, askedSums, askedExtrema);
        }
        if (tail != null) {
          tail.point(point, sums, vectors);
        }
        if ((asked & askedSums) != declaredLanes) {
          // The tail has added every lane, the parts only what was asked.
          sums.keep(asked, askedSums);
        }
        sums.validate();
        for (int lane = 0; lane < lanes; lane++) {
          final long present = summary.present(lane);
          final long minimum;
          final long maximum;
          if (present == 0) {
            minimum = Long.MAX_VALUE;
            maximum = Long.MIN_VALUE;
          } else if ((askedExtrema >>> lane & 1) != 0) {
            final List<Vector> found = vectors.get(lane);
            if (found.size() > positions.length) {
              positions = new int[found.size()];
              candidates = new long[found.size()];
            }
            minimum = extreme(found, present, false, positions, candidates);
            maximum = extreme(found, present, true, positions, candidates);
          } else {
            minimum = 0;
            maximum = 0;
          }
          summary.setExtrema(lane, minimum, maximum);
        }
        return summary;
      } finally {
        // Parts and vectors retain chunks; release them after evaluation, including on corruption.
        for (int at = 0; at < open; at++) {
          opened.get(at).release();
        }
        if (askedExtrema != 0 || tail != null) {
          for (int lane = 0; lane < lanes; lane++) {
            vectors.get(lane).clear();
          }
        }
      }
    }
  }

  /**
   * The lowest or the highest value that is still present in the vectors of one lane.
   *
   * @param positions scratch of at least as many places as there are vectors: where the search stands
   *        in each
   * @param values scratch of the same length: the value read at that place, so that a packed value is
   *        decoded once a round and not once to find the candidate and once more to compare with it
   */
  private static long extreme(final List<Vector> vectors, final long present, final boolean maximum,
      final int[] positions, final long[] values) {
    final int size = vectors.size();
    for (int i = 0; i < size; i++) {
      positions[i] = maximum
          ? vectors.get(i).size - 1
          : 0;
    }
    for (int attempt = 0; attempt < CANDIDATE_LIMIT; attempt++) {
      long candidate = maximum
          ? Long.MIN_VALUE
          : Long.MAX_VALUE;
      boolean found = false;
      for (int i = 0; i < size; i++) {
        final Vector vector = vectors.get(i);
        if (positions[i] >= 0 && positions[i] < vector.size) {
          final long value = vector.value(positions[i]);
          values[i] = value;
          candidate = maximum
              ? Math.max(candidate, value)
              : Math.min(candidate, value);
          found = true;
        }
      }
      if (!found) {
        throw new IllegalStateException("Missing live temporal aggregate extremum");
      }
      long count = 0;
      for (int i = 0; i < size; i++) {
        final Vector vector = vectors.get(i);
        // A place inside its vector had its value read in the loop above.
        if (positions[i] >= 0 && positions[i] < vector.size && values[i] == candidate) {
          count = Math.addExact(count, vector.frequency(positions[i]));
          positions[i] += maximum
              ? -1
              : 1;
        }
      }
      if (count < 0) {
        throw new IllegalStateException("Negative temporal aggregate candidate frequency");
      }
      if (count != 0) {
        return candidate;
      }
    }
    // Long deletion runs use logarithmic weighted selection instead of scanning removed values.
    long low = Long.MAX_VALUE;
    long high = Long.MIN_VALUE;
    for (final Vector vector : vectors) {
      low = Math.min(low, vector.value(0));
      high = Math.max(high, vector.value(vector.size - 1));
    }
    final long rank = maximum
        ? present
        : 1;
    while (low < high) {
      final long mid = (low & high) + ((low ^ high) >> 1);
      long count = 0;
      for (final Vector vector : vectors) {
        count = Math.addExact(count, vector.through(mid));
      }
      if (count >= rank) {
        high = mid;
      } else {
        low = mid + 1;
      }
    }
    return low;
  }
}
