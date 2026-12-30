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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static io.sirix.index.aggregate.TemporalAggregatePacking.bits;
import static io.sirix.index.aggregate.TemporalAggregatePacking.octetAt;
import static io.sirix.index.aggregate.TemporalAggregatePacking.signedSize;
import static io.sirix.index.aggregate.TemporalAggregatePacking.unsignedAt;
import static io.sirix.index.aggregate.TemporalAggregatePacking.unsignedSize;

/**
 * Immutable group parts: endpoint prefix sums and compact, signed extrema-frequency vectors.
 *
 * <p>
 * FMT-601 and FMT-604 own the stored bytes. Every number is a base and a difference of just enough
 * bits, and every read decodes the one field it needs where it lies.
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

  @FunctionalInterface
  public interface Store {
    /** The bytes of one chunk, or null if it is not stored; a reader refuses the part then. */
    byte @Nullable [] read(long part, int chunk);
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
  }

  /** Signed prefix arithmetic; only a final checkpoint or query result needs nonnegative counts. */
  private final class Sums {
    private final long[] data = new long[1 + 3 * lanes];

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
      endpointsRead += part.endpointCount;
      long before = -1;
      for (int row = 0; row < part.endpointCount; row++) {
        final long coordinate = part.coordinate(row);
        if (coordinate <= before || coordinate > (1L << height)) {
          throw new IllegalStateException("Temporal aggregate endpoints do not ascend within the domain");
        }
        before = coordinate;
        Arrays.fill(current.data, 0);
        part.addSums(row, current);
        final Sums target = endpoint(coordinate);
        target.add(current, false);
        final Sums spare;
        if (previous == null) {
          spare = part.endpointCount == 1
              ? current
              : new Sums();
        } else {
          target.add(previous, true);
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
      if (compact.isEmpty()) {
        weight = totals.weight();
        final Output out = header(TREE, totals, 1, totals.bits()).unsigned(0);
        totals.describe(out);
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
      final int own = unsignedSize(compact.size()) + unsignedSize(vectors.bits) + 1 + unsignedSize(identities.base())
          + vectors.descriptorBytes();
      final Output out =
          header(TREE, totals, own, totals.bits() + compact.size() * rowBits + vectors.bits).unsigned(compact.size())
                                                                                            .unsigned(vectors.bits);
      totals.describe(out);
      out.octet(identityWidth).unsigned(identities.base());
      vectors.describe(out);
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
      int own = extremaLanes;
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
        if (count != 0) {
          own += range.descriptorBytes();
        }
      }
      summaryNodesWritten += candidates;
      weight = totals.weight() + 2L * extremaLanes + 4L * candidates;
      final Output out = header(CANDIDATES, totals, own, size);
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          out.octet(counts[lane]);
        }
      }
      totals.describe(out);
      for (int lane = 0; lane < lanes; lane++) {
        if (counts[lane] != 0) {
          values[lane].describe(out);
        }
      }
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

    /**
     * A slot of the final size with the fields common to both kinds.
     *
     * @param own the header and descriptor bytes that only this kind has
     */
    private Output header(final int kind, final Totals totals, final int own, final long packedBits) {
      return new Output(3 + unsignedSize(totals.size) + totals.descriptorBytes() + own, packedBits).octet(kind)
                                                                                                   .octet(height)
                                                                                                   .octet(lanes)
                                                                                                   .unsigned(
                                                                                                       totals.size);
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

    private int descriptorBytes() {
      return 1 + signedSize(base());
    }

    private void describe(final Output out) {
      out.octet(width()).signed(base());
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
    private int descriptorBytes;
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
      descriptorBytes = 3 + unsignedSize(coordinateBase) + signedSize(countBase);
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
      descriptorBytes += 1 + signedSize(smallest);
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
      descriptorBytes += 1 + signedSize(smallestLow) + signedSize(describedHigh(smallestHigh, smallestLow));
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

    private int descriptorBytes() {
      return descriptorBytes;
    }

    private void describe(final Output out) {
      if (size == 0) {
        return;
      }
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

    private int descriptorBytes() {
      int bytes = 0;
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          bytes += 1 + values[lane].descriptorBytes() + excess[lane].descriptorBytes();
        }
      }
      return bytes;
    }

    private void describe(final Output out) {
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          out.octet(sizes[lane].width());
          values[lane].describe(out);
          excess[lane].describe(out);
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

    private void open(final Store source, final long part) {
      store = source;
      id = part;
      final byte[] bytes = source.read(part, 0);
      if (bytes == null) {
        throw new IllegalStateException("Missing temporal aggregate part");
      }
      first = bytes;
      final int kind = octetAt(bytes, 0);
      raw = kind == CANDIDATES;
      if ((kind != TREE && !raw) || octetAt(bytes, 1) != height || octetAt(bytes, 2) != lanes) {
        throw new IllegalStateException("Invalid temporal aggregate part format, domain or lanes");
      }
      // The position stays in a local variable: a point read opens every part of its group, and a load
      // and a store for each of the descriptors would cost more than the binary search.
      int at = 3;
      final long endpoints = limited(unsignedAt(bytes, at), Integer.MAX_VALUE);
      at += unsignedSize(endpoints);
      endpointCount = (int) endpoints;
      nodeCount = 0;
      vectorBits = 0;
      if (raw) {
        if (endpointCount < 2) {
          throw new IllegalStateException("Temporal aggregate candidates without endpoints");
        }
        at = readCandidateCounts(bytes, at);
      } else {
        final long nodes = limited(unsignedAt(bytes, at), Integer.MAX_VALUE);
        at += unsignedSize(nodes);
        nodeCount = (int) nodes;
        if (nodeCount != 0) {
          vectorBits = limited(unsignedAt(bytes, at), (long) Integer.MAX_VALUE * Byte.SIZE);
          at += unsignedSize(vectorBits);
        }
      }
      sumsRow = 0;
      coordinateWidth = 0;
      if (endpointCount != 0) {
        at = describeTotals(bytes, at);
      }
      nodeRow = 0;
      if (nodeCount != 0) {
        at = describeTree(bytes, at);
      }
      if (raw) {
        at = describeCandidates(bytes, at);
      }
      locate(bytes, (long) at << 3);
    }

    private int readCandidateCounts(final byte[] bytes, final int offset) {
      int at = offset;
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          columns[lane].candidates = width(bytes, at++, MAX_RAW_CHANGES);
        }
      }
      return at;
    }

    /** Derives from the descriptors where every table starts and where the part ends. */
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
      lastChunk = chunkCount(length) - 1;
      select(0, stored);
    }

    private int describeTotals(final byte[] bytes, final int offset) {
      shift = width(bytes, offset, MAX_SHIFT);
      coordinateWidth = width(bytes, offset + 1, COORDINATE_BITS);
      coordinateBase = limited(unsignedAt(bytes, offset + 2), Long.MAX_VALUE);
      int at = offset + 2 + unsignedSize(coordinateBase);
      countWidth = width(bytes, at++, Long.SIZE);
      long number = unsignedAt(bytes, at);
      at += unsignedSize(number);
      countBase = TemporalAggregatePacking.signed(number);
      int row = countWidth;
      for (int lane = 0; lane < lanes; lane++) {
        final LaneColumns column = columns[lane];
        final int missingWidth = width(bytes, at++, Long.SIZE);
        column.missingWidth = (short) missingWidth;
        number = unsignedAt(bytes, at);
        at += unsignedSize(number);
        column.missingBase = TemporalAggregatePacking.signed(number);
        row += missingWidth;
        if (summed[lane]) {
          final int sumWidth = width(bytes, at++, 2 * Long.SIZE);
          column.sumWidth = (short) sumWidth;
          number = unsignedAt(bytes, at);
          at += unsignedSize(number);
          final long low = TemporalAggregatePacking.signed(number);
          column.sumLow = low;
          number = unsignedAt(bytes, at);
          at += unsignedSize(number);
          column.sumHigh = TemporalAggregatePacking.signed(number) + (low >> 63);
          row += sumWidth;
        }
      }
      sumsRow = row;
      return at;
    }

    private int describeTree(final byte[] bytes, final int offset) {
      identityWidth = width(bytes, offset, COORDINATE_BITS);
      identityBase = limited(unsignedAt(bytes, offset + 1), Long.MAX_VALUE);
      int at = offset + 1 + unsignedSize(identityBase);
      linkWidth = bits(nodeCount);
      startWidth = bits(vectorBits);
      int row = identityWidth + 2 * linkWidth;
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          final LaneColumns column = columns[lane];
          column.reference = row;
          column.sizeWidth = (short) width(bytes, at++, Integer.SIZE - 1);
          row += startWidth + column.sizeWidth;
          column.valueWidth = (short) width(bytes, at++, Long.SIZE);
          long number = unsignedAt(bytes, at);
          at += unsignedSize(number);
          column.valueBase = TemporalAggregatePacking.signed(number);
          column.excessWidth = (short) width(bytes, at++, Long.SIZE);
          number = unsignedAt(bytes, at);
          at += unsignedSize(number);
          column.excessBase = TemporalAggregatePacking.signed(number);
        }
      }
      nodeRow = row;
      return at;
    }

    private int describeCandidates(final byte[] bytes, final int offset) {
      int at = offset;
      for (int lane = 0; lane < lanes; lane++) {
        final LaneColumns column = columns[lane];
        if (extrema[lane] && column.candidates != 0) {
          column.valueWidth = (short) width(bytes, at++, Long.SIZE);
          final long number = unsignedAt(bytes, at);
          at += unsignedSize(number);
          column.valueBase = TemporalAggregatePacking.signed(number);
        }
      }
      return at;
    }

    private static int width(final byte[] bytes, final int offset, final int limit) {
      final int value = octetAt(bytes, offset);
      if (value > limit) {
        throw new IllegalStateException("Temporal aggregate width or count above its limit");
      }
      return value;
    }

    private static long limited(final long value, final long limit) {
      if (value < 0 || value > limit) {
        throw new IllegalStateException("Temporal aggregate number above its limit");
      }
      return value;
    }

    /** Drops every chunk, so that a reader kept between reads holds no stored bytes. */
    private void release() {
      first = null;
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

    private long coordinate(final int row) {
      return (coordinateBase + field(endpointsStart + (long) row * coordinateWidth, coordinateWidth)) << shift;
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
      if (lastStart > STRIDE_BITS) {
        final int last = (int) ((lastStart - 1) / STRIDE_BITS);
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

    private void addSums(final int row, final Sums target) {
      final long[] data = target.data;
      long position = sumsStart + (long) row * sumsRow;
      final long count = countBase + field(position, countWidth);
      position += countWidth;
      data[0] = Math.addExact(data[0], count);
      for (int lane = 0; lane < lanes; lane++) {
        final LaneColumns column = columns[lane];
        final int offset = 1 + 3 * lane;
        final long missing = column.missingBase + field(position, column.missingWidth);
        position += column.missingWidth;
        data[offset] = Math.addExact(data[offset], count - missing);
        if (summed[lane]) {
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
      final int size = (int) field(node + column.reference + startWidth, column.sizeWidth);
      if (size == 0) {
        return null;
      }
      final long start = field(node + column.reference, startWidth);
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
      // A point read looks at every candidate, so fields that fit into one number are read together.
      final long ranks = field(position, 2 * rankWidth);
      candidateFrom = (int) (ranks & (1L << rankWidth) - 1);
      candidateTo = (int) (ranks >>> rankWidth);
      final int width = column.valueWidth;
      final long start = position + 2 * rankWidth;
      final long sign;
      if (width < Long.SIZE) {
        final long value = field(start, width + 1);
        candidateValue = column.valueBase + (value & (1L << width) - 1);
        sign = value >>> width;
      } else {
        candidateValue = column.valueBase + field(start, width);
        sign = field(start + width, 1);
      }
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

    private void point(final long point, final Sums sums, final List<List<Vector>> vectors) {
      final int through = endpointsThrough(point);
      if (through != 0) {
        addSums(through - 1, sums);
      }
      if (raw) {
        for (int lane = 0; lane < lanes; lane++) {
          if (extrema[lane]) {
            final Vector vector = candidatesAt(columns[lane], through);
            if (vector != null) {
              vectors.get(lane).add(vector);
            }
          }
        }
      } else if (nodeCount != 0) {
        descend(point, vectors);
      }
    }

    // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
    // Splitting it changes what the compiler inlines there.
    @SuppressWarnings("java:S3776")
    private void descend(final long point, final List<List<Vector>> vectors) {
      int row = 0;
      for (int visited = 0; visited <= height; visited++) {
        final long node = nodeStart(row);
        final long identity = identity(node);
        final int depth = Long.SIZE - 1 - Long.numberOfLeadingZeros(identity);
        final int below = height - depth;
        final long lower = (identity - (1L << depth)) << below;
        if (point < lower || point - lower >= (1L << below)) {
          return;
        }
        for (int lane = 0; lane < lanes; lane++) {
          if (extrema[lane]) {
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
        final long link = field(node + identityWidth + (long) side * linkWidth, linkWidth);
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

  public PointReader reader(final Store store) {
    return new PointReader(Objects.requireNonNull(store));
  }

  /**
   * Single-scan scratch, confined to one thread. A point result is valid only until this reader
   * evaluates another point; copy it into caller-owned storage before retaining it across calls.
   */
  public final class PointReader {
    private final Store store;
    private final Sums sums = new Sums();
    private final List<Part> opened = new ArrayList<>();
    private final List<List<Vector>> vectors = new ArrayList<>(lanes);
    private final AggregateSummary summary = new AggregateSummary(lanes);

    private PointReader(final Store store) {
      this.store = store;
      for (int lane = 0; lane < lanes; lane++) {
        vectors.add(new ArrayList<>());
      }
    }

    public AggregateSummary point(final long[] parts, final long point) {
      return point(parts, point, null);
    }

    @SuppressWarnings("StringConcatToTextBlock") // Error Prone 2.50.0 crashes on this method's literals.
    public AggregateSummary point(final long[] parts, final long point, final @Nullable Delta tail) {
      if (parts.length > MAX_PARTS || point < 0 || point >= (1L << height)) {
        throw new IllegalArgumentException("Invalid aggregate point or part count");
      }
      Arrays.fill(sums.data, 0L);
      try {
        for (int at = 0; at < parts.length; at++) {
          if (at == opened.size()) {
            opened.add(new Part());
          }
          final Part part = opened.get(at);
          part.open(store, parts[at]);
          part.point(point, sums, vectors);
        }
        if (tail != null) {
          tail.point(point, sums, vectors);
        }
        sums.validate();
        summary.setSums(sums.data);
        for (int lane = 0; lane < lanes; lane++) {
          final long present = summary.present(lane);
          final long minimum;
          final long maximum;
          if (present == 0) {
            minimum = Long.MAX_VALUE;
            maximum = Long.MIN_VALUE;
          } else if (extrema[lane]) {
            minimum = extreme(vectors.get(lane), present, false);
            maximum = extreme(vectors.get(lane), present, true);
          } else {
            minimum = 0;
            maximum = 0;
          }
          summary.setExtrema(lane, minimum, maximum);
        }
        return summary;
      } finally {
        // Parts and vectors retain chunks; release them after evaluation, including on corruption.
        for (int at = 0; at < opened.size(); at++) {
          opened.get(at).release();
        }
        for (int lane = 0; lane < lanes; lane++) {
          vectors.get(lane).clear();
        }
      }
    }
  }

  private static long extreme(final List<Vector> vectors, final long present, final boolean maximum) {
    final int[] positions = new int[vectors.size()];
    if (maximum) {
      for (int i = 0; i < positions.length; i++) {
        positions[i] = vectors.get(i).size - 1;
      }
    }
    for (int attempt = 0; attempt < CANDIDATE_LIMIT; attempt++) {
      long candidate = maximum
          ? Long.MIN_VALUE
          : Long.MAX_VALUE;
      boolean found = false;
      for (int i = 0; i < positions.length; i++) {
        final Vector vector = vectors.get(i);
        if (positions[i] >= 0 && positions[i] < vector.size) {
          final long value = vector.value(positions[i]);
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
      for (int i = 0; i < positions.length; i++) {
        final Vector vector = vectors.get(i);
        if (positions[i] >= 0 && positions[i] < vector.size && vector.value(positions[i]) == candidate) {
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
