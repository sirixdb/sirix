package io.sirix.index.aggregate;

import io.sirix.index.changelog.TemporalAggregateCatchUpBudget;
import it.unimi.dsi.fastutil.objects.Object2LongOpenHashMap;
import java.io.ByteArrayOutputStream;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrays;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.Long2LongRBTreeMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectRBTreeMap;
import io.sirix.index.aggregate.TemporalAggregatePacking.Output;
import io.sirix.page.pax.BitUnpackSimd;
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

  private final TemporalAggregateSpec spec;
  private final int height;
  private final int lanes;
  /** Whether a lane keeps extrema. */
  private final boolean[] extrema;
  private final int extremaLanes;
  /** Totals of all lanes at one endpoint: one for each lane, and two more for its sum. */
  private final int totalsPerEndpoint;

  public TemporalAggregateParts(final TemporalAggregateSpec spec, final int height) {
    this.spec = Objects.requireNonNull(spec);
    if (height < 2 || height > 62) {
      throw new IllegalArgumentException("Invalid aggregate domain height");
    }
    this.height = height;
    lanes = spec.lanes().size();
    extrema = new boolean[lanes];
    int withExtrema = 0;
    int totals = lanes;
    for (int lane = 0; lane < lanes; lane++) {
      extrema[lane] = spec.lanes().get(lane).hasExtrema();
      if (extrema[lane]) {
        withExtrema++;
      }
      if (hasSum(lane)) {
        totals += 2;
      }
    }
    extremaLanes = withExtrema;
    totalsPerEndpoint = totals;
  }

  private boolean hasSum(final int lane) {
    return (spec.lanes().get(lane).operations() & TemporalAggregateSpec.SUM) != 0;
  }

  /** Signed prefix arithmetic; only a final checkpoint or query result needs nonnegative counts. */
  private final class Sums {
    private final long[] data = new long[1 + 3 * lanes];

    private void row(final long[] values, final long mask, final int sign) {
      data[0] = Math.addExact(data[0], sign);
      for (int lane = 0; lane < lanes; lane++) {
        if ((mask & (1L << lane)) == 0) {
          continue;
        }
        final int offset = 1 + 3 * lane;
        data[offset] = Math.addExact(data[offset], sign);
        if (hasSum(lane)) {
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
      if (hasSum(lane)) {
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
      if (hasSum(lane)) {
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
    private long chunkTurns;
    private long summaryNodesRead;
    private long summaryNodesWritten;
    private long weight;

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
      return chunkTurns;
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
      final Part part = new Part(store);
      part.open(partId);
      materializeRaw();
      Sums previous = new Sums();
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
        target.add(previous, true);
        final Sums swap = previous;
        previous = current;
        current = swap;
      }
      if (part.raw) {
        mergeCandidates(part);
      } else {
        mergeNodes(part);
      }
      chunkTurns += part.turns;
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
      final LongOpenHashSet required = new LongOpenHashSet();
      if (!checkpoint && raw != null) {
        for (final IntervalChange change : raw) {
          required.add(change.from);
          required.add(change.to);
        }
      }
      final Totals totals = new Totals(endpoints.size());
      final Sums accumulated = new Sums();
      long[] previous = new long[accumulated.data.length];
      for (final var entry : endpoints.long2ObjectEntrySet()) {
        accumulated.add(entry.getValue(), false);
        if (checkpoint) {
          accumulated.validate();
        }
        if (!Arrays.equals(previous, accumulated.data) || required.contains(entry.getLongKey())) {
          final Sums prefix = accumulated.copy();
          totals.add(entry.getLongKey(), prefix);
          previous = prefix.data;
        }
      }
      return totals;
    }

    /** Nodes with values, and the nodes above two halves that both have some, by ascending identity. */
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
      weight = totals.weight() + (long) compact.size() * (2 + 2L * extremaLanes) + 2 * vectors.entryCount;
      final Output out = header(TREE, totals).unsigned(compact.size());
      if (!compact.isEmpty()) {
        out.unsigned(vectors.bits);
      }
      totals.describe(out);
      int linkWidth = 0;
      int rowBits = 0;
      if (!compact.isEmpty()) {
        out.octet(identities.width()).unsigned(identities.base());
        linkWidth = bits(compact.size());
        rowBits = identities.width() + 2 * linkWidth + vectors.describe(out);
      }
      out.reserve(totals.bits() + (long) compact.size() * rowBits + vectors.bits);
      totals.write(out);
      for (int row = 0; row < compact.size(); row++) {
        final Node node = compact.get(row);
        // No stored node has the identity 0, so a missing child gives the link 0.
        out.packed(node.id - identities.base(), identities.width())
           .packed(links.get(node.left), linkWidth)
           .packed(links.get(node.right), linkWidth);
        vectors.writeRow(out, row);
      }
      vectors.writeEntries(out);
      return out.toByteArray();
    }

    private byte[] encodeCandidates(final Totals totals, final List<IntervalChange> changes) {
      final Output out = header(CANDIDATES, totals);
      final Range[] values = new Range[lanes];
      final int[] counts = new int[lanes];
      final int rankWidth = bits(totals.size - 1L);
      long size = totals.bits();
      for (int lane = 0; lane < lanes; lane++) {
        if (!extrema[lane]) {
          continue;
        }
        values[lane] = new Range();
        for (final IntervalChange change : changes) {
          if ((change.mask & (1L << lane)) != 0) {
            counts[lane]++;
            values[lane].include(change.values[lane]);
          }
        }
        summaryNodesWritten += counts[lane];
        size += counts[lane] * (2L * rankWidth + values[lane].width() + 1);
        out.octet(counts[lane]);
      }
      totals.describe(out);
      for (int lane = 0; lane < lanes; lane++) {
        if (counts[lane] != 0) {
          values[lane].describe(out);
        }
      }
      weight = totals.weight() + 2L * extremaLanes + 4L * Arrays.stream(counts).sum();
      out.reserve(size);
      totals.write(out);
      for (int lane = 0; lane < lanes; lane++) {
        if (counts[lane] == 0) {
          continue;
        }
        final int column = lane;
        changes.sort(Comparator.<IntervalChange>comparingLong(change -> change.values[column])
                               .thenComparingLong(IntervalChange::from)
                               .thenComparingLong(IntervalChange::to)
                               .thenComparing(IntervalChange::sign, Comparator.reverseOrder()));
        for (final IntervalChange change : changes) {
          if ((change.mask & (1L << lane)) != 0) {
            out.packed(totals.rank(change.from), rankWidth)
               .packed(totals.rank(change.to), rankWidth)
               .packed(change.values[lane] - values[lane].base(), values[lane].width())
               .packed(change.sign >>> Integer.SIZE - 1, 1);
          }
        }
      }
      return out.toByteArray();
    }

    /**
     * An output that holds the longest header and descriptors, with the fields common to both kinds.
     */
    private Output header(final int kind, final Totals totals) {
      return new Output(64 + 64 * lanes).octet(kind).octet(height).octet(lanes).unsigned(totals.size);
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

    private void describe(final Output out) {
      out.octet(width()).signed(base());
    }
  }

  /** Smallest value and needed width of one column of 128-bit sums, each a high and a low word. */
  private static final class SumRange {
    private long smallestHigh = Long.MAX_VALUE;
    private long smallestLow = -1;
    private long largestHigh = Long.MIN_VALUE;
    private long largestLow;

    private void include(final long high, final long low) {
      if (compare(high, low, smallestHigh, smallestLow) < 0) {
        smallestHigh = high;
        smallestLow = low;
      }
      if (compare(high, low, largestHigh, largestLow) > 0) {
        largestHigh = high;
        largestLow = low;
      }
    }

    private static int compare(final long leftHigh, final long leftLow, final long rightHigh, final long rightLow) {
      return leftHigh == rightHigh
          ? Long.compareUnsigned(leftLow, rightLow)
          : Long.compare(leftHigh, rightHigh);
    }

    private long highDifference(final long high, final long low) {
      return high - smallestHigh - (Long.compareUnsigned(low, smallestLow) < 0
          ? 1
          : 0);
    }

    private int width() {
      final long high = highDifference(largestHigh, largestLow);
      return high == 0
          ? bits(largestLow - smallestLow)
          : Long.SIZE + bits(high);
    }

    private void describe(final Output out) {
      out.octet(width()).signed(smallestLow).signed(smallestHigh - (smallestLow >> 63));
    }

    private void write(final Output out, final long high, final long low, final int width) {
      out.packed(low - smallestLow, Math.min(width, Long.SIZE))
         .packed(highDifference(high, low), Math.max(0, width - Long.SIZE));
    }
  }

  /** The endpoint and sums tables of one part. */
  private final class Totals {
    private final long[] coordinates;
    private final Sums[] prefixes;
    private int size;
    private long union;
    private final Range shifted = new Range();
    private final Range counts = new Range();
    private final Range[] missing = new Range[lanes];
    private final SumRange[] sums = new SumRange[lanes];

    private Totals(final int capacity) {
      coordinates = new long[capacity];
      prefixes = new Sums[capacity];
      for (int lane = 0; lane < lanes; lane++) {
        missing[lane] = new Range();
        if (hasSum(lane)) {
          sums[lane] = new SumRange();
        }
      }
    }

    private void add(final long coordinate, final Sums prefix) {
      coordinates[size] = coordinate;
      prefixes[size++] = prefix;
      union |= coordinate;
      final long[] data = prefix.data;
      counts.include(data[0]);
      for (int lane = 0; lane < lanes; lane++) {
        final int offset = 1 + 3 * lane;
        missing[lane].include(Math.subtractExact(data[0], data[offset]));
        if (sums[lane] != null) {
          sums[lane].include(data[offset + 2], data[offset + 1]);
        }
      }
    }

    /** The header counts as four numbers. */
    private long weight() {
      return 4 + (long) size * (2 + totalsPerEndpoint);
    }

    private int rank(final long coordinate) {
      return Arrays.binarySearch(coordinates, 0, size, coordinate);
    }

    private int shift() {
      return union == 0
          ? 0
          : Long.numberOfTrailingZeros(union);
    }

    private void describe(final Output out) {
      if (size == 0) {
        return;
      }
      final int shift = shift();
      shifted.include(coordinates[0] >>> shift);
      shifted.include(coordinates[size - 1] >>> shift);
      out.octet(shift).octet(shifted.width()).unsigned(shifted.base());
      counts.describe(out);
      for (int lane = 0; lane < lanes; lane++) {
        missing[lane].describe(out);
        if (sums[lane] != null) {
          sums[lane].describe(out);
        }
      }
    }

    /** Bits of both tables. */
    private long bits() {
      if (size == 0) {
        return 0;
      }
      final int shift = shift();
      long row =
          TemporalAggregatePacking.bits((coordinates[size - 1] - coordinates[0]) >>> shift) + (long) counts.width();
      for (int lane = 0; lane < lanes; lane++) {
        row += missing[lane].width();
        if (sums[lane] != null) {
          row += sums[lane].width();
        }
      }
      return row * size;
    }

    private void write(final Output out) {
      if (size == 0) {
        return;
      }
      final int shift = shift();
      final long base = shifted.base();
      final int width = shifted.width();
      for (int row = 0; row < size; row++) {
        out.packed((coordinates[row] >>> shift) - base, width);
      }
      final int[] missingWidths = new int[lanes];
      final int[] sumWidths = new int[lanes];
      for (int lane = 0; lane < lanes; lane++) {
        missingWidths[lane] = missing[lane].width();
        sumWidths[lane] = sums[lane] == null
            ? 0
            : sums[lane].width();
      }
      final int countWidth = counts.width();
      for (int row = 0; row < size; row++) {
        final long[] data = prefixes[row].data;
        out.packed(data[0] - counts.base(), countWidth);
        for (int lane = 0; lane < lanes; lane++) {
          final int offset = 1 + 3 * lane;
          out.packed(data[0] - data[offset] - missing[lane].base(), missingWidths[lane]);
          if (sums[lane] != null) {
            sums[lane].write(out, data[offset + 2], data[offset + 1], sumWidths[lane]);
          }
        }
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
        sizes[lane] = new Range();
        sizes[lane].include(0);
        values[lane] = new Range();
        excess[lane] = new Range();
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
        widths[lane] = values[lane].width() + excess[lane].width();
      }
      for (final FrequencyValues vector : distinct) {
        vector.start = bits;
        bits += (long) widths[vector.lane] * (vector.entries.length / 2);
      }
    }

    /** Writes the descriptors and returns the bits of the vector fields of one node row. */
    private int describe(final Output out) {
      int rowBits = 0;
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          out.octet(sizes[lane].width());
          values[lane].describe(out);
          excess[lane].describe(out);
          rowBits += TemporalAggregatePacking.bits(bits) + sizes[lane].width();
        }
      }
      return rowBits;
    }

    private void writeRow(final Output out, final int row) {
      final int startWidth = TemporalAggregatePacking.bits(bits);
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          final FrequencyValues vector = rows[row][lane];
          out.packed(vector == null
              ? 0
              : vector.start, startWidth)
             .packed(vector == null
                 ? 0
                 : vector.entries.length / 2, sizes[lane].width());
        }
      }
    }

    private void writeEntries(final Output out) {
      for (final FrequencyValues vector : distinct) {
        final Range value = values[vector.lane];
        final Range over = excess[vector.lane];
        final int valueWidth = value.width();
        final int excessWidth = over.width();
        for (int entry = 0; entry < vector.entries.length; entry += 2) {
          out.packed(vector.entries[entry] - value.base(), valueWidth)
             .packed(vector.entries[entry + 1] - over.base(), excessWidth);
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
    private int missingWidth;
    private long missingBase;
    private int sumWidth;
    private long sumLow;
    private long sumHigh;
    /** Distance of the vector reference from the start of a node row. */
    private int reference;
    private int sizeWidth;
    private int valueWidth;
    private long valueBase;
    private int excessWidth;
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
    private final Store store;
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
    /** Next byte of the header and the descriptors in the first chunk. */
    private int cursor;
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

    private Part(final Store store) {
      this.store = store;
      for (int lane = 0; lane < lanes; lane++) {
        columns[lane] = new LaneColumns();
      }
    }

    private void open(final long part) {
      id = part;
      final byte[] bytes = store.read(part, 0);
      if (bytes == null) {
        throw new IllegalStateException("Missing temporal aggregate part");
      }
      first = bytes;
      cursor = 0;
      final int kind = octet(255);
      raw = kind == CANDIDATES;
      if ((kind != TREE && !raw) || octet(255) != height || octet(255) != lanes) {
        throw new IllegalStateException("Invalid temporal aggregate part format, domain or lanes");
      }
      endpointCount = (int) number(Integer.MAX_VALUE);
      nodeCount = 0;
      vectorBits = 0;
      if (raw) {
        if (endpointCount < 2) {
          throw new IllegalStateException("Temporal aggregate candidates without endpoints");
        }
        readCandidateCounts();
      } else {
        nodeCount = (int) number(Integer.MAX_VALUE);
        if (nodeCount != 0) {
          vectorBits = number((long) Integer.MAX_VALUE * Byte.SIZE);
        }
      }
      locate();
    }

    private void readCandidateCounts() {
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          columns[lane].candidates = octet(MAX_RAW_CHANGES);
        }
      }
    }

    /** Reads the descriptors and derives from them where every table starts and where the part ends. */
    private void locate() {
      sumsRow = 0;
      coordinateWidth = 0;
      if (endpointCount != 0) {
        describeTotals();
      }
      nodeRow = 0;
      if (nodeCount != 0) {
        describeTree();
      }
      if (raw) {
        for (int lane = 0; lane < lanes; lane++) {
          final LaneColumns column = columns[lane];
          if (extrema[lane] && column.candidates != 0) {
            column.valueWidth = octet(Long.SIZE);
            column.valueBase = signedNumber();
          }
        }
      }
      endpointsStart = (long) cursor << 3;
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
      final byte[] stored = Objects.requireNonNull(first);
      if (bytes > Integer.MAX_VALUE || stored.length != Math.min(bytes, CHUNK_BYTES)) {
        throw new IllegalStateException("Invalid temporal aggregate part length");
      }
      length = (int) bytes;
      lastChunk = chunkCount(length) - 1;
      select(0, stored);
    }

    private void describeTotals() {
      shift = octet(MAX_SHIFT);
      coordinateWidth = octet(COORDINATE_BITS);
      coordinateBase = number(Long.MAX_VALUE);
      countWidth = octet(Long.SIZE);
      countBase = signedNumber();
      sumsRow = countWidth;
      for (int lane = 0; lane < lanes; lane++) {
        final LaneColumns column = columns[lane];
        column.missingWidth = octet(Long.SIZE);
        column.missingBase = signedNumber();
        sumsRow += column.missingWidth;
        if (hasSum(lane)) {
          column.sumWidth = octet(2 * Long.SIZE);
          column.sumLow = signedNumber();
          column.sumHigh = signedNumber() + (column.sumLow >> 63);
          sumsRow += column.sumWidth;
        }
      }
    }

    private void describeTree() {
      identityWidth = octet(COORDINATE_BITS);
      identityBase = number(Long.MAX_VALUE);
      linkWidth = bits(nodeCount);
      startWidth = bits(vectorBits);
      nodeRow = identityWidth + 2 * linkWidth;
      for (int lane = 0; lane < lanes; lane++) {
        if (extrema[lane]) {
          final LaneColumns column = columns[lane];
          column.reference = nodeRow;
          column.sizeWidth = octet(Integer.SIZE - 1);
          column.valueWidth = octet(Long.SIZE);
          column.valueBase = signedNumber();
          column.excessWidth = octet(Long.SIZE);
          column.excessBase = signedNumber();
          nodeRow += startWidth + column.sizeWidth;
        }
      }
    }

    private int octet(final int limit) {
      final int value = octetAt(Objects.requireNonNull(first), cursor++);
      if (value > limit) {
        throw new IllegalStateException("Temporal aggregate width or count above its limit");
      }
      return value;
    }

    private long number(final long limit) {
      final long value = nextNumber();
      if (value < 0 || value > limit) {
        throw new IllegalStateException("Temporal aggregate number above its limit");
      }
      return value;
    }

    private long signedNumber() {
      return TemporalAggregatePacking.signed(nextNumber());
    }

    private long nextNumber() {
      final long value = unsignedAt(Objects.requireNonNull(first), cursor);
      cursor += unsignedSize(value);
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
      return BitUnpackSimd.decodeAt(window, offset, width);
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
        bytes = store.read(id, chunk);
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

    /** Number of endpoints at or before a coordinate. */
    private int endpointsThrough(final long point) {
      // Comparing stored differences saves the addition and the shift for every probed endpoint.
      final long target = (point >>> shift) - coordinateBase;
      int low = 0;
      int high = target < 0
          ? 0
          : endpointCount;
      while (low < high) {
        final int mid = (low + high) >>> 1;
        if (field(endpointsStart + (long) mid * coordinateWidth, coordinateWidth) <= target) {
          low = mid + 1;
        } else {
          high = mid;
        }
      }
      return low;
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
        if (hasSum(lane)) {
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
      long position = column.candidateStart + (long) index * candidateRow(column);
      final long previous = candidateValue;
      candidateFrom = (int) field(position, rankWidth);
      position += rankWidth;
      candidateTo = (int) field(position, rankWidth);
      position += rankWidth;
      candidateValue = column.valueBase + field(position, column.valueWidth);
      candidateSign = field(position + column.valueWidth, 1) == 0
          ? 1
          : -1;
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
            opened.add(new Part(store));
          }
          final Part part = opened.get(at);
          part.open(parts[at]);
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
