package io.sirix.index.aggregate;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * A plain model of a stored aggregate part, written from FMT-601 alone: ordinary collections, exact
 * numbers and one bit or one byte at a time. It shares no code with the engine's encoder or reader.
 */
final class TemporalAggregatePartImage {
  /** One signed interval change. A null value means that the record has none in this lane. */
  record Change(long from, long to, List<Long> values, int sign) {
  }

  /** What one lane stores. */
  record Lane(boolean sum, boolean extrema) {
  }

  /** One entry of a frequency vector: a value and the frequencies up to and including it. */
  record Entry(long value, long prefix) {
  }

  record Node(long id, int left, int right, List<List<Entry>> vectors) {
  }

  record Candidate(int from, int to, long value, int sign) {
  }

  final int height;
  final List<Lane> lanes;
  final List<Long> endpoints = new ArrayList<>();
  final List<Long> counts = new ArrayList<>();
  final List<List<Long>> missing = new ArrayList<>();
  final List<List<BigInteger>> sums = new ArrayList<>();
  final List<Node> nodes = new ArrayList<>();
  final List<List<Candidate>> candidates = new ArrayList<>();
  boolean tree = true;
  /**
   * Columns are at least this wide, up to the limit of the column. Zero gives the canonical image.
   */
  int minimumWidth;

  TemporalAggregatePartImage(final int height, final List<Lane> lanes) {
    this.height = height;
    this.lanes = lanes;
    for (int lane = 0; lane < lanes.size(); lane++) {
      missing.add(new ArrayList<>());
      sums.add(new ArrayList<>());
      candidates.add(new ArrayList<>());
    }
  }

  /** The tables that hold these changes, computed by looking at every change for every fact. */
  static TemporalAggregatePartImage of(final int height, final List<Lane> lanes, final List<Change> changes,
      final boolean checkpoint) {
    final TemporalAggregatePartImage image = new TemporalAggregatePartImage(height, lanes);
    final List<Change> extrema = changes.stream().filter(change -> {
      for (int lane = 0; lane < lanes.size(); lane++) {
        if (lanes.get(lane).extrema() && change.values().get(lane) != null) {
          return true;
        }
      }
      return false;
    }).toList();
    image.tree = checkpoint || extrema.isEmpty() || extrema.size() > 64;
    image.totals(changes, image.tree
        ? List.of()
        : extrema);
    if (image.tree) {
      image.timeTree(extrema);
    } else {
      image.candidates(extrema);
    }
    return image;
  }

  private void totals(final List<Change> changes, final List<Change> kept) {
    final TreeSet<Long> points = new TreeSet<>();
    for (final Change change : changes) {
      points.add(change.from());
      points.add(change.to());
    }
    final TreeSet<Long> required = new TreeSet<>();
    for (final Change change : kept) {
      required.add(change.from());
      required.add(change.to());
    }
    List<Object> previous = null;
    for (final long point : points) {
      long count = 0;
      final long[] present = new long[lanes.size()];
      final BigInteger[] sum = new BigInteger[lanes.size()];
      Arrays.fill(sum, BigInteger.ZERO);
      for (final Change change : changes) {
        if (change.from() <= point && point < change.to()) {
          count += change.sign();
          for (int lane = 0; lane < sum.length; lane++) {
            final Long value = change.values().get(lane);
            if (value != null) {
              present[lane] += change.sign();
              sum[lane] = sum[lane].add(BigInteger.valueOf(value).multiply(BigInteger.valueOf(change.sign())));
            }
          }
        }
      }
      final List<Object> totals = new ArrayList<>();
      totals.add(count);
      for (int lane = 0; lane < sum.length; lane++) {
        totals.add(present[lane]);
        totals.add(lanes.get(lane).sum()
            ? sum[lane]
            : BigInteger.ZERO);
      }
      final boolean changed = previous == null
          ? totals.stream().anyMatch(total -> ((Number) total).doubleValue() != 0)
          : !totals.equals(previous);
      if (!changed && !required.contains(point)) {
        continue;
      }
      previous = totals;
      endpoints.add(point);
      counts.add(count);
      for (int lane = 0; lane < sum.length; lane++) {
        missing.get(lane).add(count - present[lane]);
        sums.get(lane).add(sum[lane]);
      }
    }
  }

  private void candidates(final List<Change> changes) {
    for (int lane = 0; lane < lanes.size(); lane++) {
      if (!lanes.get(lane).extrema()) {
        continue;
      }
      for (final Change change : changes) {
        if (change.values().get(lane) != null) {
          candidates.get(lane)
                    .add(new Candidate(endpoints.indexOf(change.from()), endpoints.indexOf(change.to()),
                        change.values().get(lane), change.sign()));
        }
      }
      candidates.get(lane)
                .sort(Comparator.comparingLong(Candidate::value)
                                .thenComparingInt(Candidate::from)
                                .thenComparingInt(Candidate::to)
                                .thenComparingInt(candidate -> -candidate.sign()));
    }
  }

  private void timeTree(final List<Change> changes) {
    final Map<Long, List<TreeMap<Long, Long>>> frequencies = new TreeMap<>();
    for (final Change change : changes) {
      for (int lane = 0; lane < lanes.size(); lane++) {
        if (lanes.get(lane).extrema() && change.values().get(lane) != null) {
          cover(1, 0, 1L << height, change, lane, frequencies);
        }
      }
    }
    frequencies.values().removeIf(node -> node.stream().allMatch(TreeMap::isEmpty));
    // A node is stored if it has values or if both of its halves contain stored nodes.
    final TreeSet<Long> stored = new TreeSet<>(frequencies.keySet());
    for (final long id : frequencies.keySet()) {
      for (long parent = id >>> 1; parent != 0; parent >>>= 1) {
        if (contains(frequencies, parent << 1) && contains(frequencies, (parent << 1) | 1)) {
          stored.add(parent);
        }
      }
    }
    final List<Long> order = List.copyOf(stored);
    for (final long id : order) {
      final List<List<Entry>> vectors = new ArrayList<>();
      for (int lane = 0; lane < lanes.size(); lane++) {
        final List<Entry> vector = new ArrayList<>();
        final List<TreeMap<Long, Long>> node = frequencies.get(id);
        if (node != null) {
          long prefix = 0;
          for (final var entry : node.get(lane).entrySet()) {
            prefix += entry.getValue();
            vector.add(new Entry(entry.getKey(), prefix));
          }
        }
        vectors.add(vector);
      }
      nodes.add(new Node(id, topmost(order, id << 1), topmost(order, (id << 1) | 1), vectors));
    }
  }

  private void cover(final long id, final long from, final long to, final Change change, final int lane,
      final Map<Long, List<TreeMap<Long, Long>>> frequencies) {
    if (change.to() <= from || to <= change.from()) {
      return;
    }
    if (change.from() <= from && to <= change.to()) {
      final List<TreeMap<Long, Long>> node = frequencies.computeIfAbsent(id, ignored -> {
        final List<TreeMap<Long, Long>> empty = new ArrayList<>();
        lanes.forEach(each -> empty.add(new TreeMap<>()));
        return empty;
      });
      node.get(lane).merge(change.values().get(lane), (long) change.sign(), Long::sum);
      node.get(lane).values().removeIf(count -> count == 0);
      return;
    }
    final long middle = from + (to - from) / 2;
    cover(id << 1, from, middle, change, lane, frequencies);
    cover((id << 1) | 1, middle, to, change, lane, frequencies);
  }

  private static boolean contains(final Map<Long, List<TreeMap<Long, Long>>> frequencies, final long ancestor) {
    return frequencies.keySet().stream().anyMatch(id -> below(id, ancestor));
  }

  private static boolean below(final long id, final long ancestor) {
    long at = id;
    while (at > ancestor) {
      at >>>= 1;
    }
    return at == ancestor;
  }

  /** The row of the topmost stored node at or below an identity, or -1. */
  private static int topmost(final List<Long> order, final long ancestor) {
    for (int row = 0; row < order.size(); row++) {
      if (below(order.get(row), ancestor)) {
        return row;
      }
    }
    return -1;
  }

  private static final class Column {
    private final BigInteger base;
    private final int width;

    private Column(final List<BigInteger> values, final int minimumWidth) {
      BigInteger smallest = values.isEmpty()
          ? BigInteger.ZERO
          : values.getFirst();
      BigInteger largest = smallest;
      for (final BigInteger value : values) {
        smallest = smallest.min(value);
        largest = largest.max(value);
      }
      base = smallest;
      width = Math.max(minimumWidth, largest.subtract(smallest).bitLength());
    }
  }

  private Column column(final List<Long> values, final int limit) {
    return new Column(values.stream().map(BigInteger::valueOf).toList(), Math.min(minimumWidth, limit));
  }

  private static final class Bits {
    private final BitSet bits = new BitSet();
    private int size;

    private void add(final BigInteger value, final int width) {
      for (int bit = 0; bit < width; bit++) {
        bits.set(size++, value.testBit(bit));
      }
    }

    private void add(final long value, final Column column) {
      add(BigInteger.valueOf(value).subtract(column.base), column.width);
    }
  }

  static int bits(final long value) {
    return BigInteger.valueOf(value).bitLength();
  }

  /**
   * An unsigned LEB128 number of minimal length, the form of the numbers of a group head (FMT-602).
   */
  static void unsigned(final ByteArrayOutputStream out, final BigInteger value) {
    BigInteger rest = value;
    while (rest.bitLength() > 7) {
      out.write(rest.intValue() & 127 | 128);
      rest = rest.shiftRight(7);
    }
    out.write(rest.intValue());
  }

  /** A signed number as the unsigned one that is stored: 0, -1, 1, -2 become 0, 1, 2, 3. */
  static BigInteger zigzag(final long value) {
    final BigInteger doubled = BigInteger.valueOf(value).shiftLeft(1);
    return value < 0
        ? doubled.negate().subtract(BigInteger.ONE)
        : doubled;
  }

  /**
   * The bytes before the packed region: kind, height and lanes, the octets, a half byte with the
   * length of each number, then the numbers in their fewest bytes.
   */
  static byte[] header(final int kind, final int height, final int lanes, final List<Integer> octets,
      final List<BigInteger> numbers) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(kind);
    out.write(height);
    out.write(lanes);
    octets.forEach(out::write);
    for (int number = 0; number < numbers.size(); number += 2) {
      final int low = (numbers.get(number).bitLength() + 7) / 8;
      final int high = number + 1 < numbers.size()
          ? (numbers.get(number + 1).bitLength() + 7) / 8
          : 0;
      out.write(low + 16 * high);
    }
    for (final BigInteger number : numbers) {
      for (int at = 0; at < (number.bitLength() + 7) / 8; at++) {
        out.write(number.shiftRight(8 * at).intValue() & 255);
      }
    }
    return out.toByteArray();
  }

  byte[] encode() {
    final List<Integer> octets = new ArrayList<>();
    final List<BigInteger> numbers = new ArrayList<>();
    final Bits packed = new Bits();
    numbers.add(BigInteger.valueOf(endpoints.size()));
    totalsTables(octets, numbers, packed);
    if (!tree) {
      candidateTables(octets, numbers, packed);
    } else if (lanes.stream().anyMatch(Lane::extrema)) {
      final int vectorBits = treeTables(octets, numbers, packed);
      numbers.add(1, BigInteger.valueOf(nodes.size()));
      numbers.add(2, BigInteger.valueOf(vectorBits));
    }
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes(header(tree
        ? 1
        : 2, height, lanes.size(), octets, numbers));
    final byte[] region = new byte[(packed.size + 7) / 8];
    final byte[] set = packed.bits.toByteArray();
    System.arraycopy(set, 0, region, 0, set.length);
    out.writeBytes(region);
    return out.toByteArray();
  }

  /** The weight of FMT-602: the 64-bit numbers of the content, whatever their widths. */
  long weight() {
    final long sumLanes = lanes.stream().filter(Lane::sum).count();
    final long extremaLanes = lanes.stream().filter(Lane::extrema).count();
    long weight = 4 + endpoints.size() * (2 + lanes.size() + 2 * sumLanes);
    if (!tree) {
      return weight + 2 * extremaLanes + 4L * candidates.stream().mapToInt(List::size).sum();
    }
    weight += nodes.size() * (2 + 2 * extremaLanes);
    for (int lane = 0; lane < lanes.size(); lane++) {
      final int at = lane;
      weight += 2L * nodes.stream().map(node -> node.vectors().get(at)).distinct().mapToInt(List::size).sum();
    }
    return weight;
  }

  private void totalsTables(final List<Integer> octets, final List<BigInteger> numbers, final Bits packed) {
    long all = 0;
    for (final long endpoint : endpoints) {
      all |= endpoint;
    }
    final int shift = all == 0
        ? 0
        : BigInteger.valueOf(all).getLowestSetBit();
    final List<Long> shifted = endpoints.stream().map(endpoint -> endpoint >> shift).toList();
    final Column coordinates = column(shifted, 63);
    octets.add(shift);
    octets.add(coordinates.width);
    numbers.add(coordinates.base);
    shifted.forEach(endpoint -> packed.add(endpoint, coordinates));
    final Column count = column(counts, 64);
    octets.add(count.width);
    numbers.add(zigzag(count.base.longValueExact()));
    final List<Column> absent = new ArrayList<>();
    final List<Column> totals = new ArrayList<>();
    for (int lane = 0; lane < lanes.size(); lane++) {
      absent.add(column(missing.get(lane), 64));
      octets.add(absent.getLast().width);
      numbers.add(zigzag(absent.getLast().base.longValueExact()));
      totals.add(new Column(sums.get(lane), minimumWidth));
      if (lanes.get(lane).sum()) {
        final BigInteger base = totals.getLast().base;
        octets.add(totals.getLast().width);
        numbers.add(zigzag(base.longValue()));
        numbers.add(zigzag(base.shiftRight(64).longValueExact() - (base.longValue() >> 63)));
      }
    }
    for (int row = 0; row < endpoints.size(); row++) {
      packed.add(counts.get(row), count);
      for (int lane = 0; lane < lanes.size(); lane++) {
        packed.add(missing.get(lane).get(row), absent.get(lane));
        if (lanes.get(lane).sum()) {
          packed.add(sums.get(lane).get(row).subtract(totals.get(lane).base), totals.get(lane).width);
        }
      }
    }
  }

  /** The columns and tables of the nodes and their vectors; returns the bits of the vector table. */
  private int treeTables(final List<Integer> octets, final List<BigInteger> numbers, final Bits packed) {
    final Column identity = column(nodes.stream().map(Node::id).toList(), 63);
    octets.add(identity.width);
    numbers.add(identity.base);
    final List<Column> sizes = new ArrayList<>();
    final List<Column> values = new ArrayList<>();
    final List<Column> excess = new ArrayList<>();
    for (int lane = 0; lane < lanes.size(); lane++) {
      final int at = lane;
      final List<Long> size = new ArrayList<>(List.of(0L));
      final List<Long> value = new ArrayList<>();
      final List<Long> over = new ArrayList<>();
      for (final Node node : nodes) {
        final List<Entry> vector = node.vectors().get(at);
        size.add((long) vector.size());
        for (int entry = 0; entry < vector.size(); entry++) {
          value.add(vector.get(entry).value());
          over.add(vector.get(entry).prefix() - entry - 1);
        }
      }
      sizes.add(column(size, 31));
      values.add(column(value, 64));
      excess.add(column(over, 64));
      if (lanes.get(lane).extrema()) {
        octets.add(sizes.getLast().width);
        octets.add(values.getLast().width);
        numbers.add(zigzag(values.getLast().base.longValueExact()));
        octets.add(excess.getLast().width);
        numbers.add(zigzag(excess.getLast().base.longValueExact()));
      }
    }
    final Bits vectors = new Bits();
    final List<Map<List<Entry>, Integer>> starts = new ArrayList<>();
    lanes.forEach(lane -> starts.add(new HashMap<>()));
    for (final Node node : nodes) {
      for (int lane = 0; lane < lanes.size(); lane++) {
        final List<Entry> vector = node.vectors().get(lane);
        if (vector.isEmpty() || starts.get(lane).containsKey(vector)) {
          continue;
        }
        starts.get(lane).put(vector, vectors.size);
        for (int entry = 0; entry < vector.size(); entry++) {
          vectors.add(vector.get(entry).value(), values.get(lane));
          vectors.add(vector.get(entry).prefix() - entry - 1, excess.get(lane));
        }
      }
    }
    for (final Node node : nodes) {
      packed.add(node.id(), identity);
      packed.add(BigInteger.valueOf(node.left() + 1L), bits(nodes.size()));
      packed.add(BigInteger.valueOf(node.right() + 1L), bits(nodes.size()));
      for (int lane = 0; lane < lanes.size(); lane++) {
        if (lanes.get(lane).extrema()) {
          final List<Entry> vector = node.vectors().get(lane);
          packed.add(BigInteger.valueOf(vector.isEmpty()
              ? 0
              : starts.get(lane).get(vector)), bits(vectors.size));
          packed.add(vector.size(), sizes.get(lane));
        }
      }
    }
    for (int bit = 0; bit < vectors.size; bit++) {
      packed.bits.set(packed.size++, vectors.bits.get(bit));
    }
    return vectors.size;
  }

  private void candidateTables(final List<Integer> octets, final List<BigInteger> numbers, final Bits packed) {
    for (int lane = 0; lane < lanes.size(); lane++) {
      if (!lanes.get(lane).extrema()) {
        continue;
      }
      final List<Candidate> rows = candidates.get(lane);
      final Column value = column(rows.stream().map(Candidate::value).toList(), 64);
      octets.add(rows.size());
      octets.add(value.width);
      numbers.add(zigzag(value.base.longValueExact()));
      for (final Candidate row : rows) {
        packed.add(BigInteger.valueOf(row.from()), bits(endpoints.size() - 1L));
        packed.add(BigInteger.valueOf(row.to()), bits(endpoints.size() - 1L));
        packed.add(row.value(), value);
        packed.add(row.sign() < 0
            ? BigInteger.ONE
            : BigInteger.ZERO, 1);
      }
    }
  }
}
