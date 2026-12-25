/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.BrackitQueryContext;
import io.brackit.query.QueryException;
import io.brackit.query.Tuple;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.QNm;
import io.brackit.query.block.Sink;
import io.brackit.query.operator.TupleImpl;
import io.sirix.index.vector.ops.DistanceFunction;
import io.sirix.index.vector.ops.VectorDistanceType;
import io.sirix.node.LE;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.pax.BitUnpackSimd;
import io.sirix.page.pax.BooleanRegionSimd;
import io.sirix.page.pax.DoubleRegion;
import io.sirix.page.pax.DoubleRegionSimd;
import io.sirix.page.pax.NumberRegion;
import io.sirix.page.pax.NumberRegionSimd;
import io.sirix.page.pax.ObjectKeyNameKeyRegion;
import io.sirix.page.pax.RecordOrdinalRegion;
import io.sirix.page.pax.StringRegionSimd;
import io.sirix.query.compiler.vectorized.ColumnBatch;
import io.sirix.query.compiler.vectorized.ColumnBatchFilter;
import io.sirix.query.compiler.vectorized.ColumnType;
import io.sirix.query.compiler.vectorized.ComparisonOperator;
import io.sirix.query.compiler.vectorized.SimdSelect;
import jdk.incubator.vector.FloatVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorShape;
import jdk.incubator.vector.VectorSpecies;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.LongSupplier;

/**
 * The engine's kernels that take the widest vectors of the processor, each with a plain loop that
 * gives the same answer. The kernels are the production methods, not copies: the width comes from
 * {@code -XX:MaxVectorSize} of the JVM that runs them, which is what their preferred species follows.
 *
 * <p>
 * A case is named {@code kernel-length-alignment}. {@code a} puts the first value on a 64-byte
 * boundary, {@code u} four bytes behind one, and {@code h} is a whole heap array, whose elements start
 * 16 bytes behind the start of the object and so never on such a boundary. Lengths that are one less
 * than a multiple of 64 leave the longest loop tail every width can have.
 */
final class VectorWidthKernels {

  /** The width in bits that {@link Pinned} fixes, or 0 to follow the processor as the engine does. */
  static final String PINNED_BITS = "sirix.bench.pinnedBits";

  /** One case: the engine's kernel and the plain loop. */
  record Case(LongSupplier vector, LongSupplier loop) {
  }

  private static final int CACHE_LINE = 64;
  private static final int UNALIGNED = 4;
  private static final long SEED = 1482L;

  private static final int[] LONG_LANES = {40, 47, 1016, 1023};
  private static final int[] INT_LANES = {15, 48, 63, 1008, 1023};
  private static final int[] BYTE_LANES = {63, 128, 191, 960, 1023};
  private static final int[] BATCH = {7, 40, 47, 1016, 1023};

  /** The kernels over encoded columns. Each has a loop for the values its vectors do not reach. */
  private static final List<String> COLUMN_KERNELS = List.of("countPacked12", "countPacked30", "countPlain", "sumPlain",
      "sumPacked12", "selectPacked12", "countDelta", "countDouble", "countAlp", "countAlpRd", "countDictId",
      "countDictSet", "selectDictId", "countTrue", "decodeOrdinals");

  private static final MethodHandle IS_PLAIN_ASCII =
      hidden("io.sirix.service.json.serialize.JsonValueScan", "isPlainAscii", byte[].class);
  private static final MethodHandle MAY_NEED_ESCAPE =
      hidden("io.sirix.service.json.serialize.JsonValueScan", "mayNeedJsonEscape", byte[].class);
  private static final String NAME_INDEX = "io.sirix.index.path.summary.PathLocalNameIndex";

  private VectorWidthKernels() {}

  /** Whether the engine holds a loop of its own next to the vectors of this case's kernel. */
  static boolean hasOwnLoop(final String name) {
    return COLUMN_KERNELS.contains(name.substring(0, name.indexOf('-')));
  }

  /** Call a column kernel as the engine does before it has warmed up, which is without vectors. */
  static long withoutVectors(final LongSupplier kernel) {
    BitUnpackSimd.setWarmupRemainingForTesting(Integer.MAX_VALUE);
    return kernel.getAsLong();
  }

  /** Every case, in the order they run. */
  static List<String> cases() {
    final List<String> cases = new ArrayList<>();
    for (final String kernel : COLUMN_KERNELS) {
      segmentCases(cases, kernel, LONG_LANES, 0);
    }
    for (final String kernel : new String[] {"countNameKey", "findNameKey"}) {
      segmentCases(cases, kernel, BYTE_LANES, 1);
    }
    for (final String kernel : new String[] {"l2Segment", "dotSegment", "cosineSegment"}) {
      segmentCases(cases, kernel, INT_LANES, 1);
    }
    for (final String kernel : new String[] {"compareWord", "betweenWord", "compareLane", "equalsId"}) {
      cases.add(kernel + "-64-a");
      cases.add(kernel + "-64-u");
    }
    for (final String kernel : new String[] {"l2Array", "dotArray", "cosineArray", "localName"}) {
      heapCases(cases, kernel, INT_LANES);
    }
    for (final String kernel : new String[] {"plainAscii", "needsEscape"}) {
      heapCases(cases, kernel, BYTE_LANES);
    }
    for (final String kernel : new String[] {"filterLong", "filterGathered", "filterDouble", "selectTuples"}) {
      heapCases(cases, kernel, BATCH);
    }
    cases.add("bitmapOr-16-h");
    cases.add("hasNewBits-16-h");
    cases.addAll(pinnedCases());
    return cases;
  }

  /** The cases whose species {@link #PINNED_BITS} can fix, to compare a species with the JVM option. */
  static List<String> pinnedCases() {
    final List<String> cases = new ArrayList<>();
    for (final String kernel : new String[] {"speciesL2", "speciesCompare"}) {
      heapCases(cases, kernel, new int[] {1008, 1023});
    }
    return cases;
  }

  /** All lengths aligned, and the two that are whole vectors (from index {@code first}) unaligned. */
  private static void segmentCases(final List<String> cases, final String kernel, final int[] lengths,
      final int first) {
    for (final int length : lengths) {
      cases.add(kernel + "-" + length + "-a");
    }
    cases.add(kernel + "-" + lengths[first] + "-u");
    cases.add(kernel + "-" + lengths[first + 2] + "-u");
  }

  private static void heapCases(final List<String> cases, final String kernel, final int[] lengths) {
    for (final int length : lengths) {
      cases.add(kernel + "-" + length + "-h");
    }
  }

  /**
   * Build a case and check that the kernel and the loop agree, so that every width is also held to the
   * plain answer.
   */
  static Case create(final String name, final Arena arena) {
    final String[] parts = name.split("-");
    if (parts.length != 3) {
      throw new IllegalArgumentException("a case is kernel-length-alignment: " + name);
    }
    BitUnpackSimd.setWarmupRemainingForTesting(0);
    final int shift = parts[2].equals("u")
        ? UNALIGNED
        : 0;
    final int n = Integer.parseInt(parts[1]);
    final SplittableRandom random = new SplittableRandom(SEED);
    final Case built = switch (parts[0]) {
      case "countPacked12" -> countPacked(arena, shift, n, 12, random);
      case "countPacked30" -> countPacked(arena, shift, n, 30, random);
      case "countPlain" -> countPlain(arena, shift, n, random);
      case "sumPlain" -> sum(arena, shift, n, 0, random);
      case "sumPacked12" -> sum(arena, shift, n, 12, random);
      case "selectPacked12" -> selectPacked(arena, shift, n, random);
      case "countDelta" -> countDelta(arena, shift, n);
      case "countDouble" -> countDouble(arena, shift, n, DoubleRegion.ENC_PLAIN, random);
      case "countAlp" -> countDouble(arena, shift, n, DoubleRegion.ENC_ALP, random);
      case "countAlpRd" -> countDouble(arena, shift, n, DoubleRegion.ENC_ALP_RD, random);
      case "countDictId", "countDictSet", "selectDictId" -> dictIds(parts[0], arena, shift, n, random);
      case "countTrue" -> countTrue(arena, shift, n * CACHE_LINE, random);
      case "decodeOrdinals" -> decodeOrdinals(arena, shift, n);
      case "countNameKey", "findNameKey" -> nameKeys(parts[0].equals("countNameKey"), arena, shift, n, random);
      case "l2Segment", "dotSegment", "cosineSegment" ->
        segmentDistance(distance(parts[0]), arena, shift, n, random);
      case "l2Array", "dotArray", "cosineArray" -> arrayDistance(distance(parts[0]), n, random);
      case "compareWord", "betweenWord" -> compareWord(parts[0].equals("betweenWord"), shift, random);
      case "compareLane" -> compareLane(arena, shift, random);
      case "equalsId" -> equalsId(shift, random);
      case "plainAscii", "needsEscape" -> scanText(parts[0].equals("plainAscii"), n, random);
      case "localName" -> localName(n);
      case "filterLong", "filterGathered", "filterDouble" -> filterBatch(parts[0], n, random);
      case "selectTuples" -> selectTuples(n, random);
      case "bitmapOr" -> bitmapOr(n, random);
      case "hasNewBits" -> hasNewBits(n, random);
      case "speciesL2" -> pinnedL2(n, random);
      case "speciesCompare" -> pinnedCompare(n, random);
      default -> throw new IllegalArgumentException("unknown kernel: " + name);
    };
    final long expected = built.loop().getAsLong();
    if (hasOwnLoop(name)) {
      final long own = withoutVectors(built.vector());
      if (own != expected) {
        throw new IllegalStateException(name + ": the engine's loop answers " + own + ", the plain loop " + expected);
      }
      BitUnpackSimd.setWarmupRemainingForTesting(0);
    }
    final long actual = built.vector().getAsLong();
    if (actual != expected) {
      throw new IllegalStateException(name + ": the kernel answers " + actual + ", the loop " + expected);
    }
    return built;
  }

  // --- region payloads -------------------------------------------------------------------------

  /** Copy {@code bytes} so that {@code firstValue} lies {@code shift} bytes behind a cache line. */
  private static MemorySegment place(final Arena arena, final byte[] bytes, final int firstValue, final int shift) {
    final int lead = Math.floorMod(shift - firstValue, CACHE_LINE);
    // Slack behind the values lets the last group load whole vectors at every width, as in a page.
    final MemorySegment block = arena.allocate(lead + bytes.length + 3L * CACHE_LINE, CACHE_LINE);
    MemorySegment.copy(bytes, 0, block, ValueLayout.JAVA_BYTE, lead, bytes.length);
    return block.asSlice(lead);
  }

  private static byte[] pack(final long[] values, final int width) {
    final byte[] packed = new byte[(int) (((long) values.length * width + 7) >>> 3)];
    for (int i = 0; i < values.length; i++) {
      for (int bit = 0; bit < width; bit++) {
        final long at = (long) i * width + bit;
        packed[(int) (at >>> 3)] |= (byte) ((values[i] >>> bit & 1L) << (at & 7));
      }
    }
    return packed;
  }

  private static long[] randomLongs(final int n, final int width, final SplittableRandom random) {
    final long[] values = new long[n];
    Arrays.setAll(values, i -> random.nextLong() & (1L << width) - 1L);
    return values;
  }

  private static byte[] bytesOf(final long[] values) {
    final byte[] bytes = new byte[values.length * Long.BYTES];
    MemorySegment.copy(MemorySegment.ofArray(values), ValueLayout.JAVA_LONG, 0, MemorySegment.ofArray(bytes), LE.LONG,
        0, values.length);
    return bytes;
  }

  private static Case countPacked(final Arena arena, final int shift, final int n, final int width,
      final SplittableRandom random) {
    final MemorySegment payload = place(arena, pack(randomLongs(n, width, random), width), 0, shift);
    final long mask = BitUnpackSimd.maskFor(width);
    final long lo = mask >>> 2;
    final long hi = mask - (mask >>> 2);
    return new Case(() -> NumberRegionSimd.countBitPackedRange(payload, 0, 0L, width, 0, n, VectorOperators.GE, lo,
        VectorOperators.LE, hi), () -> {
          long count = 0L;
          for (int i = 0; i < n; i++) {
            final long value = BitUnpackSimd.decodeAt(payload, 0, width, mask, i);
            count += value >= lo && value <= hi
                ? 1
                : 0;
          }
          return count;
        });
  }

  private static Case countPlain(final Arena arena, final int shift, final int n, final SplittableRandom random) {
    final MemorySegment payload = place(arena, bytesOf(randomLongs(n, 40, random)), 0, shift);
    final long lo = 1L << 38;
    final long hi = 3L << 38;
    return new Case(() -> NumberRegionSimd.countPlainLongRange(payload, 0, 0, n, VectorOperators.GE, lo,
        VectorOperators.LE, hi), () -> {
          long count = 0L;
          for (int i = 0; i < n; i++) {
            final long value = payload.get(LE.LONG, (long) i << 3);
            count += value >= lo && value <= hi
                ? 1
                : 0;
          }
          return count;
        });
  }

  /** A number column of {@code width} bits, or of plain longs for width 0. */
  private static NumberRegion.Header numbers(final int n, final int width) {
    final NumberRegion.Header header = new NumberRegion.Header();
    header.encodingKind = width == 0
        ? NumberRegion.ENC_PLAIN_LONG_ZM
        : NumberRegion.ENC_BIT_PACKED_ZM;
    header.count = n;
    header.valueBitWidth = (byte) width;
    return header;
  }

  private static Case sum(final Arena arena, final int shift, final int n, final int width,
      final SplittableRandom random) {
    final long[] values = randomLongs(n, width == 0
        ? 40
        : width, random);
    final MemorySegment payload = place(arena, width == 0
        ? bytesOf(values)
        : pack(values, width), 0, shift);
    final NumberRegion.Header header = numbers(n, width);
    final long mask = BitUnpackSimd.maskFor(width);
    final long[] out = new long[3];
    return new Case(() -> {
      if (!NumberRegionSimd.aggregateRange(payload, header, 0, n, out)) {
        throw new IllegalStateException("the aggregate refused the column");
      }
      return out[0] ^ out[1] ^ out[2];
    }, () -> {
      long sum = 0L;
      long min = Long.MAX_VALUE;
      long max = Long.MIN_VALUE;
      for (int i = 0; i < n; i++) {
        final long value = width == 0
            ? payload.get(LE.LONG, (long) i << 3)
            : BitUnpackSimd.decodeAt(payload, 0, width, mask, i);
        sum += value;
        min = Math.min(min, value);
        max = Math.max(max, value);
      }
      return sum ^ min ^ max;
    });
  }

  private static Case selectPacked(final Arena arena, final int shift, final int n, final SplittableRandom random) {
    final int width = 12;
    final MemorySegment payload = place(arena, pack(randomLongs(n, width, random), width), 0, shift);
    final NumberRegion.Header header = numbers(n, width);
    final long mask = BitUnpackSimd.maskFor(width);
    final long hi = mask >>> 2;
    final int[] selection = new int[n];
    return new Case(() -> {
      final int hits = NumberRegionSimd.selectMatching(payload, header, 0, n, VectorOperators.GE, 1L,
          VectorOperators.LE, hi, selection);
      return hits + ((long) selection[hits - 1] << 32);
    }, () -> {
      int hits = 0;
      for (int i = 0; i < n; i++) {
        final long value = BitUnpackSimd.decodeAt(payload, 0, width, mask, i);
        if (value >= 1L && value <= hi) {
          selection[hits++] = i;
        }
      }
      return hits + ((long) selection[hits - 1] << 32);
    });
  }

  private static Case countDelta(final Arena arena, final int shift, final int n) {
    final long[] values = new long[n];
    final SplittableRandom steps = new SplittableRandom(SEED);
    values[0] = 1_700_000_000_000L;
    for (int i = 1; i < n; i++) {
      values[i] = values[i - 1] + (1L << 30) + steps.nextInt(16);
    }
    NumberRegion.setDeltaWriteEnabled(true);
    final byte[] encoded = NumberRegion.encode(values, new int[n], n);
    NumberRegion.clearDeltaWriteOverride();
    final MemorySegment probe = place(arena, encoded, 0, 0);
    final NumberRegion.Header header = new NumberRegion.Header().parseInto(probe);
    if (!NumberRegion.isDelta(header.encodingKind)) {
      throw new IllegalStateException("the column is not delta encoded: " + header.encodingKind);
    }
    final MemorySegment payload = place(arena, encoded, header.valueBytesOffset, shift);
    final long lo = values[n / 4];
    final long hi = values[n / 2];
    return new Case(() -> NumberRegionSimd.countMatchingRange(payload, header, 0, n, VectorOperators.GE, lo,
        VectorOperators.LE, hi), () -> {
          long count = 0L;
          for (int i = 0; i < n; i++) {
            final long value = NumberRegion.decodeValueAt(payload, header, i);
            count += value >= lo && value <= hi
                ? 1
                : 0;
          }
          return count;
        });
  }

  private static Case countDouble(final Arena arena, final int shift, final int n, final byte encoding,
      final SplittableRandom random) {
    final double[] values = new double[n];
    Arrays.setAll(values, i -> encoding == DoubleRegion.ENC_ALP
        ? random.nextInt(1_000_000) / 100.0
        : encoding == DoubleRegion.ENC_ALP_RD
            ? StrictMath.sqrt(random.nextDouble() * 1e6)
            : Double.longBitsToDouble(random.nextLong() >>> 2));
    final int[] ordinals = new int[n];
    Arrays.setAll(ordinals, i -> i);
    final byte[] encoded = DoubleRegion.encode(values, new int[n], ordinals, n, NumberRegion.TAG_KIND_NAME);
    final MemorySegment probe = place(arena, encoded, 0, 0);
    final DoubleRegion.Header header = new DoubleRegion.Header().parseInto(probe);
    if (header.tagEnc[0] != encoding) {
      throw new IllegalStateException("the column has encoding " + header.tagEnc[0]);
    }
    final MemorySegment payload = place(arena, encoded, header.tagDataOffset[0], shift);
    final double[] sorted = values.clone();
    Arrays.sort(sorted);
    final double lo = sorted[n / 4];
    final double hi = sorted[3 * n / 4];
    return new Case(() -> DoubleRegionSimd.countTagRange(payload, header, 0, lo, hi), () -> {
      long count = 0L;
      for (int i = 0; i < n; i++) {
        final double value = DoubleRegion.decodeValueAt(payload, header, 0, i);
        count += value >= lo && value <= hi
            ? 1
            : 0;
      }
      return count;
    });
  }

  private static Case dictIds(final String kernel, final Arena arena, final int shift, final int n,
      final SplittableRandom random) {
    final int width = 6;
    final MemorySegment payload = place(arena, pack(randomLongs(n, width, random), width), 0, shift);
    final long mask = BitUnpackSimd.maskFor(width);
    final int id = 5;
    if (kernel.equals("countDictSet")) {
      final long[] set = {random.nextLong()};
      return new Case(() -> StringRegionSimd.countDictIdSet(payload, 0, width, 0, n, set, 1 << width), () -> {
        long count = 0L;
        for (int i = 0; i < n; i++) {
          count += set[0] >>> BitUnpackSimd.decodeAt(payload, 0, width, mask, i) & 1L;
        }
        return count;
      });
    }
    if (kernel.equals("countDictId")) {
      return new Case(() -> StringRegionSimd.countDictId(payload, 0, width, 0, n, id), () -> {
        long count = 0L;
        for (int i = 0; i < n; i++) {
          count += BitUnpackSimd.decodeAt(payload, 0, width, mask, i) == id
              ? 1
              : 0;
        }
        return count;
      });
    }
    final long[] rows = new long[(n + 63) >>> 6];
    return new Case(() -> StringRegionSimd.selectDictIdInto(payload, 0, width, 0, n, id, rows) + rows[0], () -> {
      Arrays.fill(rows, 0L);
      long count = 0L;
      for (int i = 0; i < n; i++) {
        if (BitUnpackSimd.decodeAt(payload, 0, width, mask, i) == id) {
          rows[i >>> 6] |= 1L << i;
          count++;
        }
      }
      return count + rows[0];
    });
  }

  private static Case countTrue(final Arena arena, final int shift, final int n, final SplittableRandom random) {
    final long[] words = new long[(n + 63) >>> 6];
    Arrays.setAll(words, i -> random.nextLong());
    final MemorySegment payload = place(arena, bytesOf(words), 0, shift);
    return new Case(() -> BooleanRegionSimd.countTrue(payload, 0, 0, n), () -> {
      long count = 0L;
      for (int word = 0; word < words.length; word++) {
        count += Long.bitCount(payload.get(LE.LONG, (long) word << 3));
      }
      return count;
    });
  }

  private static Case decodeOrdinals(final Arena arena, final int shift, final int n) {
    final int width = 8;
    final long[] ordinals = new long[n];
    Arrays.setAll(ordinals, i -> i >>> 2);
    final MemorySegment payload = place(arena, pack(ordinals, width), 0, shift);
    final RecordOrdinalRegion.Header header = new RecordOrdinalRegion.Header();
    header.okCount = n;
    header.recordCount = (n + 3) >>> 2;
    header.bitWidth = width;
    header.mask = BitUnpackSimd.maskFor(width);
    final long[] out = new long[n];
    return new Case(() -> RecordOrdinalRegion.decodeOrdinalsInto(payload, header, out) + out[n - 1], () -> {
      for (int i = 0; i < n; i++) {
        out[i] = BitUnpackSimd.decodeAt(payload, 0, width, header.mask, i);
      }
      return n + out[n - 1];
    });
  }

  private static Case nameKeys(final boolean counting, final Arena arena, final int shift, final int n,
      final SplittableRandom random) {
    final int fields = 16;
    final int[] keys = new int[n];
    final int[] slots = new int[n];
    Arrays.setAll(keys, i -> 1000 + (i < fields
        ? i
        : random.nextInt(fields)));
    Arrays.setAll(slots, i -> i);
    final byte[] encoded = ObjectKeyNameKeyRegion.encode(keys, slots, n);
    // Layout: field count, field keys, slot count, slot bitmap, one id per slot at the end.
    final int ids = encoded.length - n;
    final MemorySegment payload = place(arena, encoded, ids, shift).asSlice(0, encoded.length);
    final int target = 1003;
    if (counting) {
      return new Case(() -> ObjectKeyNameKeyRegion.countMatchingSlots(payload, target), () -> {
        long count = 0L;
        for (int i = 0; i < n; i++) {
          count += payload.get(ValueLayout.JAVA_BYTE, (long) ids + i) == 3
              ? 1
              : 0;
        }
        return count;
      });
    }
    final int[] out = new int[n];
    return new Case(() -> {
      final int hits = ObjectKeyNameKeyRegion.findMatchingBitmapIndices(payload, target, out);
      return hits + out[hits - 1];
    }, () -> {
      int hits = 0;
      for (int i = 0; i < n; i++) {
        if (payload.get(ValueLayout.JAVA_BYTE, (long) ids + i) == 3) {
          out[hits++] = i;
        }
      }
      return hits + out[hits - 1];
    });
  }

  // --- projection words --------------------------------------------------------------------------

  private static Case compareWord(final boolean between, final int shift, final SplittableRandom random) {
    final long[] values = randomLongs(80, 40, random);
    // With 64-byte object alignment the elements of an array start 16 bytes behind a cache line.
    final int base = shift == 0
        ? 6
        : 7;
    final long lo = 1L << 38;
    final long hi = 3L << 38;
    if (between) {
      return new Case(() -> ProjectionVectorKernels.compareWord(values, base, ProjectionIndexScan.Op.BETWEEN_GE_LE, lo,
          hi), () -> {
            long mask = 0L;
            for (int i = 0; i < 64; i++) {
              final long value = values[base + i];
              mask |= (value >= lo && value <= hi
                  ? 1L
                  : 0L) << i;
            }
            return mask;
          });
    }
    return new Case(() -> ProjectionVectorKernels.compareWord(values, base, ProjectionIndexScan.Op.GT, lo, 0L), () -> {
      long mask = 0L;
      for (int i = 0; i < 64; i++) {
        mask |= (values[base + i] > lo
            ? 1L
            : 0L) << i;
      }
      return mask;
    });
  }

  private static Case compareLane(final Arena arena, final int shift, final SplittableRandom random) {
    final MemorySegment lane = place(arena, bytesOf(randomLongs(64, 40, random)), 0, shift);
    final long lo = 1L << 38;
    return new Case(() -> ProjectionVectorKernels.compareWordLane(lane, 0L, ProjectionIndexScan.Op.GT, lo, 0L), () -> {
      long mask = 0L;
      for (int i = 0; i < 64; i++) {
        mask |= (lane.get(LE.LONG, (long) i << 3) > lo
            ? 1L
            : 0L) << i;
      }
      return mask;
    });
  }

  private static Case equalsId(final int shift, final SplittableRandom random) {
    final int[] ids = random.ints(96, 0, 8).toArray();
    final int base = shift == 0
        ? 12
        : 13;
    return new Case(() -> ProjectionVectorKernels.equalsIdWord(ids, base, 5), () -> {
      long mask = 0L;
      for (int i = 0; i < 64; i++) {
        mask |= (ids[base + i] == 5
            ? 1L
            : 0L) << i;
      }
      return mask;
    });
  }

  // --- distances -----------------------------------------------------------------------------------

  private enum Distance {
    L2,
    DOT,
    COSINE
  }

  private static Distance distance(final String kernel) {
    return kernel.startsWith("l2")
        ? Distance.L2
        : kernel.startsWith("dot")
            ? Distance.DOT
            : Distance.COSINE;
  }

  private static DistanceFunction function(final Distance distance, final int n) {
    return switch (distance) {
      case L2 -> VectorDistanceType.L2.getDistanceFunction(n);
      case DOT -> VectorDistanceType.INNER_PRODUCT.getDistanceFunction(n);
      case COSINE -> VectorDistanceType.COSINE.getDistanceFunction(n);
    };
  }

  /** Small whole numbers, so that sums are exact in every order of addition. */
  private static float[] randomFloats(final int n, final SplittableRandom random) {
    final float[] values = new float[n];
    for (int i = 0; i < n; i++) {
      values[i] = random.nextInt(-8, 9);
    }
    return values;
  }

  private static long rounded(final float distance) {
    return Math.round(distance * 1000.0);
  }

  private static float finish(final Distance distance, final float sum, final float squaresA, final float squaresB) {
    return switch (distance) {
      case L2 -> (float) Math.sqrt(sum);
      case DOT -> 1.0f - sum;
      case COSINE -> 1.0f - sum / (float) (Math.sqrt(squaresA) * Math.sqrt(squaresB));
    };
  }

  private static Case arrayDistance(final Distance distance, final int n, final SplittableRandom random) {
    final float[] a = randomFloats(n, random);
    final float[] b = randomFloats(n, random);
    final DistanceFunction function = function(distance, n);
    return new Case(() -> rounded(function.distance(a, b)), () -> {
      float sum = 0.0f;
      float squaresA = 0.0f;
      float squaresB = 0.0f;
      for (int i = 0; i < n; i++) {
        final float x = a[i];
        final float y = b[i];
        if (distance == Distance.L2) {
          sum += (x - y) * (x - y);
        } else {
          sum += x * y;
          if (distance == Distance.COSINE) {
            squaresA += x * x;
            squaresB += y * y;
          }
        }
      }
      return rounded(finish(distance, sum, squaresA, squaresB));
    });
  }

  private static MemorySegment placeFloats(final Arena arena, final float[] values, final int shift) {
    final byte[] bytes = new byte[values.length * Float.BYTES];
    MemorySegment.copy(MemorySegment.ofArray(values), ValueLayout.JAVA_FLOAT, 0, MemorySegment.ofArray(bytes), LE.FLOAT,
        0, values.length);
    return place(arena, bytes, 0, shift);
  }

  private static Case segmentDistance(final Distance distance, final Arena arena, final int shift, final int n,
      final SplittableRandom random) {
    final MemorySegment a = placeFloats(arena, randomFloats(n, random), shift);
    final MemorySegment b = placeFloats(arena, randomFloats(n, random), shift);
    final DistanceFunction function = function(distance, n);
    return new Case(() -> rounded(function.distance(a, b, n)), () -> {
      float sum = 0.0f;
      float squaresA = 0.0f;
      float squaresB = 0.0f;
      for (int i = 0; i < n; i++) {
        final float x = a.get(LE.FLOAT, (long) i << 2);
        final float y = b.get(LE.FLOAT, (long) i << 2);
        if (distance == Distance.L2) {
          sum += (x - y) * (x - y);
        } else {
          sum += x * y;
          if (distance == Distance.COSINE) {
            squaresA += x * x;
            squaresB += y * y;
          }
        }
      }
      return rounded(finish(distance, sum, squaresA, squaresB));
    });
  }

  // --- text and names ------------------------------------------------------------------------------

  private static MethodHandle hidden(final String owner, final String method, final Class<?>... parameters) {
    try {
      final Class<?> type = Class.forName(owner);
      return MethodHandles.privateLookupIn(type, MethodHandles.lookup())
                          .findStatic(type, method, MethodType.methodType(boolean.class, parameters));
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static long scan(final MethodHandle kernel, final byte[] text) {
    try {
      return (boolean) kernel.invokeExact(text)
          ? 1L
          : 0L;
    } catch (final Throwable e) {
      throw new IllegalStateException(e);
    }
  }

  /** Text without a character that ends the scan early: the case that is copied to the output. */
  private static Case scanText(final boolean plainAscii, final int n, final SplittableRandom random) {
    final byte[] text = new byte[n];
    for (int i = 0; i < n; i++) {
      text[i] = (byte) random.nextInt('a', 'z' + 1);
    }
    final boolean[] stops = new boolean[256];
    for (int b = 0; b < stops.length; b++) {
      stops[b] = b < 0x20 || b == '"' || b == '\\' || b == '/' || (plainAscii
          ? b > 0x7E
          : b == 0x7F || b == 0xC2 || b == 0xE2);
    }
    final LongSupplier loop = () -> {
      for (int i = 0; i < n; i++) {
        if (stops[text[i] & 0xFF]) {
          return plainAscii
              ? 0L
              : 1L;
        }
      }
      return plainAscii
          ? 1L
          : 0L;
    };
    return new Case(plainAscii
        ? () -> scan(IS_PLAIN_ASCII, text)
        : () -> scan(MAY_NEED_ESCAPE, text), loop);
  }

  /** Looks for a name that is not there, so that the scan visits every key. */
  private static Case localName(final int n) {
    final Map<QNm, Set<Object>> names = HashMap.newHashMap(n);
    final int[] keys = new int[n];
    for (int i = 0; i < n; i++) {
      final String name = "name" + i;
      names.put(new QNm(name), Set.of());
      keys[i] = name.hashCode();
    }
    final String absent = "absent";
    final int target = absent.hashCode();
    final MethodHandle contains;
    try {
      final Class<?> type = Class.forName(NAME_INDEX);
      final MethodHandles.Lookup lookup = MethodHandles.privateLookupIn(type, MethodHandles.lookup());
      final Object index = lookup.findConstructor(type, MethodType.methodType(void.class)).invoke();
      lookup.findVirtual(type, "build", MethodType.methodType(void.class, Map.class)).bindTo(index).invoke(names);
      contains = lookup.findVirtual(type, "containsLocalName", MethodType.methodType(boolean.class, String.class))
                       .bindTo(index);
    } catch (final Throwable e) {
      throw new IllegalStateException(e);
    }
    return new Case(() -> {
      try {
        return (boolean) contains.invokeExact(absent)
            ? 1L
            : 0L;
      } catch (final Throwable e) {
        throw new IllegalStateException(e);
      }
    }, () -> {
      for (int i = 0; i < n; i++) {
        if (keys[i] == target) {
          return 1L;
        }
      }
      return 0L;
    });
  }

  // --- query filters -------------------------------------------------------------------------------

  private static Case filterBatch(final String kernel, final int n, final SplittableRandom random) {
    final boolean doubles = kernel.equals("filterDouble");
    final ColumnBatch batch = new ColumnBatch(n + 1, 1);
    batch.setColumnType(0, doubles
        ? ColumnType.FLOAT64
        : ColumnType.INT64);
    final long[] values = randomLongs(n, 10, random);
    for (int i = 0; i < n; i++) {
      if (doubles) {
        batch.setDouble(0, i, values[i]);
      } else {
        batch.setLong(0, i, values[i]);
      }
    }
    final long limit = 512L;
    final int[] out = new int[n];
    final boolean[] nulls = new boolean[n];
    if (kernel.equals("filterGathered")) {
      // One row more than is selected makes the batch give up its identity selection.
      batch.setLong(0, n, 0L);
      batch.setRowCount(n + 1);
      return new Case(() -> {
        batch.seal();
        batch.setSelectionCount(n);
        ColumnBatchFilter.filterLong(batch, 0, ComparisonOperator.GT, limit);
        return batch.selectionCount();
      }, () -> filterLoop(values, nulls, limit, out));
    }
    batch.setRowCount(n);
    return new Case(() -> {
      batch.seal();
      if (doubles) {
        ColumnBatchFilter.filterDouble(batch, 0, ComparisonOperator.GT, limit);
      } else {
        ColumnBatchFilter.filterLong(batch, 0, ComparisonOperator.GT, limit);
      }
      return batch.selectionCount();
    }, () -> filterLoop(values, nulls, limit, out));
  }

  private static long filterLoop(final long[] values, final boolean[] nulls, final long limit, final int[] out) {
    for (int i = 0; i < values.length; i++) {
      out[i] = i; // the kernel's side seals its batch, which writes the same row numbers
    }
    int hits = 0;
    for (int i = 0; i < values.length; i++) {
      final int row = out[i];
      if (!nulls[row] && values[row] > limit) {
        out[hits++] = row;
      }
    }
    return hits;
  }

  private static final class CountingSink implements Sink {
    private long count;

    @Override
    public void output(final Tuple[] buffer, final int length) {
      count = length;
    }

    @Override
    public Sink fork() {
      return this;
    }

    @Override
    public Sink partition(final Sink stopAt) {
      return this;
    }

    @Override
    public void end() {}

    @Override
    public void begin() {}

    @Override
    public void fail() {}
  }

  private static Case selectTuples(final int n, final SplittableRandom random) {
    final Tuple[] tuples = new Tuple[n];
    Arrays.setAll(tuples, i -> new TupleImpl(new Int64(random.nextInt(1024))));
    final Tuple[] buffer = new Tuple[n];
    final CountingSink counter = new CountingSink();
    final Sink select;
    try {
      select = SimdSelect.forLong(0, ComparisonOperator.GT, 512L, null).create(new BrackitQueryContext(), counter);
    } catch (final QueryException e) {
      throw new IllegalStateException(e);
    }
    return new Case(() -> {
      System.arraycopy(tuples, 0, buffer, 0, n);
      counter.count = 0L;
      try {
        select.output(buffer, n);
      } catch (final QueryException e) {
        throw new IllegalStateException(e);
      }
      return counter.count;
    }, () -> {
      System.arraycopy(tuples, 0, buffer, 0, n);
      int hits = 0;
      for (int i = 0; i < n; i++) {
        final Tuple tuple = buffer[i];
        if (((Int64) value(tuple)).longValue() > 512L) {
          buffer[hits++] = tuple;
        }
      }
      return hits;
    });
  }

  private static Object value(final Tuple tuple) {
    try {
      return tuple.get(0);
    } catch (final QueryException e) {
      throw new IllegalStateException(e);
    }
  }

  // --- slot bitmaps --------------------------------------------------------------------------------

  private static Case bitmapOr(final int n, final SplittableRandom random) {
    final long[] into = new long[n];
    final long[] from = randomLongs(n, 63, random);
    return new Case(() -> {
      KeyValueLeafPage.bitmapOr(into, from);
      return into[n - 1];
    }, () -> {
      for (int i = 0; i < n; i++) {
        into[i] |= from[i];
      }
      return into[n - 1];
    });
  }

  private static Case hasNewBits(final int n, final SplittableRandom random) {
    final long[] have = randomLongs(n, 63, random);
    return new Case(() -> KeyValueLeafPage.hasNewBits(have, have)
        ? 1L
        : 0L, () -> {
          for (int i = 0; i < n; i++) {
            if ((have[i] & ~have[i]) != 0L) {
              return 1L;
            }
          }
          return 0L;
        });
  }

  // --- one width by the species instead of the JVM option --------------------------------------------

  /** Two loops of the engine's shape whose species a system property can fix. */
  private static final class Pinned {
    private static final int BITS = Integer.getInteger(PINNED_BITS, 0);
    private static final VectorSpecies<Float> FLOATS = BITS == 0
        ? FloatVector.SPECIES_PREFERRED
        : VectorSpecies.of(float.class, VectorShape.forBitSize(BITS));
    private static final VectorSpecies<Long> LONGS = BITS == 0
        ? LongVector.SPECIES_PREFERRED
        : VectorSpecies.of(long.class, VectorShape.forBitSize(BITS));

    private static float l2(final float[] a, final float[] b) {
      FloatVector sums = FloatVector.zero(FLOATS);
      int i = 0;
      for (final int end = FLOATS.loopBound(a.length); i < end; i += FLOATS.length()) {
        final FloatVector difference = FloatVector.fromArray(FLOATS, a, i).sub(FloatVector.fromArray(FLOATS, b, i));
        sums = difference.fma(difference, sums);
      }
      float sum = sums.reduceLanes(VectorOperators.ADD);
      for (; i < a.length; i++) {
        sum += (a[i] - b[i]) * (a[i] - b[i]);
      }
      return (float) Math.sqrt(sum);
    }

    private static long count(final long[] values, final long lo) {
      long count = 0L;
      int i = 0;
      for (final int end = LONGS.loopBound(values.length); i < end; i += LONGS.length()) {
        count += Long.bitCount(LongVector.fromArray(LONGS, values, i).compare(VectorOperators.GT, lo).toLong());
      }
      for (; i < values.length; i++) {
        count += values[i] > lo
            ? 1
            : 0;
      }
      return count;
    }
  }

  private static Case pinnedL2(final int n, final SplittableRandom random) {
    final float[] a = randomFloats(n, random);
    final float[] b = randomFloats(n, random);
    return new Case(() -> rounded(Pinned.l2(a, b)), () -> {
      float sum = 0.0f;
      for (int i = 0; i < n; i++) {
        sum += (a[i] - b[i]) * (a[i] - b[i]);
      }
      return rounded((float) Math.sqrt(sum));
    });
  }

  private static Case pinnedCompare(final int n, final SplittableRandom random) {
    final long[] values = randomLongs(n, 40, random);
    final long lo = 1L << 38;
    return new Case(() -> Pinned.count(values, lo), () -> {
      long count = 0L;
      for (int i = 0; i < n; i++) {
        count += values[i] > lo
            ? 1
            : 0;
      }
      return count;
    });
  }
}
