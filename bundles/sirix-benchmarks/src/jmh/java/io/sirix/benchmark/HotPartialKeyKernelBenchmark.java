/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.index.hot.SparsePartialKeys;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.page.PageReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import jdk.incubator.vector.VectorShuffle;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/**
 * One benchmark per kernel of the HOT index and form of it (CONV-310). A method is named
 * {@code <kernel>_<form>}, and {@code <kernel>_scalar}, the plain loop, is the baseline of its
 * kernel:
 *
 * <ul>
 * <li>{@code subsetByte}, {@code subsetShort}, {@code subsetInt}: the search over the children of
 * an indirect node, by width of the partial keys; {@code engine} is
 * {@link SparsePartialKeys#search(int)} itself.</li>
 * <li>{@code equalByte}, {@code equalShort}, {@code equalInt}: the search over a leaf's routing
 * index.</li>
 * <li>{@code gather}: the key bytes of a multi-mask node; {@code entries} is the number of bytes
 * and {@code engine} is {@link HOTIndirectPage#computeDensePartialKey(byte[])}, which also
 * compresses them, so it compares only with itself on another build or vector width.</li>
 * </ul>
 *
 * <p>
 * Every call meets another of 64 nodes and another key, as a descent does, so the branches of the
 * plain loop are not learnt by heart. Compare the forms within one run on one machine, never across
 * machines; {@code -XX:MaxVectorSize=16} shows an x86 machine as one with 128-bit vectors. The
 * workflow {@code hot-kernel-bench.yml} runs this on hosted machines of three kinds.
 *
 * <pre>
 *   ./gradlew :sirix-benchmarks:jmh -Pjmh.includes="HotPartialKeyKernelBenchmark" -Pjmh.profilers=gc
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 5, time = 100, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 100, timeUnit = TimeUnit.MILLISECONDS)
@Fork(value = 1,
    jvmArgsAppend = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class HotPartialKeyKernelBenchmark {
  private static final int NODES = 64;
  private static final int PROBES = 4096;

  @Param({"2", "8", "9", "16", "32"})
  public int entries;

  private final byte[][] byteNodes = new byte[NODES][HotPartialKeyKernels.CAPACITY];
  private final short[][] shortNodes = new short[NODES][HotPartialKeyKernels.CAPACITY];
  private final int[][] intNodes = new int[NODES][HotPartialKeyKernels.CAPACITY];
  private final SparsePartialKeys<?>[] byteKeys = new SparsePartialKeys<?>[NODES];
  private final SparsePartialKeys<?>[] shortKeys = new SparsePartialKeys<?>[NODES];
  private final SparsePartialKeys<?>[] intKeys = new SparsePartialKeys<?>[NODES];
  private final byte[][] positions = new byte[NODES][];
  private final List<VectorShuffle<Byte>> shuffles = new ArrayList<>(NODES);
  private final HOTIndirectPage[] gatherNodes = new HOTIndirectPage[NODES];

  /** Keys an indirect node is asked for: supersets of some entries. */
  private final int[] subsetProbes = new int[PROBES];
  /** Keys a leaf is asked for: one of its entries. */
  private final byte[] byteProbes = new byte[PROBES];
  private final short[] shortProbes = new short[PROBES];
  private final int[] intProbes = new int[PROBES];
  private final byte[][] keys = new byte[PROBES][];
  private int next;

  @Setup(Level.Trial)
  public void setUp() {
    final Random random = new Random(1482);
    for (int node = 0; node < NODES; node++) {
      final SparsePartialKeys<Byte> bytes = SparsePartialKeys.forBytes(entries);
      final SparsePartialKeys<Short> shorts = SparsePartialKeys.forShorts(entries);
      final SparsePartialKeys<Integer> ints = SparsePartialKeys.forInts(entries);
      final int[] low = distinct(random, 0xFF);
      final int[] middle = distinct(random, 0xFFFF);
      final int[] wide = distinct(random, -1);
      for (int i = 0; i < entries; i++) {
        byteNodes[node][i] = (byte) low[i];
        shortNodes[node][i] = (short) middle[i];
        intNodes[node][i] = wide[i];
        bytes.setByteEntry(i, (byte) low[i]);
        shorts.setShortEntry(i, (short) middle[i]);
        ints.setIntEntry(i, wide[i]);
      }
      byteKeys[node] = bytes;
      shortKeys[node] = shorts;
      intKeys[node] = ints;
      positions[node] = gatherPositions(random);
      shuffles.add(HotPartialKeyKernels.shuffle256(positions[node]));
      gatherNodes[node] = gatherNode(positions[node]);
    }
    for (int probe = 0; probe < PROBES; probe++) {
      final int node = probe & NODES - 1;
      final int entry = random.nextInt(entries);
      final int someBits = random.nextInt();
      final int moreBits = random.nextInt();
      subsetProbes[probe] = someBits | moreBits;
      byteProbes[probe] = byteNodes[node][entry];
      shortProbes[probe] = shortNodes[node][entry];
      intProbes[probe] = intNodes[node][entry];
      keys[probe] = new byte[40];
      random.nextBytes(keys[probe]);
    }
  }

  /** The first entry of a node has no bit set; the others are distinct and sparse. */
  private int[] distinct(final Random random, final int mask) {
    final int[] values = new int[entries];
    for (int i = 1; i < entries; i++) {
      final int filled = i;
      int value;
      do {
        final int someBits = random.nextInt();
        final int commonBits = random.nextInt();
        value = someBits & commonBits & mask;
      } while (value == 0 || contains(values, filled, value));
      values[i] = value;
    }
    return values;
  }

  private static boolean contains(final int[] values, final int count, final int value) {
    for (int i = 0; i < count; i++) {
      if (values[i] == value) {
        return true;
      }
    }
    return false;
  }

  /** {@code entries} ascending key positions from 0 on that span at most 32 bytes. */
  private byte[] gatherPositions(final Random random) {
    final boolean[] taken = new boolean[HotPartialKeyKernels.CAPACITY];
    taken[0] = true;
    for (int chosen = 1; chosen < entries;) {
      final int position = random.nextInt(taken.length);
      if (!taken[position]) {
        taken[position] = true;
        chosen++;
      }
    }
    final byte[] result = new byte[entries];
    for (int position = 0, i = 0; position < taken.length; position++) {
      if (taken[position]) {
        result[i++] = (byte) position;
      }
    }
    return result;
  }

  private static HOTIndirectPage gatherNode(final byte[] positions) {
    final long[] masks = new long[(positions.length + 7) / 8];
    for (int i = 0; i < positions.length; i++) {
      masks[i >>> 3] |= 0x10L << (7 - (i & 7) << 3);
    }
    return HOTIndirectPage.createMultiNodeMultiMask(1, 1, positions, masks, positions.length, new int[] {0, 1},
        new PageReference[] {new PageReference(), new PageReference()}, 1, (short) 3);
  }

  private int probe() {
    return next++ & PROBES - 1;
  }

  // ----- indirect node, byte keys -----

  @Benchmark
  public int subsetByte_scalar() {
    final int p = probe();
    return HotPartialKeyKernels.subsetScalar(byteNodes[p & NODES - 1], entries, (byte) subsetProbes[p]);
  }

  @Benchmark
  public int subsetByte_branchless() {
    final int p = probe();
    return HotPartialKeyKernels.subsetBranchless(byteNodes[p & NODES - 1], entries, (byte) subsetProbes[p]);
  }

  @Benchmark
  public int subsetByte_words() {
    final int p = probe();
    return HotPartialKeyKernels.subsetWords(byteNodes[p & NODES - 1], entries, (byte) subsetProbes[p]);
  }

  @Benchmark
  public int subsetByte_wordsCompress() {
    final int p = probe();
    return HotPartialKeyKernels.subsetWordsCompress(byteNodes[p & NODES - 1], entries, (byte) subsetProbes[p]);
  }

  @Benchmark
  public int subsetByte_vector128() {
    final int p = probe();
    return HotPartialKeyKernels.subset128(byteNodes[p & NODES - 1], entries, (byte) subsetProbes[p]);
  }

  @Benchmark
  public int subsetByte_vector256() {
    final int p = probe();
    return HotPartialKeyKernels.subset256(byteNodes[p & NODES - 1], entries, (byte) subsetProbes[p]);
  }

  @Benchmark
  public int subsetByte_engine() {
    final int p = probe();
    return byteKeys[p & NODES - 1].search(subsetProbes[p]);
  }

  // ----- indirect node, short keys -----

  @Benchmark
  public int subsetShort_scalar() {
    final int p = probe();
    return HotPartialKeyKernels.subsetScalar(shortNodes[p & NODES - 1], entries, (short) subsetProbes[p]);
  }

  @Benchmark
  public int subsetShort_branchless() {
    final int p = probe();
    return HotPartialKeyKernels.subsetBranchless(shortNodes[p & NODES - 1], entries, (short) subsetProbes[p]);
  }

  @Benchmark
  public int subsetShort_vector128() {
    final int p = probe();
    return HotPartialKeyKernels.subset128(shortNodes[p & NODES - 1], entries, (short) subsetProbes[p]);
  }

  @Benchmark
  public int subsetShort_vector256() {
    final int p = probe();
    return HotPartialKeyKernels.subset256(shortNodes[p & NODES - 1], entries, (short) subsetProbes[p]);
  }

  @Benchmark
  public int subsetShort_engine() {
    final int p = probe();
    return shortKeys[p & NODES - 1].search(subsetProbes[p]);
  }

  // ----- indirect node, int keys -----

  @Benchmark
  public int subsetInt_scalar() {
    final int p = probe();
    return HotPartialKeyKernels.subsetScalar(intNodes[p & NODES - 1], entries, subsetProbes[p]);
  }

  @Benchmark
  public int subsetInt_branchless() {
    final int p = probe();
    return HotPartialKeyKernels.subsetBranchless(intNodes[p & NODES - 1], entries, subsetProbes[p]);
  }

  @Benchmark
  public int subsetInt_vector128() {
    final int p = probe();
    return HotPartialKeyKernels.subset128(intNodes[p & NODES - 1], entries, subsetProbes[p]);
  }

  @Benchmark
  public int subsetInt_vector256() {
    final int p = probe();
    return HotPartialKeyKernels.subset256(intNodes[p & NODES - 1], entries, subsetProbes[p]);
  }

  @Benchmark
  public int subsetInt_engine() {
    final int p = probe();
    return intKeys[p & NODES - 1].search(subsetProbes[p]);
  }

  // ----- leaf routing index, byte keys -----

  @Benchmark
  public int equalByte_scalar() {
    final int p = probe();
    return HotPartialKeyKernels.equalScalar(byteNodes[p & NODES - 1], entries, byteProbes[p]);
  }

  @Benchmark
  public int equalByte_branchless() {
    final int p = probe();
    return HotPartialKeyKernels.equalBranchless(byteNodes[p & NODES - 1], entries, byteProbes[p]);
  }

  @Benchmark
  public int equalByte_words() {
    final int p = probe();
    return HotPartialKeyKernels.equalWords(byteNodes[p & NODES - 1], entries, byteProbes[p]);
  }

  @Benchmark
  public int equalByte_vector128() {
    final int p = probe();
    return HotPartialKeyKernels.equal128(byteNodes[p & NODES - 1], entries, byteProbes[p]);
  }

  @Benchmark
  public int equalByte_vector256() {
    final int p = probe();
    return HotPartialKeyKernels.equal256(byteNodes[p & NODES - 1], entries, byteProbes[p]);
  }

  // ----- leaf routing index, short keys -----

  @Benchmark
  public int equalShort_scalar() {
    final int p = probe();
    return HotPartialKeyKernels.equalScalar(shortNodes[p & NODES - 1], entries, shortProbes[p]);
  }

  @Benchmark
  public int equalShort_branchless() {
    final int p = probe();
    return HotPartialKeyKernels.equalBranchless(shortNodes[p & NODES - 1], entries, shortProbes[p]);
  }

  @Benchmark
  public int equalShort_vector128() {
    final int p = probe();
    return HotPartialKeyKernels.equal128(shortNodes[p & NODES - 1], entries, shortProbes[p]);
  }

  @Benchmark
  public int equalShort_vector256() {
    final int p = probe();
    return HotPartialKeyKernels.equal256(shortNodes[p & NODES - 1], entries, shortProbes[p]);
  }

  // ----- leaf routing index, int keys -----

  @Benchmark
  public int equalInt_scalar() {
    final int p = probe();
    return HotPartialKeyKernels.equalScalar(intNodes[p & NODES - 1], entries, intProbes[p]);
  }

  @Benchmark
  public int equalInt_branchless() {
    final int p = probe();
    return HotPartialKeyKernels.equalBranchless(intNodes[p & NODES - 1], entries, intProbes[p]);
  }

  @Benchmark
  public int equalInt_vector128() {
    final int p = probe();
    return HotPartialKeyKernels.equal128(intNodes[p & NODES - 1], entries, intProbes[p]);
  }

  @Benchmark
  public int equalInt_vector256() {
    final int p = probe();
    return HotPartialKeyKernels.equal256(intNodes[p & NODES - 1], entries, intProbes[p]);
  }

  // ----- multi-mask node, gather -----

  @Benchmark
  public long gather_scalar() {
    final int p = probe();
    return HotPartialKeyKernels.gatherScalar(keys[p], positions[p & NODES - 1]);
  }

  @Benchmark
  public long gather_vector256() {
    final int p = probe();
    return HotPartialKeyKernels.gather256(keys[p], positions[p & NODES - 1], shuffles.get(p & NODES - 1));
  }

  @Benchmark
  public int gather_engine() {
    final int p = probe();
    return gatherNodes[p & NODES - 1].computeDensePartialKey(keys[p]);
  }
}
