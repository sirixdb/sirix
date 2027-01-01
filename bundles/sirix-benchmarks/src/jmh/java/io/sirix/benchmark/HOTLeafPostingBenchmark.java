/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.NodeReferencesSerializer.ChunkAccumulator;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.memorymapped.MMFileReader;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.PageKind;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

/**
 * Loading a value-index leaf, finding its keys and reading its postings, one arm per build: the
 * same class runs over main's classes and over the candidate's.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class HOTLeafPostingBenchmark {
  private static final int ENTRIES = 128;

  /** Bytes of a key: a word of path and type, the value, and the four-byte chunk of the posting. */
  @Param({"20", "60"})
  public int keyBytes;
  @Param({"1", "8"})
  public int ordinals;

  private final ResourceConfiguration config =
      new ResourceConfiguration.Builder("posting-benchmark").versioningApproach(VersioningType.FULL).build();
  private final MMFileReader reader = new MMFileReader(MemorySegment.NULL, MemorySegment.NULL,
      new ByteHandlerPipeline(), SerializationType.DATA, new PagePersister(), Caffeine.newBuilder().build(), null);
  private final byte[][] keys = new byte[ENTRIES][];
  private Arena arena;
  private MemorySegment wire;
  private HOTLeafPage leaf;
  private int cursor;
  private final ChunkAccumulator accumulator = new ChunkAccumulator();

  @Setup(Level.Trial)
  @SuppressWarnings("MustBeClosedChecker") // Trial-owned arena is closed in tearDown.
  public void setup() throws Exception {
    Allocators.getInstance().init(1L << 30);
    try (HOTLeafPage original = new HOTLeafPage(7, 3, IndexType.CAS);
        MemorySegmentBytesOut sink = new MemorySegmentBytesOut()) {
      for (int i = 0; i < ENTRIES; i++) {
        final ByteBuffer key = ByteBuffer.allocate(keyBytes);
        key.putLong(0x0102_0000_0000_0011L).putLong(1_704_067_200_000L + i * 86_400_017L);
        keys[i] = key.array();
        final ByteBuffer value = ByteBuffer.allocate(2 + ordinals * Long.BYTES).put((byte) 0).put((byte) ordinals);
        for (int ordinal = 0; ordinal < ordinals; ordinal++) {
          value.putLong((i * 37 + ordinal * 811) & 0xffff);
        }
        if (!original.put(keys[i], value.array())) {
          throw new IllegalStateException("Benchmark leaf overflow");
        }
      }
      PageKind.HOT_LEAF_PAGE.serializePage(config, sink, original, SerializationType.DATA);
      final byte[] bytes = sink.toByteArray();
      arena = Arena.ofConfined();
      wire = arena.allocate(bytes.length);
      wire.copyFrom(MemorySegment.ofArray(bytes));
      leaf = (HOTLeafPage) reader.deserializeFromSegment(config, wire);
      System.out.printf("postingLeaf keyBytes=%d ordinals=%d image=%d retained=%d%n", keyBytes, ordinals, bytes.length,
          leaf.getActualMemorySize());
    }
  }

  @Benchmark
  public long coldMaterialize() throws Exception {
    try (HOTLeafPage page = (HOTLeafPage) reader.deserializeFromSegment(config, wire)) {
      return page.getActualMemorySize();
    }
  }

  @Benchmark
  public int lookup() {
    return leaf.findEntry(keys[cursor++ & ENTRIES - 1]);
  }

  /** Find a key and collect its posting, as a point read does. */
  @Benchmark
  public NodeReferences lookupAndRead() {
    accumulator.addChunk(leaf, leaf.valueRef(leaf.findEntry(keys[cursor++ & ENTRIES - 1])), 0);
    return accumulator.toNodeReferencesAndReset();
  }

  /** Read the chunk of every key and collect its posting in order, as a range scan does. */
  @Benchmark
  public void scan(final Blackhole sink) {
    for (int i = 0; i < ENTRIES; i++) {
      final long chunk = leaf.readKeyIntBE(i, keyBytes - Integer.BYTES) & 0xFFFFFFFFL;
      accumulator.addChunk(leaf, leaf.valueRef(i), chunk << 16);
      sink.consume(accumulator.toNodeReferencesAndReset());
    }
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    leaf.close();
    reader.close();
    arena.close();
  }
}
