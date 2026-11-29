/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.Allocators;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTProjectionImage;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.memorymapped.MMFileReader;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.node.Utils;
import io.sirix.page.PageKind;
import io.sirix.page.PagePersister;
import io.sirix.page.SerializationType;
import io.sirix.settings.VersioningType;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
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

/** Paired raw/encoded cold materialization and warm lookup with identical logical leaf contents. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class HOTLeafCodecBenchmark {
  /** Fixed inner bytes of keys longer than one byte. */
  private static final byte[] MIDDLE = {23, 1, 90, 16, 45, 10};

  // The paired runner requests RAW explicitly on the pre-u16 baseline.
  @Param({"ENCODED"})
  public String encoding;
  @Param({"ZERO", "REPEATED"})
  public String content;
  @Param({"1", "8", "9"})
  public int keyBytes;

  private final ResourceConfiguration config =
      new ResourceConfiguration.Builder("codec-benchmark").versioningApproach(VersioningType.FULL).build();
  private final MMFileReader reader = new MMFileReader(MemorySegment.NULL, MemorySegment.NULL,
      new ByteHandlerPipeline(), SerializationType.DATA, new PagePersister(), Caffeine.newBuilder().build(), null);
  private final byte[][] keys = new byte[128][];
  private Arena arena;
  private MemorySegment wire;
  private HOTLeafPage cached;
  private HOTProjectionImage image;
  private HOTProjectionImage uncachedImage;
  private int cursor;

  @Setup(Level.Trial)
  @SuppressWarnings("MustBeClosedChecker") // Trial-owned arena is closed in tearDown.
  public void setup() throws Exception {
    Allocators.getInstance().init(1L << 30);
    final HOTLeafPage original = new HOTLeafPage(7, 3, IndexType.PROJECTION);
    final byte[] value = new byte[128];
    if (content.equals("REPEATED")) {
      for (int i = 0; i < value.length; i++) {
        value[i] = (byte) (i % 17 + 1);
      }
    }
    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut()) {
      for (int i = 0; i < keys.length; i++) {
        keys[i] = key(i, keyBytes);
        if (!original.put(keys[i], value)) {
          throw new IllegalStateException("Benchmark leaf overflow");
        }
      }
      if (encoding.equals("ENCODED")) {
        PageKind.HOT_LEAF_PAGE.serializePage(config, sink, original, SerializationType.DATA);
      } else {
        sink.writeByte((byte) 12);
        sink.writeByte((byte) 0); // V0
        sink.writeByte((byte) 0); // raw payload, no side references
        Utils.putVarLong(sink, original.getPageKey());
        sink.writeInt(original.getRevision());
        sink.writeByte(original.getIndexType().getID());
        sink.writeShort((short) original.getCommonPrefixLen());
        sink.write(original.getCommonPrefix(), 0, original.getCommonPrefixLen());
        sink.writeInt(original.getEntryCount());
        sink.writeInt(original.getUsedSlotsSize());
        for (int i = 0; i < original.getEntryCount(); i++) {
          sink.writeInt(original.getSlotOffset(i));
        }
        sink.writeSegment(original.slots(), 0, original.getUsedSlotsSize());
      }
      final byte[] bytes = sink.toByteArray();
      if (encoding.equals("ENCODED")) {
        if (bytes[0] != 12 || bytes[1] != 0 || bytes[2] != (keyBytes == 9
            ? 0x0c
            : 0x04)) {
          throw new IllegalStateException("Unexpected fixture envelope");
        }
        if (keyBytes == 9 && (bytes[3] != 0x07 || original.getCommonPrefixLen() != Long.BYTES)) {
          throw new IllegalStateException("Fixture requires shared packed values and one-byte suffixes");
        }
      }
      arena = Arena.ofConfined();
      wire = arena.allocate(bytes.length);
      wire.copyFrom(MemorySegment.ofArray(bytes));
      cached = (HOTLeafPage) reader.deserializeFromSegment(config, wire);
      System.out.printf("codecRetained encoding=%s content=%s bytes=%d%n", encoding, content,
          cached.getActualMemorySize());
      final ByteArrayBytesIn imageInput = new ByteArrayBytesIn(bytes);
      imageInput.readByte();
      image = HOTProjectionImage.copyIfFits(imageInput);
      image.prepareForCache();
      final ByteArrayBytesIn uncachedInput = new ByteArrayBytesIn(bytes);
      uncachedInput.readByte();
      uncachedImage = HOTProjectionImage.copyIfFits(uncachedInput);
    } finally {
      original.close();
    }
  }

  /**
   * Keys end with the ordinal; widths 2–8 lead with ordinal / 16, width 9 has a fixed eight-byte
   * prefix.
   */
  private static byte[] key(final int ordinal, final int length) {
    if (length < 1 || length > Long.BYTES + 1) {
      throw new IllegalArgumentException("keyBytes must be 1 to 9: " + length);
    }
    final byte[] key = new byte[length];
    key[length - 1] = (byte) ordinal;
    if (length == Long.BYTES + 1) {
      Arrays.fill(key, 0, Long.BYTES, (byte) 9);
    } else if (length > 1) {
      key[0] = (byte) (ordinal >>> 4);
      System.arraycopy(MIDDLE, 0, key, 1, length - 2);
    }
    return key;
  }

  public static void main(final String[] args) throws Exception {
    if (args.length != 1 || !args[0].equals("--verify-packed")) {
      throw new IllegalArgumentException("Expected --verify-packed");
    }
    for (final String content : new String[] {"ZERO", "REPEATED"}) {
      final HOTLeafCodecBenchmark fixture = new HOTLeafCodecBenchmark();
      fixture.encoding = "ENCODED";
      fixture.content = content;
      fixture.keyBytes = 9;
      fixture.setup();
      final byte[] expectedValue = new byte[128];
      if (content.equals("REPEATED")) {
        for (int i = 0; i < expectedValue.length; i++) {
          expectedValue[i] = (byte) (i % 17 + 1);
        }
      }
      try {
        for (int i = 0; i < fixture.keys.length; i++) {
          if (fixture.cached.findEntry(fixture.keys[i]) != i
              || !Arrays.equals(expectedValue, fixture.cached.getValue(i))
              || !Arrays.equals(expectedValue, fixture.uncachedImage.select(fixture.keys[i], 0).value())) {
            throw new IllegalStateException("Packed fixture lookup mismatch");
          }
        }
      } finally {
        fixture.tearDown();
      }
    }
  }

  @Benchmark
  public long coldMaterialize() throws Exception {
    try (HOTLeafPage page = (HOTLeafPage) reader.deserializeFromSegment(config, wire)) {
      return page.getActualMemorySize();
    }
  }

  @Benchmark
  public int warmLeafLookup() {
    return cached.findEntry(keys[cursor++ & 127]);
  }

  @Benchmark
  public int warmLeafValueRef() {
    final int slot = cached.findEntry(keys[cursor++ & 127]);
    final long value = cached.valueRef(slot);
    return HOTLeafPage.refLength(value) + cached.refByteAt(value, 0);
  }

  @Benchmark
  public byte[] warmImageLookup() {
    return image.select(keys[cursor++ & 127], 0).value();
  }

  /** A retained image answers its first selections before cache preparation (uncached selection). */
  @Benchmark
  public byte[] uncachedImageLookup() {
    return uncachedImage.select(keys[cursor++ & 127], 0).value();
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    cached.close();
    reader.close();
    arena.close();
  }
}
