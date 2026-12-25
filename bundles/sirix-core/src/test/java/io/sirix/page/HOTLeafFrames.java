package io.sirix.page;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafEntry;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTProjectionImage;
import io.sirix.io.bytepipe.ByteHandler;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.BytesIn;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.HOTLeafReferenceCodec.Entry;
import io.sirix.settings.VersioningType;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/** Every reader of a kind-12 image, and the plain list of entries each of them must reproduce. */
public final class HOTLeafFrames {
  public static final ResourceConfiguration FULL =
      ResourceConfiguration.newBuilder("hot-leaf-frames").versioningApproach(VersioningType.FULL).build();

  /** How an image becomes a leaf. */
  public enum Reader {
    /** From a heap array: the sections are copied into a frame of the leaf's own. */
    HEAP,
    /** From native memory without an owner to take over. */
    NATIVE,
    /** From a decompressed frame whose ownership passes to the leaf. */
    TRANSFERRED,
    /** The compact image of the fragment cache. */
    FRAGMENT;

    @SuppressWarnings("MustBeClosedChecker") // The leaf that takes over the frame closes its arena.
    public HOTLeafPage read(final byte[] image) throws IOException {
      return switch (this) {
        case HEAP ->
          (HOTLeafPage) new PagePersister().deserializePage(FULL, new ByteArrayBytesIn(image), SerializationType.DATA);
        case NATIVE -> {
          try (Arena arena = Arena.ofConfined()) {
            yield (HOTLeafPage) new PagePersister().deserializePage(FULL, new MemorySegmentBytesIn(copy(arena, image)),
                SerializationType.DATA);
          }
        }
        case TRANSFERRED -> {
          final Arena arena = Arena.ofShared();
          final MemorySegment frame = copy(arena, image);
          final AtomicBoolean transferred = new AtomicBoolean();
          try {
            yield (HOTLeafPage) new PagePersister().deserializePage(FULL, new MemorySegmentBytesIn(frame),
                SerializationType.DATA, new ByteHandler.DecompressionResult(frame, frame, arena::close, transferred));
          } catch (final IOException | RuntimeException failure) {
            if (arena.scope().isAlive()) {
              arena.close();
            }
            throw failure;
          }
        }
        case FRAGMENT -> {
          final ByteArrayBytesIn source = new ByteArrayBytesIn(image);
          source.position(1);
          yield PageKind.deserializeHOTLeafFragment(source);
        }
      };
    }
  }

  private HOTLeafFrames() {}

  private static MemorySegment copy(final Arena arena, final byte[] image) {
    final MemorySegment segment = arena.allocate(Math.max(1, image.length)).asSlice(0, image.length);
    MemorySegment.copy(image, 0, segment, ValueLayout.JAVA_BYTE, 0, image.length);
    return segment;
  }

  public static byte[] write(final ResourceConfiguration config, final HOTLeafPage leaf) {
    try (MemorySegmentBytesOut sink = new MemorySegmentBytesOut(128 * 1024)) {
      PageKind.HOT_LEAF_PAGE.serializePage(config, sink, leaf, SerializationType.DATA);
      return sink.toByteArray();
    }
  }

  /** A complete writable leaf that holds {@code entries}. */
  public static HOTLeafPage leaf(final IndexType type, final List<Entry> entries) {
    final HOTLeafPage leaf = new HOTLeafPage(7, 3, type);
    for (final Entry entry : entries) {
      assertTrue(leaf.put(entry.key(), entry.value()), "the fixture must fit one leaf");
    }
    leaf.setCompleteDump(true);
    return leaf;
  }

  /** The borrowed point read of a projection leaf, from the heap or from native memory. */
  public static HOTLeafEntry select(final byte[] image, final byte[] key, final long side, final boolean nativeMemory) {
    try (Arena arena = Arena.ofConfined()) {
      final BytesIn<?> source = nativeMemory
          ? new MemorySegmentBytesIn(copy(arena, image))
          : new ByteArrayBytesIn(image);
      source.position(1);
      return PageKind.deserializeHOTProjectionEntry(source, key, side);
    }
  }

  public static HOTProjectionImage projectionImage(final byte[] image) {
    final ByteArrayBytesIn source = new ByteArrayBytesIn(image);
    source.position(1);
    return HOTProjectionImage.copyIfFits(source);
  }

  /** Every accessor of {@code page} against {@code entries}. */
  public static void assertReads(final HOTLeafPage page, final List<Entry> entries, final String label) {
    assertEquals(entries.size(), page.getEntryCount(), label);
    for (int i = 0; i < entries.size(); i++) {
      final byte[] key = entries.get(i).key();
      final byte[] value = entries.get(i).value();
      final String at = label + ", entry " + i;
      assertArrayEquals(key, page.getKey(i), at);
      assertEquals(key.length, page.getKeyLength(i), at);
      assertEquals(0, page.compareKeyWithBound(i, key), at);
      assertEquals(i, page.findEntry(key), at);
      assertEquals(i, page.findEntry(Arrays.copyOf(key, key.length + 9), key.length), at);
      for (int pos = 0; pos <= key.length - Integer.BYTES; pos++) {
        assertEquals(ByteBuffer.wrap(key).getInt(pos), page.readKeyIntBE(i, pos), at);
      }
      for (int length = 0; length <= key.length; length++) {
        final byte[] target = new byte[length];
        page.copyKeyPrefix(i, target);
        assertArrayEquals(Arrays.copyOf(key, length), target, at);
      }
      final int index = i;
      assertThrows(IllegalArgumentException.class, () -> page.copyKeyPrefix(index, new byte[key.length + 1]), at);
      final int suffix = key.length - page.getCommonPrefixLen();
      assertArrayEquals(ByteBuffer.allocate(4 + suffix + value.length)
                                  .order(ByteOrder.LITTLE_ENDIAN)
                                  .putShort((short) suffix)
                                  .put(key, key.length - suffix, suffix)
                                  .putShort((short) value.length)
                                  .put(value)
                                  .array(),
          page.getSlot(i).toArray(ValueLayout.JAVA_BYTE), at);
      if (key.length == Long.BYTES) {
        assertEquals(ByteBuffer.wrap(key).getLong(), page.decodeKey8BE(i), at);
      }
      assertValue(page, i, value, at);
    }
  }

  private static void assertValue(final HOTLeafPage page, final int index, final byte[] value, final String at) {
    assertArrayEquals(value, page.copyStoredValue(index), at);
    assertArrayEquals(value.length == 0
        ? null
        : value, page.getValue(index), at);
    assertArrayEquals(value, page.getValueSlice(index).toArray(ValueLayout.JAVA_BYTE), at);
    assertEquals(4 + page.getKeyLength(index) - page.getCommonPrefixLen() + value.length, page.getSlotSize(index), at);
    final long ref = page.valueRef(index);
    assertEquals(value.length, HOTLeafPage.refLength(ref), at);
    final ByteBuffer bytes = ByteBuffer.wrap(value);
    final ByteBuffer little = ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN);
    final int step = value.length > 600
        ? 97
        : 1;
    for (int pos = 0; pos < value.length; pos += step) {
      assertEquals(value[pos], page.refByteAt(ref, pos), at);
      if (pos + Long.BYTES <= value.length) {
        assertEquals(bytes.getLong(pos), page.refLongBEAt(ref, pos), at);
        assertEquals(little.getLong(pos), page.refLongLEAt(ref, pos), at);
      }
      if (pos + Integer.BYTES <= value.length) {
        assertEquals(little.getInt(pos), page.refIntLEAt(ref, pos), at);
      }
      final int length = Math.min(value.length - pos, 21);
      final byte[] part = new byte[length + 2];
      page.copyRefInto(ref, pos, part, 1, length);
      final byte[] expected = new byte[length + 2];
      System.arraycopy(value, pos, expected, 1, length);
      assertArrayEquals(expected, part, at);
    }
  }

  /** Lookups and comparisons of keys the leaf may not hold, against the sorted list. */
  public static void assertProbes(final HOTLeafPage page, final List<Entry> entries, final List<byte[]> probes,
      final String label) {
    for (final byte[] probe : probes) {
      int position = 0;
      while (position < entries.size() && Arrays.compareUnsigned(entries.get(position).key(), probe) < 0) {
        position++;
      }
      final boolean present =
          position < entries.size() && Arrays.compareUnsigned(entries.get(position).key(), probe) == 0;
      final int expected = present
          ? position
          : -position - 1;
      assertEquals(expected, page.findEntry(probe), () -> label + ", probe " + Arrays.toString(probe));
      for (int i = Math.max(0, position - 2); i < Math.min(entries.size(), position + 3); i++) {
        final byte[] key = entries.get(i).key();
        assertEquals(Integer.signum(Arrays.compareUnsigned(key, probe)),
            Integer.signum(page.compareKeyWithBound(i, probe)), label);
        assertEquals(startsWithOrder(key, probe), Integer.signum(page.compareKeyPrefix(i, probe, probe.length)), label);
        final int part = Math.max(0, key.length - 4);
        assertEquals(Integer.signum(Arrays.compareUnsigned(key, 0, part, probe, 0, probe.length)),
            Integer.signum(page.compareKeyPrefixPart(i, 4, probe, probe.length)), label);
        final int differing = differingBit(key, probe);
        if (differing >= 0) {
          assertEquals(differing, page.msdbWith(i, probe), label);
        }
      }
    }
  }

  private static int startsWithOrder(final byte[] key, final byte[] prefix) {
    final int common = Math.min(key.length, prefix.length);
    final int order = Integer.signum(Arrays.compareUnsigned(key, 0, common, prefix, 0, common));
    return order == 0 && key.length < prefix.length
        ? -1
        : order;
  }

  /** The first differing bit with both keys continued by zero bytes, or -1. */
  private static int differingBit(final byte[] left, final byte[] right) {
    for (int bit = 0; bit < 8 * Math.max(left.length, right.length); bit++) {
      if (bitAt(left, bit) != bitAt(right, bit)) {
        return bit;
      }
    }
    return -1;
  }

  private static int bitAt(final byte[] key, final int bit) {
    return bit / 8 < key.length
        ? key[bit / 8] >>> 7 - bit % 8 & 1
        : 0;
  }

  /** The empty key and, for some stored keys, every near miss FMT-234 names. */
  public static List<byte[]> nearMisses(final List<Entry> entries) {
    final List<byte[]> probes = new ArrayList<>();
    probes.add(new byte[0]);
    final int step = Math.max(1, entries.size() / 6);
    for (int i = 0; i < entries.size(); i += step) {
      final byte[] key = entries.get(i).key();
      probes.add(key);
      probes.add(Arrays.copyOf(key, key.length + 1));
      final byte[] longer = Arrays.copyOf(key, key.length + 1);
      longer[key.length] = -1;
      probes.add(longer);
      probes.add(Arrays.copyOf(key, key.length + 80));
      for (int cut = Math.max(0, key.length - 9); cut < key.length; cut++) {
        probes.add(Arrays.copyOf(key, cut));
      }
      for (int bit = 0; bit < key.length * 8; bit++) {
        final byte[] flipped = key.clone();
        flipped[bit / 8] ^= (byte) (0x80 >>> bit % 8);
        probes.add(flipped);
      }
    }
    return probes;
  }

  /** Each projection reader returns the values of {@code entries} and nothing for the probes. */
  public static void assertSelects(final byte[] image, final List<Entry> entries, final List<byte[]> probes) {
    final HOTProjectionImage lazy = projectionImage(image);
    final HOTProjectionImage prepared = projectionImage(image);
    prepared.prepareForCache();
    final List<byte[]> keys = new ArrayList<>(probes);
    entries.forEach(entry -> keys.add(entry.key()));
    for (final byte[] key : keys) {
      byte[] expected = null;
      for (final Entry entry : entries) {
        if (Arrays.equals(entry.key(), key)) {
          expected = entry.value();
        }
      }
      for (final HOTLeafEntry entry : Arrays.asList(lazy.select(key, 0), prepared.select(key, 0),
          select(image, key, 0, false), select(image, key, 0, true))) {
        if (expected != null) {
          assertNotNull(entry);
        }
        assertArrayEquals(expected, entry == null
            ? null
            : entry.value());
      }
    }
  }
}
