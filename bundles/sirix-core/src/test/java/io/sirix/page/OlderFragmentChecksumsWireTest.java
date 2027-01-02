/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixCorruptionException;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.page.HOTProjectionRead;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.page.interfaces.Page;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The checksum list in the image of the four page kinds that are stored as fragments. The expected
 * images are the image of the same page without older fragments with the list put in by hand.
 */
@Verifies("FMT-249")
final class OlderFragmentChecksumsWireTest {

  private static final int BEHIND_THE_FLAGS = 3;
  private static final byte LIST_FLAG = 0x40;
  private static final byte EXTENSION_FLAG = (byte) 0x80;

  private static final PagePersister PERSISTER = new PagePersister();

  /** The page kinds that are stored as fragments. */
  enum Kind {
    RECORD(1), HOT_LEAF(12), NODE_HISTORY(21), ROWS(22);

    private final int id;

    Kind(final int id) {
      this.id = id;
    }

    /** A new page with something in it. */
    Page page() {
      return switch (this) {
        case ROWS -> RowPageFixture.page(41, 4, List.of(RowRecordFixture.removed(3)));
        case RECORD -> {
          final KeyValueLeafPage page = new KeyValueLeafPage(41, IndexType.DOCUMENT, UNSALTED, 4, null, null, false);
          page.setSlot(new byte[] {(byte) 200, 12, 34}, 7);
          yield page;
        }
        case HOT_LEAF -> {
          final HOTLeafPage page = new HOTLeafPage(42, 4, IndexType.CAS);
          assertTrue(page.put(new byte[] {7, 11}, new byte[] {13, 17}));
          yield page;
        }
        case NODE_HISTORY -> {
          final Object[] entries = new Object[NodeHistoryPageFixture.SLOTS];
          entries[5] = new int[] {1, 4};
          yield NodeHistoryPageFixture.workingPage(UNSALTED, 3, 4, entries, false);
        }
      };
    }

    private static void list(final Page page, final long[] checksums) {
      if (page instanceof HOTLeafPage leaf) {
        leaf.setOlderFragmentChecksums(checksums);
      } else {
        ((KeyValueLeafPage) page).setOlderFragmentChecksums(checksums);
      }
    }
  }

  @Provide
  Arbitrary<long[]> lists() {
    return Arbitraries.oneOf(Arbitraries.longs().array(long[].class).ofMinSize(1).ofMaxSize(8),
        Arbitraries.longs().array(long[].class).ofMinSize(1).ofMaxSize(255),
        Arbitraries.longs().array(long[].class).ofSize(255));
  }

  @Property(tries = 300)
  void theListStandsBehindTheEnvelopeAndComesBack(@ForAll final Kind kind, @ForAll("lists") final long[] checksums) {
    final byte[] plain = image(kind, null);
    assertEquals(kind.id, plain[0]);
    assertEquals(0, plain[2] & LIST_FLAG, "a page without older fragments has no list");

    final byte[] expected = withList(plain, checksums.length, checksums);
    assertArrayEquals(expected, image(kind, checksums));
    for (final Page read : readInEveryWay(kind, expected)) {
      assertArrayEquals(checksums, read.getOlderFragmentChecksums());
      // The list is all that differs: without it the page is written as the page without a list.
      Kind.list(read, null);
      assertArrayEquals(plain, write(kind, read));
      read.close();
    }
    for (final Page read : readInEveryWay(kind, plain)) {
      assertNull(read.getOlderFragmentChecksums());
      read.close();
    }
  }

  /** An extension block that a reader steps over stands between the flags and the list. */
  @Property(tries = 50)
  void theListStandsBehindAnExtensionBlock(@ForAll final Kind kind, @ForAll("lists") final long[] checksums) {
    final byte[] listed = withList(image(kind, null), checksums.length, checksums);
    // A block of three bytes: tag 1, which may be skipped, with a payload of one byte.
    final byte[] extended = insert(listed, new byte[] {3, 1, 1, 42});
    extended[2] |= EXTENSION_FLAG;
    for (final Page read : readInEveryWay(kind, extended)) {
      assertArrayEquals(checksums, read.getOlderFragmentChecksums());
      read.close();
    }
  }

  @Property(tries = 3)
  void aListOfNothingIsRefused(@ForAll final Kind kind) {
    final byte[] image = withList(image(kind, null), 0, new long[0]);
    refusedInEveryWay(kind, image, "0 older fragments");
  }

  @Property(tries = 60)
  void aListThatEndsBehindTheImageIsRefused(@ForAll final Kind kind, @ForAll("lists") final long[] checksums) {
    final byte[] listed = withList(image(kind, null), checksums.length, checksums);
    // The last checksum lacks a byte; and the image ends behind the count.
    final int end = BEHIND_THE_FLAGS + 1 + checksums.length * Long.BYTES;
    refusedInEveryWay(kind, Arrays.copyOf(listed, end - 1), "end behind the page image");
    refusedInEveryWay(kind, Arrays.copyOf(listed, BEHIND_THE_FLAGS + 1), "end behind the page image");
  }

  /** Nothing has to follow a list: one that ends with its image is whole. */
  @Property(tries = 100)
  void aListIsReadOrSteppedOverToItsEnd(@ForAll("lists") final long[] checksums, @ForAll final boolean followed) {
    final int end = 1 + checksums.length * Long.BYTES;
    final byte[] list;
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      OlderFragmentChecksums.write(sink, checksums);
      assertEquals(end, sink.writePosition());
      if (followed) {
        sink.writeByte((byte) 77);
      }
      list = sink.toByteArray();
    }

    final BytesIn<?> read = Bytes.wrapForRead(list);
    assertArrayEquals(checksums, OlderFragmentChecksums.read(read, LIST_FLAG));
    assertEquals(end, read.position());
    final BytesIn<?> skipped = Bytes.wrapForRead(list);
    assertEquals(checksums.length, OlderFragmentChecksums.skip(skipped, LIST_FLAG));
    assertEquals(end, skipped.position());
  }

  /**
   * A selective read of an index takes a leaf that its reference names as whole: a list is one too
   * many.
   */
  @Property(tries = 30)
  void aSelectiveReadRefusesALeafWithAList(@ForAll("lists") final long[] checksums, @ForAll final boolean retained) {
    final HOTLeafPage leaf = new HOTLeafPage(42, 4, IndexType.PROJECTION);
    final byte[] key = {7, 11};
    assertTrue(leaf.put(key, new byte[] {13, 17}));
    final byte[] plain = write(Kind.HOT_LEAF, leaf);
    leaf.setOlderFragmentChecksums(checksums);
    final byte[] listed = write(Kind.HOT_LEAF, leaf);
    leaf.close();

    assertArrayEquals(new byte[] {13, 17}, select(plain, key, retained).entry().value());
    final SirixCorruptionException refusal =
        assertThrows(SirixCorruptionException.class, () -> select(listed, key, retained));
    assertTrue(refusal.getMessage().contains("too long: " + checksums.length + " checksums for 0"),
        refusal.getMessage());
  }

  private static HOTProjectionRead select(final byte[] image, final byte[] key, final boolean retained) {
    return PERSISTER.deserializeHOTProjectionEntry(UNSALTED, new ByteArrayBytesIn(image), SerializationType.DATA, key,
        0, retained);
  }

  /** The writer takes 1 to 255 checksums. */
  @Property(tries = 3)
  void aListOfNothingOrOfMoreThan255IsNotWritten(@ForAll final Kind kind) {
    for (final int count : new int[] {0, 256}) {
      assertThrows(IllegalStateException.class, () -> image(kind, new long[count]), "count " + count);
    }
  }

  /** A copy that stands for the page in memory has its list; a page that starts anew has none. */
  @Property(tries = 20)
  void aCopyOfAPageHasItsList(@ForAll("lists") final long[] checksums) {
    try (final KeyValueLeafPage leaf = (KeyValueLeafPage) Kind.RECORD.page()) {
      leaf.setOlderFragmentChecksums(checksums);
      try (final KeyValueLeafPage copy = leaf.deepCopy()) {
        assertArrayEquals(checksums, copy.getOlderFragmentChecksums());
      }
    }
    try (final HOTLeafPage leaf = (HOTLeafPage) Kind.HOT_LEAF.page()) {
      leaf.setOlderFragmentChecksums(checksums);
      try (final HOTLeafPage copy = leaf.copy();
          final HOTLeafPage forRead = leaf.copyForRead();
          final HOTLeafPage forRevision = leaf.copyForRevision(5);
          final HOTLeafPage fresh = leaf.copyAsFreshPage(43, 5)) {
        assertArrayEquals(checksums, copy.getOlderFragmentChecksums());
        assertArrayEquals(checksums, forRead.getOlderFragmentChecksums());
        assertArrayEquals(checksums, forRevision.getOlderFragmentChecksums());
        assertNull(fresh.getOlderFragmentChecksums());
      }
    }
  }

  @Test
  void aReusedRecordPageHasNoOlderFragments() {
    try (final KeyValueLeafPage leaf = (KeyValueLeafPage) Kind.RECORD.page()) {
      leaf.setOlderFragmentChecksums(new long[] {13L, 17L});
      assertEquals(LIST_FLAG, write(Kind.RECORD, leaf)[2] & LIST_FLAG);

      leaf.reset();
      leaf.setSlot(new byte[] {11, 12, 13}, 7);
      OlderFragmentChecksums.requireStorable(new PageReference(), leaf);
      final byte[] reused = write(Kind.RECORD, leaf);
      assertEquals(0, reused[2] & LIST_FLAG);
      try (final Page reopened = read(new ByteArrayBytesIn(reused))) {
        assertNull(reopened.getOlderFragmentChecksums());
      }
    }
  }

  private static List<Page> readInEveryWay(final Kind kind, final byte[] image) {
    final List<Page> read = new ArrayList<>(4);
    read.add(read(new ByteArrayBytesIn(image)));
    read.add(read(new MemorySegmentBytesIn(MemorySegment.ofArray(image))));
    if (kind == Kind.RECORD) {
      read.add(readLazily(image));
    }
    if (kind == Kind.HOT_LEAF) {
      read.add(readAsFragment(image));
    }
    return read;
  }

  private static void refusedInEveryWay(final Kind kind, final byte[] image, final String reason) {
    refused(() -> read(new ByteArrayBytesIn(image)), reason);
    refused(() -> read(new MemorySegmentBytesIn(MemorySegment.ofArray(image))), reason);
    if (kind == Kind.RECORD) {
      refused(() -> readLazily(image), reason);
      refused(() -> PERSISTER.deserializeRegionsOnlyPage(UNSALTED, Bytes.wrapForRead(image), 0, 0), reason);
      refused(() -> PERSISTER.probeRegionTableOffset(Bytes.wrapForRead(image), new long[6], null), reason);
    }
    if (kind == Kind.HOT_LEAF) {
      refused(() -> readAsFragment(image), reason);
    }
  }

  private static void refused(final Runnable reader, final String reason) {
    final IllegalStateException refusal = assertThrows(IllegalStateException.class, reader::run);
    assertTrue(refusal.getMessage().contains(reason), refusal.getMessage());
  }

  private static byte[] image(final Kind kind, final long[] checksums) {
    final Page page = kind.page();
    try {
      Kind.list(page, checksums);
      return write(kind, page);
    } finally {
      page.close();
    }
  }

  private static byte[] write(final Kind kind, final Page page) {
    if (kind == Kind.ROWS) {
      final KeyValueLeafPage rows = (KeyValueLeafPage) page;
      if (rows.needsShapes()) {
        final ShapeAppender shapes = new ShapeAppender(ShapeTable.EMPTY);
        try (final KeyValueLeafPage same = (KeyValueLeafPage) kind.page()) {
          RowPageRoundTrip.encode(RowPageFixture.CONFIG, same, shapes);
        }
        rows.openRows(shapes.table());
      }
      return RowPageRoundTrip.encode(RowPageFixture.CONFIG, rows, new ShapeAppender(ShapeTable.EMPTY));
    }
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      PERSISTER.serializePage(UNSALTED, sink, page, SerializationType.DATA);
      return sink.toByteArray();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Page read(final BytesIn<?> source) {
    try {
      return PERSISTER.deserializePage(UNSALTED, source, SerializationType.DATA);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Page readLazily(final byte[] image) {
    try {
      return PERSISTER.deserializePageLazily(UNSALTED, Bytes.wrapForRead(image), SerializationType.DATA, null);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Page readAsFragment(final byte[] image) {
    return PERSISTER.deserializeHOTLeafFragment(UNSALTED, Bytes.wrapForRead(image), SerializationType.DATA);
  }

  /** Set the flag and put {@code count} and the checksums between the envelope and the body. */
  private static byte[] withList(final byte[] plain, final int count, final long[] checksums) {
    final ByteBuffer list = ByteBuffer.allocate(1 + checksums.length * Long.BYTES);
    list.put((byte) count);
    for (final long checksum : checksums) {
      list.putLong(checksum); // most significant byte first
    }
    final byte[] image = insert(plain, list.array());
    image[2] |= LIST_FLAG;
    return image;
  }

  private static byte[] insert(final byte[] image, final byte[] behindTheFlags) {
    final byte[] longer = new byte[image.length + behindTheFlags.length];
    System.arraycopy(image, 0, longer, 0, BEHIND_THE_FLAGS);
    System.arraycopy(behindTheFlags, 0, longer, BEHIND_THE_FLAGS, behindTheFlags.length);
    System.arraycopy(image, BEHIND_THE_FLAGS, longer, BEHIND_THE_FLAGS + behindTheFlags.length,
        image.length - BEHIND_THE_FLAGS);
    return longer;
  }
}
