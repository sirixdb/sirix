/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.BufferManager;
import io.sirix.cache.EmptyCache;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.IndexLogKey;
import io.sirix.cache.ShardedPageCache;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.io.Reader;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * FMT-279, <em>Work</em>: the first scan of a page of several fragments gets them as they are stored, rows and columns, and the one that
 * comes back finds the page put together. Who cannot read rows, and who meets a value on another page, is sent to the page, and what was
 * read for it is kept.
 */
@Isolated
@Verifies("FMT-279")
final class RowPageFragmentsConformanceTest {

  private static final int NUMBERS =
      RegionTable.maskOf(RegionTable.KIND_NUMBER) | RegionTable.maskOf(RegionTable.KIND_NUMBER_ZONEMAP);
  private static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;
  /** The page with the text that is stored on a page of its own. */
  private static final int WITH_LARGE_TEXT = 2;

  @TempDir
  private Path directory;

  private static Stream<Arguments> chains() {
    final List<Arguments> chains = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final boolean isHeadOfRows : new boolean[] {true, false}) {
        for (final boolean isOldestOfRows : new boolean[] {true, false}) {
          chains.add(Arguments.of(versioning, isHeadOfRows, isOldestOfRows));
        }
      }
    }
    return chains.stream();
  }

  /** Two revisions; the second one changes a number on every page. */
  private Path store(final VersioningType versioning, final boolean isHeadOfRows, final boolean isOldestOfRows) {
    final Path file = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        try (final ForcedForms _ = ForcedForms.on((_, _) -> isOldestOfRows); final JsonNodeTrx writer = session.beginNodeTrx()) {
          final StringBuilder document = new StringBuilder("[");
          for (int i = 0; i < 2 * PAGE; i++) {
            document.append(i == 0
                ? ""
                : ",").append("{\"n\":").append(i).append('}');
            if (i == PAGE * WITH_LARGE_TEXT / 2 + 100) {
              document.append(",{\"t\":\"").append("a large text ".repeat(20_000)).append("\"}");
            }
          }
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()));
        }
        try (final ForcedForms _ = ForcedForms.on((_, _) -> isHeadOfRows); final JsonNodeTrx writer = session.beginNodeTrx()) {
          for (long key = 20; key < writer.getMaxNodeKey(); key += PAGE) {
            writer.moveTo(key);
            while (writer.getKind() != NodeKind.OBJECT_NAMED_NUMBER) {
              writer.moveTo(writer.getNodeKey() + 1);
            }
            writer.setNumberValue(-7);
          }
          writer.commit();
        }
      }
    }
    return file;
  }

  private static int[] liveFrames() {
    Databases.clearGlobalCaches();
    final FrameSlotAllocator allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    final int[] live = new int[FrameSlotAllocator.SIZE_CLASSES.length];
    for (int i = 0; i < live.length; i++) {
      live[i] = allocator.liveSlotCount(i);
    }
    return live;
  }

  @FunctionalInterface
  private interface Check {
    void check(JsonNodeReadOnlyTrx cursor, StorageEngineReader reader, IndexLogKey key, PageReference reference);
  }

  /** Check each page of the newest revision that has two fragments, with nothing of it in memory, and that no memory is left behind. */
  private static void forEachChain(final Path file, final VersioningType versioning, final Check check) {
    final int[] before = liveFrames();
    int chains = 0;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r")) {
      assertEquals(2, session.getMostRecentRevisionNumber());
      // Page 0 has a third image, of the resource when it was empty.
      for (long page = 1; page < 4; page++) {
        Databases.clearGlobalCaches();
        try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(2)) {
          final IndexLogKey key = new IndexLogKey(IndexType.DOCUMENT, page, 0, 2);
          final StorageEngineReader reader = cursor.getStorageEngineReader();
          final PageReference reference = reader.getLeafPageReference(page, 0, IndexType.DOCUMENT);
          if (reference.getPageFragments().isEmpty()) {
            assertNull(reader.getRecordPageFragmentRegions(key, NUMBERS, true), "a page of one image has no fragments");
          } else {
            assertEquals(1, reference.getPageFragments().size());
            chains++;
            check.check(cursor, reader, key, reference);
          }
        }
      }
    }
    assertEquals(versioning == VersioningType.FULL
        ? 0
        : 3, chains);
    assertArrayEquals(before, liveFrames(), "memory that nobody gave back");
  }

  private static void close(final RegionsOnlyPage @Nullable [] fragments) {
    if (fragments != null) {
      for (final RegionsOnlyPage fragment : fragments) {
        fragment.close();
      }
    }
  }

  @ParameterizedTest
  @MethodSource("chains")
  void theFirstScanGetsTheFragmentsAsTheyAre(final VersioningType versioning, final boolean isHeadOfRows, final boolean isOldestOfRows) {
    forEachChain(store(versioning, isHeadOfRows, isOldestOfRows), versioning, (cursor, reader, key, _) -> {
      final long page = key.getRecordPageKey();
      final RegionsOnlyPage[] fragments = reader.getRecordPageFragmentRegions(key, NUMBERS, true);
      if (page == WITH_LARGE_TEXT) {
        assertNull(fragments, "no scan of fragments reads a value from another page");
        assertTrue(cursor.moveTo(page * PAGE + 20));
        return;
      }
      assertNotNull(fragments, "page " + page);
      final boolean[] defined = new boolean[PAGE];
      try {
        assertEquals(2, fragments.length);
        assertEquals(isHeadOfRows, fragments[0].rows() != null, "the form of the newest");
        assertEquals(isOldestOfRows, fragments[1].rows() != null, "the form of the oldest");
        assertEquals(2, fragments[0].getRevision());
        assertTrue(fragments[1].getRevision() < 2, "the newest comes first");
        for (final RegionsOnlyPage fragment : fragments) {
          final long[] slots = new long[PAGE >>> 6];
          if (fragment.rows() != null) {
            fragment.rows().addRowSlotsTo(slots);
          }
          for (int slot = 0; slot < PAGE; slot++) {
            defined[slot] |= fragment.rows() == null
                ? fragment.definesSlot(slot)
                : (slots[slot >>> 6] >>> slot & 1) != 0;
          }
        }
      } finally {
        close(fragments);
      }
      final RegionsOnlyPage[] again = reader.getRecordPageFragmentRegions(key, NUMBERS, true);
      final boolean isLeftToThePage = again == null;
      close(again);
      assertEquals(isOldestOfRows, isLeftToThePage, "whether the second scan has the page put together");
      for (int slot = 0; slot < PAGE; slot++) {
        assertEquals(defined[slot], cursor.moveTo(page * PAGE + slot), "slot " + slot + " of page " + page);
      }
      if (((KeyValueLeafPage) reader.getRecordPage(key).page()).holdsRows()) {
        assertNull(reader.getRecordPageFragmentRegions(key, NUMBERS, true), "the page is there already");
      }
    });
  }

  @ParameterizedTest
  @MethodSource("chains")
  void aFragmentOfRowsThatACallerCannotReadIsKeptForThePage(final VersioningType versioning, final boolean isHeadOfRows,
      final boolean isOldestOfRows) {
    forEachChain(store(versioning, isHeadOfRows, isOldestOfRows), versioning, (cursor, reader, key, reference) -> {
      final long page = key.getRecordPageKey();
      for (int time = 0; time < 2; time++) { // the second one finds the fragment that the first one has kept, and gives its own back
        final RegionsOnlyPage[] fragments = reader.getRecordPageFragmentRegions(key, NUMBERS, false);
        final boolean isAnswered = fragments != null;
        close(fragments);
        assertEquals(!isHeadOfRows && !isOldestOfRows && page != WITH_LARGE_TEXT, isAnswered, "page " + page);
      }
      final List<KeyValueLeafPage> kept = new ArrayList<>();
      Databases.getGlobalBufferManager().getRecordPageFragmentCache().asMap().forEach((where, fragment) -> {
        if (fragment.getIndexType() == IndexType.DOCUMENT && fragment.getPageKey() == page) {
          kept.add(fragment);
          assertEquals(isHeadOfRows
              ? reference.getKey()
              : reference.getPageFragments().getFirst().key(), where.getKey());
          assertTrue(where.hasHash(), "it has to be checked when it is read again");
        }
      });
      assertEquals(isHeadOfRows || isOldestOfRows
          ? 1
          : 0, kept.size(), "fragments of page " + page + " that were kept");
      for (final KeyValueLeafPage fragment : kept) {
        assertTrue(fragment.holdsRows() && !fragment.needsShapes() && !fragment.isClosed());
        assertEquals(0, fragment.getGuardCount(), "somebody holds the fragment");
      }
      assertTrue(cursor.moveTo(page * PAGE + 20));
      assertFalse(cursor.moveTo(-5));
    });
  }

  /** A reader of document page 2 whose head is {@code rows}, as the disk hands it over, and has one older fragment. */
  private static NodeStorageEngineReader readerOf(final KeyValueLeafPage rows, final BufferManager buffers) throws NoSuchFieldException {
    when(rows.getOlderFragmentChecksums()).thenReturn(new long[] {4_711L});
    when(buffers.getRecordPageCache()).thenReturn(new EmptyCache<>());
    final Reader disk = mock(Reader.class);
    final PageReference chain = new PageReference().setKey(8_192);
    chain.setPageFragments(List.of(new PageFragmentKeyImpl(1, 4_096)));
    final NodeStorageEngineReader reader =
        spy(OlderFragmentChecksumsColumnReadTest.reader(VersioningType.SLIDING_SNAPSHOT, disk, buffers));
    doReturn(chain).when(reader).getLeafPageReference(2, 0, IndexType.DOCUMENT);
    // What the disk gets for the page belongs to the reader that the spy is a copy of, so the page is put into the copy.
    final Field handedOver = NodeStorageEngineReader.class.getDeclaredField("rowsInHand");
    handedOver.setAccessible(true);
    when(disk.readRegionsOnly(any(PageReference.class), any(ResourceConfiguration.class), anyInt(), anyInt(), any())).thenAnswer(_ -> {
      handedOver.set(reader, rows);
      return null;
    });
    return reader;
  }

  /** The shapes of a page are asked for after the page was read. When they cannot be read, nobody has the page any more. */
  @Test
  void aFragmentWhoseShapesCannotBeReadIsGivenBack() throws NoSuchFieldException {
    final KeyValueLeafPage rows = mock(KeyValueLeafPage.class);
    final NodeStorageEngineReader reader = readerOf(rows, mock(BufferManager.class));
    final SirixIOException refusal = new SirixIOException("damaged");
    doThrow(refusal).when(reader).shapes();

    assertSame(refusal, assertThrows(SirixIOException.class,
        () -> reader.getRecordPageFragmentRegions(new IndexLogKey(IndexType.DOCUMENT, 2, 0, 1), NUMBERS, true)));

    verify(rows).close();
  }

  /** A cache that is being closed takes nothing any more. Then the fragment goes back and the reader gets the error of the cache. */
  @Test
  void aFragmentThatTheCacheRefusesIsGivenBack() throws NoSuchFieldException {
    final KeyValueLeafPage rows = mock(KeyValueLeafPage.class);
    @SuppressWarnings("unchecked") final ShardedPageCache<KeyValueLeafPage> closing = mock(ShardedPageCache.class);
    final IllegalStateException refusal = new IllegalStateException("closing");
    when(closing.getOrLoadAndGuard(any(), any())).thenThrow(refusal);
    final BufferManager buffers = mock(BufferManager.class);
    when(buffers.getRecordPageFragmentCache()).thenReturn(closing);
    final NodeStorageEngineReader reader = readerOf(rows, buffers);

    assertSame(refusal, assertThrows(IllegalStateException.class,
        () -> reader.getRecordPageFragmentRegions(new IndexLogKey(IndexType.DOCUMENT, 2, 0, 1), NUMBERS, false)));

    verify(rows).close();
  }
}
