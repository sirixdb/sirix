/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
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
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageFragmentKeyImpl;
import io.sirix.page.PageReference;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.interfaces.Page;
import io.sirix.page.pax.RegionTable;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;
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
import org.junit.jupiter.params.provider.EnumSource;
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
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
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
    return store("store", versioning, StorageType.FILE_CHANNEL, 'a', isHeadOfRows, isOldestOfRows);
  }

  private Path store(final String name, final VersioningType versioning, final StorageType storage, final char letter,
      final boolean isHeadOfRows, final boolean isOldestOfRows) {
    final Path file = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).storageType(storage).build());
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        try (final ForcedForms _ = ForcedForms.on((_, _) -> isOldestOfRows); final JsonNodeTrx writer = session.beginNodeTrx()) {
          final StringBuilder document = new StringBuilder("[");
          for (int i = 0; i < 2 * PAGE; i++) {
            document.append(i == 0
                ? ""
                : ",").append("{\"n\":").append(i).append('}');
            if (i == PAGE * WITH_LARGE_TEXT / 2 + 100) {
              document.append(",{\"t\":\"").append((letter + " large text ").repeat(20_000)).append("\"}");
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
    return readerOf(rows, null, buffers);
  }

  /** The same, and reading the older fragment ends with {@code damage}, unless that is {@code null}. */
  private static NodeStorageEngineReader readerOf(final KeyValueLeafPage rows, final @Nullable RuntimeException damage,
      final BufferManager buffers) throws NoSuchFieldException {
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
    when(disk.readRegionsOnly(any(PageReference.class), any(ResourceConfiguration.class), anyInt(), anyInt(), any())).thenAnswer(call -> {
      if (damage != null && call.<PageReference>getArgument(0).getKey() == 4_096) {
        throw damage;
      }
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

  /** The caller has to learn which fragment is damaged, also when the head cannot be given back after that. The second failure is not lost. */
  @Test
  void aFailureToGiveBackDoesNotHideTheDamage() throws NoSuchFieldException {
    final KeyValueLeafPage head = mock(KeyValueLeafPage.class);
    final IllegalStateException notGivenBack = new IllegalStateException("not given back");
    when(head.getPageKey()).thenReturn(2L);
    doThrow(notGivenBack).when(head).close();
    final SirixIOException damage = new SirixIOException("damaged");
    final NodeStorageEngineReader reader = readerOf(head, damage, mock(BufferManager.class));
    doReturn(ShapeTable.EMPTY).when(reader).shapes();

    final SirixIOException named = assertThrows(SirixIOException.class,
        () -> reader.getRecordPageFragmentRegions(new IndexLogKey(IndexType.DOCUMENT, 2, 0, 1), NUMBERS, true));

    assertSame(damage, named.getCause().getCause()); // behind the error that names the page
    assertArrayEquals(new Throwable[] {notGivenBack}, named.getSuppressed());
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

  /**
   * Two databases of one build have their pages at the same places. The page of rows that a scan had to read is kept for the page, and the
   * large text that it names is that of its own database.
   */
  @Test
  void aLargeTextIsThatOfItsOwnDatabase() {
    final List<Path> files = new ArrayList<>();
    for (final char letter : new char[] {'a', 'b', 'c'}) {
      files.add(store("store " + letter, VersioningType.SLIDING_SNAPSHOT, StorageType.FILE_CHANNEL, letter, true, true));
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> a = Databases.openJsonDatabase(files.get(0));
        final Database<JsonResourceSession> b = Databases.openJsonDatabase(files.get(1));
        final Database<JsonResourceSession> c = Databases.openJsonDatabase(files.get(2))) {
      char letter = 'a';
      for (final Database<JsonResourceSession> database : List.of(a, b, c)) {
        try (final JsonResourceSession session = database.beginResourceSession("r");
            final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(2)) {
          final IndexLogKey key = new IndexLogKey(IndexType.DOCUMENT, WITH_LARGE_TEXT, 0, 2);
          assertNull(cursor.getStorageEngineReader().getRecordPageFragmentRegions(key, NUMBERS, true));
          assertTrue(cursor.moveTo(WITH_LARGE_TEXT * PAGE + 20));
          while (cursor.getKind() != NodeKind.OBJECT_NAMED_STRING) {
            assertTrue(cursor.moveTo(cursor.getNodeKey() + 1));
          }
          assertEquals((letter++ + " large text ").repeat(20_000), cursor.getValue());
        }
      }
    }
  }

  /** Each storage answers with the columns of a page, and one that finds rows gives them to whoever takes them and to nobody else. */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void eachStorageHandsOverWhatItHasRead(final StorageType storage) {
    final Path file = store("store", VersioningType.INCREMENTAL, storage, 'a', true, false);
    final int[] before = liveFrames();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(2)) {
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      final ResourceConfiguration config = session.getResourceConfig();
      final PageReference head = reader.getLeafPageReference(1, 0, IndexType.DOCUMENT);
      final PageReference oldest = new PageReference().setKey(head.getPageFragments().getFirst().key());
      final List<Page> given = new ArrayList<>();
      assertNull(reader.getReader().readRegionsOnly(head, config, NUMBERS, 0), "rows have no columns");
      assertNull(reader.getReader().readRegionsOnly(head, config, NUMBERS, 0, given::add));
      assertEquals(1, given.size(), "the page of rows");
      final KeyValueLeafPage rows = assertInstanceOf(KeyValueLeafPage.class, given.getFirst());
      assertEquals(1, rows.getPageKey());
      assertTrue(rows.needsShapes(), "whoever takes it opens it");
      rows.close();
      try (final RegionsOnlyPage columns = reader.getReader().readRegionsOnly(oldest, config, NUMBERS, 0);
          final RegionsOnlyPage same = reader.getReader().readRegionsOnly(oldest, config, NUMBERS, 0, given::add)) {
        assertNotNull(columns);
        assertNotNull(same);
        assertEquals(1, given.size(), "a page with columns is no page of rows");
        for (final RegionsOnlyPage page : new RegionsOnlyPage[] {columns, same}) {
          assertNull(page.rows());
          assertNotNull(page.regionPayload(RegionTable.KIND_NUMBER));
        }
      }
    }
    assertArrayEquals(before, liveFrames(), "memory that nobody gave back");
  }

  /** The page that is handed over is what a read of the page gives: its references name the database and the resource, as the caches need it. */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void thePageHandedOverIsWhatAReadGives(final StorageType storage) {
    final Path file = store("store", VersioningType.INCREMENTAL, storage, 'a', true, true);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(2)) {
      final StorageEngineReader reader = cursor.getStorageEngineReader();
      final ResourceConfiguration config = session.getResourceConfig();
      final PageReference head = reader.getLeafPageReference(WITH_LARGE_TEXT, 0, IndexType.DOCUMENT);
      final PageReference oldest = new PageReference().setKey(head.getPageFragments().getFirst().key());
      final List<Page> given = new ArrayList<>();
      assertNull(reader.getReader().readRegionsOnly(oldest, config, NUMBERS, 0, given::add));
      try (final KeyValueLeafPage page = assertInstanceOf(KeyValueLeafPage.class, given.getFirst());
          final KeyValueLeafPage read = assertInstanceOf(KeyValueLeafPage.class, reader.getReader().read(oldest, config))) {
        assertEquals(1, page.getReferencesMap().size(), "the large text");
        assertEquals(read.getReferencesMap().keySet(), page.getReferencesMap().keySet());
        for (final PageReference reference : page.getReferencesMap().values()) {
          assertEquals(config.getDatabaseId(), reference.getDatabaseId());
          assertEquals(config.getID(), reference.getResourceId());
        }
      }
    }
  }

  /** A storage that has no page of rows to give, and a reader that hands its calls on, answer as the one that does the work. */
  @Test
  void whoeverHandsTheCallOnGivesItsAnswer() {
    final PageReference reference = new PageReference().setKey(8);
    final RegionsOnlyPage columns = mock(RegionsOnlyPage.class);
    final Reader disk = mock(Reader.class, CALLS_REAL_METHODS);
    doReturn(columns).when(disk).readRegionsOnly(reference, null, NUMBERS, 0);
    assertSame(columns, disk.readRegionsOnly(reference, null, NUMBERS, 0, _ -> fail("no page of rows")));

    final IndexLogKey key = new IndexLogKey(IndexType.DOCUMENT, 1, 0, 1);
    final RegionsOnlyPage[] fragments = {columns};
    final StorageEngineReader worker = mock(StorageEngineReader.class);
    when(worker.getRecordPageFragmentRegions(key, NUMBERS, true)).thenReturn(fragments);
    final AbstractForwardingStorageEngineReader forwarding = mock(AbstractForwardingStorageEngineReader.class, CALLS_REAL_METHODS);
    doReturn(worker).when(forwarding).delegate();
    assertSame(fragments, forwarding.getRecordPageFragmentRegions(key, NUMBERS, true));

    final ShapeTable shapes = mock(ShapeTable.class);
    when(worker.shapes()).thenReturn(shapes);
    assertSame(shapes, forwarding.shapes());

    final RevisionRootPage root = mock(RevisionRootPage.class);
    final ShapeAppender appender = mock(ShapeAppender.class);
    final StorageEngineWriter writer = mock(StorageEngineWriter.class);
    when(writer.shapeAppender()).thenReturn(appender);
    final AbstractForwardingStorageEngineWriter forwardingWriter =
        mock(AbstractForwardingStorageEngineWriter.class, CALLS_REAL_METHODS);
    doReturn(writer).when(forwardingWriter).delegate();
    assertSame(appender, forwardingWriter.shapeAppender());
    forwardingWriter.commitShapeTable(root);
    verify(writer).commitShapeTable(root);
  }
}
