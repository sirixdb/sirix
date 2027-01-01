/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.trx.page.NodeStorageEngineReader.PageReferenceToPage;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.cache.IndexLogKey;
import io.sirix.page.pax.RegionTable;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.StoreTextFiles;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.BufferManager;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.FlyweightNode;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.ShapeTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-272, rules 3 and 4: a read of row pages that is refused holds no page and no memory afterwards, and
 * neither does a read that gave a record.
 */
@Isolated
@Verifies("FMT-272")
final class RowPageOwnershipConformanceTest {

  private static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;

  @TempDir
  private Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  /**
   * Four pages; a second revision in which each of them has a number that is another and an object less, and a
   * third with one more number that is another.
   */
  private Path store(final VersioningType versioning) {
    final Path file = directory.resolve(versioning.name());
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final ForcedForms _ = ForcedForms.rows();
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder document = new StringBuilder("[");
        for (int i = 0; i < 2 * PAGE; i++) {
          document.append(i == 0
              ? ""
              : ",").append("{\"n\":").append(i).append('}');
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()));
        for (long page = 0; page < 4; page++) {
          moveToNext(writer, page * PAGE + 20, NodeKind.OBJECT_NAMED_NUMBER);
          writer.setNumberValue(-7);
          moveToNext(writer, page * PAGE + 40, NodeKind.OBJECT);
          writer.remove();
        }
        writer.commit();
        for (long page = 0; page < 4; page++) {
          moveToNext(writer, page * PAGE + 60, NodeKind.OBJECT_NAMED_NUMBER);
          writer.setNumberValue(-8);
        }
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    return file;
  }

  private static void moveToNext(final JsonNodeTrx writer, final long from, final NodeKind kind) {
    long key = from;
    while (!writer.moveTo(key) || writer.getKind() != kind) {
      key++;
    }
  }

  private static int[] liveFrames() {
    final FrameSlotAllocator allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    final int[] live = new int[FrameSlotAllocator.SIZE_CLASSES.length];
    Arrays.setAll(live, allocator::liveSlotCount);
    return live;
  }

  private static int guards() {
    final BufferManager caches = Databases.getGlobalBufferManager();
    int guards = 0;
    for (final KeyValueLeafPage page : caches.getRecordPageCache().asMap().values()) {
      guards += page.getGuardCount();
    }
    for (final KeyValueLeafPage page : caches.getRecordPageFragmentCache().asMap().values()) {
      guards += page.getGuardCount();
    }
    return guards;
  }

  /**
   * The second fragment does not open, after the newest was read. INCREMENTAL and SLIDING_SNAPSHOT have read a
   * third one by then, which nobody opens any more.
   */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"DIFFERENTIAL", "INCREMENTAL", "SLIDING_SNAPSHOT"})
  void aFragmentThatIsRefusedLeavesNothingBehind(final VersioningType versioning) {
    final Path file = store(versioning);
    // DIFFERENTIAL writes the third revision of a page whole.
    final int revision = versioning == VersioningType.DIFFERENTIAL
        ? 2
        : 3;
    final int[] before = liveFrames();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(cursor.moveTo(PAGE - 1));
      final NodeStorageEngineReader reader = assertInstanceOf(NodeStorageEngineReader.class,
          cursor.getStorageEngineReader());
      final ShapeTable shapes = reader.shapes();
      final AtomicInteger opened = new AtomicInteger();
      // The newest fragment is opened first; for the others the table has no shape.
      reader.readShapesFrom(_ -> opened.getAndIncrement() == 0
          ? shapes
          : ShapeTable.EMPTY);
      for (long page = 1; page < 4; page++) {
        final long key = page * PAGE + 1;
        opened.set(0);
        final SirixIOException refused = assertThrows(SirixIOException.class, () -> cursor.moveTo(key));
        final String message = String.valueOf(refused.getMessage());
        assertTrue(message.startsWith("Page at offset ")
            && message.contains(" cannot be read: Damaged row page " + page + ": it names shape ")
            && message.endsWith(", the shape table has 0"), message);
        assertEquals(2, opened.get());
        assertEquals(PAGE - 1, cursor.getNodeKey());
      }
    }
    requireNothingLeft(before);
  }

  private static void requireNothingLeft(final int[] framesBefore) {
    assertEquals(0, guards());
    Databases.clearGlobalCaches();
    assertArrayEquals(framesBefore, liveFrames(), "frames");
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aShapeTableThatCannotBeReadLeavesNothingBehind(final VersioningType versioning) {
    final Path file = store(versioning);
    final int[] before = liveFrames();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(2)) {
      assertTrue(cursor.moveTo(1));
      final NodeStorageEngineReader reader = assertInstanceOf(NodeStorageEngineReader.class,
          cursor.getStorageEngineReader());
      reader.readShapesFrom(_ -> {
        throw new IllegalStateException("no shapes");
      });
      for (long page = 1; page < 4; page++) {
        final long key = page * PAGE + 1;
        assertThrows(IllegalStateException.class, () -> cursor.moveTo(key));
      }
      reader.readShapesFrom(_ -> reader.shapes());
      assertTrue(cursor.moveTo(PAGE + 1));
    }
    requireNothingLeft(before);
  }

  /**
   * FMT-279, <em>Work</em>: who asks a page of rows for its columns gets none, and the read that found this out is the only one
   * when the page itself is loaded next. A page that nobody loads then is given back.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aPageOfRowsThatWasAskedForItsColumnsIsReadOnce(final VersioningType versioning) {
    final Path file = store(versioning);
    final int[] before = liveFrames();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(1)) {
      assertTrue(cursor.moveTo(1)); // the way to the pages and their shapes are in memory
      final NodeStorageEngineReader reader = assertInstanceOf(NodeStorageEngineReader.class,
          cursor.getStorageEngineReader());
      final int columns = RegionTable.maskOf(RegionTable.KIND_NUMBER);
      final long reads = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
      assertNull(reader.getRecordPageRegionsOnly(page(1), columns, 0));
      assertEquals(reads + 1, EngineWorkCounters.SCRATCH_READ_BORROWS.read());
      final PageReferenceToPage loaded = reader.getRecordPage(page(1));
      assertTrue(assertInstanceOf(KeyValueLeafPage.class, loaded.page()).holdsRows());
      assertEquals(reads + 1, EngineWorkCounters.SCRATCH_READ_BORROWS.read());
      assertNull(reader.getRecordPageRegionsOnly(page(1), columns, 0));
      assertEquals(reads + 1, EngineWorkCounters.SCRATCH_READ_BORROWS.read(), "a page in memory");

      assertNull(reader.getRecordPageRegionsOnly(page(2), columns, 0));
      assertTrue(cursor.moveTo(3 * PAGE + 1)); // another page than the one that was asked
      assertEquals(3, reader.getRecordPage(page(3)).page() instanceof final KeyValueLeafPage other
          ? other.getPageKey()
          : -1);
      assertNull(reader.getRecordPageRegionsOnly(page(2), columns, 0));
    }
    requireNothingLeft(before);
  }

  private static IndexLogKey page(final long pageKey) {
    return new IndexLogKey(IndexType.DOCUMENT, pageKey, 0, 1);
  }

  /** Whoever reads a record from a page of its own gives the page back at once, so the record must not need it. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aDetachedRecordNeedsNoPage(final VersioningType versioning) {
    final Path file = store(versioning);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r");
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx(2)) {
      final NodeStorageEngineReader reader = assertInstanceOf(NodeStorageEngineReader.class,
          cursor.getStorageEngineReader());
      for (long key = PAGE; key < 2 * PAGE; key++) {
        final boolean there = cursor.moveTo(key);
        assertNotNull(reader.getRecord(PAGE + 1, IndexType.DOCUMENT, -1));
        final KeyValueLeafPage page = reader.getCurrentPage();
        assertTrue(page.holdsRows());
        final DataRecord dataRecord = reader.readDetachedRecord(page, key);
        assertEquals(there, dataRecord != null, "node " + key);
        if (dataRecord != null) {
          assertEquals(key, dataRecord.getNodeKey());
          assertEquals(cursor.getKind(), dataRecord.getKind());
          assertFalse(dataRecord instanceof FlyweightNode copy && copy.isBound(), "node " + key);
        }
      }
    }
  }

  /** VER-307: a chain with more fragments than the window admits may lack records, in rows as in slots. */
  @ParameterizedTest
  @EnumSource(value = VersioningType.class, names = {"INCREMENTAL", "SLIDING_SNAPSHOT"})
  @Verifies("VER-307")
  void aChainOfRowsLongerThanTheRestoreWindowIsRefused(final VersioningType versioning) throws IOException {
    final Path file = store(versioning);
    final Path settingsFile = file.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                                  .resolve("r")
                                  .resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath());
    final JsonObject settings = JsonParser.parseString(StoreTextFiles.readSettings(settingsFile)).getAsJsonObject();
    settings.getAsJsonObject("revisioning").addProperty("numbersOfRevisiontoRestore", 2);
    StoreTextFiles.writeSettings(settingsFile, settings.toString());
    final int[] before = liveFrames();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r")) {
      // The first page has a fragment more than the others: that of the revision without a node.
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(1)) {
        assertTrue(reader.moveTo(20));
      }
      final String refusal =
          String.valueOf(assertThrows(SirixIOException.class, () -> session.beginNodeReadOnlyTrx(2)).getMessage());
      assertEquals("DOCUMENT page 0 of revision 2 is stored as 3 fragments, but the restore window is 2: "
          + "records may be missing from the chain", refusal);
      assertEquals(0, guards());
    }
    requireNothingLeft(before);
  }
}
