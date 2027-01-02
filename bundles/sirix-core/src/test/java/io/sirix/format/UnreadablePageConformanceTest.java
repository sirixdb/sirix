/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.page.PageConstants;
import io.sirix.page.PageKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A page that cannot be read fails the read. It is never answered as a record, a path or an index
 * entry that does not exist (FMT-248).
 */
@Verifies("FMT-248")
class UnreadablePageConformanceTest {

  private static final String RESOURCE = "r";
  private static final String LONG_TEXT = "a long text ".repeat(PageConstants.MAX_RECORD_SIZE / 10);
  private static final int NAMES = 3000;

  @TempDir
  Path directory;

  private Path database;
  private StoreFrames frames;
  private long textKey;
  private IndexDef casIndex;

  @BeforeEach
  void createStore() {
    createStore(false);
  }

  private void createStore(final boolean pathStatistics) {
    database = directory.resolve(pathStatistics
        ? "statistics"
        : "database");
    final StringBuilder json = new StringBuilder("[{\"text\":\"").append(LONG_TEXT).append("\"}");
    for (int i = 0; i < NAMES; i++) {
      json.append(",{\"name\":\"name ").append(i * 7919 % NAMES).append("\"}");
    }
    json.append(']');
    casIndex = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/[]/name", PathParser.Type.JSON)), 0,
        IndexDef.DbType.JSON);
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> opened = Databases.openJsonDatabase(database)) {
      opened.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(VersioningType.FULL)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .buildPathSummary(true)
                                                 .buildPathStatistics(pathStatistics)
                                                 .build());
      try (final JsonResourceSession session = opened.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(casIndex), writer);
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        textKey = writer.getNodeKey();
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    frames = new StoreFrames(database.resolve("resources").resolve(RESOURCE));
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("moving to a node and reading its record fail while its overflow page is unreadable; its place is no absent record")
  void anUnreadableOverflowPageIsNotAnAbsentRecord() {
    withReader(reader -> {
      assertTrue(reader.moveTo(textKey));
      assertEquals(LONG_TEXT, reader.getValue(), "fixture");
    });
    final List<StoreFrames.Frame> overflow = frames.ofKind(PageKind.OVERFLOWPAGE.getID());
    assertFalse(overflow.isEmpty(), "fixture: the text has an overflow page");
    frames.makeUnreadable(overflow);
    withReader(reader -> {
      assertThrows(SirixIOException.class, () -> reader.moveTo(textKey), "moveTo");
      final NodeStorageEngineReader engine = (NodeStorageEngineReader) reader.getStorageEngineReader();
      assertThrows(SirixIOException.class, () -> engine.getRecord(textKey, IndexType.DOCUMENT, -1), "getRecord");
      assertThrows(SirixIOException.class, () -> engine.lookupSlotOrCached(textKey, IndexType.DOCUMENT, -1),
          "lookupSlotOrCached");
      // The place alone needs no overflow page: it is handed out without the value, and not as absent.
      final NodeStorageEngineReader.SlotLocation place = engine.lookupSlotWithGuard(textKey, IndexType.DOCUMENT, -1);
      assertNotNull(place, "lookupSlotWithGuard");
      try {
        assertEquals(MemorySegment.NULL, place.data(), "the place of a record in an overflow page carries no value");
      } finally {
        place.guard().close();
      }
      assertTrue(reader.moveToDocumentRoot(), "the reader stays usable for pages it can read");
    });
    frames.restore();
    Databases.clearGlobalCaches();
    withReader(reader -> assertTrue(reader.moveTo(textKey)));
  }

  @Test
  @DisplayName("a node that does not exist is absent and no error, in a page that has other nodes")
  void anAbsentRecordIsNotAnUnreadablePage() {
    withReader(reader -> {
      final long behindTheLast = reader.getMaxNodeKey() + 1;
      assertNotEquals(0, (behindTheLast & Constants.NDP_NODE_COUNT - 1), "fixture: the last page has room");
      final NodeStorageEngineReader engine = (NodeStorageEngineReader) reader.getStorageEngineReader();
      assertNotNull(engine.getRecord(behindTheLast - 1, IndexType.DOCUMENT, -1));
      assertNull(engine.getRecord(behindTheLast, IndexType.DOCUMENT, -1));
      assertFalse(reader.moveTo(behindTheLast));
    });
  }

  @Test
  @DisplayName("an index whose leaves are unreadable does not look like an index without entries")
  void anUnreadableIndexLeafIsNotAnEmptyIndex() {
    withReader(reader -> assertEquals(NAMES, entries(reader), "fixture"));
    final List<StoreFrames.Frame> leaves = frames.ofKind(PageKind.HOT_LEAF_PAGE.getID());
    assertTrue(leaves.size() > 1, "fixture: the index has more than one leaf");
    frames.makeUnreadable(leaves);
    withReader(reader -> assertThrows(SirixIOException.class, () -> entries(reader)));
  }

  @Test
  @DisplayName("opening a path summary with an unreadable record ends, and ends with the error")
  void anUnreadablePathRecordEndsTheOpen() {
    createStore(true); // the smallest and largest value of a path stand in its record, which the long text moves out
    assertEquals(3, paths(), "fixture: the array, the text and the name");
    frames.makeUnreadable(frames.ofKind(PageKind.OVERFLOWPAGE.getID()));
    assertTimeoutPreemptively(Duration.ofSeconds(20), () -> assertThrows(SirixIOException.class, this::paths));
  }

  private int paths() {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> opened = Databases.openJsonDatabase(database);
        final JsonResourceSession session = opened.beginResourceSession(RESOURCE);
        final PathSummaryReader summary = session.openPathSummary()) {
      int paths = 0;
      summary.moveToDocumentRoot();
      for (final DescendantAxis axis = new DescendantAxis(summary); axis.hasNext(); axis.nextLong()) {
        paths++;
      }
      return paths;
    }
  }

  private long entries(final JsonNodeReadOnlyTrx reader) {
    final StorageEngineReader engine = reader.getStorageEngineReader();
    final Iterator<NodeReferences> found = reader.getResourceSession()
                                                 .getRtxIndexController(reader.getRevisionNumber())
                                                 .openCASIndex(engine, casIndex, (CASFilter) null);
    long count = 0;
    while (found.hasNext()) {
      count += found.next().cardinality();
    }
    return count;
  }

  private interface Read {
    void with(JsonNodeReadOnlyTrx reader);
  }

  private void withReader(final Read read) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> opened = Databases.openJsonDatabase(database);
        final JsonResourceSession session = opened.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      read.with(reader);
    }
    Databases.clearGlobalCaches();
  }
}
