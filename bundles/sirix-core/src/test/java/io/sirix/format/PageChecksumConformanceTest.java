/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.format;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.exception.SirixCorruptionException;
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
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static io.brackit.query.util.path.PathParser.Type.JSON;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One changed byte in any page of a stored resource never gives a wrong answer: every reference
 * carries the checksum of the page it names (FMT-249).
 */
@Verifies("FMT-249")
class PageChecksumConformanceTest {

  private static final String RESOURCE = "r";
  private static final String LONG_TEXT = "a long text ".repeat(PageConstants.MAX_RECORD_SIZE / 10);
  private static final int NAMES = 1200;
  private static final int REVISIONS = 3;

  @TempDir
  Path directory;

  private Path database;
  private IndexDef casIndex;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** What a changed byte in a page of one kind led to. */
  private static final class Outcomes {
    private int sameAnswer;
    private int refused;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("a changed byte in any page is found by its checksum or changes no answer")
  void aChangedByteIsNeverAWrongAnswer(final VersioningType versioning) {
    createStore(versioning);
    final String expected = everything();
    final StoreFrames frames = new StoreFrames(database.resolve("resources").resolve(RESOURCE));
    final Map<PageKind, Outcomes> outcomes = new EnumMap<>(PageKind.class);
    final List<PageKind> kinds =
        List.of(PageKind.KEYVALUELEAFPAGE, PageKind.OVERFLOWPAGE, PageKind.HOT_LEAF_PAGE, PageKind.HOT_INDIRECT_PAGE,
            PageKind.INDIRECTPAGE, PageKind.NAMEPAGE, PageKind.CASPAGE, PageKind.PATHSUMMARYPAGE);
    for (final PageKind kind : kinds) {
      final Outcomes outcome = outcomes.computeIfAbsent(kind, _ -> new Outcomes());
      for (final StoreFrames.Frame frame : frames.ofKind(kind.getID())) {
        // The end of an image is content in every kind, so most of these pages still decode.
        final int position = frame.image() + frame.length() - 2;
        frames.damage(position, (byte) (frames.image(frame)[frame.length() - 2] ^ 1));
        final String where = kind + " at " + frame.offset();
        try {
          assertEquals(expected, everything(), where);
          outcome.sameAnswer++;
        } catch (final RuntimeException e) {
          assertTrue(isCorruption(e), where + " failed with " + e);
          outcome.refused++;
        }
      }
    }
    frames.restore();
    assertEquals(expected, everything());

    for (final PageKind kind : kinds) {
      assertTrue(outcomes.get(kind).refused > 0, "no page of kind " + kind + " was read");
    }
    if (versioning != VersioningType.FULL) {
      // The newest revision reads the page of the first records from its fragments of all revisions.
      assertTrue(outcomes.get(PageKind.KEYVALUELEAFPAGE).refused >= REVISIONS, "older record-page fragments");
      assertTrue(outcomes.get(PageKind.HOT_LEAF_PAGE).refused >= REVISIONS, "older fragments of an index leaf");
    }
  }

  private static boolean isCorruption(final Throwable failure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (cause instanceof SirixCorruptionException) {
        return true;
      }
    }
    return false;
  }

  private void createStore(final VersioningType versioning) {
    database = directory.resolve("database");
    final StringBuilder json = new StringBuilder("[{\"text\":\"").append(LONG_TEXT).append("\"}");
    for (int i = 0; i < NAMES; i++) {
      json.append(",{\"name\":\"name ").append(i * 7919 % NAMES).append("\"}");
    }
    json.append(']');
    casIndex = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/[]/name", JSON)), 0, IndexDef.DbType.JSON);
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> opened = Databases.openJsonDatabase(database)) {
      opened.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(versioning)
                                                 .maxNumberOfRevisionsToRestore(REVISIONS + 1)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .buildPathSummary(true)
                                                 .build());
      try (final JsonResourceSession session = opened.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(casIndex), writer);
        writer.commit();
        for (int revision = 2; revision <= REVISIONS; revision++) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.moveToFirstChild();
          writer.moveToRightSibling();
          writer.moveToFirstChild();
          writer.setStringValue("name 0 of revision " + revision);
          writer.commit();
        }
      }
    }
  }

  /**
   * Every node, every text, every index entry and every path of the newest revision, read with empty
   * caches.
   */
  private String everything() {
    Databases.clearGlobalCaches();
    final StringBuilder all = new StringBuilder(1 << 16);
    try (final Database<JsonResourceSession> opened = Databases.openJsonDatabase(database);
        final JsonResourceSession session = opened.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      for (long key = 0; key <= reader.getMaxNodeKey(); key++) {
        if (reader.moveTo(key)) {
          final QNm name = reader.getName();
          all.append(key)
             .append(' ')
             .append(reader.getKind())
             .append(' ')
             .append(name)
             .append(' ')
             .append(reader.getValue())
             .append(' ')
             .append(reader.getParentKey())
             .append('\n');
        }
      }
      final Iterator<NodeReferences> found =
          session.getRtxIndexController(reader.getRevisionNumber())
                 .openCASIndex(reader.getStorageEngineReader(), casIndex, (CASFilter) null);
      while (found.hasNext()) {
        all.append(found.next().getNodeKeys()).append('\n');
      }
      try (final PathSummaryReader summary = session.openPathSummary()) {
        summary.moveToDocumentRoot();
        for (final DescendantAxis axis = new DescendantAxis(summary); axis.hasNext();) {
          all.append(axis.nextLong()).append(' ').append(summary.getPath()).append('\n');
        }
      }
    }
    return all.toString();
  }
}
