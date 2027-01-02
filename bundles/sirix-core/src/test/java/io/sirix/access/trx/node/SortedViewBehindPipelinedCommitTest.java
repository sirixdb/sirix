/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.ProjectionSortedSpec;
import io.sirix.index.projection.SortedViewKeys;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-703: a transaction goes on while its last commit is hardened in the background, and a change
 * that needs the state of that revision waits for it. A move needs it, for the place that a record
 * had in the sorted view of a projection index.
 */
final class SortedViewBehindPipelinedCommitTest {

  @TempDir
  java.nio.file.Path directory;

  /** Open once the transaction waits for the commit, or has ended without having waited. */
  private final CountDownLatch goOn = new CountDownLatch(1);

  @AfterEach
  void removeHook() {
    goOn.countDown();
    CommitStageTestSupport.onPipelinedStage(null);
  }

  /**
   * The commit in the background stands before its hardening for as long as the transaction does not
   * wait.
   */
  private void holdTheCommitUntilTheTransactionWaits() {
    final Thread transaction = Thread.currentThread();
    CommitStageTestSupport.onPipelinedStage(stage -> {
      if ("slot-look".equals(stage)) {
        goOn.countDown();
      } else if ("before-harden".equals(stage) && Thread.currentThread() != transaction) {
        try {
          assertTrue(goOn.await(60, TimeUnit.SECONDS), "the transaction neither waited nor ended");
        } catch (final InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    });
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("TXN-703: a JSON record is moved while the commit before is hardened")
  void aRecordIsMovedWhileTheCommitBeforeIsHardened(final VersioningType versioning) {
    final java.nio.file.Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (JsonResourceSession session = database.beginResourceSession("r")) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":1},{\"a\":2}]"),
              JsonNodeTrx.Commit.NO);
          index(session, writer, 0, "/[]");
          writer.commit();
        }
        holdTheCommitUntilTheTransactionWaits();
        try (JsonNodeTrx writer = session.beginNodeTrx(1, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          toFirstRecord(writer);
          final long first = writer.getNodeKey();
          writer.moveToFirstChild();
          writer.setNumberValue(7);
          // The next change is the one that makes the commit due, and runs on top of it.
          writer.moveTo(first);
          writer.moveToRightSibling();
          final long second = writer.getNodeKey();
          writer.moveTo(first);
          writer.moveSubtreeToLeftSibling(second);
          writer.commit();
        }
        CommitStageTestSupport.onPipelinedStage(null);
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          index(session, writer, 1, "/[]");
          writer.commit();
        }
        try (var reader = session.beginNodeReadOnlyTrx()) {
          toFirstRecord(reader);
          reader.moveToFirstChild();
          assertEquals(2, reader.getNumberValue().intValue());
          assertSameView(reader.getStorageEngineReader());
        }
      }
    }
  }

  @Test
  @DisplayName("TXN-703: a move that needs nothing of the commit before does not wait for it")
  void aRecordThatComesFromOutsideDoesNotWait() {
    final java.nio.file.Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (JsonResourceSession session = database.beginResourceSession("r")) {
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              JsonShredder.createStringReader("{\"x\":[{\"a\":1}],\"y\":[{\"a\":5},{\"a\":6}]}"),
              JsonNodeTrx.Commit.NO);
          index(session, writer, 0, "/x/[]");
          writer.commit();
        }
        holdTheCommitUntilTheTransactionWaits();
        try (JsonNodeTrx writer = session.beginNodeTrx(1, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          toFirstRecord(writer);
          final long array = writer.getNodeKey();
          writer.moveToRightSibling();
          writer.moveToFirstChild();
          final long record = writer.getNodeKey();
          writer.moveToRightSibling();
          writer.moveToFirstChild();
          writer.setNumberValue(7);
          writer.moveTo(array);
          writer.moveSubtreeToFirstChild(record);
          assertEquals(1, goOn.getCount(), "the move waited for the commit");
          writer.commit();
        }
        CommitStageTestSupport.onPipelinedStage(null);
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          index(session, writer, 1, "/x/[]");
          writer.commit();
        }
        try (var reader = session.beginNodeReadOnlyTrx()) {
          final List<String> built = view(reader.getStorageEngineReader(), 1);
          assertEquals(2, built.size());
          assertEquals(built, view(reader.getStorageEngineReader(), 0));
        }
      }
    }
  }

  private static void toFirstRecord(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    assertTrue(reader.moveToFirstChild());
    assertTrue(reader.moveToFirstChild());
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("TXN-703: an XML field gets its name while the commit before is hardened")
  void aFieldIsRenamedWhileTheCommitBeforeIsHardened(final VersioningType versioning) {
    final java.nio.file.Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (XmlResourceSession session = database.beginResourceSession("r")) {
        try (XmlNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader("<r><e><b>1</b></e><e><a>2</a></e></r>"),
              XmlNodeTrx.Commit.No);
          index(session, writer, 0);
          writer.commit();
        }
        holdTheCommitUntilTheTransactionWaits();
        try (XmlNodeTrx writer = session.beginNodeTrx(1, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
          writer.moveToFirstChild();
          writer.insertElementAsFirstChild(new QNm("x"));
          writer.moveToRightSibling();
          writer.moveToFirstChild();
          writer.setName(new QNm("a"));
          writer.commit();
        }
        CommitStageTestSupport.onPipelinedStage(null);
        try (XmlNodeTrx writer = session.beginNodeTrx()) {
          index(session, writer, 1);
          writer.commit();
        }
        try (var reader = session.beginNodeReadOnlyTrx()) {
          assertSameView(reader.getStorageEngineReader());
        }
      }
    }
  }

  private static void assertSameView(final StorageEngineReader reader) {
    final List<String> built = view(reader, 1);
    assertEquals(2, built.size());
    assertEquals(built, view(reader, 0), "the sorted view that was maintained against one that is built now");
  }

  private static List<String> view(final StorageEngineReader reader, final int index) {
    return SortedViewKeys.read(reader, index).stream().map(Arrays::toString).toList();
  }

  private static void index(final JsonResourceSession session, final JsonNodeTrx writer, final int number,
      final String records) {
    writer.moveToDocumentRoot();
    session.getWtxIndexController(writer.getRevisionNumber())
           .createIndexes(Set.of(IndexDefs.createProjectionIdxDef(path(records, PathParser.Type.JSON),
               List.of(path(records + "/a", PathParser.Type.JSON)), List.of(Type.LON), number, IndexDef.DbType.JSON,
               new ProjectionSortedSpec(List.of(0)))), writer);
  }

  private static void index(final XmlResourceSession session, final XmlNodeTrx writer, final int number) {
    writer.moveToDocumentRoot();
    session.getWtxIndexController(writer.getRevisionNumber())
           .createIndexes(Set.of(IndexDefs.createProjectionIdxDef(path("/r/e", PathParser.Type.XML),
               List.of(path("/r/e/a", PathParser.Type.XML)), List.of(Type.LON), number, IndexDef.DbType.XML,
               new ProjectionSortedSpec(List.of(0)))), writer);
  }

  private static Path<QNm> path(final String path, final PathParser.Type type) {
    return Path.parse(path, type);
  }
}
