/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.io.fault.FaultInjectingWriter.SimulatedCrashException;
import io.sirix.page.ForcedForms;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A commit whose first, second, third or any later page write fails has committed nothing. After a
 * rollback the same transaction goes on: its next changes and its next commit are as if the failed
 * commit had never been tried.
 */
@Verifies("TXN-305")
final class FailedPageWriteRetryTest {

  private static final String RESOURCE = "r";

  /** More than two record pages. */
  private static final int NODES = 2_500;

  @TempDir
  Path directory;

  @BeforeEach
  void install() {
    FaultInjectingStorage.install(directory);
  }

  @AfterEach
  void uninstall() {
    FaultInjectingStorage.uninstall();
  }

  private static ResourceConfiguration resource(final VersioningType versioning) {
    return ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).storeNodeHistory(true).build();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("a JSON transaction goes on after each page write of a commit has failed")
  void jsonTransactionGoesOn(final VersioningType versioning) {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(resource(versioning));
      final List<Integer> model = new ArrayList<>();
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertArrayAsFirstChild();
        for (int i = 0; i < NODES; i++) {
          prepend(wtx, model, i);
        }
        wtx.commit();

        int failures = 0;
        boolean failed = true;
        for (int write = 1; failed; write++) {
          failed = false;
          for (final Point point : List.of(Point.BEFORE_WRITE, Point.AFTER_WRITE)) {
            final int before = session.getMostRecentRevisionNumber();
            final List<Integer> lost = new ArrayList<>(model);
            changeAll(wtx, lost, -write);
            if (!commitFails(wtx::commit, point, write)) {
              model.clear();
              model.addAll(lost);
              continue;
            }
            failed = true;
            failures++;
            assertEquals(before, session.getMostRecentRevisionNumber());
            wtx.rollback();

            changeAll(wtx, model, write);
            wtx.commit();
            assertEquals(before + 1, session.getMostRecentRevisionNumber());
            assertEquals(model, values(session, before + 1), point + " " + write);
          }
        }
        assertTrue(failures >= 6, "a commit of so few page writes shows nothing: " + failures);
      }
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals(model, values(session, session.getMostRecentRevisionNumber()));
      }
    }
  }

  /** The pages that the first attempt wrote are not prepared again, and nobody holds their memory. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("a commit repeated without a rollback stores the same changes and keeps no page in memory")
  void theSameCommitSucceedsTheSecondTime(final VersioningType versioning) {
    final Path path = directory.resolve("repeated");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    Databases.clearGlobalCaches();
    final long framesBefore = HeldFrames.bytes();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(resource(versioning));
      final List<Integer> model = new ArrayList<>();
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertArrayAsFirstChild();
        for (int i = 0; i < NODES; i++) {
          prepend(wtx, model, i);
        }
        wtx.commit();

        int failures = 0;
        boolean failed = true;
        for (int write = 1; failed; write++) {
          failed = false;
          for (final Point point : List.of(Point.BEFORE_WRITE, Point.AFTER_WRITE)) {
            final int before = session.getMostRecentRevisionNumber();
            changeAll(wtx, model, write);
            if (commitFails(wtx::commit, point, write)) {
              failed = true;
              failures++;
              assertEquals(before, session.getMostRecentRevisionNumber());
              wtx.commit();
            }
            assertEquals(before + 1, session.getMostRecentRevisionNumber());
            assertEquals(model, values(session, before + 1), point + " " + write);
          }
        }
        assertTrue(failures >= 6, "a commit of so few page writes shows nothing: " + failures);
      }
      Databases.clearGlobalCaches();
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals(model, values(session, session.getMostRecentRevisionNumber()));
      }
    }
    Databases.clearGlobalCaches();
    assertEquals(framesBefore, HeldFrames.bytes(), "page frames that nobody returns");
  }

  /**
   * Row pages and the shape tables they name (FMT-265, FMT-266): each commit brings a name and a shape that
   * the resource does not have, so the pages that the first attempt wrote depend on tables and names of
   * which the second attempt writes the rest.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("a commit of row pages with new shapes, repeated without a rollback, stores the same records")
  void theSameCommitOfRowPagesSucceedsTheSecondTime(final VersioningType versioning) {
    final Path path = directory.resolve("rows");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    Databases.clearGlobalCaches();
    final long framesBefore = HeldFrames.bytes();
    final long rowPagesBefore = ForcedForms.rowPages();
    final List<String> model = new ArrayList<>();
    try (ForcedForms _ = ForcedForms.rows();
        Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(resource(versioning));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertArrayAsFirstChild();
        for (int i = 0; i < NODES / 3; i++) {
          append(wtx, model, "{\"a\":" + i + ",\"b\":\"t" + i % 7 + "\"}");
        }
        wtx.commit();

        int failures = 0;
        boolean failed = true;
        for (int write = 1; failed; write++) {
          failed = false;
          for (final Point point : List.of(Point.BEFORE_WRITE, Point.AFTER_WRITE)) {
            final int before = session.getMostRecentRevisionNumber();
            append(wtx, model, "{\"a\":" + write + ",\"new" + before + "\":\"" + point + "\"}");
            wtx.moveTo(1);
            wtx.moveToFirstChild();
            wtx.moveToFirstChild();
            wtx.setNumberValue(write);
            model.set(0, "{\"a\":" + write + ",\"b\":\"t0\"}");
            if (commitFails(wtx::commit, point, write)) {
              failed = true;
              failures++;
              assertEquals(before, session.getMostRecentRevisionNumber());
              wtx.commit();
            }
            assertEquals(before + 1, session.getMostRecentRevisionNumber());
            Databases.clearGlobalCaches();
            assertEquals(json(model), json(session, before + 1), point + " " + write);
          }
        }
        assertTrue(failures >= 6, "a commit of so few page writes shows nothing: " + failures);
      }
      Databases.clearGlobalCaches();
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals(json(model), json(session, session.getMostRecentRevisionNumber()));
      }
    }
    assertTrue(ForcedForms.rowPages() > rowPagesBefore, "no page took the row form");
    Databases.clearGlobalCaches();
    assertEquals(framesBefore, HeldFrames.bytes(), "page frames that nobody returns");
  }

  private static void append(final JsonNodeTrx wtx, final List<String> model, final String record) {
    wtx.moveTo(1);
    wtx.insertSubtreeAsLastChild(JsonShredder.createStringReader(record), JsonNodeTrx.Commit.NO);
    model.add(record);
  }

  private static String json(final List<String> records) {
    return "[" + String.join(",", records) + "]";
  }

  private static String json(final JsonResourceSession session, final int revision) {
    final StringWriter text = new StringWriter();
    new JsonSerializer.Builder(session, text, revision).build().call();
    return text.toString();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("an XML transaction goes on after each page write of a commit has failed")
  void xmlTransactionGoesOn(final VersioningType versioning) {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(resource(versioning));
      final List<String> model = new ArrayList<>();
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE);
          XmlNodeTrx wtx = session.beginNodeTrx()) {
        wtx.insertCommentAsFirstChild("0");
        model.add("0");
        for (int i = 1; i < NODES; i++) {
          prepend(wtx, model, "c" + i);
        }
        wtx.commit();

        int failures = 0;
        boolean failed = true;
        for (int write = 1; failed; write++) {
          failed = false;
          for (final Point point : List.of(Point.BEFORE_WRITE, Point.AFTER_WRITE)) {
            final int before = session.getMostRecentRevisionNumber();
            final List<String> lost = new ArrayList<>(model);
            changeAll(wtx, lost, "lost" + write);
            if (!commitFails(wtx::commit, point, write)) {
              model.clear();
              model.addAll(lost);
              continue;
            }
            failed = true;
            failures++;
            assertEquals(before, session.getMostRecentRevisionNumber());
            wtx.rollback();

            changeAll(wtx, model, "kept" + write + point);
            wtx.commit();
            assertEquals(before + 1, session.getMostRecentRevisionNumber());
            assertEquals(model, comments(session, before + 1), point + " " + write);
          }
        }
        assertTrue(failures >= 6, "a commit of so few page writes shows nothing: " + failures);
      }
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals(model, comments(session, session.getMostRecentRevisionNumber()));
      }
    }
  }

  private static boolean commitFails(final Runnable commit, final Point point, final int write) {
    final FaultInjectingWriter writer = FaultInjectingStorage.lastWriter();
    writer.injectAt(point, write);
    try {
      commit.run();
    } catch (final RuntimeException failure) {
      Throwable cause = failure;
      while (cause.getCause() != null) {
        cause = cause.getCause();
      }
      assertEquals(SimulatedCrashException.class, cause.getClass());
      return true;
    }
    writer.clear();
    return false;
  }

  private static void prepend(final JsonNodeTrx wtx, final List<Integer> model, final int value) {
    wtx.moveTo(1);
    wtx.insertNumberValueAsFirstChild(value);
    model.addFirst(value);
  }

  /** A new record, a changed one on the first page and one on the last. */
  private static void changeAll(final JsonNodeTrx wtx, final List<Integer> model, final int value) {
    prepend(wtx, model, value);
    wtx.moveTo(1);
    wtx.moveToLastChild();
    wtx.setNumberValue(value);
    model.set(model.size() - 1, value);
    wtx.moveTo(1);
    wtx.moveToFirstChild();
    wtx.moveToRightSibling();
    wtx.setNumberValue(value + 1);
    model.set(1, value + 1);
  }

  private static void prepend(final XmlNodeTrx wtx, final List<String> model, final String value) {
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    wtx.insertCommentAsLeftSibling(value);
    model.addFirst(value);
  }

  private static void changeAll(final XmlNodeTrx wtx, final List<String> model, final String value) {
    prepend(wtx, model, value);
    wtx.moveToDocumentRoot();
    wtx.moveToLastChild();
    wtx.setValue(value);
    model.set(model.size() - 1, value);
  }

  private static List<Integer> values(final JsonResourceSession session, final int revision) {
    final List<Integer> values = new ArrayList<>();
    try (JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      rtx.moveTo(1);
      for (boolean more = rtx.moveToFirstChild(); more; more = rtx.moveToRightSibling()) {
        values.add(rtx.getNumberValue().intValue());
      }
    }
    return values;
  }

  private static List<String> comments(final XmlResourceSession session, final int revision) {
    final List<String> values = new ArrayList<>();
    try (XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      rtx.moveToDocumentRoot();
      for (boolean more = rtx.moveToFirstChild(); more; more = rtx.moveToRightSibling()) {
        values.add(rtx.getValue());
      }
    }
    return values;
  }
}
