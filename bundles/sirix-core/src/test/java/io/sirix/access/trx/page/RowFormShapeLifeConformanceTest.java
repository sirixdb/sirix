/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.page.ForcedForms;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.page.row.ShapeTable;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-267 for the shapes that the writer adds itself: the pages of a revision name shapes of its table, and a shape
 * of a transaction that was not committed is in no table and holds no number.
 */
@Verifies("FMT-267")
@Isolated
final class RowFormShapeLifeConformanceTest {

  private static final String RESOURCE = "resource";
  private static final int OBJECTS = 2_500;

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void create() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    open();
    session.close();
  }

  private void open() {
    database = Databases.openJsonDatabase(directory.resolve("db"));
    if (!database.existsResource(RESOURCE)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
    }
    session = database.beginResourceSession(RESOURCE);
  }

  private void reopen() {
    session.close();
    database.close();
    Databases.clearGlobalCaches();
    open();
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
    Databases.clearGlobalCaches();
  }

  /** Objects with {@code fields} fields, so that the shapes of a call can be told from those of another. */
  private static String objects(final int fields) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < OBJECTS; i++) {
      json.append(i == 0
          ? "{"
          : ",{");
      for (int field = 0; field < fields; field++) {
        json.append(field == 0
            ? ""
            : ",").append("\"f").append(field).append("\":").append(i % 97 + field);
      }
      json.append('}');
    }
    return json.append(']').toString();
  }

  private static void insert(final JsonNodeTrx writer, final int fields) {
    writer.moveToDocumentRoot();
    if (!writer.hasFirstChild()) {
      writer.insertArrayAsFirstChild();
    } else {
      writer.moveToFirstChild();
    }
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(objects(fields)), JsonNodeTrx.Commit.NO);
  }

  private List<Shape> shapes(final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      final ShapeTable table = reader.shapes();
      return ShapeFixture.shapes(table);
    }
  }

  /** Whether a table has the shape of an object with so many fields. */
  private static boolean hasObject(final List<Shape> shapes, final int fields) {
    return shapes.stream().anyMatch(shape -> shape.entries().size() == fields + 1
        && shape.entries().getFirst().kind() == 24);
  }

  private String read(final int revision) throws IOException {
    try (final StringWriter out = new StringWriter()) {
      new JsonSerializer.Builder(session, out).revisions(new int[] {revision}).build().call();
      return out.toString();
    }
  }

  /** Every node of a revision is read, so every shape number of its pages is looked up. */
  private long nodes(final int revision) {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      long nodes = 0;
      for (long key = 0; key <= reader.getMaxNodeKey(); key++) {
        if (reader.moveTo(key)) {
          nodes++;
        }
      }
      return nodes;
    }
  }

  private void insertAndCommit(final int fields) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      insert(writer, fields);
      writer.commit();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRollbackLeavesNoShapeOfTheTransaction(final boolean flushed) throws IOException {
    reopen();
    insertAndCommit(3);
    final List<Shape> first = shapes(1);
    assertTrue(hasObject(first, 3));
    final String document = read(1);
    try (final JsonNodeTrx writer = flushed
        ? session.beginNodeTrx(3_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)
        : session.beginNodeTrx()) {
      insert(writer, 7);
      if (flushed) {
        assertTrue(writer.getStorageEngineWriter().shapeAppender().hasNewShapes(), "no flush added a shape");
      }
      writer.rollback();
      insert(writer, 5);
      writer.commit();
    }
    for (int opened = 0; opened < 2; opened++) {
      final List<Shape> second = shapes(2);
      assertEquals(first, shapes(1));
      assertEquals(first, second.subList(0, first.size()));
      assertTrue(hasObject(second, 5));
      assertFalse(hasObject(second, 7));
      assertEquals(document, read(1));
      assertEquals(nodes(1) + OBJECTS * 6L + 1, nodes(2));
      reopen();
    }
  }

  /** A commit fails at its first row page, in the middle, and at a late one. */
  @ParameterizedTest
  @ValueSource(ints = {0, 9, 18})
  void aFailedCommitLeavesNoShapeOfTheTransaction(final int failing) throws IOException {
    reopen();
    insertAndCommit(3);
    final List<Shape> first = shapes(1);
    final String document = read(1);
    final AtomicInteger images = new AtomicInteger();
    final JsonNodeTrx writer = session.beginNodeTrx();
    insert(writer, 7);
    try (final ForcedForms _ = ForcedForms.on(new ForcedForms.Choice() {
      @Override
      public boolean takesRows(final long pageKey, final int revision) {
        return true;
      }

      @Override
      public byte[] image(final long pageKey, final int revision, final byte[] image, final ShapeTable shapes) {
        if (images.getAndIncrement() == failing) {
          throw new IllegalStateException("the test ends the commit");
        }
        return image;
      }
    })) {
      assertThrows(RuntimeException.class, writer::commit);
    }
    assertEquals(failing + 1, images.get());
    try {
      writer.rollback();
    } finally {
      writer.close();
    }
    assertEquals(first, shapes(1));
    insertAndCommit(5);
    for (int opened = 0; opened < 2; opened++) {
      final List<Shape> second = shapes(2);
      assertEquals(first, second.subList(0, first.size()));
      assertTrue(hasObject(second, 5));
      assertFalse(hasObject(second, 7));
      assertEquals(document, read(1));
      assertEquals(nodes(1) + OBJECTS * 6L + 1, nodes(2));
      reopen();
    }
  }

  @Test
  void aTruncationCutsTheShapesOfTheDroppedRevisions() throws IOException {
    reopen();
    insertAndCommit(3);
    insertAndCommit(7);
    assertTrue(hasObject(shapes(2), 7));
    final List<Shape> first = shapes(1);
    final String document = read(1);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(1);
    }
    insertAndCommit(5);
    for (int opened = 0; opened < 2; opened++) {
      final List<Shape> second = shapes(2);
      assertEquals(first, second.subList(0, first.size()));
      assertTrue(hasObject(second, 5));
      assertFalse(hasObject(second, 7));
      assertEquals(document, read(1));
      assertEquals(nodes(1) + OBJECTS * 6L + 1, nodes(2));
      reopen();
    }
  }

  /** The pages of the newest revision stay in the file, so a revert carries its table on (FMT-267). */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aRevertAddsToTheTableOfTheNewestRevision(final VersioningType versioning) throws IOException {
    database.createResource(ResourceConfiguration.newBuilder("other").versioningApproach(versioning).build());
    session = database.beginResourceSession("other");
    insertAndCommit(3);
    insertAndCommit(7);
    final String document = read(1);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.revertTo(1);
      insert(writer, 5);
      writer.commit();
    }
    final List<Shape> second = shapes(2);
    final List<Shape> third = shapes(3);
    assertEquals(second, third.subList(0, second.size()));
    assertTrue(hasObject(third, 7) && hasObject(third, 5));
    assertEquals(document, read(1));
    assertEquals(nodes(1) + OBJECTS * 6L + 1, nodes(3));
  }
}
