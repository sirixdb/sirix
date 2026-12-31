/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.page.PageReference;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.page.row.ShapeTable;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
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
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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
  /** Half of a surrogate pair, which no store can hold. */
  private static final String HALF = "\uD800";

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
    open(RESOURCE);
  }

  private void open(final String resource) {
    database = Databases.openJsonDatabase(directory.resolve("db"));
    if (!database.existsResource(resource)) {
      database.createResource(ResourceConfiguration.newBuilder(resource).build());
    }
    session = database.beginResourceSession(resource);
  }

  private void reopen() {
    reopen(RESOURCE);
  }

  private void reopen(final String resource) {
    session.close();
    database.close();
    Databases.clearGlobalCaches();
    open(resource);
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

  /** The table that the process has in memory: without a reader it cannot get one from the file. */
  private @Nullable ShapeTable tableInMemory(final PageReference head) {
    final InternalResourceSession<?, ?> internal = (InternalResourceSession<?, ?>) session;
    try {
      return internal.getShapes().table(head, null, session.getResourceConfig());
    } catch (final SirixIOException _) {
      return null;
    }
  }

  private PageReference tableOf(final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      assertFalse(ShapeFixture.shapes(reader.shapes()).isEmpty());
      return requireNonNull(reader.getActualRevisionRootPage().getShapeTableReference());
    }
  }

  /**
   * FMT-267: with the pages that are cut off a process forgets the tables that it has in memory. The next writer reads that
   * of the newest revision again, so the test asks for an older one.
   */
  @Test
  void aProcessForgetsTheTablesOfWhatIsCutOff() {
    final PageReference head;
    FaultInjectingStorage.install(directory);
    try {
      reopen();
      insertAndCommit(3);
      head = tableOf(1);
      assertNotNull(tableInMemory(head));
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        insert(writer, 7);
        FaultInjectingStorage.lastWriter().injectAt(FaultInjectingWriter.Point.BEFORE_WRITE, 2);
        assertThrows(FaultInjectingWriter.SimulatedCrashException.class, writer::commit);
        // The writer after it would forget them as well.
        FaultInjectingStorage.failNextWriterCreation();
        assertThrows(RuntimeException.class, writer::rollback);
      }
      assertNull(tableInMemory(head), "after a commit that failed");
    } finally {
      FaultInjectingStorage.uninstall();
    }
    reopen();
    insertAndCommit(5);
    insertAndCommit(6);
    tableOf(1);
    assertNotNull(tableInMemory(head));
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(2);
      assertNull(tableInMemory(head), "after a truncation");
    }
    tableOf(1);
    assertNotNull(tableInMemory(head));
    ((InternalResourceSession<?, ?>) session).requireCommitRecovery();
    try (final JsonNodeTrx _ = session.beginNodeTrx()) {
      assertNull(tableInMemory(head), "after a recovery");
    }
  }

  /** A shape that is added after the end would be in no revision. */
  @Test
  void aClosedWriterTakesNoShapes() {
    reopen();
    insertAndCommit(3);
    final JsonNodeTrx writer = session.beginNodeTrx();
    final StorageEngineWriter engine = writer.getStorageEngineWriter();
    writer.close();
    assertThrows(AssertionError.class, engine::shapeAppender);
  }

  /**
   * A refused call over a page of rows is no mutation: with an automatic commit after each one it saves nothing of
   * what came before it, counts nothing, and adds no shape. The changes before it can still be dropped or stored.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("TXN-921")
  void aRefusedCallOverRowsSavesNothingAndCountsNothing(final VersioningType versioning) throws IOException {
    session.close();
    final String resource = "refused-" + versioning;
    database.createResource(ResourceConfiguration.newBuilder(resource).versioningApproach(versioning).build());
    session = database.beginResourceSession(resource);
    insertAndCommit(3);
    final List<Shape> shapes = shapes(1);
    assertTrue(hasObject(shapes, 3), "the document is not in rows");
    final String document = read(1);
    final List<Consumer<JsonNodeTrx>> refused = List.of(
        writer -> writer.insertObjectRecordAsLeftSibling(HALF, new NumberValue(1)),
        writer -> writer.insertObjectRecordAsRightSibling("new", new StringValue(HALF)),
        writer -> writer.replaceObjectRecordValue(new StringValue(HALF)),
        writer -> writer.setObjectKeyName(HALF));
    try (final JsonNodeTrx writer = session.beginNodeTrx(1)) {
      for (final boolean stored : new boolean[] {false, true}) {
        writer.moveToDocumentRoot();
        while (writer.getKind() != NodeKind.OBJECT_NAMED_NUMBER) {
          assertTrue(writer.moveToFirstChild());
        }
        writer.setNumberValue(4_711);
        final long node = writer.getNodeKey();
        final long nodes = writer.getMaxNodeKey();
        final long sequence = writer.getMutationSequence();
        for (final Consumer<JsonNodeTrx> call : refused) {
          assertThrows(SirixUsageException.class, () -> call.accept(writer));
          assertEquals(1, session.getMostRecentRevisionNumber(), "a refusal saved the change before it");
          assertEquals(sequence, writer.getMutationSequence(), "a refusal is not a mutation");
          assertEquals(node, writer.getNodeKey(), "the cursor");
          assertEquals(nodes, writer.getMaxNodeKey(), "records");
          assertFalse(writer.getStorageEngineWriter().shapeAppender().hasNewShapes(), "a refusal added a shape");
        }
        if (stored) {
          writer.commit();
        } else {
          writer.rollback();
          assertEquals(1, session.getMostRecentRevisionNumber());
        }
      }
    }
    assertEquals(shapes, shapes(1));
    assertEquals(document, read(1));
    assertEquals(document.replaceFirst("\"f0\":0", "\"f0\":4711"), read(2));
    assertEquals(nodes(1), nodes(2));
  }

  /**
   * A commit that adds shapes fails at each of its durability barriers, so that nobody knows whether it is stored. After
   * the reopen its revision is there with all of its shapes or it is not there with any, and the shapes of the commit
   * after it, whose table may lie where the other one was, are those of its own pages.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("TXN-705")
  void theShapesOfACommitWithAnUnknownOutcomeStayOrGoWithIt(final VersioningType versioning) throws IOException {
    final Set<CommitOutcome> seen = EnumSet.noneOf(CommitOutcome.class);
    try (final ForceFaults faults = ForceFaults.install(directory.toRealPath())) {
      reopen();
      openAnother("reference-" + versioning, versioning);
      insertAndCommit(3);
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        insert(writer, 7);
        faults.arm(0, Loss.KEPT);
        writer.commit();
      }
      final int barriers = faults.barriers();
      final List<Integer> atClose = faults.closeBarriers();
      assertTrue(barriers > atClose.size(), "a commit has a durability barrier");
      for (int barrier = 1; barrier <= barriers; barrier++) {
        if (atClose.contains(barrier)) {
          continue;
        }
        for (final Loss loss : Loss.values()) {
          openAnother("failed-" + versioning + barrier + loss, versioning);
          seen.add(failAt(barrier, loss, faults));
        }
      }
    }
    assertEquals(EnumSet.of(CommitOutcome.COMMITTED, CommitOutcome.NOT_COMMITTED), seen);
  }

  private void openAnother(final String resource, final VersioningType versioning) {
    session.close();
    database.createResource(ResourceConfiguration.newBuilder(resource).versioningApproach(versioning).build());
    session = database.beginResourceSession(resource);
  }

  private CommitOutcome failAt(final int barrier, final Loss loss, final ForceFaults faults) throws IOException {
    insertAndCommit(3);
    final List<Shape> first = shapes(1);
    final String document = read(1);
    final CommitOutcomeUnknownException unknown;
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      insert(writer, 7);
      faults.arm(barrier, loss);
      unknown = assertThrows(CommitOutcomeUnknownException.class, writer::commit);
    }
    faults.arm(0, Loss.KEPT);
    final String resource = session.getResourceConfig().getName();
    reopen(resource);
    insertAndCommit(5);
    final CommitOutcome outcome = session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp());
    final boolean stored = outcome == CommitOutcome.COMMITTED;
    final int newest = session.getMostRecentRevisionNumber();
    assertEquals(stored
        ? 3
        : 2, newest);
    for (int opened = 0; opened < 2; opened++) {
      final String where = "barrier " + barrier + ", " + loss + ", opened " + opened;
      assertEquals(first, shapes(1), where);
      assertEquals(document, read(1), where);
      final List<Shape> last = shapes(newest);
      assertEquals(first, last.subList(0, first.size()), where);
      assertTrue(hasObject(last, 5), where);
      assertEquals(stored, hasObject(last, 7), where);
      if (stored) {
        assertEquals(shapes(2), last.subList(0, shapes(2).size()), where);
        assertEquals(nodes(1) + OBJECTS * 8L + 1, nodes(2), where);
      }
      assertEquals(nodes(newest - 1) + OBJECTS * 6L + 1, nodes(newest), where);
      reopen(resource);
    }
    return outcome;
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
