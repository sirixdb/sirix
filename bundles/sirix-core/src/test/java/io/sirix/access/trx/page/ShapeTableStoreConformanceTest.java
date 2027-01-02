/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.backup.BackupManager;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.RowRecordFixture;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.page.row.ShapeTable;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-267 in a store: each revision has the shapes that a list outside the store says it has. */
@Verifies("FMT-266")
@Verifies("FMT-267")
final class ShapeTableStoreConformanceTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  private ForcedForms forms;

  /** The shapes here are those of the test. */
  @BeforeEach
  void keepThePagesSlotted() {
    forms = ForcedForms.slotted();
  }

  @AfterEach
  void letTheWriterChoose() {
    forms.close();
  }

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  private Database<JsonResourceSession> create(final VersioningType versioning, final StorageType storage) {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("db")));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("db"));
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .storageType(storage)
                                                 .versioningApproach(versioning)
                                                 .build());
    return database;
  }

  private Database<JsonResourceSession> reopen() {
    Databases.clearGlobalCaches();
    return Databases.openJsonDatabase(directory.resolve("db"));
  }

  private static List<Shape> shapes(final JsonResourceSession session, final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      final ShapeTable table = reader.shapes();
      assertSame(table, reader.shapes());
      return ShapeFixture.shapes(table);
    }
  }

  private static @Nullable PageReference head(final JsonResourceSession session,
      final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      return reader.getActualRevisionRootPage().getShapeTableReference();
    }
  }

  private static void change(final JsonNodeTrx writer, final int value) {
    writer.moveToDocumentRoot();
    if (writer.hasFirstChild()) {
      writer.moveToFirstChild();
    } else {
      writer.insertObjectAsFirstChild();
    }
    writer.insertObjectRecordAsFirstChild("m" + value, new StringValue("v" + value));
  }

  private static void add(final JsonNodeTrx writer, final List<Shape> shapes, final int name) {
    final ShapeAppender appender = writer.getStorageEngineWriter().shapeAppender();
    final Shape shape = ShapeFixture.named(name);
    final int known = shapes.indexOf(shape);
    assertEquals(known < 0
        ? shapes.size()
        : known, ShapeFixture.add(appender, shape));
    if (known < 0) {
      shapes.add(shape);
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void everyRevisionHasTheShapesOfTheModel(final VersioningType versioning) {
    for (final long seed : new long[] {1, 2, 3}) {
      final Random random = new Random(seed);
      final String what = versioning + ", seed " + seed;
      // Element 0 stands for the revision that creating the resource makes.
      final List<List<Shape>> model = new ArrayList<>();
      model.add(List.of());
      Database<JsonResourceSession> database = create(versioning, StorageType.FILE_CHANNEL);
      try {
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        for (int step = 0; step < 40; step++) {
          final int action = random.nextInt(10);
          if (action == 0) {
            session.close();
            database.close();
            database = reopen();
            session = database.beginResourceSession(RESOURCE);
          } else if (action == 1 && model.size() > 2) {
            final int kept = 1 + random.nextInt(model.size() - 1);
            try (final JsonNodeTrx writer = session.beginNodeTrx()) {
              writer.truncateTo(kept);
            }
            model.subList(kept + 1, model.size()).clear();
          } else {
            try (final JsonNodeTrx writer = session.beginNodeTrx()) {
              final List<Shape> shapes = new ArrayList<>(model.getLast());
              if (action == 2 && model.size() > 2) {
                writer.revertTo(1 + random.nextInt(model.size() - 1));
              }
              change(writer, step * 1_000 + (int) seed);
              for (int i = random.nextInt(4); i > 0; i--) {
                add(writer, shapes, random.nextInt(60));
              }
              if (random.nextInt(5) == 0) {
                writer.rollback();
              } else {
                writer.commit();
                model.add(List.copyOf(shapes));
              }
            }
          }
          assertEquals(model.size() - 1, session.getMostRecentRevisionNumber(), what);
          for (int revision = 1; revision < model.size(); revision++) {
            assertEquals(model.get(revision), shapes(session, revision), what + ", step " + step + ", revision "
                + revision);
          }
        }
        session.close();
      } finally {
        database.close();
        Databases.removeDatabase(directory.resolve("db"));
      }
    }
  }

  @Test
  void aCommitWithoutANewShapeNamesTheSamePageAndOneWithoutAnyShapeNone() {
    try (final Database<JsonResourceSession> database = create(VersioningType.SLIDING_SNAPSHOT,
        StorageType.FILE_CHANNEL); final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      change(writer, 1);
      writer.commit();
      assertNull(head(session, 1));
      change(writer, 2);
      assertEquals(0, ShapeFixture.add(writer.getStorageEngineWriter().shapeAppender(), ShapeFixture.named(5)));
      assertEquals(List.of(ShapeFixture.named(5)), ShapeFixture.shapes(writer.getStorageEngineReader().shapes()));
      assertEquals(List.of(), shapes(session, 1), "nobody else sees it");
      writer.commit();
      final PageReference stored = head(session, 2);
      assertNotNull(stored);
      change(writer, 3);
      assertEquals(0, ShapeFixture.add(writer.getStorageEngineWriter().shapeAppender(), ShapeFixture.named(5)));
      writer.commit();
      change(writer, 4);
      writer.commit();
      for (final int revision : new int[] {3, 4}) {
        final PageReference same = head(session, revision);
        assertNotNull(same);
        assertEquals(stored.getKey(), same.getKey());
        assertEquals(stored.getHashAsLong(), same.getHashAsLong());
      }
    }
  }

  /** FMT-265: a store that is loaded with a page per commit learns its shapes too. */
  @Test
  void theAccountsOfTheShapesOutliveATransactionAndNotAReopening() {
    final KeyValueLeafPage page = new KeyValueLeafPage(0, IndexType.DOCUMENT,
        ResourceConfiguration.newBuilder(RESOURCE).build(), 1, null, null);
    page.setSlotWithNodeKind(MemorySegment.ofArray(RowRecordFixture.removed(3).image(0)), 3, 0);
    // The shape of one removed marker takes 2 bytes, and each page saves 1.
    try (final Database<JsonResourceSession> database = create(VersioningType.FULL, StorageType.FILE_CHANNEL);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertFalse(asks(session, page, false));
      assertTrue(asks(session, page, true), "the second page pays the rest");
      assertTrue(asks(session, page, false), "nobody stored the shape, and it stays paid");
    }
    try (final Database<JsonResourceSession> database = reopen();
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertFalse(asks(session, page, true));
    }
    page.close();
  }

  private static boolean asks(final JsonResourceSession session, final KeyValueLeafPage page,
      final boolean rollback) {
    final RowPageEncoder encoder = RowPageEncoder.current();
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      change(writer, 1);
      assertNull(encoder.encode(page.getSlottedPage(), 0));
      final boolean pays = encoder.paysForShapes(writer.getStorageEngineWriter().shapeAppender(), 1);
      if (rollback) {
        writer.rollback();
      } else {
        writer.commit();
      }
      return pays;
    }
  }

  @Test
  void aRevertCarriesOnTheShapesOfTheNewestRevision() {
    try (final Database<JsonResourceSession> database = create(VersioningType.DIFFERENTIAL,
        StorageType.FILE_CHANNEL); final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      final List<Shape> shapes = new ArrayList<>();
      for (int revision = 1; revision <= 3; revision++) {
        change(writer, revision);
        add(writer, shapes, revision);
        writer.commit();
      }
      writer.revertTo(1).commit();
      assertEquals(shapes, shapes(session, 4), "a revert loses no number");
      writer.revertTo(2);
      add(writer, shapes, 9);
      writer.commit();
      assertEquals(shapes, shapes(session, 5));
      assertEquals(ShapeFixture.named(9), shapes(session, 5).get(3), "the new shape follows the newest ones");
      assertEquals(1, shapes(session, 1).size());
    }
  }

  /** The place of a table says nothing about it: after a truncation another one can be stored there. */
  @Test
  void aTableInThePlaceOfADroppedOneIsNotTakenForIt() {
    try (final Database<JsonResourceSession> database = create(VersioningType.FULL, StorageType.FILE_CHANNEL);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        change(writer, 1);
        writer.commit();
      }
      final long[] places = new long[2];
      for (int round = 0; round < 2; round++) {
        final List<Shape> shapes = new ArrayList<>();
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          change(writer, 2);
          add(writer, shapes, 1 + round);
          writer.commit();
        }
        assertEquals(shapes, shapes(session, 2));
        final PageReference head = head(session, 2);
        assertNotNull(head);
        places[round] = head.getKey();
        if (round == 0) {
          try (final JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.truncateTo(1);
          }
        }
      }
      assertEquals(places[0], places[1], "the second table has another place, so this shows nothing");
    }
  }

  /** One table serves both readers while a third transaction adds to it. */
  @Test
  void readersOfTwoRevisionsAndAWriterDoNotDisturbEachOther() {
    try (final Database<JsonResourceSession> database = create(VersioningType.INCREMENTAL,
        StorageType.FILE_CHANNEL); final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      final List<Shape> shapes = new ArrayList<>();
      for (int revision = 1; revision <= 2; revision++) {
        change(writer, revision);
        for (int i = 0; i < 20; i++) {
          add(writer, shapes, 100 * revision + i);
        }
        writer.commit();
      }
      try (final JsonNodeReadOnlyTrx old = session.beginNodeReadOnlyTrx(1);
          final JsonNodeReadOnlyTrx recent = session.beginNodeReadOnlyTrx(2)) {
        final ShapeTable first = old.getStorageEngineReader().shapes();
        final ShapeTable second = recent.getStorageEngineReader().shapes();
        assertSame(first.entries(), second.entries(), "the shapes are in memory once");
        for (int i = 0; i < 500; i++) {
          add(writer, shapes, 1_000 + i);
          assertEquals(20, first.size());
          assertEquals(40, second.size());
        }
        writer.commit();
        assertEquals(shapes.subList(0, 20), ShapeFixture.shapes(first));
        assertEquals(shapes.subList(0, 40), ShapeFixture.shapes(second));
        assertThrows(IndexOutOfBoundsException.class, () -> second.records(40));
      }
      assertEquals(shapes, shapes(session, 3));
    }
  }

  @Test
  void aDamagedTableIsAnErrorForItsReadersAndNotForOthers() throws IOException {
    final List<Shape> shapes = new ArrayList<>();
    final long damagedAt;
    try (final Database<JsonResourceSession> database = create(VersioningType.FULL, StorageType.FILE_CHANNEL);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      change(writer, 1);
      writer.commit();
      change(writer, 2);
      add(writer, shapes, 1);
      writer.commit();
      final PageReference head = head(session, 2);
      assertNotNull(head);
      damagedAt = head.getKey();
    }
    final Path data = directory.resolve("db").resolve("resources").resolve(RESOURCE).resolve("data")
                               .resolve("sirix.data");
    // The page is stored behind its length; the damage is in its first bytes.
    flip(data, damagedAt + 6);
    try (final Database<JsonResourceSession> database = reopen();
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(List.of(), shapes(session, 1));
      for (int attempt = 0; attempt < 2; attempt++) {
        final String message = String.valueOf(
            assertThrows(SirixIOException.class, () -> shapes(session, 2)).getMessage());
        assertTrue(message.startsWith("The shape table at " + damagedAt + " of resource resource cannot be read: "),
            message);
      }
      // What does not ask for a shape is not touched.
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(2)) {
        assertTrue(reader.moveToFirstChild());
        assertEquals(2, reader.getChildCount());
      }
      // The failure is not kept: once the byte is right again, so is the answer.
      flip(data, damagedAt + 6);
      assertEquals(shapes, shapes(session, 2));
    }
  }

  /** Three revisions: without a shape, with ten, and with one more behind the segment of the ten. */
  private List<List<Shape>> twoSegments() {
    final List<List<Shape>> shapes = new ArrayList<>(List.of(List.of()));
    try (final Database<JsonResourceSession> database = create(VersioningType.SLIDING_SNAPSHOT,
        StorageType.FILE_CHANNEL);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      final List<Shape> all = new ArrayList<>();
      for (int revision = 1; revision <= 3; revision++) {
        change(writer, revision);
        for (int shape = 0; shape < (revision == 2
            ? 10
            : (revision - 1) >> 1); shape++) {
          add(writer, all, all.size() + 1);
        }
        writer.commit();
        shapes.add(List.copyOf(all));
      }
    }
    assertEquals(List.of(0, 0, 10, 11), shapes.stream().map(List::size).toList());
    return shapes;
  }

  @Test
  void aDamagedOlderSegmentIsAnErrorForEveryRevisionThatNamesIt() throws IOException {
    final List<List<Shape>> shapes = twoSegments();
    final long damagedAt;
    try (final Database<JsonResourceSession> database = reopen();
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      final PageReference head = head(session, 2);
      assertNotNull(head);
      damagedAt = head.getKey();
    }
    final Path data = directory.resolve("db").resolve("resources").resolve(RESOURCE).resolve("data")
                               .resolve("sirix.data");
    flip(data, damagedAt + 6);
    try (final Database<JsonResourceSession> database = reopen();
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int attempt = 0; attempt < 2; attempt++) {
        for (final int revision : new int[] {3, 2}) {
          final String message = String.valueOf(
              assertThrows(SirixIOException.class, () -> shapes(session, revision)).getMessage());
          assertTrue(message.startsWith("The shape table at ") && message.contains(" at key " + damagedAt + " "), message);
        }
      }
      assertEquals(List.of(), shapes(session, 1));
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(3)) {
        assertTrue(reader.moveToFirstChild());
        assertEquals(3, reader.getChildCount());
      }
      flip(data, damagedAt + 6);
      assertEquals(shapes.get(3), shapes(session, 3));
      assertEquals(shapes.get(2), shapes(session, 2));
    }
  }

  @Test
  @Verifies("FMT-270")
  void aBackupAndWhatIsRestoredFromItHaveTheShapesOfEveryRevision() {
    final List<List<Shape>> shapes = twoSegments();
    Databases.clearGlobalCaches();
    BackupManager.backupDatabase(directory.resolve("db"), directory.resolve("backup"));
    BackupManager.restoreDatabase(directory.resolve("backup"), directory.resolve("restored"));
    // What is read below does not come from the first store.
    Databases.removeDatabase(directory.resolve("db"));
    for (final String copy : new String[] {"backup", "restored"}) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve(copy));
          final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        for (int revision = 1; revision <= 3; revision++) {
          assertEquals(shapes.get(revision), shapes(session, revision), copy);
        }
      }
    }
  }

  private static void flip(final Path file, final long offset) throws IOException {
    try (final RandomAccessFile data = new RandomAccessFile(file.toFile(), "rw")) {
      data.seek(offset);
      final int octet = data.read();
      data.seek(offset);
      data.write(octet ^ 0x55);
    }
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void theTableIsReadFromEachStorage(final StorageType storage) {
    final List<Shape> shapes = new ArrayList<>();
    try (final Database<JsonResourceSession> database = create(VersioningType.FULL, storage);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      for (int revision = 1; revision <= 3; revision++) {
        change(writer, revision);
        for (int i = 0; i < 700; i++) {
          add(writer, shapes, 1_000 * revision + i);
        }
        writer.commit();
      }
    }
    try (final Database<JsonResourceSession> database = reopen();
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= 3; revision++) {
        assertEquals(shapes.subList(0, 700 * revision), shapes(session, revision));
      }
    }
  }

  /** FMT-271: the revision root has the slot only where a shape was added. */
  @Test
  void aResourceWithoutShapesHasTheRevisionRootOfToday() {
    try (final Database<JsonResourceSession> database = create(VersioningType.SLIDING_SNAPSHOT,
        StorageType.FILE_CHANNEL); final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      for (int revision = 1; revision <= 5; revision++) {
        change(writer, revision);
        writer.commit();
      }
      writer.revertTo(2).commit();
      for (int revision = 1; revision <= 6; revision++) {
        try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
          final RevisionRootPage root = reader.getActualRevisionRootPage();
          final int references = root.getReferencesCount();
          assertSame(ShapeTable.EMPTY, reader.shapes());
          assertNull(root.getShapeTableReference());
          assertEquals(references, root.getReferencesCount(), "asking gives the page no slot");
        }
      }
    }
  }
}
