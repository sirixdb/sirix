/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.PageGuard;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.DeflateCompressor;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.row.RowPage;
import io.sirix.page.row.ShapeFixture;
import io.sirix.page.row.ShapeFixture.Shape;
import io.sirix.page.row.ShapeTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-265, <i>a spilled page</i>: one history is written with and without storage epochs. Each group of objects has
 * names of its own and fills several pages, so that its shape stands and falls with these pages. A part of the groups
 * gets names of their own after their pages were spilled, and has no row page in the end.
 */
@Verifies("FMT-265")
@Verifies("FMT-267")
@Isolated
final class SpilledRowPagesConformanceTest {

  private static final User USER = new User("twin", new UUID(0L, 1L));
  private static final int GROUPS = 24;
  private static final int OBJECTS_OF_A_GROUP = 700;
  /** Of so many groups in a row one keeps its row pages; in the others each object gets a name of its own. */
  private static final int KEPT = 4;

  @TempDir
  Path directory;

  @AfterEach
  void restore() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
    Databases.clearGlobalCaches();
  }

  /** What is left of a store. */
  private record Written(byte[] file, List<List<Shape>> shapes, List<List<String>> values) {
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aStoreIsTheSameWhetherPagesWereSpilledOrNot(final VersioningType versioning) throws IOException {
    final Path seed = seed(ResourceConfiguration.newBuilder("resource").versioningApproach(versioning), 0);
    final Written plain = write(seed, "plain", false);
    final Written spilled = write(seed, "spilled", true);
    assertEquals(plain.values(), spilled.values());
    assertEquals(plain.shapes(), spilled.shapes());
    if (versioning == VersioningType.FULL) {
      // The head of a page that a transaction reads back names another revision, in either form of the pages.
      assertEquals(plain.file().length, spilled.file().length);
    } else {
      assertArrayEquals(plain.file(), spilled.file());
    }
    for (int group = 1; group < GROUPS; group += KEPT) {
      assertFalse(hasGroup(plain.shapes().getFirst(), group), "group " + group + " has no row page");
      assertTrue(hasGroup(plain.shapes().getFirst(), group - 1 + KEPT - 1), "a group of row pages");
    }
  }

  /**
   * The table has room for the shapes that are stored, but not for those of the images that were replaced as well.
   */
  @Test
  void aShapeOfAReplacedImageTakesNoRoomInTheTable() throws IOException {
    final Path empty = seed("empty", ResourceConfiguration.newBuilder("resource"), 0);
    final int stored = write(empty, "stored", false).shapes().getLast().size();
    final Path seed = seed(ResourceConfiguration.newBuilder("resource"), ShapeTable.MAX_SHAPES - stored);
    final Written plain = write(seed, "plain", false);
    final Written spilled = write(seed, "spilled", true);
    assertEquals(ShapeTable.MAX_SHAPES, plain.shapes().getLast().size());
    assertEquals(plain.values(), spilled.values());
    assertEquals(plain.shapes().getFirst().size(), spilled.shapes().getFirst().size());
    assertArrayEquals(plain.file(), spilled.file());
  }

  /** The frames of all sizes that someone has. */
  private static long liveFrames() {
    final FrameSlotAllocator allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    long live = 0;
    for (int i = 0; i < FrameSlotAllocator.SIZE_CLASSES.length; i++) {
      live += allocator.liveSlotCount(i);
    }
    return live;
  }

  /**
   * Threads make the images then, so the numbers may differ, but not what has one. A spilled page is read back to be made again, and
   * nobody has it afterwards.
   */
  @Test
  void aStoreWithABytePipelineHasTheSameShapes() throws IOException {
    final Path seed = seed(ResourceConfiguration.newBuilder("resource")
                                                .byteHandlerPipeline(new ByteHandlerPipeline(new DeflateCompressor())),
        0);
    final Written plain = write(seed, "plain", false);
    Databases.clearGlobalCaches();
    final long frames = liveFrames();
    final Written spilled = write(seed, "spilled", true);
    Databases.clearGlobalCaches();
    assertEquals(frames, liveFrames());
    assertEquals(plain.values(), spilled.values());
    for (int revision = 0; revision < plain.shapes().size(); revision++) {
      final Set<Shape> shapes = new HashSet<>(plain.shapes().get(revision));
      assertEquals(shapes, new HashSet<>(spilled.shapes().get(revision)));
      assertEquals(shapes.size(), spilled.shapes().get(revision).size(), "a shape has two numbers");
    }
  }

  /**
   * FMT-265: the commit copies the image of a spilled page if the table has all of its shapes, and asks the page again if not. All
   * pages here are for rows and do not change after they were spilled, so each one that is asked again brings a shape.
   */
  @Test
  void aCommitCopiesTheImagesOfSpilledPages() throws IOException {
    final Set<Long> spilled = ConcurrentHashMap.newKeySet();
    final Set<Long> askedAgain = ConcurrentHashMap.newKeySet();
    final AtomicBoolean commits = new AtomicBoolean();
    final Path store = seed(ResourceConfiguration.newBuilder("resource"), 0);
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    try (final ForcedForms _ = ForcedForms.on((pageKey, _) -> {
      if (!commits.get()) {
        spilled.add(pageKey);
      } else if (spilled.contains(pageKey)) {
        askedAgain.add(pageKey);
      }
      return true;
    });
        final Database<JsonResourceSession> database = Databases.openJsonDatabase(store, USER);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(
          JsonShredder.createStringReader("[0" + ",{\"a\":\"text\",\"b\":1}".repeat(40_000) + ']'), JsonNodeTrx.Commit.NO);
      spill(writer, true);
      assertTrue(spilled.size() > 100, "pages: " + spilled.size());
      commits.set(true);
      writer.commit();
      final int added = shapes(session, session.getMostRecentRevisionNumber()).size();
      assertTrue(added > 0 && askedAgain.size() <= added, askedAgain.size() + " pages asked again for " + added + " shapes");
    }
  }

  /**
   * A writer that reads its spilled pages before the commit opens them with the numbers of the spill file. Whoever reads the
   * revision after the commit, in the same session, gets pages with the numbers of its table.
   */
  @Test
  void aPageThatWasReadBeforeTheCommitHasTheNumbersOfTheTableAfterIt() throws IOException {
    final Path store = seed(ResourceConfiguration.newBuilder("resource"), 0);
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store, USER);
        final JsonResourceSession session = database.beginResourceSession("resource")) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        final Random random = new Random(8);
        final List<Long> objects = load(writer, 0, random);
        spill(writer, true);
        takeSharedShapes(writer, objects);
        spill(writer, true);
        values(writer);
        writer.commit();
      }
      try (final NodeStorageEngineReader reader = (NodeStorageEngineReader) session.beginStorageEngineReader()) {
        final List<Shape> shapes = ShapeFixture.shapes(reader.shapes());
        final long last = reader.getActualRevisionRootPage().getMaxNodeKeyInDocumentIndex();
        int pages = 0;
        for (long nodeKey = 0; nodeKey <= last; nodeKey += Constants.NDP_NODE_COUNT) {
          final KeyValueLeafPage page = reader.acquireDocumentPage(nodeKey);
          assertNotNull(page);
          final RowPage rows = page.rows();
          if (rows != null) {
            pages++;
            assertEquals(shapes, ShapeFixture.shapes(rows.shapes()), "page " + page.getPageKey());
          }
          assertTrue(PageGuard.release(page));
        }
        assertTrue(pages > 0, "no page of rows");
      }
    }
  }

  @Test
  void aRollbackLeavesNoShapeOfASpilledPage() throws IOException {
    final Path store = seed(ResourceConfiguration.newBuilder("resource"), 0);
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store, USER);
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      load(writer, 0, new Random(5));
      assertTrue(StorageEpochTestSupport.rotatedEpochs(writer) > 0, "no page was spilled");
      writer.rollback();
      writer.moveToDocumentRoot();
      writer.insertArrayAsFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(objects(1, 0, new Random(6))),
          JsonNodeTrx.Commit.NO);
      writer.commit();
      final List<Shape> shapes = shapes(session, 1);
      assertTrue(hasGroup(shapes, 1));
      for (int group = 2; group < GROUPS; group++) {
        assertFalse(hasGroup(shapes, group), "a shape of group " + group + " has survived the rollback");
      }
    }
  }

  private static int fields(final int group) {
    return group + 2;
  }

  /** Whether a table has the shape of the objects of a group. */
  private static boolean hasGroup(final List<Shape> shapes, final int group) {
    return shapes.stream().anyMatch(shape -> shape.entries().size() == fields(group) + 1);
  }

  private Path seed(final ResourceConfiguration.Builder resource, final int shapes) {
    return seed("seed", resource, shapes);
  }

  private Path seed(final String name, final ResourceConfiguration.Builder resource, final int shapes) {
    final Path path = directory.resolve(name);
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path, USER)) {
      assertTrue(database.createResource(resource.saltRecordPages(false)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .customCommitTimestamps(true)
                                                 .build()));
      if (shapes > 0) {
        try (final JsonResourceSession session = database.beginResourceSession("resource");
            final JsonNodeTrx writer = session.beginNodeTrx();
            final ForcedForms _ = ForcedForms.slotted()) {
          for (int number = 0; number < shapes; number++) {
            ShapeFixture.add(writer.getStorageEngineWriter().shapeAppender(), ShapeFixture.named(number));
          }
          writer.commit(null, Instant.parse("2020-01-01T00:00:00Z"));
        }
      }
    }
    Databases.clearGlobalCaches();
    return path;
  }

  private Path copy(final Path seed, final String name) throws IOException {
    final Path target = directory.resolve(name);
    try (final Stream<Path> paths = Files.walk(seed)) {
      for (final Path path : (Iterable<Path>) paths::iterator) {
        final Path destination = target.resolve(seed.relativize(path).toString());
        if (Files.isDirectory(path)) {
          Files.createDirectories(destination);
        } else {
          Files.copy(path, destination);
        }
      }
    }
    return target;
  }

  /** Two revisions: the groups, a part of them with names of their own in the end, and changes of both kinds of pages. */
  private Written write(final Path seed, final String name, final boolean spill) throws IOException {
    final Path path = copy(seed, name);
    StorageEpochTestSupport.setPlainTransactionBound(spill
        ? StorageEpochTestSupport.IMPORT_BOUND
        : Integer.MAX_VALUE);
    final List<List<Shape>> shapes = new ArrayList<>();
    final List<List<String>> values = new ArrayList<>();
    final Path file;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path, USER);
        final JsonResourceSession session = database.beginResourceSession("resource")) {
      file = session.getResourceConfig().resourcePath.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                                                     .resolve("sirix.data");
      final int before = session.getMostRecentRevisionNumber();
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        final Random random = new Random(7);
        final List<Long> objects = load(writer, 0, random);
        spill(writer, spill);
        takeSharedShapes(writer, objects);
        spill(writer, spill);
        values.add(values(writer));
        writer.commit(null, Instant.parse("2021-01-01T00:00:00Z"));

        for (int i = 0; i < objects.size(); i += 131) {
          setText(writer, objects.get(i), "t" + i);
        }
        spill(writer, spill);
        load(writer, GROUPS, random);
        spill(writer, spill);
        for (int i = 0; i < objects.size(); i += 393) {
          setText(writer, objects.get(i), "again" + i);
        }
        values.add(values(writer));
        writer.commit(null, Instant.parse("2022-01-01T00:00:00Z"));
      }
      for (int revision = before + 1; revision <= before + 2; revision++) {
        shapes.add(shapes(session, revision));
        assertEquals(values.get(revision - before - 1), read(session, revision), "in the session that wrote it");
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path, USER);
        final JsonResourceSession session = database.beginResourceSession("resource")) {
      final int last = session.getMostRecentRevisionNumber();
      for (int revision = last - 1; revision <= last; revision++) {
        assertEquals(values.get(revision - last + 1), read(session, revision), "from the store");
      }
    }
    return new Written(Files.readAllBytes(file), shapes, values);
  }

  private static void spill(final JsonNodeTrx writer, final boolean spill) {
    if (spill) {
      writer.getStorageEngineWriter().asyncFlushStorageEpoch();
      writer.getStorageEngineWriter().awaitPendingAsyncFlush();
    }
  }

  /** Add the groups and return the keys of their objects in the order of the document. */
  private static List<Long> load(final JsonNodeTrx writer, final int firstGroup, final Random random) {
    writer.moveToDocumentRoot();
    if (!writer.moveToFirstChild()) {
      writer.insertArrayAsFirstChild();
    }
    final long array = writer.getNodeKey();
    final List<Long> objects = new ArrayList<>();
    for (int group = GROUPS - 1; group >= 0; group--) {
      writer.moveTo(array);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(objects(group, firstGroup, random)),
          JsonNodeTrx.Commit.NO);
      writer.moveTo(array);
      final List<Long> ofGroup = new ArrayList<>();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      do {
        ofGroup.add(writer.getNodeKey());
      } while (writer.moveToRightSibling());
      Collections.reverse(ofGroup);
      objects.addAll(ofGroup);
    }
    Collections.reverse(objects);
    return objects;
  }

  private static String objects(final int group, final int firstGroup, final Random random) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < OBJECTS_OF_A_GROUP; i++) {
      json.append(i == 0
          ? "{"
          : ",{").append("\"t").append(firstGroup + group).append("\":\"").append(text(random, 6)).append('"');
      for (int field = 1; field < fields(group); field++) {
        json.append(",\"f")
            .append(firstGroup + group)
            .append('_')
            .append(field)
            .append("\":")
            .append(random.nextInt(1_000));
      }
      json.append('}');
    }
    return json.append(']').toString();
  }

  private static String text(final Random random, final int length) {
    final StringBuilder text = new StringBuilder(length);
    for (int i = 0; i < length; i++) {
      text.append((char) ('!' + random.nextInt(90))); // no two quotation marks or escapes below
    }
    return text.toString().replace('"', 'q').replace('\\', 'b');
  }

  /** Rename the first field of each object in the groups that shall have no row page. */
  private static void takeSharedShapes(final JsonNodeTrx writer, final List<Long> objects) {
    for (int i = 0; i < objects.size(); i++) {
      if (i / OBJECTS_OF_A_GROUP % KEPT != KEPT - 1) {
        assertTrue(writer.moveTo(objects.get(i)) && writer.moveToFirstChild());
        writer.setObjectKeyName("own" + i);
      }
    }
  }

  private static void setText(final JsonNodeTrx writer, final long object, final String text) {
    assertTrue(writer.moveTo(object) && writer.moveToFirstChild());
    writer.setStringValue(text);
  }

  private static List<Shape> shapes(final JsonResourceSession session, final int revision) {
    try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      return ShapeFixture.shapes(reader.shapes());
    }
  }

  private static List<String> read(final JsonResourceSession session, final int revision) {
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return values(reader);
    }
  }

  /** Every node with its key, kind, name and value, in the order of the keys. */
  private static List<String> values(final JsonNodeReadOnlyTrx reader) {
    final List<String> values = new ArrayList<>();
    final long last = reader.getMaxNodeKey();
    for (long key = 1; key <= last; key++) {
      if (reader.moveTo(key)) {
        values.add(key + " " + reader.getKind() + " " + (reader.getName() == null
            ? ""
            : reader.getName().getLocalName()) + "=" + (reader.getKind().getId() == 24 || reader.getKind().getId() == 25
                ? ""
                : reader.getValue()));
      }
    }
    return values;
  }
}
