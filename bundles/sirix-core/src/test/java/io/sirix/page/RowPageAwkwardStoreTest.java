/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-260 and FMT-265 for stores whose pages are hard for the row form. The bounds are sizes measured
 * with the prototype of the form, for data of the same kind, and not with this code.
 */
@Verifies("FMT-260")
@Verifies("FMT-265")
final class RowPageAwkwardStoreTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  private ForcedForms forms;

  /** The test takes the slotted form of each page and makes the row form itself. */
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

  /** Write a store and require each of its stored pages back; the shapes count for the choice. */
  private RowPageRoundTrip store(final Consumer<JsonNodeTrx> work) throws IOException {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(VersioningType.SLIDING_SNAPSHOT).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        work.accept(writer);
      }
    }
    final Path resource = path.resolve("resources").resolve(RESOURCE);
    final ResourceConfiguration config = ResourceConfiguration.deserialize(resource);
    final RowPageRoundTrip roundTrip = new RowPageRoundTrip();
    StoredDocumentPages.visit(resource, (page, bytes) -> roundTrip.require(config, page, bytes));
    return roundTrip;
  }

  private static void insert(final JsonNodeTrx writer, final String json) {
    writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json));
  }

  private static String array(final int count, final IntFunction<String> element) {
    return IntStream.range(0, count).mapToObj(element).collect(Collectors.joining(",", "[", "]"));
  }

  private static void requireAtMost(final long perPage, final RowPageRoundTrip pages) {
    assertTrue(pages.rowBytes <= perPage * pages.pages, () -> "more than " + perPage + " B per page: " + pages);
  }

  @Test
  void aStoreOfOneRecord() throws IOException {
    final RowPageRoundTrip pages = store(writer -> insert(writer, "[]"));
    assertTrue(pages.rowPages > 0, pages::toString);
    requireAtMost(55, pages);
  }

  @Test
  void anObjectWith5000Fields() throws IOException {
    final RowPageRoundTrip pages = store(writer -> insert(writer, IntStream.range(0, 5_000)
        .mapToObj(i -> "\"field" + i + "\":\"v" + i + "\"").collect(Collectors.joining(",", "{", "}"))));
    assertTrue(pages.pages >= 5, pages::toString);
    requireAtMost(8_700, pages);
    // The shapes cost more than the pages save, so only the page of the last commit is worth it.
    assertTrue(pages.rowPages <= 1, pages::toString);
    assertTrue(pages.chosenBytes + pages.shapeBytes() <= pages.slottedBytes, pages::toString);
  }

  @Test
  void anArrayOfPlainValues() throws IOException {
    final Random random = new Random(1);
    final RowPageRoundTrip pages = store(writer -> insert(writer, array(4_000, i -> i % 2 == 0
        ? "" + random.nextInt(1_000_000)
        : "\"v" + i % 50 + "\"")));
    assertEquals(pages.pages, pages.rowPages);
    requireAtMost(3_300, pages);
  }

  @Test
  void objectsThatNeverRepeatAShapeKeepTheSlottedForm() throws IOException {
    final RowPageRoundTrip pages = store(writer -> insert(writer, array(1_500, i -> IntStream.range(0, 1 + i % 5)
        .mapToObj(field -> "\"n" + i + "_" + field + "\":" + i).collect(Collectors.joining(",", "{", "}")))));
    assertTrue(pages.rowPages * 2 < pages.pages, pages::toString);
    assertTrue(pages.chosenBytes + pages.shapeBytes() <= pages.slottedBytes, pages::toString);
  }

  @Test
  void manyUpdatesAndDeletes() throws IOException {
    final Random random = new Random(3);
    final RowPageRoundTrip pages = store(writer -> {
      insert(writer, array(2_000, i -> "{\"id\":" + i + ",\"state\":\"open\",\"amount\":" + i * 7 + "}"));
      for (int commit = 0; commit < 30; commit++) {
        for (int i = 0; i < 100; i++) {
          if (writer.moveTo(2 + 4L * random.nextInt(2_000)) && writer.isObject()) {
            if (random.nextInt(4) == 0) {
              writer.remove();
            } else {
              writer.insertObjectRecordAsFirstChild("note", random.nextBoolean()
                  ? new StringValue("note " + random.nextInt(100))
                  : new NumberValue(random.nextInt()));
            }
          }
        }
        writer.commit();
      }
    });
    assertTrue(pages.pages > 60, pages::toString);
    requireAtMost(2_600, pages);
    assertTrue(pages.chosenBytes + pages.shapeBytes() < pages.slottedBytes / 2, pages::toString);
  }

  @Test
  void objectsOverSeveralPages() throws IOException {
    final RowPageRoundTrip pages = store(writer -> insert(writer, array(3, i -> "{\"id\":" + i + ",\"lines\":"
        + array(700, line -> "{\"line\":" + line + ",\"at\":\"2024-03-0" + (1 + i) + "T10:" + (10 + line % 50)
            + ":00Z\",\"tags\":[\"a\",\"b\"]}") + "}")));
    assertTrue(pages.pages > 8, pages::toString);
    assertEquals(pages.pages, pages.rowPages);
    requireAtMost(2_000, pages);
  }

  /** A record that is in its overflow page as a whole, and alone in its fragment, leaves a page without a record. */
  @Test
  void aFragmentThatOnlyNamesAnOverflowPage() throws IOException {
    final Path path = directory.resolve("whole-record");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final String large = "x".repeat(7_613);
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(VersioningType.DIFFERENTIAL)
                                                   .maxNumberOfRevisionsToRestore(8)
                                                   .build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        insert(writer, array(2_000, i -> "\"a\""));
        assertTrue(writer.moveTo(140));
        writer.setStringValue(large);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    final int[] onlyReferences = {0};
    StoredDocumentPages.visit(path.resolve("resources").resolve(RESOURCE), (page, bytes) -> {
      if (PageLayout.getPopulatedCount(page.getSlottedPage()) == 0) {
        assertEquals(1, page.getReferencesMap().size());
        onlyReferences[0]++;
      }
    });
    assertEquals(1, onlyReferences[0]);
    RowPageStoreCheck.requireEveryPage(path.resolve("resources").resolve(RESOURCE));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertTrue(reader.moveTo(140));
      assertEquals(large, reader.getValue());
    }
  }

  /** The five kinds of times of the table of the prototype, in bytes per page of 1,024 records. */
  @Test
  void times() throws IOException {
    final Random random = new Random(5);
    final RowPageRoundTrip pages = store(writer -> insert(writer, array(8_000, i -> "{\"id\":" + i + ",\"at\":\"2024-03-0"
        + (1 + i / 2_000) + "T" + (10 + random.nextInt(14)) + ":" + (10 + random.nextInt(50)) + ":"
        + (10 + random.nextInt(50)) + "." + (100 + random.nextInt(900)) + "Z\"}")));
    assertEquals(pages.pages, pages.rowPages);
    requireAtMost(1_942, pages);
  }

  /** The table never shrinks, so a list that grows with every commit must not give it a shape each time. */
  @Test
  void aListThatEveryCommitAppendsToGivesNoNewShapesOnceItIsLong() throws IOException {
    final int[] shapesAfter = new int[2];
    for (int i = 0; i < 2; i++) {
      final int commits = 100 + 100 * i;
      final RowPageRoundTrip pages = store(writer -> {
        insert(writer, "{\"list\":[]}");
        writer.commit();
        for (int commit = 0; commit < commits; commit++) {
          writer.moveTo(2);
          if (writer.hasLastChild()) {
            writer.moveToLastChild();
            writer.insertSubtreeAsRightSibling(JsonShredder.createStringReader("{\"id\":" + commit + "}"));
          } else {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"id\":" + commit + "}"));
          }
          writer.commit();
        }
      });
      shapesAfter[i] = pages.shapes().size();
      Databases.removeDatabase(directory.resolve("db"));
    }
    // 100 commits more, and no shape more. (Each record of the list has two node keys.)
    assertEquals(shapesAfter[0], shapesAfter[1]);
  }
}
