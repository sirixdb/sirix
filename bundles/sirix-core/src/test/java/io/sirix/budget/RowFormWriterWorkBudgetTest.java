/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-271 and FMT-265: what the choice of the form costs a commit in pages that are encoded twice, and what
 * a transaction pays that changes one record on each of many row pages.
 */
@Verifies("FMT-265")
@Verifies("FMT-271")
final class RowFormWriterWorkBudgetTest {

  private static final String RESOURCE = "resource";
  private static final int ROUNDS = 5;

  /** The powers of two of the number of records, up to 1,024, and none. */
  private static final int SIZES_OF_PAGES = 12;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  private static String text(final Random random, final int letters) {
    final StringBuilder text = new StringBuilder(letters);
    for (int i = 0; i < letters; i++) {
      text.append((char) ('a' + random.nextInt(26)));
    }
    return text.toString();
  }

  private void create(final VersioningType versioning, final int objects, final IntFunction<String> object) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < objects; i++) {
      json.append(i == 0
          ? ""
          : ",").append(object.apply(i));
    }
    json.append(']');
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("store")));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("store"))) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
        writer.commit();
      }
    }
  }

  /** The first number field on each page. */
  private static List<Long> aNumberOfEachPage(final JsonNodeReadOnlyTrx reader) {
    final List<Long> numbers = new ArrayList<>();
    long page = -1;
    for (long key = 1; reader.moveTo(key); key++) {
      if (key >>> 10 != page && reader.getKind() == NodeKind.OBJECT_NAMED_NUMBER) {
        numbers.add(key);
        page = key >>> 10;
      }
    }
    return numbers;
  }

  /**
   * Change one number on each page, several times, each time from cold caches.
   *
   * @return the number of pages
   */
  private int changeOneOfEachPage() {
    int pages = 0;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve("store"));
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int round = 0; round < ROUNDS; round++) {
        final List<Long> numbers;
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          numbers = aNumberOfEachPage(reader);
        }
        pages = numbers.size();
        Databases.getGlobalBufferManager().clearAllCaches();
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          for (final long key : numbers) {
            assertTrue(writer.moveTo(key));
            writer.setNumberValue(-round - 1);
          }
          writer.commit();
        }
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          for (final long key : numbers) {
            assertTrue(reader.moveTo(key));
            assertEquals(-round - 1, reader.getNumberValue().intValue());
          }
        }
      }
    }
    return pages;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aChangeOnEachRowPageMakesNoOtherFormOfThePages(final VersioningType versioning) {
    final Random random = new Random(1);
    try (final ForcedForms _ = ForcedForms.counted()) {
      final long[] before = counts();
      create(versioning, 6_000, i -> "{\"id\":" + i + ",\"state\":\"" + (i % 3 == 0
          ? "open"
          : "closed") + "\",\"amount\":" + random.nextInt(1_000_000) + ",\"active\":" + (i % 2 == 0) + "}");
      final long[] loaded = counts();
      assertTrue(loaded[0] - before[0] >= 25, "row pages: " + (loaded[0] - before[0]));
      final int pages = changeOneOfEachPage();
      final long[] changed = counts();
      assertTrue(pages >= 25, "pages: " + pages);
      System.out.println(versioning + ": load " + (loaded[0] - before[0]) + " row pages, " + (loaded[1] - before[1])
          + " slotted, " + (loaded[2] - before[2]) + " in both forms; " + ROUNDS + " changes of " + pages + " pages: "
          + (changed[0] - loaded[0]) + " row pages, " + (changed[1] - loaded[1]) + " slotted, "
          + (changed[2] - loaded[2]) + " in both forms, " + (changed[3] - loaded[3]) + " expanded");
      assertEquals((long) ROUNDS * pages, changed[0] - loaded[0], "row pages of the changes");
      assertEquals(0, changed[2] - before[2], "pages in both forms");
      assertEquals(0, changed[3] - loaded[3], "row pages whose slotted form was made beside the page that is changed");
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aPageThatStaysSlottedIsEncodedOnce(final VersioningType versioning) {
    final Random random = new Random(2);
    try (final ForcedForms _ = ForcedForms.counted()) {
      final long[] before = counts();
      // The regions of the slotted form have the same front of all texts once, and the columns of rows have it in each.
      final String front = text(random, 90);
      create(versioning, 3_000, i -> "{\"id\":" + i + ",\"" + (char) ('a' + random.nextInt(26)) + "\":\"" + front
          + text(random, 2 + random.nextInt(10)) + "\",\"" + (char) ('A' + random.nextInt(26)) + "\":\"" + front
          + text(random, 2 + random.nextInt(10)) + "\"}");
      changeOneOfEachPage();
      final long[] after = counts();
      assertTrue(after[1] - before[1] >= 20, "slotted pages: " + (after[1] - before[1]));
      // The writer learns for each size of page which form to make first, and may be wrong once.
      assertTrue(after[2] - before[2] <= SIZES_OF_PAGES, "pages in both forms: " + (after[2] - before[2]));
      System.out.println(versioning + ": " + (after[0] - before[0]) + " row pages, " + (after[1] - before[1])
          + " slotted, " + (after[2] - before[2]) + " in both forms");
    }
  }

  private static long[] counts() {
    return new long[] {ForcedForms.rowPages(), ForcedForms.slottedPages(), ForcedForms.bothForms(),
        ForcedForms.expandedPages()};
  }
}
