/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.Databases;
import io.sirix.budget.RowUpdateCounts.Case;
import io.sirix.budget.RowUpdateCounts.Pages;
import io.sirix.budget.RowUpdateCounts.Store;
import io.sirix.budget.RowUpdateCounts.Written;
import io.sirix.page.ForcedForms;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-280: a change of a stored document takes no more bytes and no more pages than with the slotted form, and the
 * fragments of a page are the same ones.
 */
@Isolated
@Verifies("FMT-280")
final class RowUpdateWorkBudgetTest {

  /** What a page of the shape table has beside its shapes, at most. */
  private static final long SHAPE_PAGE = 96;
  private static final int RECORDS = 600;
  private static final int COMMITS = 40;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  /** What the pages of one commit took, and those of the first read after it. */
  private record Cost(long data, long shapes, int dataPages, int otherPages, int shapePages, int read, int readLater,
      List<Integer> fragments) {
    long bytes() {
      return data + shapes;
    }
  }

  private static Cost cost(final Store store, final Pages pages, final FileChannel file, final Case change, final int[] records)
      throws IOException {
    pages.takeWritten();
    pages.takeRead();
    for (final int record : records) {
      store.change(change, record);
    }
    store.commit();
    final int read = pages.takeRead();
    long data = 0;
    long shapes = 0;
    int others = 0;
    int shapePages = 0;
    final List<Integer> fragments = new ArrayList<>();
    for (final Written page : pages.takeWritten()) {
      final long bytes = RowUpdateCounts.bytes(file, page);
      if (page.holds().equals("data")) {
        data += bytes;
        fragments.add(page.fragments());
      } else if (page.holds().contains("Shape")) {
        shapes += bytes;
        shapePages++;
      } else {
        others++;
      }
    }
    store.read(records[0]);
    return new Cost(data, shapes, fragments.size(), others, shapePages, read, pages.takeRead(), List.copyOf(fragments));
  }

  private static void assertNotDearer(final String what, final Cost slotted, final Cost rows, final boolean first) {
    final String both = what + ": " + slotted + " " + rows;
    assertTrue(rows.data() <= slotted.data(), () -> "bytes of the document pages of " + both);
    assertTrue(rows.bytes() <= slotted.data() + SHAPE_PAGE * rows.shapePages(), () -> "bytes of " + both);
    assertEquals(slotted.dataPages(), rows.dataPages(), () -> "document pages of " + both);
    assertEquals(slotted.otherPages(), rows.otherPages(), () -> "other pages of " + both);
    assertTrue(rows.shapePages() <= 1, () -> "pages of shapes of " + both);
    assertEquals(0, slotted.shapePages(), () -> "shapes without rows of " + both);
    assertEquals(slotted.fragments(), rows.fragments(), () -> "fragments of " + both);
    final int tablePages = (first
        ? 1
        : 0) + (rows.shapePages() > 0
            ? 2
            : 0);
    assertTrue(rows.read() <= slotted.read() + tablePages, () -> "pages read by " + both);
    assertTrue(rows.readLater() <= slotted.readLater(), () -> "pages read after " + both);
  }

  /** The commits of the same history, with the slotted form only and with the form that the writer chooses. */
  private List<Cost> history(final boolean slotted, final VersioningType versioning, final Case change, final int changes,
      final int commits) throws IOException {
    final List<Cost> costs = new ArrayList<>();
    try (ForcedForms _ = slotted
        ? ForcedForms.slotted()
        : ForcedForms.counted();
        Pages pages = RowUpdateCounts.install();
        Store store = new Store(directory.resolve(slotted
            ? "slotted"
            : "rows"), versioning);
        FileChannel file = store.pages()) {
      final int rounds = RowUpdateCounts.commits(change, changes, store.records(), commits);
      for (int round = 0; round < rounds; round++) {
        costs.add(cost(store, pages, file, change, store.next(changes)));
      }
    }
    return costs;
  }

  private void store(final List<String> records, final VersioningType versioning) throws IOException {
    try (ForcedForms _ = ForcedForms.slotted()) {
      RowUpdateCounts.store(directory.resolve("slotted"), records, versioning);
    }
    final long before = ForcedForms.rowPages();
    try (ForcedForms _ = ForcedForms.counted()) {
      RowUpdateCounts.store(directory.resolve("rows"), records, versioning);
    }
    assertTrue(ForcedForms.rowPages() > before, "fixture: no page of rows");
  }

  private void changesAreNotDearer(final VersioningType versioning) throws IOException {
    for (final Case change : Case.values()) {
      for (final int changes : new int[] {1, 40, RECORDS}) {
        final int commits = changes == 1
            ? 5
            : 4;
        final List<Cost> slotted = history(true, versioning, change, changes, commits);
        final long expanded = ForcedForms.expandedPages();
        final List<Cost> rows = history(false, versioning, change, changes, commits);
        for (int commit = 0; commit < slotted.size(); commit++) {
          assertNotDearer(versioning + " " + change + " " + changes + ", commit " + commit, slotted.get(commit),
              rows.get(commit), commit == 0);
        }
        assertEquals(expanded, ForcedForms.expandedPages(), "slotted forms beside a page that changes: " + change);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void changesOfFlatRecordsAreNotDearer(final VersioningType versioning) throws IOException {
    store(RowUpdateCounts.contracts(RECORDS), versioning);
    changesAreNotDearer(versioning);
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void changesOfRecordsWithAListAreNotDearer(final VersioningType versioning) throws IOException {
    store(RowUpdateCounts.orders(RECORDS), versioning);
    changesAreNotDearer(versioning);
  }

  /** What a page grows by, when it is written whole again, and what a reader lays together. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void manyCommitsInARowWriteTheSameFragments(final VersioningType versioning) throws IOException {
    store(RowUpdateCounts.contracts(RECORDS), versioning);
    for (final boolean one : new boolean[] {true, false}) {
      final List<Cost> slotted = commitsToOnePage(true, versioning, one);
      final List<Cost> rows = commitsToOnePage(false, versioning, one);
      for (int commit = 0; commit < COMMITS; commit++) {
        assertNotDearer(versioning + " commit " + commit, slotted.get(commit), rows.get(commit), commit == 0);
      }
    }
  }

  private List<Cost> commitsToOnePage(final boolean slotted, final VersioningType versioning, final boolean one)
      throws IOException {
    final List<Cost> costs = new ArrayList<>();
    try (ForcedForms _ = slotted
        ? ForcedForms.slotted()
        : ForcedForms.counted();
        Pages pages = RowUpdateCounts.install();
        Store store = new Store(directory.resolve(slotted
            ? "slotted"
            : "rows"), versioning);
        FileChannel file = store.pages()) {
      final int[] ofPage = store.ofOnePage();
      for (int commit = 0; commit < COMMITS; commit++) {
        costs.add(cost(store, pages, file, Case.NUMBER, new int[] {ofPage[one
            ? 0
            : commit % ofPage.length]}));
      }
    }
    return costs;
  }

  /** Records with fields of any kind and number, and any changes of them one after the other. */
  @Test
  void anyHistoryOfAnyDocumentStoresNoMore() throws IOException {
    for (int seed = 0; seed < 24; seed++) {
      final Random random = new Random(seed);
      final VersioningType versioning = VersioningType.values()[seed % VersioningType.values().length];
      final List<String> records = anyRecords(random);
      try (ForcedForms _ = ForcedForms.slotted()) {
        RowUpdateCounts.store(directory.resolve("slotted" + seed), records, versioning);
      }
      try (ForcedForms _ = ForcedForms.counted()) {
        RowUpdateCounts.store(directory.resolve("rows" + seed), records, versioning);
      }
      final long history = random.nextLong();
      final Cost slotted = total(directory.resolve("slotted" + seed), true, versioning, new Random(history));
      final Cost rows = total(directory.resolve("rows" + seed), false, versioning, new Random(history));
      final String both = "seed " + seed + ": " + slotted + " " + rows;
      assertTrue(rows.data() <= slotted.data(), both);
      assertTrue(rows.bytes() <= slotted.data() + SHAPE_PAGE * rows.shapePages(), both);
      assertEquals(slotted.fragments(), rows.fragments(), both);
    }
  }

  private static List<String> anyRecords(final Random random) {
    final int fields = 1 + random.nextInt(12);
    final int kinds = 1 + random.nextInt(4);
    final List<String> records = new ArrayList<>();
    final int count = 20 + random.nextInt(600);
    for (int i = 0; i < count; i++) {
      final StringBuilder record = new StringBuilder("{\"number\":").append(random.nextInt(1 << random.nextInt(31)));
      record.append(",\"text\":\"t").append(random.nextInt(50)).append('"');
      final int kind = random.nextInt(kinds);
      for (int field = 0; field < fields; field++) {
        record.append(",\"f").append(field * (kind + 1)).append('_').append(field).append("\":").append(switch ((field + kind) % 5) {
          case 0 -> Long.toString(random.nextLong());
          case 1 -> "\"" + Integer.toString(random.nextInt(), 36) + "\"";
          case 2 -> Boolean.toString(random.nextBoolean());
          case 3 -> "[" + random.nextInt(9) + ",{\"a\":null}]";
          default -> "\"2026-0" + (1 + random.nextInt(9)) + "-1" + random.nextInt(10) + "\"";
        });
      }
      records.add(record.append('}').toString());
    }
    return records;
  }

  private static Cost total(final Path directory, final boolean slotted, final VersioningType versioning, final Random random)
      throws IOException {
    long data = 0;
    long shapes = 0;
    int shapePages = 0;
    final List<Integer> fragments = new ArrayList<>();
    try (ForcedForms _ = slotted
        ? ForcedForms.slotted()
        : ForcedForms.counted();
        Pages pages = RowUpdateCounts.install();
        Store store = new Store(directory, versioning);
        FileChannel file = store.pages()) {
      final Case[] cases = {Case.NUMBER, Case.TEXT, Case.WIDTH, Case.TYPE, Case.APPEND, Case.INSERT, Case.RENAME, Case.FIELD};
      for (int commit = 0; commit < 12; commit++) {
        final Cost cost = cost(store, pages, file, cases[random.nextInt(cases.length)],
            store.next(1 + random.nextInt(random.nextBoolean()
                ? 3
                : 200)));
        data += cost.data();
        shapes += cost.shapes();
        shapePages += cost.shapePages();
        fragments.addAll(cost.fragments());
      }
    }
    return new Cost(data, shapes, fragments.size(), 0, shapePages, 0, 0, fragments);
  }
}
