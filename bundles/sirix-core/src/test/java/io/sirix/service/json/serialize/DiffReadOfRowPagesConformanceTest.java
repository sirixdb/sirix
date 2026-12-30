/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.json.serialize;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.PageLayout;
import io.sirix.page.ForcedForms;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;

import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-279, rule 1: the difference of two revisions finds the records that did not change by
 * comparing the rows of two pages, so it reads no more records than on a store in the slotted form,
 * and makes the slotted form of no page.
 */
@Verifies("FMT-279")
@Isolated
final class DiffReadOfRowPagesConformanceTest extends CoreDiffReadFixture {

  private static final int RECORDS = 700;
  private static final int[][] PAIRS = {{1, 2}, {2, 3}, {3, 4}, {1, 4}};
  /** A tenth of the records of one page. */
  private static final int FEW = PageLayout.SLOT_COUNT / 10;

  private VersioningType versioning = VersioningType.SLIDING_SNAPSHOT;

  @Override
  ResourceConfiguration.Builder configured(final ResourceConfiguration.Builder resource) {
    return resource.versioningApproach(versioning);
  }

  private static String document() {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? "{"
          : ",{")
          .append("\"id\":")
          .append(i)
          .append(",\"name\":\"name ")
          .append(i % 7)
          .append("\",\"at\":\"2024-03-0")
          .append(1 + i % 9)
          .append("\",\"price\":")
          .append(i)
          .append(".25,\"on\":")
          .append(i % 2 == 0)
          .append('}');
    }
    return json.append(']').toString();
  }

  /** Without hashes, for a resource that has them has no row pages. */
  private void write(final String resource) {
    history(resource, HashType.NONE, true, document(), writer -> {
      at(writer, 300, 0);
      writer.setNumberValue(-1);
      at(writer, 301, 1);
      writer.setStringValue("another");
      writer.commit();
      at(writer, 400);
      writer.remove();
      at(writer, 600, 4);
      writer.setBooleanValue(false);
      writer.commit();
      at(writer, 10, 3);
      writer.setNumberValue(7);
      writer.commit();
    });
    Databases.clearGlobalCaches();
  }

  /**
   * Without the comparison with the counter of the engine. Here pages have slotted fragments beside
   * their rows, and a move of a cursor to a record of such a fragment counts twice there.
   */
  private CoreDiffRead.Response readOfMergedPages(final int oldRevision, final int newRevision) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath());
        final JsonResourceSession session = database.beginResourceSession("rows");
        final JsonNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(oldRevision);
        final JsonNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx(newRevision)) {
      return CoreDiffRead.serialize(before, after, "db", "rows", new CoreDiffRead.Request());
    }
  }

  /** Rows in every revision, in the odd ones, in the even ones. */
  @ParameterizedTest
  @ValueSource(ints = {-1, 1, 0})
  void theDifferenceIsReadFromTheRows(final int rest) throws Exception {
    try (final ForcedForms _ = ForcedForms.slotted()) {
      write("slotted");
    }
    final long rowPages = ForcedForms.rowPages();
    try (final ForcedForms _ = ForcedForms.on((_, revision) -> rest < 0 || revision % 2 == rest)) {
      write("rows");
    }
    assertTrue(ForcedForms.rowPages() > rowPages + 1, "too few row pages: " + ForcedForms.declined());
    final long expanded = ForcedForms.expandedPages();
    for (final int[] pair : PAIRS) {
      final CoreDiffRead.Response slotted = read("slotted", pair[0], pair[1], new CoreDiffRead.Request()).result();
      final CoreDiffRead.Response rows = rest == 0
          ? readOfMergedPages(pair[0], pair[1])
          : read("rows", pair[0], pair[1], new CoreDiffRead.Request()).result();
      final String name = pair[0] + ".." + pair[1];
      assertEquals(slotted.body().replace("\"slotted\"", "\"rows\""), rows.body(), name);
      assertTrue(rows.work().reads() <= slotted.work().reads(),
          name + " reads " + rows.work().reads() + " records from rows, " + slotted.work().reads() + " from slots");
      if (pair[0] == 3 && rest != 0) {
        // One number of the eleventh object changed: the records around it are read and no page as a whole.
        assertTrue(rows.work().reads() <= FEW, name + " reads " + rows.work().reads() + " records");
      }
    }
    assertEquals(expanded, ForcedForms.expandedPages(), "a page made its slotted form");
  }

  /** Each revision writes the whole page, so a record that did not change is in a row before and in a slot after. */
  @ParameterizedTest
  @ValueSource(ints = {1, 0})
  void aRecordThatDidNotChangeIsKnownAcrossTheForms(final int rest) throws Exception {
    versioning = VersioningType.FULL;
    try (final ForcedForms _ = ForcedForms.slotted()) {
      write("slotted");
    }
    try (final ForcedForms _ = ForcedForms.on((_, revision) -> revision % 2 == rest)) {
      write("rows");
    }
    final CoreDiffRead.Response slotted = read("slotted", 3, 4, new CoreDiffRead.Request()).result();
    final CoreDiffRead.Response rows = read("rows", 3, 4, new CoreDiffRead.Request()).result();
    assertEquals(slotted.body().replace("\"slotted\"", "\"rows\""), rows.body());
    assertTrue(rows.work().reads() <= FEW, "reads " + rows.work().reads() + " records");
  }

  /** Leaves the page of a record in the cache, with nothing but the chunk of this record if it is read in chunks. */
  private void lookUp(final int revision, final long nodeKey) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(databasePath());
        final JsonResourceSession session = database.beginResourceSession("rows");
        final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveTo(nodeKey));
    }
  }

  /**
   * The bytes of a record in a page that is read in chunks are there only after its chunk is. The
   * difference reads whole pages, but one that a look at a single record left in the cache is not.
   */
  @ParameterizedTest
  @ValueSource(ints = {-1, 1})
  void theDifferenceOfPagesReadInChunksIsThatOfWholePages(final int rest) throws Exception {
    try (final ForcedForms _ = ForcedForms.slotted()) {
      write("slotted");
    }
    final boolean enabled = ChunkedBodyConfig.setEnabledForTesting(true);
    final boolean poison = ChunkedBodyConfig.setPoisonForTesting(true);
    final boolean diag = ChunkedBodyConfig.setDiagForTesting(true);
    final int chunkBytes = ChunkedBodyConfig.setTargetChunkBytesForTesting(1024); // several of them in a page
    try {
      try (final ForcedForms _ = ForcedForms.on((_, revision) -> revision % 2 == rest)) {
        write("rows");
      }
      ChunkedBodyConfig.resetDiag();
      for (final int[] pair : PAIRS) {
        final CoreDiffRead.Response whole =
            read("slotted", pair[0], pair[1], new CoreDiffRead.Request()).result();
        Databases.clearGlobalCaches();
        lookUp(pair[0], PageLayout.SLOT_COUNT + 5);
        lookUp(pair[1], PageLayout.SLOT_COUNT + 5);
        final CoreDiffRead.Response chunks = read("rows", pair[0], pair[1], new CoreDiffRead.Request()).result();
        assertEquals(whole.body().replace("\"slotted\"", "\"rows\""), chunks.body());
        assertTrue(chunks.work().reads() <= whole.work().reads(),
            chunks.work().reads() + " records read of chunks, " + whole.work().reads() + " of whole pages");
      }
      assertTrue(rest > 0 || ChunkedBodyConfig.lazyLoads() > 0, "no page was read in chunks");
    } finally {
      ChunkedBodyConfig.setTargetChunkBytesForTesting(chunkBytes);
      ChunkedBodyConfig.setDiagForTesting(diag);
      ChunkedBodyConfig.setPoisonForTesting(poison);
      ChunkedBodyConfig.setEnabledForTesting(enabled);
    }
  }
}
