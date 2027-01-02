/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.node.NodeKind;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.pax.NumberRegion;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-272, rule 12: a row page has no columns, and a read that wants only columns is told so. */
@Isolated
@Verifies("FMT-272")
class RowPageColumnsConformanceTest {

  private static final int NUMBERS =
      RegionTable.maskOf(RegionTable.KIND_NUMBER) | RegionTable.maskOf(RegionTable.KIND_NUMBER_ZONEMAP);
  private static final int PAGE = 1 << Constants.NDP_NODE_COUNT_EXPONENT;

  @TempDir
  private Path directory;

  /** Two revisions; the second changes a number on every page, so that the pages have two fragments. */
  private Path store(final String name, final VersioningType versioning) {
    final Path file = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(file));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder document = new StringBuilder("[");
        for (int i = 0; i < 2 * PAGE; i++) {
          document.append(i == 0
              ? ""
              : ",").append("{\"n\":").append(i).append('}');
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()));
        for (long key = 20; key < writer.getMaxNodeKey(); key += PAGE) {
          writer.moveTo(key);
          while (writer.getKind() != NodeKind.OBJECT_NAMED_NUMBER) {
            writer.moveTo(writer.getNodeKey() + 1);
          }
          writer.setNumberValue(-7);
        }
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    return file;
  }

  private static int numbers(final RegionsOnlyPage columns) {
    final NumberRegion.Header header = columns.numberHeaderInto(new NumberRegion.Header());
    return header == null
        ? 0
        : header.count;
  }

  /** For every page: what the two reads of columns alone give, and what they give when the page was read. */
  private void check(final Path file, final boolean rows) throws IOException {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
        final JsonResourceSession session = database.beginResourceSession("r")) {
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final var cursor = session.beginNodeReadOnlyTrx(revision)) {
          final long pages = cursor.getMaxNodeKey() / PAGE;
          assertTrue(pages > 3, "the store has only " + pages + " pages");
          for (long page = 0; page <= pages; page++) {
            Databases.clearGlobalCaches();
            final IndexLogKey key = new IndexLogKey(IndexType.DOCUMENT, page, 0, revision);
            final var reader = cursor.getStorageEngineReader();
            final RegionsOnlyPage alone = reader.getRecordPageRegionsOnly(key, NUMBERS, 0);
            final RegionsOnlyPage[] fragments = reader.getRecordPageFragmentRegions(key, NUMBERS);
            if (rows) {
              assertNull(alone, "columns of a page of rows");
              assertNull(fragments, "columns of fragments of rows");
            } else {
              // The control: the same store in today's form answers one of the two.
              assertFalse(alone == null && fragments == null, "page " + page + " of revision " + revision);
            }
            if (alone != null) {
              alone.close();
            }
            if (fragments != null) {
              for (final RegionsOnlyPage fragment : fragments) {
                fragment.close();
              }
            }
            int expected = 0;
            for (int slot = 0; slot < PAGE; slot++) {
              if (cursor.moveTo(page * PAGE + slot) && cursor.getKind() == NodeKind.OBJECT_NAMED_NUMBER) {
                expected++;
              }
            }
            final var result = reader.getRecordPage(key);
            assertNotNull(result);
            assertEquals(rows, ((KeyValueLeafPage) result.page()).holdsRows());
            // A page in memory may answer from columns that it made of its records: then from all of them.
            final RegionsOnlyPage resident = reader.getRecordPageRegionsOnly(key, NUMBERS, 0);
            if (resident != null) {
              assertEquals(expected, numbers(resident), "page " + page + " of revision " + revision);
              resident.close();
            }
          }
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aReadOfColumnsAloneSaysThatAPageOfRowsHasNone(final VersioningType versioning) throws IOException {
    final Path slotted;
    try (final ForcedForms _ = ForcedForms.slotted()) {
      slotted = store("slotted", versioning);
    }
    check(slotted, false);
    final Path rows;
    try (final ForcedForms _ = ForcedForms.rows()) {
      rows = store("rows", versioning);
    }
    check(rows, true);
  }

  /** FMT-245 holds for a page of rows: a sound page that belongs to another place is refused by name. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-245")
  void aRowPageOfAnotherPlaceIsRefused(final VersioningType versioning) {
    final Path file;
    try (final ForcedForms _ = ForcedForms.rows()) {
      file = store("foreign", versioning);
    }
    // The first revision has one image for a page, the second has two under most kinds of versioning.
    for (int revision = 1; revision <= 2; revision++) {
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(file);
          final JsonResourceSession session = database.beginResourceSession("r");
          final var cursor = session.beginNodeReadOnlyTrx(revision)) {
        final var reader = cursor.getStorageEngineReader();
        final PageReference reference = reader.getLeafPageReference(2, -1, IndexType.DOCUMENT);
        final PageReference other = reader.getLeafPageReference(1, -1, IndexType.DOCUMENT);
        reference.setKey(other.getKey());
        reference.copyHashFrom(other);
        reference.setPageFragments(other.getPageFragments());
        final IndexLogKey key = new IndexLogKey(IndexType.DOCUMENT, 2, -1, revision);
        assertNull(reader.getRecordPageRegionsOnly(key, NUMBERS, 0), "no columns, which sends a reader to the page");
        final SirixIOException refusal = assertThrows(SirixIOException.class, () -> cursor.moveTo(2 * PAGE + 1));
        assertTrue(refusal.getMessage().contains("Expected record page 2"), refusal.getMessage());
        assertTrue(refusal.getMessage().contains("found record page 1"), refusal.getMessage());
        assertTrue(cursor.moveTo(PAGE + 1), "the page stays readable where it belongs");
      }
    }
  }
}
