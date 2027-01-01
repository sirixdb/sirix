/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.page.ChunkedBodyConfig;
import io.sirix.page.ForcedForms;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.RegionsOnlyPage;
import io.sirix.page.SlottedPages;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A read of a page's text summary learns the kinds of all values on the page with it (QRY-208),
 * whichever way the page is read, and a read of other columns does not look for them.
 */
@Isolated // The chunked body format is a process-wide switch.
@Verifies("QRY-208")
final class ValueKindsOnReadTest {

  private static final int SKETCH =
      RegionTable.maskOf(RegionTable.KIND_STRING_DICT_SKETCH) | RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY);
  private static final int NAMES = RegionTable.maskOf(RegionTable.KIND_OBJECT_KEY_NAMEKEY);
  private static final int RECORDS = 900;

  /** Five nodes for each record: its number is one of the last ones of page 2. */
  private static final int RECORD_WITH_A_LATE_NUMBER = (3 * 1024 - 20) / 5;

  /** How the pages come to the reader. */
  enum Way {
    /** The first bytes of the page and then its columns. */
    BOUNDED,
    /** The whole page from the file. */
    WHOLE,
    /** The same, with the body in chunks. */
    WHOLE_CHUNKED,
    /** The first bytes of a page whose body is in chunks. */
    BOUNDED_CHUNKED,
    /** A page that is in memory already. */
    RESIDENT
  }

  private Path directory;

  @AfterEach
  void removeDatabase() {
    if (directory != null) {
      Databases.removeDatabase(directory);
    }
  }

  private JsonResourceSession store(final Way way) throws Exception {
    directory = Files.createTempDirectory("sirix-value-kinds-");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? ""
          : ",")
          .append("{\"text\":\"t")
          .append(i % 7)
          .append("\",\"mixed\":")
          .append(i % 9 == 4
              ? "1"
              : "\"m\"")
          .append(",\"open\":")
          .append(i % 5 == 0
              ? "null"
              : "\"o\"")
          .append(",\"late\":")
          .append(i == RECORD_WITH_A_LATE_NUMBER
              ? "2"
              : "\"l\"")
          .append('}');
    }
    final boolean chunkedBefore =
        ChunkedBodyConfig.setEnabledForTesting(way == Way.WHOLE_CHUNKED || way == Way.BOUNDED_CHUNKED);
    try (var database = Databases.openJsonDatabase(directory)) {
      database.createResource(
          ResourceConfiguration.newBuilder("r")
                               .verifyChecksumsOnRead(way != Way.BOUNDED && way != Way.BOUNDED_CHUNKED)
                               .build());
      try (var session = database.beginResourceSession("r"); var wtx = session.beginNodeTrx()) {
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()));
        wtx.commit();
      }
    } finally {
      ChunkedBodyConfig.setEnabledForTesting(chunkedBefore);
    }
    return Databases.openJsonDatabase(directory).beginResourceSession("r");
  }

  @ParameterizedTest
  @EnumSource
  @SlottedPages("a page of rows has no text summary")
  void theKindsComeWithTheTextSummary(final Way way) throws Exception {
    try (JsonResourceSession session = store(way); var rtx = session.beginNodeReadOnlyTrx()) {
      final int text = rtx.keyForName("text");
      final int mixed = rtx.keyForName("mixed");
      final int open = rtx.keyForName("open");
      final int late = rtx.keyForName("late");
      final long lastPage = rtx.getMaxNodeKey() >> 10;
      assertTrue(lastPage >= 2, "fixture: several pages");
      Databases.clearGlobalCaches();
      if (way == Way.RESIDENT) {
        for (long key = 1; key <= rtx.getMaxNodeKey(); key += 1024) {
          assertTrue(rtx.moveTo(key));
        }
      }
      final long boundedBefore = AbstractReader.regionChunkHits();
      final StorageReads reads = new StorageReads(session);
      // Page 0 holds the document root as well, which was written before, so it has two fragments.
      for (long page = 1; page <= lastPage; page++) {
        try (RegionsOnlyPage regions = reads.page(page, SKETCH)) {
          assertNotNull(regions, "page " + page);
          final RegionTable table = regions.getRegionTable();
          assertTrue(table.knowsValueKinds(), "page " + page);
          assertTrue(table.holdsOnlyTextOrNull(text), "page " + page);
          assertTrue(table.holdsOnlyTextOrNull(open), "page " + page);
          assertFalse(table.holdsOnlyTextOrNull(mixed), "page " + page);
          assertEquals(page != 2, table.holdsOnlyTextOrNull(late), "page " + page);
        }
      }
      reads.close();
      assertEquals(way == Way.BOUNDED || way == Way.BOUNDED_CHUNKED,
          AbstractReader.regionChunkHits() - boundedBefore == lastPage, "read by the first bytes and the columns");
    }
  }

  @ParameterizedTest
  @EnumSource(names = {"BOUNDED", "WHOLE", "WHOLE_CHUNKED"})
  @SlottedPages("a page of rows has no columns beside its rows")
  void otherColumnsAreReadWithoutThem(final Way way) throws Exception {
    try (JsonResourceSession session = store(way)) {
      Databases.clearGlobalCaches();
      final StorageReads reads = new StorageReads(session);
      try (RegionsOnlyPage regions = reads.page(1, NAMES)) {
        assertNotNull(regions);
        assertFalse(regions.getRegionTable().knowsValueKinds());
      }
      reads.close();
    }
  }

  /** A page of rows has neither the columns nor the kinds. Whoever asks for them gets the rows by the read that follows. */
  @ParameterizedTest
  @EnumSource
  @Verifies("FMT-272")
  void aPageOfRowsIsReadWhole(final Way way) throws Exception {
    try (ForcedForms _ = ForcedForms.rows(); JsonResourceSession session = store(way)) {
      Databases.clearGlobalCaches();
      final StorageReads reads = new StorageReads(session);
      for (long page = 1; page <= 2; page++) {
        assertNull(reads.page(page, SKETCH), "page " + page);
        assertTrue(reads.hasRows(page), "page " + page);
      }
      reads.close();
    }
  }

  /** One storage reader of the newest revision. */
  private static final class StorageReads implements AutoCloseable {

    private final int revision;
    private final StorageEngineReader reader;

    private StorageReads(final JsonResourceSession session) {
      revision = session.getMostRecentRevisionNumber();
      reader = session.beginStorageEngineReader(revision);
    }

    private RegionsOnlyPage page(final long page, final int kinds) {
      return reader.getRecordPageRegionsOnly(new IndexLogKey(IndexType.DOCUMENT, page, 0, revision), kinds, 0);
    }

    private boolean hasRows(final long page) {
      final var found = reader.getRecordPage(new IndexLogKey(IndexType.DOCUMENT, page, 0, revision));
      return found != null && ((KeyValueLeafPage) found.page()).holdsRows();
    }

    @Override
    public void close() {
      reader.close();
    }
  }
}
