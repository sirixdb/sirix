package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.page.pax.ObjectKeyNameKeyRegion;
import io.sirix.page.pax.RecordOrdinalRegion;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A page that is put together from the fragments of several revisions gets its columns anew. Its column of fields says of each
 * field which name it has and to which object it belongs, as the records themselves do.
 */
@SlottedPages("the columns of names and of objects, which a page of rows does not have")
final class MergedPageFieldColumnConformanceTest {

  private static final int OBJECTS = 1_000;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  private static void write(final JsonResourceSession session) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      final StringBuilder document = new StringBuilder("[0");
      for (int i = 0; i < OBJECTS; i++) {
        document.append(",{\"n\":").append(i).append(",\"t\":\"text\",\"o\":{\"b\":true},\"z\":null,\"a\":[1]}");
      }
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document.append(']').toString()));
    }
    for (int revision = 0; revision < 2; revision++) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        for (long key = 100L + revision; key < 5_000; key += 97) {
          if (writer.moveTo(key) && writer.isNumberValue()) {
            writer.setNumberValue(revision - 7);
          }
        }
        writer.commit();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void theFieldsOfAMergedPageBelongToTheObjectsOfTheirRecords(final VersioningType versioning) {
    final Path store = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder("r").versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        write(session);
        Databases.clearGlobalCaches();
        try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
          int spanning = 0;
          for (int pageKey = 0; pageKey < 5; pageKey++) {
            spanning += compare(cursor, pageKey);
          }
          assertTrue(spanning > 0, "no object of the document begins on one page and ends on the next");
        }
      }
    }
  }

  /** @return the fields at the start of the page whose object is on the page in front */
  private static int compare(final JsonNodeReadOnlyTrx cursor, final int pageKey) {
    final KeyValueLeafPage page = (KeyValueLeafPage) cursor.getStorageEngineReader()
        .getRecordPage(new IndexLogKey(IndexType.DOCUMENT, pageKey, -1, cursor.getRevisionNumber())).page();
    final MemorySegment names = page.regionPayload(RegionTable.KIND_OBJECT_KEY_NAMEKEY);
    final MemorySegment ordinals = page.regionPayload(RegionTable.KIND_RECORD_ORDINAL);
    assertNotNull(names);
    assertNotNull(ordinals, "page " + pageKey + " does not say which object a field belongs to");
    final RecordOrdinalRegion.Header header = new RecordOrdinalRegion.Header().parseInto(ordinals);
    assertNotNull(header);
    final long firstKey = (long) pageKey << Constants.NDP_NODE_COUNT_EXPONENT;
    final Map<Long, Integer> objects = new HashMap<>();
    int fields = 0;
    int spanning = 0;
    for (int slot = 0; slot < Constants.NDP_NODE_COUNT; slot++) {
      final long key = firstKey + slot;
      if (!cursor.moveTo(key) || !cursor.getKind().isFusedAnyNamed()) {
        continue;
      }
      final String field = "node " + key;
      final long parent = cursor.getParentKey();
      assertEquals(parent, page.getObjectKeyParentKeyFromSlot(slot, key), field);
      assertEquals(cursor.getNameKey(), ObjectKeyNameKeyRegion.nameKeyForSlot(names, slot), field);
      if (parent < firstKey) {
        spanning++;
        assertEquals(-1, RecordOrdinalRegion.ordinalAt(ordinals, header, fields), field);
      } else {
        final int next = objects.size();
        assertEquals(objects.computeIfAbsent(parent, _ -> next), RecordOrdinalRegion.ordinalAt(ordinals, header, fields), field);
      }
      fields++;
    }
    assertEquals(fields, header.okCount);
    assertEquals(spanning, header.skipCount);
    assertEquals(objects.size(), header.recordCount);
    return spanning;
  }
}
