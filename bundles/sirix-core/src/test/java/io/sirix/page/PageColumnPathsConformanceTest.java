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
import io.sirix.page.pax.BooleanRegion;
import io.sirix.page.pax.DoubleRegion;
import io.sirix.page.pax.NumberRegion;
import io.sirix.page.pax.RegionTable;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The columns of a page sort the values of its fields by the path of the field, and by its name where the resource keeps no
 * paths. Texts come back from their column as they were given, whatever their length.
 */
@SlottedPages("its columns of numbers with a fraction, of booleans and of texts, which a page of rows lays out in its own way")
final class PageColumnPathsConformanceTest {

  private static final int COLUMNS = 1 << RegionTable.KIND_DOUBLE | 1 << RegionTable.KIND_BOOLEAN;

  @TempDir
  Path directory;

  @AfterEach
  void closeStores() {
    Databases.clearGlobalCaches();
  }

  private void stored(final String document, final ResourceConfiguration.Builder settings,
      final Consumer<JsonNodeReadOnlyTrx> check) {
    final Path store = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      database.createResource(settings.versioningApproach(VersioningType.FULL).build());
      try (final JsonResourceSession session = database.beginResourceSession("r")) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
          writer.commit();
        }
        Databases.clearGlobalCaches();
        try (final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
          check.accept(cursor);
        }
      }
    }
  }

  /** The same name below two objects, so that its name alone does not say which path a field has. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void valuesAreSortedByPathOrByNameWhereNoPathsAreKept(final boolean paths) {
    final StringBuilder document = new StringBuilder("[");
    for (int i = 0; i < 40; i++) {
      document.append(i == 0 ? "" : ",").append("{\"p\":{\"v\":").append(i).append(".25,\"b\":").append(i % 3 == 0)
          .append("},\"q\":{\"v\":-").append(i).append(".5,\"b\":").append(i % 2 == 0).append("}}");
    }
    stored(document.append(']').toString(), ResourceConfiguration.newBuilder("r").buildPathSummary(paths), cursor -> {
      final Map<Integer, List<Double>> numbers = new TreeMap<>();
      final Map<Integer, List<Boolean>> truths = new TreeMap<>();
      for (long key = 1; key <= cursor.getMaxNodeKey(); key++) {
        assertTrue(cursor.moveTo(key), "node " + key);
        if (!cursor.getKind().isFusedAnyNamed()) {
          continue;
        }
        final int tag = paths ? (int) cursor.getPathNodeKey() : cursor.getNameKey();
        if (cursor.isNumberValue()) {
          numbers.computeIfAbsent(tag, _ -> new ArrayList<>()).add(cursor.getNumberValue().doubleValue());
        } else if (cursor.isBooleanValue()) {
          truths.computeIfAbsent(tag, _ -> new ArrayList<>()).add(cursor.getBooleanValue());
        }
      }
      assertEquals(paths ? 2 : 1, numbers.size());
      assertEquals(paths ? 2 : 1, truths.size());
      final IndexLogKey page = new IndexLogKey(IndexType.DOCUMENT, 0, 0, cursor.getRevisionNumber());
      try (final RegionsOnlyPage columns = cursor.getStorageEngineReader().getRecordPageRegionsOnly(page, COLUMNS, 0)) {
        assertNotNull(columns, "the page has no columns");
        assertEquals(numbers, numbers(columns.regionPayload(RegionTable.KIND_DOUBLE), paths));
        assertEquals(truths, truths(columns.regionPayload(RegionTable.KIND_BOOLEAN), paths));
      }
    });
  }

  private static byte tagKind(final boolean paths) {
    return paths ? NumberRegion.TAG_KIND_PATH_NODE : NumberRegion.TAG_KIND_NAME;
  }

  private static Map<Integer, List<Double>> numbers(final MemorySegment column, final boolean paths) {
    assertNotNull(column);
    final DoubleRegion.Header header = new DoubleRegion.Header().parseInto(column);
    assertEquals(tagKind(paths), header.tagKind);
    final Map<Integer, List<Double>> values = new TreeMap<>();
    for (int tag = 0; tag < header.dictSize; tag++) {
      final List<Double> ofTag = new ArrayList<>();
      for (int i = 0; i < header.tagCount[tag]; i++) {
        ofTag.add(DoubleRegion.decodeValueAt(column, header, tag, i));
      }
      values.put(header.dict[tag], ofTag);
    }
    return values;
  }

  private static Map<Integer, List<Boolean>> truths(final MemorySegment column, final boolean paths) {
    assertNotNull(column);
    final BooleanRegion.Header header = new BooleanRegion.Header().parseInto(column);
    assertEquals(tagKind(paths), header.tagKind);
    final Map<Integer, List<Boolean>> values = new TreeMap<>();
    for (int tag = 0; tag < header.dictSize; tag++) {
      final List<Boolean> ofTag = new ArrayList<>();
      for (int i = 0; i < header.tagCount[tag]; i++) {
        ofTag.add(BooleanRegion.decodeAt(column, header, header.tagStart[tag] + i));
      }
      values.put(header.dict[tag], ofTag);
    }
    return values;
  }

  /** From texts that stay in their record to those that are too long for one and get a page of their own. */
  @Test
  void textsOfEachLengthComeBackAsTheyWereGiven() {
    final List<String> texts = new ArrayList<>();
    for (int length = 0; length <= PageConstants.MAX_RECORD_SIZE + 2; length += length < 900 ? 90 : 1) {
      texts.add(String.valueOf((char) ('a' + length % 26)).repeat(length));
    }
    final StringBuilder document = new StringBuilder("[0");
    texts.forEach(text -> document.append(",{\"s\":\"").append(text).append("\"}"));
    stored(document.append(']').toString(), ResourceConfiguration.newBuilder("r"), cursor -> {
      final List<String> found = new ArrayList<>();
      for (long key = 1; key <= cursor.getMaxNodeKey(); key++) {
        assertTrue(cursor.moveTo(key), "node " + key);
        if (cursor.isStringValue()) {
          found.add(cursor.getValue());
        }
      }
      assertEquals(texts, found);
    });
  }
}
