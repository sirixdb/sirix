/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.io.Reader;
import io.sirix.io.StorageType;
import io.sirix.node.ValueDictionaryHeaderNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.page.NamePage;
import io.sirix.page.ValuePage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A resource with an array of records and a projection over its string fields, each kept in a
 * global value dictionary. The tests of FMT-307 and FMT-308 load it, change it and ask any revision
 * for its dictionaries.
 */
public final class DictionaryFixture {

  public static final String RESOURCE = "records";
  private static final int INDEX = 0;
  /** Characters per imported chunk: a few hundred records, so a load crosses many flush points. */
  private static final int CHUNK_CHARS = 1 << 13;
  private static final int WORKERS = 2;
  private static final String MODE = "sirix.projection.globalDict";

  private DictionaryFixture() {
    throw new AssertionError("no instances");
  }

  /** Keep every string field in a global dictionary, whatever its values; returns the prior mode. */
  public static String forceGlobalDictionaries() {
    final String prior = System.getProperty(MODE);
    System.setProperty(MODE, "always");
    return prior;
  }

  public static void restoreMode(final String prior) {
    if (prior == null) {
      System.clearProperty(MODE);
    } else {
      System.setProperty(MODE, prior);
    }
  }

  public static void create(final java.nio.file.Path database, final VersioningType versioning) {
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database)) {
      db.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                             .storageType(StorageType.FILE_CHANNEL)
                                             .versioningApproach(versioning)
                                             .useDeweyIDs(false)
                                             .hashType(HashType.NONE)
                                             .storeNodeHistory(false)
                                             .buildPathSummary(true)
                                             .build());
    }
  }

  /** Arm the projection over {@code fields} on an empty resource. */
  public static void arm(final JsonResourceSession session, final JsonNodeTrx writer, final String... fields) {
    final List<Path<QNm>> paths = new ArrayList<>();
    for (final String field : fields) {
      paths.add(Path.parse("/[]/" + field, PathParser.Type.JSON));
    }
    final Type[] types = new Type[fields.length];
    Arrays.fill(types, Type.STR);
    final IndexDef definition = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON), paths,
        List.of(types), INDEX, IndexDef.DbType.JSON);
    ((JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber())).createProjectionIndexAtLoadStart(
        definition, writer, -1L);
  }

  /**
   * Load {@code json}, an array, in one transaction that flushes its log every {@code epochNodes}
   * nodes, the way the bulk loaders do; returns how often it flushed before the commit.
   */
  public static int load(final java.nio.file.Path database, final String json, final int epochNodes,
      final String... fields) {
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(epochNodes, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      arm(session, writer, fields);
      importArray(writer, json);
      final int flushes = StorageEpochTestSupport.rotatedEpochs(writer);
      writer.commit();
      return flushes;
    }
  }

  static void importArray(final JsonNodeTrx writer, final String json) {
    ParallelBulkJsonImporter.assembleBytes(writer, new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)),
        CHUNK_CHARS, WORKERS);
  }

  /** Append one record to the top-level array. */
  public static void append(final JsonNodeTrx writer, final String record) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
    writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(record), JsonNodeTrx.Commit.NO);
  }

  /**
   * Value {@code number} of the family {@code prefix}. Its ending is scrambled, because the hashes of
   * names that count up lie side by side and would reach only a corner of the lookup index.
   */
  public static String value(final String prefix, final int number) {
    long mixed = (number + 1L) * 0x9E3779B97F4A7C15L;
    mixed = (mixed ^ (mixed >>> 32)) * 0xBF58476D1CE4E5B9L;
    return prefix + '-' + number + '-' + Long.toHexString(mixed ^ (mixed >>> 29));
  }

  public static String record(final String field, final String value) {
    return "{\"" + field + "\":\"" + value + "\"}";
  }

  /** The array of one-field records that holds {@code values} in order. */
  public static String array(final String field, final List<String> values) {
    final StringBuilder json = new StringBuilder(values.size() * 24).append('[');
    for (int index = 0; index < values.size(); index++) {
      json.append(index == 0
          ? ""
          : ",").append(record(field, values.get(index)));
    }
    return json.append(']').toString();
  }

  /** Header keys by column, or {@code null} while the projection has no live metadata. */
  static long[] headerKeys(final StorageEngineReader reader) {
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, INDEX));
    return metadata == null || metadata.isStale()
        ? null
        : metadata.valueDictionaryHeaderKeys();
  }

  /** The values of one column's dictionary by id, after checking every promise of FMT-307 for it. */
  static List<String> checkedValues(final StorageEngineReader reader, final int column) {
    final long[] headerKeys = headerKeys(reader);
    assertNotNull(headerKeys, "a published projection names its dictionaries");
    final ValueDictionaryHeaderNode header = GlobalValueDictionary.header(headerKeys[column], reader);
    assertNotNull(header);
    assertTrue(header.supportsValueProbe(), "a published dictionary answers a lookup by value");
    final List<String> values = new ArrayList<>(header.getEntryCount());
    for (int id = 1; id <= header.getEntryCount(); id++) {
      final String value = GlobalValueDictionary.value(headerKeys[column], id, reader);
      assertNotNull(value, "id " + id + " has a value");
      assertEquals(id, GlobalValueDictionary.probe(headerKeys[column], value.getBytes(StandardCharsets.UTF_8), reader),
          "the lookup finds " + value);
      values.add(value);
    }
    assertEquals(values.size(), new HashSet<>(values).size(), "no value has two ids");
    assertEquals(GlobalValueDictionary.ID_ABSENT,
        GlobalValueDictionary.probe(headerKeys[column], "never stored".getBytes(StandardCharsets.UTF_8), reader),
        "a complete lookup index proves absence");
    return values;
  }

  /**
   * Check column {@code column} of one published revision against the values of its rows in document
   * order: each row leads to its value, and the ids follow the first occurrence of each value.
   */
  static void assertRows(final JsonResourceSession session, final int revision, final int column,
      final List<String> rows) {
    try (final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx(revision)) {
      final StorageEngineReader reader = transaction.getStorageEngineReader();
      final List<String> values = checkedValues(reader, column);
      assertEquals(List.copyOf(new LinkedHashSet<>(rows)), values, "values of revision " + revision + " by id");
      assertEquals(rows, rowValues(reader, column, values), "rows of revision " + revision);
    }
  }

  /**
   * The value of every projected row, by record key, which is document order for appended records.
   */
  private static List<String> rowValues(final StorageEngineReader reader, final int column, final List<String> values) {
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(reader, INDEX));
    assertNotNull(metadata);
    final Map<Long, String> rows = new TreeMap<>();
    for (int slot = 1; slot <= metadata.rowGroupCount(); slot++) {
      final byte[] bytes = ProjectionIndexHOTStorage.readRowGroupFromColumnSegmentSlots(reader, INDEX, slot);
      assertNotNull(bytes, "row group " + slot);
      final ProjectionIndexRowGroupPage page = ProjectionIndexRowGroupPage.deserialize(bytes);
      final long[] recordKeys = page.recordKeys();
      final long[] ids = page.numericColumn(column);
      for (int row = 0; row < page.getRowCount(); row++) {
        rows.put(recordKeys[row], values.get(Math.toIntExact(ids[row]) - 1));
      }
    }
    return List.copyOf(rows.values());
  }

  /** Dictionary records the latest revision can address, reachable or not, counted by class name. */
  public static Map<String, Integer> writtenRecords(final java.nio.file.Path database) {
    final Map<String, Integer> records = new TreeMap<>();
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx()) {
      final StorageEngineReader reader = transaction.getStorageEngineReader();
      final ValuePage valuePage = reader.getValuePage(reader.getActualRevisionRootPage());
      final long last = valuePage == null
          ? 0L
          : valuePage.getLargestKey(ValuePage.PROJECTION_VALUES);
      for (long key = 1; key <= last; key++) {
        final DataRecord record = ValuePage.projectionValue(key, reader);
        assertFalse(record == null, "no reserved key is left without a record: " + key);
        records.merge(record.getClass().getSimpleName(), 1, Integer::sum);
      }
      assertEquals(0L, last == 0
          ? 0L
          : last - records.values().stream().mapToLong(Integer::longValue).sum());
    }
    return records;
  }

  /**
   * Bytes the resource's data file holds up to the root of its latest revision, which a commit writes
   * last. The file itself is longer, because it grows ahead of the writes.
   */
  public static long writtenBytes(final java.nio.file.Path database) {
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(RESOURCE);
        final Reader reader = StorageType.FILE_CHANNEL.getInstance(session.getResourceConfig()).createReader()) {
      return reader.getRevisionFileData(session.getMostRecentRevisionNumber()).offset();
    }
  }
}
