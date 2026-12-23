/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.projection.DictionaryFixture;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-308: what a transaction writes for a global value dictionary depends on the values it adds
 * and not on how often it flushed its log.
 *
 * <p>
 * The counted work is the dictionary records a transaction leaves in the store, whether a reader
 * can still reach them or not, and the bytes it appends to the data file. The same records go in
 * twice, with many flushes and with few. The flush counts are asserted, so that a change which
 * stops flushing cannot turn this into a comparison of two equal runs.
 */
@Isolated
final class GlobalValueDictionaryWriteWorkBudgetTest {

  private static final int FEW_FLUSHES = 1 << 20;
  private static final int MANY_FLUSHES = 2_048;
  /**
   * Records in a row with the same value: the first 32,768 records then stay below one generation.
   */
  private static final int RUN = 3;
  private static final String FIELD = "code";

  @TempDir
  Path temporary;

  private String priorMode;

  @BeforeEach
  void setUp() {
    priorMode = DictionaryFixture.forceGlobalDictionaries();
  }

  @AfterEach
  void tearDown() {
    DictionaryFixture.restoreMode(priorMode);
    Databases.getGlobalBufferManager().clearAllCaches();
  }

  @Test
  @DisplayName("FMT-308: a load writes each lookup entry once, however often it flushes")
  void loadWritesEachLookupEntryOnce() throws Exception {
    final int values = 16_000;
    final String json = DictionaryFixture.array(FIELD, values(0, values, RUN));
    final Path seldom = created("seldom");
    final int fewest = DictionaryFixture.load(seldom, json, FEW_FLUSHES, FIELD);
    final Path often = created("often");
    final int most = DictionaryFixture.load(often, json, MANY_FLUSHES, FIELD);
    assertTrue(2 * fewest <= most && most >= 40,
        "the two loads must differ in their flushes: " + fewest + " and " + most);

    final Map<String, Integer> records = DictionaryFixture.writtenRecords(often);
    assertLookupRecordsWithin(values, records);
    assertEquals(DictionaryFixture.writtenRecords(seldom), records, "the flushes add no dictionary record");
    final long seldomBytes = DictionaryFixture.writtenBytes(seldom);
    final long oftenBytes = DictionaryFixture.writtenBytes(often);
    // The records of the document fill other pages when the log is flushed elsewhere.
    assertTrue(oftenBytes <= seldomBytes + seldomBytes / 5,
        fewest + " flushes: " + seldomBytes + " B, " + most + " flushes: " + oftenBytes + " B");
  }

  @Test
  @DisplayName("FMT-308: the bound holds for a load of several generations and lookup slices")
  void largeLoadStaysWithinTheBound() throws Exception {
    final int values = 40_000;
    final Path store = created("large");
    final int flushes =
        DictionaryFixture.load(store, DictionaryFixture.array(FIELD, values(0, values, RUN)), MANY_FLUSHES, FIELD);
    assertTrue(flushes >= 80, "the load must flush often: " + flushes);

    final Map<String, Integer> records = DictionaryFixture.writtenRecords(store);
    assertLookupRecordsWithin(values, records);
    // Three generations of values: each may write its last block and last id bucket again.
    final int generations = values / 16_384 + 1;
    assertTrue(records.get("ValueDictionaryValueBucketNode") <= values / 256 + 1 + generations,
        "an id bucket is written again only where a generation ends: " + records);
  }

  @Test
  @DisplayName("FMT-308: maintenance of an existing projection writes no more for many flushes than for one")
  void maintenanceDoesNotCopyTheIndexPerFlush() throws Exception {
    final int stored = 3_000;
    final int added = 3_000;
    final Path once = created("maintained-once");
    DictionaryFixture.load(once, DictionaryFixture.array(FIELD, values(0, stored, 1)), FEW_FLUSHES, FIELD);
    final Path often = created("maintained-often");
    DictionaryFixture.load(often, DictionaryFixture.array(FIELD, values(0, stored, 1)), FEW_FLUSHES, FIELD);

    assertEquals(0, appendAll(once, values(stored, stored + added, 1), FEW_FLUSHES));
    final int flushes = appendAll(often, values(stored, stored + added, 1), MANY_FLUSHES / 4);
    assertTrue(flushes >= 10, "the second transaction must flush several times, was " + flushes);

    final Map<String, Integer> onceRecords = DictionaryFixture.writtenRecords(once);
    final Map<String, Integer> oftenRecords = DictionaryFixture.writtenRecords(often);
    // Rows are readable inside the transaction after each flush, so their values are written there:
    // a flush may write its last block, its last id bucket and the three nodes above it again.
    assertTrue(lookupRecords(oftenRecords) <= lookupRecords(onceRecords) + 3 * flushes,
        "the lookup index is extended once per commit: " + onceRecords + " / " + oftenRecords);
    assertTrue(total(oftenRecords) <= total(onceRecords) + 5 * flushes,
        "a flush costs its last value block and the path above it: " + onceRecords + " / " + oftenRecords);
  }

  private Path created(final String name) {
    final Path database = temporary.resolve(name);
    DictionaryFixture.create(database, VersioningType.SLIDING_SNAPSHOT);
    return database;
  }

  /** Append the values in one transaction and return how often it flushed. */
  private static int appendAll(final Path database, final List<String> values, final int epochNodes) {
    try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
        final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx(epochNodes, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
      for (final String value : values) {
        DictionaryFixture.append(writer, DictionaryFixture.record(FIELD, value));
      }
      final int flushes = StorageEpochTestSupport.rotatedEpochs(writer);
      writer.commit();
      return flushes;
    }
  }

  private static void assertLookupRecordsWithin(final int values, final Map<String, Integer> records) {
    final long bound =
        values + Math.min(values, 65_536) + Math.min(values, 256) + 1L + 2L * Math.ceilDiv(values, 8_192);
    // The three upper levels of the id directory are radix nodes too; these loads need three of them
    // per generation.
    final long idDirectoryNodes = 3L * (values / 16_384 + 1);
    assertTrue(lookupRecords(records) <= bound + idDirectoryNodes,
        "lookup records for " + values + " values must stay within " + bound + ": " + records);
    assertTrue(records.get("ValueDictionaryHashBucketNode") <= values, "a bucket is written once: " + records);
  }

  private static int lookupRecords(final Map<String, Integer> records) {
    return records.get("ValueDictionaryHashBucketNode") + records.get("ValueDictionaryRadixNode");
  }

  private static long total(final Map<String, Integer> records) {
    return records.values().stream().mapToLong(Integer::longValue).sum();
  }

  private static List<String> values(final int from, final int to, final int run) {
    final List<String> values = new ArrayList<>((to - from) * run);
    for (int value = from; value < to; value++) {
      final String text = DictionaryFixture.value("code", value);
      for (int repeat = 0; repeat < run; repeat++) {
        values.add(text);
      }
    }
    return values;
  }
}
