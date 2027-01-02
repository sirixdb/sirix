package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.StringReader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-314: the samples for the symbol table that a flush takes leave the pages as they are. A long
 * value keeps the overflow page it has, and the page names it when it is written.
 */
@Verifies("TXN-314")
final class SymbolTableSampleOfLongValuesTest {

  private static final int RECORDS = 9_000;
  private static final int CHUNK_BYTES = 16 * 1024;
  private static final int BUILDERS = 2;

  @TempDir
  Path directory;

  @AfterEach
  void restoreBound() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void aBulkLoadKeepsLongValuesInEveryVersioning(final StorageType storage) {
    for (final VersioningType versioning : VersioningType.values()) {
      bulkLoad(versioning.name(), storage, versioning, 2_000);
    }
  }

  /** Values at and around the length that lies beside its page, and one longer than any page. */
  @ParameterizedTest
  @ValueSource(ints = {900, 1_000, 1_023, 1_024, 1_100, 70_000})
  void aBulkLoadKeepsValuesOfEveryLength(final int length) {
    bulkLoad("length" + length, StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT, length);
  }

  private void bulkLoad(final String name, final StorageType storage, final VersioningType versioning,
      final int length) {
    StorageEpochTestSupport.setPlainTransactionBound(StorageEpochTestSupport.IMPORT_BOUND);
    final List<String> values = values(length, length > 10_000
        ? 1_500
        : 300);
    inResource(name, storage, versioning, StringCompressionType.FSST, session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        ParallelBulkJsonImporter.assemble(trx, new StringReader(json(values)), CHUNK_BYTES, BUILDERS);
        assertTrue(StorageEpochTestSupport.rotatedEpochs(trx) > 1, "the load was flushed");
        trx.commit();
      }
    });
    assertValues(name, values);
  }

  /**
   * A flush writes the long values of the pages it takes. Those of a page that it holds back or that
   * changes again are not written anew because samples were taken.
   */
  @Test
  void samplesDoNotWriteLongValuesAgain() {
    final long raw = longValuesWritten(StringCompressionType.NONE);
    assertTrue(raw > 0, "a flush wrote long values");
    assertEquals(raw, longValuesWritten(StringCompressionType.FSST));
  }

  /**
   * A later revision that changes a page names its long values where they are; these fit into no
   * page.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aLaterRevisionNamesTheLongValuesThatAreStored(final boolean flushed) {
    final List<String> values = values(20_000, 100);
    final String name = "later" + flushed;
    inResource(name, StorageType.FILE_CHANNEL, VersioningType.FULL, StringCompressionType.FSST, session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json(values)), JsonNodeTrx.Commit.NO);
        trx.commit();
        final Map<Long, Long> places = placesOfLongValues(session, 1);
        assertTrue(places.size() > 1, "long values on the page");
        moveToShortValueOfThirdRecord(trx);
        values.set(2, "changed");
        trx.setStringValue(values.get(2));
        if (flushed) {
          StorageEpochTestSupport.flush(trx);
        }
        trx.commit();
        assertEquals(places, placesOfLongValues(session, 2));
      }
    });
    assertValues(name, values);
  }

  /** Where the long values of the first record page lie, by their node keys. */
  private static Map<Long, Long> placesOfLongValues(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
      final KeyValueLeafPage page =
          (KeyValueLeafPage) trx.getStorageEngineReader()
                                .getRecordPage(new IndexLogKey(IndexType.DOCUMENT, 0, 0, revision))
                                .page();
      final Map<Long, Long> places = new TreeMap<>();
      page.getReferencesMap().forEach((key, reference) -> places.put(key, reference.getKey()));
      return places;
    }
  }

  private static void moveToShortValueOfThirdRecord(final JsonNodeTrx trx) {
    assertTrue(trx.moveToDocumentRoot() && trx.moveToFirstChild() && trx.moveToFirstChild() && trx.moveToRightSibling()
        && trx.moveToRightSibling() && trx.moveToFirstChild());
  }

  private long longValuesWritten(final StringCompressionType compression) {
    final long before = BulkAdoptionDiagnostics.carriersStaged();
    final List<String> values = values(2_000, 50);
    inResource(compression.name(), StorageType.FILE_CHANNEL, VersioningType.SLIDING_SNAPSHOT, compression, session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json(values)), JsonNodeTrx.Commit.NO);
        for (int flush = 0; flush < 6; flush++) {
          StorageEpochTestSupport.flush(trx);
          moveToShortValueOfThirdRecord(trx);
          values.set(2, "changed " + flush);
          trx.setStringValue(values.get(2));
        }
        trx.commit();
      }
    });
    final long written = BulkAdoptionDiagnostics.carriersStaged() - before;
    assertValues(compression.name(), values);
    return written;
  }

  /**
   * Short texts a symbol table pays for, and at every {@code distance}-th place one of
   * {@code length}.
   */
  private static List<String> values(final int length, final int distance) {
    final List<String> values = new ArrayList<>(RECORDS);
    for (int i = 0; i < RECORDS; i++) {
      final StringBuilder value = new StringBuilder("https://sirix.io/records/common-prefix/").append(i);
      while (i % distance == 1 && value.length() < length) {
        value.append("/temporal/").append(value.length());
      }
      value.setLength(i % distance == 1
          ? length
          : value.length());
      values.add(value.toString());
    }
    return values;
  }

  private static String json(final List<String> values) {
    final StringBuilder json = new StringBuilder(RECORDS * 64).append('[');
    for (int i = 0; i < values.size(); i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"s\":\"").append(values.get(i)).append("\"}");
    }
    return json.append(']').toString();
  }

  private void inResource(final String name, final StorageType storage, final VersioningType versioning,
      final StringCompressionType compression, final Consumer<JsonResourceSession> work) {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(storage)
                                                   .versioningApproach(versioning)
                                                   .hashType(HashType.NONE)
                                                   .stringCompressionType(compression)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        work.accept(session);
      }
    }
    Databases.clearGlobalCaches();
  }

  private void assertValues(final String name, final List<String> values) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve(name));
        JsonResourceSession session = database.beginResourceSession("resource");
        JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx()) {
      assertTrue(trx.moveToDocumentRoot() && trx.moveToFirstChild() && trx.moveToFirstChild());
      for (int i = 0; i < values.size(); i++) {
        final long record = trx.getNodeKey();
        assertTrue(trx.moveToFirstChild());
        assertEquals(values.get(i), trx.getValue(), name + ", record " + i);
        assertTrue(trx.moveTo(record));
        assertEquals(i < values.size() - 1, trx.moveToRightSibling(), name + ", after record " + i);
      }
      assertFalse(trx.hasRightSibling());
    }
  }
}
