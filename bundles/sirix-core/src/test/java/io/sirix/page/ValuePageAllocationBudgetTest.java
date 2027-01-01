/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Windows;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * FMT-277: what a reader asks the value page for each document page, and what a writer asks it for
 * each run of keys, allocates 0 bytes, with a value page and without one.
 */
@Isolated
@Verifies("FMT-277")
final class ValuePageAllocationBudgetTest {

  private static final int OPERATIONS = 20_000;
  private static final int TABLES = 3;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void whatAReaderAsksForEachDocumentPageAllocatesNothing() throws Exception {
    try (final Database<JsonResourceSession> database = create();
        final JsonResourceSession session = database.beginResourceSession("resource")) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        writer.commit();
        for (int table = 0; table < TABLES; table++) {
          ValuePage.addSymbolTable(new byte[] {(byte) table}, writer.getStorageEngineWriter());
        }
        writer.commit();
      }
      for (int revision = 1; revision <= 2; revision++) {
        final long tables = revision == 1
            ? 0
            : TABLES;
        try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
          final Windows windows = ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER,
              "a look at the value page of revision " + revision, OPERATIONS, 3, (operations, plantedObjects) -> {
                long found = 0;
                for (int i = 0; i < operations; i++) {
                  final ValuePage page = reader.getValuePage(reader.getActualRevisionRootPage());
                  found += ValuePage.latestSymbolTable(page);
                  if (ValuePage.hasProjectionValues(page)) {
                    return -1;
                  }
                  if (i < plantedObjects) {
                    ZeroAllocationBudget.plant();
                  }
                }
                return found;
              });
          assertEquals(OPERATIONS * tables, windows.results()[0]);
        }
      }
    }
  }

  @Test
  void givingOutKeysForValuesAllocatesNothing() throws Exception {
    try (final Database<JsonResourceSession> database = create();
        final JsonResourceSession session = database.beginResourceSession("resource");
        final JsonNodeTrx transaction = session.beginNodeTrx()) {
      final StorageEngineWriter writer = transaction.getStorageEngineWriter();
      // The first key makes the page and its sub-trie.
      final long[] next = {ValuePage.reserveProjectionValueKeys(1, writer) + 1};
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a run of keys for values", OPERATIONS, 3,
          (operations, plantedObjects) -> {
            for (int i = 0; i < operations; i++) {
              if (ValuePage.reserveProjectionValueKeys(2, writer) != next[0]) {
                return -1;
              }
              next[0] += 2;
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return next[0];
          });
      assertEquals(next[0], ValuePage.reserveProjectionValueKeys(1, writer));
      transaction.rollback();
    }
  }

  private Database<JsonResourceSession> create() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("resource").storageType(StorageType.FILE_CHANNEL).build());
    return database;
  }
}
