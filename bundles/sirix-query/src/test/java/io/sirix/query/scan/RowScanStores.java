/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** A store of each form with the same records, for the budgets of scans. */
final class RowScanStores {

  static final String RECORD = "jn:doc('db','r')[]";
  static final int NAMES = 9;

  private RowScanStores() {}

  /**
   * Records of three shapes, as every third has no date and every fifth a list, with a value of each
   * class.
   */
  private static String document(final int records) {
    final StringBuilder json = new StringBuilder(records * 160).append('[');
    for (int i = 0; i < records; i++) {
      json.append(i == 0
          ? "{"
          : ",{")
          .append("\"id\":")
          .append(i)
          .append(",\"name\":\"name ")
          .append(i % NAMES)
          .append("\",\"own\":\"text ")
          .append(i * 7_919L % 100_003)
          .append("\",\"price\":")
          .append(i % 97)
          .append('.')
          .append(10 + i % 89)
          .append(",\"on\":")
          .append(i % 2 == 0);
      if (i % 3 != 0) {
        json.append(",\"at\":\"2024-03-").append(10 + i % 20).append('"');
      }
      if (i % 5 == 0) {
        json.append(",\"list\":[1,2]");
      }
      json.append('}');
    }
    return json.append(']').toString();
  }

  private static void write(final Path location, final int records) {
    try (var store = BasicJsonDBStore.newBuilder().location(location).storageType(StorageType.FILE_CHANNEL).build();
        var context =
            SirixQueryContext.createWithJsonStoreAndCommitStrategy(store, SirixQueryContext.CommitStrategy.AUTO);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      new Query(chain, "jn:store('db','r','" + document(records) + "')").evaluate(context);
    }
    clearCaches();
  }

  static void writeSlotted(final Path location, final int records) {
    try (final ForcedForms _ = ForcedForms.slotted()) {
      write(location, records);
    }
  }

  static void writeRows(final Path location, final int records) {
    final long rowPages = ForcedForms.rowPages();
    try (final ForcedForms _ = ForcedForms.rows()) {
      write(location, records);
    }
    assertTrue(ForcedForms.rowPages() - rowPages > records / 200,
        "too few row pages: " + ForcedForms.declined());
  }

  /** One page of rows, then so many slotted ones, and so on. */
  static void writeMixed(final Path location, final int records, final int slottedBetween) {
    final long rowPages = ForcedForms.rowPages();
    final long slottedPages = ForcedForms.slottedPages();
    try (final ForcedForms _ = ForcedForms.on((pageKey, _) -> pageKey % (slottedBetween + 1) == 0)) {
      write(location, records);
    }
    assertTrue(ForcedForms.rowPages() > rowPages + 2 && ForcedForms.slottedPages() > slottedPages + 2,
        "one form only: " + ForcedForms.declined());
  }

  static void clearCaches() {
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }
}
