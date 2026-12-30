/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.io.StorageType;
import io.sirix.page.ForcedForms;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import java.util.function.IntPredicate;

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

  /** A revision with all records and some that change a number on each page and remove a record, with the pages of a revision in one form. */
  static void writeChains(final Path location, final int records, final VersioningType versioning,
      final int commits, final IntPredicate rows) {
    writeChains(location, records, versioning, commits, (_, revision) -> rows.test(revision));
  }

  /** The same with the form of each page, or with other bytes than the writer made. */
  static void writeChains(final Path location, final int records, final VersioningType versioning, final int commits,
      final ForcedForms.Choice choice) {
    try (final ForcedForms _ = ForcedForms.on(choice)) {
      write(location, document(records), versioning, commits, true);
    }
  }

  /** @param summary whether the store knows its paths, so that a scan need not look at the ancestors of a record */
  static void write(final Path location, final String json, final VersioningType versioning, final int commits,
      final boolean summary) {
    final Path database = location.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(database));
    try (final Database<JsonResourceSession> open = Databases.openJsonDatabase(database)) {
      open.createResource(ResourceConfiguration.newBuilder("r")
                                               .versioningApproach(versioning)
                                               .maxNumberOfRevisionsToRestore(commits + 2)
                                               .buildPathSummary(summary)
                                               .build());
      try (final JsonResourceSession session = open.beginResourceSession("r");
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json));
        for (int commit = 1; commit <= commits; commit++) {
          change(writer, commit);
          writer.commit();
        }
      }
    }
    clearCaches();
  }

  /** The first number of each hundredth record gets another value, and the record behind it goes. */
  private static void change(final JsonNodeTrx writer, final int commit) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    boolean found = writer.moveToFirstChild();
    for (int recordIndex = 0; found; recordIndex++) {
      final long key = writer.getNodeKey();
      if (recordIndex % 100 == commit * 9) {
        writer.moveToFirstChild();
        writer.setNumberValue(recordIndex * 7 % 1_400);
        writer.moveTo(key);
        writer.moveToRightSibling();
        writer.remove();
        writer.moveTo(key);
      }
      found = writer.moveToRightSibling();
    }
  }

  static void clearCaches() {
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }
}
