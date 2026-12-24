/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-241 and FMT-243: a lookup in the first page of the node-history index reads the pages it read
 * when the index had slotted pages, in every revision and under every versioning strategy.
 *
 * <p>
 * The regression this guards: a reader stops loading older fragments at a fragment that says
 * something of all 1,024 nodes. Node 0, the document root, has no history. A first page that said
 * nothing of it was never complete under the incremental strategy, so each lookup in it read older
 * fragments that could not add anything. The budgets are the reads counted with slotted pages
 * (commit {@code ec88c10}).
 */
@Verifies("FMT-241")
@Verifies("FMT-243")
@Isolated
final class NodeHistoryFirstPageWorkBudgetTest {

  private static final String RESOURCE = "resource";

  private static final int REVISIONS = 12;

  private static final long IN_FIRST_PAGE = 5;

  private static final WorkCounter PAGE_READS = EngineWorkCounters.SCRATCH_READ_BORROWS;

  private static final WorkCapture CAPTURE = WorkCapture.of(PAGE_READS);

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  /** Page reads of one cold lookup in revisions 1 to 12. */
  private static long[] budget(final VersioningType versioning) {
    return switch (versioning) {
      case FULL -> new long[] {2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2};
      case DIFFERENTIAL -> new long[] {3, 3, 2, 3, 3, 2, 3, 3, 2, 3, 3, 2};
      case INCREMENTAL -> new long[] {3, 3, 2, 3, 2, 3, 2, 3, 2, 3, 2, 3};
      case SLIDING_SNAPSHOT -> new long[] {3, 3, 4, 3, 3, 3, 3, 3, 3, 3, 3, 3};
    };
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aLookupInTheFirstPageReadsNoPageMoreThanInASlottedPage(final VersioningType versioning) throws Exception {
    final Path path = directory.resolve(versioning.name());
    write(path, versioning);
    final long[] reads = new long[REVISIONS];
    for (int revision = 1; revision <= REVISIONS; revision++) {
      reads[revision - 1] = pageReads(path, revision);
    }
    assertArrayEquals(budget(versioning), reads, "page reads per revision");
  }

  private static long pageReads(final Path path, final int revision) throws Exception {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
      final var looked = CAPTURE.call(() -> reader.getRecord(IN_FIRST_PAGE, IndexType.RECORD_TO_REVISIONS, 0));
      assertNotNull(looked.result());
      assertNull(reader.getRecord(0, IndexType.RECORD_TO_REVISIONS, 0), "the document root has no history");
      return looked.work().of(PAGE_READS);
    }
  }

  /** More than one index page; every later commit writes one node of the first. */
  private static void write(final Path path, final VersioningType versioning) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .storageType(StorageType.FILE_CHANNEL)
                                                              .versioningApproach(versioning)
                                                              .storeNodeHistory(true)
                                                              .build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        for (int member = 0; member < 2 * Constants.NDP_NODE_COUNT + 100; member++) {
          assertTrue(writer.moveTo(1));
          writer.insertObjectRecordAsFirstChild("m" + member, new StringValue("1"));
        }
        writer.commit();
        for (int revision = 2; revision <= REVISIONS; revision++) {
          assertTrue(writer.moveTo(IN_FIRST_PAGE));
          writer.setStringValue("r" + revision);
          writer.commit();
        }
      }
    }
  }
}
