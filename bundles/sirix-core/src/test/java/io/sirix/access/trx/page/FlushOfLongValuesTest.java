/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.page.SnapshotPageCounts;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-504: a page whose long values have no place in the file yet cannot be stored by a background
 * flush. It stays with the transaction until they have one, or until the commit stores it.
 */
@Isolated
@Verifies("TXN-504")
final class FlushOfLongValuesTest {

  private static final int VALUES = 6_000;

  private static final int LONG = 20_000;

  @TempDir
  Path root;

  private final boolean staging = NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS;

  @AfterEach
  void restore() {
    NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS = staging;
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aPageIsStoredOnceItsLongValuesAre(final VersioningType versioning) throws Exception {
    final SnapshotPageCounts before = SnapshotPageCounts.now(IndexType.DOCUMENT);
    assertCommitsLongValues(versioning);
    final SnapshotPageCounts counted = SnapshotPageCounts.now(IndexType.DOCUMENT).since(before);
    assertTrue(counted.deferred() > 0L);
    assertEquals(0L, counted.promoted());
    assertEquals(0L, counted.unresolved());
  }

  /** The storage takes no long value before the commit, so the flushes refuse the pages with one. */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aPageThatWasRefusedIsLeftToTheCommit(final VersioningType versioning) throws Exception {
    NodeStorageEngineWriter.STAGE_ADOPTED_OVERFLOW_CARRIERS = false;
    final long refusedBefore = BulkAdoptionDiagnostics.kvlEncodesDiscardedForUnresolvedCarriers();
    final SnapshotPageCounts before = SnapshotPageCounts.now(IndexType.DOCUMENT);
    assertCommitsLongValues(versioning);
    final long refused = BulkAdoptionDiagnostics.kvlEncodesDiscardedForUnresolvedCarriers() - refusedBefore;
    assertTrue(refused > 0L);
    assertEquals(new SnapshotPageCounts(0L, refused, refused),
        SnapshotPageCounts.now(IndexType.DOCUMENT).since(before));
  }

  private void assertCommitsLongValues(final VersioningType versioning) throws Exception {
    final Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE)
                             .storageType(StorageType.FILE_CHANNEL)
                             .versioningApproach(versioning));
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx(500, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        final long array = writer.getNodeKey();
        for (int value = 0; value < VALUES; value++) {
          writer.moveTo(array);
          writer.insertStringValueAsFirstChild(content(value));
        }
        writer.commit();
      }
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        assertEquals(VALUES, reader.getChildCount());
        boolean more = reader.moveToFirstChild();
        for (int value = VALUES - 1; value >= 0; value--) {
          assertTrue(more);
          assertEquals(content(value), reader.getValue());
          more = reader.moveToRightSibling();
        }
      }
    }
  }

  /** One value in 200 is too long for a record page. */
  private static String content(final int value) {
    if (value % 200 != 0) {
      return "v" + value;
    }
    final StringBuilder content = new StringBuilder();
    new Random(value).ints(LONG, ' ', '~').forEach(character -> content.append((char) character));
    return content.toString();
  }
}
