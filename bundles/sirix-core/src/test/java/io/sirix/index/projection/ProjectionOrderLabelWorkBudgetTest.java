/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.access.Databases;
import io.sirix.index.projection.ProjectionOrderHistory.Layout;
import io.sirix.index.projection.ProjectionOrderHistory.Setup;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Work budget for keeping a projection in document order (FMT-310 clauses 4 and 5): how many rows a
 * history relabels that it neither inserted nor moved, and how many row groups a commit rewrites.
 *
 * <p>
 * Each relabelled row leaves its row group and enters it again, so it costs what a moved row costs.
 */
@Isolated
@Verifies("FMT-310")
final class ProjectionOrderLabelWorkBudgetTest {

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  /**
   * The worst place for one record at a time: each one halves what is left between its neighbours. A
   * cluster is relabelled only after an eighth of its bound was placed, on each of six widths.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 3})
  void aSplitPlaceRelabelsABoundedNumberOfRowsPerPlacedRow(final int insertsPerCommit) {
    try (ProjectionOrderHistory history =
        ProjectionOrderHistory.create(directory.resolve("db"), Setup.of(Layout.RECORDS, 2))) {
      for (int insert = 0; insert < 900; insert++) {
        history.insert(1 + (insert + 1) / 2, 1);
        if (insert % insertsPerCommit == insertsPerCommit - 1) {
          history.commit();
          assertTrue(history.relabelledRows() <= 48L * history.placedRows(),
              history.relabelledRows() + " relabelled rows for " + history.placedRows() + " placed ones");
        }
      }
      assertTrue(history.relabelledRows() > 0L, "this place has to be relabelled at times");
    }
  }

  /** A row that a load labelled is in no cluster, however crowded the place beside it gets. */
  @Test
  void loadedRowsAreNeverRelabelled() {
    try (ProjectionOrderHistory history =
        ProjectionOrderHistory.create(directory.resolve("db"), Setup.of(Layout.RECORDS, 5000))) {
      final int place = 2500;
      for (int insert = 0; insert < 300; insert++) {
        history.insert(place + (insert + 1) / 2, 1);
        if (insert % 10 == 9) {
          history.commit();
          assertTrue(history.relabelledRows() <= 48L * history.placedRows());
          assertEquals(0L, history.relabelledLoadedRows());
        }
      }
    }
  }

  /**
   * The number of earlier commits is not a cost: the last front batch rewrites what the first did.
   */
  @Test
  void aFrontBatchRewritesTheSameRowGroupsAfterManyCommits() {
    try (ProjectionOrderHistory history =
        ProjectionOrderHistory.create(directory.resolve("db"), Setup.of(Layout.RECORDS, 5000))) {
      int most = 0;
      for (int commit = 0; commit < 100; commit++) {
        for (int insert = 0; insert < 100; insert++) {
          history.insert(0, 1);
        }
        history.commit();
        final ProjectionIndexChangeListener.MaintenanceLocality work =
            ProjectionIndexChangeListener.lastMaintenanceLocality();
        assertEquals(100, work.rowsExtracted(), "a front batch reads the records it inserts and no other");
        most = Math.max(most, work.descriptorsWritten());
      }
      assertTrue(most <= 2, "a front batch wrote " + most + " row groups; the first one and its split half are 2");
    }
  }
}
