/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.index.IndexType;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What {@link PageSectionDiag} has counted of the pages of one index type in background flushes.
 * The build switches the counters on for the tests.
 *
 * @param deferred pages left to the next flush
 * @param promoted pages left to the commit
 * @param unresolved refused encodings with a long value that has no place in the file, of all types
 */
public record SnapshotPageCounts(long deferred, long promoted, long unresolved) {

  public static SnapshotPageCounts now(final IndexType type) {
    assertTrue(PageSectionDiag.ENABLED, "run with -Dsirix.pageSectionDiag=true");
    final int id = type.getID();
    return new SnapshotPageCounts(PageSectionDiag.deferredPagesForIndexType(id),
        PageSectionDiag.promotedPagesForIndexType(id),
        PageSectionDiag.refusalCarrierState(PageSectionDiag.REFUSAL_CARRIERS_UNRESOLVED));
  }

  public SnapshotPageCounts since(final SnapshotPageCounts before) {
    return new SnapshotPageCounts(deferred - before.deferred, promoted - before.promoted,
        unresolved - before.unresolved);
  }
}
