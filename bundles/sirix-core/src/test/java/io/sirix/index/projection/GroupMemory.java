/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The group tables and spills that a test builds outside of any scan. Each of them takes its memory
 * from a workspace of its own. Without a close, that memory comes back only when the garbage
 * collector finds the table, and with the large heap of the test JVM this is too late: the grants
 * of finished tests pile up until a later test gets none.
 *
 * <p>
 * Register it as a static field and hand every standalone table and spill to {@link #keep}. They
 * are closed after each test, and a test that leaves another workspace open fails.
 * </p>
 */
final class GroupMemory implements BeforeEachCallback, AfterEachCallback {

  private final List<Runnable> kept = new ArrayList<>();
  private long openBefore;

  /** @return {@code table}, which is closed at the end of the test */
  synchronized NumericGroupAggTable keep(final NumericGroupAggTable table) {
    kept.add(table::close);
    return table;
  }

  /** @return {@code spill}, which is closed at the end of the test */
  synchronized GroupTableSpill keep(final GroupTableSpill spill) {
    kept.add(spill::close);
    return spill;
  }

  @Override
  public void beforeEach(final ExtensionContext context) {
    openBefore = openWorkspaces();
  }

  @Override
  public synchronized void afterEach(final ExtensionContext context) {
    kept.forEach(Runnable::run);
    kept.clear();
    // A workspace of an earlier class can come back meanwhile, so there may be fewer than before.
    final long left = openWorkspaces() - openBefore;
    assertTrue(left <= 0, () -> left + " group workspaces are still open: hand their tables to keep()");
  }

  private static long openWorkspaces() {
    return GroupWorkspace.openedCount() - GroupWorkspace.closedCount();
  }
}
