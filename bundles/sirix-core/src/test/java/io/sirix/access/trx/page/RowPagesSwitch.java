/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.page;

import io.sirix.page.RowPagesInStores;

/** Turns the development switch of the row form on for the writers that are opened until it is closed. */
public final class RowPagesSwitch implements AutoCloseable {

  private RowPagesSwitch() {}

  /**
   * @param choice which pages get the row form
   */
  public static RowPagesSwitch on(final RowPagesInStores.Choice choice) {
    if (!NodeStorageEngineWriter.STORAGE_OF_TESTS.compareAndSet(null,
        (storage, writer) -> RowPagesInStores.between(storage, writer::shapeAppender, choice))) {
      throw new IllegalStateException("The switch is on already");
    }
    return new RowPagesSwitch();
  }

  /** Every page of a document that has a row form gets it. */
  public static RowPagesSwitch on() {
    return on((_, _) -> true);
  }

  @Override
  public void close() {
    NodeStorageEngineWriter.STORAGE_OF_TESTS.set(null);
  }
}
