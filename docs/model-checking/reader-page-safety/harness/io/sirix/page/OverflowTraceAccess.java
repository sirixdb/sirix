/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

/** Gives the traces the package-private charge of the overflow budget and a budget of a chosen size. */
public final class OverflowTraceAccess {

  private OverflowTraceAccess() {
  }

  public static StoredOverflowPages budgetOf(final long bytes) {
    return new StoredOverflowPages(bytes);
  }

  public static long retainedBytes(final StoredOverflowPages budget) {
    return budget.retainedBytes();
  }

  public static long entryBytes() {
    return StoredOverflowPages.ENTRY_BYTES;
  }
}
