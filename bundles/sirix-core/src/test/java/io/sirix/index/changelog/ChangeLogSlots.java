/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.changelog;

/** Single slots of a change log, for tests of the tree that holds them. */
public final class ChangeLogSlots {
  private ChangeLogSlots() {}

  public static byte[] key(final int revision, final int chunk) {
    return ChangeLogStorage.slabKey(revision, chunk);
  }

  /** Stores {@code value}, which is how the log writes a chunk; an empty one removes the slot. */
  public static void put(final ChangeLogStorage storage, final int revision, final int chunk, final byte[] value) {
    storage.put(key(revision, chunk), value);
  }
}
