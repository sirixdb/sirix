/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.api.StorageEngineReader;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.List;

/** Reads the whole sorted view of a projection index, for tests of other packages. */
public final class SortedViewKeys {

  private SortedViewKeys() {}

  /**
   * The keys of all rows in the order of the view, or {@code null} when the index has no view in this
   * revision.
   */
  public static @Nullable List<byte[]> read(final StorageEngineReader reader, final int indexNumber) {
    final ProjectionSortedDirectory.Accessor directory = ProjectionSortedDirectory.open(reader, indexNumber);
    if (directory == null) {
      return null;
    }
    final List<byte[]> keys = new ArrayList<>();
    final ProjectionSortedDirectory.Accessor.Cursor cursor = directory.first();
    for (boolean valid = cursor.isValid(); valid; valid = cursor.advance()) {
      keys.add(cursor.copyKey());
    }
    return keys;
  }

  /** How many rows the view itself says it cannot order, or -1 without a view. */
  public static long unencodableRows(final StorageEngineReader reader, final int indexNumber) {
    final ProjectionSortedDirectory.Accessor directory = ProjectionSortedDirectory.open(reader, indexNumber);
    return directory == null
        ? -1
        : directory.unencodableRows();
  }
}
