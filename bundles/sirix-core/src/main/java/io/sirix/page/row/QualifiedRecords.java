/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageLayout;
import java.util.Arrays;

/**
 * What the records of a page of XML have beside the columns of {@link RowRecords}: the rest of their names, and the namespaces and attributes of
 * the elements. Only the records of a kind with {@link RowRecordKinds#QUALIFIED} have something here. The arrays are reused from page to page.
 */
final class QualifiedRecords {

  private static final int SLOTS = PageLayout.SLOT_COUNT;

  final int[] prefix = new int[SLOTS];
  final int[] uri = new int[SLOTS];
  final int[] namespaces = new int[SLOTS];
  final int[] attributes = new int[SLOTS];
  /** For an element the place of its first key in {@link #keys}. */
  final int[] firstKey = new int[SLOTS];
  /** Node keys: for each element those of its namespaces and then those of its attributes. */
  long[] keys = new long[SLOTS];
  private int count;

  /** Forget the keys of the page before. */
  void clear() {
    count = 0;
  }

  /** Take a record without keys; {@link #add} gives it some. */
  void start(final int recordIndex, final int prefixKey, final int uriKey) {
    prefix[recordIndex] = prefixKey;
    uri[recordIndex] = uriKey;
    namespaces[recordIndex] = 0;
    attributes[recordIndex] = 0;
    firstKey[recordIndex] = count;
  }

  /** How many namespaces and attributes the element has. */
  int keysOf(final int recordIndex) {
    return namespaces[recordIndex] + attributes[recordIndex];
  }

  /**
   * Make room for the keys of the record that {@link #start} took last.
   *
   * @return where the first one goes
   */
  int add(final int recordIndex, final int namespacesOfRecord, final int attributesOfRecord) {
    namespaces[recordIndex] = namespacesOfRecord;
    attributes[recordIndex] = attributesOfRecord;
    count += namespacesOfRecord + attributesOfRecord;
    if (count > keys.length) {
      keys = Arrays.copyOf(keys, Math.max(count, 2 * keys.length));
    }
    return firstKey[recordIndex];
  }

  /** How many keys the elements that were read so far have. */
  int keysOfAll() {
    return count;
  }
}
