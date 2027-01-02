/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page.row;

import io.sirix.page.PageReference;
import io.sirix.page.ShapeTablePage;

/**
 * The pages that a shape table is stored in, oldest first (FMT-266): for each the shapes and bytes of
 * its own segment. Immutable.
 *
 * @param keys where each page is stored
 * @param hashes the checksum of each page
 * @param shapes the shapes of each segment
 * @param bytes the shape bytes of each segment
 */
// Sonar S6218: a carrier inside the package that is never compared, hashed or printed.
@SuppressWarnings("java:S6218")
record ShapeSegments(long[] keys, long[] hashes, int[] shapes, int[] bytes) {

  static final ShapeSegments NONE = new ShapeSegments(new long[0], new long[0], new int[0], new int[0]);

  int count() {
    return keys.length;
  }

  /** The segments that {@code page}, stored at {@code head}, names, and its own behind them. */
  static ShapeSegments of(final ShapeTablePage page, final PageReference head) {
    final int older = page.olderSegments();
    final long[] keys = new long[older + 1];
    final long[] hashes = new long[older + 1];
    final int[] shapes = new int[older + 1];
    final int[] bytes = new int[older + 1];
    for (int segment = 0; segment < older; segment++) {
      final PageReference reference = page.olderReference(segment);
      keys[segment] = reference.getKey();
      hashes[segment] = reference.getHashAsLong();
      shapes[segment] = page.olderShapes(segment);
      bytes[segment] = page.olderBytes(segment);
    }
    keys[older] = head.getKey();
    hashes[older] = head.getHashAsLong();
    shapes[older] = page.shapes();
    bytes[older] = (int) page.storedShapes().byteSize();
    return new ShapeSegments(keys, hashes, shapes, bytes);
  }

  /** Whether a segment is the one that {@code page} names at the same place. */
  boolean isOlderSegmentOf(final ShapeTablePage page, final int segment) {
    final PageReference reference = page.olderReference(segment);
    return keys[segment] == reference.getKey() && hashes[segment] == reference.getHashAsLong()
        && shapes[segment] == page.olderShapes(segment) && bytes[segment] == page.olderBytes(segment);
  }

  /** How many shapes stand in the first segments that this table shares with the one whose newest page {@code page} is. */
  int sharedShapes(final ShapeTablePage page, final PageReference head) {
    final int older = page.olderSegments();
    int shared = 0;
    int segment = 0;
    while (segment < older && segment < count() && isOlderSegmentOf(page, segment)) {
      shared += shapes[segment++];
    }
    return segment == older && segment < count() && keys[segment] == head.getKey()
        && hashes[segment] == head.getHashAsLong()
            ? shared + shapes[segment]
            : shared;
  }

  /** Whether the newest page is the one that {@code head} names. */
  boolean endWith(final PageReference head) {
    final int last = keys.length - 1;
    return keys[last] == head.getKey() && hashes[last] == head.getHashAsLong();
  }
}
