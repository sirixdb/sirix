/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.RevisionListCodec;
import org.jspecify.annotations.Nullable;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * The common lists of one loaded node-history page in decoded form (FMT-244), so that a lookup of a
 * joined list only copies one of them. Each is decoded by the first lookup that needs it. Threads
 * that need it at the same time may each decode it; all copies are equal, and the last one stays.
 */
final class NodeHistoryCommonLists {

  /** The most bytes of decoded lists that a page keeps. */
  static final int MOST_BYTES = 1 << 16;

  /** What a list costs beside its revisions: the head of its array and the reference to it. */
  static final int LIST_BYTES = 24;

  /**
   * The array is complete for whoever sees it in its place: stored with release, read with acquire.
   */
  private static final VarHandle LIST = MethodHandles.arrayElementVarHandle(int[][].class);

  /** Room for the first common lists of the page. */
  private final int[][] lists;

  private final int bytes;

  private NodeHistoryCommonLists(final int[][] lists, final int bytes) {
    this.lists = lists;
    this.bytes = bytes;
  }

  /**
   * Room for the common lists of a frame, as many from the first on as stay within
   * {@link #MOST_BYTES}. No list is decoded here.
   *
   * @return {@code null} when the page has no joined lists
   */
  static @Nullable NodeHistoryCommonLists of(final MemorySegment frame) {
    final int commonLists = NodeHistoryFrame.commonLists(frame);
    if (commonLists == 0) {
      return null;
    }
    int kept = 0;
    int bytes = 0;
    while (kept < commonLists) {
      final long range = NodeHistoryFrame.commonListRangeOf(frame, kept);
      final long more = LIST_BYTES
          + (long) Integer.BYTES * RevisionListCodec.count(frame, range & 0xFFFF_FFFFL, range >>> Integer.SIZE);
      if (bytes + more > MOST_BYTES) {
        break;
      }
      bytes += (int) more;
      kept++;
    }
    return new NodeHistoryCommonLists(new int[kept][], bytes);
  }

  /** The bytes that all kept lists take once they are decoded. */
  int bytes() {
    return bytes;
  }

  /**
   * The revisions of a common list, which nobody may change.
   *
   * @param frame the frame of the page that has this object
   * @param number the number of the common list
   * @return {@code null} when its bytes are no packed history
   */
  int @Nullable [] get(final MemorySegment frame, final int number) {
    if (number >= lists.length) {
      return decode(frame, number);
    }
    final int[] list = (int[]) LIST.getAcquire(lists, number);
    return list != null
        ? list
        : keep(frame, number);
  }

  private int @Nullable [] keep(final MemorySegment frame, final int number) {
    final int[] list = decode(frame, number);
    if (list != null) {
      LIST.setRelease(lists, number, list);
    }
    return list;
  }

  private static int @Nullable [] decode(final MemorySegment frame, final int number) {
    final long range = NodeHistoryFrame.commonListRangeOf(frame, number);
    return RevisionListCodec.decode(frame, range & 0xFFFF_FFFFL, range >>> Integer.SIZE);
  }
}
