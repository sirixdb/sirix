/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.RevisionListCodec;
import org.jspecify.annotations.Nullable;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.Arrays;

/**
 * Decoded common lists of a node-history page under modification (FMT-244). Its slots are
 * independent of each other and repeat the bytes of the common list, so a list is found by its
 * bytes. A page has few of them, and nodes that change together share one, so the lists are
 * searched one after the other. This object never changes: {@link #with} makes another one.
 */
final class SlottedCommonLists {

  /** More lists than this are not kept: comparing with many costs more than it saves. */
  static final int MOST_LISTS = 8;

  static final SlottedCommonLists NONE = new SlottedCommonLists(new Kept[0], 0);

  /**
   * @param image the bytes of the list and {@link RevisionListCodec#SLACK} more
   * @param length how many bytes the list has
   */
  // Sonar S6218: a private carrier that is never compared, hashed or printed.
  @SuppressWarnings("java:S6218")
  private record Kept(MemorySegment image, int length, int[] revisions) {
  }

  private final Kept[] lists;

  private final int bytes;

  private SlottedCommonLists(final Kept[] lists, final int bytes) {
    this.lists = lists;
    this.bytes = bytes;
  }

  /** The bytes that the lists take on the heap. */
  int bytes() {
    return bytes;
  }

  /**
   * The revisions of the list with these bytes, which nobody may change.
   *
   * @return {@code null} when it is not kept
   */
  // Sonar S2184: the operands are offsets, lengths, counts or bit widths inside one page, frame or
  // block, far below the range of an int, so the int result is exact.
  @SuppressWarnings("java:S2184")
  int @Nullable [] get(final MemorySegment page, final long from, final int length) {
    final byte last = page.get(ValueLayout.JAVA_BYTE, from + length - 1);
    for (final Kept list : lists) {
      // Most other lists differ in length or in the end, where the newest changes are.
      if (list.length == length && list.image.get(ValueLayout.JAVA_BYTE, length - 1) == last
          && MemorySegment.mismatch(page, from, from + length, list.image, 0, length) < 0) {
        return list.revisions;
      }
    }
    return null;
  }

  /**
   * These lists and one more. When it finds no room beside them it stays alone, so that the lists
   * follow the nodes that are used now; one that exceeds the limit by itself is not kept.
   *
   * @return {@code null} when the bytes are no packed history
   */
  @Nullable
  SlottedCommonLists with(final MemorySegment page, final long from, final int length) {
    final MemorySegment image = MemorySegment.ofArray(new byte[length + RevisionListCodec.SLACK]);
    MemorySegment.copy(page, from, image, 0, length);
    final int[] revisions = RevisionListCodec.decode(image, 0, length);
    if (revisions == null) {
      return null;
    }
    final Kept added = new Kept(image, length, revisions);
    final int more = NodeHistoryCommonLists.LIST_BYTES + Integer.BYTES * revisions.length + (int) image.byteSize();
    if (lists.length == MOST_LISTS || bytes + more > NodeHistoryCommonLists.MOST_BYTES) {
      return new SlottedCommonLists(new Kept[] {added}, more);
    }
    final Kept[] all = Arrays.copyOf(lists, lists.length + 1);
    all[lists.length] = added;
    return new SlottedCommonLists(all, bytes + more);
  }

  /** The revisions of the list that {@link #with} added. */
  int[] newest() {
    return lists[lists.length - 1].revisions;
  }
}
