package io.sirix.service.json.serialize;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.util.Arrays;

/**
 * REST-302: ordered child matching at one retained parent. Scratch is reused by depth, not
 * allocated for every parent or child. The normal, non-reordered case is linear; only a permutation
 * needs the longest-subsequence pass.
 */
final class DiffReadChildren {
  static final byte RETAINED = 0;
  static final byte INSERTED = 1;
  static final byte DELETED = 2;
  static final byte REPLACED_OLD = 3;
  static final byte REPLACED_NEW = 4;

  private final LongArrayList oldKeys = new LongArrayList();
  private final LongArrayList newKeys = new LongArrayList();
  private final Long2IntOpenHashMap oldPositions = new Long2IntOpenHashMap();
  private int[] newToOld = new int[0];
  private int[] suffix = new int[0];
  private int[] fenwick = new int[0];
  private boolean[] retained = new boolean[0];

  private long[] keys = new long[0];
  private long[] replacements = new long[0];
  private byte[] types = new byte[0];
  private int size;
  private boolean identicalOrder;

  DiffReadChildren() {
    oldPositions.defaultReturnValue(-1);
  }

  int size() {
    return size;
  }

  long key(final int index) {
    return keys[index];
  }

  int oldCount() {
    return identicalOrder
        ? newKeys.size()
        : oldKeys.size();
  }

  int newCount() {
    return newKeys.size();
  }

  long replacement(final int index) {
    return replacements[index];
  }

  byte type(final int index) {
    return types[index];
  }

  void match(final JsonNodeReadOnlyTrx oldReader, final JsonNodeReadOnlyTrx newReader, final long parent,
      final DiffReadWork work, final DiffReadWork.Purpose purpose) {
    identicalOrder = false;
    collect(oldReader, parent, oldKeys, work, purpose);
    collect(newReader, parent, newKeys, work, purpose);
    matchCollected(work);
  }

  /** Recorded-key or page evidence establishes identical child order. */
  void same(final JsonNodeReadOnlyTrx reader, final long parent, final DiffReadWork work) {
    identicalOrder = true;
    collect(reader, parent, newKeys, work, DiffReadWork.Purpose.CLASSIFICATION);
    ensureOutput(newKeys.size());
    size = 0;
    for (int i = 0; i < newKeys.size(); i++) {
      append(newKeys.getLong(i), RETAINED, -1);
    }
  }

  void inherited(final JsonNodeReadOnlyTrx reader, final long parent, final byte type, final DiffReadWork work) {
    identicalOrder = false;
    collect(reader, parent, newKeys, work, DiffReadWork.Purpose.CLASSIFICATION);
    ensureOutput(newKeys.size());
    size = 0;
    for (int i = 0; i < newKeys.size(); i++) {
      append(newKeys.getLong(i), type, -1);
    }
  }

  private static void collect(final JsonNodeReadOnlyTrx reader, final long parent, final LongArrayList target,
      final DiffReadWork work, final DiffReadWork.Purpose purpose) {
    target.clear();
    work.position(parent, purpose, reader);
    if (!reader.moveTo(parent)) {
      throw new IllegalStateException("Missing retained parent " + parent);
    }
    long key = reader.getFirstChildKey();
    while (key >= 0) {
      work.position(key, purpose, reader);
      target.add(key);
      if (!reader.moveTo(key)) {
        throw new IllegalStateException("Missing child " + key);
      }
      key = reader.getRightSiblingKey();
    }
  }

  private void matchCollected(final DiffReadWork work) {
    final int oldCount = oldKeys.size();
    final int newCount = newKeys.size();
    ensureMatching(newCount, oldCount);
    oldPositions.clear();
    for (int i = 0; i < oldCount; i++) {
      if ((i & 1023) == 0) {
        work.check();
      }
      oldPositions.put(oldKeys.getLong(i), i);
    }
    int last = -1;
    boolean reordered = false;
    for (int i = 0; i < newCount; i++) {
      if ((i & 1023) == 0) {
        work.check();
      }
      final int pos = oldPositions.get(newKeys.getLong(i));
      newToOld[i] = pos;
      retained[i] = pos >= 0;
      if (pos >= 0) {
        reordered |= pos < last;
        last = pos;
      }
    }
    if (reordered) {
      findInPlaceSet(newCount, oldCount, work);
    }

    ensureOutput(Math.addExact(oldCount, newCount));
    size = 0;
    int oldStart = 0;
    int newStart = 0;
    for (int i = 0; i < newCount; i++) {
      if ((i & 1023) == 0) {
        work.check();
      }
      if (retained[i]) {
        final int oldEnd = newToOld[i];
        appendGap(oldStart, oldEnd, newStart, i);
        append(newKeys.getLong(i), RETAINED, -1);
        oldStart = oldEnd + 1;
        newStart = i + 1;
      }
    }
    appendGap(oldStart, oldCount, newStart, newCount);
  }

  /**
   * Longest increasing subsequence of common child positions, tie-broken by lexicographically
   * smallest new positions. Compute the length starting at each common child, then greedily retain
   * the earliest feasible next child.
   */
  private void findInPlaceSet(final int newCount, final int oldCount, final DiffReadWork work) {
    Arrays.fill(fenwick, 0, oldCount + 1, 0);
    int longest = 0;
    for (int i = newCount - 1; i >= 0; i--) {
      if ((i & 1023) == 0) {
        work.check();
      }
      final int oldPosition = newToOld[i];
      if (oldPosition < 0) {
        suffix[i] = 0;
        continue;
      }
      final int rank = oldCount - oldPosition;
      int best = 0;
      for (int j = rank - 1; j > 0; j -= j & -j) {
        best = Math.max(best, fenwick[j]);
      }
      final int length = best + 1;
      suffix[i] = length;
      longest = Math.max(longest, length);
      for (int j = rank; j <= oldCount; j += j & -j) {
        fenwick[j] = Math.max(fenwick[j], length);
      }
    }
    int last = -1;
    for (int i = 0; i < newCount; i++) {
      if ((i & 1023) == 0) {
        work.check();
      }
      final int pos = newToOld[i];
      final boolean keep = longest > 0 && pos > last && suffix[i] >= longest;
      retained[i] = keep;
      if (keep) {
        longest--;
        last = pos;
      }
    }
  }

  private void appendGap(int oldStart, final int oldEnd, int newStart, final int newEnd) {
    while (oldStart < oldEnd && newStart < newEnd) {
      final long deleted = oldKeys.getLong(oldStart++);
      final long inserted = newKeys.getLong(newStart++);
      append(deleted, REPLACED_OLD, inserted);
      append(inserted, REPLACED_NEW, deleted);
    }
    while (oldStart < oldEnd) {
      append(oldKeys.getLong(oldStart++), DELETED, -1);
    }
    while (newStart < newEnd) {
      append(newKeys.getLong(newStart++), INSERTED, -1);
    }
  }

  private void append(final long key, final byte type, final long replacement) {
    keys[size] = key;
    types[size] = type;
    replacements[size++] = replacement;
  }

  private void ensureMatching(final int newCount, final int oldCount) {
    if (newToOld.length < newCount) {
      final int capacity = capacity(newToOld.length, newCount);
      newToOld = new int[capacity];
      suffix = new int[capacity];
      retained = new boolean[capacity];
    }
    if (fenwick.length <= oldCount) {
      fenwick = new int[capacity(fenwick.length, Math.addExact(oldCount, 1))];
    }
  }

  private void ensureOutput(final int count) {
    if (keys.length < count) {
      final int capacity = capacity(keys.length, count);
      keys = new long[capacity];
      replacements = new long[capacity];
      types = new byte[capacity];
    }
  }

  private static int capacity(final int current, final int needed) {
    return Math.max(needed, Math.max(8, current + (current >>> 1)));
  }
}
