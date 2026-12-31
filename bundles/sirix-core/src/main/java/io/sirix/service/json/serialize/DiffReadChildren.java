package io.sirix.service.json.serialize;

import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.settings.Fixed;
import it.unimi.dsi.fastutil.booleans.BooleanArrays;
import it.unimi.dsi.fastutil.bytes.ByteArrays;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongArrays;

import java.util.Arrays;

/**
 * REST-302: ordered child matching at one retained parent. Scratch is reused by depth, not
 * allocated for every parent or child. The normal, non-reordered case is linear; only a permutation
 * needs the longest-subsequence pass. Only {@link #collect} positions a cursor, and every
 * positioning checks for cancellation (REST-310); the in-memory passes below need no check of their
 * own.
 */
final class DiffReadChildren {
  static final byte RETAINED = 0;
  static final byte INSERTED = 1;
  static final byte DELETED = 2;
  static final byte REPLACED_OLD = 3;
  static final byte REPLACED_NEW = 4;
  private static final long NO_KEY = Fixed.NULL_NODE_KEY.getStandardProperty();

  private final LongArrayList oldKeys = new LongArrayList();
  private final LongArrayList newKeys = new LongArrayList();
  private final Long2IntOpenHashMap oldPositions = new Long2IntOpenHashMap();
  private int[] newToOld = IntArrays.EMPTY_ARRAY;
  private int[] suffix = IntArrays.EMPTY_ARRAY;
  private int[] fenwick = IntArrays.EMPTY_ARRAY;
  private boolean[] retained = BooleanArrays.EMPTY_ARRAY;

  private long[] keys = LongArrays.EMPTY_ARRAY;
  private long[] replacements = LongArrays.EMPTY_ARRAY;
  private byte[] types = ByteArrays.EMPTY_ARRAY;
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
    work.matchingSteps(parent, matchCollected());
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
    while (key != NO_KEY) {
      work.position(key, purpose, reader);
      target.add(key);
      if (!reader.moveTo(key)) {
        throw new IllegalStateException("Missing child " + key);
      }
      key = reader.getRightSiblingKey();
    }
  }

  /**
   * Returns the matching steps of REST-309 clause 8: one per stored and one per looked up position,
   * and for a permutation one update and two queries of a subsequence length per new child.
   */
  private long matchCollected() {
    final int oldCount = oldKeys.size();
    final int newCount = newKeys.size();
    ensureMatching(newCount, oldCount);
    oldPositions.clear();
    for (int i = 0; i < oldCount; i++) {
      oldPositions.put(oldKeys.getLong(i), i);
    }
    int last = -1;
    boolean reordered = false;
    for (int i = 0; i < newCount; i++) {
      final int pos = oldPositions.get(newKeys.getLong(i));
      newToOld[i] = pos;
      retained[i] = pos >= 0;
      if (pos >= 0) {
        reordered |= pos < last;
        last = pos;
      }
    }
    long steps = (long) oldCount + newCount;
    if (reordered) {
      findInPlaceSet(newCount, oldCount);
      steps += 3L * newCount;
    }

    ensureOutput(Math.addExact(oldCount, newCount));
    size = 0;
    int oldStart = 0;
    int newStart = 0;
    for (int i = 0; i < newCount; i++) {
      if (retained[i]) {
        final int oldEnd = newToOld[i];
        appendGap(oldStart, oldEnd, newStart, i);
        append(newKeys.getLong(i), RETAINED, -1);
        oldStart = oldEnd + 1;
        newStart = i + 1;
      }
    }
    appendGap(oldStart, oldCount, newStart, newCount);
    return steps;
  }

  /**
   * Longest increasing subsequence of common child positions, tie-broken by lexicographically
   * smallest new positions. Compute the length starting at each common child, then greedily retain
   * the earliest feasible next child. The Fenwick array holds prefix maxima over ranks
   * {@code 1..oldCount - 1}: a query starts below a child's own rank, so rank {@code oldCount} is
   * never read and never stored.
   */
  private void findInPlaceSet(final int newCount, final int oldCount) {
    Arrays.fill(fenwick, 0, oldCount, 0);
    int longest = 0;
    for (int i = newCount - 1; i >= 0; i--) {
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
      for (int j = rank; j < oldCount; j += j & -j) {
        fenwick[j] = Math.max(fenwick[j], length);
      }
    }
    // After the last pick no later child continues the subsequence, so the length test decides alone
    // while picks remain and the order test stops the pass afterwards.
    int last = -1;
    for (int i = 0; i < newCount; i++) {
      final int pos = newToOld[i];
      final boolean keep = suffix[i] >= longest && pos > last;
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

  /** Scratch is rewritten before it is read, so growth keeps none of the old contents. */
  private void ensureMatching(final int newCount, final int oldCount) {
    newToOld = IntArrays.grow(newToOld, newCount, 0);
    suffix = IntArrays.grow(suffix, newCount, 0);
    retained = BooleanArrays.grow(retained, newCount, 0);
    fenwick = IntArrays.grow(fenwick, oldCount, 0);
  }

  private void ensureOutput(final int count) {
    keys = LongArrays.grow(keys, count, 0);
    replacements = LongArrays.grow(replacements, count, 0);
    types = ByteArrays.grow(types, count, 0);
  }
}
