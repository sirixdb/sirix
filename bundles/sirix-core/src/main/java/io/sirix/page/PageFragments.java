/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;

import java.util.Arrays;
import java.util.Objects;

/**
 * The fragment list of a {@link PageReference}: the revision and the storage key of each older
 * fragment of a page, newest first.
 *
 * <p>
 * An indirect page holds one such list for each of up to 1,024 children, so the list is one
 * {@code int} array and no object per entry: 12 bytes an entry. It is immutable, so copies of a
 * reference share it; every operation that changes a list returns another one.
 * </p>
 */
// spec: MEM-303
public final class PageFragments {

  /** The list of a page that has no older fragments. */
  public static final PageFragments EMPTY = new PageFragments(new int[0]);

  /** The revision, then the high and the low half of the storage key. */
  static final int INTS_PER_ENTRY = 3;

  /** The stored count is one byte. */
  private static final int MAX_STORED_ENTRIES = 255;

  private final int[] entries;

  private PageFragments(final int[] entries) {
    this.entries = entries;
  }

  /** A list of one fragment. */
  public static PageFragments of(final int revision, final long key) {
    final int[] entries = new int[INTS_PER_ENTRY];
    set(entries, 0, revision, key);
    return new PageFragments(entries);
  }

  /** Reads {@code count} fragments in their stored form: revision, then key. */
  static PageFragments read(final BytesIn<?> source, final int count) {
    if (count == 0) {
      return EMPTY;
    }
    final int[] entries = new int[count * INTS_PER_ENTRY];
    for (int i = 0; i < count; i++) {
      final int revision = source.readInt();
      set(entries, i, revision, source.readLong());
    }
    return new PageFragments(entries);
  }

  /** Writes the number of fragments and each fragment in the stored form. */
  void write(final BytesOut<?> sink) {
    final int size = size();
    if (size > MAX_STORED_ENTRIES) {
      // A silent (byte) wrap would mis-frame everything after the count.
      throw new IllegalStateException(
          "Too many page fragments to serialize: " + size + " (max " + MAX_STORED_ENTRIES + ")");
    }
    sink.writeByte((byte) size);
    for (int i = 0; i < size; i++) {
      sink.writeInt(revision(i));
      sink.writeLong(key(i));
    }
  }

  /** The number of fragments. */
  public int size() {
    return entries.length / INTS_PER_ENTRY;
  }

  /** Whether there is no fragment. */
  public boolean isEmpty() {
    return entries.length == 0;
  }

  /** The revision that wrote fragment {@code index}. */
  public int revision(final int index) {
    return entries[Objects.checkIndex(index, size()) * INTS_PER_ENTRY];
  }

  /** The offset of fragment {@code index} in the storage file. */
  public long key(final int index) {
    final int at = Objects.checkIndex(index, size()) * INTS_PER_ENTRY;
    return (long) entries[at + 1] << Integer.SIZE | entries[at + 2] & 0xFFFF_FFFFL;
  }

  /**
   * This list with a newer fragment in front, cut to its newest {@code limit} fragments.
   *
   * @param limit the longest list to return, at least one
   */
  public PageFragments prepend(final int revision, final long key, final int limit) {
    if (limit < 1) {
      throw new IllegalArgumentException("the limit must leave room for the new fragment: " + limit);
    }
    final int kept = Math.min(size(), limit - 1);
    final int[] longer = new int[(kept + 1) * INTS_PER_ENTRY];
    set(longer, 0, revision, key);
    System.arraycopy(entries, 0, longer, INTS_PER_ENTRY, kept * INTS_PER_ENTRY);
    return new PageFragments(longer);
  }

  /** This list with an older fragment at its end. */
  public PageFragments append(final int revision, final long key) {
    final int[] longer = Arrays.copyOf(entries, entries.length + INTS_PER_ENTRY);
    set(longer, size(), revision, key);
    return new PageFragments(longer);
  }

  /** This list without its newest fragment. */
  public PageFragments withoutNewest() {
    if (isEmpty()) {
      throw new IllegalStateException("an empty fragment list has no newest fragment");
    }
    return entries.length == INTS_PER_ENTRY
        ? EMPTY
        : new PageFragments(Arrays.copyOfRange(entries, INTS_PER_ENTRY, entries.length));
  }

  private static void set(final int[] entries, final int index, final int revision, final long key) {
    final int at = index * INTS_PER_ENTRY;
    entries[at] = revision;
    entries[at + 1] = (int) (key >>> Integer.SIZE);
    entries[at + 2] = (int) key;
  }

  @Override
  public boolean equals(final Object other) {
    return other instanceof PageFragments fragments && Arrays.equals(entries, fragments.entries);
  }

  @Override
  public int hashCode() {
    return Arrays.hashCode(entries);
  }

  @Override
  public String toString() {
    final StringBuilder text = new StringBuilder("[");
    for (int i = 0; i < size(); i++) {
      if (i > 0) {
        text.append(", ");
      }
      text.append("revision ").append(revision(i)).append(" at ").append(key(i));
    }
    return text.append(']').toString();
  }
}
