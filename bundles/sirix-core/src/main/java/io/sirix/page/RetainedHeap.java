/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.util.List;

/**
 * The sizes of the objects a cached parent page keeps alive, for {@code Page.retainedHeapBytes()}.
 *
 * <p>
 * The sizes are those of a JVM without compressed references, where every object is largest, so a
 * sum of them is an upper bound in every JVM. A collection is taken at the capacity its growth can
 * leave it with.
 * </p>
 */
// spec: MEM-303
public final class RetainedHeap {

  /** A small object with a handful of fields: a page, a delegate, a list header. */
  public static final int OBJECT_BYTES = 80;

  private static final int ARRAY_HEADER_BYTES = 16;
  private static final int REFERENCE_BYTES = 8;
  private static final int PAGE_REFERENCE_BYTES = 88;
  private static final int PAGE_FRAGMENTS_BYTES = 24;
  private static final int MAP_BYTES = 96;
  private static final int BITMAP_BYTES = 640;
  private static final int MIN_LIST_CAPACITY = 8;
  private static final int MIN_MAP_SLOTS = 16;

  private RetainedHeap() {
    throw new AssertionError("no instances");
  }

  /** An array of {@code length} elements. */
  public static long ofArray(final int length, final int elementBytes) {
    return ARRAY_HEADER_BYTES + ((long) length * elementBytes + 7 & ~7L);
  }

  /** An array of {@code length} object references, without what they point at. */
  public static long ofReferenceArray(final int length) {
    return ofArray(length, REFERENCE_BYTES);
  }

  /** One reference and its fragment list, without the page it may point at. */
  public static long ofReference(final PageReference reference) {
    final int fragments = reference.getPageFragments().size();
    return fragments == 0
        ? PAGE_REFERENCE_BYTES
        : PAGE_REFERENCE_BYTES + PAGE_FRAGMENTS_BYTES
            + ofArray(fragments * PageFragments.INTS_PER_ENTRY, Integer.BYTES);
  }

  /** The references of a list, absent ones left out, without the list itself. */
  public static long ofReferences(final List<PageReference> references) {
    long bytes = 0;
    for (int i = 0, size = references.size(); i < size; i++) {
      final PageReference reference = references.get(i);
      if (reference != null) {
        bytes += ofReference(reference);
      }
    }
    return bytes;
  }

  /** A growable list of references, without the references: its array can be half empty. */
  public static long ofReferenceList(final List<PageReference> references) {
    return OBJECT_BYTES + ofReferenceArray(Math.max(MIN_LIST_CAPACITY, 2 * references.size()));
  }

  /** An open-addressing map of {@code size} entries from {@code int} to a value of eight bytes. */
  static long ofIntMap(final int size) {
    final int slots = Math.max(MIN_MAP_SLOTS, 3 * size) + 1;
    return MAP_BYTES + ofArray(slots, Integer.BYTES) + ofArray(slots, Long.BYTES);
  }

  /** A bitmap: its stored bytes in arrays that can be half empty, and the objects that index them. */
  static long ofBitmap(final Roaring64Bitmap bitmap) {
    return BITMAP_BYTES + 2 * bitmap.getLongSizeInBytes();
  }
}
