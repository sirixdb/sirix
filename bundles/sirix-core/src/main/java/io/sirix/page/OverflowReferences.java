/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.settings.Constants;

import java.util.Collection;
import java.util.Map;

/**
 * The checksums of the overflow pages a record page or a node-history page names (FMT-249): one
 * hash form for all references of the page, and with form 1 eight bytes for each.
 */
final class OverflowReferences {

  /** The slots of a page without references, for every such page. */
  private static final long[] NO_SLOTS = new long[PageLayout.BITMAP_WORDS];

  private OverflowReferences() {}

  /** The hash form of a page with these references: XXH3-64 as soon as one of them has a checksum. */
  static int form(final Collection<PageReference> references) {
    for (final PageReference reference : references) {
      if (reference.hasHash()) {
        return SerializationType.HASH_FORM_XXH3_64;
      }
    }
    return SerializationType.HASH_FORM_NONE;
  }

  /**
   * The slots of a page that have an overflow reference, a bit for each. The caller only reads them.
   *
   * @throws IllegalStateException if a reference belongs to a node of another page
   */
  static long[] slots(final long pageKey, final Map<Long, PageReference> references) {
    if (references.isEmpty()) {
      return NO_SLOTS;
    }
    final long[] slots = new long[PageLayout.BITMAP_WORDS];
    for (final Long nodeKey : references.keySet()) {
      if (nodeKey >> Constants.NDP_NODE_COUNT_EXPONENT != pageKey) {
        throw new IllegalStateException("Page " + pageKey + " has an overflow page of node " + nodeKey);
      }
      final int slot = (int) (nodeKey & Constants.NDP_NODE_COUNT - 1);
      slots[slot >>> 6] |= 1L << slot;
    }
    return slots;
  }

  static boolean has(final long[] slots, final int slot) {
    return (slots[slot >>> 6] >>> slot & 1) != 0;
  }

  /**
   * Write the checksum of one reference of a page with {@code form}, most significant byte first.
   *
   * @throws IllegalStateException if only this stored page has no checksum
   */
  static void writeHash(final BytesOut<?> out, final int form, final PageReference reference) {
    if (form == SerializationType.HASH_FORM_NONE) {
      return;
    }
    // A page serialized ahead of its commit may name an overflow page that is not written yet. That
    // image is never stored: the commit serializes the page again.
    if (!reference.hasHash() && reference.getKey() != Constants.NULL_ID_LONG) {
      throw new IllegalStateException("The overflow page at " + reference.getKey() + " has no checksum, others have");
    }
    out.writeLong(Long.reverseBytes(reference.getHashAsLong()));
  }

  /** Read the hash form; an unknown one is refused, the form of a reference block (3) included. */
  static int readForm(final BytesIn<?> in) {
    final int form = in.readByte() & 0xFF;
    if (form != SerializationType.HASH_FORM_NONE && form != SerializationType.HASH_FORM_XXH3_64) {
      throw new IllegalStateException(FormatReservations.refusedHashFormMessage(form,
          "Unknown overflow reference hash form " + form + " — supported forms are 0 (none) and 1 (XXH3-64)"));
    }
    return form;
  }

  /** Bytes one reference takes behind its key. */
  static int hashBytes(final int form) {
    return form == SerializationType.HASH_FORM_NONE
        ? 0
        : Long.BYTES;
  }

  /** Read the checksum of one reference into {@code reference}. */
  static void readHash(final BytesIn<?> in, final int form, final PageReference reference) {
    if (form != SerializationType.HASH_FORM_NONE) {
      reference.setHash(Long.reverseBytes(in.readLong()));
    }
  }
}
