/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.index.IndexType;
import io.sirix.node.BytesOut;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.ShapeAppender;

import org.jspecify.annotations.Nullable;

import java.util.Map;

/**
 * The choice between the two forms of a document page (FMT-265). It never fails a commit because a
 * page does not fit the row form; it does when the page contradicts itself.
 */
final class RowFormChoice {

  /** The row form and what the page pays for its shapes take at most so many tenths of the slotted form. */
  private static final int MOST_TENTHS = 9;

  private RowFormChoice() {}

  /**
   * Write a page in the row form if the rules say so.
   *
   * @param sink gets the image, or nothing
   * @param page the page as it is before it is written: every record in the heap, no text compressed
   * @param salt the salt of the page, 0 for none
   * @param shapes adds the shapes of the page, in the row form only
   * @param slottedBytes the bytes of the image of the page in the slotted form
   * @return {@code null} if the image was written, or why the page keeps the slotted form
   * @throws IllegalStateException if the records and the overflow references of the page contradict each
   *         other; nothing may be stored then
   */
  static @Nullable String write(final BytesOut<?> sink, final ResourceConfiguration config,
      final KeyValueLeafPage page, final long salt, final ShapeAppender shapes, final long slottedBytes) {
    if (page.getIndexType() != IndexType.DOCUMENT || config.hashType != HashType.NONE || config.areDeweyIDsStored) {
      return "the resource or the index has no row form";
    }
    final long pageKey = page.getPageKey();
    if (page.getSideSlotCount() != 0 || pageKey > RowPageImage.MAX_PAGE_KEY) {
      return "the page has records beside its heap, or its key is too large";
    }
    page.ensureAllChunks();
    final RowPageEncoder encoder = RowPageEncoder.current();
    String reason = encoder.encode(page.getSlottedPage(), pageKey);
    if (reason == null) {
      reason = compareReferences(page, encoder);
    }
    if (reason != null) {
      return reason;
    }
    final Map<Long, PageReference> references = page.getReferencesMap();
    final long bytes = RowPageImage.bytes(pageKey, page.getRevision(), salt, references, encoder.bodyBytes());
    if (!encoder.paysForShapes(shapes, saved(bytes, slottedBytes))) {
      return "the row form does not save a tenth";
    }
    if (!encoder.addShapes(shapes)) {
      return "the shape table is full";
    }
    RowPageImage.write(sink, pageKey, page.getRevision(), salt, references, encoder);
    return null;
  }

  /** How many bytes a row page may still spend on shapes, below 0 if it is too large itself. */
  static long saved(final long rowBytes, final long slottedBytes) {
    return slottedBytes * MOST_TENTHS / 10 - rowBytes;
  }

  private static @Nullable String compareReferences(final KeyValueLeafPage page, final RowPageEncoder encoder) {
    final long pageKey = page.getPageKey();
    final long[] references = OverflowReferences.slots(pageKey, page.getReferencesMap());
    boolean twice = false;
    for (int record = 0; record < encoder.records(); record++) {
      final int slot = encoder.slot(record);
      final boolean hasReference = OverflowReferences.has(references, slot);
      if (encoder.hasOverflowValue(record) && !hasReference) {
        throw new IllegalStateException("The value of slot " + slot + " of page " + pageKey
            + " is in an overflow page, and the page names none");
      }
      twice |= hasReference && !encoder.hasOverflowValue(record);
    }
    return twice
        ? "a record is complete and has an overflow page"
        : null;
  }
}
