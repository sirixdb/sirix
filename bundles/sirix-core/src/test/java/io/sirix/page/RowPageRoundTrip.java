/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.page.row.LabelsBesideRows;
import io.sirix.page.row.RowPageDecoder;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;

import org.jspecify.annotations.Nullable;

import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Encodes pages in the row form, whether it saves something or not, and compares every record that
 * comes back with the one of the slotted form, byte for byte. Beside that it counts what the choice of
 * FMT-265 gives.
 */
final class RowPageRoundTrip {

  static final long ALWAYS = Long.MAX_VALUE / 16;

  private final ShapeAppender all = new ShapeAppender(ShapeTable.EMPTY);
  private final ShapeAppender chosen = new ShapeAppender(ShapeTable.EMPTY);

  int pages;
  int records;
  int rowPages;
  long slottedBytes;
  /** The images of the pages with the form that each gets. */
  long chosenBytes;
  /** The images if every page has the row form. */
  long rowBytes;
  /** Why pages kept the slotted form, with their number. */
  final Map<String, Integer> declined = new TreeMap<>();

  ShapeTable shapes() {
    return all.table();
  }

  /** The bytes of the shapes that the chosen pages use. */
  long shapeBytes() {
    return chosen.hasNewShapes()
        ? chosen.page().shapeBytes().length
        : 0;
  }

  long allShapeBytes() {
    return all.hasNewShapes()
        ? all.page().shapeBytes().length
        : 0;
  }

  /** Take a page, which must have a row form. */
  byte[] require(final KeyValueLeafPage page, final long imageBytes) {
    final byte[] image = encode(page, all);
    requireSame(page, image, all.table());
    pages++;
    slottedBytes += imageBytes;
    rowBytes += image.length;
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    final String reason = RowFormChoice.write(sink, page, 0, chosen, imageBytes, 0);
    if (reason == null) {
      rowPages++;
      chosenBytes += sink.writePosition();
    } else {
      declined.merge(reason, 1, Integer::sum);
      chosenBytes += imageBytes;
    }
    return image;
  }

  static byte[] encode(final KeyValueLeafPage page, final ShapeAppender shapes) {
    final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer();
    assertNull(RowFormChoice.write(sink, page, 0, shapes, ALWAYS, 0), "page " + page.getPageKey());
    return sink.toByteArray();
  }

  /** Decode an image and compare it with the page it was made of. */
  void requireSame(final KeyValueLeafPage page, final byte[] image, final ShapeTable table) {
    final RowPageImage decoded = RowPageCheck.check(image, table);
    assertEquals(page.getPageKey(), decoded.pageKey());
    assertEquals(page.getRevision(), decoded.revision());
    requireSameReferences(page.getReferencesMap(), decoded.references());
    final RowPageDecoder decoder = decoded.decode(table);
    int recordIndex = 0;
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      if (!PageLayout.isSlotPopulated(page.getSlottedPage(), slot)) {
        continue;
      }
      assertTrue(recordIndex < decoder.records(), "slot " + slot + " is missing");
      assertEquals(slot, decoder.slot(recordIndex));
      assertEquals(PageLayout.getDirNodeKindId(page.getSlottedPage(), slot), decoder.directoryKind(recordIndex));
      final byte[] back = new byte[decoder.maxBytes(recordIndex)];
      final int length = decoder.writeRecord(recordIndex, back);
      final byte[] stored = page.getSlotAsByteArray(slot);
      assertNotNull(stored);
      assertArrayEquals(stored, Arrays.copyOf(back, length),
          () -> "slot " + decoder.slot(0) + " of page " + page.getPageKey());
      final byte[] label = page.getDeweyIdAsByteArray(slot);
      final byte[] labelBack = new byte[decoder.labelLength(recordIndex)];
      if (labelBack.length > 0) {
        decoder.copyLabel(recordIndex, labelBack, 0);
      }
      assertArrayEquals(label == null
          ? new byte[0]
          : label, labelBack, "the label of slot " + slot);
      recordIndex++;
    }
    assertEquals(recordIndex, decoder.records(), "more records than were stored");
    requireSameLabelsBeside(page, decoder.labelsBeside());
    records += recordIndex;
  }

  private static void requireSameLabelsBeside(final KeyValueLeafPage page, final @Nullable LabelsBesideRows labels) {
    int index = 0;
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      if (page.hasSideSlot(slot)) {
        assertNotNull(labels, "the label of slot " + slot);
        assertEquals(slot, labels.slot(index));
        assertArrayEquals(page.getDeweyIdAsByteArray(slot), labels.label(index), "the label of slot " + slot);
        index++;
      }
    }
    assertEquals(index, labels == null
        ? 0
        : labels.count(), "more labels than were stored");
  }

  private static void requireSameReferences(final Map<Long, PageReference> stored,
      final Map<Long, PageReference> decoded) {
    assertEquals(stored.keySet(), decoded.keySet());
    for (final Map.Entry<Long, PageReference> entry : stored.entrySet()) {
      final PageReference back = decoded.get(entry.getKey());
      assertNotNull(back);
      assertEquals(entry.getValue().getKey(), back.getKey());
      assertEquals(entry.getValue().hasHash(), back.hasHash());
      if (back.hasHash()) {
        assertEquals(entry.getValue().getHashAsLong(), back.getHashAsLong());
      }
    }
  }

  @Override
  public String toString() {
    return "pages " + pages + ", records " + records + ", slotted " + slottedBytes + " B, row form of all " + rowBytes
        + " + shapes " + allShapeBytes() + " B, chosen " + chosenBytes + " + shapes " + shapeBytes() + " B with " + rowPages
        + " row pages, declined " + declined;
  }
}
