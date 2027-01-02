/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.Bytes;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/** The row form of the stored document pages of a closed resource, for tests of other packages. */
public final class RowPageStoreCheck {

  private RowPageStoreCheck() {}

  /**
   * Encode every stored document page, decode it and compare it with what was stored, byte for byte. A
   * page with a record in the general form, and one without a record, has to keep the slotted form
   * (FMT-265). A page without a record names the overflow pages of records that are there as a whole.
   *
   * @return the number of pages with a row form
   */
  public static int requireEveryPage(final Path resource) {
    final RowPageRoundTrip roundTrip = new RowPageRoundTrip();
    try {
      final ResourceConfiguration config = ResourceConfiguration.deserialize(resource);
      StoredDocumentPages.visit(resource, (page, bytes) -> {
        if (hasNoRecord(page) || hasRecordInGeneralForm(page)) {
          assertNotNull(RowFormChoice.write(Bytes.elasticOffHeapByteBuffer(), config, page, 0,
              new ShapeAppender(ShapeTable.EMPTY), RowPageRoundTrip.ALWAYS, 0));
        } else {
          roundTrip.require(config, page, bytes);
        }
      });
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    return roundTrip.pages;
  }

  private static boolean hasNoRecord(final KeyValueLeafPage page) {
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      if (PageLayout.isSlotPopulated(page.getSlottedPage(), slot)) {
        return false;
      }
    }
    return true;
  }

  /** The directory has no kind for such a record, as for a removed marker. */
  private static boolean hasRecordInGeneralForm(final KeyValueLeafPage page) {
    for (int slot = 0; slot < PageLayout.SLOT_COUNT; slot++) {
      if (PageLayout.isSlotPopulated(page.getSlottedPage(), slot)
          && PageLayout.getDirNodeKindId(page.getSlottedPage(), slot) == 0
          && PageLayout.getDirDataLength(page.getSlottedPage(), slot) > 1) {
        return true;
      }
    }
    return false;
  }
}
