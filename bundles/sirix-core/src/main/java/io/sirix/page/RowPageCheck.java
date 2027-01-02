/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.node.Bytes;
import io.sirix.node.BytesIn;
import io.sirix.node.BytesOut;
import io.sirix.page.row.RowPageEncoder;
import io.sirix.page.row.ShapeTable;

import java.util.Arrays;

/** The whole check of a row page, for tools and tests that look at a page by itself (FMT-268). */
final class RowPageCheck {

  private RowPageCheck() {}

  /**
   * Decode every record, encode them again and compare the two images.
   *
   * @param image the page from its kind on
   * @param table a shape table that has the shapes of the page
   * @throws SirixIOException if the page is damaged, or is not the image that the writer gives
   */
  static RowPageImage check(final byte[] image, final ShapeTable table) {
    final BytesIn<?> source = Bytes.wrapForRead(image);
    if (image.length == 0 || source.readByte() != PageKind.ROW_PAGE.getID()) {
      throw RowPageImage.damage(-1, "it has another page kind");
    }
    final RowPageImage page = RowPageImage.read(source);
    final RowPageEncoder encoder = RowPageEncoder.current();
    final String difference = encoder.encodeAgain(page.decode(table));
    if (difference != null) {
      throw RowPageImage.damage(page.pageKey(), difference);
    }
    final BytesOut<?> again = Bytes.elasticOffHeapByteBuffer(image.length);
    RowPageImage.write(again, page.pageKey(), page.revision(), page.salt(), page.references(),
        page.olderFragmentChecksums(), encoder);
    if (!Arrays.equals(again.toByteArray(), image)) {
      throw RowPageImage.damage(page.pageKey(), "the writer stores its records in another form");
    }
    return page;
  }
}
