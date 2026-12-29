/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.node.BytesOut;
import io.sirix.page.row.ShapeAppender;
import io.sirix.page.row.ShapeTable;

/** Writes a page in the row form, for {@code GapColdCommits}, which is compiled against main too and finds it by its name. */
public final class GapRowWriter {

  private static final ShapeAppender SHAPES = new ShapeAppender(ShapeTable.EMPTY);

  private GapRowWriter() {}

  /** Write the page, whether that saves something or not. */
  public static void write(final ResourceConfiguration config, final BytesOut<?> sink, final KeyValueLeafPage page) {
    final String reason = RowFormChoice.write(sink, config, page, 0, SHAPES, RowPageRoundTrip.ALWAYS);
    if (reason != null) {
      throw new IllegalStateException(reason);
    }
  }
}
