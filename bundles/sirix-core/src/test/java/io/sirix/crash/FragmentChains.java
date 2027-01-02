/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.page.PageKind;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.PageFragmentKey;
import io.sirix.settings.Constants;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

/**
 * How many document pages of a store, each once for every revision, are made of more than one fragment, and how many of these have
 * a fragment of each form.
 */
record FragmentChains(int all, int ofBothForms) {

  static FragmentChains of(final Path database, final String resource, final JsonResourceSession session) throws IOException {
    final Path data = database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                              .resolve(resource)
                              .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                              .resolve("sirix.data");
    int all = 0;
    int ofBothForms = 0;
    try (final FileChannel file = FileChannel.open(data)) {
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          for (long page = 0; page <= reader.getMaxNodeKey() >> Constants.NDP_NODE_COUNT_EXPONENT; page++) {
            final PageReference newest = reader.getStorageEngineReader().getLeafPageReference(page, 0, IndexType.DOCUMENT);
            if (newest == null) {
              requireNoRecord(reader, page);
              continue;
            }
            if (newest.getPageFragments().isEmpty()) {
              continue;
            }
            all++;
            final boolean rows = isOfRows(file, newest.getKey());
            for (final PageFragmentKey older : newest.getPageFragments()) {
              if (isOfRows(file, older.key()) != rows) {
                ofBothForms++;
                break;
              }
            }
          }
        }
      }
    }
    return new FragmentChains(all, ofBothForms);
  }

  /** A page whose records were all made and removed by one transaction was never written. No other page may be missing. */
  private static void requireNoRecord(final JsonNodeReadOnlyTrx reader, final long page) {
    final long first = page << Constants.NDP_NODE_COUNT_EXPONENT;
    for (long nodeKey = first; nodeKey < first + Constants.NDP_NODE_COUNT; nodeKey++) {
      if (reader.moveTo(nodeKey)) {
        throw new AssertionError("revision " + reader.getRevisionNumber() + " has node " + nodeKey + ", but no page " + page);
      }
    }
  }

  private static boolean isOfRows(final FileChannel file, final long offset) throws IOException {
    final ByteBuffer kind = ByteBuffer.allocate(1);
    file.read(kind, offset + Integer.BYTES);
    return kind.get(0) != PageKind.KEYVALUELEAFPAGE.getID();
  }
}
