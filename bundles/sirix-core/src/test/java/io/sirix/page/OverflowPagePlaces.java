/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.io.Writer;
import io.sirix.settings.Constants;

import static java.util.Objects.requireNonNull;

/**
 * Gives the overflow pages of a page made by hand their places, as a commit does before it writes
 * the page that names them. Without a place such a page can be serialized, but not read again
 * (FMT-249).
 */
final class OverflowPagePlaces {
  private static final long FIRST_OFFSET = 8_192;

  private OverflowPagePlaces() {}

  static void assign(final ResourceConfiguration config, final KeyValueLeafPage page) {
    requireNonNull(page).materializePendingRecords(requireNonNull(config));
    long offset = FIRST_OFFSET;
    for (final PageReference reference : page.getReferencesMap().values()) {
      if (reference.getKey() == Constants.NULL_ID_LONG) {
        reference.setKey(offset);
        reference.setOverflowHash(offset & 0xFFFF_FFFFL);
        offset += Writer.PAGE_FRAGMENT_BYTE_ALIGN;
      }
    }
  }
}
