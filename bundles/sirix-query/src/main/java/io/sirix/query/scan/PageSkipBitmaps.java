/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import java.util.HashMap;
import java.util.Map;

import io.sirix.index.pageskip.PageSkipRegistry;

/**
 * Hands a scan the page-skip bitmaps of the content it reads, and no others (QRY-403).
 *
 * <p>
 * {@link PageSkipRegistry} tells contents apart by the page count alone, and a commit can add a
 * field to an existing page. The registry therefore keeps, per resource, the bitmaps of one
 * revision only: the newest one scanned. A revision is named by the incarnation of the resource as
 * well, because a truncation issues numbers again (TXN-404).
 */
final class PageSkipBitmaps {

  private record Content(long incarnationId, int revision) {
  }

  private static final Map<String, Content> NEWEST_SCANNED = new HashMap<>();

  private PageSkipBitmaps() {}

  /**
   * Called once per scan, before it reads. The scan records into the returned handle, also when a
   * newer revision takes the registry over meanwhile.
   *
   * @return the registry's handle, emptied when it held another content; for a revision older than
   *         the newest one scanned a handle of its own, so that the newer bitmaps stay
   */
  static synchronized PageSkipRegistry.Handle handleFor(final String resourceKey, final long incarnationId,
      final int revision) {
    final Content scanned = new Content(incarnationId, revision);
    final Content newest = NEWEST_SCANNED.get(resourceKey);
    if (newest != null && newest.incarnationId == incarnationId && newest.revision > revision) {
      return new PageSkipRegistry.Handle();
    }
    if (!scanned.equals(newest)) {
      PageSkipRegistry.uninstall(resourceKey);
      NEWEST_SCANNED.put(resourceKey, scanned);
    }
    return PageSkipRegistry.handleFor(resourceKey);
  }
}
