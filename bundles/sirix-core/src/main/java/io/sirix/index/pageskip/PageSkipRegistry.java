/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.pageskip;

import org.jspecify.annotations.Nullable;
import org.roaringbitmap.RoaringBitmap;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Per-resource "nameKey → pages-containing-nameKey" page-skip index.
 *
 * <p>
 * Analytical scans that anchor on a single JSON field currently iterate every leaf page in the
 * resource, fetch each page, and call
 * {@code KeyValueLeafPage.getObjectKeySlotsForNameKey(anchorNameKey)}, bailing when the slot list
 * is empty. At 100M records (~100K pages) any non-universal field lives on a fraction of pages; the
 * wasted fetches dominate.
 *
 * <h2>Build strategy — opportunistic, zero install cost</h2> A 100K-page eager build would itself
 * fetch every page once, negating the benefit on the first query. Instead the registry is
 * <em>populated as a side-effect of the first scan that anchors on a given nameKey</em>. That scan
 * has to fetch every page anyway to produce its result; it emits the set of pages where
 * {@code anchorNameKey} matched via {@link Handle#record(int, int, long, RoaringBitmap)}. Every
 * subsequent scan of the same revision anchored on the same nameKey reads the bitmap in O(#matching
 * pages) and skips the rest.
 *
 * <h2>One revision</h2> A bitmap belongs to one revision (QRY-209). A commit that gives a field to
 * a record on an existing page changes no page count, so the number of pages does not tell two
 * revisions apart. The incarnation of the resource is part of the key as well: after a truncation,
 * or when a resource is created again under the same name, another revision can have the same
 * number. The commit time would not tell the two apart, because a caller may choose it.
 *
 * <h2>Thread-safety</h2> Backed by a {@link ConcurrentHashMap} of resource-key → per-resource
 * handle. First writer wins; once published a bitmap is immutable.
 */
public final class PageSkipRegistry {

  /** What a scan found, by its anchor and the revision it read. */
  private record Scan(int nameKey, int revision, long incarnationId) {
  }

  /** Per-resource handle. One instance per {@code resourceKey}. */
  public static final class Handle {

    /** Bitmaps kept for one resource; a resource that gets more of them begins again. */
    static final int MAX_SCANS = 1024;

    private final ConcurrentMap<Scan, RoaringBitmap> pagesOfScan = new ConcurrentHashMap<>();

    /**
     * @param nameKey the anchor nameKey to look up
     * @param revision the revision the caller is about to scan
     * @param incarnationId the resource's incarnation id, read before that revision was opened
     * @return sorted page keys that contain at least one slot with {@code nameKey}, or {@code null} if
     *         no scan of this revision has found them yet (the caller must visit every page and should
     *         call {@link #record} at the end)
     */
    public int @Nullable [] pagesOf(final int nameKey, final int revision, final long incarnationId) {
      final RoaringBitmap pages = pagesOfScan.get(new Scan(nameKey, revision, incarnationId));
      return pages == null
          ? null
          : pages.toArray();
    }

    /**
     * Publish a page-skip bitmap built by a full scan. First writer wins; later calls for the same
     * anchor and revision are ignored.
     *
     * @param nameKey the anchor nameKey of the completed scan
     * @param revision the revision it read
     * @param incarnationId the resource's incarnation id, read before that revision was opened
     * @param matchingPages the pages that hold the anchor. The registry takes ownership of the bitmap —
     *        callers must not mutate it after this call. An empty one is useful too: it tells later
     *        scans that no page is worth a visit.
     */
    public void record(final int nameKey, final int revision, final long incarnationId,
        final RoaringBitmap matchingPages) {
      Objects.requireNonNull(matchingPages, "matchingPages");
      if (pagesOfScan.size() >= MAX_SCANS) {
        pagesOfScan.clear();
      }
      pagesOfScan.putIfAbsent(new Scan(nameKey, revision, incarnationId), matchingPages);
    }

    /** @return the number of scans recorded and still held */
    public int size() {
      return pagesOfScan.size();
    }
  }

  private static final ConcurrentMap<String, Handle> REGISTRY = new ConcurrentHashMap<>();

  private PageSkipRegistry() {}

  /**
   * @return the handle for {@code resourceKey}, creating it on first access. The handle outlives any
   *         specific revision; every bitmap in it is bound to the one it was read from.
   */
  public static Handle handleFor(final String resourceKey) {
    if (resourceKey == null)
      return null;
    return REGISTRY.computeIfAbsent(resourceKey, k -> new Handle());
  }

  /** @return the installed handle without creating one. */
  public static Handle lookup(final String resourceKey) {
    if (resourceKey == null)
      return null;
    return REGISTRY.get(resourceKey);
  }

  /** Remove the handle for {@code resourceKey}. */
  public static void uninstall(final String resourceKey) {
    if (resourceKey == null)
      return;
    REGISTRY.remove(resourceKey);
  }

  /** Drop every entry — for test isolation. */
  public static void clear() {
    REGISTRY.clear();
  }
}
