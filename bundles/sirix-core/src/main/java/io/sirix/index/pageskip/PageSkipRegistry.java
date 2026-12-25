/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.pageskip;

import it.unimi.dsi.fastutil.ints.Int2ObjectMap;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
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
 * {@code anchorNameKey} matched via
 * {@link #recordCompleteScan(String, int, RoaringBitmap, long, int)}. Every subsequent scan of the
 * same revision anchored on the same nameKey reads the bitmap in O(#matching pages) and skips the
 * rest.
 *
 * <h2>Validity</h2> A bitmap is valid only for the revision it was built from: any commit may add
 * the nameKey to an existing page, without changing the page count. The resource's incarnation id
 * is part of that identity, because a truncation lets later commits reuse the number of a removed
 * revision (TXN-404). One bitmap is kept per nameKey, that of the revision scanned last.
 *
 * <h2>Thread-safety</h2> Backed by a {@link ConcurrentHashMap} of resource-key → per-resource
 * handle. Per-resource handles use a {@link ConcurrentHashMap} from {@code nameKey} to
 * {@link Entry}. Of several complete scans of one revision the first one's bitmap stays; a
 * published entry is immutable.
 */
public final class PageSkipRegistry {

  /** Per-(resource, nameKey) record: the bitmap and the revision it describes. */
  private static final class Entry {
    final RoaringBitmap bitmap;
    final long incarnationId;
    final int revision;

    Entry(final RoaringBitmap bitmap, final long incarnationId, final int revision) {
      this.bitmap = bitmap;
      this.incarnationId = incarnationId;
      this.revision = revision;
    }

    boolean describes(final long incarnationId, final int revision) {
      return this.revision == revision && this.incarnationId == incarnationId;
    }
  }

  /** Per-resource handle. One instance per {@code resourceKey}. */
  public static final class Handle {
    private final ConcurrentMap<Integer, Entry> byNameKey = new ConcurrentHashMap<>();

    /**
     * @param nameKey the anchor nameKey to look up
     * @param incarnationId the resource's incarnation id, read before {@code revision} was opened
     * @param revision the revision the caller is about to scan
     * @return sorted page keys that contain at least one slot with {@code nameKey} in that revision, or
     *         {@code null} if no bitmap of it is kept (the caller must scan every page and should call
     *         {@link #record} at the end)
     */
    public int[] pagesFor(final int nameKey, final long incarnationId, final int revision) {
      final Entry e = byNameKey.get(nameKey);
      if (e == null || !e.describes(incarnationId, revision))
        return null;
      if (e.bitmap.isEmpty())
        return EMPTY_INT_ARRAY;
      return e.bitmap.toArray();
    }

    /** The pages of whichever revision was scanned last: for diagnostics, never for a scan. */
    public int[] pagesForOrNull(final int nameKey) {
      final Entry e = byNameKey.get(nameKey);
      if (e == null || e.bitmap.isEmpty())
        return null;
      return e.bitmap.toArray();
    }

    /**
     * Publish a page-skip bitmap built by a full scan. Replaces the bitmap of another revision; of
     * several scans of one revision the first stays.
     *
     * @param nameKey the anchor nameKey of the completed scan
     * @param matchingPages pages whose {@code getObjectKeySlotsForNameKey} returned at least one match.
     *        The registry takes ownership of the bitmap: callers must not mutate it after this call. An
     *        empty bitmap is useful, it lets later scans visit no page.
     * @param incarnationId the resource's incarnation id, read before the scanned revision was opened
     * @param revision the revision the scan read
     */
    public void record(final int nameKey, final RoaringBitmap matchingPages, final long incarnationId,
        final int revision) {
      Objects.requireNonNull(matchingPages, "matchingPages");
      final Entry scanned = new Entry(matchingPages, incarnationId, revision);
      byNameKey.merge(nameKey, scanned, (kept, fresh) -> kept.describes(incarnationId, revision)
          ? kept
          : fresh);
    }

    /** @return distinct nameKey count recorded so far. */
    public int size() {
      return byNameKey.size();
    }
  }

  private static final ConcurrentMap<String, Handle> REGISTRY = new ConcurrentHashMap<>();
  private static final int[] EMPTY_INT_ARRAY = new int[0];

  private PageSkipRegistry() {}

  /**
   * @return the handle for {@code resourceKey}, creating it on first access. The handle outlives any
   *         specific revision: it is keyed only by resource identity, and each bitmap in it names the
   *         revision it describes.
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

  /**
   * Convenience: record a completed scan's matching pages. Equivalent to
   * {@code handleFor(resourceKey).record(nameKey, pages, incarnationId, revision)}.
   */
  public static void recordCompleteScan(final String resourceKey, final int nameKey, final RoaringBitmap matchingPages,
      final long incarnationId, final int revision) {
    final Handle h = handleFor(resourceKey);
    if (h != null)
      h.record(nameKey, matchingPages, incarnationId, revision);
  }

  // Package-private helper for diagnostic toString in tests.
  static int size() {
    return REGISTRY.size();
  }

  /** For tests: raw access to a handle's backing map for assertions. */
  static Int2ObjectMap<RoaringBitmap> snapshot(final Handle h) {
    if (h == null)
      return new Int2ObjectOpenHashMap<>();
    final Int2ObjectOpenHashMap<RoaringBitmap> out = new Int2ObjectOpenHashMap<>(h.byNameKey.size());
    for (final var e : h.byNameKey.entrySet()) {
      out.put(e.getKey().intValue(), e.getValue().bitmap);
    }
    return out;
  }
}
