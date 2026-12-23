/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.IndexType;
import io.sirix.page.PageReference;

/**
 * A cacheable page that weighs one frame of a given size, for slot-relief tests (MEM-103): it can
 * be made hot, guarded, or fail when it is closed, and records whether it was torn down. Being
 * cached does not make it hot.
 */
final class FramePageStub implements CacheablePage {

  private final long pageKey;
  private final long frameBytes;
  private final boolean failOnClose;
  private boolean refusesGuards;
  private boolean failsOnNextClockVisit;
  private boolean hot;
  private int guards;
  private boolean closed;
  private PageReference lastCacheKey;

  private FramePageStub(final long pageKey, final long frameBytes, final boolean failOnClose) {
    this.pageKey = pageKey;
    this.frameBytes = frameBytes;
    this.failOnClose = failOnClose;
  }

  static FramePageStub ofFrame(final long pageKey, final long frameBytes) {
    return new FramePageStub(pageKey, frameBytes, false);
  }

  static FramePageStub failingOnClose(final long pageKey, final long frameBytes) {
    return new FramePageStub(pageKey, frameBytes, true);
  }

  /** Put this page into {@code cache} under its own key. */
  FramePageStub cachedIn(final ShardedPageCache<CacheablePage> cache) {
    cache.put(MemCachePageStub.keyOf(pageKey), this);
    return this;
  }

  /**
   * A page that another thread closes between its load and its guard: still open, but unguardable.
   */
  synchronized FramePageStub refusingGuards() {
    refusesGuards = true;
    return this;
  }

  /**
   * A page whose state the clock cannot read: the next visit of the clock throws out of the walk, a
   * later one reads it normally.
   */
  synchronized FramePageStub failingOnNextClockVisit() {
    failsOnNextClockVisit = true;
    return this;
  }

  synchronized FramePageStub hot() {
    hot = true;
    return this;
  }

  synchronized FramePageStub guarded() {
    guards++;
    return this;
  }

  @Override
  public long getActualMemorySize() {
    return frameBytes;
  }

  @Override
  public boolean holdsFrameOfClass(final int classIdx) {
    return FrameSlotAllocator.indexForSize(frameBytes) == classIdx;
  }

  @Override
  public void markAccessed() {
    // Hot only when a test says so (hot()), so that caching a page does not hide an eviction.
  }

  @Override
  public synchronized boolean isHot() {
    if (failsOnNextClockVisit) {
      failsOnNextClockVisit = false;
      throw new IllegalStateException("injected clock-visit failure of page " + pageKey);
    }
    return hot;
  }

  @Override
  public synchronized void clearHot() {
    hot = false;
  }

  @Override
  public synchronized boolean acquireGuard() {
    if (closed || refusesGuards) {
      return false;
    }
    guards++;
    return true;
  }

  @Override
  public synchronized void releaseGuard() {
    guards--;
  }

  @Override
  public synchronized int getGuardCount() {
    return guards;
  }

  @Override
  public synchronized boolean isClosed() {
    return closed;
  }

  @Override
  public void markOrphaned() {
    // Teardown happens in close().
  }

  @Override
  public synchronized void close() {
    if (failOnClose) {
      throw new IllegalStateException("injected close failure of page " + pageKey);
    }
    closed = true;
  }

  @Override
  public void incrementVersion() {
    // No version-dependent readers in these tests.
  }

  @Override
  public long getPageKey() {
    return pageKey;
  }

  @Override
  public PageReference lastCacheKey() {
    return lastCacheKey;
  }

  @Override
  public void setLastCacheKey(final PageReference cacheKey) {
    this.lastCacheKey = cacheKey;
  }

  @Override
  public int getRevision() {
    return 1;
  }

  @Override
  public IndexType getIndexType() {
    return IndexType.DOCUMENT;
  }
}
