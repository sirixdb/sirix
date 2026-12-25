/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.CompactImagePool.Block;
import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import org.jspecify.annotations.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * A cached compact image for the relief tests. It names itself on its pool block as the HOT-leaf
 * decode does, keeps the guard, orphan and close contract of a real page, and gives its block back
 * when it is torn down.
 *
 * <p>
 * It reports every look an eviction scan takes at it: the scan finds the page guarded and asks no
 * further, or asks for its block class ({@link #holdsCompactImageBlockOfClass(int)}).
 */
final class CompactImagePageStub implements CacheablePage {

  private final long pageKey;

  private final long imageBytes;

  private final Consumer<CompactImagePageStub> onLook;

  /** The block this image was decoded into; {@code null} for an image without one. */
  private final @Nullable Block block;

  private volatile boolean hot;

  private int guards;

  private boolean orphaned;

  private boolean closed;

  private boolean failsOnClose;

  private volatile @Nullable PageReference cacheKey;

  CompactImagePageStub(final long pageKey, final long imageBytes, final @Nullable Block block,
      final Consumer<CompactImagePageStub> onLook) {
    this.pageKey = pageKey;
    this.imageBytes = imageBytes;
    this.block = block;
    this.onLook = onLook;
    if (block != null) {
      block.heldBy(this);
    }
  }

  /** The same image, whose teardown gives its block back and then fails. */
  CompactImagePageStub failingOnClose() {
    failsOnClose = true;
    return this;
  }

  /** The image's storage; only for an image that holds a block. */
  MemorySegment imageBytes() {
    return Objects.requireNonNull(block, "the image holds no block").segment();
  }

  @Override
  public long getActualMemorySize() {
    return imageBytes;
  }

  @Override
  public synchronized boolean holdsCompactImageBlockOfClass(final int asked) {
    onLook.accept(this);
    return !closed && block != null && asked == block.classIndex();
  }

  @Override
  public void markAccessed() {
    hot = true;
  }

  @Override
  public boolean isHot() {
    return hot;
  }

  @Override
  public void clearHot() {
    hot = false;
  }

  @Override
  public synchronized boolean acquireGuard() {
    if (closed || orphaned) {
      return false;
    }
    guards++;
    return true;
  }

  @Override
  public synchronized void releaseGuard() {
    if (guards <= 0) {
      throw new IllegalStateException("guard released more often than acquired");
    }
    guards--;
    if (guards == 0 && orphaned) {
      teardown();
    }
  }

  @Override
  public synchronized int getGuardCount() {
    if (guards > 0) {
      onLook.accept(this);
    }
    return guards;
  }

  /** The guards held, without counting as a look. */
  synchronized boolean isGuarded() {
    return guards > 0;
  }

  @Override
  public synchronized boolean isClosed() {
    return closed;
  }

  @Override
  public synchronized void markOrphaned() {
    orphaned = true;
  }

  @Override
  public synchronized void close() {
    orphaned = true;
    if (guards == 0) {
      teardown();
    }
  }

  private void teardown() {
    if (!closed) {
      closed = true;
      if (block != null) {
        block.close();
      }
      if (failsOnClose) {
        throw new IllegalStateException("the teardown of image " + pageKey + " fails");
      }
    }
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
    return cacheKey;
  }

  @Override
  public void setLastCacheKey(final PageReference key) {
    cacheKey = key;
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
