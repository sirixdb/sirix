/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.JsonTestHelper;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.foreign.Arena;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-201: the frame caches share one budget, and a frame is given back when nobody uses it. A page
 * that a reader loads while the caches of its resource are swept must therefore keep an owner: it
 * stays in the cache, where eviction finds it, or its last reader frees it.
 *
 * <p>
 * The interleaving is the counterexample of {@code docs/model-checking/reader-page-safety}, model
 * {@code CacheSweep}: the sweep looks a page up, a reader replaces the page the sweep has retired
 * by a fresh one, and only then does the sweep remove the key.
 * </p>
 */
public final class ResourceSweepRacingLoadTest {

  private static final long DATABASE_ID = 987_654_341L;
  private static final long RESOURCE_ID = 7L;
  private static final int SIXTY_FOUR_KB = 64 * 1024;

  /** The sweep under test and the cache whose entry it races for. */
  enum Sweep {
    RESOURCE_RECORD_PAGES(true, false), RESOURCE_FRAGMENTS(true, true), DATABASE_RECORD_PAGES(false,
        false), DATABASE_FRAGMENTS(false, true);

    private final boolean oneResource;
    private final boolean fragments;

    Sweep(final boolean oneResource, final boolean fragments) {
      this.oneResource = oneResource;
      this.fragments = fragments;
    }

    private Cache<PageReference, KeyValueLeafPage> cache() {
      final BufferManager buffers = Databases.getGlobalBufferManager();
      return fragments
          ? buffers.getRecordPageFragmentCache()
          : buffers.getRecordPageCache();
    }

    private void run() {
      if (oneResource) {
        Databases.clearCachesForResource(DATABASE_ID, RESOURCE_ID);
      } else {
        Databases.clearCachesForDatabase(DATABASE_ID);
      }
    }
  }

  private Arena arena;

  @BeforeEach
  @SuppressWarnings("MustBeClosedChecker") // fixture-scoped arena, closed in teardown
  void setUp() {
    JsonTestHelper.deleteEverything();
    Databases.getGlobalBufferManager().clearAllCaches();
    arena = Arena.ofShared();
  }

  @AfterEach
  void tearDown() {
    Databases.getGlobalBufferManager().clearAllCaches();
    JsonTestHelper.deleteEverything();
    arena.close();
  }

  private KeyValueLeafPage newPage() {
    return new KeyValueLeafPage(1L, IndexType.DOCUMENT,
        new ResourceConfiguration.Builder("resourceSweepRacingLoad").build(), 1, arena.allocate(SIXTY_FOUR_KB), null);
  }

  @ParameterizedTest
  @EnumSource(Sweep.class)
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  void aPageLoadedDuringTheSweepKeepsAnOwner(final Sweep sweep) {
    final Cache<PageReference, KeyValueLeafPage> cache = sweep.cache();
    final PageReference key = new PageReference().setKey(4096L).setDatabaseId(DATABASE_ID).setResourceId(RESOURCE_ID);
    final KeyValueLeafPage swept = newPage();
    final KeyValueLeafPage loaded = newPage();
    cache.put(key, swept);

    final CompletableFuture<Void> sweeper;
    // The sweep needs the monitor of the page to close it. Holding it stops the sweep between the
    // moment the page is retired and the moment its key is removed; nothing in the product changes.
    synchronized (swept) {
      sweeper = CompletableFuture.runAsync(sweep::run);
      while (!swept.isOrphaned()) {
        assertFalse(sweeper.isDone(), "precondition: the sweep must meet the cached page");
        Thread.onSpinWait();
      }
      final KeyValueLeafPage read = cache.getOrLoadAndGuard(key, _ -> loaded);
      assertSame(loaded, read, "precondition: a reader that finds the retired page loads a fresh one");
      assertNotSame(swept, read);
    }
    sweeper.join();

    assertFalse(loaded.isClosed(), "the reader still holds its guard");
    loaded.releaseGuard();

    assertTrue(loaded.isClosed() || cache.get(key) == loaded,
        "after its last reader the page is neither cached nor freed: its frame is lost for the life of the process");
  }
}
