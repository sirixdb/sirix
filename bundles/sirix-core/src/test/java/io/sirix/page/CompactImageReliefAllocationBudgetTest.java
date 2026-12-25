/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.budget.ZeroAllocationBudget.Workload;
import io.sirix.cache.BufferManagerImpl;
import io.sirix.cache.CompactImagePool;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.index.hot.cache.HOTFragmentCache;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-304 on the engine's own parts: HOT leaves decoded from their stored bytes into the process's
 * compact-image pool, cached in a buffer manager's compact half, relieved through the relief that
 * manager registers. Nothing is timed. An exact-zero allocation budget (CONV-306).
 */
@Isolated
final class CompactImageReliefAllocationBudgetTest {

  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("compact-image-engine-relief")
                           .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                           .byteHandlerPipeline(new ByteHandlerPipeline())
                           .build();

  private static final int CACHED = 512;

  /** MEM-304: blocks one relief may examine. */
  private static final int EXAMINED_AT_MOST = 32;

  private static final int RELIEFS = 1_024;

  /** Images that fill whole slab units of the class, twice as many as the longest window relieves. */
  private static final int FULL_CLASS = 4 * RELIEFS;

  private final List<HOTLeafPage> cached = new ArrayList<>();

  private CompactImagePool.Relief previousRelief;

  private FrameSlotAllocator.PressureListener previousListener;

  private BufferManagerImpl manager;

  private ShardedPageCache<HOTLeafPage> compactHalf;

  private byte[] wire;

  private int blockClass;

  @BeforeEach
  void openManager() throws IOException {
    previousRelief = CompactImagePool.engineRelief();
    previousListener = FrameSlotAllocator.pressureListener();
    manager = new BufferManagerImpl(1L << 20, 1L << 20, 1L << 20, 16, 16, 16);
    compactHalf = ((HOTFragmentCache) manager.getHOTLeafFragmentCache()).compactImages();
    wire = wireImage();
    final HOTLeafPage probe = decode();
    blockClass = blockClassOf(probe);
    probe.close();
  }

  @AfterEach
  void closeManager() {
    CompactImagePool.setRefuseEngineLeasesForTesting(false);
    manager.close();
    CompactImagePool.setEngineRelief(previousRelief);
    FrameSlotAllocator.setPressureListener(previousListener);
  }

  @Test
  @DisplayName("MEM-304: one refused decode of a warm class looks at 32 of its 4,096 cached images, not at all of them")
  void aRefusedDecodeLooksAtABoundedNumberOfCachedImages() throws IOException {
    cacheImages(FULL_CLASS);
    CompactImagePool.setRefuseEngineLeasesForTesting(true);

    decode().close();

    // The relief takes the hot bit of a recently used image it looks at and spares, so the images that
    // are no longer hot, the evicted one included, are the images it looked at.
    int lookedAt = 0;
    int evicted = 0;
    for (final HOTLeafPage page : cached) {
      if (page.isClosed()) {
        evicted++;
        lookedAt++;
      } else if (!page.isHot()) {
        lookedAt++;
      }
    }
    assertEquals(1, evicted, "one refused lease evicts one image");
    assertTrue(lookedAt <= EXAMINED_AT_MOST, "images looked at for one refused lease: " + lookedAt);
  }

  @Test
  @DisplayName("MEM-304: relieving a full class allocates nothing, per image it evicts")
  void anEvictingReliefAllocatesNothing() throws Exception {
    final CompactImagePool.Relief relief = CompactImagePool.engineRelief();
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a compact-image relief that evicts", RELIEFS, 2,
        new Workload() {
          @Override
          public void prepare(final int operations) throws IOException {
            // The engine relieves a class only when it has no free block, so every block holds an image.
            compactHalf.clear();
            cached.clear();
            cacheImages(FULL_CLASS);
          }

          @Override
          public long run(final int operations, final int plantedObjects) {
            return relieve(relief, operations, plantedObjects);
          }

          @Override
          public void verify(final int operations, final long evicted) {
            assertEquals(operations, evicted, "every relief evicted one image");
            assertEquals(FULL_CLASS - evicted, compactHalf.size());
          }
        });
  }

  @Test
  @DisplayName("MEM-304: a relief that finds every image of the class guarded allocates nothing")
  void aFruitlessReliefAllocatesNothing() throws Exception {
    cacheImages(CACHED);
    for (final HOTLeafPage page : cached) {
      assertTrue(page.acquireGuard());
    }
    final CompactImagePool.Relief relief = CompactImagePool.engineRelief();
    try {
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "a compact-image relief that finds only guards",
          RELIEFS, 2, new Workload() {
            @Override
            public long run(final int operations, final int plantedObjects) {
              return relieve(relief, operations, plantedObjects);
            }

            @Override
            public void verify(final int operations, final long evicted) {
              assertEquals(0L, evicted, "a guarded image is never evicted");
              assertEquals(CACHED, compactHalf.size());
            }
          });
    } finally {
      cached.forEach(HOTLeafPage::releaseGuard);
    }
  }

  private long relieve(final CompactImagePool.Relief relief, final int reliefs, final int plantedObjects) {
    long evicted = 0L;
    for (int i = 0; i < reliefs; i++) {
      if (relief.evictOneImageOfClass(blockClass)) {
        evicted++;
      }
      if (i < plantedObjects) {
        ZeroAllocationBudget.plant();
      }
    }
    return evicted;
  }

  private void cacheImages(final int images) throws IOException {
    for (int i = 0; i < images; i++) {
      final HOTLeafPage page = decode();
      compactHalf.put(new PageReference().setKey(1_000L + i).setDatabaseId(0).setResourceId(0), page);
      cached.add(page);
    }
  }

  private static int blockClassOf(final HOTLeafPage page) {
    for (int classIndex = 0;; classIndex++) {
      if (page.holdsCompactImageBlockOfClass(classIndex)) {
        return classIndex;
      }
    }
  }

  private HOTLeafPage decode() throws IOException {
    return (HOTLeafPage) new PagePersister().deserializeHOTLeafFragment(CONFIG,
        new MemorySegmentBytesIn(MemorySegment.ofArray(wire)), SerializationType.DATA);
  }

  private static byte[] wireImage() throws IOException {
    final HOTLeafPage source = new HOTLeafPage(1, 7, IndexType.PROJECTION);
    try (MemorySegmentBytesOut out = new MemorySegmentBytesOut(128 * 1024)) {
      assertTrue(source.put(new byte[] {7, 1}, new byte[] {31}));
      assertTrue(source.put(new byte[] {7, 2}, new byte[] {32}));
      source.setCompleteDump(true);
      new PagePersister().serializePage(CONFIG, out, source, SerializationType.DATA);
      return out.toByteArray();
    } finally {
      source.close();
    }
  }
}
