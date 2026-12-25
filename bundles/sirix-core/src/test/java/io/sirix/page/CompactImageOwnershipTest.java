/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.ResourceConfiguration;
import io.sirix.cache.BufferManagerImpl;
import io.sirix.cache.CompactImageLap;
import io.sirix.cache.CompactImagePool;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.index.hot.cache.HOTFragmentCache;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Who owns a compact HOT-leaf image's bytes, and what a reader of a recycled one is guaranteed
 * (MEM-301).
 *
 * <p>
 * The image lives in a compact-image pool block the page owns and gives back from its teardown, so
 * its bytes can be handed to the next image. These tests pin what makes that safe: the block comes
 * back only when no guard holds the page, an optimistic reader whose page was closed can never
 * certify reads taken over bytes the next lease overwrote, and the page sees exactly its image, so
 * a malformed image cannot read an earlier image's bytes. When the account refuses, the image lives
 * in a scratch lease that the fragment cache never retains.
 */
@Isolated
final class CompactImageOwnershipTest {

  private static final ResourceConfiguration CONFIG =
      ResourceConfiguration.newBuilder("compact-image-ownership")
                           .versioningApproach(VersioningType.FULL)
                           .byteHandlerPipeline(new ByteHandlerPipeline())
                           .build();

  private static final byte[] KEY_ONE = {7, 1};

  private static final byte[] KEY_TWO = {7, 2};

  /** Above every block class of the pool. */
  private static final int NO_SUCH_CLASS = 63;

  /** The process-wide relief these tests displace by building their own buffer manager. */
  private CompactImagePool.Relief previousRelief;

  /** The process-wide pressure listener that same constructor displaces. */
  private FrameSlotAllocator.PressureListener previousListener;

  @BeforeEach
  void rememberTheProcessWideState() {
    previousRelief = CompactImagePool.engineRelief();
    previousListener = FrameSlotAllocator.pressureListener();
  }

  @AfterEach
  void acceptLeasesAgain() {
    CompactImagePool.setRefuseEngineLeasesForTesting(false);
    // A buffer manager this test closed must not stay the relief or the pressure listener of the
    // rest of the fork: its caches are empty, so every later shortfall would be relieved by nothing.
    CompactImagePool.setEngineRelief(previousRelief);
    FrameSlotAllocator.setPressureListener(previousListener);
  }

  @Test
  @DisplayName("a decoded compact image holds one pool block, sees exactly its image and gives the block back")
  void aCompactImageHoldsOneBlockAndReturnsIt() throws IOException {
    final byte[] wire = compactWire(new byte[] {31}, new byte[] {32});
    final long address;
    final HOTLeafPage compact = decode(wire);
    try {
      assertTrue(compact.isCompactImage());
      assertTrue(compact.slots().isNative());
      assertFalse(compact.holdsScratchImage());
      assertEquals(1, blockClassesHeld(compact), "the image holds exactly one pool block");
      assertEquals(compact.getUsedSlotsSize(), compact.slots().byteSize(), "the page sees exactly its image");
      address = compact.slots().address();
    } finally {
      compact.close();
    }
    assertEquals(0, blockClassesHeld(compact), "a closed page holds no block");
    final HOTLeafPage next = decode(wire);
    try {
      assertEquals(address, next.slots().address(), "closing the page returned its block for the next image");
    } finally {
      next.close();
    }
  }

  @Test
  @DisplayName("a guarded compact image keeps its block until the last guard goes")
  void aGuardedImageKeepsItsBlock() throws IOException {
    final byte[] wire = compactWire(new byte[] {31}, new byte[] {32});
    final HOTLeafPage compact = decode(wire);
    final long address = compact.slots().address();
    assertTrue(compact.acquireGuard());
    compact.close();
    assertTrue(compact.isOrphaned(), "the close is recorded");
    final HOTLeafPage other = decode(wire);
    try {
      assertNotEquals(address, other.slots().address(), "eviction cannot recycle a guarded image's block");
      assertArrayEquals(new byte[] {31}, compact.copyStoredValue(compact.findEntry(KEY_ONE)),
          "the guarded reader still reads its own image");
    } finally {
      other.close();
    }
    compact.releaseGuard();
    final HOTLeafPage after = decode(wire);
    try {
      assertEquals(address, after.slots().address(), "the last guard returned the block");
    } finally {
      after.close();
    }
  }

  @Test
  @DisplayName("an optimistic reader cannot certify reads of a closed image whose block was leased again")
  void aRecycledBlockInvalidatesTheReadersStamp() throws IOException {
    final HOTLeafPage first = decode(compactWire(new byte[] {31}, new byte[] {32}));
    final long address = first.slots().address();
    // The reader's protocol: binding first, then the stamp, then the content.
    final long binding = first.readStampBinding();
    final long stamp = first.readStamp();
    assertEquals(0L, binding & 1L, "a live image's binding is even");
    assertArrayEquals(new byte[] {31}, first.copyStoredValue(first.findEntry(KEY_ONE)));
    assertTrue(first.validateStamp(binding, stamp), "reads of a live image certify");

    // Eviction: the page publishes closed and invalidates its binding before the block comes back.
    first.close();
    assertFalse(first.validateStamp(binding, stamp), "a closed image certifies nothing");

    // The next image of the same size takes the same block and overwrites those bytes.
    final HOTLeafPage second = decode(compactWire(new byte[] {41}, new byte[] {42}));
    try {
      assertEquals(address, second.slots().address(), "the block was handed to the next image");
      assertArrayEquals(new byte[] {41}, second.copyStoredValue(second.findEntry(KEY_ONE)));
      assertFalse(first.validateStamp(binding, stamp), "and the first reader's stamp still refuses");
    } finally {
      second.close();
    }
  }

  @Test
  @DisplayName("a pooled block changes neither the bytes on the wire nor the image's immutability")
  void aPooledBlockChangesNeitherWireBytesNorImmutability() throws IOException {
    final byte[] wire = compactWire(new byte[] {31}, new byte[] {32});
    final HOTLeafPage compact = decode(wire);
    try {
      assertArrayEquals(wire, serialize(compact), "the image serialises from its own bytes only");
      final Throwable refusal = assertThrows(Throwable.class, () -> compact.put(new byte[] {7, 3}, new byte[] {33}),
          "a compact image refuses mutation");
      assertTrue(refusal.getMessage() != null && refusal.getMessage().contains("immutable"),
          "the refusal must name the contract, not a bounds failure: " + refusal);
    } finally {
      compact.close();
    }
  }

  @Test
  @DisplayName("when the account refuses, the decode answers from a scratch lease of exactly its image")
  void aRefusedLeaseDecodesIntoScratch() throws IOException {
    CompactImagePool.setRefuseEngineLeasesForTesting(true);
    final HOTLeafPage compact = decode(compactWire(new byte[] {31}, new byte[] {32}));
    try {
      assertTrue(compact.holdsScratchImage(), "the image lives in a scratch lease");
      assertEquals(0, blockClassesHeld(compact), "no pool block was taken");
      assertTrue(compact.slots().isNative(), "scratch is native memory, not GC-owned");
      assertEquals(compact.getUsedSlotsSize(), compact.slots().byteSize(), "the page sees exactly its image");
      assertArrayEquals(new byte[] {31}, compact.copyStoredValue(compact.findEntry(KEY_ONE)));
      assertArrayEquals(new byte[] {32}, compact.copyStoredValue(compact.findEntry(KEY_TWO)));
    } finally {
      compact.close();
    }
  }

  @Test
  @DisplayName("the fragment cache never retains a scratch image, and its reader's guard still frees it")
  void theFragmentCacheNeverRetainsAScratchImage() throws IOException {
    final HOTFragmentCache cache = new HOTFragmentCache(1L << 20, 1L << 20);
    final PageReference key = new PageReference().setKey(5).setDatabaseId(0).setResourceId(0);
    CompactImagePool.setRefuseEngineLeasesForTesting(true);
    final HOTLeafPage scratch = decode(compactWire(new byte[] {31}, new byte[] {32}));
    assertTrue(scratch.holdsScratchImage());
    final HOTLeafPage guarded = cache.getOrLoadAndGuard(key, _ -> scratch);
    assertSame(scratch, guarded, "the reader gets the loaded image");
    assertEquals(0L, cache.size(), "the cache did not adopt it");
    cache.put(key, scratch);
    assertEquals(0L, cache.size(), "nor does a put");
    guarded.releaseGuard();
    assertTrue(scratch.isClosed(), "the reader's release closed the uncached image");

    CompactImagePool.setRefuseEngineLeasesForTesting(false);
    final HOTLeafPage pooled = decode(compactWire(new byte[] {31}, new byte[] {32}));
    final HOTLeafPage adopted = cache.getOrLoadAndGuard(key, _ -> pooled);
    try {
      assertSame(pooled, adopted);
      assertEquals(1L, cache.size(), "a pooled image is retained");
    } finally {
      adopted.releaseGuard();
      cache.clear();
    }
  }

  /**
   * A page the cache declines is the cache's to retire: a scratch lease is lent allocator memory, and
   * {@code FrameSlotAllocator.shutdown()} refuses to shut down while any is still out. The oracle is
   * the allocator's own lent-scratch gauge, read before the decode borrows and after the page is
   * gone, not the cache's bookkeeping.
   */
  @Test
  @DisplayName("a put the fragment cache declines retires the scratch image, leaving no lease lent")
  void aDeclinedPutRetiresTheScratchImage() throws IOException {
    final HOTFragmentCache cache = new HOTFragmentCache(1L << 20, 1L << 20);
    final long lentBefore = FrameSlotAllocator.getInstance().scratchStats().lentBytes();
    CompactImagePool.setRefuseEngineLeasesForTesting(true);

    final PageReference unheldKey = new PageReference().setKey(21).setDatabaseId(0).setResourceId(0);
    final HOTLeafPage unheld = decode(compactWire(new byte[] {31}, new byte[] {32}));
    assertTrue(unheld.holdsScratchImage(), "the refused decode reads through a scratch lease");
    assertTrue(FrameSlotAllocator.getInstance().scratchStats().lentBytes() > lentBefore,
        "which is lent out of the allocator's scratch reserve while it lasts");
    cache.put(unheldKey, unheld);
    assertEquals(0L, cache.size(), "a put retains a scratch image no more than an adoption does");
    assertNull(cache.get(unheldKey));
    assertTrue(unheld.isClosed(), "the put that declined it retired it, and no reader held it");
    assertEquals(lentBefore, FrameSlotAllocator.getInstance().scratchStats().lentBytes(),
        "so the lease went back to the allocator");

    final PageReference heldKey = new PageReference().setKey(22).setDatabaseId(0).setResourceId(0);
    final HOTLeafPage held = decode(compactWire(new byte[] {33}, new byte[] {34}));
    assertTrue(held.acquireGuard(), "a reader takes the image a put is about to decline");
    cache.put(heldKey, held);
    assertEquals(0L, cache.size(), "nor does it retain the one that reader holds");
    assertFalse(held.isClosed(), "whose bytes must not be freed under it");
    held.releaseGuard();
    assertTrue(held.isClosed(), "its last release completes the deferred teardown");
    assertEquals(lentBefore, FrameSlotAllocator.getInstance().scratchStats().lentBytes(),
        "and that lease went back as well");
  }

  @Test
  @DisplayName("a buffer manager makes its compact half the relief: a refused decode evicts one of its images")
  void aRefusedDecodeEvictsFromTheBufferManagersCompactHalf() throws IOException {
    try (BufferManagerImpl manager = new BufferManagerImpl(1L << 20, 1L << 20, 1L << 20, 16, 16, 16)) {
      final ShardedPageCache<HOTLeafPage> compact =
          ((HOTFragmentCache) manager.getHOTLeafFragmentCache()).compactImages();
      final PageReference key = new PageReference().setKey(11).setDatabaseId(0).setResourceId(0);
      final byte[] wire = compactWire(new byte[] {31}, new byte[] {32});
      final HOTLeafPage cached = decode(wire);
      compact.put(key, cached);
      CompactImagePool.setRefuseEngineLeasesForTesting(true);
      for (int refusals = CompactImageLap.reliefs(blockClassOf(cached)); refusals > 0
          && !cached.isClosed(); refusals--) {
        final HOTLeafPage refused = decode(wire);
        try {
          assertTrue(refused.holdsScratchImage(), "the retry was refused too, so the decode fell back to scratch");
        } finally {
          refused.close();
        }
      }
      assertTrue(cached.isClosed(), "a refused lease evicted the cached image of its class");
      assertNull(compact.get(key));
    }
  }

  @Test
  @DisplayName("with compact retention off, a compact image is served but not kept; an allocator-frame image is")
  void compactRetentionOffKeepsOnlyFrameImages() throws IOException {
    final HOTFragmentCache cache = new HOTFragmentCache(1L << 20, 0L);
    final HOTLeafPage compact = decode(compactWire(new byte[] {31}, new byte[] {32}));
    final HOTLeafPage served =
        cache.getOrLoadAndGuard(new PageReference().setKey(1).setDatabaseId(0).setResourceId(0), _ -> compact);
    assertSame(compact, served);
    assertEquals(0L, cache.size(), "the compact image was not kept");
    served.releaseGuard();
    assertTrue(compact.isClosed(), "its reader's release closed it");
    final HOTLeafPage frame = new HOTLeafPage(1, 7, IndexType.PROJECTION);
    assertFalse(frame.isCompactImage());
    assertTrue(frame.slots().isNative(), "a writable leaf lives in an allocator frame");
    final HOTLeafPage kept =
        cache.getOrLoadAndGuard(new PageReference().setKey(2).setDatabaseId(0).setResourceId(0), _ -> frame);
    try {
      assertSame(frame, kept);
      assertEquals(1L, cache.size(), "an allocator-frame image is kept in the native half");
    } finally {
      kept.releaseGuard();
      cache.clear();
    }
  }

  @Test
  @DisplayName("compact-image relief evicts one unguarded image of the requested block class only")
  void reliefEvictsOneImageOfTheRequestedClass() throws IOException {
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1L << 24);
    final HOTLeafPage small = decode(compactWire(new byte[] {31}, new byte[] {32}));
    final HOTLeafPage large = decode(compactWire(new byte[3000], new byte[3000]));
    final int smallClass = blockClassOf(small);
    final int largeClass = blockClassOf(large);
    assertNotEquals(smallClass, largeClass, "the fixture needs two block classes");
    final PageReference smallKey = new PageReference().setKey(1).setDatabaseId(0).setResourceId(0);
    final PageReference largeKey = new PageReference().setKey(2).setDatabaseId(0).setResourceId(0);
    cache.put(smallKey, small);
    cache.put(largeKey, large);
    try {
      assertTrue(large.acquireGuard());
      assertFalse(CompactImageLap.evictsOne(cache::evictOneCompactImageOfClass, largeClass),
          "a guarded image is not evicted");
      large.releaseGuard();
      assertFalse(cache.evictOneCompactImageOfClass(NO_SUCH_CLASS),
          "no image holds a block of a class that does not exist");
      assertTrue(CompactImageLap.evictsOne(cache::evictOneCompactImageOfClass, largeClass),
          "the unguarded image of the class is evicted");
      assertNull(cache.get(largeKey));
      assertSame(small, cache.get(smallKey), "an image of another class stays");
      assertTrue(large.isClosed(), "the evicted image gave its block back");
    } finally {
      cache.clear();
    }
  }

  @Test
  @DisplayName("compact-image relief evicts an image with a packed body as it evicts any other")
  void reliefEvictsAnImageWithAPackedBody() throws IOException {
    final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(1L << 24);
    final HOTLeafPage packed = decode(packedWire());
    final PageReference key = new PageReference().setKey(1).setDatabaseId(0).setResourceId(0);
    cache.put(key, packed);
    try {
      assertTrue(CompactImageLap.evictsOne(cache::evictOneCompactImageOfClass, blockClassOf(packed)));
      assertNull(cache.get(key));
      assertTrue(packed.isClosed(), "the evicted image gave its block back");
    } finally {
      cache.clear();
    }
  }

  @Test
  @DisplayName("an image reusing a larger image's block cannot read the bytes that image left behind")
  void aReusedBlockShowsNothingOfTheEarlierImage() throws IOException {
    final HOTLeafPage larger = decode(compactWire(new byte[] {31, 31, 31, 31, 31, 31}, new byte[] {32}));
    final long address = larger.slots().address();
    final long largerBytes = larger.slots().byteSize();
    larger.close();
    final HOTLeafPage smaller = decode(compactWire(new byte[] {41}, new byte[] {42}));
    try {
      assertEquals(address, smaller.slots().address(), "the smaller image took the same block");
      assertTrue(smaller.slots().byteSize() < largerBytes, "and is smaller than the image before it");
      assertEquals(smaller.getUsedSlotsSize(), smaller.slots().byteSize(), "its view ends with its own bytes");
      assertThrows(IndexOutOfBoundsException.class,
          () -> smaller.slots().get(ValueLayout.JAVA_BYTE, smaller.slots().byteSize()),
          "a read past the image fails its bounds check instead of returning the earlier image's bytes");
    } finally {
      smaller.close();
    }
  }

  /** How many block classes the page reports holding a block of: one for a pooled image. */
  private static int blockClassesHeld(final HOTLeafPage page) {
    int held = 0;
    for (int classIndex = 0; classIndex < 64; classIndex++) {
      if (page.holdsCompactImageBlockOfClass(classIndex)) {
        held++;
      }
    }
    return held;
  }

  private static int blockClassOf(final HOTLeafPage page) {
    for (int classIndex = 0; classIndex < 64; classIndex++) {
      if (page.holdsCompactImageBlockOfClass(classIndex)) {
        return classIndex;
      }
    }
    throw new AssertionError("the page holds no pool block");
  }

  private static HOTLeafPage decode(final byte[] wire) throws IOException {
    final Page page = new PagePersister().deserializeHOTLeafFragment(CONFIG,
        new MemorySegmentBytesIn(MemorySegment.ofArray(wire)), SerializationType.DATA);
    return assertInstanceOf(HOTLeafPage.class, page);
  }

  /** The durable image of a two-entry leaf. */
  private static byte[] compactWire(final byte[] firstValue, final byte[] secondValue) throws IOException {
    final HOTLeafPage source = new HOTLeafPage(1, 7, IndexType.PROJECTION);
    try {
      assertTrue(source.put(KEY_ONE, firstValue));
      assertTrue(source.put(KEY_TWO, secondValue));
      source.setCompleteDump(true);
      return serialize(source);
    } finally {
      source.close();
    }
  }

  /** The durable image of a leaf whose equally sized records are stored without their lengths. */
  private static byte[] packedWire() throws IOException {
    try (HOTLeafPage source = new HOTLeafPage(7, 1, IndexType.PATH)) {
      for (int i = 0; i < 4; i++) {
        assertTrue(source.put(new byte[] {(byte) i}, new byte[16]));
      }
      source.setCompleteDump(true);
      final byte[] packed = HOTLeafPackingPolicy.serialize(CONFIG, source, HOTLeafPackingPolicy.ALL_MODES);
      assertTrue(packed.length < serialize(source).length, "the fixture needs a packed body");
      return packed;
    }
  }

  private static byte[] serialize(final Page page) throws IOException {
    try (MemorySegmentBytesOut out = new MemorySegmentBytesOut(128 * 1024)) {
      new PagePersister().serializePage(CONFIG, out, page, SerializationType.DATA);
      return out.toByteArray();
    }
  }
}
