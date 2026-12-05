/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MEM-301 and MEM-302: the compact-image pool, its fallback images and its native metadata are one
 * account, reserved from the allocator budget <em>B</em>, never above the owner's share; a full
 * account evicts compact images up to the shortfall and then decodes uncached into a scratch lease;
 * idle slabs stay mapped and charged until shutdown and MEM-103 transfers never take budget from
 * them.
 *
 * <p>
 * <b>How the account is isolated.</b> {@code committedBytes} carries every owner's charge, so the
 * oracles here subtract what this test holds independently: the frame charges of
 * {@link FrameBudgetOracle} and every mapped scratch region (see {@link #chargedScratchBytes}).
 * Whatever remains is the pool's own charge, and it must cover the account the pool reports. A
 * returned scratch lease is observed through {@link ScratchStats}, never through mapped bytes: the
 * allocator keeps a returned buffer resident and charged for its next borrower.
 *
 * <p>
 * Planned (step 3): the pool does not exist yet, so every member is bound through
 * {@link MemCompactSeam}; the allocator is the real {@link FrameSlotAllocator}. No timing is
 * asserted.
 */
@MemPlanned(step = 3, value = {"MEM-301", "MEM-302"})
@ResourceLock("FrameSlotAllocator.pressureListener")
final class CompactImageAccountTest {

  private static final long MIB = 1024L * 1024L;
  private static final int SHARE_UNITS = 4;
  private static final int LARGEST_CLASS = FrameSlotAllocator.SIZE_CLASSES.length - 1;

  /**
   * An allocator below the 64 MiB headroom threshold, so its frame limit and content limit coincide.
   */
  private static FrameSlotAllocator newAllocator(final long unit) {
    return new FrameSlotAllocator(Math.max(32L * MIB, 8L * unit));
  }

  private static void quiesce(final FrameSlotAllocator allocator) {
    allocator.scratch().reclaimAllIdle();
  }

  /**
   * MEM-302 watermark: mapped pool slabs and the commitment behind them stay reserved until shutdown,
   * so neither may ever be below what an earlier step of the same sequence observed. A per-close
   * comparison alone would accept a pool that shrinks four idle slabs to one during a later lease or
   * decode.
   */
  static final class SlabWitness {
    private long peakSlabBytes;
    private long peakSlabCharge;

    void observe(final FrameSlotAllocator allocator, final MemCompactSeam.Pool pool, final String after) {
      final long slabBytes = pool.slabBytes();
      final long slabCharge = slabChargeBytes(allocator, pool);
      assertSlabsNeverShrink(peakSlabBytes, slabBytes, peakSlabCharge, slabCharge, after);
      peakSlabBytes = Math.max(peakSlabBytes, slabBytes);
      peakSlabCharge = Math.max(peakSlabCharge, slabCharge);
    }
  }

  /**
   * MEM-302: mapped pool slabs and their charge stay reserved until shutdown. Both gauges are
   * compared against the highest value seen so far, not against the value of the preceding step, so a
   * shrink is caught wherever in the sequence it happens.
   */
  static void assertSlabsNeverShrink(final long peakSlabBytes, final long slabBytes, final long peakSlabCharge,
      final long slabCharge, final String after) {
    assertTrue(slabBytes >= peakSlabBytes, "MEM-302 mapped slabs shrank from " + peakSlabBytes + " to " + slabBytes
        + " bytes before shutdown, after " + after);
    assertTrue(slabCharge >= peakSlabCharge, "MEM-302 the slab commitment shrank from " + peakSlabCharge + " to "
        + slabCharge + " bytes before shutdown, after " + after);
  }

  /**
   * The account never exceeds the share, grows in whole slab units and is always inside
   * committedBytes.
   */
  private static void assertAccount(final FrameSlotAllocator allocator, final MemCompactSeam.Pool pool, final long unit,
      final SlabWitness witness, final String after) {
    final long account = pool.accountBytes();
    assertTrue(pool.slabBytes() >= 0 && pool.fallbackImageBytes() >= 0 && pool.metadataBytes() >= 0,
        "MEM-301 no negative part of the account after " + after);
    assertTrue(account <= pool.shareBytes(),
        "MEM-301 the account " + account + " exceeds the share " + pool.shareBytes() + " after " + after);
    assertEquals(0L, pool.slabBytes() % unit,
        "MEM-301 the account is reserved in slab-sized units, got " + pool.slabBytes() + " after " + after);
    assertPoolCharge(allocator, pool, after);
    witness.observe(allocator, pool, after);
  }

  /**
   * Scratch bytes charged to the allocator: every region {@code FrameScratch} has mapped, lent or
   * idle. It reserves {@code committedBytes} when it maps a region and refunds them only when it
   * unmaps one, so a returned lease whose buffer stays resident keeps its charge. The idle
   * small-buffer gauge belongs to the recycle bound of the reservation path, not to this charge:
   * subtracting it would let idle scratch commitment pay for a pool allocation that was never
   * charged, and would make a correctly closed scratch-backed decode look like a refunded slab.
   */
  static long chargedScratchBytes(final FrameSlotAllocator allocator) {
    return allocator.scratch().regionBytes();
  }

  /** Committed bytes left once the frames and scratch regions this test holds are subtracted. */
  static long poolCommittedBytes(final FrameSlotAllocator allocator) {
    return allocator.getPhysicalMemoryBytes() - FrameBudgetOracle.chargedFrameBytes(allocator)
        - chargedScratchBytes(allocator);
  }

  /** The commitment behind the pool's slabs: its own charge without the other account parts. */
  private static long slabChargeBytes(final FrameSlotAllocator allocator, final MemCompactSeam.Pool pool) {
    return poolCommittedBytes(allocator) - pool.fallbackImageBytes() - pool.metadataBytes();
  }

  private static void assertPoolCharge(final FrameSlotAllocator allocator, final MemCompactSeam.Pool pool,
      final String after) {
    final long committed = allocator.getPhysicalMemoryBytes();
    final long scratch = chargedScratchBytes(allocator);
    final long nonPool = FrameBudgetOracle.chargedFrameBytes(allocator) + scratch;
    assertTrue(scratch >= 0L, "scratch charges are nonnegative after " + after);
    assertPoolChargeCoverage(committed, nonPool, pool.accountBytes(), after);
    assertTrue(committed <= allocator.budgetBytes(), "MEM-301 total commitment stays within B after " + after);
    assertTrue(committed - scratch <= FrameBudgetOracle.scratchCommitLimit(allocator),
        "MEM-301 frame and pool charges stay within their admission limit after " + after);
    assertTrue(allocator.nonExecutionCommittedBytes() <= FrameBudgetOracle.scratchCommitLimit(allocator),
        "MEM-301 non-execution commitment stays within its admission limit after " + after);
  }

  static void assertPoolChargeCoverage(final long committed, final long nonPool, final long account,
      final String after) {
    assertTrue(committed - nonPool >= account,
        "MEM-301 the account has its own charge after subtracting frames and scratch: pool committed="
            + (committed - nonPool) + " account=" + account + " after " + after);
  }

  private static void closeLeaseKeepingSlabs(final FrameSlotAllocator allocator, final MemCompactSeam.Pool pool,
      final SlabWitness witness, final Object lease) {
    final long mapped = pool.slabBytes();
    final long charged = allocator.getPhysicalMemoryBytes();
    pool.close(lease);
    assertEquals(mapped, pool.slabBytes(), "MEM-302 releasing a lease keeps every mapped slab");
    assertEquals(charged, allocator.getPhysicalMemoryBytes(), "MEM-302 releasing a lease keeps its charge");
    assertPoolCharge(allocator, pool, "releasing a lease");
    witness.observe(allocator, pool, "releasing a lease");
  }

  private static void closeDecodeKeepingSlabs(final FrameSlotAllocator allocator, final MemCompactSeam.Pool pool,
      final SlabWitness witness, final Object decoded) {
    final long mapped = pool.slabBytes();
    final long charged = slabChargeBytes(allocator, pool);
    pool.closeDecoded(decoded);
    assertEquals(mapped, pool.slabBytes(), "MEM-302 closing a decode keeps every mapped slab");
    assertEquals(charged, slabChargeBytes(allocator, pool), "MEM-302 closing a decode keeps its slab charge");
    assertPoolCharge(allocator, pool, "closing a decode");
    witness.observe(allocator, pool, "closing a decode");
  }

  /** Own every byte of the frame budget the allocator can still hand out, largest class first. */
  private static void fillEveryFrameClass(final FrameSlotAllocator allocator,
      final List<FrameSlotAllocator.FrameSlot> held) {
    for (int classIdx = LARGEST_CLASS; classIdx >= 0; classIdx--) {
      FrameSlotAllocator.FrameSlot frame;
      while ((frame = allocator.allocateSlot(FrameSlotAllocator.SIZE_CLASSES[classIdx])) != null) {
        held.add(frame);
      }
    }
  }

  /**
   * A pool whose share this pool does not prepay whole. MEM-301 permits charged slabs or metadata at
   * construction, so the refused-reservation scenario needs an account with room for at least one
   * more slab unit: only then is a refusal attributable to the budget rather than to the share
   * ceiling. Growing shares are tried until the pool leaves that room.
   */
  private static MemCompactSeam.Pool poolWithGrowthRoom(final FrameSlotAllocator allocator, final long unit) {
    long prepaid = 0L;
    long share = 0L;
    for (int units = SHARE_UNITS; units <= SHARE_UNITS * 16; units *= 2) {
      final MemCompactSeam.Pool pool = MemCompactSeam.create(allocator, units * unit);
      prepaid = pool.accountBytes();
      share = pool.shareBytes();
      if (prepaid + unit <= share) {
        return pool;
      }
      pool.shutdown();
    }
    throw new AssertionError("MEM-301 fixture: the pool prepaid its whole share (" + prepaid + " of " + share
        + " bytes), so no lease can need growth and no refused reservation can be observed");
  }

  @ParameterizedTest(name = "seed {0}")
  @ValueSource(longs = {1L, 7L, 42L, 1_000_003L, 20_261_126L})
  @DisplayName("MEM-301: account <= share and inside committedBytes after every step of a seeded sequence; shutdown returns it to 0")
  void accountInvariantHoldsOverASeededSequence(final long seed) {
    final long unit = MemCompactSeam.slabUnitBytes();
    final FrameSlotAllocator allocator = newAllocator(unit);
    final MemCompactSeam.Pool pool = MemCompactSeam.create(allocator, SHARE_UNITS * unit);
    final SlabWitness witness = new SlabWitness();
    final List<Object> leases = new ArrayList<>();
    final List<Object> decodes = new ArrayList<>();
    final Random random = new Random(seed);
    try {
      assertEquals(SHARE_UNITS * unit, pool.shareBytes(), "the pool reports the share it was given");
      assertAccount(allocator, pool, unit, witness, "construction");
      for (int step = 0; step < 300; step++) {
        final int operation = random.nextInt(6);
        final String name;
        switch (operation) {
          case 0, 1 -> {
            name = "lease";
            final Object lease = pool.lease(Math.max(64L, random.nextLong(unit / 2)));
            if (lease != null) {
              leases.add(lease);
            }
          }
          case 2 -> {
            name = "release";
            if (!leases.isEmpty()) {
              closeLeaseKeepingSlabs(allocator, pool, witness, leases.remove(random.nextInt(leases.size())));
            }
          }
          case 3, 4 -> {
            name = "decode";
            decodes.add(pool.decode(random.nextInt(48), Math.max(64L, random.nextLong(unit / 4))));
          }
          default -> {
            name = "close decode";
            if (!decodes.isEmpty()) {
              closeDecodeKeepingSlabs(allocator, pool, witness, decodes.remove(random.nextInt(decodes.size())));
            }
          }
        }
        assertAccount(allocator, pool, unit, witness, name + " (step " + step + ", seed " + seed + ")");
      }
      leases.forEach(lease -> closeLeaseKeepingSlabs(allocator, pool, witness, lease));
      decodes.forEach(decoded -> closeDecodeKeepingSlabs(allocator, pool, witness, decoded));
      leases.clear();
      decodes.clear();
      quiesce(allocator);
      assertAccount(allocator, pool, unit, witness, "closing everything");
      assertEquals(pool.accountBytes(), allocator.getPhysicalMemoryBytes(),
          "MEM-301 with nothing else live, committedBytes is exactly the account");
    } finally {
      leases.forEach(lease -> closeLeaseKeepingSlabs(allocator, pool, witness, lease));
      decodes.forEach(decoded -> closeDecodeKeepingSlabs(allocator, pool, witness, decoded));
      pool.shutdown();
      assertEquals(0L, pool.accountBytes(), "MEM-301 shutdown returns the account to 0");
      quiesce(allocator);
      assertEquals(0L, allocator.getPhysicalMemoryBytes(), "MEM-301 shutdown refunds every byte of the account");
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: a refused reservation makes the pool refuse the lease; the same lease is admitted once only the budget changed")
  void refusedReservationMakesThePoolRefuseTheLease() {
    final long unit = MemCompactSeam.slabUnitBytes();
    final long leaseBytes = unit / 4;
    final FrameSlotAllocator allocator = newAllocator(unit);
    final MemCompactSeam.Pool pool = poolWithGrowthRoom(allocator, unit);
    final SlabWitness witness = new SlabWitness();
    final List<FrameSlotAllocator.FrameSlot> held = new ArrayList<>();
    final List<Object> warmLeases = new ArrayList<>();
    try {
      assertAccount(allocator, pool, unit, witness, "construction");
      fillEveryFrameClass(allocator, held);
      assertFalse(held.isEmpty(), "the fixture must fill the remaining budget with owned frames");

      // Every warm slot the pool prepaid is taken first, so the refusal below is about growth.
      Object next = null;
      final long attempts = pool.shareBytes() / leaseBytes + 8L;
      for (long attempt = 0; attempt <= attempts; attempt++) {
        final long slabsBefore = pool.slabBytes();
        final long accountBefore = pool.accountBytes();
        final long committedBefore = allocator.getPhysicalMemoryBytes();
        next = pool.lease(leaseBytes);
        if (next == null) {
          assertEquals(slabsBefore, pool.slabBytes(), "no slab is mapped for a refused reservation");
          assertEquals(accountBefore, pool.accountBytes(), "a refused lease leaves the account untouched");
          assertEquals(committedBefore, allocator.getPhysicalMemoryBytes(), "a refused lease charges nothing");
          break;
        }
        warmLeases.add(next);
        assertAccount(allocator, pool, unit, witness, "exhausting available pool capacity");
      }
      assertNull(next, "MEM-301 after warm capacity is exhausted the pool refuses a lease needing growth");
      assertAccount(allocator, pool, unit, witness, "a refused lease");
      final long accountAtRefusal = pool.accountBytes();
      final long slabsAtRefusal = pool.slabBytes();
      assertTrue(accountAtRefusal + unit <= pool.shareBytes(),
          "the fixture must leave room for one more slab unit, so only the refused reservation explains the refusal;"
              + " account=" + accountAtRefusal + " share=" + pool.shareBytes());

      // Only the budget changes: every warm lease stays held, so the retry still needs growth.
      held.forEach(FrameSlotAllocator.FrameSlot::close);
      held.clear();
      final Object lease = pool.lease(leaseBytes);
      assertNotNull(lease, "MEM-301 the same lease is admitted once the budget can serve its reservation");
      assertTrue(pool.slabBytes() >= slabsAtRefusal + unit, "MEM-301 the admitted lease needed growth: slabs went from "
          + slabsAtRefusal + " to " + pool.slabBytes() + " bytes");
      assertTrue(pool.accountBytes() > accountAtRefusal,
          "MEM-301 the growth the refusal denied is charged to the account once it is admitted");
      assertAccount(allocator, pool, unit, witness, "the admitted lease");
      closeLeaseKeepingSlabs(allocator, pool, witness, lease);
      warmLeases.forEach(warm -> closeLeaseKeepingSlabs(allocator, pool, witness, warm));
      warmLeases.clear();
    } finally {
      held.forEach(FrameSlotAllocator.FrameSlot::close);
      warmLeases.forEach(warm -> closeLeaseKeepingSlabs(allocator, pool, witness, warm));
      pool.shutdown();
      quiesce(allocator);
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: a full account evicts compact images up to the shortfall, then caches the new decode")
  void fullAccountEvictsUpToTheShortfallBeforeDecoding() {
    final long unit = MemCompactSeam.slabUnitBytes();
    final long imageBytes = unit / 4;
    final FrameSlotAllocator allocator = newAllocator(unit);
    final MemCompactSeam.Pool pool = MemCompactSeam.create(allocator, SHARE_UNITS * unit);
    final SlabWitness witness = new SlabWitness();
    try {
      // Fill the account with unguarded (closed) cached images until the first eviction proves it is
      // full. Every value the assertions constrain is sampled before the decode that may change it.
      long cachedBytesBefore = 0L;
      long cachedCountBefore = 0L;
      long slabsBefore = 0L;
      for (long key = 0; key < 4096 && pool.evictedImageBytes() == 0L; key++) {
        cachedBytesBefore = pool.cachedImageBytes();
        cachedCountBefore = pool.cachedImageCount();
        slabsBefore = pool.slabBytes();
        final long lentBuffersBefore = allocator.scratch().stats().totalLentBuffers();
        final Object decoded = pool.decode(key, imageBytes);
        assertTrue(pool.retainedByCache(decoded), "MEM-301 an image the account admits is retained by the cache");
        assertFalse(pool.scratchBacked(decoded), "an admitted image is not decoded into scratch");
        assertEquals(lentBuffersBefore, allocator.scratch().stats().totalLentBuffers(),
            "MEM-301 an image the account admits borrows no scratch buffer, key " + key);
        if (pool.evictedImageBytes() == 0L) {
          assertEquals(cachedCountBefore + 1L, pool.cachedImageCount(),
              "MEM-301 nothing was evicted, so the admitted image is the one new cache entry, key " + key);
          assertTrue(pool.cachedImageBytes() >= cachedBytesBefore + imageBytes,
              "MEM-301 the admitted image's bytes are in the cache gauge, key " + key);
        }
        closeDecodeKeepingSlabs(allocator, pool, witness, decoded);
        assertAccount(allocator, pool, unit, witness, "decode of key " + key);
      }
      final long evicted = pool.evictedImageBytes();
      assertTrue(evicted > 0L, "MEM-301 a full account must evict compact images instead of growing past the share");
      final long shortfall = imageBytes;
      assertTrue(evicted >= shortfall,
          "MEM-301 eviction covers the shortfall of " + shortfall + " bytes, evicted " + evicted);
      assertTrue(evicted <= shortfall + imageBytes,
          "MEM-301 eviction stops at the shortfall (plus one image), evicted " + evicted);
      assertEquals(slabsBefore, pool.slabBytes(),
          "MEM-301 a decode the account cannot admit evicts images instead of mapping another slab");
      assertTrue(pool.cachedImageBytes() > 0L, "the cache is not wiped to admit one image");
      assertTrue(pool.cachedImageBytes() <= cachedBytesBefore + imageBytes,
          "the cache did not grow by more than the one admitted image");
      assertTrue(pool.cachedImageCount() <= cachedCountBefore + 1L,
          "the cache retains at most one entry more than before the evicting decode");
    } finally {
      pool.shutdown();
      quiesce(allocator);
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-301: when the account still refuses, the decode lands uncached in a scratch lease, never in GC-owned memory")
  void accountStillRefusingDecodesUncachedIntoAScratchLease() {
    final long unit = MemCompactSeam.slabUnitBytes();
    final long imageBytes = unit / 4;
    final FrameSlotAllocator allocator = newAllocator(unit);
    final MemCompactSeam.Pool pool = MemCompactSeam.create(allocator, SHARE_UNITS * unit);
    final SlabWitness witness = new SlabWitness();
    final List<Object> pinned = new ArrayList<>();
    Object fallback = null;
    try {
      // Open decodes guard their cache entries: nothing can be evicted, so the account fills for good.
      ScratchStats scratchBeforeFallback = null;
      long account = 0L;
      long cachedCount = 0L;
      long cachedBytes = 0L;
      long evicted = 0L;
      for (long key = 0; key < 4096 && fallback == null; key++) {
        account = pool.accountBytes();
        cachedCount = pool.cachedImageCount();
        cachedBytes = pool.cachedImageBytes();
        evicted = pool.evictedImageBytes();
        final ScratchStats beforeDecode = allocator.scratch().stats();
        final Object decoded = pool.decode(key, imageBytes);
        if (pool.scratchBacked(decoded)) {
          fallback = decoded;
          scratchBeforeFallback = beforeDecode;
          assertEquals(account, pool.accountBytes(), "fallback admission does not touch the account");
          assertEquals(cachedCount, pool.cachedImageCount(), "fallback admission retains no cache entry");
          assertEquals(cachedBytes, pool.cachedImageBytes(), "fallback admission retains no cache bytes");
          assertEquals(evicted, pool.evictedImageBytes(), "fallback admission never evicts a guarded image");
        } else {
          assertTrue(pool.retainedByCache(decoded), "an image served from the pool is retained by the cache");
          assertEquals(evicted, pool.evictedImageBytes(),
              "MEM-301 every decode of this loop stays open and guards its entry, so none may be evicted, key " + key);
          assertEquals(cachedCount + 1L, pool.cachedImageCount(),
              "MEM-301 the admitted image is the one new cache entry, key " + key);
          assertTrue(pool.cachedImageBytes() >= cachedBytes + imageBytes,
              "MEM-301 the admitted image's bytes are in the cache gauge, key " + key);
          assertEquals(beforeDecode.totalLentBuffers(), allocator.scratch().stats().totalLentBuffers(),
              "MEM-301 an image the account admits borrows no scratch buffer, key " + key);
          pinned.add(decoded);
          assertAccount(allocator, pool, unit, witness, "admitted decode of key " + key);
        }
      }
      assertNotNull(fallback, "MEM-301 a full account of guarded images must serve the next decode from scratch");
      assertNotNull(scratchBeforeFallback);
      final ScratchStats scratchHeld = allocator.scratch().stats();
      assertFalse(pool.retainedByCache(fallback), "MEM-301 the scratch decode is not retained by the cache");
      assertTrue(pool.decodedBytes(fallback) >= imageBytes, "the scratch decode holds the whole image");
      final MemorySegment segment = pool.decodedSegment(fallback);
      assertTrue(segment.isNative(), "MEM-301 the uncached decode is native scratch, not GC-owned memory");
      assertTrue(segment.byteSize() >= imageBytes, "the scratch segment holds the whole image");
      assertEquals(scratchBeforeFallback.totalLentBuffers() + 1L, scratchHeld.totalLentBuffers(),
          "the uncached decode holds one scratch lease");
      assertTrue(scratchHeld.lentBytes() >= scratchBeforeFallback.lentBytes() + imageBytes,
          "the scratch lease holds the whole image and is charged to the allocator");
      assertTrue(account <= pool.shareBytes(), "MEM-301 the account stays within the share");
      assertAccount(allocator, pool, unit, witness, "an uncached decode");
      closeDecodeKeepingSlabs(allocator, pool, witness, fallback);
      fallback = null;
      assertEquals(account, pool.accountBytes(), "an uncached decode does not touch the account");
      assertEquals(cachedCount, pool.cachedImageCount(), "the cache does not retain the uncached decode");
      assertEquals(cachedBytes, pool.cachedImageBytes(), "the cache bytes are those of before the uncached decode");
      assertEquals(evicted, pool.evictedImageBytes(), "guarded images are never evicted");
      // A returned lease may keep its buffer mapped and charged, so the return is read from the lent
      // gauges, not from the allocator's mapped scratch bytes.
      final ScratchStats scratchReturned = allocator.scratch().stats();
      assertEquals(scratchBeforeFallback.totalLentBuffers(), scratchReturned.totalLentBuffers(),
          "closing the decode returns its scratch lease");
      assertEquals(scratchBeforeFallback.lentBytes(), scratchReturned.lentBytes(),
          "closing the decode returns all borrowed scratch bytes");
    } finally {
      if (fallback != null) {
        closeDecodeKeepingSlabs(allocator, pool, witness, fallback);
      }
      pinned.forEach(decoded -> closeDecodeKeepingSlabs(allocator, pool, witness, decoded));
      pool.shutdown();
      quiesce(allocator);
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-302: idle slabs stay mapped and charged until shutdown; MEM-103 transfers never take budget from them")
  void idleSlabsStayMappedAndChargedAndTransfersLeaveThemAlone() {
    final long unit = MemCompactSeam.slabUnitBytes();
    final FrameSlotAllocator allocator = newAllocator(unit);
    final MemCompactSeam.Pool pool = MemCompactSeam.create(allocator, SHARE_UNITS * unit);
    final SlabWitness witness = new SlabWitness();
    final List<Object> leases = new ArrayList<>();
    final List<FrameSlotAllocator.FrameSlot> frames = new ArrayList<>();
    try {
      for (int i = 0; i < 64; i++) {
        final Object lease = pool.lease(unit / 8);
        if (lease == null) {
          break;
        }
        leases.add(lease);
      }
      assertFalse(leases.isEmpty(), "the fixture must map at least one slab");
      // Mapped bytes and their charge are read while the leases are still live: the releases below
      // must preserve both, and the watermark keeps them preserved for the rest of the test.
      final long mapped = pool.slabBytes();
      final long charged = allocator.getPhysicalMemoryBytes();
      assertTrue(mapped > 0L, "slabs are mapped");
      assertAccount(allocator, pool, unit, witness, "mapping the slabs");
      leases.forEach(lease -> closeLeaseKeepingSlabs(allocator, pool, witness, lease));
      leases.clear();
      assertEquals(charged, allocator.getPhysicalMemoryBytes(), "MEM-302 releasing leases refunds no slab charge");
      assertEquals(mapped, pool.slabBytes(), "MEM-302 idle slabs stay mapped after every lease was released");
      assertAccount(allocator, pool, unit, witness, "releasing every lease");

      // Recycle a budget's worth of frames, then ask for more than the transfer can supply.
      FrameSlotAllocator.FrameSlot frame;
      while ((frame = allocator.allocateSlot(FrameSlotAllocator.SIZE_CLASSES[LARGEST_CLASS])) != null) {
        frames.add(frame);
      }
      frames.forEach(FrameSlotAllocator.FrameSlot::close);
      frames.clear();
      final long recycled = FrameBudgetOracle.recycledBytes(allocator, LARGEST_CLASS);
      assertTrue(recycled > 0L, "the fixture must leave recycled frames for a transfer to claim");
      final long free = FrameBudgetOracle.scratchCommitLimit(allocator) - allocator.getPhysicalMemoryBytes();
      final long beyond = free + recycled + 1L;
      assertFalse(allocator.reserveScratchCommittedBytes(beyond),
          "a request only the idle slabs could serve is refused, not served from them");
      assertEquals(mapped, pool.slabBytes(), "MEM-302 a transfer never takes budget from a mapped slab");
      assertAccount(allocator, pool, unit, witness, "the refused transfer");
      final long servable = FrameBudgetOracle.scratchCommitLimit(allocator) - allocator.getPhysicalMemoryBytes();
      assertTrue(allocator.reserveScratchCommittedBytes(servable), "the recycled frames did serve what they could");
      allocator.refundCommittedBytes(servable);
      assertEquals(mapped, pool.slabBytes(), "the slabs are untouched after the served request too");
      assertAccount(allocator, pool, unit, witness, "the transfers");

      pool.shutdown();
      assertEquals(0L, pool.slabBytes(), "MEM-302 shutdown unmaps the idle slabs");
      quiesce(allocator);
      assertEquals(0L, allocator.getPhysicalMemoryBytes() - FrameBudgetOracle.chargedFrameBytes(allocator),
          "MEM-302 shutdown refunds the slabs, leaving only frame charges");
    } finally {
      leases.forEach(lease -> closeLeaseKeepingSlabs(allocator, pool, witness, lease));
      frames.forEach(FrameSlotAllocator.FrameSlot::close);
      pool.shutdown();
      quiesce(allocator);
      allocator.shutdown();
    }
  }
}
