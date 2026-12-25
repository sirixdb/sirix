/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.page.PageReference;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.objects.ObjectArrays;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.MemorySegment;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The compact-image pool and its cache half: reusable native blocks for immutable decoded images,
 * charged to one account that is reserved from the allocator budget (MEM-301) and never shrinks
 * before shutdown (MEM-302).
 *
 * <h2>One account</h2>
 *
 * Every native byte this pool holds is a slab it mapped itself, and every slab is reserved from the
 * {@link FrameSlotAllocator}'s budget <em>before</em> it is mapped, in whole
 * {@link #slabUnitBytes() slab units}, through the same admission path as any other content
 * commitment (so a shortfall first claims recycled frames, MEM-103). The account is
 * {@code slabBytes + fallbackImageBytes +
 * metadataBytes}; it never exceeds {@link #shareBytes()}, the share its owner gave it (in the engine,
 * {@link #ceilingBytes(long, long) the smaller} of the heap-derived {@code HOT_IMAGES} ceiling and an
 * eighth of the allocator budget), and a share too small for one slab unit is
 * {@link #effectiveShareBytes(long) read as zero by this pool}. This pool has no fallback images
 * and no native metadata of its own: an image it cannot place in a block is served from a scratch
 * lease outside the account, and block bookkeeping lives on the Java heap. A refused reservation
 * makes the pool refuse the lease; nothing is mapped and nothing is charged for it.
 *
 * <h2>Slabs are not elastic</h2>
 *
 * A mapped slab stays mapped and charged until {@link #shutdown()}: releasing a lease returns its
 * block to the class's free stack, never the slab to the allocator, and the allocator's cross-class
 * transfer only claims recycled frames, never these slabs (MEM-302). A slab is carved into blocks
 * of one size class when it is mapped and keeps that class; a class that needs a block when the
 * account is full and none of its own blocks is free or evictable is refused, and its decode lands
 * in scratch.
 *
 * <h2>Size classes</h2>
 *
 * Blocks from {@value #MIN_BLOCK_BYTES} bytes to {@value #MAX_BLOCK_BYTES} bytes: multiples of
 * {@value #MIN_BLOCK_BYTES} up to {@value #SUBDIVIDED_FROM}, where a block's slack stays under
 * {@value #MIN_BLOCK_BYTES} bytes but can be half of a small block, then eight classes per power of
 * two, where the slack stays under an eighth of the block. A class's slab is the smallest multiple
 * of the slab unit that holds two of its blocks.
 *
 * <h2>The pool half: {@link #lease(long)}</h2>
 *
 * A lease pops a free block of the smallest class that holds the request from a lock-free stack
 * (Treiber stack over block indices, ABA counter in the high half of the head word). Only growth,
 * when the class has no free block, takes the class's monitor. The block is its own releaser
 * ({@link Block#run()}), so a page can hold it as the frame owner it already releases exactly once,
 * and a warm lease and release allocate nothing.
 *
 * <h2>The cache half: {@link #decode(long, long)}</h2>
 *
 * A keyed cache of images held in blocks. A hit returns the cached image with one more guard; a
 * miss takes a free block of the image's class, grows the class if the account admits a slab, and
 * otherwise evicts the least recently released unguarded image of the same class, whose block
 * covers exactly the shortfall. If every image of that class is guarded, the decode lands uncached
 * in a scratch lease, which neither touches the account nor evicts anything. A closed image stays
 * cached until evicted. Image handles are recycled, so a warm hit or an evicting miss allocates
 * nothing. A key names one image: a decode of a cached key with another size replaces the entry.
 *
 * <p>
 * An {@link Image} handle is valid from the {@link #decode(long, long) decode} that answered with
 * it until that holder's {@link Image#close() close}. Afterwards the pool may evict the image and
 * bind the same handle object to another key on a later decode, so a holder that keeps a closed
 * handle reads another image. {@link Image#segment()} refuses an unguarded pool-block-backed image
 * rather than show bytes no guard covers.
 *
 * <p>
 * This half serves the specification seam of MEM-301 (one charged account for the images the engine
 * holds). The engine itself leases through {@link #leaseImage(long)} and caches its decoded images
 * in the HOT fragment cache's compact half, which is also the {@link Relief} of a refused lease.
 *
 * <h2>Reuse is dirty</h2>
 *
 * Nothing zeroes a reused block, exactly as for frame slots: the writer overwrites the bytes it
 * uses, and no reader may read past them. A consumer that lets optimistic readers touch a block
 * must invalidate them before it releases the block.
 *
 * <h2>Shutdown</h2>
 *
 * {@link #shutdown()} unmaps every slab, frees every image and refunds the whole account. It is
 * terminal and idempotent; like the allocator's own shutdown it requires its users to be quiesced,
 * and a lease or image closed afterwards is ignored.
 */
public final class CompactImagePool {

  private static final Logger LOGGER = LoggerFactory.getLogger(CompactImagePool.class);

  /** The unit in which the account grows: every slab is a multiple of it. */
  static final long SLAB_UNIT_BYTES = 256L * 1024L;

  /**
   * Eight steps per power of two bound a class's slack at an eighth of its block above
   * {@link #SUBDIVIDED_FROM}; below it the {@value #MIN_BLOCK_BYTES}-byte granularity is the bound,
   * which is up to half of a small block.
   */
  private static final int CLASSES_PER_OCTAVE = 8;

  /**
   * The smallest block, and the block granularity below {@link #SUBDIVIDED_FROM}. Each block costs
   * one heap object, so this bounds the heap bookkeeping at a small fraction of the native bytes.
   */
  static final int MIN_BLOCK_BYTES = 512;

  private static final int SUBDIVIDED_FROM = MIN_BLOCK_BYTES * CLASSES_PER_OCTAVE;

  /** The largest block: a slab unit. A larger request is refused by the pool half. */
  static final int MAX_BLOCK_BYTES = (int) SLAB_UNIT_BYTES;

  private static final int OCTAVE_SHIFT = Integer.numberOfTrailingZeros(CLASSES_PER_OCTAVE);

  private static final int FIRST_OCTAVE = Integer.numberOfTrailingZeros(SUBDIVIDED_FROM);

  private static final int LAST_OCTAVE = Integer.numberOfTrailingZeros(MAX_BLOCK_BYTES) - 1;

  static final int CLASS_COUNT = CLASSES_PER_OCTAVE * (LAST_OCTAVE - FIRST_OCTAVE + 2);

  private static final int INITIAL_TABLE_CAPACITY = 64;

  /** The part of the allocator budget the engine's pool may keep in slabs (MEM-301). */
  private static final int BUDGET_DIVISOR = 8;

  /**
   * The engine's eviction source for a refused class: in a running engine, the HOT fragment cache's
   * compact half, registered by the buffer manager. {@code null} when nothing is registered.
   */
  // Volatile publishes the registration; the registered half synchronizes its own eviction.
  @SuppressWarnings("java:S3077")
  private static volatile @Nullable Relief engineRelief;

  /** Test seam; see {@link #setRefuseEngineLeasesForTesting(boolean)}. */
  private static volatile boolean refuseEngineLeases;

  private final FrameSlotAllocator allocator;

  private final VirtualMemory memory;

  private final long shareBytes;

  /** Mapped slab bytes: admitted against the share, then reserved from the allocator. */
  private final AtomicLong slabBytes = new AtomicLong();

  private final SizeClass[] classes;

  /**
   * Per class: whether a refused engine lease of it has already been noted. Raced reads log a line
   * twice at worst, which is why no barrier guards it.
   */
  private final boolean[] refusedClassNoted = new boolean[CLASS_COUNT];

  /** Set once by {@link #shutdown()}; growth and handouts check it. */
  private volatile boolean stopped;

  // ===== Cache half. Everything below is guarded by cacheLock. =====

  private final Object cacheLock = new Object();

  /**
   * Cached images by key. Its lookups, insertions and removals allocate nothing once it has grown to
   * the cached population, and it shrinks only after that population drops far below its capacity.
   */
  private final Long2ObjectOpenHashMap<Image> table = new Long2ObjectOpenHashMap<>(INITIAL_TABLE_CAPACITY);

  /** Per class: least recently released unguarded cached image first. */
  private final Image[] lruHeads = new Image[CLASS_COUNT];

  private final Image[] lruTails = new Image[CLASS_COUNT];

  // Written under cacheLock, so the non-atomic updates java:S3078 reports cannot race; volatile only
  // so the gauges read without the lock. Atomics would add a locked add per decode and buy nothing.
  private volatile long cachedImageBytes;

  private volatile int cachedImageCount;

  private volatile long evictedImageBytes;

  /**
   * A pool charged to {@code allocator}, whose account never exceeds the
   * {@link #effectiveShareBytes(long) usable part} of {@code shareBytes}.
   *
   * @param allocator the allocator whose budget the account is reserved from
   * @param shareBytes the owner's share; {@code 0}, or anything below one slab unit, refuses every
   *        block
   * @throws IllegalArgumentException if {@code shareBytes} is negative
   */
  CompactImagePool(final FrameSlotAllocator allocator, final long shareBytes) {
    this(allocator, shareBytes, FrameSlotAllocator.virtualMemory());
  }

  CompactImagePool(final FrameSlotAllocator allocator, final long shareBytes, final VirtualMemory memory) {
    if (shareBytes < 0L) {
      throw new IllegalArgumentException("shareBytes must not be negative: " + shareBytes);
    }
    this.allocator = Objects.requireNonNull(allocator, "allocator");
    this.memory = Objects.requireNonNull(memory, "memory");
    this.shareBytes = effectiveShareBytes(shareBytes);
    classes = new SizeClass[CLASS_COUNT];
    for (int i = 0; i < CLASS_COUNT; i++) {
      classes[i] = new SizeClass(this, i, blockBytesOfClass(i));
    }
  }

  /** The unit in which the account grows: every mapped slab is a whole number of these. */
  static long slabUnitBytes() {
    return SLAB_UNIT_BYTES;
  }

  /**
   * The usable part of a configured share, for this pool alone: every slab is a whole
   * {@link #slabUnitBytes() slab unit}, so a share that cannot fund one funds nothing and is read as
   * zero. It is never rounded up; the pool maps no byte its owner did not grant. An owner that spends
   * the same share on something other than slabs keeps it whole; the buffer manager's other
   * heap-cache ceilings are sized from the configured share.
   */
  static long effectiveShareBytes(final long configuredBytes) {
    return configuredBytes < SLAB_UNIT_BYTES
        ? 0L
        : configuredBytes;
  }

  /**
   * The ceiling of the engine's pool: the smaller of the owner's share and an eighth of the allocator
   * budget. The share follows the heap, the slabs spend the budget and stay charged until shutdown
   * (MEM-302), so without the second term a large heap over a small budget would let them refuse page
   * frames for the life of the process.
   */
  static long ceilingBytes(final long ownerShareBytes, final long allocatorBudgetBytes) {
    return Math.min(ownerShareBytes, allocatorBudgetBytes / BUDGET_DIVISOR);
  }

  // ===== The account =====

  /** The account's ceiling: the share its owner gave it. */
  long shareBytes() {
    return shareBytes;
  }

  /** Mapped slab bytes, leased, cached and free blocks alike; reserved from the allocator. */
  long slabBytes() {
    return slabBytes.get();
  }

  /** Images held outside slabs but inside the account: none, an unplaceable image goes to scratch. */
  long fallbackImageBytes() {
    return 0L;
  }

  /** Native bookkeeping charged to the account: none, block bookkeeping is on the Java heap. */
  long metadataBytes() {
    return 0L;
  }

  /** Bytes of the images the cache half retains, guarded or not. */
  long cachedImageBytes() {
    return cachedImageBytes;
  }

  /** Images the cache half retains, guarded or not. */
  int cachedImageCount() {
    return cachedImageCount;
  }

  /** Bytes of images evicted to make room for another decode, since construction. Monotonic. */
  long evictedImageBytes() {
    return evictedImageBytes;
  }

  // ===== Size classes =====

  /**
   * The block {@code byteSize} is served from: rounded up to {@link #MIN_BLOCK_BYTES} up to
   * {@link #SUBDIVIDED_FROM}, and to an eighth of the enclosing power of two above it.
   */
  static int blockBytesFor(final int byteSize) {
    if (byteSize <= SUBDIVIDED_FROM) {
      return Math.max(MIN_BLOCK_BYTES, (byteSize + MIN_BLOCK_BYTES - 1) & -MIN_BLOCK_BYTES);
    }
    // byteSize lies in (2^octave, 2^(octave+1)], whose classes step by an eighth of 2^octave.
    final int octave = Integer.SIZE - 1 - Integer.numberOfLeadingZeros(byteSize - 1);
    final int step = 1 << (octave - OCTAVE_SHIFT);
    return (byteSize + step - 1) & -step;
  }

  /** The class serving {@code byteSize}, which must be in {@code [1, MAX_BLOCK_BYTES]}. */
  static int classIndexFor(final int byteSize) {
    if (byteSize <= SUBDIVIDED_FROM) {
      return blockBytesFor(byteSize) / MIN_BLOCK_BYTES - 1;
    }
    final int octave = Integer.SIZE - 1 - Integer.numberOfLeadingZeros(byteSize - 1);
    final int step = 1 << (octave - OCTAVE_SHIFT);
    // Blocks of this octave are the multiples of step from 9 * step to 16 * step.
    final int withinOctave = blockBytesFor(byteSize) / step - CLASSES_PER_OCTAVE - 1;
    return CLASSES_PER_OCTAVE * (octave - FIRST_OCTAVE + 1) + withinOctave;
  }

  /** The block size of class {@code index}; the inverse of {@link #classIndexFor(int)}. */
  static int blockBytesOfClass(final int index) {
    if (index < CLASSES_PER_OCTAVE) {
      return MIN_BLOCK_BYTES * (index + 1);
    }
    final int octave = FIRST_OCTAVE + index / CLASSES_PER_OCTAVE - 1;
    final int step = 1 << (octave - OCTAVE_SHIFT);
    return step * (CLASSES_PER_OCTAVE + 1 + index % CLASSES_PER_OCTAVE);
  }

  /** The slab of a class: the smallest multiple of the slab unit holding two of its blocks. */
  static long slabBytesOfClass(final int blockBytes) {
    final long twoBlocks = 2L * blockBytes;
    return Math.max(SLAB_UNIT_BYTES, (twoBlocks + SLAB_UNIT_BYTES - 1) / SLAB_UNIT_BYTES * SLAB_UNIT_BYTES);
  }

  // ===== The pool half =====

  /**
   * Lease a block of at least {@code bytes}.
   *
   * @param bytes the bytes the caller is about to write; positive
   * @return the block, or {@code null} when the request exceeds the largest class, the class has no
   *         free block and the account cannot grow (share reached, or the allocator refused the
   *         reservation), or the pool is shut down
   * @throws IllegalArgumentException if {@code bytes} is not positive
   */
  @Nullable
  Block lease(final long bytes) {
    if (bytes <= 0L) {
      throw new IllegalArgumentException("lease size must be positive: " + bytes);
    }
    if (bytes > MAX_BLOCK_BYTES || stopped) {
      return null;
    }
    final Block block = classes[classIndexFor((int) bytes)].take();
    if (block != null) {
      block.lease();
    }
    return block;
  }

  /**
   * Admit a slab of {@code bytes} against the share, then reserve it from the allocator.
   *
   * @return whether both admitted it; on {@code false} nothing is charged
   */
  private boolean reserveSlab(final long bytes) {
    for (;;) {
      final long current = slabBytes.get();
      if (current + bytes > shareBytes) {
        return false;
      }
      if (slabBytes.compareAndSet(current, current + bytes)) {
        break;
      }
    }
    boolean reserved = false;
    try {
      // scratch() initializes the allocator like any allocation does; the reservation reads its limits.
      reserved = !allocator.isTerminated() && allocator.scratch() != null && allocator.reserveCommittedBytes(bytes);
      return reserved;
    } finally {
      if (!reserved) {
        // Refused or failed: the admission is withdrawn either way.
        slabBytes.addAndGet(-bytes);
      }
    }
  }

  private void refundSlab(final long bytes) {
    allocator.refundCommittedBytes(bytes);
    slabBytes.addAndGet(-bytes);
  }

  // ===== The engine's decoded images =====

  /**
   * Evicts one cached image whose block belongs to a given class, so that a refused lease of that
   * class can be served from the freed block: the engine's eviction up to the shortfall (MEM-301).
   */
  @FunctionalInterface
  public interface Relief {
    /**
     * Evict one unguarded image holding a block of class {@code classIndex}.
     *
     * @return whether an image was evicted
     */
    boolean evictOneImageOfClass(int classIndex);
  }

  /**
   * Register the cache whose images back this process's pool, or {@code null} to clear it. The buffer
   * manager registers its HOT fragment cache's compact half. The relief is process-wide: a caller
   * that installs its own reads {@link #engineRelief()} first and puts that one back afterwards.
   */
  public static void setEngineRelief(final @Nullable Relief relief) {
    engineRelief = relief;
  }

  /** The registered relief, or {@code null}: what {@link #setEngineRelief(Relief)} has to restore. */
  public static @Nullable Relief engineRelief() {
    return engineRelief;
  }

  /**
   * A block for a decoded image of {@code bytes} from the process allocator's pool. When the class
   * has no free block and the account cannot grow, one cached image of the same class is evicted
   * first, which covers exactly the shortfall, and the lease is retried once. A class that has carved
   * no block at all (a zero share, or a class that never grew) is refused without asking the relief:
   * no image anywhere holds a block of it, so its scan could only come back empty.
   *
   * @param bytes the image size; a zero-length image takes the smallest block
   * @return the block, or {@code null} when the account still refuses: the caller then decodes into
   *         {@link #scratchImage(long)} and must not let a cache retain that image
   */
  public static @Nullable Block leaseImage(final long bytes) {
    return leaseImage(FrameSlotAllocator.getInstance().compactImages(), engineRelief, bytes);
  }

  /** {@link #leaseImage(long)} on {@code pool}, relieved by {@code relief} when it is not null. */
  static @Nullable Block leaseImage(final CompactImagePool pool, final @Nullable Relief relief, final long bytes) {
    final long size = Math.max(1L, bytes);
    final Block block = leaseUnlessRefused(pool, size);
    if (block != null || size > MAX_BLOCK_BYTES) {
      return block;
    }
    final int classIndex = classIndexFor((int) size);
    if (relief != null && pool.blocksOfClass(classIndex) != 0 && relief.evictOneImageOfClass(classIndex)) {
      final Block relieved = leaseUnlessRefused(pool, size);
      if (relieved != null) {
        return relieved;
      }
    }
    pool.noteRefusedClassOnce(classIndex);
    return null;
  }

  /**
   * Note once per class that the account could spare it no block, which lasts as long as the
   * shortfall does: the class serves again as soon as one of its blocks is free or evictable. A share
   * of zero is not noted, there being no shortfall to report — the owner switched retention off, and
   * the configuration read that did so says it once.
   */
  private void noteRefusedClassOnce(final int classIndex) {
    if (stopped || shareBytes == 0L || refusedClassNoted[classIndex]) {
      return;
    }
    refusedClassNoted[classIndex] = true;
    LOGGER.warn(
        "Compact-image block class of {} B could not get a block (pool ceiling {} B, the smaller of the HOT_IMAGES "
            + "share and an eighth of the allocator budget): images of that size are read through scratch without "
            + "being retained while it lasts; logged once per class",
        blockBytesOfClass(classIndex), shareBytes);
  }

  /** The blocks class {@code classIndex} has carved: none for an index that names no class. */
  int blocksOfClass(final int classIndex) {
    return classIndex < CLASS_COUNT
        ? classes[classIndex].blockCount
        : 0;
  }

  /**
   * The cache key of the image in the next block of the class's ring, or {@code null} when that block
   * holds no cached image. The ring is the class's block directory: each call advances its hand by one
   * block, so a relief that asks a bounded number of times goes on where the last one stopped
   * (MEM-304). A class without blocks, as every class is after shutdown, names no image.
   *
   * <p>
   * The answer is a hint, read without a lock. The cache decides under the mapping's own lock whether
   * the page it finds under the key holds a block of the class and may go.
   */
  @Nullable
  PageReference nextCachedKeyOfClass(final int classIndex) {
    return classes[classIndex].nextCachedKey();
  }

  private static @Nullable Block leaseUnlessRefused(final CompactImagePool pool, final long size) {
    return refuseEngineLeases
        ? null
        : pool.lease(size);
  }

  /**
   * Test-only seam; production code must never call it. It refuses every lease of
   * {@link #leaseImage(long)} exactly as a full account refuses it — the relief still runs for a
   * class that has carved blocks, and the decoder's scratch fallback follows — so that an
   * engine-level test can drive a refused lease through the real decode path on the process-wide
   * pool. While it is on, <em>every</em> compact decode in the process lands in an uncached scratch
   * image that the HOT fragment cache refuses to retain: a caller that leaves it on disables the
   * compact-image pool for the rest of the JVM.
   */
  public static void setRefuseEngineLeasesForTesting(final boolean refuse) {
    refuseEngineLeases = refuse;
  }

  /**
   * An uncached image of {@code bytes} in a scratch lease of the process allocator, for a decode the
   * account refused: outside the account, never GC-owned (MEM-301). Its owner releases the lease
   * once.
   *
   * @param bytes the image size; a zero-length image takes the smallest buffer
   * @throws OutOfMemoryError when the budget cannot serve the lease
   */
  public static ScratchImage scratchImage(final long bytes) {
    final ScratchLease lease = new ScratchLease(FrameSlotAllocator.getInstance());
    lease.acquire(Math.max(1L, bytes), ScratchUse.PAGE);
    return new ScratchImage(lease);
  }

  /** Blocks currently leased or holding a cached image; for shutdown's liveness check. Cold. */
  int leasedBlockCount() {
    int leased = 0;
    for (final SizeClass sizeClass : classes) {
      leased += sizeClass.leasedBlockCount();
    }
    return leased;
  }

  // ===== The cache half =====

  /**
   * The image of {@code key}, {@code imageBytes} long: the cached image when there is one, otherwise
   * a block for a fresh image that the cache retains, otherwise an uncached scratch lease.
   *
   * <p>
   * The handle is valid until the returned guard is closed. Afterwards the pool may evict the image
   * and bind this handle object to another key on a later decode, so its holder must drop it with the
   * guard; {@link Image#segment()} refuses an unguarded pool-block-backed handle.
   *
   * @param key the image's identity; one key names one image
   * @param imageBytes the image's size; positive
   * @return a guarded image; close it once when done
   * @throws IllegalArgumentException if {@code imageBytes} is not positive
   * @throws IllegalStateException if the pool is shut down
   * @throws OutOfMemoryError when not even a scratch lease can be served
   */
  Image decode(final long key, final long imageBytes) {
    if (imageBytes <= 0L) {
      throw new IllegalArgumentException("image size must be positive: " + imageBytes);
    }
    synchronized (cacheLock) {
      if (stopped) {
        throw new IllegalStateException("the compact-image pool is shut down");
      }
      final Image cached = table.get(key);
      if (cached != null) {
        if (cached.bytes == imageBytes) {
          if (cached.guards++ == 0) {
            unlinkLru(cached);
          }
          return cached;
        }
        // The key now names an image of another size: the old one leaves the cache. Its holders keep
        // it until they close it; an unguarded one gives its block back now.
        detach(cached);
      }
      return imageBytes > MAX_BLOCK_BYTES
          ? scratchBackedImage(imageBytes)
          : pooledImage(key, imageBytes);
    }
  }

  // Gauge update; see the gauges' declaration.
  @SuppressWarnings("java:S3078")
  private Image pooledImage(final long key, final long imageBytes) {
    final SizeClass sizeClass = classes[classIndexFor((int) imageBytes)];
    Block block = sizeClass.take();
    Image image;
    if (block != null) {
      block.lease();
      image = new Image(this);
    } else {
      // The account is full for this class: evict the least recently released unguarded image of the
      // same class, whose block is exactly the shortfall, and reuse both its block and its handle.
      image = lruHeads[sizeClass.index];
      if (image == null) {
        return scratchBackedImage(imageBytes);
      }
      unlinkLru(image);
      removeFromTable(image);
      evictedImageBytes += image.bytes;
      block = image.block;
    }
    image.bindPooled(key, imageBytes, block);
    insertIntoTable(image);
    return image;
  }

  // Two paths allocate a handle: a miss served from a free block, in pooledImage above, and the
  // scratch fallback here. A warm hit, a release, and a miss that evicts and reuses the evicted
  // image's handle and block, allocate nothing (MEM-301).
  // The lease's cleanup ownership passes to the image, which closes it when its last guard closes.
  @SuppressWarnings("java:S2095")
  private Image scratchBackedImage(final long imageBytes) {
    final Image image = new Image(this);
    image.scratch = new ScratchLease(allocator).acquire(imageBytes, ScratchUse.PAGE);
    image.bindScratch(imageBytes);
    return image;
  }

  /** Close one guard of {@code image}; called from {@link Image#close()}. */
  private void release(final Image image) {
    synchronized (cacheLock) {
      if (image.guards <= 0) {
        if (stopped) {
          return;
        }
        throw new IllegalStateException("compact image closed more often than it was decoded");
      }
      if (--image.guards != 0) {
        return;
      }
      final ScratchLease scratch = image.scratch;
      if (scratch != null) {
        scratch.close();
      } else if (stopped) {
        image.block = null;
      } else if (image.cached) {
        linkLru(image);
      } else {
        image.block.release();
        image.block = null;
      }
    }
  }

  /** Take {@code image} out of the table; an unguarded one gives its block back. */
  private void detach(final Image image) {
    removeFromTable(image);
    if (image.guards == 0) {
      unlinkLru(image);
      image.block.release();
      image.block = null;
    }
  }

  private void linkLru(final Image image) {
    final int index = image.block.sizeClass.index;
    final Image tail = lruTails[index];
    image.prev = tail;
    image.next = null;
    if (tail == null) {
      lruHeads[index] = image;
    } else {
      tail.next = image;
    }
    lruTails[index] = image;
  }

  private void unlinkLru(final Image image) {
    final int index = image.block.sizeClass.index;
    final Image prev = image.prev;
    final Image next = image.next;
    if (prev == null) {
      lruHeads[index] = next;
    } else {
      prev.next = next;
    }
    if (next == null) {
      lruTails[index] = prev;
    } else {
      next.prev = prev;
    }
    image.prev = null;
    image.next = null;
  }

  // Gauge updates; see the gauges' declaration.
  @SuppressWarnings("java:S3078")
  private void insertIntoTable(final Image image) {
    table.put(image.key, image);
    image.cached = true;
    cachedImageCount++;
    cachedImageBytes += image.bytes;
  }

  // Gauge updates; see the gauges' declaration.
  @SuppressWarnings("java:S3078")
  private void removeFromTable(final Image image) {
    table.remove(image.key);
    image.cached = false;
    cachedImageCount--;
    cachedImageBytes -= image.bytes;
  }

  // ===== Shutdown =====

  /**
   * Unmap every slab, free every image and refund the whole account. Terminal and idempotent; the
   * pool's users must be quiesced, and a lease or image closed afterwards is ignored.
   */
  void shutdown() {
    synchronized (cacheLock) {
      if (stopped) {
        return;
      }
      // The pool is dropped after shutdown; its table and lists need no clearing, and a late close
      // only reads the stopped flag.
      stopped = true;
      cachedImageCount = 0;
      cachedImageBytes = 0L;
    }
    Throwable failure = null;
    for (final SizeClass sizeClass : classes) {
      try {
        sizeClass.releaseSlabs();
      } catch (final RuntimeException | Error e) {
        if (failure == null) {
          failure = e;
        } else if (failure != e) {
          failure.addSuppressed(e);
        }
      }
    }
    if (failure instanceof RuntimeException runtime) {
      throw runtime;
    }
    if (failure instanceof Error error) {
      throw error;
    }
  }

  /**
   * One block of a slab, and its own releaser: a lease of the pool half.
   *
   * <p>
   * The holder can hand this object to whatever releases its memory exactly once (a page's frame
   * owner); reusing the block as its own releaser is what keeps a lease free of Java allocation. The
   * lease flag catches a release of a block that is not leased, the detectable half of a double free.
   */
  public static final class Block implements Runnable {

    private static final int FREE = 0;

    private static final int LEASED = 1;

    private final SizeClass sizeClass;

    private final MemorySegment segment;

    /** Index in the class directory; also this block's identity on the free stack. */
    private final int index;

    /**
     * Next free block of the class, or -1 at the bottom of the stack. Written before the push's
     * compare-and-set and read after the pop's, both on the class's free stack, which orders the two.
     */
    private int nextFree = -1;

    /**
     * {@link #LEASED} while a holder owns the block. An {@link AtomicInteger}, not a {@code VarHandle}
     * on a field: an interpreted {@code VarHandle} access boxes its arguments, which would allocate on
     * the lease path until the JIT compiles it.
     */
    private final AtomicInteger state = new AtomicInteger(FREE);

    /**
     * The page whose image this block holds, from {@link #heldBy} until the release. Only the holder of
     * the lease writes it, so a page that gave its block back can never name itself on the next lease.
     * Volatile because a relief reads it without a lock.
     */
    private volatile @Nullable CacheablePage holder;

    Block(final SizeClass sizeClass, final MemorySegment segment, final int index) {
      this.sizeClass = sizeClass;
      this.segment = segment;
      this.index = index;
    }

    /** The block's bytes: at least the size leased, not zeroed. */
    public MemorySegment segment() {
      return segment;
    }

    /**
     * Name the page this leased block belongs to, so that a relief of the class finds it (MEM-304). The
     * decoder calls it once, before it hands the page out; a page with several blocks is named on each.
     */
    public void heldBy(final CacheablePage page) {
      holder = Objects.requireNonNull(page, "page");
    }

    /** Return the block to its pool. Once per lease; a close after shutdown is ignored. */
    public void close() {
      release();
    }

    /** {@link #close()}, for a holder that releases its memory through a {@link Runnable}. */
    @Override
    public void run() {
      release();
    }

    /** The index of this block's size class, as {@link Relief#evictOneImageOfClass(int)} names it. */
    public int classIndex() {
      return sizeClass.index;
    }

    /** Whether a holder currently owns this block. */
    public boolean isLeased() {
      return state.get() == LEASED;
    }

    void lease() {
      state.set(LEASED);
    }

    private void release() {
      if (!state.compareAndSet(LEASED, FREE)) {
        if (sizeClass.pool.stopped) {
          return;
        }
        throw new IllegalStateException("compact-image block " + index + " of the " + sizeClass.blockBytes
            + "-byte class was released while not leased");
      }
      // Before the block can be leased again: a free block must not keep a dead page reachable.
      holder = null;
      sizeClass.give(this);
    }
  }

  /**
   * A decoded image: one guard on a cache entry, or an uncached scratch lease. An evicted image's
   * handle is reused for the image that evicted it, so a closed image must not be touched again:
   * {@link #segment()} refuses a pool-block-backed image no guard holds, and a handle the pool has
   * rebound answers for the key that took it.
   *
   * <p>
   * Closing a handle exactly once is the holder's part of that contract, and the pool can hold it to
   * that only while the handle is still its own: the reuse that keeps an evicting decode free of
   * allocation leaves nothing behind to tell a former holder's extra close from the one close of the
   * key that took the handle over, and that close drops the new holder's guard.
   */
  public static final class Image {

    private final CompactImagePool pool;

    private long key;

    private long bytes;

    /** The block holding a pooled image; {@code null} for a scratch image and a free handle. */
    private Block block;

    /** The lease holding a scratch image; kept across reuse of this handle. */
    private @Nullable ScratchLease scratch;

    private int guards;

    private boolean cached;

    /** Release-order neighbours in the per-class LRU list of unguarded cached images. */
    private @Nullable Image prev;

    private @Nullable Image next;

    Image(final CompactImagePool pool) {
      this.pool = pool;
    }

    void bindPooled(final long key, final long bytes, final Block block) {
      this.key = key;
      this.bytes = bytes;
      this.block = block;
      this.guards = 1;
    }

    void bindScratch(final long bytes) {
      this.key = 0L;
      this.bytes = bytes;
      this.block = null;
      this.guards = 1;
      this.cached = false;
    }

    /**
     * The image's bytes: exactly {@link #bytes()} of them, in its block or in its scratch buffer. The
     * slack of the size class belongs to the storage, not to the image, so a read past the image fails
     * this view's bounds check instead of reaching what an earlier image left in the block.
     *
     * <p>
     * This and the other accessors read the cache half's state under the lock that publishes it, so a
     * handle answers the same to its decoder and to any other thread it is handed to.
     *
     * @throws IllegalStateException if no guard holds this pool-block-backed image: it was closed by
     *         its last holder, and its block and this handle may already serve another key
     */
    public MemorySegment segment() {
      synchronized (pool.cacheLock) {
        final Block held = block;
        if (held != null) {
          if (guards <= 0) {
            throw new IllegalStateException(
                "the compact image of key " + key + " is closed; a handle is valid from its decode until its close");
          }
          return held.segment.asSlice(0L, bytes);
        }
        final ScratchLease lease = scratch;
        if (lease == null) {
          throw new IllegalStateException("the compact image of key " + key + " is closed and holds no memory");
        }
        return lease.segment().asSlice(0L, bytes);
      }
    }

    /** The image size this handle was decoded for. */
    public long bytes() {
      synchronized (pool.cacheLock) {
        return bytes;
      }
    }

    /** Whether the cache half retains this image after it is closed. */
    public boolean retainedByCache() {
      synchronized (pool.cacheLock) {
        return cached;
      }
    }

    /** Whether the image lives in a scratch lease outside the account. */
    public boolean scratchBacked() {
      synchronized (pool.cacheLock) {
        return block == null && scratch != null && scratch.isHeld();
      }
    }

    /**
     * Drop this guard. A cached image stays cached; an uncached one returns its memory. The handle is
     * spent: once its last guard is gone the pool may evict the image and bind this handle to another
     * key, so no holder may read it again.
     */
    public void close() {
      pool.release(this);
    }
  }

  /**
   * An uncached image in a scratch lease, and its own releaser: what a decode the account refused
   * lands in. Allocated only on that refusal path.
   */
  public static final class ScratchImage implements Runnable {

    private final ScratchLease lease;

    private final MemorySegment segment;

    ScratchImage(final ScratchLease lease) {
      this.lease = lease;
      this.segment = lease.segment();
    }

    /** The scratch buffer: at least the image size, not zeroed. */
    public MemorySegment segment() {
      return segment;
    }

    /** Whether the scratch lease is still held: until {@link #run()}. */
    public boolean isHeld() {
      return lease.isHeld();
    }

    /** Return the scratch lease. Idempotent. */
    @Override
    public void run() {
      lease.close();
    }
  }

  /**
   * One block size: its slabs, its block directory and a lock-free stack of its free blocks. Growth
   * is the only path that takes this monitor.
   */
  static final class SizeClass {

    /** No block is free; the low half holds {@code index + 1}, so zero names no block. */
    private static final long EMPTY_TOP = 0L;

    private static final long INDEX_MASK = 0xFFFF_FFFFL;

    private static final Block[] NO_BLOCKS = new Block[0];

    private final CompactImagePool pool;

    private final int index;

    private final int blockBytes;

    private final long slabBytes;

    private final int blocksPerSlab;

    private final AtomicLong freeStack = new AtomicLong(EMPTY_TOP);

    /** Index to block. A published entry never changes; growth publishes before it pushes. */
    private final AtomicReference<Block[]> blocks = new AtomicReference<>(NO_BLOCKS);

    /**
     * Blocks carved so far: the first entries of {@link #blocks}, which is published before the count.
     * Written under this monitor, read by a relief without it.
     */
    private volatile int blockCount;

    /** Steps the relief's hand has made around this class's blocks (MEM-304). */
    private final AtomicLong reliefHand = new AtomicLong();

    /** Mapped slabs, in mapping order. Read and written under this monitor. */
    private final List<MemorySegment> slabs = new ArrayList<>();

    SizeClass(final CompactImagePool pool, final int index, final int blockBytes) {
      this.pool = pool;
      this.index = index;
      this.blockBytes = blockBytes;
      this.slabBytes = slabBytesOfClass(blockBytes);
      this.blocksPerSlab = (int) (slabBytes / blockBytes);
    }

    /** See {@link CompactImagePool#nextCachedKeyOfClass(int)}. */
    @Nullable
    PageReference nextCachedKey() {
      final int carved = blockCount;
      if (carved == 0) {
        return null;
      }
      final CacheablePage page = blocks.get()[(int) (reliefHand.getAndIncrement() % carved)].holder;
      return page == null
          ? null
          : page.lastCacheKey();
    }

    /** Carved blocks not on the free stack. Walks the stack: cold, and exact only when quiescent. */
    synchronized int leasedBlockCount() {
      final Block[] directory = blocks.get();
      int free = 0;
      for (int top = (int) (freeStack.get() & INDEX_MASK) - 1; top >= 0 && free < blockCount; top =
          directory[top].nextFree) {
        free++;
      }
      return blockCount - free;
    }

    /** Pop a free block, growing the class once when none is free; {@code null} when refused. */
    @Nullable
    Block take() {
      final Block block = pop();
      if (block != null) {
        return block;
      }
      synchronized (this) {
        // A waiter reuses blocks returned or published while it waited.
        final Block freed = pop();
        return freed != null
            ? freed
            : grow();
      }
    }

    void give(final Block block) {
      // A block released after shutdown lands on a stack that a stopped pool never pops.
      push(block);
    }

    private @Nullable Block pop() {
      for (;;) {
        final long head = freeStack.get();
        final int top = (int) (head & INDEX_MASK) - 1;
        if (top < 0) {
          return null;
        }
        // The directory only grows, and is published before a push names its new blocks.
        final Block candidate = blocks.get()[top];
        if (freeStack.compareAndSet(head, nextHead(head, candidate.nextFree))) {
          return candidate;
        }
      }
    }

    private void push(final Block block) {
      for (;;) {
        final long head = freeStack.get();
        block.nextFree = (int) (head & INDEX_MASK) - 1;
        if (freeStack.compareAndSet(head, nextHead(head, block.index))) {
          return;
        }
      }
    }

    /** The head word naming {@code topIndex}, with the counter that defeats ABA advanced. */
    private static long nextHead(final long head, final int topIndex) {
      return ((head + 0x1_0000_0000L) & ~INDEX_MASK) | ((topIndex + 1) & INDEX_MASK);
    }

    /**
     * Reserve, map and carve one more slab; push all but one of its blocks and return that one.
     *
     * @return the block, or {@code null} when the share or the allocator refuses another slab
     */
    // Sonar S1181: a mapped slab must be unmapped and refunded whatever fails before it is published;
    // the failure is rethrown.
    @SuppressWarnings("java:S1181")
    private @Nullable Block grow() {
      if (pool.stopped || !pool.reserveSlab(slabBytes)) {
        return null;
      }
      MemorySegment slab = null;
      final Block[] grown;
      final int base = blockCount;
      try {
        slab = pool.memory.reserve(slabBytes);
        pool.memory.commitFresh(slab);
        // Amortized growth: the directory is copied only when a carve outgrows it.
        grown = ObjectArrays.grow(blocks.get(), Math.addExact(base, blocksPerSlab));
        for (int i = 0; i < blocksPerSlab; i++) {
          grown[base + i] = new Block(this, slab.asSlice((long) i * blockBytes, blockBytes), base + i);
        }
        slabs.add(slab);
      } catch (final RuntimeException | Error failure) {
        try {
          if (slab != null) {
            pool.memory.release(slab);
          }
        } catch (final RuntimeException | Error cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        } finally {
          pool.refundSlab(slabBytes);
        }
        throw failure;
      }
      blocks.set(grown);
      blockCount = base + blocksPerSlab;
      for (int i = 1; i < blocksPerSlab; i++) {
        push(grown[base + i]);
      }
      return grown[base];
    }

    /** Unmap every slab of this class and refund it; leaves the class empty. */
    synchronized void releaseSlabs() {
      blockCount = 0;
      Throwable failure = null;
      for (final MemorySegment slab : slabs) {
        try {
          pool.memory.release(slab);
        } catch (final RuntimeException | Error e) {
          if (failure == null) {
            failure = e;
          } else {
            failure.addSuppressed(e);
          }
        } finally {
          // The slab leaves the account whatever the release reports: a mapping that failed to unmap
          // is the platform's leak to report, not capacity this pool may hand out again.
          pool.refundSlab(slabBytes);
        }
      }
      if (failure instanceof RuntimeException runtime) {
        throw runtime;
      }
      if (failure instanceof Error error) {
        throw error;
      }
    }
  }
}
