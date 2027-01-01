/*
 * Copyright (c) 2024, Sirix Contributors
 *
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *     * Redistributions of source code must retain the above copyright
 *       notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above copyright
 *       notice, this list of conditions and the following disclaimer in the
 *       documentation and/or other materials provided with the distribution.
 *     * Neither the name of the <organization> nor the
 *       names of its contributors may be used to endorse or promote products
 *       derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
 * WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL <COPYRIGHT HOLDER> BE LIABLE FOR ANY
 * DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
 * (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
 * LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
 * ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
 * SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package io.sirix.index.hot.page;

import io.sirix.page.PageReference;
import io.sirix.api.StorageEngineWriter;
import io.sirix.index.hot.SparsePartialKeys;
import io.sirix.node.BytesOut;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.Constants;
import io.sirix.utils.NativeVectors;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorShuffle;
import jdk.incubator.vector.VectorSpecies;
import org.jspecify.annotations.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.concurrent.atomic.LongAdder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * HOT (Height Optimized Trie) indirect page for cache-friendly secondary indexes.
 * 
 * <p>
 * Implements compound nodes that span multiple logical trie levels within a single page. Uses
 * discriminative bits and SIMD-optimized child lookup.
 * </p>
 * 
 * <p>
 * <b>Node Layout Types (from HOT dissertation):</b>
 * </p>
 * <ul>
 * <li>SINGLE_MASK: 9 bytes (initialBytePos + 64-bit mask), uses PEXT instruction</li>
 * <li>MULTI_MASK: Variable size, for bits spread across multiple bytes</li>
 * </ul>
 * 
 * <p>
 * <b>Node Types:</b>
 * </p>
 * <ul>
 * <li>SpanNode: 2-16 children, SIMD-searchable partial keys (includes 2-child nodes)</li>
 * <li>MultiNode: 2-32 children, SIMD-searchable partial keys</li>
 * </ul>
 * 
 * <p>
 * <b>Cache-Line Alignment (Reference: thesis section 4.3.2):</b>
 * </p>
 * <p>
 * For optimal cache performance on modern CPUs:
 * </p>
 * <ul>
 * <li>Hot data (bitMask, partialKeys) should be aligned to 64-byte cache lines</li>
 * <li>BiNode fits in a single cache line (2 children + mask = ~24 bytes)</li>
 * <li>SpanNode uses up to 2 cache lines (16 children + mask + keys)</li>
 * <li>Child references are accessed only after lookup, can be in separate lines</li>
 * </ul>
 * 
 * <p>
 * <b>SIMD Optimization (Reference: thesis section 4.3.3):</b>
 * </p>
 * <p>
 * One or two runs of mask bits use shifts. Only more fragmented masks need {@code Long.compress()},
 * which may map to a PEXT instruction when the JVM enables the intrinsic.
 * </p>
 * 
 * @author Johannes Lichtenberger
 * @see HOTLeafPage
 * @see Page
 * @see <a href="https://github.com/speedskater/hot">Reference Implementation</a>
 */
public final class HOTIndirectPage implements Page {

  /** Sentinel for "not found" in child lookup. */
  public static final int NOT_FOUND = -1;

  /** Cache line size on modern x86-64 CPUs (64 bytes). */
  public static final int CACHE_LINE_SIZE = 64;

  /** Maximum children for a node (from reference: MAXIMUM_NUMBER_NODE_ENTRIES = 32). */
  public static final int MAX_NODE_ENTRIES = 32;

  /** Immutable zero payload for a MultiNode whose partial-key array has not been populated. */
  private static final byte[] ZERO_PARTIAL_KEYS = new byte[MAX_NODE_ENTRIES * Integer.BYTES];

  /**
   * Node type enumeration. Each constant carries an explicit stable id byte that is written to disk —
   * never persist {@link #ordinal()}, so constants can be reordered or inserted without changing the
   * on-disk meaning.
   */
  public enum NodeType {
    /** 2-16 children, SIMD-searchable partial keys. */
    SPAN_NODE((byte) 0),
    /** 2-32 children, SIMD-searchable partial keys (same as SpanNode but higher fanout). */
    MULTI_NODE((byte) 1);

    private final byte id;

    NodeType(final byte id) {
      this.id = id;
    }

    /** The stable on-disk id byte. */
    public byte getID() {
      return id;
    }

    /**
     * Resolves the stable on-disk id byte to its constant.
     *
     * @throws IllegalStateException if the id is unknown (written by a newer version or corrupt)
     */
    public static NodeType fromID(final byte id) {
      return switch (id) {
        case 0 -> SPAN_NODE;
        case 1 -> MULTI_NODE;
        default -> throw new IllegalStateException(
            "Unknown HOTIndirectPage.NodeType id: " + id + " (written by a newer version or corrupt)");
      };
    }
  }

  /**
   * Layout type for discriminative bit storage. Each constant carries an explicit stable id byte that
   * is written to disk — never persist {@link #ordinal()}.
   */
  public enum LayoutType {
    /** Single 64-bit mask with initial byte position. */
    SINGLE_MASK((byte) 0),
    /** Multiple 8-bit masks per byte. */
    MULTI_MASK((byte) 1);

    private final byte id;

    LayoutType(final byte id) {
      this.id = id;
    }

    /** The stable on-disk id byte. */
    public byte getID() {
      return id;
    }

    /**
     * Resolves the stable on-disk id byte to its constant.
     *
     * @throws IllegalStateException if the id is unknown (written by a newer version or corrupt)
     */
    public static LayoutType fromID(final byte id) {
      return switch (id) {
        case 0 -> SINGLE_MASK;
        case 1 -> MULTI_MASK;
        default -> throw new IllegalStateException(
            "Unknown HOTIndirectPage.LayoutType id: " + id + " (written by a newer version or corrupt)");
      };
    }
  }

  /**
   * Largest distance a {@code MULTI_MASK} extraction position can name. The layout persists one
   * position per discriminative key byte in a single byte, counted from the byte of the node's
   * leading discriminative bit, so a node whose bytes lie further apart cannot be expressed in it at
   * all (FMT-305).
   */
  public static final int MAX_EXTRACTION_DISTANCE = 0xFF;

  /**
   * Whether a node whose discriminative key bytes run from {@code firstByte} to {@code lastByte}
   * inclusive can be named by one of the two layouts (FMT-305).
   *
   * <p>
   * {@code SINGLE_MASK} names one base byte position and an eight-byte window, so it covers any span
   * narrower than eight bytes at any base position. {@code MULTI_MASK} names each discriminative byte
   * individually by its distance from the first one, so it covers any span up to
   * {@link #MAX_EXTRACTION_DISTANCE}, wherever in the key it starts. A wider set of bytes is not
   * routable by a single node: the caller has to split it over levels rather than reduce a distance
   * to its field's width, which would route the node on an unrelated key byte.
   *
   * @param firstByte smallest discriminative key byte of the node
   * @param lastByte largest discriminative key byte of the node
   * @return {@code true} iff a layout can name every byte in that range
   */
  public static boolean canNameDiscriminativeBytes(final int firstByte, final int lastByte) {
    return lastByte - firstByte <= MAX_EXTRACTION_DISTANCE;
  }

  /**
   * How many leading bits of {@code discBits} one node can name together: all of them when the whole
   * set is nameable, and otherwise the longest prefix that is (FMT-305). Never less than one, since a
   * node naming a single key byte is always possible.
   *
   * @param discBits discriminative bits as sorted ascending absolute bit positions
   * @return the number of leading bits a single node may take, between one and
   *         {@code discBits.length}
   */
  public static int nameableLeadingBits(final int[] discBits) {
    Objects.requireNonNull(discBits, "discBits");
    final int firstByte = discBits[0] >>> 3;
    int prefix = 1;
    while (prefix < discBits.length && canNameDiscriminativeBytes(firstByte, discBits[prefix] >>> 3)) {
      prefix++;
    }
    return prefix;
  }

  /**
   * Compute the most significant discriminative bit index from a {@code bitMask} and
   * {@code initialBytePos}. The MSB is the bit closest to the start of the key (smallest absolute
   * MSB-first bit position).
   *
   * <p>
   * <b>BE word layout</b> (byte 0 of the 8-byte window in long bits 56-63, byte 7 in bits 0-7): for
   * an absolute bit at byte {@code i} of the window, MSB-first bit-in-byte {@code b}, the long bit
   * position is {@code (7-i)*8 + (7-b) = 63 - (i*8 + b) = 63 - absoluteBitInWindow}. The bit in the
   * {@code bitMask} with the HIGHEST long bit position is the most significant disc bit.
   * </p>
   */
  public static short computeMostSignificantBitIndex(int initialBytePos, long bitMask) {
    if (bitMask == 0) {
      return (short) (initialBytePos * 8);
    }
    final int highestSetBit = 63 - Long.numberOfLeadingZeros(bitMask);
    return (short) (initialBytePos * 8 + (63 - highestSetBit));
  }

  // ===== Page identity =====
  private final long pageKey;
  private final int revision;
  private int height; // Exact distance from leaves; changes only on a transaction-owned CoW page.

  /** Transient writer hint; cleared after normalization and on durable decode. */
  private boolean normalizationPending;

  // ===== Node structure =====
  private final NodeType nodeType;
  private LayoutType layoutType; // Set in factory methods
  private int numChildren;

  // ===== Discriminative bits (layout-dependent) =====
  // SINGLE_MASK layout — widened to int to support keys longer than 255 bytes
  private int initialBytePos;
  private long bitMask;

  // Most significant discriminative bit index (absolute, MSB-first convention).
  // Matches C++ reference: PartialKeyMappingBase::mMostSignificantDiscriminativeBitIndex.
  // Tracked as min(all discriminative bit positions). Used by splitParentAndRecurse.
  private short mostSignificantBitIndex;

  // MULTI_MASK layout (C++ reference: MultiMaskPartialKeyMapping)
  // extractionPositions[i] = key byte to gather for extraction byte i, as the distance from the byte
  // of the leading discriminative bit (extractionBase()), so long common prefixes cost no range
  // extractionMasks = PEXT masks packed as 8 bytes per long (BE order)
  private byte[] extractionPositions;
  private long[] extractionMasks;
  private int numExtractionBytes;

  // ===== Child data =====
  private int[] partialKeys; // Partial keys (PEXT-extracted disc bits per child)
  private @Nullable SparsePartialKeys<?> sparsePartialKeys; // SIMD-accelerated search
  private final PageReference[] childReferences; // References to child pages

  // Lazily-computed absolute discriminative-bit positions. A pure function of the node's
  // discriminative-bit mask (bitMask / extractionMasks), which is immutable per instance (CoW
  // creates a fresh node for any change), so this is computed once and shared read-only — callers
  // MUST NOT mutate it. Avoids re-deriving an int[] (a 64-iteration loop) on every branch insert.
  private int @Nullable [] cachedDiscBits;


  // ===== SIMD gather for MultiMask (vpshufb optimization) =====
  private static final VectorSpecies<Byte> BYTE_SPECIES = ByteVector.SPECIES_256;

  /**
   * Reads eight key bytes as one big-endian {@code long}, for {@link #getKeyWordAt}. Big-endian is
   * the layout the PEXT routing needs: after {@code Long.compress} the partial key's MSB holds the
   * most significant discriminative bit, which is what makes sibling partial keys compare in lex
   * order. Compiles to a single unaligned load plus a byte swap.
   */
  private static final VarHandle BYTE_ARRAY_LONG_BE =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
  private static final VarHandle BYTE_ARRAY_INT_BE =
      MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);

  /**
   * Per-thread scratch byte[] sized to {@link #BYTE_SPECIES}.length() for the SIMD partial-key load
   * fallback when the search key is shorter than the load window. Lazily populated on first access
   * per thread (one {@code new byte[32]} per worker thread for the lifetime of the JVM); steady-state
   * zero-alloc on the fallback branch. Cleared via {@code Arrays.fill} before each use because the
   * buffer is reused across calls with potentially different {@code available} lengths.
   */
  private static final ThreadLocal<byte[]> SIMD_PADDED_SCRATCH =
      ThreadLocal.withInitial(() -> new byte[BYTE_SPECIES.length()]);

  /**
   * The SIMD gather state of a MULTI_MASK node, derived from its extraction positions before any
   * constructor returns and shared by every copy-on-write copy of an unchanged layout. Final fields:
   * complete routing state exists before a page reference can expose the page, and it never changes,
   * so a lookup reads no flag and no separate holder. {@code gatherShuffle} is null on the scalar
   * path (no extraction bytes, a span wider than the vector, or a processor whose vectors are
   * narrower, where the shuffle would run in allocating Java code, CONV-310).
   */
  private final @Nullable VectorShuffle<Byte> gatherShuffle;
  private final int gatherLoadOffset; // the byte of the leading bit (start of load window)
  private final boolean gatherFitsInVector; // true if span ≤ 32 bytes and such a vector is native

  /** Work counter: shuffles built; a copy of an unchanged layout builds none. */
  private static final LongAdder GATHER_CONSTRUCTIONS = new LongAdder();

  /** How many SIMD gather shuffles were constructed; observable by work-budget tests. */
  public static long gatherConstructionCount() {
    return GATHER_CONSTRUCTIONS.sum();
  }

  /**
   * Whether routing-step diagnostics collect. HFT: a static final {@code false} in production, so C2
   * removes the counted branch from {@link #findChildIndex(byte[], int)} entirely; the gate is the
   * existing HOT diagnostic property, which the core test fork already sets.
   */
  private static final boolean ROUTING_WORK_DIAG = Boolean.getBoolean("sirix.hot.mergeDiag");

  private static final LongAdder INDIRECT_ROUTING_STEPS = new LongAdder();
  private static final LongAdder GENERAL_COMPRESSIONS = new LongAdder();

  /** General compressions of fragmented routing masks under the HOT work diagnostic. */
  static long generalCompressions() {
    return GENERAL_COMPRESSIONS.sum();
  }

  /**
   * Routing steps taken through indirect nodes by {@link #findChildIndex(byte[], int)}, including a
   * step that routes to no child. One successful point descent takes exactly one step per indirect
   * level it passes, so this counter reads that descent's path depth — the shape a lost outer spine
   * used to inflate (FMT-306). This equals the trie's height only on a deepest path. Writer descents
   * and range cursors route through the same method and also count, so a budget reading this must fix
   * the work it captures.
   *
   * <p>
   * Collected only while {@code sirix.hot.mergeDiag} is set, like the HOT leaf counters, so a test
   * asserting on it MUST first assert the instrument is live: with the gate off it reads zero, which
   * is indistinguishable from a route that stopped taking steps.
   */
  public static long indirectRoutingSteps() {
    return INDIRECT_ROUTING_STEPS.sum();
  }

  /**
   * Determine the partial key width (in bytes) from the number of discriminative bits. Matches C++
   * reference: uint8_t for ≤8 bits, uint16_t for ≤16, uint32_t for ≤32.
   *
   * @param bitMask the discriminative bit mask
   * @return 1 for byte, 2 for short, 4 for int
   */
  public static int determinePartialKeyWidth(long bitMask) {
    return determinePartialKeyWidthFromBitCount(Long.bitCount(bitMask));
  }

  /**
   * Determine partial key width from the total number of discriminative bits. Matches C++ reference:
   * uint8_t for ≤8, uint16_t for ≤16, uint32_t for ≤32.
   *
   * @param numDiscBits total number of discriminative bits
   * @return 1 for byte, 2 for short, 4 for int
   */
  public static int determinePartialKeyWidthFromBitCount(int numDiscBits) {
    if (numDiscBits <= 8) {
      return 1;
    } else if (numDiscBits <= 16) {
      return 2;
    } else {
      return 4;
    }
  }

  /**
   * Get the partial key width for this node, accounting for both SingleMask and MultiMask layouts.
   */
  private int getPartialKeyWidth() {
    if (layoutType == LayoutType.MULTI_MASK && extractionMasks != null) {
      int totalBits = 0;
      for (final long mask : extractionMasks) {
        totalBits += Long.bitCount(mask);
      }
      return determinePartialKeyWidthFromBitCount(totalBits);
    }
    return determinePartialKeyWidth(bitMask);
  }

  /**
   * Create a SparsePartialKeys instance of the appropriate width and populate it.
   */
  private static SparsePartialKeys<?> createSparsePartialKeys(int[] keys, int numEntries, int width) {
    if (width <= 1) {
      final SparsePartialKeys<Byte> spk = SparsePartialKeys.forBytes(numEntries);
      for (int i = 0; i < numEntries; i++) {
        spk.setByteEntry(i, (byte) keys[i]);
      }
      return spk;
    } else if (width <= 2) {
      final SparsePartialKeys<Short> spk = SparsePartialKeys.forShorts(numEntries);
      for (int i = 0; i < numEntries; i++) {
        spk.setShortEntry(i, (short) keys[i]);
      }
      return spk;
    } else {
      final SparsePartialKeys<Integer> spk = SparsePartialKeys.forInts(numEntries);
      for (int i = 0; i < numEntries; i++) {
        spk.setIntEntry(i, keys[i]);
      }
      return spk;
    }
  }

  /**
   * Create a new BiNode with 2 children.
   *
   * @param pageKey the page key
   * @param revision the revision
   * @param discriminativeBitPos the bit position that distinguishes the two children
   * @param leftChild reference to left child (bit=0)
   * @param rightChild reference to right child (bit=1)
   * @return new BiNode
   */
  public static HOTIndirectPage createBiNode(long pageKey, int revision, int discriminativeBitPos,
      PageReference leftChild, PageReference rightChild) {
    return createBiNode(pageKey, revision, discriminativeBitPos, leftChild, rightChild, 0);
  }

  /**
   * Create a 2-child compound node (SpanNode) from a discriminative bit position.
   *
   * <p>
   * In the C++ reference, BiNodes are ephemeral return values from split() that are immediately
   * integrated into the tree as proper compound nodes. This method follows that pattern: it creates a
   * SPAN_NODE with 2 children, complete with SparsePartialKeys for PEXT-based routing. No special
   * BiNode routing path is needed.
   * </p>
   *
   * @param pageKey the page key
   * @param revision the revision
   * @param discriminativeBitPos the absolute bit position that discriminates left/right
   * @param leftChild reference to left child (bit=0)
   * @param rightChild reference to right child (bit=1)
   * @param height the height of this node in the tree
   * @return new SpanNode with 2 children
   */
  public static HOTIndirectPage createBiNode(long pageKey, int revision, int discriminativeBitPos,
      PageReference leftChild, PageReference rightChild, int height) {
    HOTIndirectPage page = new HOTIndirectPage(pageKey, revision, height, NodeType.SPAN_NODE, 2);
    page.layoutType = LayoutType.SINGLE_MASK;
    page.initialBytePos = discriminativeBitPos / 8;

    // BE word layout: absolute bit (i*8 + b) in window → long bit (63 - (i*8 + b)).
    final int byteWithinWindow = (discriminativeBitPos / 8) - page.initialBytePos;
    final int bitWithinByte = discriminativeBitPos % 8; // 0=MSB, 7=LSB
    final int absBitInWindow = byteWithinWindow * 8 + bitWithinByte;
    page.bitMask = 1L << (63 - absBitInWindow);
    page.mostSignificantBitIndex = (short) discriminativeBitPos;

    page.partialKeys = new int[] {0, 1};
    page.sparsePartialKeys = createSparsePartialKeys(page.partialKeys, 2, 1);
    page.childReferences[0] = leftChild;
    page.childReferences[1] = rightChild;
    return page;
  }

  /**
   * Create a new SpanNode with 2-16 children.
   *
   * <p>
   * <b>Reference:</b> SpanNode uses SparsePartialKeys for SIMD-accelerated child lookup. The search
   * pattern is: {@code (denseKey & sparseKey) == sparseKey}
   * </p>
   *
   * @param pageKey the page key
   * @param revision the revision
   * @param initialBytePos initial byte position for SINGLE_MASK
   * @param bitMask the 64-bit mask for extracting discriminative bits
   * @param partialKeys array of partial keys (extracted bits for each child)
   * @param children array of child references
   * @return new SpanNode
   */
  public static HOTIndirectPage createSpanNode(long pageKey, int revision, int initialBytePos, long bitMask,
      int[] partialKeys, PageReference[] children) {
    return createSpanNode(pageKey, revision, initialBytePos, bitMask, partialKeys, children, 0);
  }

  /**
   * Private constructor for factory methods.
   */
  private HOTIndirectPage(long pageKey, int revision, int height, NodeType nodeType, int numChildren) {
    this(pageKey, revision, height, nodeType, numChildren, null, 0, (short) 0);
  }

  /**
   * Constructor for factory methods; a MULTI_MASK layout passes its (already cloned) extraction
   * positions so the SIMD gather state is complete before the page exists anywhere else.
   */
  private HOTIndirectPage(long pageKey, int revision, int height, NodeType nodeType, int numChildren,
      byte @Nullable [] extractionPositions, int numExtractionBytes, short mostSignificantBitIndex) {
    this(pageKey, revision, height, nodeType, numChildren, extractionPositions, numExtractionBytes,
        mostSignificantBitIndex, null);
  }

  private HOTIndirectPage(long pageKey, int revision, int height, NodeType nodeType, int numChildren,
      byte @Nullable [] extractionPositions, int numExtractionBytes, short mostSignificantBitIndex,
      int @Nullable [] shuffleScratch) {
    this.pageKey = pageKey;
    this.revision = revision;
    this.height = height;
    this.normalizationPending = height > 1;
    this.nodeType = nodeType;
    this.numChildren = numChildren;
    this.childReferences = new PageReference[numChildren];
    this.layoutType = LayoutType.SINGLE_MASK; // Default
    this.mostSignificantBitIndex = mostSignificantBitIndex;
    this.extractionPositions = extractionPositions;
    this.numExtractionBytes = numExtractionBytes;
    if (extractionPositions == null || numExtractionBytes == 0) {
      gatherShuffle = null;
      gatherLoadOffset = 0;
      gatherFitsInVector = false;
      return;
    }
    // The positions ascend from 0, the byte of the leading bit (FMT-305): the last one ends the load
    // window.
    final int vectorLen = BYTE_SPECIES.length();
    if (!NativeVectors.WIDTH_256 || (extractionPositions[numExtractionBytes - 1] & 0xFF) >= vectorLen) {
      // No such vector, or the span exceeds it (>32 bytes for AVX2) — use the scalar gather
      gatherShuffle = null;
      gatherLoadOffset = 0;
      gatherFitsInVector = false;
      return;
    }
    // Build shuffle indices: lane i → offset of extractionPositions[i] within load window.
    // Unused lanes (>= numExtractionBytes) point to byte 0 (don't-care value, avoids out-of-range).
    final int[] shuffleIndices = shuffleScratch == null
        ? new int[vectorLen]
        : shuffleScratch;
    Arrays.fill(shuffleIndices, 0, vectorLen, 0);
    for (int i = 0; i < numExtractionBytes; i++) {
      shuffleIndices[i] = extractionPositions[i] & 0xFF;
    }
    gatherShuffle = VectorShuffle.fromValues(BYTE_SPECIES, shuffleIndices);
    gatherLoadOffset = extractionBase();
    gatherFitsInVector = true;
    GATHER_CONSTRUCTIONS.increment();
  }

  /**
   * Copy constructor for COW operations.
   *
   * @param other the page to copy
   */
  public HOTIndirectPage(HOTIndirectPage other) {
    this(other.pageKey, other.revision, other);
  }

  /**
   * Copy {@code other} under a (possibly new) page key and revision. An unchanged extraction layout
   * shares the immutable SIMD shuffle; nothing is rebuilt.
   */
  private HOTIndirectPage(long pageKey, int revision, HOTIndirectPage other) {
    this.pageKey = pageKey;
    this.revision = revision;
    this.height = other.height;
    this.normalizationPending = other.normalizationPending;
    this.nodeType = other.nodeType;
    this.layoutType = other.layoutType;
    this.numChildren = other.numChildren;
    this.initialBytePos = other.initialBytePos;
    this.bitMask = other.bitMask;
    this.mostSignificantBitIndex = other.mostSignificantBitIndex;

    if (other.extractionPositions != null) {
      this.extractionPositions = other.extractionPositions.clone();
    }
    if (other.extractionMasks != null) {
      this.extractionMasks = other.extractionMasks.clone();
    }
    this.numExtractionBytes = other.numExtractionBytes;
    this.gatherShuffle = other.gatherShuffle;
    this.gatherLoadOffset = other.gatherLoadOffset;
    this.gatherFitsInVector = other.gatherFitsInVector;
    if (other.partialKeys != null) {
      this.partialKeys = other.partialKeys.clone();
      this.sparsePartialKeys =
          createSparsePartialKeys(other.partialKeys, other.numChildren, other.getPartialKeyWidth());
    }
    this.childReferences = new PageReference[other.childReferences.length];
    for (int i = 0; i < other.numChildren; i++) {
      if (other.childReferences[i] != null) {
        this.childReferences[i] = new PageReference(other.childReferences[i]);
      }
    }
  }

  /**
   * Create a copy with an updated child reference (for COW propagation).
   *
   * @param childIndex the child index to update
   * @param newChildRef the new child reference
   * @return new page with updated child
   */
  public HOTIndirectPage copyWithUpdatedChild(int childIndex, PageReference newChildRef) {
    HOTIndirectPage copy = new HOTIndirectPage(this);
    copy.childReferences[childIndex] = newChildRef;
    copy.markNormalizationNeeded();
    return copy;
  }

  // ===== Child lookup methods =====

  /**
   * Find child index for the given key using SIMD-accelerated PEXT partial-key lookup.
   *
   * @param key the search key
   * @return child index, or {@link #NOT_FOUND} (-1) if not found
   */
  public int findChildIndex(byte[] key) {
    return findChildIndex(key, key.length);
  }

  /**
   * {@link #findChildIndex(byte[])} over the first {@code keyLen} bytes of an oversized reusable
   * serialization buffer.
   *
   * <p>
   * The mutation path serializes keys into writer-confined buffers with spare capacity. Routing
   * directly from that valid prefix avoids allocating an exact-size array for every descent while
   * preserving the original zero-padding semantics beyond the logical end of the key.
   * </p>
   *
   * @param key buffer containing the search key
   * @param keyLen number of valid key bytes
   * @return child index, or {@link #NOT_FOUND} (-1) if not found
   */
  public int findChildIndex(final byte[] key, final int keyLen) {
    Objects.requireNonNull(key, "key");
    Objects.checkFromIndexSize(0, keyLen, key.length);
    if (ROUTING_WORK_DIAG) {
      INDIRECT_ROUTING_STEPS.increment();
    }
    return findChildByPartialKey(key, keyLen);
  }

  /**
   * Compute the dense partial key of {@code key} under this node's discriminative-bit mask — the PEXT
   * extraction of the disc bits, packed MSB-first by absolute key-bit significance. This is
   * <em>exactly</em> the value {@link #findChildIndex} routes on, so it is the canonical input for a
   * sparse-path subset check {@code (storedPartial & ~densePartialKey) == 0} (invariant I5).
   *
   * <p>
   * For a {@code SINGLE_MASK} node, selected bits of the 8-byte big-endian window at
   * {@code initialBytePos} retain their order; {@code MULTI_MASK} gathers and extracts chunk words.
   * Both use {@link #extract(long, long)}. Out-of-range key bytes are treated as {@code 0x00}.
   *
   * @param key the key to extract the discriminative bits from
   * @return the dense partial key (the disc bits of {@code key} packed into an int)
   */
  public int computeDensePartialKey(byte[] key) {
    return computeDensePartialKey(key, key.length);
  }

  /** Compute the dense partial key from {@code key[0..keyLen)} without trimming the buffer. */
  public int computeDensePartialKey(final byte[] key, final int keyLen) {
    Objects.requireNonNull(key, "key");
    Objects.checkFromIndexSize(0, keyLen, key.length);
    return densePartialKey(key, keyLen);
  }

  private int densePartialKey(final byte[] key, final int keyLen) {
    if (layoutType == LayoutType.MULTI_MASK) {
      return computeMultiMaskPartialKey(key, keyLen);
    }
    return extract(getKeyWordAt(key, initialBytePos, keyLen), bitMask);
  }

  /**
   * Adding the lowest set bit carries through the first run. AND clears that entire run. Keep the
   * common case small enough to inline in the routing loop.
   */
  static int extract(final long word, final long mask) {
    final long rest = mask & (mask + Long.lowestOneBit(mask));
    if (rest == 0) {
      return (int) ((word & mask) >>> Long.numberOfTrailingZeros(mask));
    }
    return extractSeparated(word, mask, rest);
  }

  private static int extractSeparated(final long word, final long mask, final long rest) {
    if ((rest & (rest + Long.lowestOneBit(rest))) == 0) {
      final long first = mask ^ rest;
      return (int) (((word & first) >>> Long.numberOfTrailingZeros(first))
          | ((word & rest) >>> (Long.numberOfTrailingZeros(rest) - Long.bitCount(first))));
    }
    // More than two runs: bound the work even on alternating bits with the JDK's fixed stages.
    if (ROUTING_WORK_DIAG) {
      GENERAL_COMPRESSIONS.increment();
    }
    return (int) Long.compress(word, mask);
  }

  /**
   * Extract a dense partial key and search the sparse partial-key array. SpanNode and MultiNode
   * deliberately share this canonical PEXT route; their distinction is fanout, not lookup format.
   * 
   * <p>
   * <b>Reference:</b> SparsePartialKeys.hpp search() method
   * </p>
   * 
   * <p>
   * Uses SIMD-accelerated search when SparsePartialKeys is available. The search pattern is:
   * {@code (densePartialKey & sparsePartialKey) == sparsePartialKey}
   * </p>
   * 
   * <p>
   * This finds all entries that could match the search key based on the discriminative bits. Select
   * the first exact match, otherwise the highest matching index. If no subset matches, return
   * {@link #NOT_FOUND}.
   * </p>
   */
  private int findChildByPartialKey(final byte[] key, final int keyLen) {
    // SingleMask routing on a key shorter than the discriminative window routes to child 0 —
    // every disc bit is then implicitly 0. MultiMask handles short keys inside its own gather.
    if (layoutType != LayoutType.MULTI_MASK && initialBytePos >= keyLen) {
      return 0;
    }
    final int densePartialKey = densePartialKey(key, keyLen);

    // Equality-preferred with subset fallback. HOT paper uses subset-
    // match for SIMD speed, but subset matching can deliver a key to a
    // subtree whose INV-constancy it violates (when partials don't
    // uniformly span the 2^|D| space). Equality-preferred eliminates
    // that ambiguity while preserving subset-fallback for keys that
    // legitimately lack an exact match (e.g., lookup of a non-existent
    // key — should land on the closest leaf so the leaf-level findEntry
    // returns "not found" cleanly).
    // With two children the scalar comparisons need only the existing partials array.
    if (numChildren == 2) {
      final int left = partialKeys[0];
      if (left == densePartialKey) {
        return 0;
      }
      final int right = partialKeys[1];
      if ((densePartialKey & right) == right) {
        return 1;
      }
      return (densePartialKey & left) == left
          ? 0
          : NOT_FOUND;
    }
    if (sparsePartialKeys != null) {
      int matchMask = sparsePartialKeys.search(densePartialKey);
      if (matchMask == 0)
        return NOT_FOUND;
      // Equality implies subset. Visit candidates from the lowest index up. The last is
      // the highest subset and wins whether or not it is an exact match.
      while (true) {
        final int index = Integer.numberOfTrailingZeros(matchMask);
        matchMask &= matchMask - 1;
        if (matchMask == 0 || partialKeys[index] == densePartialKey) {
          return index;
        }
      }
    }
    int exact = NOT_FOUND;
    int best = NOT_FOUND;
    for (int i = 0; i < numChildren; i++) {
      int sparseKey = partialKeys[i];
      if (sparseKey == densePartialKey) {
        exact = i;
        break;
      }
      if ((densePartialKey & sparseKey) == sparseKey)
        best = i;
    }
    return exact >= 0
        ? exact
        : best;
  }

  /**
   * Compute partial key using MultiMask layout.
   *
   * <p>
   * Dispatches to SIMD path (vpshufb gather) when extraction positions span ≤32 key bytes and the
   * processor has 256-bit vectors, otherwise falls back to scalar. The SIMD path uses
   * {@code ByteVector.rearrange()} which compiles to vpshufb on x86 AVX2 — a single-cycle byte
   * shuffle instruction.
   * </p>
   *
   * <p>
   * Matches C++ reference: MultiMaskPartialKeyMapping::extractMask() = mapInput() +
   * extractMaskForMappedInput().
   * </p>
   */
  private int computeMultiMaskPartialKey(final byte[] key, final int keyLen) {
    if (gatherFitsInVector) {
      return computeMultiMaskPartialKeySIMD(key, keyLen);
    }
    return computeMultiMaskPartialKeyScalar(key, keyLen);
  }

  /**
   * SIMD-accelerated MultiMask partial key extraction using vpshufb gather.
   *
   * <p>
   * Algorithm:
   * <ol>
   * <li>Load key bytes from [gatherLoadOffset .. gatherLoadOffset+31] into a ByteVector</li>
   * <li>Rearrange using pre-computed gatherShuffle (vpshufb) — gathered bytes now in lanes
   * 0..N-1</li>
   * <li>Assemble each 8-lane chunk into a big-endian long (lane extraction, no reinterpret) and apply
   * the bounded bit extraction in {@link #extract(long, long)} with the extraction mask</li>
   * <li>Concatenate PEXT results by bit-shifting</li>
   * </ol>
   * </p>
   */
  private int computeMultiMaskPartialKeySIMD(final byte[] key, final int keyLen) {
    final int vectorLen = BYTE_SPECIES.length();
    final int loadOffset = this.gatherLoadOffset;

    // Load key bytes into vector. If key is shorter than the load window, pad with zeros.
    final ByteVector keyVec;
    if (loadOffset + vectorLen <= keyLen) {
      // Fast path: entire load window fits in key
      keyVec = ByteVector.fromArray(BYTE_SPECIES, key, loadOffset);
    } else {
      // Key is shorter than load window — copy available bytes into the per-thread padded
      // scratch and zero-pad the rest. Steady-state zero-alloc: the scratch is allocated once
      // per worker thread and re-used across calls. Touch only the bytes we're not going to
      // overwrite from the key (`available .. vectorLen`) so the prefix is filled fresh.
      final byte[] padded = SIMD_PADDED_SCRATCH.get();
      final int available = Math.max(0, keyLen - loadOffset);
      if (available > 0) {
        System.arraycopy(key, loadOffset, padded, 0, available);
      }
      if (available < vectorLen) {
        Arrays.fill(padded, available, vectorLen, (byte) 0);
      }
      keyVec = ByteVector.fromArray(BYTE_SPECIES, padded, 0);
    }

    // vpshufb: gather extraction bytes into contiguous lanes — lane i holds extraction byte i.
    final ByteVector gathered = keyVec.rearrange(gatherShuffle);

    // Chunk w is gathered lanes [8w, 8w + 8) assembled big-endian: extraction byte 0 lands in bits
    // 56..63, exactly what reinterpretAsLongs() + Long.reverseBytes() produced. Lane extraction is
    // intrinsified and its fallback reads the vector's own array; the reinterpret's fallback wraps a
    // fresh byte[] in a heap MemorySegment and goes through the segment VarHandles, whose receiver
    // profile is process-wide — every cold descent would teach the JIT that segment accesses can be
    // heap-backed (see PageLayout#getBitmapWord(byte[], int)). No scratch array and no thread-local:
    // a ThreadLocal.get per descent is not cheaper than eight lane extractions, and every
    // thread-local constructed shifts the hash-slot layout of every later one.

    // Apply PEXT per chunk; BE concatenate (chunk 0 in HIGH bits of result).
    final int numChunks = extractionMasks.length;
    int totalBits = 0;
    for (final long m : extractionMasks) {
      totalBits += Long.bitCount(m);
    }
    int result = 0;
    int shift = totalBits;
    for (int w = 0; w < numChunks; w++) {
      final long gatheredWord = chunkWordBigEndian(gathered, w << 3);
      final int extracted = extract(gatheredWord, extractionMasks[w]);
      shift -= Long.bitCount(extractionMasks[w]);
      result |= extracted << shift;
    }
    return result;
  }

  /**
   * Eight gathered lanes from {@code firstLane} as one big-endian word (lane {@code firstLane} on
   * top).
   */
  private static long chunkWordBigEndian(final ByteVector gathered, final int firstLane) {
    return ((gathered.lane(firstLane) & 0xFFL) << 56) | ((gathered.lane(firstLane + 1) & 0xFFL) << 48)
        | ((gathered.lane(firstLane + 2) & 0xFFL) << 40) | ((gathered.lane(firstLane + 3) & 0xFFL) << 32)
        | ((gathered.lane(firstLane + 4) & 0xFFL) << 24) | ((gathered.lane(firstLane + 5) & 0xFFL) << 16)
        | ((gathered.lane(firstLane + 6) & 0xFFL) << 8) | (gathered.lane(firstLane + 7) & 0xFFL);
  }

  /**
   * Scalar fallback for MultiMask partial key extraction. BE within each chunk and BE concatenation
   * across chunks: extraction byte 0 lands at the MSB of the result.
   *
   * <p>
   * Zero-allocation: builds each 8-byte chunk word as a local {@code long}, applies the per-chunk
   * PEXT, and folds the result inline — no intermediate {@code long[]} scratch array. Equivalent to
   * the previous two-pass implementation (gather all chunk words into a heap array, then
   * PEXT-compress each); since {@code chunkIdx = i/8} is monotonic across the gather loop, the
   * rebuild can stream chunk-by-chunk without losing intermediate state.
   * </p>
   */
  private int computeMultiMaskPartialKeyScalar(final byte[] key, final int keyLen) {
    final int numChunks = extractionMasks.length;
    int totalBits = 0;
    for (final long m : extractionMasks) {
      totalBits += Long.bitCount(m);
    }

    final int base = extractionBase();
    int result = 0;
    int shift = totalBits;
    for (int chunkIdx = 0; chunkIdx < numChunks; chunkIdx++) {
      final int chunkStart = chunkIdx * 8;
      final int chunkEnd = Math.min(chunkStart + 8, numExtractionBytes);
      // Build this chunk's 8-byte BE word: extractionPositions[chunkStart..chunkEnd) →
      // long-byte position (7 - localIdx) within the word.
      long chunkWord = 0L;
      for (int i = chunkStart; i < chunkEnd; i++) {
        final int keyBytePos = base + (extractionPositions[i] & 0xFF);
        final int keyByte = keyBytePos < keyLen
            ? (key[keyBytePos] & 0xFF)
            : 0;
        final int byteOffsetInChunk = i - chunkStart;
        chunkWord |= ((long) keyByte) << ((7 - byteOffsetInChunk) * 8);
      }
      final long maskW = extractionMasks[chunkIdx];
      final int extracted = extract(chunkWord, maskW);
      shift -= Long.bitCount(maskW);
      result |= extracted << shift;
    }
    return result;
  }

  /**
   * Extract up to 8 bytes from {@code key} starting at {@code pos} into a 64-bit big-endian word.
   * Byte at {@code pos} maps to bits 56-63 (the long's MSB byte), {@code pos+1} → bits 48-55, ...,
   * {@code pos+7} → bits 0-7.
   *
   * <p>
   * Within each byte, the byte's MSB lands on its slot's bit-7 (highest of slot) and the byte's LSB
   * on its slot's bit-0. Combined: an absolute MSB-first bit position {@code B = i*8 + b} (within the
   * 8-byte window) maps to long bit {@code 63 - B}.
   * </p>
   *
   * <p>
   * <b>Why BE:</b> after {@code Long.compress(keyWord_BE, bitMask_BE)} the partial-key's MSB holds
   * the value of the most-significant disc bit in the key — so integer-comparing partial-keys yields
   * lex order on the disc-bit subset. This is what makes path-stack forward walks lex-monotonic
   * across siblings (Binna §4.2).
   * </p>
   */
  static long getKeyWordAt(final byte[] key, final int pos, final int keyLen) {
    // HFT: the whole-window case — every descent level of a key long enough to reach it — is one
    // unaligned load plus a byte swap. The per-byte assembly below is only for the tail, where the
    // window runs past the end of the key and the missing bytes must read as 0x00. Measured
    // neutral on the profiled CAS index, same as the match-mask probe in findChildByPartialKey: the
    // descent's cost is not in assembling this word.
    if (pos >= 0 && pos + Long.BYTES <= keyLen) {
      return (long) BYTE_ARRAY_LONG_BE.get(key, pos);
    }
    if (keyLen - pos == Integer.BYTES) {
      return (long) (int) BYTE_ARRAY_INT_BE.get(key, pos) << Integer.SIZE;
    }
    long result = 0;
    int end = Math.min(pos + 8, keyLen);
    for (int i = pos; i < end; i++) {
      result |= ((long) (key[i] & 0xFF)) << ((7 - (i - pos)) * 8);
    }
    return result;
  }

  /**
   * Get child reference at index.
   *
   * @param index the child index
   * @return the page reference
   */
  public PageReference getChildReference(int index) {
    Objects.checkIndex(index, numChildren);
    return childReferences[index];
  }

  /**
   * Set child reference at index.
   *
   * @param index the child index
   * @param ref the page reference
   */
  public void setChildReference(int index, PageReference ref) {
    Objects.checkIndex(index, numChildren);
    childReferences[index] = ref;
    markNormalizationNeeded();
    // UNCONDITIONAL volatile store, deliberately not guarded by a `!= null` pre-check. The guard
    // would be a check-then-act on a field a concurrent reader publishes: a reader inside
    // cacheChildFirstKey can observe null, this writer can then observe null and skip the clear,
    // and the reader's subsequent store installs a memo holding the PRE-rewrite extremum that
    // nothing will ever invalidate — after which a lower-bound sibling probe can use stale range
    // metadata and skip a subtree that holds in-range keys. The store also supplies the release edge
    // that publishes
    // the plain childReferences[] write above.
    childFirstKeyCache = null;
  }

  /**
   * Lazily memoized subtree extrema for bound probes. The first numChildren slots store minima, the
   * remaining numChildren slots store maxima. The keys are immutable in read-only sessions. PURELY an
   * in-memory memo of derivable data — never serialized, never consulted by writers (a write
   * transaction can re-point a child {@link PageReference}'s page without touching this node, which
   * no parent-local invalidation can observe; the trie reader therefore only reads/fills this when
   * its storage engine is a read-only snapshot, where everything below a committed reference is
   * immutable — swizzling and eviction reload the same revision's content). {@code volatile} +
   * {@link AtomicReferenceArray} so concurrent readers sharing this committed page object publish
   * cached keys safely; racing initializers are idempotent. The in-place mutators
   * ({@link #setChildReference}, {@link #sortChildrenByFirstKey}) clear it defensively.
   */
  private volatile @Nullable AtomicReferenceArray<byte[]> childFirstKeyCache;

  /**
   * The memoized first key of child {@code index}'s subtree, or {@code null} when not cached. Only
   * meaningful for read-only usage — see {@link #childFirstKeyCache}.
   */
  public byte @Nullable [] cachedChildFirstKey(final int index) {
    final AtomicReferenceArray<byte[]> cache = childFirstKeyCache;
    return cache == null
        ? null
        : cache.get(index);
  }

  /**
   * Memoize child {@code index}'s subtree first key. Only read-only sessions may call this — see
   * {@link #childFirstKeyCache}.
   */
  public void cacheChildFirstKey(final int index, final byte[] firstKey) {
    cacheChildKey(index, firstKey);
  }

  /** Validated maximum of a read-only subtree, if a floor descent has seen its right edge. */
  public byte @Nullable [] cachedChildLastKey(final int index) {
    final AtomicReferenceArray<byte[]> cache = childFirstKeyCache;
    return cache == null
        ? null
        : cache.get(numChildren + index);
  }

  /** The maximum shares the minimum's lifetime, publication rules and invalidation. */
  public void cacheChildLastKey(final int index, final byte[] lastKey) {
    cacheChildKey(numChildren + index, lastKey);
  }

  private void cacheChildKey(final int slot, final byte[] key) {
    AtomicReferenceArray<byte[]> cache = childFirstKeyCache;
    if (cache == null) {
      cache = new AtomicReferenceArray<>(2 * numChildren);
      childFirstKeyCache = cache;
    }
    cache.set(slot, key);
  }

  /**
   * Sort children and their partial keys together so that firstKeys are monotonically non-decreasing.
   * PEXT routing matches by partial VALUE, not position, so reordering children+partials is safe as
   * long as the two arrays stay paired.
   *
   * @param firstKeys the firstKey bytes for each child (same length as numChildren)
   */
  public void sortChildrenByFirstKey(final byte[][] firstKeys) {
    if (partialKeys == null || numChildren < 2)
      return;
    childFirstKeyCache = null; // slot order changes — drop memoized extrema
    for (int i = 1; i < numChildren; i++) {
      final byte[] keyI = firstKeys[i];
      final int partI = partialKeys[i];
      final PageReference refI = childReferences[i];
      int j = i - 1;
      while (j >= 0 && compareUnsigned(firstKeys[j], keyI) > 0) {
        firstKeys[j + 1] = firstKeys[j];
        partialKeys[j + 1] = partialKeys[j];
        childReferences[j + 1] = childReferences[j];
        j--;
      }
      firstKeys[j + 1] = keyI;
      partialKeys[j + 1] = partI;
      childReferences[j + 1] = refI;
    }
    sparsePartialKeys = createSparsePartialKeys(partialKeys, numChildren, getPartialKeyWidth());
  }

  private static int compareUnsigned(final byte[] a, final byte[] b) {
    if (a == null && b == null)
      return 0;
    if (a == null)
      return -1;
    if (b == null)
      return 1;
    final int len = Math.min(a.length, b.length);
    for (int i = 0; i < len; i++) {
      final int diff = (a[i] & 0xFF) - (b[i] & 0xFF);
      if (diff != 0)
        return diff;
    }
    return a.length - b.length;
  }

  /**
   * Get number of children.
   *
   * @return number of children
   */
  public int getNumChildren() {
    return numChildren;
  }

  /**
   * Get node type.
   *
   * @return the node type
   */
  public NodeType getNodeType() {
    return nodeType;
  }

  /**
   * Get layout type.
   *
   * @return the layout type
   */
  public LayoutType getLayoutType() {
    return layoutType;
  }

  /**
   * Get page key.
   *
   * @return the page key
   */
  public long getPageKey() {
    return pageKey;
  }

  /**
   * Get revision.
   *
   * @return the revision
   */
  public int getRevision() {
    return revision;
  }

  /**
   * Get height (distance from leaves).
   *
   * @return the height
   */
  public int getHeight() {
    return height;
  }

  /** Constant-time guard: a leaf-level block cannot contain a foldable compound child. */
  public boolean needsNormalization() {
    return height > 1 && normalizationPending;
  }

  /** Mark this transaction-owned spine after structural publication, even without height growth. */
  public void markNormalizationNeeded() {
    normalizationPending = true;
  }

  /** No structural opportunity remains until a later writer mutation; never serialized. */
  public void markNormalized() {
    normalizationPending = false;
  }

  /**
   * Maintain exact structural height on an exclusively transaction-owned copy. Callers must never
   * modify a committed/cache-shared page; routing fields and leaf contents are unchanged.
   */
  public void setHeightForWrite(final int height) {
    if (height < 1 || height > 255) {
      throw new IllegalArgumentException("HOT indirect height must fit the nonzero u8 wire field");
    }
    if (this.height != height) {
      markNormalizationNeeded();
      this.height = height;
    }
  }

  /**
   * Get initial byte position for discriminative bit extraction.
   *
   * @return the initial byte position
   */
  public int getInitialBytePos() {
    return initialBytePos;
  }

  /**
   * Get the 64-bit discriminative bit mask.
   *
   * @return the bit mask
   */
  public long getBitMask() {
    return bitMask;
  }

  /**
   * Get the most significant discriminative bit index (absolute, MSB-first convention). Matches C++
   * reference: PartialKeyMappingBase::mMostSignificantDiscriminativeBitIndex.
   *
   * @return the most significant bit index
   */
  public short getMostSignificantBitIndex() {
    return mostSignificantBitIndex;
  }

  /**
   * Test whether {@code beta} (an absolute, MSB-first key-bit position) is one of this node's
   * discriminative bits, without materializing the disc-bit array. Zero-allocation: reads the mask
   * layout directly. For SINGLE_MASK, a constant-time bit test on the 64-bit window; for MULTI_MASK,
   * a scan of the extraction bytes (small, bounded by the node's disc-bit count).
   *
   * @param beta absolute bit position (MSB-first)
   * @return {@code true} iff {@code beta} is a discriminative bit of this node
   */
  public boolean isDiscriminativeBit(final int beta) {
    if (layoutType != LayoutType.MULTI_MASK) {
      final int rel = beta - initialBytePos * 8;
      if (rel < 0 || rel >= 64) {
        return false;
      }
      return (bitMask & (1L << (63 - rel))) != 0;
    }
    final byte[] positions = extractionPositions;
    final long[] masks = extractionMasks;
    if (positions == null || masks == null) {
      return false;
    }
    final int numExtractionBytes = getNumExtractionBytes();
    final int targetByte = (beta >> 3) - extractionBase();
    final int b = beta & 7;
    for (int o = 0; o < numExtractionBytes; o++) {
      if ((positions[o] & 0xFF) == targetByte) {
        final int byteMask = (int) ((masks[o / 8] >>> ((7 - o % 8) * 8)) & 0xFFL);
        return (byteMask & (1 << (7 - b))) != 0;
      }
    }
    return false;
  }

  /**
   * Get partial key at index.
   *
   * @param index the index
   * @return the partial key value
   */
  public int getPartialKey(int index) {
    if (partialKeys == null || index < 0 || index >= partialKeys.length) {
      return 0;
    }
    return partialKeys[index];
  }

  /**
   * Get the partial keys array.
   *
   * @return a copy of the partial keys array, or empty array if null
   */
  public int[] getPartialKeys() {
    if (partialKeys == null) {
      return new int[numChildren];
    }
    return partialKeys.clone();
  }

  /**
   * Internal read-only view of the partial-key array — no defensive copy. Hot-path callers that only
   * read the partials (e.g. the incremental-insert branch logic) use this to avoid the per-call
   * {@code clone()} of {@link #getPartialKeys()}. Callers MUST NOT mutate the returned array. May be
   * {@code null} for a not-yet-populated node (the routing nodes that use this always have it set).
   *
   * @return the backing partial-key array (do not mutate); a fresh zero-filled array of size
   *         {@code numChildren} when not yet populated (matching {@link #getPartialKeys()})
   */
  public int[] getPartialKeysRef() {
    return partialKeys != null
        ? partialKeys
        : new int[numChildren];
  }

  /**
   * Trusted serializer bridge that preserves the zero-filled null fallback without materialising an
   * {@code int[]} or exposing the mutable backing array.
   */
  public void writePartialKeys(final BytesOut<?> sink) {
    Objects.requireNonNull(sink);
    final int width = determinePartialKeyWidthFromBitCount(getTotalDiscBits());
    if (partialKeys == null) {
      sink.write(ZERO_PARTIAL_KEYS, 0, Math.multiplyExact(numChildren, width));
      return;
    }
    if (partialKeys.length != numChildren) {
      throw new IllegalStateException(
          "HOT indirect partial-key count " + partialKeys.length + " does not match child count " + numChildren);
    }

    switch (width) {
      case Byte.BYTES -> {
        for (int index = 0; index < numChildren; index++) {
          sink.writeByte((byte) partialKeys[index]);
        }
      }
      case Short.BYTES -> {
        for (int index = 0; index < numChildren; index++) {
          sink.writeShort((short) partialKeys[index]);
        }
      }
      case Integer.BYTES -> {
        for (int index = 0; index < numChildren; index++) {
          sink.writeInt(partialKeys[index]);
        }
      }
      default -> throw new IllegalStateException("Unsupported HOT indirect partial-key width: " + width);
    }
  }

  /**
   * The absolute discriminative-bit positions of this node, in ascending (most-significant-first)
   * order — i.e. {@code initialBytePos*8 + bitInByte} for each set mask bit (SINGLE_MASK) or the
   * gathered extraction bits (MULTI_MASK). Lazily computed and cached: the mask is immutable per
   * instance, so the result is stable and shared read-only (callers MUST NOT mutate it).
   *
   * @return the discriminative-bit positions (do not mutate)
   */
  public int[] getDiscriminativeBits() {
    int[] cached = cachedDiscBits;
    if (cached == null) {
      cached = computeDiscriminativeBits();
      cachedDiscBits = cached;
    }
    return cached;
  }

  private int[] computeDiscriminativeBits() {
    final int[] bits = new int[getTotalDiscBits()];
    copyDiscriminativeBits(bits);
    return bits;
  }

  /** Copy mask positions into caller-owned scratch without populating the allocating lazy cache. */
  public int copyDiscriminativeBits(final int[] bits) {
    final int count = getTotalDiscBits();
    Objects.checkFromIndexSize(0, count, bits.length);
    int idx = 0;
    if (layoutType == LayoutType.MULTI_MASK) {
      final int base = extractionBase();
      for (int o = 0; o < numExtractionBytes; o++) {
        final int bytePos = base + (extractionPositions[o] & 0xFF);
        final int byteMask = (int) ((extractionMasks[o / 8] >>> ((7 - o % 8) * 8)) & 0xFFL);
        for (int b = 0; b < 8; b++) {
          if ((byteMask & (1 << (7 - b))) != 0) {
            bits[idx++] = bytePos * 8 + b;
          }
        }
      }
    } else {
      for (int longBit = 63; longBit >= 0; longBit--) {
        if ((bitMask & (1L << longBit)) != 0) {
          bits[idx++] = initialBytePos * 8 + (63 - longBit);
        }
      }
    }
    return count;
  }

  /**
   * Key byte from which the extraction positions count: the one of the leading discriminative bit.
   */
  private int extractionBase() {
    return mostSignificantBitIndex >>> 3;
  }

  /**
   * Key byte that extraction byte {@code index} of a MultiMask node is gathered from.
   *
   * @param index extraction byte, below {@link #getNumExtractionBytes()}
   * @return the absolute position in the key
   */
  public int getExtractionBytePosition(final int index) {
    return extractionBase() + (extractionPositions[index] & 0xFF);
  }

  /**
   * Get extraction byte positions for MultiMask layout, as stored: distances from the byte of
   * {@link #getMostSignificantBitIndex()}. {@link #getExtractionBytePosition} gives a key byte.
   *
   * @return copy of extraction positions, or null if not MultiMask
   */
  public byte @Nullable [] getExtractionPositions() {
    return extractionPositions != null
        ? extractionPositions.clone()
        : null;
  }

  /** Write extraction positions directly without returning a defensive clone. */
  public void writeExtractionPositions(final BytesOut<?> sink) {
    Objects.requireNonNull(sink);
    if (extractionPositions == null) {
      if (numExtractionBytes != 0) {
        throw new IllegalStateException(
            "HOT indirect has " + numExtractionBytes + " extraction bytes but no positions");
      }
      return;
    }
    if (extractionPositions.length != numExtractionBytes) {
      throw new IllegalStateException("HOT indirect extraction-position count " + extractionPositions.length
          + " does not match wire count " + numExtractionBytes);
    }
    sink.write(extractionPositions, 0, numExtractionBytes);
  }

  /**
   * Get extraction masks for MultiMask layout.
   *
   * @return copy of extraction masks, or null if not MultiMask
   */
  public long @Nullable [] getExtractionMasks() {
    return extractionMasks != null
        ? extractionMasks.clone()
        : null;
  }

  /** Write extraction-mask words directly without returning a defensive clone. */
  public void writeExtractionMasks(final BytesOut<?> sink) {
    Objects.requireNonNull(sink);
    final int expectedMaskCount = (numExtractionBytes + Long.BYTES - 1) / Long.BYTES;
    if (extractionMasks == null) {
      if (expectedMaskCount != 0) {
        throw new IllegalStateException(
            "HOT indirect requires " + expectedMaskCount + " extraction masks but has none");
      }
      return;
    }
    if (extractionMasks.length != expectedMaskCount) {
      throw new IllegalStateException("HOT indirect extraction-mask count " + extractionMasks.length
          + " does not match wire count " + expectedMaskCount);
    }
    for (int index = 0; index < expectedMaskCount; index++) {
      sink.writeLong(extractionMasks[index]);
    }
  }

  /**
   * Get number of extraction bytes for MultiMask layout.
   *
   * @return number of extraction bytes
   */
  public int getNumExtractionBytes() {
    return numExtractionBytes;
  }

  /**
   * Get total number of discriminative bits, regardless of layout type.
   *
   * @return total discriminative bits
   */
  public int getTotalDiscBits() {
    if (layoutType == LayoutType.MULTI_MASK && extractionMasks != null) {
      int total = 0;
      for (final long mask : extractionMasks) {
        total += Long.bitCount(mask);
      }
      return total;
    }
    return Long.bitCount(bitMask);
  }

  /**
   * Create a copy with a new page key.
   *
   * @param newPageKey the new page key
   * @param newRevision the new revision
   * @return the copy with new page key
   */
  public HOTIndirectPage copyWithNewPageKey(long newPageKey, int newRevision) {
    return new HOTIndirectPage(newPageKey, newRevision, this);
  }

  /**
   * Create a copy of this node with one child reference updated.
   * 
   * <p>
   * This is used when a child splits and the parent needs to point to the new subtree (BiNode)
   * containing the split children.
   * </p>
   * 
   * @param childIndex the index of the child to update
   * @param newChildRef the new child reference
   * @param newRevision the new revision number
   * @return a new HOTIndirectPage with the updated child
   */
  public HOTIndirectPage withUpdatedChild(int childIndex, PageReference newChildRef, int newRevision) {
    if (childIndex < 0 || childIndex >= numChildren) {
      throw new IllegalArgumentException("Invalid child index: " + childIndex + ", numChildren: " + numChildren);
    }

    // Create a copy with same page key but new revision
    HOTIndirectPage copy = copyWithNewPageKey(this.pageKey, newRevision);

    // Update the specified child reference
    copy.childReferences[childIndex] = newChildRef;
    copy.markNormalizationNeeded();
    return copy;
  }

  /**
   * Create a new SpanNode with explicit height.
   *
   * @param pageKey the page key
   * @param revision the revision
   * @param initialBytePos initial byte position for SINGLE_MASK
   * @param bitMask the 64-bit mask for extracting discriminative bits
   * @param partialKeys array of partial keys (extracted bits for each child)
   * @param children array of child references
   * @param height the height of this node
   * @return new SpanNode
   */
  public static HOTIndirectPage createSpanNode(long pageKey, int revision, int initialBytePos, long bitMask,
      int[] partialKeys, PageReference[] children, int height) {
    if (children.length < 2 || children.length > 16) {
      throw new IllegalArgumentException("SpanNode must have 2-16 children");
    }
    HOTIndirectPage page = new HOTIndirectPage(pageKey, revision, height, NodeType.SPAN_NODE, children.length);
    page.layoutType = LayoutType.SINGLE_MASK;
    page.initialBytePos = initialBytePos;
    page.bitMask = bitMask;
    page.mostSignificantBitIndex = computeMostSignificantBitIndex(initialBytePos, bitMask);
    page.partialKeys = partialKeys.clone();
    page.sparsePartialKeys = createSparsePartialKeys(partialKeys, children.length, determinePartialKeyWidth(bitMask));
    System.arraycopy(children, 0, page.childReferences, 0, children.length);
    return page;
  }

  /**
   * Create a new MultiNode with explicit height.
   *
   * @param pageKey the page key
   * @param revision the revision
   * @param initialBytePos initial byte position
   * @param bitMask the 64-bit mask for extracting discriminative bits
   * @param partialKeys array of partial keys
   * @param children array of child references
   * @param height the height of this node
   * @return new MultiNode
   */
  public static HOTIndirectPage createMultiNode(long pageKey, int revision, int initialBytePos, long bitMask,
      int[] partialKeys, PageReference[] children, int height) {
    if (children.length < 2 || children.length > 32) {
      throw new IllegalArgumentException("MultiNode must have 2-32 children, got: " + children.length);
    }
    HOTIndirectPage page = new HOTIndirectPage(pageKey, revision, height, NodeType.MULTI_NODE, children.length);
    page.layoutType = LayoutType.SINGLE_MASK;
    page.initialBytePos = initialBytePos;
    page.bitMask = bitMask;
    page.mostSignificantBitIndex = computeMostSignificantBitIndex(initialBytePos, bitMask);
    page.partialKeys = partialKeys.clone();
    page.sparsePartialKeys = createSparsePartialKeys(partialKeys, children.length, determinePartialKeyWidth(bitMask));
    System.arraycopy(children, 0, page.childReferences, 0, children.length);
    return page;
  }

  /**
   * Assemble one accepted commit fold from sorted primitive scratch. Only the page and its owned
   * routing storage are allocated; no borrowed arrays escape. The caller supplies reusable shuffle
   * construction scratch, so even a MultiMask needs no boxed map or temporary extraction arrays.
   */
  // Sonar S3776: on the path of every read or commit of this structure and kept as one compiled unit.
  // Splitting it changes what the compiler inlines there.
  @SuppressWarnings("java:S3776")
  public static HOTIndirectPage createFoldedNode(final long pageKey, final int revision, final int height,
      final int[] bits, final int bitCount, final int[] partials, final PageReference[] children, final int count,
      final int[] shuffleScratch) {
    if (bitCount < 1 || bitCount > Integer.SIZE || count < 2 || count > MAX_NODE_ENTRIES || height < 1
        || height > 255) {
      throw new IllegalArgumentException("Invalid HOT folded page dimensions");
    }
    Objects.checkFromIndexSize(0, bitCount, bits.length);
    Objects.checkFromIndexSize(0, count, partials.length);
    Objects.checkFromIndexSize(0, count, children.length);
    Objects.checkFromIndexSize(0, BYTE_SPECIES.length(), shuffleScratch.length);
    int previous = -1;
    int extractionCount = 0;
    for (int i = 0; i < bitCount; i++) {
      if (bits[i] <= previous) {
        throw new IllegalArgumentException("Folded discriminators must be nonnegative and strictly ordered");
      }
      if ((bits[i] >>> 3) != (previous >>> 3)) {
        extractionCount++;
      }
      previous = bits[i];
    }
    final int firstByte = bits[0] >>> 3;
    final int lastByte = bits[bitCount - 1] >>> 3;
    final boolean multiMask = lastByte - firstByte >= Long.BYTES;
    if (!canNameDiscriminativeBytes(firstByte, lastByte)) {
      throw new IllegalArgumentException("Folded MultiMask byte distances exceed u8");
    }
    final byte[] positions;
    final long[] masks;
    long singleMask = 0;
    if (multiMask) {
      positions = new byte[extractionCount];
      masks = new long[(extractionCount + 7) / 8];
      int extraction = -1;
      int previousByte = -1;
      for (int i = 0; i < bitCount; i++) {
        final int bytePos = bits[i] >>> 3;
        if (bytePos != previousByte) {
          positions[++extraction] = (byte) (bytePos - firstByte);
          previousByte = bytePos;
        }
        masks[extraction / 8] |= (long) (1 << (7 - (bits[i] & 7))) << ((7 - extraction % 8) * 8);
      }
    } else {
      positions = null;
      masks = null;
      for (int i = 0; i < bitCount; i++) {
        singleMask |= 1L << (63 - (bits[i] - firstByte * 8));
      }
    }
    final NodeType type = count <= 16
        ? NodeType.SPAN_NODE
        : NodeType.MULTI_NODE;
    final HOTIndirectPage page = new HOTIndirectPage(pageKey, revision, height, type, count, positions, multiMask
        ? extractionCount
        : 0, (short) bits[0], shuffleScratch);
    page.layoutType = multiMask
        ? LayoutType.MULTI_MASK
        : LayoutType.SINGLE_MASK;
    page.initialBytePos = firstByte;
    page.bitMask = singleMask;
    page.extractionMasks = masks;
    page.partialKeys = Arrays.copyOf(partials, count);
    page.sparsePartialKeys =
        createSparsePartialKeys(page.partialKeys, count, determinePartialKeyWidthFromBitCount(bitCount));
    System.arraycopy(children, 0, page.childReferences, 0, count);
    return page;
  }

  // ===== MultiMask factory methods (C++ reference: MultiMaskPartialKeyMapping) =====

  /**
   * Create a SpanNode with MultiMask layout (discriminative bits span >8 bytes).
   *
   * @param pageKey the page key
   * @param revision the revision
   * @param extractionPositions key bytes to gather, one per extraction byte, each as its distance
   *        from the byte of {@code mostSignificantBitIndex}
   * @param extractionMasks PEXT masks per 8-byte chunk (packed BE)
   * @param numExtractionBytes number of extraction bytes used
   * @param partialKeys array of partial keys
   * @param children array of child references
   * @param height the height of this node
   * @param mostSignificantBitIndex the MSB index (smallest absolute disc bit position)
   * @return new SpanNode with MultiMask layout
   */
  public static HOTIndirectPage createSpanNodeMultiMask(long pageKey, int revision, byte[] extractionPositions,
      long[] extractionMasks, int numExtractionBytes, int[] partialKeys, PageReference[] children, int height,
      short mostSignificantBitIndex) {
    if (children.length < 2 || children.length > 16) {
      throw new IllegalArgumentException("SpanNode must have 2-16 children");
    }
    HOTIndirectPage page = new HOTIndirectPage(pageKey, revision, height, NodeType.SPAN_NODE, children.length,
        extractionPositions.clone(), numExtractionBytes, mostSignificantBitIndex);
    page.layoutType = LayoutType.MULTI_MASK;
    page.extractionMasks = extractionMasks.clone();
    page.partialKeys = partialKeys.clone();
    int totalDiscBits = 0;
    for (final long mask : extractionMasks) {
      totalDiscBits += Long.bitCount(mask);
    }
    page.sparsePartialKeys =
        createSparsePartialKeys(partialKeys, children.length, determinePartialKeyWidthFromBitCount(totalDiscBits));
    System.arraycopy(children, 0, page.childReferences, 0, children.length);
    return page;
  }

  /**
   * Create a MultiNode with MultiMask layout (discriminative bits span >8 bytes).
   *
   * @param pageKey the page key
   * @param revision the revision
   * @param extractionPositions key bytes to gather, one per extraction byte, each as its distance
   *        from the byte of {@code mostSignificantBitIndex}
   * @param extractionMasks PEXT masks per 8-byte chunk (packed BE)
   * @param numExtractionBytes number of extraction bytes used
   * @param partialKeys array of partial keys
   * @param children array of child references
   * @param height the height of this node
   * @param mostSignificantBitIndex the MSB index
   * @return new MultiNode with MultiMask layout
   */
  public static HOTIndirectPage createMultiNodeMultiMask(long pageKey, int revision, byte[] extractionPositions,
      long[] extractionMasks, int numExtractionBytes, int[] partialKeys, PageReference[] children, int height,
      short mostSignificantBitIndex) {
    if (children.length < 2 || children.length > 32) {
      throw new IllegalArgumentException("MultiNode must have 2-32 children, got: " + children.length);
    }
    HOTIndirectPage page = new HOTIndirectPage(pageKey, revision, height, NodeType.MULTI_NODE, children.length,
        extractionPositions.clone(), numExtractionBytes, mostSignificantBitIndex);
    page.layoutType = LayoutType.MULTI_MASK;
    page.extractionMasks = extractionMasks.clone();
    page.partialKeys = partialKeys.clone();
    int totalDiscBits = 0;
    for (final long mask : extractionMasks) {
      totalDiscBits += Long.bitCount(mask);
    }
    page.sparsePartialKeys =
        createSparsePartialKeys(partialKeys, children.length, determinePartialKeyWidthFromBitCount(totalDiscBits));
    System.arraycopy(children, 0, page.childReferences, 0, children.length);
    return page;
  }

  // ===== Page interface implementation =====

  @Override
  public List<PageReference> getReferences() {
    List<PageReference> refs = new ArrayList<>(numChildren);
    for (int i = 0; i < numChildren; i++) {
      if (childReferences[i] != null) {
        refs.add(childReferences[i]);
      }
    }
    return refs;
  }

  @Override
  public int getReferencesCount() {
    // Bounds-check callers only need the count; matches getReferences().size() (non-null entries)
    // without allocating an ArrayList. childReferences.length == numChildren and entries are
    // typically all non-null, but loop to stay equivalent under edge cases.
    int count = 0;
    for (int i = 0; i < numChildren; i++) {
      if (childReferences[i] != null) {
        count++;
      }
    }
    return count;
  }

  @Override
  public PageReference getOrCreateReference(int offset) {
    if (offset < 0 || offset >= numChildren) {
      return null;
    }
    if (childReferences[offset] == null) {
      childReferences[offset] = new PageReference();
      childFirstKeyCache = null; // a slot gained a subtree — drop memoized extrema
    }
    return childReferences[offset];
  }

  @Override
  public boolean setOrCreateReference(int offset, PageReference pageReference) {
    if (offset < 0 || offset >= childReferences.length) {
      return true; // Page full
    }
    childReferences[offset] = pageReference;
    // UNCONDITIONAL volatile store, deliberately not guarded by a `!= null` pre-check. The guard
    // would be a check-then-act on a field a concurrent reader publishes: a reader inside
    // cacheChildFirstKey can observe null, this writer can then observe null and skip the clear,
    // and the reader's subsequent store installs a memo holding the PRE-rewrite extremum that
    // nothing will ever invalidate — after which a lower-bound sibling probe can use stale range
    // metadata and skip a subtree that holds in-range keys. The store also supplies the release edge
    // that publishes
    // the plain childReferences[] write above.
    childFirstKeyCache = null;
    return false;
  }

  @Override
  public void commit(StorageEngineWriter storageEngineWriter) {
    for (int i = 0; i < numChildren; i++) {
      PageReference ref = childReferences[i];
      if (ref != null && ref.getLogKey() != Constants.NULL_ID_INT) {
        storageEngineWriter.commit(ref);
      }
    }
  }

  @Override
  public String toString() {
    return "HOTIndirectPage{" + "pageKey=" + pageKey + ", revision=" + revision + ", height=" + height + ", nodeType="
        + nodeType + ", layoutType=" + layoutType + ", numChildren=" + numChildren + ", msbIndex="
        + mostSignificantBitIndex + '}';
  }
}
