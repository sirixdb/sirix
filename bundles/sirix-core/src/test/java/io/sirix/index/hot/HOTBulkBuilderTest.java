/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.api.StorageEngineReader;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verification of {@link HOTBulkBuilder} against the eight-invariant oracle
 * {@link HOTInvariantValidator} and a routing oracle (descend each key and assert it lands in the
 * leaf that actually holds it).
 *
 * <p>
 * This is the executable form of Theorem 1 / Theorem 2 from {@code
 * docs/HOT_FORMAL_FOUNDATION.md}: {@code HOTBulkBuilder.build} of any adversarial key set must
 * produce a HOT with zero invariant violations, and every stored key must PEXT-route (descend via
 * {@link HOTIndirectPage#findChildIndex}) from the root to the leaf that holds it. The adversarial
 * key-set generators mirror {@code HOTFormalModelTest} — ascending, descending, uniform random,
 * bimodal, common-prefix, and sparse distributions — plus variable-length keys and tombstone
 * entries, which the model (fixed 64-bit keys) does not exercise.
 *
 * <p>
 * V6 additionally pins the <em>packing</em> policy, which the invariants alone do not constrain:
 * any frontier is invariant-correct by Theorem 1, so a frontier that tears a page-fitting
 * {@code R(S)} subtree apart passes every check above while producing several under-filled pages.
 * V6 asserts the built leaf count against {@link #maximalFittingSubtrees}, an oracle derived from
 * {@code R(S)} alone.
 *
 * <p>
 * The validator needs a {@link StorageEngineReader}; since every page produced by
 * {@code HOTBulkBuilder} is swizzled into its {@link PageReference} via
 * {@link PageReference#setPage}, a lenient Mockito stub suffices — its {@code loadHOTPage} returns
 * {@code null}, and the validator falls through to the in-memory page.
 */
@DisplayName("HOTBulkBuilder — invariant and routing verification")
final class HOTBulkBuilderTest {

  /** Tombstone value: a {@code NodeReferences} tagged 0xFE (foundation: tombstones are keys). */
  private static final byte[] TOMBSTONE = {(byte) 0xFE};

  @Test
  void buildCountsEveryIndirectPageInAMultiLevelAssembly() {
    final List<HOTBulkBuilder.Entry> entries = new ArrayList<>();
    final byte[] value = new byte[HOTLeafPage.DEFAULT_SIZE / 2];
    for (int index = 0; index < 4; index++) {
      final byte[] key = new byte[301];
      key[10] = (index & 2) == 0
          ? 0
          : (byte) 0x80;
      key[300] = (index & 1) == 0
          ? 0
          : (byte) 0x80;
      entries.add(new HOTBulkBuilder.Entry(key, value));
    }
    final AtomicLong pageKeys = new AtomicLong();
    final HOTBulkBuilder.BuildResult result =
        HOTBulkBuilder.build(entries, 1, IndexType.NAME, pageKeys::getAndIncrement);
    try {
      assertEquals(4, result.leafCount());
      assertEquals(3, result.indirectCount(), "two inner branch pages and their root");
      final List<Page> pages = new ArrayList<>();
      pages.add(result.rootPage());
      int indirectPages = 0;
      int leafPages = 0;
      for (int index = 0; index < pages.size(); index++) {
        final Page page = pages.get(index);
        if (page instanceof HOTIndirectPage indirect) {
          indirectPages++;
          for (int child = 0; child < indirect.getNumChildren(); child++) {
            pages.add(indirect.getChildReference(child).getPage());
          }
        } else {
          leafPages++;
        }
      }
      assertEquals(leafPages, result.leafCount());
      assertEquals(indirectPages, result.indirectCount());
      assertEquals(2, ((HOTIndirectPage) result.rootPage()).getHeight());
    } finally {
      closeLeaves(result.rootPage());
    }
  }

  @Test
  void oversizedStoredKeysAndOffsetsFailBeforeAllocatingPages() {
    final AtomicLong allocator = new AtomicLong(1);
    final List<HOTBulkBuilder.Entry> entries =
        List.of(new HOTBulkBuilder.Entry(new byte[(1 << Byte.SIZE) + 1], TOMBSTONE));
    for (final IndexType type : new IndexType[] {IndexType.CAS, IndexType.VALIDTIME}) {
      assertThrows(IllegalArgumentException.class,
          () -> HOTBulkBuilder.build(entries, 1, type, allocator::getAndIncrement));
    }
    final PageReference[] children = {new PageReference(), new PageReference()};
    for (final IndexType type : new IndexType[] {IndexType.CAS, IndexType.VALIDTIME}) {
      assertThrows(IllegalArgumentException.class,
          () -> HOTBulkBuilder.assembleIndirect(new int[] {10 * Byte.SIZE, 266 * Byte.SIZE}, new int[] {0, 1}, children,
              1, 1, type, allocator::getAndIncrement));
    }
    assertEquals(1, allocator.get());
  }

  @Test
  void singleMaskRoutesPositionsBeyondUnsignedByteRange() {
    final PageReference[] children = {new PageReference(), new PageReference()};
    try (final HOTIndirectPage node = HOTBulkBuilder.assembleIndirect(new int[] {300 * Byte.SIZE}, new int[] {0, 1},
        children, 1, 1, IndexType.NAME, () -> 1)) {
      final byte[] key = new byte[301];
      assertEquals(300, node.getInitialBytePos());
      assertEquals(0, node.findChildIndex(key, key.length));
      key[300] = (byte) 0x80;
      assertEquals(1, node.findChildIndex(key, key.length));
    }
  }

  @Test
  void multiMaskRoutesTheLastUnsignedBytePosition() {
    final PageReference[] children = {new PageReference(), new PageReference(), new PageReference()};
    for (final IndexType type : new IndexType[] {IndexType.CAS, IndexType.VALIDTIME}) {
      try (final HOTIndirectPage node = HOTBulkBuilder.assembleIndirect(new int[] {10 * Byte.SIZE, 255 * Byte.SIZE},
          new int[] {0, 1, 2}, children, 1, 1, type, () -> 1)) {
        final byte[] key = new byte[1 << Byte.SIZE];
        assertEquals(0, node.findChildIndex(key, key.length));
        key[255] = (byte) 0x80;
        assertEquals(1, node.findChildIndex(key, key.length));
        key[255] = 0;
        key[10] = (byte) 0x80;
        assertEquals(2, node.findChildIndex(key, key.length));
      }
    }
  }

  @Test
  @DisplayName("a later child build failure retires every earlier fresh child")
  void laterChildFailureClosesEarlierBulkSubtrees() {
    final HOTLeafPage initializationProbe = new HOTLeafPage(0, 1, IndexType.CAS);
    initializationProbe.close();
    final FrameSlotAllocator frameAllocator = FrameSlotAllocator.getInstance();
    final int frameClass = FrameSlotAllocator.indexForSize(HOTLeafPage.DEFAULT_SIZE);
    final int liveBefore = frameAllocator.liveSlotCount(frameClass);
    final List<HOTBulkBuilder.Entry> entries = List.of(new HOTBulkBuilder.Entry(beKey(0), new byte[] {1}),
        new HOTBulkBuilder.Entry(beKey(1), new byte[HOTLeafPage.DEFAULT_SIZE]));
    final AtomicLong allocator = new AtomicLong(1);

    assertThrows(IllegalArgumentException.class,
        () -> HOTBulkBuilder.build(entries, 1, IndexType.CAS, allocator::getAndIncrement));

    assertEquals(liveBefore, frameAllocator.liveSlotCount(frameClass),
        "the successful first child and failed second speculative leaf must both be retired");
  }

  // ======================================================================
  // Adversarial key-set generators (mirrors HOTFormalModelTest), over 8-byte BE keys.
  // ======================================================================

  private interface Gen {
    void fill(int n, Random r, Set<Long> out);
  }

  private static final Gen[] GENERATORS = {
      // dense low — values 0..n-1
      (n, r, out) -> {
        for (int i = 0; i < n; i++)
          out.add((long) i);
      },
      // dense high — values shifted into the top bits
      (n, r, out) -> {
        for (int i = 0; i < n; i++)
          out.add(((long) i) << 40);
      },
      // descending dense — same key set as dense-low but generated high-to-low (the sorted
      // input is identical; this exercises that build() is insertion-order-independent)
      (n, r, out) -> {
        for (int i = n - 1; i >= 0; i--)
          out.add((long) i);
      },
      // uniform random over the full 64-bit domain (straddles the sign bit)
      (n, r, out) -> {
        while (out.size() < n)
          out.add(r.nextLong());
      },
      // bimodal — two far-apart clusters
      (n, r, out) -> {
        while (out.size() < n) {
          out.add((out.size() & 1) == 0
              ? r.nextInt(1 << 16)
              : 0x6000_0000_0000_0000L + r.nextInt(1 << 16));
        }
      },
      // common high prefix — differ only in the low bits (the CAS value/nodeKey case)
      (n, r, out) -> {
        while (out.size() < n)
          out.add(0x1234_5678_9ABC_0000L | (r.nextLong() & 0xFFFFL));
      },
      // sparse — a handful of set bits, so R(S) is deep and unbalanced
      (n, r, out) -> {
        while (out.size() < n) {
          long k = 0;
          for (int b = 0; b < 4; b++)
            k |= 1L << r.nextInt(64);
          out.add(k);
        }
      },};

  // ======================================================================
  // V1 — construction soundness: validate(build(S)) is empty for adversarial key sets.
  // ======================================================================

  @Test
  @DisplayName("V1: zero invariant violations for every adversarial key set")
  void v1ConstructionSoundness() {
    // Sizes deliberately exceed HOTLeafPage.MAX_ENTRIES (512) so multi-level tries arise.
    final int[] sizes = {2, 3, 8, 64, 512, 513, 2_000, 8_000, 20_000};
    int checked = 0;
    int multiLevelTries = 0;
    final List<String> failures = new ArrayList<>();
    for (int g = 0; g < GENERATORS.length; g++) {
      for (final int n : sizes) {
        for (int seed = 0; seed < 25; seed++) {
          final Set<Long> set = new HashSet<>();
          GENERATORS[g].fill(n, new Random((((long) g) << 40) ^ (((long) n) << 20) ^ seed), set);
          if (set.size() < 2) {
            continue;
          }
          final List<HOTBulkBuilder.Entry> entries = entriesFromLongs(set, seed);
          final HOTBulkBuilder.BuildResult result =
              HOTBulkBuilder.build(entries, /* revision */ 1, IndexType.CAS, new AtomicLong()::getAndIncrement);
          checked++;
          if (treeHeight(result.rootPage()) >= 3) {
            multiLevelTries++;
          }
          final String failure = checkAll(result, entries, "gen=" + g + " n=" + entries.size() + " seed=" + seed);
          if (failure != null && failures.size() < 12) {
            failures.add(failure);
          }
          closeLeaves(result.rootPage());
        }
      }
    }
    assertTrue(failures.isEmpty(),
        "construction violated invariants in " + checked + " trials:\n" + String.join("\n", failures));
    // Sanity: the large key sets must actually exercise multi-level (indirect-of-indirect)
    // tries, otherwise V1 would only test shallow structure.
    assertTrue(multiLevelTries > 0, "no multi-level tries were exercised — coverage gap");
    System.out.println("[V1] " + checked + " adversarial key sets — 0 invariant violations (" + multiLevelTries
        + " multi-level tries)");
  }

  // ======================================================================
  // V2 — variable-length keys with large values forcing byte-capacity leaf cuts.
  // ======================================================================

  @Test
  @DisplayName("V2: variable-length keys and byte-overflow leaf cuts validate clean")
  void v2VariableLengthKeysAndByteOverflow() {
    int checked = 0;
    final List<String> failures = new ArrayList<>();
    for (int seed = 0; seed < 40; seed++) {
      final Random r = new Random(0x5151_0000L ^ seed);
      final int n = 200 + r.nextInt(2_000);
      // Distinct variable-length keys (1..40 bytes); large values (up to ~600 bytes) so leaves
      // overflow on byte capacity well before MAX_ENTRIES — exercises data-determined leaf fill.
      final Set<String> seenHex = new HashSet<>();
      final List<byte[]> keyList = new ArrayList<>();
      while (keyList.size() < n) {
        final byte[] k = new byte[1 + r.nextInt(40)];
        r.nextBytes(k);
        if (seenHex.add(HexFormat.of().formatHex(k))) {
          keyList.add(k);
        }
      }
      keyList.sort(Arrays::compareUnsigned);
      final List<HOTBulkBuilder.Entry> entries = new ArrayList<>(keyList.size());
      for (int i = 0; i < keyList.size(); i++) {
        // Sprinkle tombstones (every 7th key) — they are keys and must be placed like any entry.
        if (i % 7 == 3) {
          entries.add(new HOTBulkBuilder.Entry(keyList.get(i), TOMBSTONE));
        } else {
          final byte[] v = new byte[1 + r.nextInt(600)];
          r.nextBytes(v);
          entries.add(new HOTBulkBuilder.Entry(keyList.get(i), v));
        }
      }
      final HOTBulkBuilder.BuildResult result =
          HOTBulkBuilder.build(entries, /* revision */ 3, IndexType.PATH, new AtomicLong(1000)::getAndIncrement);
      checked++;
      final String failure = checkAll(result, entries, "varlen seed=" + seed + " n=" + n);
      if (failure != null && failures.size() < 12) {
        failures.add(failure);
      }
      closeLeaves(result.rootPage());
    }
    assertTrue(failures.isEmpty(), "variable-length violations:\n" + String.join("\n", failures));
    System.out.println("[V2] " + checked + " variable-length / byte-overflow key sets — clean");
  }

  // ======================================================================
  // V3 — small key sets: a single entry, and key sets that fit one leaf page.
  // ======================================================================

  @Test
  @DisplayName("V3: degenerate sizes (1 entry, single-page key sets) build correctly")
  void v3DegenerateSizes() {
    // Single entry — root is a leaf page.
    final List<HOTBulkBuilder.Entry> one = List.of(new HOTBulkBuilder.Entry(beKey(42L), new byte[] {1, 2, 3}));
    final HOTBulkBuilder.BuildResult single =
        HOTBulkBuilder.build(one, 1, IndexType.NAME, new AtomicLong()::getAndIncrement);
    assertTrue(single.rootPage() instanceof HOTLeafPage, "single-entry root must be a leaf");
    assertEquals(1, single.leafCount());
    assertEquals(0, single.indirectCount());
    assertEquals(null, checkAll(single, one, "single-entry"));
    closeLeaves(single.rootPage());

    // A handful of keys that all fit one leaf page — still a leaf root.
    final List<HOTBulkBuilder.Entry> few = new ArrayList<>();
    for (long k = 0; k < 50; k++) {
      few.add(new HOTBulkBuilder.Entry(beKey(k), new byte[] {(byte) k}));
    }
    final HOTBulkBuilder.BuildResult fewResult =
        HOTBulkBuilder.build(few, 1, IndexType.NAME, new AtomicLong()::getAndIncrement);
    assertTrue(fewResult.rootPage() instanceof HOTLeafPage, "50-entry root must be a leaf");
    assertEquals(null, checkAll(fewResult, few, "fifty-entries"));
    closeLeaves(fewResult.rootPage());
    System.out.println("[V3] degenerate sizes — single entry + single-page key sets clean");
  }

  // ======================================================================
  // V4 — determinism: the same key set always produces a structurally identical HOT.
  // ======================================================================

  @Test
  @DisplayName("V4: build is a deterministic function of the key set")
  void v4Determinism() {
    for (int g = 0; g < GENERATORS.length; g++) {
      final Set<Long> set = new HashSet<>();
      GENERATORS[g].fill(3_000, new Random(g), set);
      if (set.size() < 2) {
        continue;
      }
      final List<HOTBulkBuilder.Entry> a = entriesFromLongs(set, 0);
      final List<HOTBulkBuilder.Entry> b = entriesFromLongs(set, 0);
      final HOTBulkBuilder.BuildResult ra =
          HOTBulkBuilder.build(a, 1, IndexType.CAS, new AtomicLong()::getAndIncrement);
      final HOTBulkBuilder.BuildResult rb =
          HOTBulkBuilder.build(b, 1, IndexType.CAS, new AtomicLong()::getAndIncrement);
      assertTrue(structurallyEqual(ra.rootPage(), rb.rootPage()), "gen=" + g + ": build is not deterministic");
      assertEquals(ra.leafCount(), rb.leafCount(), "gen=" + g + " leaf count differs");
      assertEquals(ra.indirectCount(), rb.indirectCount(), "gen=" + g + " indirect count differs");
      closeLeaves(ra.rootPage());
      closeLeaves(rb.rootPage());
    }
    System.out.println("[V4] build is deterministic across all generators");
  }

  // ======================================================================
  // V5 — MultiMask layout: keys whose discriminative bits span more than 8 bytes.
  // ======================================================================

  @Test
  @DisplayName("V5: keys spanning >8 byte positions exercise the MultiMask layout")
  void v5MultiMaskLayout() {
    // Keys engineered so a single compound node's discriminative bits span well past an 8-byte
    // window: each key is a zero-filled 28-byte array with one 0x80 bit at a distinct byte. The
    // pairwise MSDBs land at bytes 0..27, so the root compound node — once its block expands —
    // captures discriminative bits across the whole 28-byte range, forcing the MultiMask layout
    // (and its chunked computeMultiMaskPartialKey routing decode).
    //
    // Each byte-position group deliberately EXCEEDS one leaf page (> MAX_ENTRIES keys): the
    // leaf-boundary frontier stop leaves page-fitting subtrees whole, so with small groups the
    // expansion would halt after a few peels with disc bits spanning < 8 bytes (SingleMask).
    // Oversized groups keep every byte-position subtree expandable until all 28 are separate
    // children, pinning the block's disc-bit span at 28 bytes.
    final int span = 28;
    for (int variant = 0; variant < 8; variant++) {
      final Random r = new Random(0x7E57_0000L ^ variant);
      final List<HOTBulkBuilder.Entry> entries = new ArrayList<>();
      // Enough keys per byte position that each group overflows a leaf page (600 > 512).
      for (int bytePos = 0; bytePos < span; bytePos++) {
        for (int low = 0; low < 600; low++) {
          final byte[] key = new byte[span + 2];
          key[bytePos] = (byte) 0x80;
          // A distinct low tail keeps keys unique without disturbing the wide MSDB spread.
          key[span] = (byte) (low >>> 8);
          key[span + 1] = (byte) low;
          entries.add(new HOTBulkBuilder.Entry(key, (low % 9 == 4)
              ? TOMBSTONE
              : beKey(r.nextLong())));
        }
      }
      entries.sort((a, b) -> Arrays.compareUnsigned(a.key(), b.key()));
      final HOTBulkBuilder.BuildResult result =
          HOTBulkBuilder.build(entries, /* revision */ 2, IndexType.CAS, new AtomicLong()::getAndIncrement);
      assertEquals(null, checkAll(result, entries, "multimask variant=" + variant));
      assertTrue(countMultiMaskIndirects(result.rootPage()) > 0,
          "variant=" + variant + ": expected the MultiMask layout to be exercised");
      closeLeaves(result.rootPage());
    }
    System.out.println("[V5] MultiMask layout exercised and validated clean");
  }

  // ======================================================================
  // V6 — leaf packing: the frontier never expands a page-fitting R(S) subtree.
  // ======================================================================

  /**
   * A regression key pattern for the packing invariant, with the leaf geometry the
   * highest-fitting-subtree cut must produce. The counts are derived by hand from {@code R(S)} and
   * are re-derived independently at run time by {@link #maximalFittingSubtrees}; asserting both means
   * neither a builder regression nor an oracle regression can pass unnoticed.
   *
   * @param label diagnostic name
   * @param keys strictly ascending unsigned 8-byte-encodable keys
   * @param expectedLeaves leaf pages the cut policy must produce
   * @param expectedMinFill entries in the least-filled leaf
   * @param expectedMaxFill entries in the most-filled leaf
   */
  private record PackingShape(String label, long[] keys, int expectedLeaves, int expectedMinFill, int expectedMaxFill) {
  }

  @Test
  @DisplayName("V6: leaf count equals the highest-fitting-subtree count (no fitting group is expanded)")
  void v6HighestFittingSubtreePacking() {
    // The shapes that exposed the packing defect. Before the frontier's leaf-boundary stop,
    // buildIndirect split the LARGEST frontier branch until the block held 32 children, so a
    // page-fitting R(S) subtree was torn across frontier slots and each fragment compressed into
    // its own under-filled page: the 1024-key block fragmented into 32 leaves of 32, and the
    // 20 000-key sets built 280 leaves (mean fill ~71) instead of 40 (mean fill 500).
    final PackingShape[] shapes = {
        // 1024 dense keys: R(S) splits once into two 512-groups, both of which fit a page.
        new PackingShape("dense-1024", denseKeys(1_024), 2, 512, 512),
        // Same trie shape through the projection column-segment slot encoding (i << 16 | 3):
        // a left shift plus constant low bits is an R(S) isomorphism, so the cut is identical.
        new PackingShape("strided-1024", stridedKeys(1_024), 2, 512, 512),
        // 20 000 dense keys: 39 full 512-leaves plus a 32-key tail leaf.
        new PackingShape("dense-20000", denseKeys(20_000), 40, 32, 512),
        new PackingShape("strided-20000", stridedKeys(20_000), 40, 32, 512),};

    for (final PackingShape shape : shapes) {
      final long[] keys = shape.keys();
      final List<HOTBulkBuilder.Entry> entries = entriesFromSortedLongs(keys);
      final HOTBulkBuilder.BuildResult result =
          HOTBulkBuilder.build(entries, /* revision */ 1, IndexType.CAS, new AtomicLong()::getAndIncrement);
      final LeafStats stats = leafStats(result.rootPage());
      final int oracle = maximalFittingSubtrees(keys, 0, keys.length - 1);

      assertEquals(shape.expectedLeaves(), oracle,
          shape.label() + ": the hand-derived leaf count disagrees with the R(S) oracle");
      assertEquals(oracle, result.leafCount(), shape.label() + ": built " + result.leafCount() + " leaves but only "
          + oracle + " maximal page-fitting R(S) subtrees exist — a fitting group was expanded");
      assertEquals(oracle, stats.leaves(), shape.label() + ": reported leafCount disagrees with the built pages");
      assertEquals(keys.length, stats.entries(), shape.label() + ": leaves do not hold every entry");
      assertEquals(shape.expectedMinFill(), stats.minFill(), shape.label() + ": least-filled leaf");
      assertEquals(shape.expectedMaxFill(), stats.maxFill(), shape.label() + ": most-filled leaf");
      assertEquals((double) keys.length / shape.expectedLeaves(), stats.meanFill(), 1e-9,
          shape.label() + ": mean leaf fill regressed");

      assertEquals(null, checkAll(result, entries, "packing " + shape.label()));
      closeLeaves(result.rootPage());
      System.out.println("[V6] " + shape.label() + ": " + stats.leaves() + " leaves, fill " + stats.minFill() + ".."
          + stats.maxFill() + ", mean " + String.format("%.1f", stats.meanFill()));
    }

    // The invariant is not shape-specific: across every adversarial generator the built leaf count
    // must equal the number of maximal page-fitting R(S) subtrees. Values are 8 bytes (tombstones
    // 1), so 512 * (4 + 8 + 8) bytes stay far inside HOTLeafPage.DEFAULT_SIZE and the entry count
    // is the only binding capacity — which is what lets the oracle stop purely on group size. They are
    // no postings, so the index is one whose values are opaque.
    final int[] sizes = {2_000, 8_000, 20_000};
    int checked = 0;
    final List<String> failures = new ArrayList<>();
    for (int g = 0; g < GENERATORS.length; g++) {
      for (final int n : sizes) {
        for (int seed = 0; seed < 3; seed++) {
          final Set<Long> set = new HashSet<>();
          GENERATORS[g].fill(n, new Random((((long) g) << 40) ^ (((long) n) << 20) ^ seed), set);
          final long[] keys = sortedUnsigned(set);
          if (keys.length < 2) {
            continue;
          }
          final List<HOTBulkBuilder.Entry> entries = entriesFromSortedLongs(keys);
          final HOTBulkBuilder.BuildResult result =
              HOTBulkBuilder.build(entries, /* revision */ 1, IndexType.PROJECTION, new AtomicLong()::getAndIncrement);
          checked++;
          final int oracle = maximalFittingSubtrees(keys, 0, keys.length - 1);
          if (result.leafCount() != oracle && failures.size() < 12) {
            failures.add("gen=" + g + " n=" + keys.length + " seed=" + seed + ": built " + result.leafCount()
                + " leaves, highest-fitting-subtree cut is " + oracle);
          }
          closeLeaves(result.rootPage());
        }
      }
    }
    assertTrue(failures.isEmpty(), "leaf packing is not the highest-fitting-subtree cut in " + checked + " trials:\n"
        + String.join("\n", failures));
    System.out.println("[V6] " + checked + " adversarial key sets — leaf count == highest-fitting-subtree count");
  }

  /**
   * Oracle for the cut policy, independent of {@link HOTBulkBuilder}'s frontier logic: the number of
   * MAXIMAL {@code R(S)} subtrees whose key group fits one leaf page. Recurses the MSDB split of the
   * sorted key range and stops as soon as a group fits, so it counts exactly the pages the documented
   * policy ("cut a leaf at the highest {@code R(S)} subtree whose key group fits a page") prescribes.
   *
   * <p>
   * Only valid where entry count — not byte capacity — is the binding limit; every V6 key set is
   * built with 8-byte keys and values so that holds. For 8-byte big-endian keys the MSDB of the range
   * is simply the highest differing bit of {@code keys[lo] ^ keys[hi]}, and because the range is
   * sorted unsigned and agrees above that bit, the {@code 0 -> 1} transition is a single point found
   * by binary search.
   */
  private static int maximalFittingSubtrees(final long[] sortedUnsigned, final int lo, final int hi) {
    if (hi - lo + 1 <= HOTLeafPage.MAX_ENTRIES) {
      return 1;
    }
    final long bit = Long.highestOneBit(sortedUnsigned[lo] ^ sortedUnsigned[hi]);
    int low = lo + 1;
    int high = hi;
    while (low < high) {
      final int mid = (low + high) >>> 1;
      if ((sortedUnsigned[mid] & bit) != 0) {
        high = mid;
      } else {
        low = mid + 1;
      }
    }
    return maximalFittingSubtrees(sortedUnsigned, lo, low - 1) + maximalFittingSubtrees(sortedUnsigned, low, hi);
  }

  /**
   * A commit that changes one posting writes the leaf that holds it. A leaf filled by the bytes of packed gaps would
   * hold many more lists than one with two bytes for each key, and each commit would write them all.
   */
  @Test
  @Verifies("FMT-269")
  @DisplayName("a loaded leaf has no more long lists than with two bytes for each key")
  void aLeafHasNoMoreLongListsThanWithTwoBytesForEachKey() {
    for (final int keysOfAList : new int[] {65, 300, 1_500, 4_000, 8_000, 60_000}) {
      final char[] keys = new char[keysOfAList];
      for (int key = 0; key < keysOfAList; key++) {
        keys[key] = (char) (65_535L * key / keysOfAList + (keysOfAList < 10_000 && key * 7 % 11 == 0
            ? 1
            : 0));
      }
      final byte[] buffer = new byte[NodeReferencesSerializer.chunkBufferLength(keysOfAList)];
      final int length = NodeReferencesSerializer.serializeChunk(keys, keysOfAList, buffer);
      final byte[] list = Arrays.copyOf(buffer, length);
      for (final IndexType type : new IndexType[] {IndexType.PATH, IndexType.CAS, IndexType.NAME, IndexType.VALIDTIME}) {
        final int room = Math.min(400, HOTLeafPage.DEFAULT_SIZE / Math.min(59 + 2 * keysOfAList, 8_195));
        final HOTBulkBuilder.BuildResult result = build(type, list, 400);
        try {
          final int most = leafStats(result.rootPage()).maxFill();
          assertTrue(most <= room, most + " lists of " + keysOfAList + " keys in a leaf, room for " + room);
          assertTrue(2 * most >= room, most + " lists in the fullest leaf, room for " + room);
        } finally {
          closeLeaves(result.rootPage());
        }
      }
    }
    // Opaque values and short lists are cut by their stored bytes alone.
    final HOTBulkBuilder.BuildResult opaque = build(IndexType.PROJECTION, new byte[] {1, 2, 3}, 400);
    final HOTBulkBuilder.BuildResult plain = build(IndexType.CAS, TOMBSTONE, 400);
    try {
      assertEquals(1, opaque.leafCount());
      assertEquals(1, plain.leafCount());
    } finally {
      closeLeaves(opaque.rootPage());
      closeLeaves(plain.rootPage());
    }
  }

  /** A list of {@code count} keys behind each other, which takes few bytes and counts two for each key. */
  private static byte[] listOf(final int count) {
    final char[] keys = new char[count];
    for (int key = 0; key < count; key++) {
      keys[key] = (char) key;
    }
    final byte[] buffer = new byte[NodeReferencesSerializer.chunkBufferLength(count)];
    return Arrays.copyOf(buffer, NodeReferencesSerializer.serializeChunk(keys, count, buffer));
  }

  @Test
  @Verifies("FMT-269")
  @DisplayName("long lists that count exactly a leaf share it, and one key more needs a second leaf")
  void listsThatCountExactlyALeafShareIt() {
    for (int more = 0; more < 2; more++) {
      final List<HOTBulkBuilder.Entry> entries = new ArrayList<>();
      for (int index = 0; index < 8; index++) {
        // 4 * (59 + 2 * 4066) + 4 * (59 + 2 * 4067) = 65,536
        entries.add(new HOTBulkBuilder.Entry(new byte[] {(byte) index}, listOf(4_066 + index % 2 + (index == 0
            ? more
            : 0))));
      }
      final HOTBulkBuilder.BuildResult result =
          HOTBulkBuilder.build(entries, 1, IndexType.CAS, new AtomicLong()::getAndIncrement);
      try {
        assertEquals(1 + more, result.leafCount());
      } finally {
        closeLeaves(result.rootPage());
      }
    }
  }

  @Test
  @Verifies("FMT-269")
  @DisplayName("leaves of long lists hang on one indirect page as long as it has room")
  void leavesOfLongListsHangOnOneIndirectPage() {
    final HOTBulkBuilder.BuildResult result = build(IndexType.CAS, listOf(4_000), 256);
    try {
      assertEquals(32, result.leafCount());
      assertEquals(1, result.indirectCount());
    } finally {
      closeLeaves(result.rootPage());
    }
  }

  private static HOTBulkBuilder.BuildResult build(final IndexType type, final byte[] value, final int count) {
    final List<HOTBulkBuilder.Entry> entries = new ArrayList<>(count);
    for (int index = 0; index < count; index++) {
      entries.add(new HOTBulkBuilder.Entry(new byte[] {(byte) (index >>> 8), (byte) index}, value));
    }
    final AtomicLong pageKeys = new AtomicLong();
    return HOTBulkBuilder.build(entries, 1, type, pageKeys::getAndIncrement);
  }

  /** Aggregated leaf geometry of a built subtree. */
  private record LeafStats(int leaves, long entries, int minFill, int maxFill) {
    double meanFill() {
      return (double) entries / leaves;
    }
  }

  private static LeafStats leafStats(final Page root) {
    final int[] acc = {0, 0, Integer.MAX_VALUE, 0}; // leaves, entries, minFill, maxFill
    accumulateLeafStats(root, acc);
    return new LeafStats(acc[0], acc[1], acc[2], acc[3]);
  }

  private static void accumulateLeafStats(final Page page, final int[] acc) {
    if (page instanceof HOTLeafPage leaf) {
      final int fill = leaf.getEntryCount();
      acc[0]++;
      acc[1] += fill;
      acc[2] = Math.min(acc[2], fill);
      acc[3] = Math.max(acc[3], fill);
    } else if (page instanceof HOTIndirectPage indirect) {
      for (int i = 0; i < indirect.getNumChildren(); i++) {
        final PageReference ref = indirect.getChildReference(i);
        if (ref != null && ref.getPage() != null) {
          accumulateLeafStats(ref.getPage(), acc);
        }
      }
    }
  }

  /** Dense monotone keys {@code 0..n-1} — the order-label / locator-id shape. */
  private static long[] denseKeys(final int n) {
    final long[] keys = new long[n];
    for (int i = 0; i < n; i++) {
      keys[i] = i;
    }
    return keys;
  }

  /** Strided keys {@code (i << 16) | 3} — the projection column-segment slot shape. */
  private static long[] stridedKeys(final int n) {
    final long[] keys = new long[n];
    for (int i = 0; i < n; i++) {
      keys[i] = ((long) i << 16) | 3L;
    }
    return keys;
  }

  // ======================================================================
  // Oracle: run the full validator + descent routing oracle + key-set preservation.
  // ======================================================================

  /**
   * Returns {@code null} if the built HOT passes every check, otherwise a one-line failure
   * description. Checks: (1) all eight {@link HOTInvariantValidator} invariants; (2) every stored key
   * descends to the leaf that holds it (I6, against the production routing); (3) the leaf key set
   * equals the input key set exactly (no key lost, no key invented).
   */
  private static String checkAll(final HOTBulkBuilder.BuildResult result, final List<HOTBulkBuilder.Entry> entries,
      final String label) {
    final PageReference rootRef = result.rootReference();
    assertNotNull(rootRef.getPage(), label + ": root page not swizzled");

    // (1) Eight-invariant validator.
    final HOTInvariantValidator.Result validation =
        HOTInvariantValidator.validate(rootRef, Mockito.mock(StorageEngineReader.class));
    if (!validation.isOk()) {
      return label + " -> invariant: " + validation.violations().get(0);
    }

    // (2) Routing: every stored key must descend to the leaf that holds it.
    for (final HOTBulkBuilder.Entry e : entries) {
      final HOTLeafPage routed = descend(rootRef.getPage(), e.key());
      if (routed == null) {
        return label + " -> I6: key " + hex(e.key()) + " did not route to any leaf";
      }
      if (routed.findEntry(e.key()) < 0) {
        return label + " -> I6: key " + hex(e.key()) + " routed to leaf " + routed.getPageKey()
            + " which does not hold it";
      }
    }

    // (3) Key-set preservation: leaves hold exactly the input keys.
    final Set<String> inputKeys = new HashSet<>(entries.size() * 2);
    for (final HOTBulkBuilder.Entry e : entries) {
      inputKeys.add(hex(e.key()));
    }
    final Set<String> leafKeys = new HashSet<>(entries.size() * 2);
    collectLeafKeys(rootRef.getPage(), leafKeys);
    if (!leafKeys.equals(inputKeys)) {
      return label + " -> key-set: leaf keys (" + leafKeys.size() + ") != input keys (" + inputKeys.size() + ")";
    }
    return null;
  }

  /** Descend the production routing ({@link HOTIndirectPage#findChildIndex}) to a leaf. */
  private static HOTLeafPage descend(final Page root, final byte[] key) {
    Page page = root;
    int guard = 0;
    while (page instanceof HOTIndirectPage indirect) {
      if (++guard > HOTInvariantValidator.DEFAULT_MAX_HEIGHT) {
        return null;
      }
      final int idx = indirect.findChildIndex(key);
      if (idx < 0) {
        return null;
      }
      final PageReference childRef = indirect.getChildReference(idx);
      if (childRef == null || childRef.getPage() == null) {
        return null;
      }
      page = childRef.getPage();
    }
    return page instanceof HOTLeafPage leaf
        ? leaf
        : null;
  }

  private static void collectLeafKeys(final Page page, final Set<String> out) {
    if (page instanceof HOTLeafPage leaf) {
      for (int i = 0; i < leaf.getEntryCount(); i++) {
        out.add(hex(leaf.getKey(i)));
      }
    } else if (page instanceof HOTIndirectPage indirect) {
      for (int i = 0; i < indirect.getNumChildren(); i++) {
        final PageReference ref = indirect.getChildReference(i);
        if (ref != null && ref.getPage() != null) {
          collectLeafKeys(ref.getPage(), out);
        }
      }
    }
  }

  /**
   * Release the off-heap {@code MemorySegment} of every leaf page in a built subtree. The builder
   * allocates real 64 KiB leaf pages; a test that builds thousands of trees must free them or it
   * transiently exhausts the off-heap budget.
   */
  private static void closeLeaves(final Page page) {
    if (page instanceof HOTLeafPage leaf) {
      leaf.close();
    } else if (page instanceof HOTIndirectPage indirect) {
      for (int i = 0; i < indirect.getNumChildren(); i++) {
        final PageReference ref = indirect.getChildReference(i);
        if (ref != null && ref.getPage() != null) {
          closeLeaves(ref.getPage());
        }
      }
    }
  }

  /** Structural equality of two built HOT subtrees (used by the determinism check). */
  private static boolean structurallyEqual(final Page a, final Page b) {
    if (a instanceof HOTLeafPage la && b instanceof HOTLeafPage lb) {
      if (la.getEntryCount() != lb.getEntryCount()) {
        return false;
      }
      for (int i = 0; i < la.getEntryCount(); i++) {
        if (!Arrays.equals(la.getKey(i), lb.getKey(i)) || !Arrays.equals(la.getValue(i), lb.getValue(i))) {
          return false;
        }
      }
      return true;
    }
    if (a instanceof HOTIndirectPage ia && b instanceof HOTIndirectPage ib) {
      if (ia.getNumChildren() != ib.getNumChildren() || !Arrays.equals(ia.getPartialKeys(), ib.getPartialKeys())
          || ia.getLayoutType() != ib.getLayoutType()) {
        return false;
      }
      for (int i = 0; i < ia.getNumChildren(); i++) {
        if (!structurallyEqual(ia.getChildReference(i).getPage(), ib.getChildReference(i).getPage())) {
          return false;
        }
      }
      return true;
    }
    return false;
  }

  // ======================================================================
  // Helpers.
  // ======================================================================

  /**
   * Build a sorted, distinct entry list from a set of long keys. Keys are 8-byte big-endian (so
   * unsigned-lexicographic order on the bytes equals unsigned order on the longs). Every 5th entry is
   * a tombstone; the rest get a small deterministic value derived from the key.
   */
  private static List<HOTBulkBuilder.Entry> entriesFromLongs(final Set<Long> set, final int valueSalt) {
    return entriesFromSortedLongs(sortedUnsigned(set), valueSalt);
  }

  /** The key set as a strictly ascending unsigned {@code long[]}. */
  private static long[] sortedUnsigned(final Set<Long> set) {
    final long[] longs = set.stream().mapToLong(Long::longValue).toArray();
    // Sort unsigned (flip the sign bit so signed sort agrees with unsigned).
    for (int i = 0; i < longs.length; i++) {
      longs[i] ^= Long.MIN_VALUE;
    }
    Arrays.sort(longs);
    for (int i = 0; i < longs.length; i++) {
      longs[i] ^= Long.MIN_VALUE;
    }
    return longs;
  }

  /** {@link #entriesFromLongs} over an already ascending key array, with an unsalted value. */
  private static List<HOTBulkBuilder.Entry> entriesFromSortedLongs(final long[] longs) {
    return entriesFromSortedLongs(longs, 0);
  }

  private static List<HOTBulkBuilder.Entry> entriesFromSortedLongs(final long[] longs, final int valueSalt) {
    final List<HOTBulkBuilder.Entry> entries = new ArrayList<>(longs.length);
    for (int i = 0; i < longs.length; i++) {
      final byte[] key = beKey(longs[i]);
      if (i % 5 == 2) {
        entries.add(new HOTBulkBuilder.Entry(key, TOMBSTONE));
      } else {
        entries.add(new HOTBulkBuilder.Entry(key, beKey(longs[i] * 0x9E37_79B9_7F4A_7C15L + valueSalt)));
      }
    }
    return entries;
  }

  /** Count indirect pages using the {@code MULTI_MASK} layout in a built HOT subtree. */
  private static int countMultiMaskIndirects(final Page page) {
    if (!(page instanceof HOTIndirectPage indirect)) {
      return 0;
    }
    int count = indirect.getLayoutType() == HOTIndirectPage.LayoutType.MULTI_MASK
        ? 1
        : 0;
    for (int i = 0; i < indirect.getNumChildren(); i++) {
      final PageReference ref = indirect.getChildReference(i);
      if (ref != null && ref.getPage() != null) {
        count += countMultiMaskIndirects(ref.getPage());
      }
    }
    return count;
  }

  /** Height of a built HOT subtree: 1 for a lone leaf, 1 + max child height for an indirect. */
  private static int treeHeight(final Page page) {
    if (!(page instanceof HOTIndirectPage indirect)) {
      return 1;
    }
    int max = 0;
    for (int i = 0; i < indirect.getNumChildren(); i++) {
      final PageReference ref = indirect.getChildReference(i);
      if (ref != null && ref.getPage() != null) {
        max = Math.max(max, treeHeight(ref.getPage()));
      }
    }
    return 1 + max;
  }

  /** 8-byte big-endian encoding of a long. */
  private static byte[] beKey(final long v) {
    final byte[] b = new byte[8];
    for (int i = 0; i < 8; i++) {
      b[i] = (byte) (v >>> (56 - 8 * i));
    }
    return b;
  }

  private static String hex(final byte[] b) {
    return HexFormat.of().formatHex(b);
  }
}
