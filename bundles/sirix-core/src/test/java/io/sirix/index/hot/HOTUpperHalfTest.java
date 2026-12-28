/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static io.sirix.index.hot.HOTRawTrie.key;
import static io.sirix.index.hot.HOTRawTrie.value;

/**
 * FMT-309 for a leaf which is split at a bit above the branch that leads to it. The leaf {0200,
 * 0a00} parts from {0000} at bit 6, while its own keys differ at bit 4. After the split bit 6 parts
 * the lower half from {0000}, and the upper half parts from both at bit 4 alone.
 *
 * <p>
 * The tries are valid and assembled by hand. Bit 0 is the first bit of a key, 0x80 of its first
 * byte. The keys which follow the split part from the upper half on either side.
 * </p>
 */
@Verifies("FMT-309")
final class HOTUpperHalfTest {
  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  private HOTRawTrie trie() {
    return new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.INCREMENTAL);
  }

  private static void splitAndGoOn(final HOTRawTrie trie, final String next) {
    splitAndGoOn(trie, "0b00", next);
  }

  private static void splitAndGoOn(final HOTRawTrie trie, final String splitting, final String next) {
    trie.put(key(splitting), value(32_000, 2));
    trie.check();
    trie.put(key(next), value(1, 3));
    trie.check();
    trie.commit();
    trie.reopen();
  }

  @ParameterizedTest
  @ValueSource(strings = {"0800", "0900", "0c00", "0e00"})
  void theNodeTakesTheSplitBitIn(final String next) {
    try (HOTRawTrie trie = trie()) {
      trie.install(trie.node(new int[] {0, 6}, new int[] {0b00, 0b01, 0b10}, trie.leaf(0, "0000"),
          trie.leaf(32_000, "0200", "0a00"), trie.leaf(0, "8000")));
      splitAndGoOn(trie, next);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"0800", "0900", "0c00", "0e00"})
  void theNodeHasTheSplitBitForOtherChildren(final String next) {
    try (HOTRawTrie trie = trie()) {
      trie.install(trie.node(new int[] {0, 4, 6}, new int[] {0b000, 0b001, 0b100, 0b110}, trie.leaf(0, "0000"),
          trie.leaf(32_000, "0200", "0a00"), trie.leaf(0, "8000"), trie.leaf(0, "8800")));
      splitAndGoOn(trie, next);
    }
  }

  /**
   * The split leaf lies on the one-side of two branches above the split bit; both halves stay there.
   */
  @ParameterizedTest
  @ValueSource(strings = {"c800", "c900", "cc00", "ce00"})
  void theUpperHalfKeepsTheBranchesAboveTheSplitBit(final String next) {
    try (HOTRawTrie trie = trie()) {
      trie.install(trie.node(new int[] {0, 1, 6}, new int[] {0b000, 0b100, 0b110, 0b111}, trie.leaf(0, "0000"),
          trie.leaf(0, "8000"), trie.leaf(0, "c000"), trie.leaf(32_000, "c200", "ca00")));
      splitAndGoOn(trie, "cb00", next);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"c800", "c900", "cc00", "ce00"})
  void theUpperHalfKeepsThemInANodeWithTheSplitBit(final String next) {
    try (HOTRawTrie trie = trie()) {
      trie.install(
          trie.node(new int[] {0, 1, 4, 6}, new int[] {0b0000, 0b0010, 0b1000, 0b1100, 0b1101}, trie.leaf(0, "0000"),
              trie.leaf(0, "0800"), trie.leaf(0, "8000"), trie.leaf(0, "c000"), trie.leaf(32_000, "c200", "ca00")));
      splitAndGoOn(trie, "cb00", next);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"0800", "0900", "0c00", "0e00"})
  void aFullNodeHasTheSplitBitForOtherChildren(final String next) {
    try (HOTRawTrie trie = trie()) {
      final PageReference[] children = new PageReference[32];
      final int[] partials = new int[32];
      children[0] = trie.leaf(0, "0000");
      children[1] = trie.leaf(32_000, "0200", "0a00");
      partials[1] = 0b001_00000;
      for (int i = 0; i < 29; i++) {
        children[2 + i] = trie.leaf(0, "80%02x".formatted(i << 3));
        partials[2 + i] = 0b100_00000 | i;
      }
      children[31] = trie.leaf(0, "8800");
      partials[31] = 0b110_00000;
      trie.install(trie.node(new int[] {0, 4, 6, 8, 9, 10, 11, 12}, partials, children));
      splitAndGoOn(trie, next);
    }
  }

  /** The child is a full node; the insert splits it at a bit its parent has for other children. */
  @ParameterizedTest
  @ValueSource(strings = {"0800", "0900", "0c00", "0e00"})
  void aFullNodeIsTheSplitChild(final String next) {
    try (HOTRawTrie trie = trie()) {
      final PageReference[] children = new PageReference[32];
      final int[] partials = new int[32];
      children[0] = trie.leaf(32_000, "0200", "0201");
      for (int i = 1; i < 31; i++) {
        children[i] = trie.leaf(0, "02%02x".formatted(i << 3));
        partials[i] = i;
      }
      children[31] = trie.leaf(0, "0a00");
      partials[31] = 0b1_00000;
      final PageReference full = trie.node(new int[] {4, 8, 9, 10, 11, 12}, partials, children);
      trie.install(trie.node(new int[] {0, 4, 6}, new int[] {0b000, 0b001, 0b100, 0b110}, trie.leaf(0, "0000"), full,
          trie.leaf(0, "8000"), trie.leaf(0, "8800")));
      trie.put(key("0204"), value(32_000, 2));
      trie.check();
      trie.put(key(next), value(1, 3));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }

  /**
   * The upper half needs two pages: its node is a level taller, and the one above it as well. The new
   * key parts from the leaf above the last bits of the node, or below all of them.
   */
  @ParameterizedTest
  @ValueSource(strings = {"0b00", "0a01"})
  void theNodeAboveCountsAHalfOfTwoPages(final String next) {
    try (HOTRawTrie trie = trie()) {
      final PageReference[] children = new PageReference[31];
      final int[] partials = new int[31];
      children[0] = trie.leaf(0, "0000");
      children[1] = trie.leaf(32_000, "0200", "0a00");
      partials[1] = 0b001_00000;
      for (int i = 0; i < 28; i++) {
        children[2 + i] = trie.leaf(0, "20%02x".formatted(i << 3));
        partials[2 + i] = 0b100_00000 | i;
      }
      children[30] = trie.leaf(0, "2800");
      partials[30] = 0b110_00000;
      final PageReference node = trie.node(new int[] {2, 4, 6, 8, 9, 10, 11, 12}, partials, children);
      trie.install(
          trie.node(new int[] {0, 1}, new int[] {0b00, 0b10, 0b11}, node, trie.leaf(0, "8000"), trie.leaf(0, "c000")));
      trie.put(key(next), value(60_000, 2));
      trie.check();
      trie.commit();
      trie.reopen();
    }
  }
}
