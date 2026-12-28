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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static io.sirix.index.hot.HOTRawTrie.key;
import static io.sirix.index.hot.HOTRawTrie.value;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FMT-309 for a leaf which is split at a bit above the branch that leads to it, beside a leaf in
 * front with a key on the one-side of that bit. The leaf {2200, 2a00} parts from {0800, 2000} at
 * bit 6, and its own keys differ at bit 4. The upper half {2a00} parts from both at bit 4 alone.
 * But 0800 has a one there too: it has to stay where it is found.
 *
 * <p>
 * A random sequence of ordinary puts found this after a bulk build; every way to fold the halves
 * into their node has it. The tries here are valid and assembled by hand. Bit 0 is the first bit of
 * a key, 0x80 of its first byte. Every check looks up all keys.
 * </p>
 */
@Verifies("FMT-309")
final class HOTKeyInFrontOfUpperHalfTest {
  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  private HOTRawTrie trie() {
    return new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.INCREMENTAL);
  }

  private static PageReference inFront(final HOTRawTrie trie, final String keys) {
    return trie.leaf(1, keys.split(" "));
  }

  private static void splitAndGoOn(final HOTRawTrie trie) {
    trie.put(key("2a01"), value(32_000, 2));
    trie.check();
    for (final String next : new String[] {"0c00", "2800", "2e00", "0a00"}) {
      trie.put(key(next), value(1, 3));
      trie.check();
    }
    trie.commit();
    trie.reopen();
  }

  @ParameterizedTest
  @ValueSource(strings = {"0800 2000", "0800", "0000 0800 2000", "0000 0800", "0000 2000"})
  void theNodeTakesTheSplitBitIn(final String front) {
    try (HOTRawTrie trie = trie()) {
      trie.install(trie.node(new int[] {0, 6}, new int[] {0b00, 0b01, 0b10}, inFront(trie, front),
          trie.leaf(32_000, "2200", "2a00"), trie.leaf(0, "8000")));
      splitAndGoOn(trie);
    }
  }

  /**
   * An empty leaf below a node is structural corruption: there is no key to ask, so nothing is
   * folded.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anEmptyLeafInFrontRefusesTheInsert(final boolean alone) {
    try (HOTRawTrie trie = trie()) {
      final PageReference split = trie.leaf(32_000, "2200", "2a00");
      final PageReference behind = trie.leaf(0, "8000");
      trie.install(alone
          ? trie.node(new int[] {0, 6}, new int[] {0b00, 0b01, 0b10}, trie.leaf(1), split, behind)
          : trie.node(new int[] {0, 6, 7}, new int[] {0b000, 0b001, 0b010, 0b100}, trie.leaf(1),
              inFront(trie, "0100 2100"), split, behind));
      assertThrows(RuntimeException.class, () -> trie.put(key("2a01"), value(32_000, 2)));
    }
  }

  /**
   * With a leaf in front of the empty one there is a first key, and the insert succeeds. The last key
   * is missing, so the halves are not folded into the node: they get one of their own.
   */
  @Test
  void anEmptyLeafBehindAnotherInFrontKeepsTheHalvesApart() {
    try (HOTRawTrie trie = trie()) {
      trie.install(trie.node(new int[] {0, 6, 7}, new int[] {0b000, 0b001, 0b010, 0b100}, inFront(trie, "0000"),
          trie.leaf(1), trie.leaf(32_000, "2200", "2a00"), trie.leaf(0, "8000")));
      trie.put(key("2a01"), value(32_000, 2));
      trie.check();
      assertEquals(4, trie.childrenOfRoot());
    }
  }

  /** The first leaf in front has no such key, the second one has. */
  @ParameterizedTest
  @ValueSource(strings = {"0900 2100", "0900", "0100 2100"})
  void twoLeavesAreInFront(final String second) {
    try (HOTRawTrie trie = trie()) {
      trie.install(trie.node(new int[] {0, 6, 7}, new int[] {0b000, 0b001, 0b010, 0b100}, inFront(trie, "0000"),
          inFront(trie, second), trie.leaf(32_000, "2200", "2a00"), trie.leaf(0, "8000")));
      splitAndGoOn(trie);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"0800 2000", "0800", "0000 0800 2000", "0000 0800", "0000 2000"})
  void theNodeHasTheSplitBitForOtherChildren(final String front) {
    try (HOTRawTrie trie = trie()) {
      trie.install(trie.node(new int[] {0, 4, 6}, new int[] {0b000, 0b001, 0b100, 0b110}, inFront(trie, front),
          trie.leaf(32_000, "2200", "2a00"), trie.leaf(0, "8000"), trie.leaf(0, "8800")));
      splitAndGoOn(trie);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"0800 2000", "0800", "0000 0800 2000", "0000 0800", "0000 2000"})
  void aFullNodeHasTheSplitBitForOtherChildren(final String front) {
    try (HOTRawTrie trie = trie()) {
      final PageReference[] children = new PageReference[32];
      final int[] partials = new int[32];
      children[0] = inFront(trie, front);
      children[1] = trie.leaf(32_000, "2200", "2a00");
      partials[1] = 0b001_00000;
      for (int i = 0; i < 29; i++) {
        children[2 + i] = trie.leaf(0, "80%02x".formatted(i << 3));
        partials[2 + i] = 0b100_00000 | i;
      }
      children[31] = trie.leaf(0, "8800");
      partials[31] = 0b110_00000;
      trie.install(trie.node(new int[] {0, 4, 6, 8, 9, 10, 11, 12}, partials, children));
      splitAndGoOn(trie);
    }
  }
}
