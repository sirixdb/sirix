/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import net.jqwik.api.lifecycle.AddLifecycleHook;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * FMT-309, "a one-bit names a branch": a part cut from a node is the node which the keys of that
 * part make on their own. A trie over given keys has one form, so the model builds it from the
 * keys: split them at the first bit in which they differ, a one to the upper side, and go on in
 * both sides.
 */
@Verifies("FMT-309")
@AddLifecycleHook(ExhaustiveStructuralChecks.class)
final class HOTNodeCutPropertyTest {
  private static final int REVISION = 1;

  private record Node(int[] bits, int[] partials) {
  }

  /** The node over ascending 16-bit keys, one to a child. */
  private static Node nodeOver(final int... keys) {
    final int[] masks = new int[keys.length];
    branch(keys, masks, 0, keys.length);
    int used = 0;
    for (final int mask : masks) {
      used |= mask;
    }
    final int[] bits = new int[Integer.bitCount(used)];
    final int[] partials = new int[keys.length];
    int column = 0;
    for (int bit = 0; bit < Short.SIZE; bit++) {
      final int weight = 0x8000 >>> bit;
      if ((used & weight) != 0) {
        bits[column++] = bit;
        for (int i = 0; i < keys.length; i++) {
          partials[i] = partials[i] << 1 | ((masks[i] & weight) != 0
              ? 1
              : 0);
        }
      }
    }
    return new Node(bits, partials);
  }

  private static void branch(final int[] keys, final int[] masks, final int from, final int to) {
    if (to - from < 2) {
      return;
    }
    final int bit = Integer.highestOneBit(keys[from] ^ keys[to - 1]);
    int upper = from;
    while ((keys[upper] & bit) == 0) {
      upper++;
    }
    for (int i = upper; i < to; i++) {
      masks[i] |= bit;
    }
    branch(keys, masks, from, upper);
    branch(keys, masks, upper, to);
  }

  /** Every cut through a child, whose part on this side of the cut is a new child or nothing. */
  @Property(tries = 400)
  void aPartOfANodeIsTheNodeOfItsKeys(
      @ForAll @Size(min = 2, max = 32) final Set<@IntRange(max = 0xFFFF) Integer> chosen) {
    final int[] keys = new TreeSet<>(chosen).stream().mapToInt(Integer::intValue).toArray();
    final AtomicLong pageKeys = new AtomicLong(1);
    try (HOTLeafPage leaf = new HOTLeafPage(0, REVISION, IndexType.PROJECTION)) {
      final PageReference[] children = new PageReference[keys.length];
      Arrays.setAll(children, i -> referenceTo(leaf));
      final PageReference replacement = referenceTo(leaf);
      final Node whole = nodeOver(keys);
      final HOTIndirectPage node = HOTBulkBuilder.assembleIndirect(whole.bits, whole.partials, children, 1, REVISION,
          IndexType.PROJECTION, pageKeys::incrementAndGet);
      for (int cut = 0; cut < keys.length; cut++) {
        check(node, keys, 0, cut + 1, cut, replacement, pageKeys);
        check(node, keys, 0, cut + 1, cut, null, pageKeys);
        check(node, keys, cut, keys.length, cut, replacement, pageKeys);
        check(node, keys, cut, keys.length, cut, null, pageKeys);
      }
    }
  }

  private static PageReference referenceTo(final HOTLeafPage leaf) {
    final PageReference reference = new PageReference();
    reference.setPage(leaf);
    return reference;
  }

  private static void check(final HOTIndirectPage node, final int[] keys, final int from, final int to, final int cut,
      final PageReference replacement, final AtomicLong pageKeys) {
    final PageReference part = HOTIncrementalInsert.compressChildSliceReplacing(node, from, to, cut, replacement,
        REVISION, IndexType.PROJECTION, pageKeys::incrementAndGet);
    final int first = replacement == null && cut == from
        ? from + 1
        : from;
    final int end = replacement == null && cut == to - 1
        ? to - 1
        : to;
    if (first >= end) {
      assertNull(part);
      return;
    }
    final PageReference[] expected = new PageReference[end - first];
    Arrays.setAll(expected, i -> first + i == cut
        ? replacement
        : node.getChildReference(first + i));
    if (expected.length == 1) {
      assertSame(expected[0], part);
      return;
    }
    final Node model = nodeOver(Arrays.copyOfRange(keys, first, end));
    final HOTIndirectPage actual = (HOTIndirectPage) part.getPage();
    assertArrayEquals(model.bits, HOTIncrementalInsert.discriminativeBits(actual));
    for (int i = 0; i < expected.length; i++) {
      assertSame(expected[i], actual.getChildReference(i));
    }
    assertArrayEquals(model.partials, Arrays.copyOf(actual.getPartialKeysRef(), expected.length));
  }
}
