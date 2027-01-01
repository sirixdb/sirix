/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.page.ValuePageImages.SubTrie;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.util.SortedMap;
import java.util.TreeMap;

import static io.sirix.page.ReferenceBlockImages.fragment;
import static io.sirix.page.ReferenceBlockImages.reference;
import static io.sirix.page.ValuePageImages.decode;
import static io.sirix.page.ValuePageImages.encode;
import static io.sirix.page.ValuePageImages.image;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-274: arbitrary sub-tries against the model, and damaged images. */
@Verifies("FMT-274")
final class ValuePagePropertyTest {

  /**
   * The root of a sub-trie: an indirect page or the record page itself, then with older fragments.
   */
  private static Arbitrary<PageReference> roots() {
    final Arbitrary<Long> keys = Arbitraries.longs().between(1, 1L << 45).map(frame -> frame << 3);
    final Arbitrary<Long> hashes = Arbitraries.longs();
    return Combinators.combine(keys, hashes, Arbitraries.integers().between(0, 5),
        Arbitraries.integers().between(6, 1 << 20)).as((key, hash, fragments, revision) -> {
          final PageReference root = reference(key, hash);
          for (int older = 1; older <= fragments; older++) {
            fragment(root, revision - older, Math.max(8, key - 8L * older));
          }
          return root;
        });
  }

  private static Arbitrary<SubTrie> subTrie() {
    final Arbitrary<Long> largestKeys =
        Arbitraries.integers()
                   .between(0, 62)
                   .flatMap(bits -> Arbitraries.longs().between(1L << bits, (1L << bits) - 1 + (1L << bits)));
    return Combinators.combine(roots(), largestKeys, Arbitraries.integers().between(0, 6))
                      .as((root, largestKey, height) -> new SubTrie(root, largestKey,
                          Math.min(height, levelsFor(largestKey))));
  }

  /**
   * The levels above the record page of {@code key}, by division: 1024 records and 1024 references
   * each.
   */
  private static int levelsFor(final long key) {
    int levels = 0;
    for (long page = key / 1024; page > 0; page /= 1024) {
      levels++;
    }
    return levels;
  }

  @Provide
  Arbitrary<SortedMap<Integer, SubTrie>> pages() {
    return Combinators.combine(Arbitraries.integers().between(1, 3), subTrie(), subTrie())
                      .as((present, tables, values) -> {
                        final TreeMap<Integer, SubTrie> subTries = new TreeMap<>();
                        if ((present & 1) != 0) {
                          subTries.put(0, tables);
                        }
                        if ((present & 2) != 0) {
                          subTries.put(1, values);
                        }
                        return subTries;
                      });
  }

  @Property(tries = 500)
  void aPageSaysWhatWasWritten(@ForAll("pages") final SortedMap<Integer, SubTrie> subTries) throws IOException {
    final byte[] stored = image(subTries);
    final ValuePage page = decode(stored);
    assertEquals(subTries.size(), page.getReferences().size());
    for (int number = 0; number < 2; number++) {
      final SubTrie subTrie = subTries.get(number);
      if (subTrie == null) {
        assertNull(page.getSubTrieReference(number));
        assertEquals(0, page.getLargestKey(number));
        assertEquals(0, page.getHeight(number));
        continue;
      }
      final PageReference root = page.getSubTrieReference(number);
      assertEquals(subTrie.root().getKey(), root.getKey());
      assertEquals(subTrie.root().getHashAsLong(), root.getHashAsLong());
      assertEquals(subTrie.root().getPageFragments(), root.getPageFragments());
      assertEquals(subTrie.largestKey(), page.getLargestKey(number));
      assertEquals(subTrie.height(), page.getHeight(number));
    }
    assertArrayEquals(stored, encode(page));
    assertArrayEquals(stored, encode(new ValuePage(page)));
  }

  @Property(tries = 300)
  void aPageWithAnotherSubTrieIsRefused(@ForAll("pages") final SortedMap<Integer, SubTrie> subTries,
      @ForAll("later") final int number) {
    final TreeMap<Integer, SubTrie> later = new TreeMap<>(subTries);
    later.put(number, new SubTrie(reference(1 << 13, 7), 1, 0));
    final byte[] image = image(later);
    final String message = assertThrows(IllegalStateException.class, () -> decode(image)).getMessage();
    assertTrue(message.contains("Unknown sub-trie " + number + " "), message);
  }

  @Provide
  Arbitrary<Integer> later() {
    return Arbitraries.oneOf(Arbitraries.integers().between(2, 40),
        Arbitraries.integers().between(2, Short.MAX_VALUE * 8 - 1));
  }

  @Property(tries = 1000)
  void damageIsRefusedOrMakesAnotherPageWithinTheLimits(@ForAll("pages") final SortedMap<Integer, SubTrie> subTries,
      @ForAll final int where, @ForAll final byte what) throws IOException {
    final byte[] damaged = image(subTries);
    damaged[3 + Math.floorMod(where, damaged.length - 3)] = what;
    final ValuePage page;
    try {
      page = decode(damaged);
    } catch (final IllegalStateException | IndexOutOfBoundsException _) {
      return;
    }
    for (int number = 0; number < 2; number++) {
      final boolean present = page.getSubTrieReference(number) != null;
      assertEquals(present, page.getLargestKey(number) > 0);
      assertTrue(page.getHeight(number) <= levelsFor(page.getLargestKey(number)));
    }
    assertArrayEquals(damaged, encode(page));
  }
}
