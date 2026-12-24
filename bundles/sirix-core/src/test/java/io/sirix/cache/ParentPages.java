/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.page.IndirectPage;
import io.sirix.page.PageFragments;
import io.sirix.page.PageReference;

import jdk.incubator.vector.ByteVector;

import java.util.Arrays;

/** Parent pages of a chosen size, shaped as storage hands them out. */
final class ParentPages {

  private ParentPages() {
    throw new AssertionError("no instances");
  }

  /** An indirect page with {@code children} references of {@code fragments} older fragments each. */
  static IndirectPage indirectPage(final int children, final int fragments) {
    final IndirectPage page = new IndirectPage();
    for (int i = 0; i < children; i++) {
      page.getOrCreateReference(i).setKey(4096L * (i + 1)).setPageFragments(fragments(i, fragments));
    }
    return page;
  }

  /** An indirect page of a HOT trie that tells its children apart by {@code bits} bits. */
  static HOTIndirectPage hotIndirectPage(final int children, final int bits) {
    final int[] bitPositions = new int[bits];
    Arrays.setAll(bitPositions, i -> i * 9);
    final int[] partialKeys = new int[children];
    Arrays.setAll(partialKeys, i -> i);
    final PageReference[] references = new PageReference[children];
    Arrays.setAll(references, i -> new PageReference().setKey(4096L * (i + 1)).setPageFragments(fragments(i, 2)));
    return HOTIndirectPage.createFoldedNode(1L, 1, 1, bitPositions, bits, partialKeys, references, children,
        new int[ByteVector.SPECIES_256.length()]);
  }

  private static PageFragments fragments(final int child, final int count) {
    PageFragments fragments = PageFragments.EMPTY;
    for (int i = 0; i < count; i++) {
      fragments = fragments.append(count - i, 1L << 33 | (long) child * count + i);
    }
    return fragments;
  }
}
