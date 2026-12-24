/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.settings;

import io.sirix.page.PageFragments;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The fragment chain a commit leaves on the reference of a HOT leaf, for each strategy and window.
 */
final class VersioningTypeFragmentChainTest {

  private static final long HEAD = 9_000L;
  private static final PageFragments CHAIN = PageFragments.of(10, 1_000L).append(9, 900L);

  private static PageReference reference(final PageFragments chain) {
    return new PageReference().setKey(HEAD).setPageFragments(chain);
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aLeafThatWasNeverStoredHasNoChain(final VersioningType versioning) {
    final PageReference reference = new PageReference();
    assertFalse(versioning.bumpHOTPageFragmentChain(reference, 11, 12, 3));
    assertEquals(PageFragments.EMPTY, reference.getPageFragments());
  }

  @Test
  void fullVersioningKeepsNoChain() {
    final PageReference reference = reference(PageFragments.EMPTY);
    assertFalse(VersioningType.FULL.bumpHOTPageFragmentChain(reference, 11, 12, 3));
    assertEquals(PageFragments.EMPTY, reference.getPageFragments());
  }

  /**
   * The newest window - 1 images, the one just replaced first; the oldest falls out, nothing is
   * rewritten.
   */
  @Test
  void slidingSnapshotKeepsTheNewestImagesOfTheWindow() {
    final PageFragments prior = PageFragments.of(11, HEAD);
    final PageFragments[] expected = {PageFragments.EMPTY, prior, prior.append(10, 1_000L),
        prior.append(10, 1_000L).append(9, 900L), prior.append(10, 1_000L).append(9, 900L)};
    for (int window = 1; window <= expected.length; window++) {
      final PageReference reference = reference(CHAIN);
      assertFalse(VersioningType.SLIDING_SNAPSHOT.bumpHOTPageFragmentChain(reference, 11, 12, window));
      assertEquals(expected[window - 1], reference.getPageFragments(), "window " + window);
    }
  }

  /** A chain that would not fit the window is dropped and the whole leaf is written. */
  @Test
  void incrementalWritesTheWholeLeafWhenTheChainIsFull() {
    for (int window = 1; window <= 5; window++) {
      final PageReference reference = reference(CHAIN);
      final boolean whole = VersioningType.INCREMENTAL.bumpHOTPageFragmentChain(reference, 11, 12, window);
      assertEquals(window <= 3, whole, "window " + window);
      assertEquals(whole
          ? PageFragments.EMPTY
          : PageFragments.of(11, HEAD).append(10, 1_000L).append(9, 900L), reference.getPageFragments());
    }
  }

  /** The last whole image stays the only fragment until it is a window of revisions old. */
  @ParameterizedTest
  @CsvSource({"3, 11, false", "3, 12, false", "3, 13, true", "3, 14, true", "2, 11, false", "2, 12, true",
      "1, 11, true"})
  void differentialWritesTheWholeLeafOnceTheWindowHasPassed(final int window, final int revision,
      final boolean expected) {
    final PageFragments anchor = PageFragments.of(10, 1_000L);
    final PageReference reference = reference(anchor);
    assertEquals(expected,
        VersioningType.DIFFERENTIAL.bumpHOTPageFragmentChain(reference, revision - 1, revision, window));
    assertEquals(expected
        ? PageFragments.EMPTY
        : anchor, reference.getPageFragments());
  }

  @Test
  void differentialAnchorsItsFirstDeltaToTheImageItReplaces() {
    final PageReference reference = reference(PageFragments.EMPTY);
    assertFalse(VersioningType.DIFFERENTIAL.bumpHOTPageFragmentChain(reference, 4, 90, 3));
    assertEquals(PageFragments.of(4, HEAD), reference.getPageFragments());
    final PageReference withoutWindow = reference(PageFragments.EMPTY);
    assertTrue(VersioningType.DIFFERENTIAL.bumpHOTPageFragmentChain(withoutWindow, 4, 5, 1));
    assertEquals(PageFragments.EMPTY, withoutWindow.getPageFragments());
  }
}
