/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An insert which makes a node hangs children it never read below it. The writer refuses the insert
 * before its pages enter the transaction log if one of those children is not where it was, or if a
 * child the insert made is not where its keys belong; it reads no child for that which the insert
 * did not make or change.
 *
 * <p>
 * Each case here lets a real insert split a leaf below a node of stored leaves and then spoils the
 * node the insert made, at the seam where the handler has published it and nothing is in the log
 * yet: the damage a handler with a defect would do. The exhaustive checks are off, as in
 * production.
 * </p>
 */
@Verifies("FMT-311")
@ResourceLock("HOT_STRUCTURAL_PUBLICATION_TEST_HOOK")
final class HOTInsertConservationTest {
  /** Three values of this size fit a leaf page; a fourth splits it. */
  static final int VALUE = 20_000;

  /** Twelve keys, so the root holds four leaves or more before the insert. */
  private static final String[] STORED = {"10", "20", "30", "40", "50", "60", "70", "80", "90", "a0", "b0", "c0"};

  /** A key between two stored ones: its leaf is full and has to be split. */
  static final String INSERTED = "25";

  @TempDir
  private Path directory;

  /** Leaves of a refused insert, which never gave them to the log; the test closes them. */
  private final List<HOTLeafPage> madeLeaves = new ArrayList<>(3);

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void anInsertWhichKeepsWhatItDidNotChangeIsTaken() {
    try (HOTRawTrie trie = stored()) {
      final int[] publications = new int[1];
      try {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> publications[0]++);
        trie.put(HOTRawTrie.key(INSERTED), HOTRawTrie.value(VALUE, 99));
      } finally {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
      }
      assertTrue(publications[0] > 0, "the insert has to make a node, or the other cases spoil nothing");
      trie.check();
      trie.commit();
    }
  }

  @Test
  void twoUntouchedChildrenSwappedAreRefused() {
    refused("children it did not change stand in another order", node -> {
      final int first = untouchedPair(node);
      final PageReference[] children = children(node);
      children[first] = node.getChildReference(first + 1);
      children[first + 1] = node.getChildReference(first);
      return rebuilt(node, children, node.getPartialKeysRef().clone());
    });
  }

  @Test
  void anUntouchedChildDroppedIsRefused() {
    refused("a leaf it did not change is gone", node -> {
      final int dropped = untouchedPair(node) + 1;
      final int count = node.getNumChildren();
      final PageReference[] children = new PageReference[count - 1];
      final int[] partials = new int[count - 1];
      for (int slot = 0, target = 0; slot < count; slot++) {
        if (slot != dropped) {
          children[target] = node.getChildReference(slot);
          partials[target++] = node.getPartialKeysRef()[slot];
        }
      }
      return rebuilt(node, children, partials);
    });
  }

  @Test
  void anUntouchedChildDoubledIsRefused() {
    refused("one child twice", node -> {
      // Nothing is missing and nothing has moved: the last child stands there a second time, behind
      // itself, under a partial key which keeps the keys of the node ascending.
      final int count = node.getNumChildren();
      final PageReference last = node.getChildReference(count - 1);
      assertFalse(isMade(last), "the last child has to be a stored leaf");
      final PageReference[] children = Arrays.copyOf(children(node), count + 1);
      children[count] = last;
      final int[] partials = Arrays.copyOf(node.getPartialKeysRef(), count + 1);
      partials[count] = partials[count - 1] | Integer.lowestOneBit(~partials[count - 1]);
      assertTrue(Integer.compareUnsigned(partials[count], partials[count - 1]) > 0);
      return rebuilt(node, children, partials);
    });
  }

  @Test
  void aWrongPartialKeyOfAnUnreadChildIsRefused() {
    refused("does not stand where its keys lead", node -> {
      final int[] partials = node.getPartialKeysRef().clone();
      final int count = node.getNumChildren();
      for (int slot = 1; slot < count; slot++) {
        if (!isMade(node.getChildReference(slot)) && !isMade(node.getChildReference(slot - 1))) {
          for (int bit = 1; bit != 0 && Integer.compareUnsigned(bit, partials[count - 1]) <= 0; bit <<= 1) {
            final int changed = partials[slot] ^ bit;
            if (Integer.compareUnsigned(changed, partials[slot - 1]) > 0
                && (slot == count - 1 || Integer.compareUnsigned(changed, partials[slot + 1]) < 0)) {
              partials[slot] = changed;
              return rebuilt(node, children(node), partials);
            }
          }
        }
      }
      throw new AssertionError("no partial key of an unread child can be changed and keep the keys ascending");
    });
  }

  @Test
  void aMadeChildInTheWrongOrderIsRefused() {
    refused("a node it made is out of order", node -> {
      final int made = made(node);
      assertTrue(isMade(node.getChildReference(made + 1)), "a split leaf leaves two leaves side by side");
      final PageReference[] children = children(node);
      children[made] = node.getChildReference(made + 1);
      children[made + 1] = node.getChildReference(made);
      return rebuilt(node, children, node.getPartialKeysRef().clone());
    });
  }

  @Test
  void aMadeChildInTheWrongBranchIsRefused() {
    refused("a node it made is out of order", node -> {
      // The upper half of the split leaf changes places with the stored leaf behind it: each then
      // hangs in the branch of the other.
      final int upper = made(node) + 1;
      assertTrue(upper + 1 < node.getNumChildren() && !isMade(node.getChildReference(upper + 1)),
          "a stored leaf has to stand behind the split one");
      final PageReference[] children = children(node);
      children[upper] = node.getChildReference(upper + 1);
      children[upper + 1] = node.getChildReference(upper);
      return rebuilt(node, children, node.getPartialKeysRef().clone());
    });
  }

  @Test
  void aKeyWhichTheInsertLostIsRefused() {
    try (HOTRawTrie trie = stored()) {
      final long unreadable = AbstractHOTIndexWriter.STRUCTURAL_PUT_NOT_READABLE.get();
      final IllegalStateException refusal = spoiled(trie, node -> {
        // The half which holds the new key gives it up again: every page is in order, one key is not there.
        for (int slot = 0; slot < node.getNumChildren(); slot++) {
          if (isMade(node.getChildReference(slot)) && node.getChildReference(slot).getPage() instanceof HOTLeafPage leaf
              && leaf.findEntry(HOTRawTrie.key(INSERTED)) >= 0) {
            final HOTLeafPage empty = new HOTLeafPage(leaf.getPageKey(), leaf.getRevision(), IndexType.PROJECTION);
            madeLeaves.add(empty);
            node.getChildReference(slot).setPage(empty);
            return node;
          }
        }
        throw new AssertionError("no leaf the insert made holds its key");
      });
      assertEquals(unreadable + 1, AbstractHOTIndexWriter.STRUCTURAL_PUT_NOT_READABLE.get(), refusal.getMessage());
      assertSame(refusal, trie.refusedCommit(), "the transaction has to end with the refusal");
    }
  }

  /**
   * The insert is refused where its pages have not entered the log, with a refusal which says
   * {@code why}.
   */
  private void refused(final String why, final UnaryOperator<HOTIndirectPage> damage) {
    try (HOTRawTrie trie = stored()) {
      final long refusedBefore = AbstractHOTIndexWriter.STRUCTURAL_CONSERVATION_FAILURE.get();
      final IllegalStateException refusal = spoiled(trie, damage);
      assertTrue(refusal.getMessage().contains(why), refusal.getMessage());
      assertEquals(refusedBefore + 1, AbstractHOTIndexWriter.STRUCTURAL_CONSERVATION_FAILURE.get(),
          "refused before a page of the insert entered the log: " + refusal.getMessage());
      assertSame(refusal, trie.refusedCommit(), "the transaction has to end with the refusal");
    }
  }

  private IllegalStateException spoiled(final HOTRawTrie trie, final UnaryOperator<HOTIndirectPage> damage) {
    assertFalse(AbstractHOTIndexWriter.exhaustiveStructuralChecks(), "production runs without the exhaustive checks");
    final PageReference root = trie.rootReference();
    final int[] publications = new int[1];
    try {
      AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> {
        if (publications[0]++ > 0) {
          return;
        }
        // Published and not yet in the log: the root reference holds the node the insert made.
        final HOTIndirectPage published = (HOTIndirectPage) root.getPage();
        for (int slot = 0; slot < published.getNumChildren(); slot++) {
          if (isMade(published.getChildReference(slot))
              && published.getChildReference(slot).getPage() instanceof HOTLeafPage leaf) {
            madeLeaves.add(leaf);
          }
        }
        root.setPage(damage.apply(published));
      });
      return assertThrows(IllegalStateException.class,
          () -> trie.putUnrecorded(HOTRawTrie.key(INSERTED), HOTRawTrie.value(VALUE, 99)));
    } finally {
      AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
      assertEquals(1, publications[0], "the insert has to publish one node");
      for (final HOTLeafPage leaf : madeLeaves) {
        if (!leaf.isClosed()) {
          leaf.close();
        }
      }
    }
  }

  /** Twelve keys in leaves below one node, committed: every leaf is a stored page nobody has read. */
  private HOTRawTrie stored() {
    return stored(directory);
  }

  /**
   * The trie of {@link #stored()} in {@code directory}, for the allocation budget of the comparison.
   */
  static HOTRawTrie stored(final Path directory) {
    final HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL);
    for (int i = 0; i < STORED.length; i++) {
      trie.put(HOTRawTrie.key(STORED[i]), HOTRawTrie.value(VALUE, i + 1));
    }
    trie.commit();
    return trie;
  }

  private HOTIndirectPage rebuilt(final HOTIndirectPage node, final PageReference[] children, final int[] partials) {
    return HOTBulkBuilder.assembleIndirect(node.getDiscriminativeBits(), partials, children, node.getHeight(),
        node.getRevision(), IndexType.PROJECTION, () -> node.getPageKey());
  }

  private static PageReference[] children(final HOTIndirectPage node) {
    final PageReference[] children = new PageReference[node.getNumChildren()];
    for (int slot = 0; slot < children.length; slot++) {
      children[slot] = node.getChildReference(slot);
    }
    return children;
  }

  /** A reference neither the store nor the log knows: the insert made the page it holds. */
  private static boolean isMade(final PageReference reference) {
    return reference.getKey() < 0 && reference.getLogKey() < 0;
  }

  /** The first child the insert made. */
  private static int made(final HOTIndirectPage node) {
    for (int slot = 0; slot < node.getNumChildren(); slot++) {
      if (isMade(node.getChildReference(slot))) {
        return slot;
      }
    }
    throw new AssertionError("the insert made no child of the published node");
  }

  /** The first of two neighbours which the insert neither made nor changed. */
  private static int untouchedPair(final HOTIndirectPage node) {
    for (int slot = node.getNumChildren() - 2; slot >= 0; slot--) {
      final PageReference first = node.getChildReference(slot);
      final PageReference second = node.getChildReference(slot + 1);
      if (first.getKey() >= 0 && first.getLogKey() < 0 && second.getKey() >= 0 && second.getLogKey() < 0) {
        return slot;
      }
    }
    throw new AssertionError("no two stored children stand side by side");
  }
}
