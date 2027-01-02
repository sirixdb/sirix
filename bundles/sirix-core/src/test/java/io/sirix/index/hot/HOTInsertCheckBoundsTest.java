/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-311: how far the checks of an insert go, asked of the functions themselves. Which pages they
 * read (clauses 2, 3 and 5), how deep they follow a part (clause 4), what they answer for a page
 * which is not there, and what they leave behind (clause 6).
 *
 * <p>
 * {@link HOTInsertDamagedPartTest} shows the refusals on whole inserts. A route holds 64 nodes and
 * no stored trie is deeper, so the depths asked here are given to the functions by hand, on pages
 * of a real trie.
 * </p>
 *
 * <p>
 * Isolated: the cases count routing steps and pages read, and the switch of the exhaustive checks
 * belongs to the process.
 * </p>
 */
@Verifies("FMT-311")
@Isolated
@ResourceLock("HOT_STRUCTURAL_PUBLICATION_TEST_HOOK")
final class HOTInsertCheckBoundsTest {
  /** Six leaves below one node; the key 25 splits the first of them. */
  private static final String[] STORED = {"10", "20", "30", "48", "58", "60", "70", "80", "88", "b0", "b8", "c8"};

  private static final String GAP = "00".repeat(256);

  /** Two nodes of two leaves each below a root on the key bit 0. */
  private static final String[] NODES = {"10" + GAP + "10", "10" + GAP + "20", "10" + GAP + "30", "10" + GAP + "48",
      "10" + GAP + "58", "90" + GAP + "10", "90" + GAP + "20", "90" + GAP + "30", "90" + GAP + "48", "90" + GAP + "58"};

  private static final String TOO_DEEP = "the replaced part is deeper than a HOT trie";

  @TempDir
  private Path directory;

  /** Leaves a case made by hand; no log holds them, so the case closes them. */
  private final List<HOTLeafPage> leaves = new ArrayList<>();

  @AfterEach
  void closeAndClearCaches() {
    for (final HOTLeafPage leaf : leaves) {
      if (!leaf.isClosed()) {
        leaf.close();
      }
    }
    Databases.clearGlobalCaches();
  }

  // ---- clause 3: the height of the tallest child of a node which is folded into or split

  @Test
  void theTallestChildIsKnownWithoutAPageWhereNoPageCanChangeIt() {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      final PageReference leaf = leaf(trie, "10");
      final PageReference low = node(trie, 1);
      final PageReference tall = node(trie, 2);
      final PageReference unread = new PageReference();
      // Every page in memory: the answer is what the pages say, whatever the node held before.
      assertEquals(0, HOTIncrementalInsert.heightOfTallest(children(leaf, leaf), 1));
      assertEquals(0, HOTIncrementalInsert.heightOfTallest(children(leaf, leaf), 3));
      assertEquals(2, HOTIncrementalInsert.heightOfTallest(children(leaf, tall, low), 3));
      // A node of height 1 holds leaves only: a child without its page is a leaf.
      assertEquals(0, HOTIncrementalInsert.heightOfTallest(children(unread, leaf), 1));
      assertEquals(0, HOTIncrementalInsert.heightOfTallest(children(unread, unread), 1));
      // A child of a node of height 3 is at most 2 high: one of that height in memory settles it.
      assertEquals(2, HOTIncrementalInsert.heightOfTallest(children(unread, tall, leaf), 3));
      assertEquals(1, HOTIncrementalInsert.heightOfTallest(children(low, unread), 2));
      // Otherwise the child without its page may be the tallest, and nothing is answered.
      assertUnresolved(children(unread, low, leaf), 3);
      assertUnresolved(children(leaf, unread), 2);
      assertUnresolved(children(unread, unread), 2);
    }
  }

  private static void assertUnresolved(final PageReference[] children, final int sourceHeight) {
    final IllegalStateException refusal =
        assertThrows(IllegalStateException.class, () -> HOTIncrementalInsert.heightOfTallest(children, sourceHeight));
    assertEquals("HOT structural height requires a resolved child page", refusal.getMessage());
  }

  /**
   * FMT-233: a leaf holds at most 512 entries, so a leaf which holds them takes no further key in
   * place, whatever room its page has left.
   */
  @Test
  @Verifies("FMT-233")
  void aLeafOf512EntriesTakesNoFurtherKeyInPlace() throws ReflectiveOperationException {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      final HOTLeafPage leaf = trie.assembleLeaf();
      leaves.add(leaf);
      final byte[] value = {1};
      for (int entry = 0; entry < HOTLeafPage.MAX_ENTRIES - 1; entry++) {
        assertTrue(leaf.put(new byte[] {(byte) (entry >>> 8), (byte) entry}, value));
      }
      final byte[] further = {2, 0};
      assertEquals(true, trie.asked("leafTakesKeyInPlace", leaf, further, value), "511 entries and room for one");
      assertTrue(leaf.put(new byte[] {1, (byte) 0xff}, value));
      assertEquals(512, leaf.getEntryCount());
      assertEquals(false, trie.asked("leafTakesKeyInPlace", leaf, further, value), "512 entries");
    }
  }

  /**
   * FMT-233: the keys of a leaf share a prefix which is stored once. A key which is that prefix and
   * no more keeps it and is taken in place; a key which is shorter or differs in it is not.
   */
  @Test
  @Verifies("FMT-233")
  void aLeafTakesAKeyInPlaceOnlyIfTheKeyKeepsThePrefixOfTheLeaf() throws ReflectiveOperationException {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      final HOTLeafPage leaf = (HOTLeafPage) leaf(trie, "aabb01", "aabb02").getPage();
      assertEquals(2, leaf.getCommonPrefixLen(), "the two keys share aa bb");
      final byte[] value = {1};
      assertEquals(true, trie.asked("leafTakesKeyInPlace", leaf, HOTRawTrie.key("aabb03"), value));
      assertEquals(true, trie.asked("leafTakesKeyInPlace", leaf, HOTRawTrie.key("aabb"), value), "the prefix itself");
      assertEquals(false, trie.asked("leafTakesKeyInPlace", leaf, HOTRawTrie.key("aa"), value), "shorter");
      assertEquals(false, trie.asked("leafTakesKeyInPlace", leaf, HOTRawTrie.key("aacc01"), value), "another prefix");
    }
  }

  // ---- clauses 2 and 5: what the checks read with the switch and without it

  @Test
  void theSwitchAnswersWhatItWasBefore() {
    final boolean before = AbstractHOTIndexWriter.setExhaustiveStructuralChecks(true);
    try {
      assertTrue(AbstractHOTIndexWriter.setExhaustiveStructuralChecks(false), "it was on");
      assertFalse(AbstractHOTIndexWriter.exhaustiveStructuralChecks());
      assertFalse(AbstractHOTIndexWriter.setExhaustiveStructuralChecks(true), "it was off");
      assertTrue(AbstractHOTIndexWriter.exhaustiveStructuralChecks());
    } finally {
      AbstractHOTIndexWriter.setExhaustiveStructuralChecks(before);
    }
  }

  @Test
  void withoutTheSwitchOnlyTheLeafBesideTheMadeOnesIsReadAndWithItEveryChild() {
    assertEquals("made made in -- -- -- --", pagesAfterTheInsert(false));
    assertEquals("made made in in in in in", pagesAfterTheInsert(true));
  }

  /**
   * Which children of the node the key 25 makes hold their page after the insert: the two leaves the
   * insert made are in the log, a stored leaf is on its reference once it was read.
   */
  private String pagesAfterTheInsert(final boolean exhaustive) {
    final boolean before = AbstractHOTIndexWriter.setExhaustiveStructuralChecks(exhaustive);
    try (HOTRawTrie trie = stored(exhaustive
        ? "exhaustive"
        : "bounded", STORED)) {
      final PageReference root = trie.rootReference();
      final HOTIndirectPage[] published = new HOTIndirectPage[1];
      AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> published[0] = (HOTIndirectPage) root.getPage());
      trie.put(HOTRawTrie.key("25"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99));
      final String pages = pages(published[0]);
      trie.check();
      return pages;
    } finally {
      AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
      AbstractHOTIndexWriter.setExhaustiveStructuralChecks(before);
    }
  }

  @Test
  void anUntouchedLeafBelowANewNodeOfLeavesIsNotRead() {
    try (HOTRawTrie trie = stored("database", STORED)) {
      final PageReference root = trie.rootReference();
      final HOTIndirectPage[] published = new HOTIndirectPage[1];
      try {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> {
          // Two nodes of leaves on the key bits 1 and 2 below a root on the key bit 0, as the split of
          // a full node makes them: each leaf keeps the ones it had and its neighbours.
          final HOTIndirectPage made = (HOTIndirectPage) root.getPage();
          published[0] = made;
          final PageReference front = new PageReference();
          front.setPage(
              trie.assemble(new int[] {1, 2}, new int[] {0b00, 0b01, 0b10, 0b11}, children(made.getChildReference(0),
                  made.getChildReference(1), made.getChildReference(2), made.getChildReference(3)), 1));
          final PageReference behind = new PageReference();
          behind.setPage(trie.assemble(new int[] {1, 2}, new int[] {0b00, 0b01, 0b10},
              children(made.getChildReference(4), made.getChildReference(5), made.getChildReference(6)), 1));
          root.setPage(trie.assemble(new int[] {0}, new int[] {0, 1}, children(front, behind), 2));
        });
        trie.put(HOTRawTrie.key("25"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99));
      } finally {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
      }
      // Read for an edge: the leaf beside the two made ones, and the two leaves where the nodes meet.
      assertEquals("made made in in in -- --", pages(published[0]));
      trie.check();
      trie.commit();
    }
  }

  @Test
  void theSplitOfAFullNodeOfLeavesFoldedIntoItsParentReadsNoLeafAndNoNodeButAtItsEdges() {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      // 32 leaves below one node on the key bits 8 to 12; the first holds three values and is full, so
      // the key 1004 gets a leaf of its own, a 33rd child.
      final PageReference[] full = new PageReference[HOTIndirectPage.MAX_NODE_ENTRIES];
      final int[] partials = new int[full.length];
      full[0] = trie.leaf(HOTInsertConservationTest.VALUE, "1001", "1002", "1003");
      for (int slot = 1; slot < full.length; slot++) {
        partials[slot] = slot;
        full[slot] = trie.leaf(16, "10" + String.format("%02x", slot << 3));
      }
      // Two more nodes beside it, below a root on the key bits 0 and 1; the insert leaves their four
      // leaves below the root.
      trie.install(trie.node(new int[] {0, 1}, new int[] {0b00, 0b10, 0b11},
          trie.node(new int[] {8, 9, 10, 11, 12}, partials, full),
          trie.node(new int[] {8}, new int[] {0, 1}, trie.leaf(16, "9010"), trie.leaf(16, "9080")),
          trie.node(new int[] {8}, new int[] {0, 1}, trie.leaf(16, "d010"), trie.leaf(16, "d080"))));
      trie.reopen();
      trie.put(HOTRawTrie.key("1004"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99));
      final HOTIndirectPage root = (HOTIndirectPage) trie.page(trie.rootReference());
      assertEquals(6, root.getNumChildren(), "the two halves of the full node and four leaves");
      // Read: the leaf behind the second half, for the edge between them. No other child of the root.
      assertEquals("made made in -- -- --", pages(root));
      // Of the leaves of the full node: the full one, which the insert went to, the one behind the leaf
      // made beside it, and the two where the halves meet.
      assertEquals("in made in" + " --".repeat(13) + " in",
          pages((HOTIndirectPage) trie.page(root.getChildReference(0))));
      assertEquals("in" + " --".repeat(14) + " in", pages((HOTIndirectPage) trie.page(root.getChildReference(1))));
      trie.check();
      trie.commit();
    }
  }

  /**
   * Clause 3: a leaf which the split of a node of leaves leaves alone in its half goes up without its
   * page. It is known as a leaf there, also when the full node above is split at once. The root is
   * full and holds 31 leaves with the key bit 0 set beside a full node of leaves. That node is split
   * at the key bit 3, which the root has too, into 31 leaves and one.
   *
   * @param aloneBehind whether the leaf left alone is the last of the node, or the first
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aLeafLeftAloneByTheSplitBelowIsKnownAsALeafInTheSplitAbove(final boolean aloneBehind) {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      final int fanout = HOTIndirectPage.MAX_NODE_ENTRIES;
      final String many = aloneBehind
          ? "00"
          : "10";
      final String alone = aloneBehind
          ? "1000"
          : "0000";
      final PageReference[] below = new PageReference[fanout];
      final int[] belowPartials = new int[fanout];
      final int firstOfMany = aloneBehind
          ? 0
          : 1;
      for (int leaf = 0; leaf < fanout - 1; leaf++) {
        belowPartials[firstOfMany + leaf] = (aloneBehind
            ? 0
            : 0b100000) | leaf;
        below[firstOfMany + leaf] = leaf == 0
            ? trie.leaf(HOTInsertConservationTest.VALUE, many + "01", many + "02", many + "03")
            : trie.leaf(16, many + String.format("%02x", leaf << 3));
      }
      final int slotOfAlone = aloneBehind
          ? fanout - 1
          : 0;
      belowPartials[slotOfAlone] = aloneBehind
          ? 0b100000
          : 0;
      below[slotOfAlone] = trie.leaf(16, alone);

      final PageReference[] above = new PageReference[fanout];
      final int[] abovePartials = new int[fanout];
      above[0] = trie.node(new int[] {3, 8, 9, 10, 11, 12}, belowPartials, below);
      for (int slot = 1; slot < fanout; slot++) {
        abovePartials[slot] = 0b100000 | slot - 1;
        above[slot] = trie.leaf(16, String.format("%02x00", 0x80 | slot - 1));
      }
      trie.install(trie.node(new int[] {0, 3, 4, 5, 6, 7}, abovePartials, above));
      trie.reopen();

      trie.put(HOTRawTrie.key(many + "04"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99));

      final HOTIndirectPage root = (HOTIndirectPage) trie.page(trie.rootReference());
      assertEquals(3, root.getHeight(), "two nodes of nodes below a new root");
      final HOTIndirectPage front = (HOTIndirectPage) trie.page(root.getChildReference(0));
      assertEquals(2, front.getHeight(), "the node of 32 leaves beside the leaf left alone");
      assertEquals(2, front.getNumChildren());
      assertInstanceOf(HOTLeafPage.class, trie.page(front.getChildReference(aloneBehind
          ? 1
          : 0)));
      assertEquals(1, ((HOTIndirectPage) trie.page(root.getChildReference(1))).getHeight(), "31 leaves");
      trie.check();
      trie.commit();
    }
  }

  @Test
  void aBranchAboveAFullNodeOfHeightTwoReadsNoChildOfItButOnTheRouteAndAtTheEdge() {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      // 32 children below one node on the key bits 8 to 12: a node of two leaves and 31 leaves.
      final PageReference[] full = new PageReference[HOTIndirectPage.MAX_NODE_ENTRIES];
      final int[] partials = new int[full.length];
      full[0] = trie.node(new int[] {13}, new int[] {0, 1}, trie.leaf(16, "1001"), trie.leaf(16, "1004"));
      for (int slot = 1; slot < full.length; slot++) {
        partials[slot] = slot;
        full[slot] = trie.leaf(16, "10" + String.format("%02x", slot << 3));
      }
      trie.install(trie.node(new int[] {8, 9, 10, 11, 12}, partials, full));
      trie.reopen();
      // The key differs from every key of the node at the key bit 0, above all of its bits.
      trie.put(HOTRawTrie.key("9000"), HOTRawTrie.value(16, 99));
      final HOTIndirectPage root = (HOTIndirectPage) trie.page(trie.rootReference());
      assertEquals("in made", pages(root), "the full node whole, and the leaf of the key beside it");
      // Read: its first child, which the insert went to, and the last, for the edge to the new leaf.
      assertEquals("in" + " --".repeat(30) + " in", pages((HOTIndirectPage) trie.page(root.getChildReference(0))));
      trie.check();
      trie.commit();
    }
  }

  @Test
  void aFullNodeOfHeightTwoWhichGetsALeafBesideItBelowItsParentReadsNoChildOfItButOnTheRouteAndAtTheEdge() {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      // The same full node, now the first child of a root on the key bit 0, with a leaf behind it.
      final PageReference[] full = new PageReference[HOTIndirectPage.MAX_NODE_ENTRIES];
      final int[] partials = new int[full.length];
      full[0] = trie.node(new int[] {13}, new int[] {0, 1}, trie.leaf(16, "1001"), trie.leaf(16, "1004"));
      for (int slot = 1; slot < full.length; slot++) {
        partials[slot] = slot;
        full[slot] = trie.leaf(16, "10" + String.format("%02x", slot << 3));
      }
      trie.install(trie.node(new int[] {0}, new int[] {0, 1}, trie.node(new int[] {8, 9, 10, 11, 12}, partials, full),
          trie.leaf(16, "9010")));
      trie.reopen();
      // The key differs from every key of the full node at the key bit 4: below the bit of the root and
      // above all of the full node's. The full node is not split; it stays whole beside the new leaf.
      trie.put(HOTRawTrie.key("1800"), HOTRawTrie.value(16, 99));
      final HOTIndirectPage root = (HOTIndirectPage) trie.page(trie.rootReference());
      assertEquals(3, root.getNumChildren(), "the full node, the leaf of the key and the leaf behind them");
      assertEquals(HOTIndirectPage.MAX_NODE_ENTRIES,
          ((HOTIndirectPage) trie.page(root.getChildReference(0))).getNumChildren(), "the full node is whole");
      // Only a node which may be split is asked for its children (clause 3), and the root is not full.
      // Read: the first child of the full node, which the insert went to, and the last, for the edge to
      // the new leaf.
      assertEquals("in" + " --".repeat(30) + " in", pages((HOTIndirectPage) trie.page(root.getChildReference(0))));
      trie.check();
      trie.commit();
    }
  }

  /**
   * The children of {@code node}: one the transaction made or changed, a stored one whose page is on
   * its reference because it was read, or a stored one nobody has read.
   */
  private static String pages(final HOTIndirectPage node) {
    final StringBuilder pages = new StringBuilder();
    for (int slot = 0; slot < node.getNumChildren(); slot++) {
      final PageReference child = node.getChildReference(slot);
      pages.append(slot == 0
          ? ""
          : " ")
           .append(child.getKey() < 0 || child.getLogKey() >= 0
               ? "made"
               : child.getPage() != null
                   ? "in"
                   : "--");
    }
    return pages.toString();
  }

  // ---- clause 1.2: an edge is judged once

  @Test
  void theEdgeBetweenTwoMadeChildrenIsJudgedOnce() {
    assertTrue(VersioningType.hotMergeDiagEnabled(), "the routing steps must be counted, or the bound reads zero");
    try (HOTRawTrie trie = stored("database", STORED)) {
      final long before = HOTIndirectPage.indirectRoutingSteps();
      trie.put(HOTRawTrie.key("25"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99));
      // One step to the leaf, two for each of the two edges of the made leaves before the log (the
      // key in front and the key behind), and one for the walk of the route after it.
      assertEquals(6, HOTIndirectPage.indirectRoutingSteps() - before, "routing steps of the insert");
      trie.check();
    }
  }

  // ---- clause 1.4: the outer key of the first and of the last child

  @Test
  void aChildWithoutAKeySaysNothingOfItsOuterKey() throws ReflectiveOperationException {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      final PageReference low = leaf(trie, "10", "20");
      final PageReference high = leaf(trie, "90", "a0");
      final HOTIndirectPage inOrder = trie.assemble(new int[] {0}, new int[] {0, 1}, children(low, high), 1);
      assertEquals(false, trie.asked("outerKeyMisled", inOrder, 0, 0), "10 is led to the first child");
      assertEquals(false, trie.asked("outerKeyMisled", inOrder, 1, 1), "a0 is led to the last child");
      final HOTIndirectPage swapped = trie.assemble(new int[] {0}, new int[] {0, 1}, children(high, low), 1);
      assertEquals(true, trie.asked("outerKeyMisled", swapped, 0, 0), "90 is led to the last child");
      assertEquals(true, trie.asked("outerKeyMisled", swapped, 1, 1), "20 is led to the first child");
      final HOTIndirectPage withoutAKey =
          trie.assemble(new int[] {0}, new int[] {0, 1}, children(leaf(trie), leaf(trie)), 1);
      assertEquals(false, trie.asked("outerKeyMisled", withoutAKey, 0, 0));
      assertEquals(false, trie.asked("outerKeyMisled", withoutAKey, 1, 1));
    }
  }

  // ---- clause 1.3: whether a key of a leaf which is gone can be read in what replaced it

  @Test
  void aKeyIsReadableWhereThePartLeadsItOnPagesInMemoryToALeafWhichHoldsIt() throws ReflectiveOperationException {
    try (HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL)) {
      final String ones = "ff".repeat(9);
      final HOTLeafPage source = (HOTLeafPage) leaf(trie, ones).getPage();
      final PageReference holds = leaf(trie, "10", ones);
      final PageReference lacks = leaf(trie, "10", "20");
      assertTrue(readable(trie, holds.getPage(), source), "the part is the leaf which holds the key");
      assertFalse(readable(trie, lacks.getPage(), source), "the part is a leaf without the key");
      assertTrue(readable(trie, node(trie, 1, lacks, holds).getPage(), source), "led to the leaf which holds it");
      assertFalse(readable(trie, node(trie, 1, holds, lacks).getPage(), source), "led to a leaf without it");
      assertFalse(readable(trie, node(trie, 1, holds, new PageReference()).getPage(), source),
          "led to a child whose page is not in memory");
      final HOTIndirectPage lacksAChild = (HOTIndirectPage) node(trie, 1, holds, holds).getPage();
      lacksAChild.setChildReference(1, null);
      assertFalse(readable(trie, lacksAChild, source), "led to a child which is not there");
      // No partial key of this node is zero: it leads a key without its bits nowhere.
      final HOTIndirectPage leadsNowhere =
          trie.assemble(new int[] {0, 1}, new int[] {0b01, 0b10}, children(holds, holds), 1);
      final HOTLeafPage zero = (HOTLeafPage) leaf(trie, "00").getPage();
      assertFalse(readable(trie, leadsNowhere, zero), "led to no child");
      assertTrue(readable(trie, leadsNowhere, source), "the same node leads the other key to a leaf which holds it");
      // A route holds 64 nodes: a leaf below 64 nodes is the last page which is asked.
      assertTrue(readable(trie, below(trie, holds, 64), source), "below 64 nodes");
      assertFalse(readable(trie, below(trie, holds, 65), source), "below 65 nodes");
    }
  }

  private static boolean readable(final HOTRawTrie trie, final Object part, final HOTLeafPage source)
      throws ReflectiveOperationException {
    return (boolean) trie.asked("keyReadable", part, source, 0);
  }

  /**
   * {@code leaf} below {@code nodes} nodes, each on the next key bit with an unread child in front.
   */
  private static HOTIndirectPage below(final HOTRawTrie trie, final PageReference leaf, final int nodes) {
    PageReference child = leaf;
    HOTIndirectPage node = null;
    for (int depth = nodes - 1; depth >= 0; depth--) {
      node = trie.assemble(new int[] {depth}, new int[] {0, 1}, children(new PageReference(), child), nodes - depth);
      child = new PageReference();
      child.setPage(node);
    }
    return node;
  }

  // ---- clauses 1.3 and 4: a child of the replaced part which is not the next one of the new part

  @Test
  void aChildOfTheReplacedPartIsFollowedAsDeepAsARouteGoes() throws ReflectiveOperationException {
    try (HOTRawTrie trie = stored("database", NODES)) {
      final HOTIndirectPage root = (HOTIndirectPage) trie.page(trie.rootReference());
      final PageReference first = root.getChildReference(0);
      final HOTIndirectPage firstNode = (HOTIndirectPage) trie.page(first);
      final PageReference firstLeaf = firstNode.getChildReference(0);
      // What replaced the part: one leaf which holds the first and the last key of both leaves.
      final PageReference tookOver =
          leaf(trie, "10" + GAP + "10", "10" + GAP + "30", "10" + GAP + "48", "10" + GAP + "58");
      final Object made = tookOver.getPage();
      assertNull(trie.asked("takenOverDefect", firstLeaf, made, 0), "the keys of the leaf are in what replaced it");
      assertNull(trie.asked("takenOverDefect", firstLeaf, made, 64), "the last depth of a route");
      assertEquals(TOO_DEEP, trie.asked("takenOverDefect", firstLeaf, made, 65));
      assertNull(trie.asked("takenOverDefect", first, made, 0), "the leaves of a node are judged in its place");
      assertNull(trie.asked("takenOverDefect", first, made, 63));
      assertEquals(TOO_DEEP, trie.asked("takenOverDefect", first, made, 64), "its leaves lie one deeper");
      final String gone = (String) trie.asked("takenOverDefect", root.getChildReference(1), made, 0);
      assertTrue(gone != null && gone.startsWith("a leaf it did not change is gone"), gone);
      // A page the handler put into the old node itself is none it has to keep.
      assertNull(trie.asked("takenOverDefect", leaf(trie, "70"), made, 0));
      // A reference into a log which holds nothing under it: neither a node nor a leaf comes of it.
      final PageReference lost = new PageReference();
      lost.setLogKey(1_000_000);
      assertEquals("a child of the replaced part is gone and cannot be resolved",
          trie.asked("takenOverDefect", lost, made, 0));
    }
  }

  @Test
  void aNodeOrAKeptChildBelowTheDepthOfARouteIsRefusedOrLeftOut() throws ReflectiveOperationException {
    try (HOTRawTrie trie = stored("database", STORED)) {
      final HOTIndirectPage root = (HOTIndirectPage) trie.page(trie.rootReference());
      // A made node above two stored leaves, and one above that node and a third leaf.
      final PageReference lower = new PageReference();
      lower.setPage(trie.assemble(new int[] {1}, new int[] {0, 1},
          children(root.getChildReference(0), root.getChildReference(1)), 1));
      final HOTIndirectPage upper =
          trie.assemble(new int[] {0}, new int[] {0, 1}, children(lower, root.getChildReference(3)), 2);
      assertEquals(false, trie.asked("madeNodesMalformed", upper, 0));
      assertEquals(false, trie.asked("madeNodesMalformed", lower.getPage(), 64), "the last depth of a route");
      assertEquals(true, trie.asked("madeNodesMalformed", lower.getPage(), 65));
      assertEquals(false, trie.asked("madeNodesMalformed", upper, 63));
      assertEquals(true, trie.asked("madeNodesMalformed", upper, 64), "the node it holds lies one deeper");
      assertEquals(3, kept(trie, upper, 0), "two children of the lower node and one of the upper");
      assertEquals(3, kept(trie, upper, 63));
      assertEquals(1, kept(trie, upper, 64), "the children of the node one deeper are left out");
      assertEquals(2, kept(trie, lower.getPage(), 64));
      assertEquals(0, kept(trie, lower.getPage(), 65));
    }
  }

  /**
   * How many untouched children the writer notes below {@code page}, which stands at {@code depth}.
   */
  private static int kept(final HOTRawTrie trie, final Object page, final int depth)
      throws ReflectiveOperationException {
    final Field count = AbstractHOTIndexWriter.class.getDeclaredField("keptCount");
    count.setAccessible(true);
    final Field writer = HOTRawTrie.class.getDeclaredField("writer");
    writer.setAccessible(true);
    count.setInt(writer.get(trie), 0);
    trie.asked("collectKept", page, depth);
    final int kept = count.getInt(writer.get(trie));
    count.setInt(writer.get(trie), 0);
    return kept;
  }

  // ---- clauses 1.3, 4 and 6: what the comparison says of its own failure, and what it leaves behind

  @Test
  void aReferenceWhichIsNotOnTheRouteIsRefusedAndTheComparisonKeepsNoPage() throws ReflectiveOperationException {
    try (HOTRawTrie trie = stored("database", STORED)) {
      final String[] answer = new String[1];
      final ReflectiveOperationException[] unreachable = new ReflectiveOperationException[1];
      try {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> {
          try {
            answer[0] = (String) trie.asked("untouchedChildrenDefect", trie.held("replacedRoute"), new PageReference());
          } catch (final ReflectiveOperationException failure) {
            unreachable[0] = failure;
          }
        });
        trie.put(HOTRawTrie.key("25"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99));
      } finally {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
      }
      assertNull(unreachable[0]);
      assertEquals("the published reference is not on the route of the insert", answer[0]);
      assertNoPageKept(trie);
      trie.check();
      trie.commit();
    }
  }

  @Test
  void aFailureOfTheComparisonItselfEndsTheTransactionAndKeepsNoPage() throws ReflectiveOperationException {
    try (HOTRawTrie trie = stored("database", STORED)) {
      final PageReference root = trie.rootReference();
      final ReflectiveOperationException[] unreachable = new ReflectiveOperationException[1];
      final SirixIOException failure;
      try {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> {
          final HOTIndirectPage published = (HOTIndirectPage) root.getPage();
          for (int slot = 0; slot < 2; slot++) {
            leaves.add((HOTLeafPage) published.getChildReference(slot).getPage());
          }
          try {
            // The fourth leaf of the old node is not in the new one, and its page cannot be read.
            final Object route = trie.held("replacedRoute");
            final Field nodes = route.getClass().getDeclaredField("pathNodes");
            nodes.setAccessible(true);
            ((HOTIndirectPage[]) nodes.get(route))[0].getChildReference(3).setKey(7L << 40);
          } catch (final ReflectiveOperationException inaccessible) {
            unreachable[0] = inaccessible;
          }
          root.setPage(trie.assemble(new int[] {0, 1, 2}, new int[] {0b000, 0b001, 0b010, 0b011, 0b101, 0b110},
              children(published.getChildReference(0), published.getChildReference(1), published.getChildReference(2),
                  published.getChildReference(3), published.getChildReference(5), published.getChildReference(6)),
              1));
        });
        failure = assertThrows(SirixIOException.class,
            () -> trie.putUnrecorded(HOTRawTrie.key("25"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99)));
      } finally {
        AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
      }
      assertNull(unreachable[0]);
      assertTrue(failure.getMessage().contains("Truncated page length header"), failure.getMessage());
      assertNoPageKept(trie);
      assertSame(failure, trie.refusedCommit(), "the transaction has to end with the failure");
    }
  }

  /**
   * The scratch space of the comparison holds no reference and no node once the insert has ended.
   */
  private static void assertNoPageKept(final HOTRawTrie trie) throws ReflectiveOperationException {
    for (final String scratch : new String[] {"keptRefs", "keptParents", "keptOldParents"}) {
      final Object[] held = (Object[]) trie.held(scratch);
      for (int i = 0; i < held.length; i++) {
        assertNull(held[i], scratch + "[" + i + "]");
      }
    }
  }

  // ---- pages made by hand

  private HOTRawTrie stored(final String name, final String... keys) {
    final HOTRawTrie trie = new HOTRawTrie(directory.resolve(name), IndexType.PROJECTION, VersioningType.FULL);
    for (int i = 0; i < keys.length; i++) {
      trie.put(HOTRawTrie.key(keys[i]), HOTRawTrie.value(HOTInsertConservationTest.VALUE, i + 1));
    }
    trie.commit();
    return trie;
  }

  /** A leaf no log holds, with a value of one byte under each key. */
  private PageReference leaf(final HOTRawTrie trie, final String... keys) {
    final HOTLeafPage leaf = trie.assembleLeaf();
    leaves.add(leaf);
    for (final String key : keys) {
      assertTrue(leaf.put(HOTRawTrie.key(key), new byte[] {1}));
    }
    final PageReference reference = new PageReference();
    reference.setPage(leaf);
    return reference;
  }

  /**
   * A node no log holds, of {@code height}, on the key bit 0, above {@code children} or two unread
   * ones.
   */
  private static PageReference node(final HOTRawTrie trie, final int height,
      final @Nullable PageReference... children) {
    final PageReference reference = new PageReference();
    reference.setPage(trie.assemble(new int[] {0}, new int[] {0, 1}, children.length == 0
        ? children(new PageReference(), new PageReference())
        : children, height));
    return reference;
  }

  private static PageReference[] children(final PageReference... children) {
    return children;
  }
}
