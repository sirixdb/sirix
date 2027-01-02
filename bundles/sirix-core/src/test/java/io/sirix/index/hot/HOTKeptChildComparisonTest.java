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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-311 clause 1.4: which child an insert did not change is shown to stand where its keys lead by
 * the partial keys alone, which one is read for it, and what a refusal says.
 *
 * <p>
 * Each case lets a real insert split a leaf below a node of stored leaves and then puts a node of
 * its own in the place of the one the insert published, before anything is in the log: the same
 * children under other discriminative bits and partial keys, as a handler might make them. The
 * counter of the children read tells what the comparison decided in memory.
 * </p>
 */
@Verifies("FMT-311")
@ResourceLock("HOT_STRUCTURAL_PUBLICATION_TEST_HOOK")
final class HOTKeptChildComparisonTest {
  /**
   * Six leaves below one node on the key bits 0, 1 and 2: {10 20 30}, {48 58}, {60 70}, {80 88}, {b0
   * b8} and {c8}, under the partial keys 000, 010, 011, 100, 101 and 110. Three values fit a leaf; a
   * fourth splits it.
   */
  private static final String[] STORED = {"10", "20", "30", "48", "58", "60", "70", "80", "88", "b0", "b8", "c8"};

  private static final String GAP = "00".repeat(256);

  private static final String[] FAR = {"10" + GAP + "10", "10" + GAP + "20", "10" + GAP + "30", "10" + GAP + "48",
      "10" + GAP + "58", "90" + GAP + "10", "90" + GAP + "20", "90" + GAP + "30", "90" + GAP + "48", "90" + GAP + "58"};

  private static final String[] NODES = {wide("10", "01", "10"), wide("10", "01", "20"), wide("10", "01", "30"),
      wide("10", "01", "48"), wide("10", "01", "58"), wide("90", "01", "10"), wide("90", "01", "20"),
      wide("90", "01", "30"), wide("90", "01", "48"), wide("90", "02", "10")};

  private static final String OLD_NODE = "partial keys 0 10 11 100 101 110, bits 0 1 2, height 1]";

  private static final String MISLED = "a child it did not change does not stand where its keys lead";

  @TempDir
  private Path directory;

  /** Leaves of a refused insert, which never gave them to the log; the test closes them. */
  private final List<HOTLeafPage> madeLeaves = new ArrayList<>(3);

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  // The key 25 splits the first leaf into {10} and {20 25 30}; the five leaves behind are untouched.

  @Test
  void noChildIsReadWhereEveryOneNamesABranch() {
    try (HOTRawTrie trie = stored()) {
      final Outcome outcome = inserted(trie, "25", node -> {
        assertEquals(" [slot 0 of partial keys 0 1 10 11 100 101 110, bits 0 1 2, height 1]", place(node));
        return node;
      });
      taken(outcome, 0);
      trie.check();
      trie.commit();
    }
  }

  @Test
  void aOneWithoutABranchWhichIsTrueOfTheKeysBelowIsReadAndTaken() {
    try (HOTRawTrie trie = stored()) {
      // 48 and 58 both hold the key bit 4, and no child in front equals their leaf at the bits 0 to 2.
      final Outcome outcome = inserted(trie, "25",
          node -> rebuilt(trie, node, bits(0, 1, 2, 4), 0b0000, 0b0010, 0b0101, 0b0110, 0b1000, 0b1010, 0b1100));
      taken(outcome, 1);
    }
  }

  @Test
  void aOneWithoutABranchWhichMisleadsAKeyIsRefusedWithBothPlaces() {
    try (HOTRawTrie trie = stored()) {
      // 70 holds the key bit 3 and 60 does not: the node leads 60 to the leaf in front.
      final Outcome outcome = inserted(trie, "25",
          node -> rebuilt(trie, node, bits(0, 1, 2, 3), 0b0000, 0b0010, 0b0100, 0b0111, 0b1000, 0b1010, 0b1100));
      refused(trie, outcome, 1,
          MISLED + " [slot 3 of partial keys 0 10 100 111 1000 1010 1100, bits 0 1 2 3, height 1],"
              + " before [slot 2 of " + OLD_NODE + " (handler=");
    }
  }

  @Test
  void aOneAtABitOfTheOldNodeWhichTheChildDidNotHoldThereIsRead() {
    try (HOTRawTrie trie = stored()) {
      // The last leaf had 110 and gets 111; c8 holds no key bit 2, so the read refuses it.
      final Outcome outcome = inserted(trie, "25",
          node -> rebuilt(trie, node, bits(0, 1, 2), 0b000, 0b001, 0b010, 0b011, 0b100, 0b101, 0b111));
      refused(trie, outcome, 1, MISLED + " [slot 6 of partial keys 0 1 10 11 100 101 111, bits 0 1 2, height 1],"
          + " before [slot 5 of " + OLD_NODE + " (handler=");
    }
  }

  @Test
  void aLastLeafBelowAOneWithoutABranchWhichIsTrueOfItsKeyIsReadAndTaken() {
    try (HOTRawTrie trie = stored()) {
      // c8 holds the key bit 4; no child in front equals its leaf at the bits 0 to 2 with a zero there.
      final Outcome outcome = inserted(trie, "25",
          node -> rebuilt(trie, node, bits(0, 1, 2, 4), 0b0000, 0b0010, 0b0100, 0b0110, 0b1000, 0b1010, 0b1101));
      taken(outcome, 1);
    }
  }

  @Test
  void twoChildrenPartedByAnotherBitThanBeforeAreBothRead() {
    try (HOTRawTrie trie = stored()) {
      // {80 88} and {b0 b8} were parted by the key bit 2 and differ at the key bit 3 as well.
      final Outcome outcome = inserted(trie, "25",
          node -> rebuilt(trie, node, bits(0, 1, 2, 3), 0b0000, 0b0010, 0b0100, 0b0110, 0b1000, 0b1001, 0b1100));
      taken(outcome, 2);
      trie.check();
      trie.commit();
    }
  }

  @Test
  void aChildInFrontWhichTheOtherPartingBitMisleadsIsRefusedWithBothPlaces() {
    try (HOTRawTrie trie = stored()) {
      // The key bit 4 now parts {80 88} from {b0 b8}, and 88 holds it: the node leads 88 to the other
      // leaf.
      final Outcome outcome = inserted(trie, "25",
          node -> rebuilt(trie, node, bits(0, 1, 2, 4), 0b0000, 0b0010, 0b0100, 0b0110, 0b1000, 0b1001, 0b1100));
      refused(trie, outcome, 1,
          MISLED + " [slot 4 of partial keys 0 10 100 110 1000 1001 1100, bits 0 1 2 4, height 1],"
              + " before [slot 3 of " + OLD_NODE + " (handler=");
    }
  }

  // The keys c0, c4 and cc fill and split the last leaf; the five leaves in front are untouched.

  @Test
  void aChildMovedBelowAnotherBitIsReadWithTheFirstChildAndAOneItHadBeforeProvesTheNext() {
    try (HOTRawTrie trie = stored()) {
      trie.put(HOTRawTrie.key("c0"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 90));
      trie.put(HOTRawTrie.key("c4"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 91));
      // {48 58} hangs below the key bit 4 and no longer below the key bit 1. The first leaf and it are
      // parted by another bit, and so are it and {60 70}: each pair is read, four reads. The one of
      // {60 70} at the key bit 2 has lost its branch, and was a one of that leaf before: no read for it.
      final Outcome outcome = inserted(trie, "cc", node -> {
        assertEquals(" [slot 0 of partial keys 0 100 110 1000 1010 1100 1101, bits 0 1 2 4, height 1]", place(node));
        return rebuilt(trie, node, bits(0, 1, 2, 4), 0b0000, 0b0001, 0b0110, 0b1000, 0b1010, 0b1100, 0b1101);
      });
      taken(outcome, 4);
    }
  }

  // A key in front of a root leaf leaves that leaf whole below a node made above it.

  @Test
  void theReplacedLeafWholeBelowANewNodeIsNotRead() {
    try (HOTRawTrie trie = stored("98", "b8", "d8")) {
      final Outcome outcome = inserted(trie, "10", node -> {
        assertEquals(" [slot 0 of partial keys 0 1, bits 0, height 1]", place(node));
        return node;
      });
      taken(outcome, 0);
      trie.check();
      trie.commit();
    }
  }

  @Test
  void theReplacedLeafBelowAOneWithoutABranchIsReadAndTaken() {
    try (HOTRawTrie trie = stored("98", "b8", "d8")) {
      // The three keys hold the key bit 4, and the leaf in front does not equal 11 above it.
      final Outcome outcome = inserted(trie, "10", node -> rebuilt(trie, node, bits(0, 4), 0b00, 0b11));
      taken(outcome, 1);
    }
  }

  @Test
  void aLastLeafWhoseLastKeyTheNodeMisleadsIsRefused() {
    try (HOTRawTrie trie = stored("98", "b0", "d0")) {
      // Only 98 holds the key bit 4: the node leads b0 and d0 to the leaf in front. No child stands
      // behind the last one, so its own last key is what shows it.
      final Outcome outcome = inserted(trie, "10", node -> rebuilt(trie, node, bits(0, 4), 0b00, 0b11));
      refused(trie, outcome, 1, MISLED + " [slot 1 of partial keys 0 11, bits 0 4, height 1] (handler=");
    }
  }

  // The keys c0, c4 and cc split the last leaf; the first leaf, {18 20 30}, is read as the one in
  // front.

  @Test
  void aFirstLeafWhoseFirstKeyTheNodeMisleadsIsRefused() {
    try (HOTRawTrie trie = stored("18", "20", "30", "48", "58", "60", "70", "80", "88", "b0", "b8", "c8")) {
      trie.put(HOTRawTrie.key("c0"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 90));
      trie.put(HOTRawTrie.key("c4"), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 91));
      // {48 58} hangs below the key bit 4, which 18 holds as well: the node leads 18 to that leaf. No
      // child stands in front of the first one, so its own first key is what shows it.
      final Outcome outcome = inserted(trie, "cc",
          node -> rebuilt(trie, node, bits(0, 1, 2, 4), 0b0000, 0b0001, 0b0110, 0b1000, 0b1010, 0b1100, 0b1101));
      refused(trie, outcome, 1,
          MISLED + " [slot 0 of partial keys 0 1 110 1000 1010 1100 1101, bits 0 1 2 4, height 1],"
              + " before [slot 0 of " + OLD_NODE + " (handler=");
    }
  }

  // Keys of 301 bytes which differ in their bytes 0, 100 and 300. One node cannot name the bytes 0
  // and
  // 300, so the root, on the first byte, holds two nodes: the keys below the last one begin with 90.

  @Test
  void aLastNodeWhoseLastKeyTheNodeMisleadsIsRefused() {
    try (HOTRawTrie trie = stored(NODES)) {
      // Of the keys below the last node all but the last hold the key bit 807, the last bit of byte 100.
      final Outcome outcome = inserted(trie, wide("50", "01", "10"), node -> {
        assertEquals(" [slot 0 of partial keys 0 1, bits 0, height 3]", place(node));
        return rebuilt(trie, node, bits(0, 807), 0b00, 0b11);
      });
      refused(trie, outcome, 1, MISLED + " [slot 1 of partial keys 0 11, bits 0 807, height 3],"
          + " before [slot 1 of partial keys 0 1, bits 0, height 2] (handler=");
    }
  }

  @Test
  void aLastNodeWhoseKeysTheNodeLeadsRightIsReadAndTaken() {
    try (HOTRawTrie trie = stored(NODES)) {
      // Every key of the trie holds the key bit 3, and the node in front differs from 11 above it.
      final Outcome outcome =
          inserted(trie, wide("50", "01", "10"), node -> rebuilt(trie, node, bits(0, 3), 0b00, 0b11));
      taken(outcome, 1);
    }
  }

  // Keys which differ in their first byte and 257 bytes behind it: the node of the first byte holds
  // two nodes of the other byte, each with the leaves {10 20 30} and {48 58} on the key bit 2057.

  @Test
  void anUntouchedNodeBelowANewParentWithALowerTopBitIsTakenIfItsOwnTopBitIsBelow() {
    try (HOTRawTrie trie = stored(FAR)) {
      final Outcome outcome = inserted(trie, "50" + GAP + "10", node -> {
        assertEquals(" [slot 0 of partial keys 0 1, bits 0, height 3]", place(node));
        final HOTIndirectPage made = (HOTIndirectPage) node.getChildReference(0).getPage();
        assertEquals(" [slot 0 of partial keys 0 1, bits 1, height 2]", place(made));
        return node;
      });
      taken(outcome, 0);
      trie.check();
      trie.commit();
    }
  }

  /** In memory the check of the made node sees it (clause 1.1); otherwise it is read for the last one. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anUntouchedNodeWhoseTopBitIsThatOfItsNewParentIsRefused(final boolean inMemory) {
    try (HOTRawTrie trie = stored(FAR)) {
      // The new parent of the first node now begins at the key bit 2057, where that node begins.
      final Outcome outcome = inserted(trie, "50" + GAP + "04", node -> {
        final PageReference made = node.getChildReference(0);
        final HOTIndirectPage parent = rebuilt(trie, (HOTIndirectPage) made.getPage(), bits(2057, 2061), 0b00, 0b01);
        made.setPage(parent);
        if (!inMemory) {
          parent.getChildReference(0).setPage(null);
        }
        return node;
      });
      refused(trie, outcome, 0, inMemory
          ? "a node it made is out of order, or does not lead a key to the child which holds it (handler="
          : "a child it did not change has a top bit above that of its new parent (handler=");
    }
  }

  // FMT-311 clause 1.4, the two things the partial keys show, on numbers.

  @Test
  void aOneNamesABranchIfAChildInFrontEqualsItAtAllBitsAboveAndHoldsAZeroThere() throws ReflectiveOperationException {
    final int[] full = {0b000, 0b001, 0b010, 0b011, 0b100, 0b101, 0b110};
    for (int slot = 0; slot < full.length; slot++) {
      assertEquals(0, onesWithoutBranch(full, slot), "slot " + slot);
    }
    assertEquals(0, onesWithoutBranch(new int[] {0b00, 0b01}, 1), "the first child is a child in front");
    assertEquals(0, onesWithoutBranch(new int[] {0b00, 0b01, 0b10, 0b11}, 3), "a child in front of the equal one");
    // No child in front equals 0101 at its three bits above the last.
    assertEquals(0b0001, onesWithoutBranch(new int[] {0b0000, 0b0010, 0b0101, 0b0110}, 2));
    // 001 equals 101 at the middle bit and not at the first: it names no branch for the last bit.
    assertEquals(0b001, onesWithoutBranch(new int[] {0b000, 0b001, 0b101}, 2));
    // 00 differs from 11 above the last bit; for the first bit it is the child with a zero there.
    assertEquals(0b01, onesWithoutBranch(new int[] {0b00, 0b11}, 1));
    assertEquals(0b010, onesWithoutBranch(new int[] {0b000, 0b001, 0b110}, 2));
    // Nothing lies above the first of 32 bits: every child in front with a zero there is its branch.
    assertEquals(0b1, onesWithoutBranch(new int[] {0, 0b10, 0b1000_0000_0000_0000_0000_0000_0000_0001}, 2));
  }

  @Test
  void twoPartialKeysArePartedByTheKeyBitOfTheirFirstDifferentColumn() throws ReflectiveOperationException {
    final int[] bits = {3, 7, 12};
    assertEquals(12, partingBit(bits, 3, 0b001));
    assertEquals(7, partingBit(bits, 3, 0b010));
    assertEquals(7, partingBit(bits, 3, 0b011));
    assertEquals(3, partingBit(bits, 3, 0b100));
    assertEquals(3, partingBit(bits, 3, 0b111));
    assertEquals(-1, partingBit(bits, 3, 0), "equal partial keys are parted by no bit");
    assertEquals(-1, partingBit(bits, 3, 0b1000), "a difference in front of the columns of the node");
    assertEquals(-1, partingBit(bits, 3, 0b1000_0000_0000_0000_0000_0000_0000_0000));
    final int[] all = new int[Integer.SIZE];
    for (int column = 0; column < all.length; column++) {
      all[column] = 100 + column;
    }
    assertEquals(100, partingBit(all, Integer.SIZE, 0b1000_0000_0000_0000_0000_0000_0000_0000));
    assertEquals(131, partingBit(all, Integer.SIZE, 1));
  }

  @Test
  void aOneWasThereBeforeIfTheOldNodeHoldsItsKeyBitAndTheChildHadAOneThere() throws ReflectiveOperationException {
    try (HOTRawTrie trie = stored()) {
      final int[] now = {0, 1, 2, 4};
      final int[] before = {0, 1, 2};
      assertTrue(onesWereThere(trie, now, before, 0b0010, 0b011), "the key bit 2, a one before");
      assertFalse(onesWereThere(trie, now, before, 0b0010, 0b010), "the key bit 2, a zero before");
      assertTrue(onesWereThere(trie, now, before, 0b0100, 0b010), "the key bit 1, a one before");
      assertFalse(onesWereThere(trie, now, before, 0b0100, 0b101), "the key bit 1, a zero before");
      assertTrue(onesWereThere(trie, now, before, 0b1000, 0b100), "the key bit 0, a one before");
      assertFalse(onesWereThere(trie, now, before, 0b1000, 0b011), "the key bit 0, a zero before");
      assertFalse(onesWereThere(trie, now, before, 0b0001, 0b111), "the old node did not hold the key bit 4");
      assertTrue(onesWereThere(trie, now, before, 0b1110, 0b111), "three ones, all there");
      assertFalse(onesWereThere(trie, now, before, 0b0110, 0b001), "two ones, the first not there");
      assertFalse(onesWereThere(trie, now, before, 0b0110, 0b010), "two ones, the second not there");
      assertFalse(onesWereThere(trie, now, before, 0b0101, 0b111), "two ones, one at a bit the old node lacked");
      assertTrue(onesWereThere(trie, now, before, 0, 0), "no one to show");
      // The same key bits in other columns of the two nodes.
      assertTrue(onesWereThere(trie, new int[] {2, 9}, new int[] {1, 2, 5, 9}, 0b11, 0b0101));
      assertFalse(onesWereThere(trie, new int[] {2, 9}, new int[] {1, 2, 5, 9}, 0b11, 0b1110));
      assertFalse(onesWereThere(trie, new int[] {2, 9}, new int[] {1, 2, 5, 9}, 0b01, 0b1010));
      // A node of 32 children may hold 31 key bits; the child had a one at the first of them.
      final int[] most = new int[Integer.SIZE - 1];
      for (int column = 0; column < most.length; column++) {
        most[column] = column;
      }
      assertFalse(onesWereThere(trie, new int[] {0, 40}, most, 0b01, 0b100_0000_0000_0000_0000_0000_0000_0000),
          "the key bit 40 is none of the 31");
      assertTrue(onesWereThere(trie, new int[] {0, 40}, most, 0b10, 0b100_0000_0000_0000_0000_0000_0000_0000));
      assertTrue(onesWereThere(trie, new int[] {30, 40}, most, 0b10, 0b1));
    }
  }

  /**
   * What an insert came to: how many untouched children were read, and the refusal if there was one.
   */
  private record Outcome(long read, @Nullable IllegalStateException refusal) {
  }

  /**
   * The insert went through after exactly {@code read} reads. The check of the harness is left to the
   * cases whose node holds no one without a branch: it takes such a one for a defect, which the
   * writer must not.
   */
  private static void taken(final Outcome outcome, final long read) {
    assertNull(outcome.refusal(), "no insert is refused for a partial key alone");
    assertEquals(read, outcome.read(), "untouched children read");
  }

  /** The insert was refused after {@code read} reads, with a refusal which says {@code why}. */
  private static void refused(final HOTRawTrie trie, final Outcome outcome, final long read, final String why) {
    final IllegalStateException refusal = outcome.refusal();
    assertNotNull(refusal, "the insert has to be refused");
    assertTrue(refusal.getMessage().contains(why), refusal.getMessage());
    assertEquals(read, outcome.read(), "untouched children read");
    assertSame(refusal, trie.refusedCommit(), "the transaction has to end with the refusal");
  }

  /**
   * Insert {@code key}, which has to make a node, and put {@code replaced} of that node in its place
   * where the handler has published it.
   */
  private Outcome inserted(final HOTRawTrie trie, final String key, final UnaryOperator<HOTIndirectPage> replaced) {
    final PageReference root = trie.rootReference();
    final int[] publications = new int[1];
    final long readBefore = AbstractHOTIndexWriter.STRUCTURAL_KEPT_CHILD_READ.get();
    IllegalStateException refusal = null;
    try {
      AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> {
        if (publications[0]++ > 0) {
          return;
        }
        final HOTIndirectPage published = (HOTIndirectPage) root.getPage();
        collectMadeLeaves(published);
        root.setPage(replaced.apply(published));
      });
      trie.put(HOTRawTrie.key(key), HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99));
    } catch (final IllegalStateException failure) {
      refusal = failure;
      for (final HOTLeafPage leaf : madeLeaves) {
        if (!leaf.isClosed()) {
          leaf.close();
        }
      }
    } finally {
      AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
    }
    assertEquals(1, publications[0], "the insert has to publish one node");
    return new Outcome(AbstractHOTIndexWriter.STRUCTURAL_KEPT_CHILD_READ.get() - readBefore, refusal);
  }

  private void collectMadeLeaves(final HOTIndirectPage node) {
    for (int slot = 0; slot < node.getNumChildren(); slot++) {
      final PageReference child = node.getChildReference(slot);
      if (child.getKey() < 0 && child.getLogKey() < 0) {
        if (child.getPage() instanceof HOTLeafPage leaf) {
          madeLeaves.add(leaf);
        } else if (child.getPage() instanceof HOTIndirectPage made) {
          collectMadeLeaves(made);
        }
      }
    }
  }

  private HOTRawTrie stored() {
    return stored(STORED);
  }

  /** A committed trie of {@code keys}: every page is a stored one nobody has read. */
  private HOTRawTrie stored(final String... keys) {
    final HOTRawTrie trie = new HOTRawTrie(directory.resolve("database"), IndexType.PROJECTION, VersioningType.FULL);
    for (int i = 0; i < keys.length; i++) {
      trie.put(HOTRawTrie.key(keys[i]), HOTRawTrie.value(HOTInsertConservationTest.VALUE, i + 1));
    }
    trie.commit();
    return trie;
  }

  /** The children of {@code node} under other discriminative bits and partial keys. */
  private static HOTIndirectPage rebuilt(final HOTRawTrie trie, final HOTIndirectPage node, final int[] bits,
      final int... partials) {
    assertEquals(node.getNumChildren(), partials.length, "a partial key for each child");
    final PageReference[] children = new PageReference[partials.length];
    for (int slot = 0; slot < children.length; slot++) {
      children[slot] = node.getChildReference(slot);
    }
    return trie.assemble(bits, partials, children, node.getHeight());
  }

  /** A key of 301 bytes with the given bytes 0, 100 and 300. */
  private static String wide(final String first, final String middle, final String last) {
    return first + "00".repeat(99) + middle + "00".repeat(199) + last;
  }

  private static int[] bits(final int... bits) {
    return bits;
  }

  /** The place of slot 0 of {@code node}, as a refusal writes it. */
  private static String place(final HOTIndirectPage node) {
    try {
      final Method placeOf =
          AbstractHOTIndexWriter.class.getDeclaredMethod("placeOf", HOTIndirectPage.class, int.class);
      placeOf.setAccessible(true);
      return (String) placeOf.invoke(null, node, 0);
    } catch (final ReflectiveOperationException failure) {
      throw new AssertionError("the place of a child could not be written", failure);
    }
  }

  /**
   * Whether each of {@code ones}, of a partial key of a node on the key bits {@code now}, was a one
   * of {@code oldPartial} in a node on the key bits {@code before}: the writer's own answer, on its
   * scratch space.
   */
  private static boolean onesWereThere(final HOTRawTrie trie, final int[] now, final int[] before, final int ones,
      final int oldPartial) throws ReflectiveOperationException {
    final Field writerField = HOTRawTrie.class.getDeclaredField("writer");
    writerField.setAccessible(true);
    final Object writer = writerField.get(trie);
    System.arraycopy(now, 0, scratch(writer, "keptBits"), 0, now.length);
    System.arraycopy(before, 0, scratch(writer, "keptOldBits"), 0, before.length);
    count(writer, "keptBitCount", now.length);
    count(writer, "keptOldBitCount", before.length);
    final Method method = AbstractHOTIndexWriter.class.getDeclaredMethod("onesWereThere", int.class, int.class);
    method.setAccessible(true);
    return (boolean) method.invoke(writer, ones, oldPartial);
  }

  private static int[] scratch(final Object writer, final String name) throws ReflectiveOperationException {
    final Field field = AbstractHOTIndexWriter.class.getDeclaredField(name);
    field.setAccessible(true);
    return (int[]) field.get(writer);
  }

  private static void count(final Object writer, final String name, final int count)
      throws ReflectiveOperationException {
    final Field field = AbstractHOTIndexWriter.class.getDeclaredField(name);
    field.setAccessible(true);
    field.setInt(writer, count);
  }

  private static int onesWithoutBranch(final int[] partials, final int slot) throws ReflectiveOperationException {
    final Method method = AbstractHOTIndexWriter.class.getDeclaredMethod("onesWithoutBranch", int[].class, int.class);
    method.setAccessible(true);
    return (int) method.invoke(null, partials, slot);
  }

  private static int partingBit(final int[] bits, final int count, final int difference)
      throws ReflectiveOperationException {
    final Method method =
        AbstractHOTIndexWriter.class.getDeclaredMethod("partingBit", int[].class, int.class, int.class);
    method.setAccessible(true);
    return (int) method.invoke(null, bits, count, difference);
  }
}
