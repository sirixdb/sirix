/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-311 clauses 1, 2 and 4 as one table of damaged parts: each row lets a real insert make a
 * node, puts a damaged one in its place where the handler has published it and nothing is in the
 * log, and says what has to come of it. A damaged part is refused, by the check its clause names
 * and with the words of that check; a part which only looks unusual is taken.
 *
 * <p>
 * {@link HOTInsertConservationTest} holds the first damages of clause 1.3 and
 * {@link HOTKeptChildComparisonTest} those of clause 1.4; the rows here are the places those two do
 * not reach: the first, a middle and the last child of a node, a node below the published one, a
 * child without a key, a leaf whose keys went into a page the insert made, a part deeper than a
 * route, and a node of the route above the part.
 * </p>
 */
@Verifies("FMT-311")
@ResourceLock("HOT_STRUCTURAL_PUBLICATION_TEST_HOOK")
final class HOTInsertDamagedPartTest {
  /**
   * Six leaves below one node on the key bits 0, 1 and 2: {10 20 30}, {48 58}, {60 70}, {80 88}, {b0
   * b8} and {c8}. The key 25 splits the first into {10} and {20 25 30}.
   */
  private static final String[] FRONT = {"10", "20", "30", "48", "58", "60", "70", "80", "88", "b0", "b8", "c8"};

  /**
   * {@link #FRONT} with a full second leaf {48 50 58}: the key 54 splits it into {48} and {50 54 58}.
   */
  private static final String[] MIDDLE = plus("", FRONT, "50");

  /**
   * {@link #FRONT} with a full last leaf {c8 d0 d8}: the key cc splits it into {c8 cc} and {d0 d8}.
   */
  private static final String[] LAST = plus("", FRONT, "d0", "d8");

  private static final String ONES = "ff".repeat(8);

  /** {@link #FRONT} behind eight bytes of ones: the node stands on the key bits 64, 65 and 66. */
  private static final String[] LONG = plus(ONES, FRONT);

  private static final String GAP = "00".repeat(256);

  /**
   * Two nodes of two leaves each below a root on the key bit 0. The key 50..10 makes a node on the
   * key bit 1 above the first of them; the key 10..25 splits a leaf of the first and leaves the root.
   */
  private static final String[] NODES = {"10" + GAP + "10", "10" + GAP + "20", "10" + GAP + "30", "10" + GAP + "48",
      "10" + GAP + "58", "90" + GAP + "10", "90" + GAP + "20", "90" + GAP + "30", "90" + GAP + "48", "90" + GAP + "58"};

  private static final String OUT_OF_ORDER =
      "a node it made is out of order, or does not lead a key to the child which holds it (handler=";

  private static final String GONE =
      "a leaf it did not change is gone, and its keys cannot be read in what replaced it (handler=";

  private static final String LEADS_ELSEWHERE =
      "HOT published structural splice is malformed (first: I5-leaf-constancy";

  @TempDir
  private Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  /** Where a refusal comes from: the comparison before the log, or one of the two checks after it. */
  private enum Check {
    /** Clause 1: nothing of the insert is in the log. */
    BEFORE_THE_LOG,
    /** Clause 2: the route of the key and the part the insert made, after they entered the log. */
    AFTER_THE_LOG,
    /** The insert goes through. */
    NONE
  }

  /** What a row does to the part an insert published. */
  @FunctionalInterface
  private interface Damage {
    /**
     * @return the page to stand where the insert published one, or {@code null} for none
     */
    @Nullable
    HOTIndirectPage of(Part part);
  }

  /**
   * The part an insert published: the trie, the node on the reference of its root, and the leaves the
   * row or the insert made, which a refused insert leaves to the test to close.
   */
  private record Part(HOTRawTrie trie, HOTIndirectPage top, List<HOTLeafPage> made) {
    PageReference child(final int slot) {
      return top.getChildReference(slot);
    }

    HOTIndirectPage node(final int[] bits, final int[] partials, final int height, final PageReference... children) {
      return trie.assemble(bits, partials, children, height);
    }

    /** A leaf the insert might have made, holding {@code keys} under the values of the stored keys. */
    PageReference leaf(final String[] stored, final String... keys) {
      final HOTLeafPage leaf = trie.assembleLeaf();
      made.add(leaf);
      for (final String key : keys) {
        final int index = Arrays.asList(stored).indexOf(key);
        assertTrue(leaf.put(HOTRawTrie.key(key), index < 0
            ? new byte[] {1}
            : HOTRawTrie.value(HOTInsertConservationTest.VALUE, index + 1)), "a leaf of a row has to fit its page");
      }
      final PageReference reference = new PageReference();
      reference.setPage(leaf);
      return reference;
    }

    /** A leaf without a key under a reference of the store, as no insert leaves one. */
    PageReference storedLeafWithoutAKey() {
      final PageReference reference = leaf(FRONT);
      reference.setKey(1L);
      return reference;
    }
  }

  private record Row(String what, List<String> stored, String key, boolean exhaustive, Check refusedBy,
      @Nullable String refusal, Damage damage) {
    @Override
    public String toString() {
      return what;
    }
  }

  private static Row refused(final String what, final String[] stored, final String key, final String refusal,
      final Damage damage) {
    return new Row(what, List.of(stored), key, false, Check.BEFORE_THE_LOG, refusal, damage);
  }

  private static Row refusedAfterTheLog(final String what, final String[] stored, final String key,
      final boolean exhaustive, final String refusal, final Damage damage) {
    return new Row(what, List.of(stored), key, exhaustive, Check.AFTER_THE_LOG, refusal, damage);
  }

  private static Row taken(final String what, final String[] stored, final String key, final Damage damage) {
    return new Row(what, List.of(stored), key, false, Check.NONE, null, damage);
  }

  private static Stream<Row> parts() {
    return Stream.of(
        // ---- clause 1.1: every node the insert made
        refused("1.1 a made node lacks its first child", FRONT, "25", OUT_OF_ORDER, part -> {
          part.top().setChildReference(0, null);
          return part.top();
        }), refused("1.1 a made node lacks its last child", LAST, "cc", OUT_OF_ORDER, part -> {
          part.top().setChildReference(6, null);
          return part.top();
        }), refused("1.1 a child the insert made has no page", FRONT, "25", OUT_OF_ORDER, part -> {
          part.child(0).setPage(null);
          return part.top();
        }), refused("1.1 a made node below a made node begins at the key bit of its parent", NODES, "50" + GAP + "10",
            OUT_OF_ORDER, part -> {
              final HOTIndirectPage below = (HOTIndirectPage) part.child(0).getPage();
              // The key bit 0 tells nothing below the first child of the root: every key there has a zero.
              part.child(0)
                  .setPage(part.node(bits(0, 1), partials(0b00, 0b01), below.getHeight(), below.getChildReference(0),
                      below.getChildReference(1)));
              return part.top();
            }),
        refused("1.1 a made node below the published one holds its children in the wrong order", NODES,
            "50" + GAP + "10", OUT_OF_ORDER, part -> {
              final HOTIndirectPage below = (HOTIndirectPage) part.child(0).getPage();
              part.child(0)
                  .setPage(part.node(bits(1), partials(0, 1), below.getHeight(), below.getChildReference(1),
                      below.getChildReference(0)));
              return part.top();
            }),
        refused("1.1 a part 66 nodes deep", LONG, ONES + "25", OUT_OF_ORDER, part -> below(part, 65)),
        refusedAfterTheLog("2 a part 65 nodes deep passes the comparison and is too deep for the walk of its route",
            LONG, ONES + "25", false, "HOT structural path validation exceeded the maximum depth of 64",
            part -> below(part, 64)),

        // ---- clause 1.2: a changed child between its neighbours
        refused("1.2 two made leaves in the middle of a node in the wrong order", MIDDLE, "54", OUT_OF_ORDER,
            part -> part.node(bits(0, 1, 2, 3), part.top().getPartialKeysRef().clone(), 1, part.child(0), part.child(2),
                part.child(1), part.child(3), part.child(4), part.child(5), part.child(6))),
        taken("1.2 a made leaf without a key in front of the first child says nothing", FRONT, "25",
            part -> part.node(bits(0, 1, 2, 3),
                partials(0b0000, 0b0001, 0b0010, 0b0100, 0b0110, 0b1000, 0b1010, 0b1100), 1, part.leaf(FRONT),
                part.child(0), part.child(1), part.child(2), part.child(3), part.child(4), part.child(5),
                part.child(6))),
        taken("1.2 a made leaf without a key behind the last child says nothing", FRONT, "25",
            part -> part.node(bits(0, 1, 2), partials(0b000, 0b001, 0b010, 0b011, 0b100, 0b101, 0b110, 0b111), 1,
                part.child(0), part.child(1), part.child(2), part.child(3), part.child(4), part.child(5), part.child(6),
                part.leaf(FRONT))),
        // The key bit 2 leads 88 to the first child and 20 to the last, and 88 does not sort before 20.
        refused("1.2 the child in front of a child without a key counts in its place", FRONT, "25", OUT_OF_ORDER,
            part -> part.node(bits(2, 6), partials(0b00, 0b01, 0b10), 1, part.child(4), part.storedLeafWithoutAKey(),
                part.child(1))),
        // The key bit 3 leads cc to the first child and 10 to the last, and cc does not sort before 10.
        refused("1.2 the child behind a child without a key counts in its place", LAST, "cc", OUT_OF_ORDER,
            part -> part.node(bits(3, 7), partials(0b00, 0b01, 0b10), 1, part.child(5), part.storedLeafWithoutAKey(),
                part.child(0))),

        // ---- clause 1.3: what the insert did not change is there, or was taken over
        refused("1.3 the published reference holds no page", FRONT, "25", "the published reference holds no page",
            part -> null),
        refused("1.3 a leaf is gone and its keys are led to a leaf the insert made", FRONT, "25", GONE,
            part -> part.node(bits(0, 1, 2), partials(0b000, 0b001, 0b011, 0b100, 0b101, 0b110), 1, part.child(0),
                part.child(1), part.child(3), part.child(4), part.child(5), part.child(6))),
        taken("1.3 a leaf whose keys went into a leaf the insert made was taken over", FRONT, "25",
            part -> part.node(bits(0, 1, 2), part.top().getPartialKeysRef().clone(), 1, part.child(0), part.child(1),
                part.leaf(FRONT, "48", "58"), part.child(3), part.child(4), part.child(5), part.child(6))),
        refused("1.3 a leaf whose last key did not go into what the insert made", FRONT, "25", GONE,
            part -> part.node(bits(0, 1, 2), part.top().getPartialKeysRef().clone(), 1, part.child(0), part.child(1),
                part.leaf(FRONT, "48"), part.child(3), part.child(4), part.child(5), part.child(6))),
        refused("1.3 a leaf whose first key did not go into what the insert made", FRONT, "25", GONE,
            part -> part.node(bits(0, 1, 2), part.top().getPartialKeysRef().clone(), 1, part.child(0), part.child(1),
                part.leaf(FRONT, "58"), part.child(3), part.child(4), part.child(5), part.child(6))),
        taken("1.3 the first leaf of a node was taken over", LAST, "cc",
            part -> part.node(bits(0, 1, 2, 3), part.top().getPartialKeysRef().clone(), 1,
                part.leaf(LAST, "10", "20", "30"), part.child(1), part.child(2), part.child(3), part.child(4),
                part.child(5), part.child(6))),
        refused("1.3 a node is gone with its leaves", NODES, "50" + GAP + "10", GONE,
            part -> (HOTIndirectPage) part.child(0).getPage()),

        // ---- clause 2: after the pages entered the log
        refusedAfterTheLog("2 a node of the route above the part lacks a child", NODES, "10" + GAP + "25", false,
            "HOT published structural path is malformed at page", part -> {
              part.top().setChildReference(1, null);
              return part.top();
            }),
        refusedAfterTheLog("2 and 5 a node of the route above the part lacks a child, judged exhaustively", NODES,
            "10" + GAP + "25", true, "HOT published structural path is malformed at page", part -> {
              part.top().setChildReference(1, null);
              return part.top();
            }),
        // 21 and 25 hold the key bit 7 and 24 does not: the node leads 24 to the leaf in front.
        refusedAfterTheLog("2 a made leaf holds a key between its ends which its node leads elsewhere", FRONT, "25",
            false, LEADS_ELSEWHERE, HOTInsertDamagedPartTest::withAKeyLedElsewhere),
        refusedAfterTheLog("2 and 5 a made leaf holds a key which its node leads elsewhere, judged exhaustively", FRONT,
            "25", true, LEADS_ELSEWHERE, HOTInsertDamagedPartTest::withAKeyLedElsewhere));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("parts")
  void aDamagedPartIsRefusedByTheCheckOfItsClauseAndAnUnusualOneIsTaken(final Row row) {
    final boolean exhaustiveBefore = AbstractHOTIndexWriter.setExhaustiveStructuralChecks(row.exhaustive());
    try (HOTRawTrie trie = stored(row.stored().toArray(String[]::new))) {
      final long conservation = AbstractHOTIndexWriter.STRUCTURAL_CONSERVATION_FAILURE.get();
      final List<HOTLeafPage> made = new ArrayList<>(4);
      final RuntimeException refusal = inserted(trie, row, made);
      final long refusedBeforeTheLog = AbstractHOTIndexWriter.STRUCTURAL_CONSERVATION_FAILURE.get() - conservation;
      if (row.refusedBy() == Check.NONE) {
        assertNull(refusal, "the insert has to be taken");
        assertEquals(0, refusedBeforeTheLog);
        trie.commit();
        return;
      }
      assertNotNull(refusal, "the insert has to be refused");
      assertTrue(refusal.getMessage() != null && refusal.getMessage().contains(row.refusal()), String.valueOf(refusal));
      assertEquals(row.refusedBy() == Check.BEFORE_THE_LOG
          ? 1
          : 0, refusedBeforeTheLog, "refusals before a page of the insert entered the log: " + refusal);
      assertSame(refusal, trie.refusedCommit(), "the transaction has to end with the refusal");
    } finally {
      AbstractHOTIndexWriter.setExhaustiveStructuralChecks(exhaustiveBefore);
    }
  }

  /**
   * Insert the key of {@code row}, which has to make a node, and put the damaged part in the place of
   * the published one.
   */
  private static @Nullable RuntimeException inserted(final HOTRawTrie trie, final Row row,
      final List<HOTLeafPage> made) {
    final PageReference root = trie.rootReference();
    final int[] publications = new int[1];
    RuntimeException refusal = null;
    try {
      AbstractHOTIndexWriter.setStructuralPublicationTestHook(() -> {
        if (publications[0]++ > 0) {
          return;
        }
        // Published and not yet in the log: the page is on the reference of the root, or the root is
        // a node of the route above the part and the log holds it.
        final Page onReference = root.getPage();
        final HOTIndirectPage top = (HOTIndirectPage) (onReference != null
            ? onReference
            : trie.page(root));
        collectMadeLeaves(top, made);
        final HOTIndirectPage damaged = row.damage().of(new Part(trie, top, made));
        if (damaged != top) {
          root.setPage(damaged);
        }
      });
      final byte[] key = HOTRawTrie.key(row.key());
      final byte[] value = HOTRawTrie.value(HOTInsertConservationTest.VALUE, 99);
      if (row.refusedBy() == Check.NONE) {
        trie.put(key, value);
      } else {
        trie.putUnrecorded(key, value);
      }
    } catch (final RuntimeException failure) {
      refusal = failure;
      for (final HOTLeafPage leaf : made) {
        if (!leaf.isClosed()) {
          leaf.close();
        }
      }
    } finally {
      AbstractHOTIndexWriter.setStructuralPublicationTestHook(null);
    }
    assertEquals(1, publications[0], "the insert has to publish one node");
    return refusal;
  }

  private static void collectMadeLeaves(final HOTIndirectPage node, final List<HOTLeafPage> made) {
    for (int slot = 0; slot < node.getNumChildren(); slot++) {
      final PageReference child = node.getChildReference(slot);
      if (child.getKey() < 0 && child.getLogKey() < 0) {
        if (child.getPage() instanceof HOTLeafPage leaf) {
          made.add(leaf);
        } else if (child.getPage() instanceof HOTIndirectPage below) {
          collectMadeLeaves(below, made);
        }
      }
    }
  }

  /**
   * The node the key 25 makes on the key bits 0, 1, 2 and 7, with the leaf {21 24 25} in the place of
   * {20 25 30} under a partial key which holds the key bit 7.
   */
  private static HOTIndirectPage withAKeyLedElsewhere(final Part part) {
    return part.node(bits(0, 1, 2, 7), partials(0b0000, 0b0011, 0b0100, 0b0110, 0b1000, 0b1010, 0b1100), 1,
        part.child(0), part.leaf(FRONT, "21", "24", "25"), part.child(2), part.child(3), part.child(4), part.child(5),
        part.child(6));
  }

  /**
   * The published node of {@link #LONG} below {@code nodes} nodes the insert might have made, one
   * below the other: the node at depth {@code d} stands on the key bit {@code d}, holds a leaf with
   * one key in front and the next node behind it. Every key of the published node begins with 64
   * ones, and the key of the leaf at depth {@code d} with {@code d} ones and a zero, so that every
   * node is in order and leads each key to the child which holds it.
   */
  private static HOTIndirectPage below(final Part part, final int nodes) {
    final PageReference[] references = new PageReference[nodes + 1];
    references[nodes] = new PageReference();
    references[nodes].setPage(part.top());
    HOTIndirectPage node = part.top();
    for (int depth = nodes - 1; depth >= 0; depth--) {
      final byte[] key = new byte[9];
      for (int bit = 0; bit < depth; bit++) {
        key[bit >>> 3] |= (byte) (0x80 >>> (bit & 7));
      }
      final HOTLeafPage leaf = part.trie().assembleLeaf();
      part.made().add(leaf);
      assertTrue(leaf.put(key, new byte[] {1}));
      final PageReference front = new PageReference();
      front.setPage(leaf);
      node = part.node(bits(depth), partials(0, 1), nodes - depth + 1, front, references[depth + 1]);
      references[depth] = new PageReference();
      references[depth].setPage(node);
    }
    return node;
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

  private static String[] plus(final String prefix, final String[] keys, final String... more) {
    final String[] all = new String[keys.length + more.length];
    for (int i = 0; i < keys.length; i++) {
      all[i] = prefix + keys[i];
    }
    System.arraycopy(more, 0, all, keys.length, more.length);
    return all;
  }

  private static int[] bits(final int... bits) {
    return bits;
  }

  private static int[] partials(final int... partials) {
    return partials;
  }
}
