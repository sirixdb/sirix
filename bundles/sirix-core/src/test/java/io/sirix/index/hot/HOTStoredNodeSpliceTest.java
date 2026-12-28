/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.index.hot.HOTConstructedShapeIntegrationTest.Fixture;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * A key whose place among the stored keys is not where the search ends is spliced into the trie:
 * the nodes around its place are cut before it and joined again (TXN-313). The nodes are stored
 * ones here. A reader of their revision may hold them, so the splice builds from copies, and a node
 * whose keys all lie on one side of the key stays the stored page.
 *
 * <p>
 * The tries are built by hand, since ordinary writes need hundreds of keys for such a shape. A bit
 * is counted from the most significant one of the eight-byte key; the keys below stand for its last
 * byte but one. A commit folds a node into its parent if there is room for all children, so one of
 * the two is full here.
 * </p>
 */
final class HOTStoredNodeSpliceTest {

  private static final String RESOURCE = "constructed-hot-shape";

  @TempDir
  Path temporaryDirectory;

  /** A valid trie, and a key whose place is between or inside its nodes. */
  private enum Shape {
    /** The key lies between two keys of a leaf, but is routed to a leaf after it and fits in there. */
    CUTS_A_LEAF(0x33, 2, true) {
      @Override
      PageReference build(final Fixture trie) {
        return trie.node(new int[] {50, 54}, new int[] {0, 2, 3}, leaf(trie, 0x10), leaf(trie, 0x25, 0x2d, 0x34),
            trie.node(new int[] {52}, new int[] {0, 1}, leaf(trie, 0x37), leaf(trie, 0x3b)));
      }
    },
    /** The key lies between the two leaves of a node, but is routed to the leaf before it. */
    CUTS_A_NODE(0x35, 2, true) {
      @Override
      PageReference build(final Fixture trie) {
        return fullNode(trie, new int[] {48, 52}, new int[] {0, 1, 2}, 0x80, leaf(trie, 0x04),
            trie.node(new int[] {50}, new int[] {0, 1}, leaf(trie, 0x09), leaf(trie, 0x3a)));
      }
    },
    /** The same after a node: the part before the key is cut once more when it is joined again. */
    CUTS_A_NODE_AFTER_A_NODE(0x60, 3, true) {
      @Override
      PageReference build(final Fixture trie) {
        return fullNode(trie, new int[] {48, 51}, new int[] {0, 1, 2}, 0x80,
            trie.node(new int[] {49, 52}, new int[] {0, 1, 2}, leaf(trie, 0x00), leaf(trie, 0x08), leaf(trie, 0x40)),
            trie.node(new int[] {50}, new int[] {0, 1}, leaf(trie, 0x50), leaf(trie, 0x70)));
      }
    },
    /** The key lies above all keys of a node, but is routed to a leaf after it. */
    KEEPS_THE_NODE_BELOW_THE_KEY(0xa6, 2, true) {
      @Override
      PageReference build(final Fixture trie) {
        return trie.node(new int[] {48, 49, 50, 51}, new int[] {0, 4, 8, 9, 10}, leaf(trie, 0x2b),
            fullNode(trie, new int[] {50}, new int[] {0, 1}, 0x6a, leaf(trie, 0x4c)), leaf(trie, 0xc3),
            leaf(trie, 0xdf), leaf(trie, 0xef));
      }
    },
    /** The key is routed to the first node and lies below all its keys. */
    KEEPS_THE_NODE_ABOVE_THE_KEY(0x35, 2, true) {
      @Override
      PageReference build(final Fixture trie) {
        return trie.node(new int[] {48, 49, 50, 51}, new int[] {0, 1, 2, 8, 12},
            fullNode(trie, new int[] {52}, new int[] {0, 1}, 0x4d, leaf(trie, 0x47)), leaf(trie, 0x5d),
            leaf(trie, 0x67), leaf(trie, 0x95), leaf(trie, 0xfe));
      }
    },
    /** The key becomes a child of the first node, whose bits are all below the one that parts them. */
    JOINS_A_NODE(0x60, 2, false) {
      @Override
      PageReference build(final Fixture trie) {
        return fullNode(trie, new int[] {48}, new int[] {0, 1}, 0x80,
            trie.node(new int[] {53}, new int[] {0, 1}, leaf(trie, 0x40), leaf(trie, 0x44)));
      }
    },
    /** The key and a leaf get a node of their own below a root that has a node among its children. */
    PAIRS_WITH_A_LEAF(0x10, 2, false) {
      @Override
      PageReference build(final Fixture trie) {
        return fullNode(trie, new int[] {48, 49}, new int[] {0, 1, 2}, 0x80, leaf(trie, 0x00),
            trie.node(new int[] {53}, new int[] {0, 1}, leaf(trie, 0x40), leaf(trie, 0x44)));
      }
    },
    /** The key becomes a child of the first node at two bits which that node knows, one of them set. */
    TAKES_A_FREE_PLACE_IN_A_NODE(0x60, 2, false) {
      @Override
      PageReference build(final Fixture trie) {
        return fullNode(trie, new int[] {48}, new int[] {0, 1}, 0x80,
            trie.node(new int[] {49, 51}, new int[] {0, 3}, leaf(trie, 0x00), leaf(trie, 0x70)));
      }
    },
    /**
     * The key would part from its leaf at a bit of the topmost node, but the leaf, in the node below,
     * has keys on both sides of that bit. It is cut where its keys part first.
     */
    CUTS_THE_LAST_LEAF_OF_THE_NODE_BELOW(0x4b, 2, false) {
      @Override
      PageReference build(final Fixture trie) {
        return fullNode(trie, new int[] {48, 49, 52}, new int[] {0, 2, 4, 5}, 0x88, leaf(trie, 0x00),
            trie.node(new int[] {55}, new int[] {0, 1}, leaf(trie, 0x46), leaf(trie, 0x47, 0x5b)), leaf(trie, 0x80));
      }
    };

    private final long key;
    private final int nodes;
    private final boolean spliced;

    /**
     * @param key the key to put
     * @param nodes how many nodes the committed trie has
     * @param spliced whether nodes have to be cut for the key
     */
    Shape(final long key, final int nodes, final boolean spliced) {
      this.key = key;
      this.nodes = nodes;
      this.spliced = spliced;
    }

    abstract PageReference build(Fixture trie);

    private static PageReference leaf(final Fixture trie, final long... keys) {
      return trie.leaf(LongStream.of(keys).map(key -> key << 8).toArray());
    }

    /**
     * A node over {@code first} and as many leaves as it has room for, all with keys that begin with
     * {@code lastKey}.
     */
    private static PageReference fullNode(final Fixture trie, final int[] bits, final int[] partials,
        final long lastKey, final PageReference... first) {
      final int[] allBits = Arrays.copyOf(bits, bits.length + 5);
      for (int bit = 0; bit < 5; bit++) {
        allBits[bits.length + bit] = 59 + bit;
      }
      final PageReference[] children = Arrays.copyOf(first, HOTIndirectPage.MAX_NODE_ENTRIES);
      final int[] allPartials = new int[children.length];
      for (int slot = 0; slot < children.length; slot++) {
        final int last = slot - first.length;
        allPartials[slot] = partials[Math.min(slot, first.length)] << 5 | Math.max(last, 0);
        if (last >= 0) {
          children[slot] = trie.leaf(lastKey << 8 | last);
        }
      }
      return trie.node(allBits, allPartials, children);
    }
  }

  /** What the transaction does with the keys that are there already. */
  private enum Others {
    STAY, CHANGE_BEFORE, CHANGE_AFTER
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> shapesAndVersionings() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Shape shape : Shape.values()) {
      for (final VersioningType versioning : VersioningType.values()) {
        for (final Others others : Others.values()) {
          cases.add(Arguments.of(shape, versioning, others));
        }
      }
    }
    return cases.stream();
  }

  /**
   * @param others changing every leaf afterwards shows a reference that is shared with a stored node;
   *        changing them before puts the same shape into the transaction log
   */
  @ParameterizedTest
  @MethodSource("shapesAndVersionings")
  @Verifies("TXN-313")
  void aKeyAmongStoredNodesStoresOnlyWhatItChanges(final Shape shape, final VersioningType versioning,
      final Others others) {
    final Path path = temporaryDirectory.resolve("database");
    final List<HOTStoredNodeObserver> observers = new ArrayList<>();
    try (Fixture trie = new Fixture(path, versioning, engine -> {
      observers.add(new HOTStoredNodeObserver(engine));
      return observers.getLast().engine();
    })) {
      trie.install(shape.build(trie));
      trie.commitBaselineAndReopen();
      final HOTStoredNodeObserver engine = observers.getLast();
      engine.watch(trie.storage.getRootReference());
      if (others == Others.CHANGE_BEFORE) {
        changeAll(trie);
      }
      final long splices = AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get();
      trie.put(shape.key << 8, new byte[] {1});
      assertEquals(shape.spliced, AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get() > splices,
          "whether the key was spliced in");
      if (others == Others.CHANGE_AFTER) {
        changeAll(trie);
      }
      engine.verifyUntouched();
      trie.commitAndVerifyHistory("key among stored nodes: " + shape + ", other keys " + others);
    }
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx before = session.beginNodeReadOnlyTrx(1);
        JsonNodeReadOnlyTrx after = session.beginNodeReadOnlyTrx(2)) {
      final HOTCommittedPages then = pages(before.getStorageEngineReader());
      final HOTCommittedPages now = pages(after.getStorageEngineReader());
      assertEquals(shape.nodes, then.all().stream().filter(page -> !page.leaf()).count(),
          "the commit kept the nodes of the shape");
      assertEquals(List.of(), now.unchangedSince(then));
      assertEquals(List.of(), now.staleChains());
    }
  }

  /**
   * A full leaf splits at a bit its node knows already, from another branch. The halves then go into
   * a node which takes over the other children: from a copy of the stored one, since the transaction
   * goes on to change them.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("TXN-313")
  void aSplitAtABitOfTheStoredNodeLeavesThatNodeAsItIs(final VersioningType versioning) {
    final List<HOTStoredNodeObserver> observers = new ArrayList<>();
    try (Fixture trie = new Fixture(temporaryDirectory.resolve("database"), versioning, engine -> {
      observers.add(new HOTStoredNodeObserver(engine));
      return observers.getLast().engine();
    })) {
      final HOTLeafPage full = trie.emptyLeaf();
      for (int i = 0; i < HOTLeafPage.MAX_ENTRIES / 2; i++) {
        trie.add(full, i, new byte[] {1});
        trie.add(full, 0x4000 + i, new byte[] {1});
      }
      trie.install(trie.node(new int[] {48, 49}, new int[] {0, 2, 3}, trie.register(full), trie.leaf(0x8000),
          trie.leaf(0xc000)));
      trie.commitBaselineAndReopen();
      final HOTStoredNodeObserver engine = observers.getLast();
      engine.watch(trie.storage.getRootReference());
      final long splits = AbstractHOTIndexWriter.OFF_PATH_OVERFLOW_OK.get();
      trie.put(0x0100, new byte[] {1});
      assertEquals(splits + 1, AbstractHOTIndexWriter.OFF_PATH_OVERFLOW_OK.get());
      assertEquals(1, engine.loadedLeaves(), "the full leaf is asked for once");
      trie.put(0x8000, new byte[] {2});
      trie.put(0xc000, new byte[] {2});
      engine.verifyUntouched();
      trie.commitAndVerifyHistory("split at a bit of the stored node");
    }
  }

  /**
   * A leaf overflows and its keys part first at a bit more significant than all bits of the node
   * above it. That node has room, but it stands below a node whose only bit at the top is less
   * significant than the split bit, so it cannot take the bit in.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-309")
  @Verifies("TXN-313")
  void aSplitAtABitAboveBothStoredNodesCutsThem(final VersioningType versioning) {
    final List<HOTStoredNodeObserver> observers = new ArrayList<>();
    try (Fixture trie = new Fixture(temporaryDirectory.resolve("database"), versioning, engine -> {
      observers.add(new HOTStoredNodeObserver(engine));
      return observers.getLast().engine();
    })) {
      final HOTLeafPage full = trie.emptyLeaf();
      for (int i = 0; i < HOTLeafPage.MAX_ENTRIES / 2; i++) {
        trie.add(full, 0x4700 + i, new byte[] {1});
      }
      trie.add(full, 0x5500, new byte[] {1});
      for (int i = 0; i < HOTLeafPage.MAX_ENTRIES / 2 - 1; i++) {
        trie.add(full, 0x5700 + i, new byte[] {1});
      }
      trie.install(Shape.fullNode(trie, new int[] {52}, new int[] {0, 1}, 0x58,
          trie.node(new int[] {55}, new int[] {0, 1}, Shape.leaf(trie, 0x46), trie.register(full))));
      trie.commitBaselineAndReopen();
      final HOTStoredNodeObserver engine = observers.getLast();
      engine.watch(trie.storage.getRootReference());
      final long declined = AbstractHOTIndexWriter.MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM.get();
      trie.put(0x57ff, new byte[] {1});
      assertEquals(declined + 1, AbstractHOTIndexWriter.MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM.get());
      changeAll(trie);
      engine.verifyUntouched();
      trie.commitAndVerifyHistory("split at a bit above both stored nodes");
    }
  }

  /** A key which gets a leaf of its own beside a stored one asks for that one once. */
  @Test
  @Verifies("TXN-313")
  void aKeyBesideAStoredLeafAsksForThatLeafOnce() {
    final List<HOTStoredNodeObserver> observers = new ArrayList<>();
    try (Fixture trie = new Fixture(temporaryDirectory.resolve("database"), VersioningType.SLIDING_SNAPSHOT, engine -> {
      observers.add(new HOTStoredNodeObserver(engine));
      return observers.getLast().engine();
    })) {
      trie.install(trie.node(new int[] {48, 49}, new int[] {0, 2, 3}, trie.leaf(0x0000, 0x1000), trie.leaf(0x8000),
          trie.leaf(0xc000)));
      trie.commitBaselineAndReopen();
      final HOTStoredNodeObserver engine = observers.getLast();
      final HOTIndirectPage root =
          assertInstanceOf(HOTIndirectPage.class, trie.engine.loadHOTPage(trie.storage.getRootReference()));
      final long leaf = root.getChildReference(0).getKey();
      trie.put(0x4000, new byte[] {1});
      assertEquals(1, engine.requests(leaf));
    }
  }

  private static void changeAll(final Fixture trie) {
    for (final long key : trie.keys()) {
      trie.put(key, new byte[] {2});
    }
  }

  private static HOTCommittedPages pages(final StorageEngineReader reader) {
    return HOTCommittedPages.read(reader, ProjectionIndexHOTStorage.rootReference(reader, 0));
  }
}
