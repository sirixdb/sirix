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
import static org.junit.jupiter.api.Assertions.assertTrue;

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

  /** A valid trie, and a key that has to be spliced into it. */
  private enum Shape {
    /** The key lies between two keys of a leaf, but is routed to a leaf after it and fits in there. */
    CUTS_A_LEAF(0x33, 2) {
      @Override
      PageReference build(final Fixture trie) {
        return trie.node(new int[] {50, 54}, new int[] {0, 2, 3}, leaf(trie, 0x10), leaf(trie, 0x25, 0x2d, 0x34),
            trie.node(new int[] {52}, new int[] {0, 1}, leaf(trie, 0x37), leaf(trie, 0x3b)));
      }
    },
    /** The key lies between the two leaves of a node, but is routed to the node before it. */
    CUTS_A_NODE(0x60, 3) {
      @Override
      PageReference build(final Fixture trie) {
        return fullNode(trie, new int[] {48, 51}, new int[] {0, 1, 2}, 0x80,
            trie.node(new int[] {49, 52}, new int[] {0, 1, 2}, leaf(trie, 0x00), leaf(trie, 0x08), leaf(trie, 0x40)),
            trie.node(new int[] {50}, new int[] {0, 1}, leaf(trie, 0x50), leaf(trie, 0x70)));
      }
    },
    /** The key lies above all keys of a node, but is routed to a leaf after it. */
    KEEPS_THE_NODE_BELOW_THE_KEY(0xa6, 2) {
      @Override
      PageReference build(final Fixture trie) {
        return trie.node(new int[] {48, 49, 50, 51}, new int[] {0, 4, 8, 9, 10}, leaf(trie, 0x2b),
            fullNode(trie, new int[] {50}, new int[] {0, 1}, 0x6a, leaf(trie, 0x4c)), leaf(trie, 0xc3),
            leaf(trie, 0xdf), leaf(trie, 0xef));
      }
    },
    /** The key is routed to the first node and lies below all its keys. */
    KEEPS_THE_NODE_ABOVE_THE_KEY(0x35, 2) {
      @Override
      PageReference build(final Fixture trie) {
        return trie.node(new int[] {48, 49, 50, 51}, new int[] {0, 1, 2, 8, 12},
            fullNode(trie, new int[] {52}, new int[] {0, 1}, 0x4d, leaf(trie, 0x47)), leaf(trie, 0x5d),
            leaf(trie, 0x67), leaf(trie, 0x95), leaf(trie, 0xfe));
      }
    };

    private final long key;
    private final int nodes;

    /**
     * @param key the key to splice in
     * @param nodes how many nodes the committed trie has
     */
    Shape(final long key, final int nodes) {
      this.key = key;
      this.nodes = nodes;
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

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  static Stream<Arguments> shapesAndVersionings() {
    return Stream.of(Shape.values())
                 .flatMap(
                     shape -> Stream.of(VersioningType.values())
                                    .flatMap(versioning -> Stream.of(false, true)
                                                                 .map(more -> Arguments.of(shape, versioning, more))));
  }

  /**
   * @param more whether the transaction goes on to change every leaf, so that a reference shared with
   *        a stored node would show
   */
  @ParameterizedTest
  @MethodSource("shapesAndVersionings")
  @Verifies("TXN-313")
  void aSpliceIntoStoredNodesStoresOnlyWhatItChanged(final Shape shape, final VersioningType versioning,
      final boolean more) {
    final Path path = temporaryDirectory.resolve("database");
    final List<HOTStoredNodeObserver> observers = new ArrayList<>();
    try (Fixture trie = new Fixture(path, versioning, engine -> {
      observers.add(new HOTStoredNodeObserver(engine));
      return observers.getLast().engine();
    })) {
      trie.install(shape.build(trie));
      trie.commitBaselineAndReopen();
      final long splices = AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get();
      trie.put(shape.key << 8, new byte[] {1});
      assertTrue(AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get() > splices, "the key was spliced in");
      if (more) {
        for (final long key : trie.keys()) {
          trie.put(key, new byte[] {2});
        }
      }
      observers.getLast().verifyUntouched();
      trie.commitAndVerifyHistory("splice into stored nodes: " + shape + (more
          ? ", then every leaf changed"
          : ""));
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

  private static HOTCommittedPages pages(final StorageEngineReader reader) {
    return HOTCommittedPages.read(reader, ProjectionIndexHOTStorage.rootReference(reader, 0));
  }
}
