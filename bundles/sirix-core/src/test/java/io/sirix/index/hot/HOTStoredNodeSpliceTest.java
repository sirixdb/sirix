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
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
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
 * is counted from the most significant one of the eight-byte key; the keys use the last byte.
 * </p>
 */
final class HOTStoredNodeSpliceTest {

  private static final String RESOURCE = "constructed-hot-shape";

  @TempDir
  Path temporaryDirectory;

  /** A valid trie, and a key that has to be spliced into it. */
  private enum Shape {
    /** The key lies between two keys of the middle child and is routed to the last one. */
    CUTS_A_LEAF(0x33) {
      @Override
      void install(final Fixture trie) {
        trie.install(trie.node(new int[] {58, 62}, new int[] {0, 2, 3}, trie.leaf(0x10), trie.leaf(0x25, 0x2d, 0x34),
            trie.node(new int[] {60}, new int[] {0, 1}, trie.leaf(0x37), trie.leaf(0x3b))));
      }
    },
    /** The same, but the middle child is a node, with leaves on both sides of the key. */
    CUTS_A_NODE(0x33) {
      @Override
      void install(final Fixture trie) {
        trie.install(trie.node(new int[] {58, 62}, new int[] {0, 2, 3}, trie.leaf(0x10),
            trie.node(new int[] {59}, new int[] {0, 1}, trie.leaf(0x25, 0x2d), trie.leaf(0x34)),
            trie.node(new int[] {60}, new int[] {0, 1}, trie.leaf(0x37), trie.leaf(0x3b))));
      }
    },
    /** The key is routed to the first child and lies above all keys of the second one, a node. */
    KEEPS_THE_NODE_BELOW_THE_KEY(0x60) {
      @Override
      void install(final Fixture trie) {
        trie.install(trie.node(new int[] {56, 59}, new int[] {0, 1, 2},
            trie.node(new int[] {57, 60}, new int[] {0, 1, 2}, trie.leaf(0x00), trie.leaf(0x08), trie.leaf(0x40)),
            trie.node(new int[] {61}, new int[] {0, 1}, trie.leaf(0x50), trie.leaf(0x54)), trie.leaf(0x80)));
      }
    };

    private final long key;

    Shape(final long key) {
      this.key = key;
    }

    abstract void install(Fixture trie);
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
      shape.install(trie);
      trie.commitBaselineAndReopen();
      final long splices = AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get();
      trie.put(shape.key, new byte[] {1});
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
      final HOTCommittedPages now = pages(after.getStorageEngineReader());
      assertEquals(List.of(), now.unchangedSince(pages(before.getStorageEngineReader())));
      assertEquals(List.of(), now.staleChains());
    }
  }

  private static HOTCommittedPages pages(final StorageEngineReader reader) {
    return HOTCommittedPages.read(reader, ProjectionIndexHOTStorage.rootReference(reader, 0));
  }
}
