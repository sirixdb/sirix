/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.PageContainer;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.page.ProjectionIndexPage;
import io.sirix.page.interfaces.Page;
import io.sirix.settings.VersioningType;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Disk-backed counterparts of the constructed ordering/owner regressions. Only the initial valid
 * topology is assembled: mutation, side-page ownership, commit and historical reads use production
 * storage and the public projection API, without mocked collaborators. These tests do not establish
 * ordinary-stream reachability of the direction-one topology.
 */
@Isolated
final class HOTConstructedShapeIntegrationTest {
  private static final String RESOURCE = "constructed-hot-shape";
  private static final byte[] EMPTY = new byte[0];

  @TempDir
  Path temporaryDirectory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void replayBulkPostingRemovalAndRevertPreservesEveryRevision() {
    final Path path = temporaryDirectory.resolve("replay");
    final String stream = """
        P 1 0 0 42
        M 257 0 0 0 3000
        C
        P 513 0 0 99
        X 257 0 0 0 500
        C
        V 1
        P 769 0 0 100
        C
        O
        """;
    HOTStructuralPropertyTest.replay(HOTStructuralPropertyTest.Kind.PATH, VersioningType.DIFFERENTIAL, 16, true, path,
        stream);
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("hot-structural-property")) {
      assertEquals(3, session.getMostRecentRevisionNumber());
      for (int revision = 1; revision <= 3; revision++) {
        try (JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx(revision)) {
          final HOTLongIndexReader reader =
              HOTLongIndexReader.create(transaction.getStorageEngineReader(), IndexType.PATH, 0);
          final NodeReferences bulk = reader.get(257, SearchMode.EQUAL);
          assertNotNull(bulk);
          final int count = revision == 2
              ? 2500
              : 3000;
          assertEquals(count, bulk.getNodeKeys().getLongCardinality());
          for (int i = 0; i < 3000; i++) {
            assertEquals(revision != 2 || i >= 500, bulk.getNodeKeys().contains(i * 2L));
          }
          final NodeReferences original = reader.get(1, SearchMode.EQUAL);
          assertNotNull(original);
          assertTrue(original.getNodeKeys().contains(42));
          if (revision == 2) {
            final NodeReferences branch = reader.get(513, SearchMode.EQUAL);
            assertNotNull(branch);
            assertTrue(branch.getNodeKeys().contains(99));
          } else {
            assertNull(reader.get(513, SearchMode.EQUAL));
          }
          if (revision == 3) {
            final NodeReferences reverted = reader.get(769, SearchMode.EQUAL);
            assertNotNull(reverted);
            assertTrue(reverted.getNodeKeys().contains(100));
          } else {
            assertNull(reader.get(769, SearchMode.EQUAL));
          }
          System.out.println("[hot-live] replay cold revision " + revision + ": bulk posting count=" + count
              + "; every posting bit exact; original posting retained; reverted branch keys exact");
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void mergeAcrossAnAncestorNeighbourCommitsInOrder(final VersioningType versioning) {
    try (final Fixture fixture = new Fixture(temporaryDirectory.resolve("merge"), versioning)) {
      final PageReference below =
          fixture.node(new int[] {60}, new int[] {0, 1}, fixture.leaf(0x37), fixture.leaf(0x3b));
      fixture.install(fixture.node(new int[] {58, 62}, new int[] {0, 2, 3}, fixture.leaf(0x10),
          fixture.leaf(0x25, 0x2d, 0x34), below));
      fixture.commitBaselineAndReopen();
      final long before = AbstractHOTIndexWriter.MERGE_SPINE_ORDER_DELEGATED.get();
      fixture.put(0x33, payload(3));
      assertEquals(before + 1, AbstractHOTIndexWriter.MERGE_SPINE_ORDER_DELEGATED.get());
      fixture.commitAndVerifyHistory("merge crossing ancestor neighbour");
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void consolidationAfterValueUpdatesRearmsTheOuterSpine(final VersioningType versioning) {
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(2);
    try (final Fixture fixture = new Fixture(temporaryDirectory.resolve("consolidation-spine"), versioning)) {
      installThreeLevels(fixture, fixture.leaf(0));
      fixture.commitBaselineAndReopen();
      assertEquals(3, fixture.assertStoredHeights(fixture.storage.getRootReference(), fixture.engine));

      fixture.put(0, payload(3));
      final HOTIndirectPage root =
          assertInstanceOf(HOTIndirectPage.class, fixture.engine.loadHOTPage(fixture.storage.getRootReference()));
      assertFalse(root.needsNormalization(), "value-only CoW must retain the cleared outer hint");
      fixture.put(1L << 22, payload(3));
      final HOTIndirectPage consolidated =
          assertInstanceOf(HOTIndirectPage.class, fixture.engine.loadHOTPage(root.getChildReference(0)));
      assertTrue(consolidated.getNumChildren() < 32, "the cadence must publish a consolidated parent");
      assertEquals(3, fixture.assertStoredHeights(fixture.storage.getRootReference(), fixture.engine));
      assertTrue(root.needsNormalization(), "consolidation must re-arm unchanged-height outer ancestors");
      fixture.commitAndVerifyHistory("consolidation after value-only CoW repairs outer stored heights");
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(fixture.databasePath);
          JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeReadOnlyTrx transaction = session.beginNodeReadOnlyTrx(2)) {
        final StorageEngineReader reader = transaction.getStorageEngineReader();
        assertEquals(2, fixture.assertStoredHeights(ProjectionIndexHOTStorage.rootReference(reader, 0), reader));
      }
    } finally {
      AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
    }
  }

  /**
   * The commit looks for nodes to fold only below nodes that are marked, so a split marks its route.
   */
  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void aLeafSplitRearmsTheOuterSpine(final VersioningType versioning) {
    try (final Fixture fixture = new Fixture(temporaryDirectory.resolve("split-spine"), versioning)) {
      final HOTLeafPage full = fixture.emptyLeaf();
      for (int slot = 0; slot < HOTLeafPage.MAX_ENTRIES; slot++) {
        fixture.add(full, slot, payload(3));
      }
      installThreeLevels(fixture, fixture.register(full));
      fixture.commitBaselineAndReopen();
      fixture.put(1L << 27, payload(2));
      final HOTIndirectPage root =
          assertInstanceOf(HOTIndirectPage.class, fixture.engine.loadHOTPage(fixture.storage.getRootReference()));
      assertFalse(root.needsNormalization(), "a changed value folds nothing");

      fixture.put(HOTLeafPage.MAX_ENTRIES, payload(3));
      assertTrue(root.needsNormalization(), "the split below may leave nodes to fold");
      fixture.commitAndVerifyHistory("leaf split below two stored nodes");
    }
  }

  /** Two full nodes, and below them one with two leaves: a height that a commit cannot fold away. */
  private static void installThreeLevels(final Fixture fixture, final PageReference firstLeaf) {
    final PageReference[] children = new PageReference[32];
    final int[] partials = new int[32];
    for (int slot = 0; slot < 32; slot++) {
      partials[slot] = slot;
      children[slot] = slot == 0
          ? fixture.node(new int[] {42}, new int[] {0, 1}, firstLeaf, fixture.leaf(1L << 21))
          : fixture.leaf((long) slot << 22);
    }
    final PageReference parent = fixture.node(new int[] {37, 38, 39, 40, 41}, partials, children);
    for (int slot = 0; slot < 32; slot++) {
      children[slot] = slot == 0
          ? parent
          : fixture.leaf((long) slot << 27);
    }
    fixture.install(fixture.node(new int[] {32, 33, 34, 35, 36}, partials, children));
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void boundaryChildOverflowUsesOuterFrontierBeforePublication(final VersioningType versioning) {
    try (final Fixture fixture = new Fixture(temporaryDirectory.resolve("boundary-child-spine"), versioning)) {
      installBoundaryChildSpine(fixture);
      fixture.commitBaselineAndReopen();
      // Commit now folds the baseline's compatible blocks. Reconstruct the same valid live
      // topology so this regression still reaches the two-ancestor call site before next commit.
      installBoundaryChildSpine(fixture);
      final long before = AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT.get();
      final long frontierBefore = AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get();
      fixture.put(0, payload(3));
      assertEquals(before, AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT.get());
      assertTrue(AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get() > frontierBefore);
      fixture.commitAndVerifyHistory("boundary child overflow retains valid outer spine before commit");
    }
  }

  @Test
  void boundaryChildWithSpaceKeepsItsLocalInsertionPath() {
    try (final Fixture fixture =
        new Fixture(temporaryDirectory.resolve("boundary-child-in-place"), VersioningType.FULL)) {
      installBoundaryChildSpine(fixture, false);
      fixture.commitBaselineAndReopen();
      installBoundaryChildSpine(fixture, false);
      final long before = AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT.get();
      final long frontierBefore = AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get();
      fixture.put(0, payload(3));
      assertEquals(before + 1, AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT.get());
      assertEquals(frontierBefore, AbstractHOTIndexWriter.COMPLETE_STRUCTURAL_FRONTIER_SPLICE.get());
      fixture.commitAndVerifyHistory("boundary child with byte/count capacity keeps local insertion");
    }
  }

  /**
   * The key routes to the second leaf of the boundary child, which has room, but it sorts below a key
   * of the first one. In the second leaf it would make the ranges of the two overlap.
   */
  @Test
  void boundaryChildKeepsAKeyBehindTheLeafInFront() {
    try (final Fixture fixture = new Fixture(temporaryDirectory.resolve("boundary-child-order"), VersioningType.FULL)) {
      installBoundaryChildWithTwoLeavesInFront(fixture);
      fixture.commitBaselineAndReopen();
      installBoundaryChildWithTwoLeavesInFront(fixture);
      final long before = AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT.get();
      fixture.put(0x08000000L, payload(3));
      assertEquals(before, AbstractHOTIndexWriter.DIRECTION_ONE_SUBINSERT.get());
      fixture.commitAndVerifyHistory("a key below the leaf in front is not put into the leaf it routes to");
    }
  }

  private static void installBoundaryChildWithTwoLeavesInFront(final Fixture fixture) {
    final HOTLeafPage front = fixture.emptyLeaf();
    fixture.add(front, 0x00000000L, EMPTY);
    fixture.add(front, 0x10000000L, EMPTY);
    final HOTLeafPage routed = fixture.emptyLeaf();
    fixture.add(routed, 0x68000000L, EMPTY);
    fixture.add(routed, 0x6f000000L, EMPTY);
    final PageReference child = fixture.node(new int[] {33, 35, 36}, new int[] {0b000, 0b001, 0b110},
        fixture.register(front), fixture.register(routed), fixture.leaf(0x70000000L));
    fixture.install(fixture.node(new int[] {32}, new int[] {0, 1}, child, fixture.leaf(0x80000000L)));
  }

  private static void installBoundaryChildSpine(final Fixture fixture) {
    installBoundaryChildSpine(fixture, true);
  }

  private static void installBoundaryChildSpine(final Fixture fixture, final boolean overflow) {
    final HOTLeafPage full = fixture.emptyLeaf();
    if (overflow) {
      for (int i = 0; i < HOTLeafPage.MAX_ENTRIES; i++) {
        fixture.add(full, 0x60000000L + i, EMPTY);
      }
    } else {
      // Their byte prefix already ends before the inserted key differs, so the local write
      // is certain to fit without rebuilding resident suffixes or materializing an inner root.
      fixture.add(full, 0x60000000L, EMPTY);
      fixture.add(full, 0x6f000000L, EMPTY);
    }
    // Sparse partial 00 also serves keys with extracted partial 10. Inserting 00 therefore
    // collides at the boundary child and overflows its leaf two levels below the original root.
    final PageReference child =
        fixture.node(new int[] {33, 35}, new int[] {0, 3}, fixture.register(full), fixture.leaf(0x70000000L));
    fixture.install(fixture.node(new int[] {32}, new int[] {0, 1}, child, fixture.leaf(0x80000000L)));
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void directionOneCountOverflowKeepsTheHalfTrieCondition(final VersioningType versioning) {
    try (final Fixture fixture = new Fixture(temporaryDirectory.resolve("direction-one-count"), versioning)) {
      final HOTLeafPage straddling = fixture.emptyLeaf();
      for (int i = 0; i < 256; i++) {
        fixture.add(straddling, 0x08000000L + i, EMPTY);
        fixture.add(straddling, 0x2a000000L + i, EMPTY);
      }
      fixture.installFullFirstByteRoot(fixture.register(straddling));
      fixture.commitBaselineAndReopen();
      final long before = AbstractHOTIndexWriter.DIRECTION_ONE_SPLIT_ABOVE_HALF.get();
      fixture.put(0x28000000L, payload(3));
      assertEquals(before + 1, AbstractHOTIndexWriter.DIRECTION_ONE_SPLIT_ABOVE_HALF.get());
      fixture.commitAndVerifyHistory("direction-one count overflow");
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void directionOnePrefixGrowthOverflowKeepsTheHalfTrieCondition(final VersioningType versioning) {
    try (final Fixture fixture = new Fixture(temporaryDirectory.resolve("direction-one-bytes"), versioning)) {
      final HOTLeafPage straddling = fixture.emptyLeaf();
      for (int i = 0; i < 500; i++) {
        fixture.add(straddling, 0x2a000000L + i, payload(107));
      }
      assertTrue(straddling.getEntryCount() < HOTLeafPage.MAX_ENTRIES);
      fixture.installFullFirstByteRoot(fixture.register(straddling));
      fixture.commitBaselineAndReopen();
      final long before = AbstractHOTIndexWriter.DIRECTION_ONE_SPLIT_ABOVE_HALF.get();
      fixture.put(0x0a000000L, payload(15));
      assertEquals(before + 1, AbstractHOTIndexWriter.DIRECTION_ONE_SPLIT_ABOVE_HALF.get());
      fixture.commitAndVerifyHistory("direction-one prefix growth overflow");
    }
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  void replacingASpilledOwnerThroughTheFrontierPreservesHistory(final VersioningType versioning) {
    try (final Fixture fixture = new Fixture(temporaryDirectory.resolve("side-reference"), versioning)) {
      final long owner = slot(40, 15);
      final byte[] spilled = payload(9_000);
      final HOTLeafPage overflowing = fixture.emptyLeaf();
      fixture.add(overflowing, owner, spilled);
      for (int i = 1; i <= 500; i++) {
        fixture.add(overflowing, slot(40, 15 | (i << 4)), payload(108));
      }
      assertTrue(overflowing.getEntryCount() < HOTLeafPage.MAX_ENTRIES);
      assertTrue(overflowing.getRemainingSpace() < 512, "replacement must overflow by bytes");
      final PageReference overflowingRef = fixture.register(overflowing);
      final PageReference[] children = new PageReference[32];
      final int[] partials = new int[32];
      for (int i = 0; i < 32; i++) {
        partials[i] = i;
        children[i] = i == 31
            ? overflowingRef
            : fixture.leaf(slot(i < 16
                ? 32
                : 40, i & 15));
      }
      final PageReference parent = fixture.node(new int[] {44, 60, 61, 62, 63}, partials, children);
      final PageReference[] grandparents = new PageReference[32];
      final int[] grandPartials = new int[32];
      for (int i = 0; i < 30; i++) {
        grandPartials[i] = i;
        grandparents[i] = fixture.leaf(slot(i, 0));
      }
      grandparents[30] = parent;
      grandPartials[30] = 32;
      grandparents[31] = fixture.leaf(slot(44, 0));
      grandPartials[31] = 44;
      fixture.install(fixture.node(new int[] {42, 43, 44, 45, 46, 47}, grandPartials, grandparents));
      fixture.storage.putSegmentPage(owner, 0, spilled);
      fixture.commitBaselineAndReopen();
      final long routed = AbstractHOTIndexWriter.MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM.get();
      final long carried = AbstractHOTIndexWriter.FRONTIER_SPLIT_CARRIED_OWNER_SIDE_REFERENCES.get();
      fixture.put(owner, payload(512));
      assertEquals(routed + 1, AbstractHOTIndexWriter.MERGE_OVERFLOW_ROUTED_FROM_INTEGRATE_ARM.get());
      assertEquals(carried + 1, AbstractHOTIndexWriter.FRONTIER_SPLIT_CARRIED_OWNER_SIDE_REFERENCES.get());
      fixture.commitAndVerifyHistory("frontier replacing spilled owner: 9000 bytes -> 512 inline bytes");
    }
  }

  private static long slot(final int rowGroup, final int kind) {
    return ((long) rowGroup << 16) | kind;
  }

  static byte[] payload(final int length) {
    final byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) 0x5a);
    return bytes;
  }

  static byte[] key(final long slot) {
    final byte[] bytes = new byte[Long.BYTES];
    PathKeySerializer.INSTANCE.serialize(slot, bytes, 0);
    return bytes;
  }

  /**
   * A projection store on production storage whose initial trie is assembled by hand. Shared with
   * {@link HOTIndexWriterLeafRetentionTest}, which puts through an engine of its own choosing.
   */
  static final class Fixture implements AutoCloseable {
    private final Path databasePath;
    private final VersioningType versioning;
    private final TreeMap<Long, byte[]> expected = new TreeMap<>();
    private final Map<Integer, byte[]> encodedValues = new TreeMap<>();
    private @Nullable Map<Long, byte[]> baseline;
    private @Nullable Database<JsonResourceSession> database;
    private @Nullable JsonResourceSession session;
    private @Nullable JsonNodeTrx transaction;
    private final UnaryOperator<StorageEngineWriter> writerEngine;
    StorageEngineWriter engine;
    ProjectionIndexHOTStorage storage;

    Fixture(final Path databasePath, final VersioningType versioning) {
      this(databasePath, versioning, UnaryOperator.identity());
    }

    /**
     * @param writerEngine maps each transaction's storage engine to the one the store under test writes
     *        through; every check of this fixture reads through the transaction's own engine
     */
    Fixture(final Path databasePath, final VersioningType versioning,
        final UnaryOperator<StorageEngineWriter> writerEngine) {
      this.databasePath = databasePath;
      this.versioning = versioning;
      this.writerEngine = Objects.requireNonNull(writerEngine, "writerEngine");
      assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(databasePath)));
      database = Databases.openJsonDatabase(databasePath);
      assertTrue(
          database.createResource(ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).build()));
      openWriter();
    }

    private void openWriter() {
      final JsonResourceSession session = Objects.requireNonNull(database).beginResourceSession(RESOURCE);
      this.session = session;
      final JsonNodeTrx transaction = session.beginNodeTrx();
      this.transaction = transaction;
      engine = transaction.getStorageEngineWriter();
      storage = new ProjectionIndexHOTStorage(writerEngine.apply(engine), 0);
    }

    /** Obtain real wire values from the production encoder in a separate fixture index. */
    byte[] encoded(final byte[] value) {
      return encodedValues.computeIfAbsent(value.length, ignored -> {
        final ProjectionIndexHOTStorage encoder = new ProjectionIndexHOTStorage(engine, 1);
        encoder.putBlob(1L, value);
        final HOTLeafPage leaf = assertInstanceOf(HOTLeafPage.class, engine.loadHOTPage(encoder.getRootReference()));
        return leaf.copyStoredValue(leaf.findEntry(key(1L)));
      });
    }

    private long nextPageKey() {
      return engine.<ProjectionIndexPage>prepareSecondaryIndexPage(IndexType.PROJECTION)
                   .incrementAndGetMaxHotPageKey(0);
    }

    HOTLeafPage emptyLeaf() {
      return new HOTLeafPage(nextPageKey(), engine.getRevisionNumber(), IndexType.PROJECTION);
    }

    void add(final HOTLeafPage leaf, final long slot, final byte[] value) {
      assertTrue(leaf.put(key(slot), encoded(value)), "constructed leaf must fit before mutation");
      expected.put(slot, value);
    }

    PageReference leaf(final long... slots) {
      final HOTLeafPage leaf = emptyLeaf();
      for (final long slot : slots) {
        add(leaf, slot, EMPTY);
      }
      return register(leaf);
    }

    PageReference register(final Page page) {
      final PageReference reference = new PageReference();
      reference.setPage(page);
      engine.getLog().put(reference, PageContainer.getInstance(page, page));
      return reference;
    }

    PageReference node(final int[] bits, final int[] partials, final PageReference... children) {
      int height = 1;
      for (final PageReference child : children) {
        if (engine.loadHOTPage(child) instanceof HOTIndirectPage indirect) {
          height = Math.max(height, indirect.getHeight() + 1);
        }
      }
      return register(HOTBulkBuilder.assembleIndirect(bits, partials, children, height, engine.getRevisionNumber(),
          IndexType.PROJECTION, this::nextPageKey));
    }

    void install(final PageReference assembled) {
      final Page page = Objects.requireNonNull(engine.loadHOTPage(assembled));
      final PageReference root = storage.getRootReference();
      root.setPage(page);
      engine.getLog().put(root, PageContainer.getInstance(page, page));
    }

    private void installFullFirstByteRoot(final PageReference straddling) {
      final PageReference[] children = new PageReference[32];
      final int[] partials = new int[32];
      int index = 0;
      for (int partial = 0; partial <= 8; partial++) {
        partials[index] = partial;
        children[index++] = partial == 8
            ? straddling
            : leaf((long) partial << 24);
      }
      for (int partial = 0x30; partial <= 0x36; partial++) {
        partials[index] = partial;
        children[index++] = leaf((long) partial << 24);
      }
      for (int partial = 0x40; partial <= 0x4f; partial++) {
        partials[index] = partial;
        children[index++] = leaf((long) partial << 24);
      }
      assertEquals(32, index);
      install(node(new int[] {33, 34, 35, 36, 37, 38, 39}, partials, children));
    }

    void verify(final StorageEngineReader reader, final Map<Long, byte[]> model) {
      final PageReference root = ProjectionIndexHOTStorage.rootReference(reader, 0);
      final HOTInvariantValidator.Result result = root == null
          ? new HOTInvariantValidator.Result(List.of(), 0, 0)
          : HOTInvariantValidator.validate(root, reader);
      result.assertOk();
      if (root != null) {
        assertStoredHeights(root, reader);
      }
      assertEquals(model.size(), result.storedKeyCount());
      for (final Map.Entry<Long, byte[]> entry : model.entrySet()) {
        assertArrayEquals(entry.getValue(), ProjectionIndexHOTStorage.readBlob(reader, 0, entry.getKey()));
      }
    }

    private int assertStoredHeights(final PageReference reference, final StorageEngineReader reader) {
      final Page page = reader.loadHOTPage(reference);
      if (page instanceof HOTLeafPage) {
        return 0;
      }
      final HOTIndirectPage indirect = assertInstanceOf(HOTIndirectPage.class, page);
      int height = 0;
      for (int slot = 0; slot < indirect.getNumChildren(); slot++) {
        height = Math.max(height, assertStoredHeights(indirect.getChildReference(slot), reader) + 1);
      }
      assertEquals(height, indirect.getHeight(), "stored height must equal the reference walk");
      return height;
    }

    /** The keys of the trie as the open transaction sees it. */
    List<Long> keys() {
      return List.copyOf(expected.keySet());
    }

    void put(final long slot, final byte[] value) {
      storage.putBlob(slot, value);
      expected.put(slot, value);
      verify(engine, expected);
    }

    void commitBaselineAndReopen() {
      verify(engine, expected);
      baseline = new TreeMap<>(expected);
      Objects.requireNonNull(transaction).commit();
      close();
      Databases.clearGlobalCaches();
      database = Databases.openJsonDatabase(databasePath);
      openWriter();
      verify(engine, Objects.requireNonNull(baseline));
    }

    void commitAndVerifyHistory(final String scenario) {
      final Map<Long, byte[]> baseline = Objects.requireNonNull(this.baseline);
      Objects.requireNonNull(transaction).commit();
      close();
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> reopened = Databases.openJsonDatabase(databasePath);
          JsonResourceSession resource = reopened.beginResourceSession(RESOURCE)) {
        assertEquals(2, resource.getMostRecentRevisionNumber());
        try (JsonNodeReadOnlyTrx original = resource.beginNodeReadOnlyTrx(1);
            JsonNodeReadOnlyTrx changed = resource.beginNodeReadOnlyTrx(2)) {
          verify(original.getStorageEngineReader(), baseline);
          verify(changed.getStorageEngineReader(), expected);
        }
      }
      System.out.println("[hot-live] " + scenario + "; versioning=" + versioning + "; cold revision 1="
          + baseline.size() + " exact blobs; cold revision 2=" + expected.size()
          + " exact blobs; structural invariant valid in both revisions");
    }

    /**
     * Read the committed revision through a reader opened after a failure, while the write transaction
     * is still open, and require it to hold exactly the baseline. This is how "no published revision
     * changed" is observed without ending the transaction first.
     *
     * @param scenario what happened, for the record this prints
     */
    void verifyBaselineThroughFreshReader(final String scenario) {
      final Map<Long, byte[]> baseline = Objects.requireNonNull(this.baseline);
      try (JsonNodeReadOnlyTrx reader = Objects.requireNonNull(session).beginNodeReadOnlyTrx(1)) {
        verify(reader.getStorageEngineReader(), baseline);
      }
      System.out.println("[hot-live] " + scenario + "; a reader opened afterwards still sees revision 1="
          + baseline.size() + " exact blobs");
    }

    void rollbackAndVerifyBaseline(final String scenario) {
      final Map<Long, byte[]> baseline = Objects.requireNonNull(this.baseline);
      Objects.requireNonNull(transaction).rollback();
      close();
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> reopened = Databases.openJsonDatabase(databasePath);
          JsonResourceSession resource = reopened.beginResourceSession(RESOURCE);
          JsonNodeReadOnlyTrx original = resource.beginNodeReadOnlyTrx(1)) {
        assertEquals(1, resource.getMostRecentRevisionNumber(), "rollback must not publish a revision");
        verify(original.getStorageEngineReader(), baseline);
      }
      System.out.println("[hot-live] " + scenario + "; rollback then cold reopen: revision 1=" + baseline.size()
          + " exact blobs; no new revision; structural invariant valid");
    }

    @Override
    public void close() {
      if (transaction != null) {
        transaction.close();
        transaction = null;
      }
      if (session != null) {
        session.close();
        session = null;
      }
      if (database != null) {
        database.close();
        database = null;
      }
    }
  }
}
