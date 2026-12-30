package io.sirix.budget;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sun.management.ThreadMXBean;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.ShardedPageCache;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.hot.HOTLongBulkIndexLoader;
import io.sirix.index.hot.HOTLongIndexWriter;
import io.sirix.index.hot.PathKeySerializer;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/**
 * The sibling read of an ordinary put must cost neither an allocation nor a guard.
 *
 * <p>
 * Four groups of keys make four leaves. A put just above a group's last key extends that leaf's
 * range, so the writer compares the key with the first key of the next leaf. Next to group 0 that
 * neighbour is a committed leaf, which the page cache owns and may evict; next to group 2 it is a
 * leaf this transaction already changed, which the transaction log owns. The writer reads the
 * committed neighbour unheld and checks afterwards that it was not evicted, instead of holding it,
 * because this comparison is on the path of every such put. The two puts run the same code
 * otherwise, so their allocation must be equal, and neither may take a guard on a leaf of the page
 * cache.
 * </p>
 */
@Isolated
@DisplayName("The sibling read of an ordinary HOT put allocates nothing and takes no guard")
final class HotWriterLeafRetentionAllocationBudgetTest {

  private static final String RESOURCE = "hot-writer-leaf-retention-allocation";
  private static final int INDEX_NUMBER = 0;

  /** A power of two, so the bulk-built trie splits between the groups. */
  private static final int GROUPS = 4;

  /** More than half a leaf: two groups never share one, and every leaf has room for the puts. */
  private static final int GROUP_KEYS = 257;

  /**
   * Five passes and one check of 32 puts each add 192 entries to a leaf that starts with 257 and
   * holds 512, so no put of this test splits a leaf.
   */
  private static final int PASSES = 5;
  private static final int PUTS_PER_PASS = 32;

  /** Passes over a whole group with puts that change nothing; the last one counts. */
  private static final int POSTING_PASSES = 40;

  /** The resource of the opaque-value fixture; its index is a temporal aggregate. */
  private static final String OPAQUE_RESOURCE = "hot-writer-leaf-retention-allocation-opaque";

  /** The value every entry of the opaque fixture holds, and the one the measured puts bring. */
  private static final byte[] OPAQUE_VALUE = opaqueValue();

  /** The namespace byte a temporal-aggregate slot key carries before its id. */
  private static final byte OPAQUE_NAMESPACE = 2;

  /** One smallest object per put: the allowance of a put that must copy nothing. */
  private static final int BYTES_PER_UNCHANGING_PUT = 16;

  @TempDir
  Path temporaryDirectory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  @DisplayName("a put beside a committed neighbour allocates exactly what a put beside a logged neighbour does")
  void readingACommittedNeighbourAllocatesNothingAndTakesNoGuard() {
    final var platformBean = ManagementFactory.getThreadMXBean();
    assumeTrue(platformBean instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platformBean;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    final Path path = temporaryDirectory.resolve("database");
    storeGroups(path);

    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx transaction = session.beginNodeTrx()) {
      final HOTLongIndexWriter writer =
          HOTLongIndexWriter.create(transaction.getStorageEngineWriter(), IndexType.PATH, INDEX_NUMBER);
      @SuppressWarnings("unchecked")
      final ShardedPageCache<HOTLeafPage> cache =
          (ShardedPageCache<HOTLeafPage>) transaction.getStorageEngineWriter().getBufferManager().getHOTLeafPageCache();
      // A put inside group 3's range hands that leaf to the transaction log.
      writer.indexNodeKey(key(3, 0) + 1L, 1L);

      final long thread = Thread.currentThread().threadId();
      int ordinal = GROUP_KEYS;
      long besideCommitted = 0;
      long besideLogged = 0;
      // Warm-up and measurement share one call site each; the last pass is the one that counts.
      for (int pass = 0; pass < PASSES; pass++) {
        besideCommitted = 0;
        besideLogged = 0;
        for (int put = 0; put < PUTS_PER_PASS; put++, ordinal++) {
          besideCommitted += putAllocatedBytes(writer, key(0, ordinal), bean, thread);
          besideLogged += putAllocatedBytes(writer, key(2, ordinal), bean, thread);
        }
      }
      assertEquals(besideLogged, besideCommitted,
          "reading the committed neighbour must not allocate (bytes over " + PUTS_PER_PASS + " puts)");

      // The puts beside group 0 loaded group 1's leaf into the page cache: that is the read. Taking a
      // guard marks a leaf as recently used, so with the marks cleared neither kind of put may leave
      // one behind.
      final HOTLeafPage committedNeighbour = cachedLeafStartingAt(cache, key(1, 0));
      assertNotNull(committedNeighbour, "the puts beside group 0 must have read group 1's committed leaf");
      clearHot(cache);
      for (int put = 0; put < PUTS_PER_PASS; put++, ordinal++) {
        writer.indexNodeKey(key(2, ordinal), 1L);
        writer.indexNodeKey(key(0, ordinal), 1L);
      }
      assertFalse(anyHot(cache), "an ordinary put must not take a guard on a leaf of the page cache");
      assertEquals(0, committedNeighbour.getGuardCount(), "no guard may outlive a put");
      assertFalse(committedNeighbour.isClosed(), "the committed neighbour is still the one the puts read");
      System.out.println("[hot-live] ordinary PATH puts after cold reopen: " + PUTS_PER_PASS
          + " puts beside committed neighbour=" + besideCommitted + " allocated bytes; beside logged neighbour="
          + besideLogged + " allocated bytes; cache leaves hot=false; committed neighbour guards=0 and still open");
      transaction.rollback();
    }
  }

  /**
   * TXN-313: a put decides on the stored leaf. One that finds its posting there holds that leaf for
   * the decision and copies nothing, so it allocates what the same put allocates on a leaf the
   * transaction owns, whose postings it finds without holding anything. Every put is the first one of
   * its writer, so nothing an earlier put left behind hides a cost.
   */
  @Test
  @DisplayName("a put that finds its posting in a stored leaf allocates what it allocates on a logged leaf")
  void findingAPostingInAStoredLeafAllocatesNothing() {
    final var platformBean = ManagementFactory.getThreadMXBean();
    assumeTrue(platformBean instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platformBean;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    final Path path = temporaryDirectory.resolve("database");
    storeGroups(path);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx transaction = session.beginNodeTrx()) {
      final StorageEngineWriter engine = transaction.getStorageEngineWriter();
      HOTLongIndexWriter.create(engine, IndexType.PATH, INDEX_NUMBER).indexNodeKey(key(3, 0) + 1L, 1L);
      final long thread = Thread.currentThread().threadId();
      long stored = 0;
      long logged = 0;
      for (int pass = 0; pass < POSTING_PASSES; pass++) {
        stored = 0;
        logged = 0;
        for (int ordinal = 0; ordinal < GROUP_KEYS; ordinal++) {
          stored += putAllocatedBytes(HOTLongIndexWriter.create(engine, IndexType.PATH, INDEX_NUMBER), key(1, ordinal),
              bean, thread);
          logged += putAllocatedBytes(HOTLongIndexWriter.create(engine, IndexType.PATH, INDEX_NUMBER), key(3, ordinal),
              bean, thread);
        }
      }
      assertEquals(logged, stored, "bytes over " + GROUP_KEYS + " puts of a posting that is there");
      transaction.rollback();
    }
  }

  /**
   * TXN-313 for an index whose values are opaque bytes: a put of the value the entry already holds
   * decides on the stored leaf through {@code valueEquals} and copies nothing.
   *
   * <p>
   * The bound is one smallest object per put and not an exact zero. An exact-zero allocation budget
   * is measured through {@code ZeroAllocationBudget}; this bounded comparison shares its no-top-tier
   * fork to exclude compile-request allocations, but stays outside the exact-zero contract. The bound
   * uses full pages for the opaque fixture so the shared writer's decision is measured with at most
   * eight child lanes, whose routing is allocation-free without the top tier (CONV-310). The aggregate
   * writer's smaller production leaf limit is tested separately by FMT-604. The bound
   * also holds where the writer still copies the leaf into the log before it decides, which it has
   * to: this fork runs before every filtered run of {@code :sirix-core:test}, so a red one would
   * leave the fail-before proofs of this change (CONV-308) without a base arm. Measured over
   * {@link #GROUP_KEYS} puts: 0 bytes with the fix, 888 and in another run 1,464 without it, where
   * the leaf is in the log and renews its slot memory in a lump now and then, and 10,280 when every
   * put copies the value.
   * </p>
   *
   * <p>
   * The logged arm is no baseline to compare the stored one with, because a logged leaf takes the
   * value through {@code putOrReplace}, which rewrites the slot whatever it held, where an equal
   * posting leaves the slot alone. Its bytes are measured and printed, not asserted. The first put,
   * of a key its leaf does not hold, is the positive control: it has to copy that leaf on any tree,
   * so the bound is a property of the equal value and not of a meter that reads nothing. A put of
   * another value under a key of the measured group follows the bound and is printed as well: it
   * copies the stored leaf (2,656 bytes) where the writer decides first, and finds the leaf in the
   * log, where it costs nothing, where it does not. Both arms run on one writer, because opening a
   * temporal-aggregate writer prepares its index page, which is work of the opening and not of a put.
   * </p>
   */
  @Test
  @DisplayName("a put of the value a stored leaf holds stays under one object per put")
  void puttingTheStoredOpaqueValueAgainCopiesNoLeaf() {
    final var platformBean = ManagementFactory.getThreadMXBean();
    assumeTrue(platformBean instanceof ThreadMXBean);
    final ThreadMXBean bean = (ThreadMXBean) platformBean;
    assumeTrue(bean.isThreadAllocatedMemorySupported());
    if (!bean.isThreadAllocatedMemoryEnabled()) {
      bean.setThreadAllocatedMemoryEnabled(true);
    }
    final Path path = temporaryDirectory.resolve("opaque-database");
    storeOpaqueGroups(path);
    final byte[][] storedKeys = opaqueKeys(1);
    final byte[][] loggedKeys = opaqueKeys(3);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession(OPAQUE_RESOURCE);
        JsonNodeTrx transaction = session.beginNodeTrx()) {
      final TemporalAggregateStorage storage =
          TemporalAggregateStorage.withFullPagesForTesting(transaction.getStorageEngineWriter(), INDEX_NUMBER);
      try {
        final long thread = Thread.currentThread().threadId();
        // A key group 3 does not hold yet hands that leaf to the transaction log, and is the
        // positive control: a put that has to copy a leaf costs far more than one small object.
        final long copying = putAllocatedBytes(storage, opaqueKey(3, GROUP_KEYS), bean, thread);
        assertTrue(copying > BYTES_PER_UNCHANGING_PUT,
            "a put of a key its leaf does not hold must copy it: " + copying + " allocated bytes");

        long stored = 0;
        long logged = 0;
        for (int pass = 0; pass < POSTING_PASSES; pass++) {
          stored = 0;
          logged = 0;
          for (int ordinal = 0; ordinal < GROUP_KEYS; ordinal++) {
            stored += putAllocatedBytes(storage, storedKeys[ordinal], bean, thread);
            logged += putAllocatedBytes(storage, loggedKeys[ordinal], bean, thread);
          }
        }
        final long bound = (long) BYTES_PER_UNCHANGING_PUT * GROUP_KEYS;
        assertTrue(stored <= bound, "bytes over " + GROUP_KEYS + " puts of the value that is there: " + stored
            + " above the bound of " + bound);

        final long changing = putAllocatedBytes(storage, storedKeys[0], otherValue(), bean, thread);
        System.out.println("[hot-live] opaque puts of the stored value: " + GROUP_KEYS + " puts on a stored leaf="
            + stored + " allocated bytes against a bound of " + bound + "; on a logged leaf=" + logged
            + " allocated bytes; the first put of an absent key=" + copying + "; one changing put=" + changing);
      } finally {
        storage.close();
      }
      transaction.rollback();
    }
  }

  private static long putAllocatedBytes(final TemporalAggregateStorage storage, final byte[] key,
      final ThreadMXBean bean, final long thread) {
    return putAllocatedBytes(storage, key, OPAQUE_VALUE, bean, thread);
  }

  private static long putAllocatedBytes(final TemporalAggregateStorage storage, final byte[] key, final byte[] value,
      final ThreadMXBean bean, final long thread) {
    final long before = bean.getThreadAllocatedBytes(thread);
    storage.put(key, value);
    return bean.getThreadAllocatedBytes(thread) - before;
  }

  /** Commit the {@link #GROUPS} groups into a temporal-aggregate index and drop the caches. */
  private static void storeOpaqueGroups(final Path path) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(OPAQUE_RESOURCE).versioningApproach(VersioningType.FULL).build()));
      try (JsonResourceSession session = database.beginResourceSession(OPAQUE_RESOURCE);
          JsonNodeTrx load = session.beginNodeTrx()) {
        final TemporalAggregateStorage storage =
            TemporalAggregateStorage.withFullPagesForTesting(load.getStorageEngineWriter(), INDEX_NUMBER);
        try {
          // Ordinal before group, so the first leaf sees all four groups and splits between them
          // instead of growing as an ascending append would.
          for (int ordinal = 0; ordinal < GROUP_KEYS; ordinal++) {
            for (int group = 0; group < GROUPS; group++) {
              storage.put(opaqueKey(group, ordinal), OPAQUE_VALUE);
            }
          }
        } finally {
          storage.close();
        }
        load.commit();
        try (StorageEngineReader reader = session.beginStorageEngineReader(1)) {
          final PageReference root = reader.getTemporalAggregateIndexPage(reader.getActualRevisionRootPage())
              .getIndexReference(INDEX_NUMBER);
          final HOTIndirectPage branch = assertInstanceOf(HOTIndirectPage.class, reader.loadHOTPage(root));
          assertTrue(branch.getNumChildren() <= Long.BYTES,
              "the no-top-tier budget needs routing that allocates nothing in that tier");
          for (int child = 0; child < branch.getNumChildren(); child++) {
            assertInstanceOf(HOTLeafPage.class, reader.loadHOTPage(branch.getChildReference(child)));
          }
        }
      }
    }
    Databases.clearGlobalCaches();
  }

  private static byte[][] opaqueKeys(final int group) {
    final byte[][] keys = new byte[GROUP_KEYS][];
    for (int ordinal = 0; ordinal < GROUP_KEYS; ordinal++) {
      keys[ordinal] = opaqueKey(group, ordinal);
    }
    return keys;
  }

  /** The slot key of {@link #key(int, int)} in the temporal-aggregate namespace. */
  private static byte[] opaqueKey(final int group, final int ordinal) {
    return ByteBuffer.allocate(1 + Long.BYTES).put(OPAQUE_NAMESPACE).putLong(key(group, ordinal)).array();
  }

  /** Longer than one eight-byte stride and not a multiple of it, so the whole compare runs. */
  private static byte[] opaqueValue() {
    final byte[] value = new byte[21];
    for (int index = 0; index < value.length; index++) {
      value[index] = (byte) (index + 1);
    }
    return value;
  }

  /**
   * {@link #OPAQUE_VALUE} with its last byte changed: the same length, so only the compare decides.
   */
  private static byte[] otherValue() {
    final byte[] value = OPAQUE_VALUE.clone();
    value[value.length - 1] ^= (byte) 0xFF;
    return value;
  }

  private static long putAllocatedBytes(final HOTLongIndexWriter writer, final long key, final ThreadMXBean bean,
      final long thread) {
    final long before = bean.getThreadAllocatedBytes(thread);
    writer.indexNodeKey(key, 1L);
    return bean.getThreadAllocatedBytes(thread) - before;
  }

  /** Commit the {@link #GROUPS} groups, one leaf each, and drop the caches. */
  private static void storeGroups(final Path path) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(path)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(VersioningType.FULL).build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx load = session.beginNodeTrx()) {
        final HOTLongBulkIndexLoader loader =
            HOTLongIndexWriter.create(load.getStorageEngineWriter(), IndexType.PATH, INDEX_NUMBER).createBulkLoader();
        for (int group = 0; group < GROUPS; group++) {
          for (int ordinal = 0; ordinal < GROUP_KEYS; ordinal++) {
            loader.add(key(group, ordinal), 1L);
          }
        }
        loader.flush();
        load.commit();
      }
    }
    Databases.clearGlobalCaches();
  }

  private static @Nullable HOTLeafPage cachedLeafStartingAt(final ShardedPageCache<HOTLeafPage> cache, final long key) {
    final byte[] serialized = new byte[Long.BYTES];
    PathKeySerializer.INSTANCE.serialize(key, serialized, 0);
    for (final HOTLeafPage leaf : cache.asMap().values()) {
      if (leaf.getEntryCount() > 0 && Arrays.equals(leaf.getFirstKey(), 0, Long.BYTES, serialized, 0, Long.BYTES)) {
        return leaf;
      }
    }
    return null;
  }

  private static void clearHot(final ShardedPageCache<HOTLeafPage> cache) {
    for (final HOTLeafPage leaf : cache.asMap().values()) {
      leaf.clearHot();
    }
  }

  private static boolean anyHot(final ShardedPageCache<HOTLeafPage> cache) {
    for (final HOTLeafPage leaf : cache.asMap().values()) {
      if (leaf.isHot()) {
        return true;
      }
    }
    return false;
  }

  /** Groups differ above bit 32, the keys of one group between bits 16 and 32. */
  private static long key(final int group, final int ordinal) {
    return ((long) group << 32) | ((long) ordinal << 16);
  }
}
