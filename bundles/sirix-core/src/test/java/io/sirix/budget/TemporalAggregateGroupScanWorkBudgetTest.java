/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.AbstractForwardingStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.aggregate.TemporalAggregateStorage.GroupHead;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.hot.reader.HOTTrieReader;
import io.sirix.io.StorageType;
import io.sirix.page.PageReference;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A read of all groups asks the file for the leaves of its parts together (FMT-605).
 *
 * <p>
 * The unit is the read buffer borrowed for one access to the file: one for a page that is read alone
 * and one for a stretch of neighbouring pages. Groups get new parts in several commits, each of which
 * touches other groups in another order, so the parts of neighbouring groups lie in many leaves. A
 * read of one leaf at a time takes one access for each of them.
 */
@Isolated
final class TemporalAggregateGroupScanWorkBudgetTest {
  private static final int GROUPS = 700;
  private static final int COMMITS = 4;

  @TempDir
  Path directory;

  /** What is stored: the parts of each group by the group's key, and each part by its number. */
  private final Map<String, long[]> groups = new TreeMap<>();
  private final List<byte[]> parts = new ArrayList<>(List.of(new byte[0]));

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-605")
  void aColdReadOfAllGroupsFetchesItsLeavesTogether(final VersioningType strategy) {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource")
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(strategy)
                                                   .maxNumberOfRevisionsToRestore(3)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("resource")) {
        final Random random = new Random(605);
        for (int commit = 0; commit < COMMITS; commit++) {
          write(session, commit, random);
        }
      }
    }

    final int leaves = scan(path, Arm.LEAVES).reads;
    final Scan refused = scan(path, Arm.REFUSED);
    final Scan together = scan(path, Arm.TOGETHER);
    final String counts = strategy + ": " + leaves + " leaves, reads one by one " + refused.reads + ", together "
        + together.reads + ", a second time " + together.secondReads;
    assertTrue(refused.calls > 0 && refused.reads >= leaves,
        "a refused common read leaves every page to the read that needs it: " + counts);
    assertTrue(together.reads * 8 < refused.reads, counts);
    assertEquals(0, together.secondReads, counts);
    assertEquals(0, together.secondCalls, "nothing is missing, so nothing is asked for together");
  }

  /** The leaves of the tree, a scan whose common reads are refused, and one whose common reads are served. */
  private enum Arm {
    LEAVES, REFUSED, TOGETHER
  }

  private record Scan(int reads, int calls, int secondReads, int secondCalls) {
  }

  /** One cold read of all groups with every part of theirs, compared with what was stored, and a second one. */
  private Scan scan(final Path path, final Arm arm) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("resource");
        StorageEngineReader engine = session.beginStorageEngineReader()) {
      final CommonReads common = new CommonReads(engine, arm == Arm.REFUSED);
      if (arm == Arm.LEAVES) {
        return new Scan(leaves(engine), 0, 0, 0);
      }
      try (TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(common, 0)) {
        final long start = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
        readAll(storage);
        final long first = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
        final int calls = common.calls;
        readAll(storage);
        return new Scan((int) (first - start), calls,
            (int) (EngineWorkCounters.SCRATCH_READ_BORROWS.read() - first), common.calls - calls);
      }
    }
  }

  private void readAll(final TemporalAggregateStorage.Reader storage) {
    final Map<String, long[]> read = new TreeMap<>();
    final TemporalAggregateStorage.GroupConsumer consumer = (key, group) -> {
      for (final long part : group.parts()) {
        assertArrayEquals(parts.get((int) part), storage.parts().read(part, 0), "part " + part);
      }
      read.put(HexFormat.of().formatHex(key), group.parts());
    };
    assertTrue(storage.groupsWithParts(GROUPS, consumer));
    assertEquals(groups.keySet(), read.keySet());
    groups.forEach((key, ids) -> assertArrayEquals(ids, read.get(key), key));
  }

  private static int leaves(final StorageEngineReader engine) {
    final PageReference root = Objects.requireNonNull(
        engine.getTemporalAggregateIndexPage(engine.getActualRevisionRootPage()).getIndexReference(0));
    int leaves = 0;
    try (HOTTrieReader trie = new HOTTrieReader(engine)) {
      for (HOTLeafPage leaf = trie.navigateToLeftmostLeaf(root); leaf != null; leaf = trie.advanceToNextLeaf()) {
        leaves++;
      }
    }
    return leaves;
  }

  /** The first commit gives every group its first part, each later one a part to every other group. */
  private void write(final JsonResourceSession session, final int commit, final Random random) {
    final List<Integer> touched = new ArrayList<>();
    for (int group = 0; group < GROUPS; group++) {
      if (commit == 0 || random.nextBoolean()) {
        touched.add(group);
      }
    }
    if (commit > 0) {
      Collections.shuffle(touched, random);
    }
    try (JsonNodeTrx writer = session.beginNodeTrx();
        TemporalAggregateStorage storage = new TemporalAggregateStorage(writer.getStorageEngineWriter(), 0)) {
      for (final int group : touched) {
        final byte[] key = {1, (byte) (group >>> 8), (byte) group};
        final long[] before = groups.getOrDefault(HexFormat.of().formatHex(key), new long[0]);
        final long[] ids = Arrays.copyOf(before, before.length + 1);
        final byte[] part = new byte[300 + random.nextInt(600)];
        random.nextBytes(part);
        ids[before.length] = parts.size();
        parts.add(part);
        storage.putPart(ids[before.length], part);
        final byte[] tiers = new byte[ids.length];
        tiers[0] = 3;
        storage.put(key, new GroupHead(1, 3, ids, tiers).encode());
        groups.put(HexFormat.of().formatHex(key), ids);
      }
      writer.commit();
    }
  }

  /** Counts the common reads that are asked for, and can refuse them. */
  private static final class CommonReads extends AbstractForwardingStorageEngineReader {
    private final StorageEngineReader delegate;
    private final boolean refusing;
    private int calls;

    private CommonReads(final StorageEngineReader delegate, final boolean refusing) {
      this.delegate = delegate;
      this.refusing = refusing;
    }

    @Override
    public int loadHOTPagesTogether(final PageReference[] references, final int count) {
      calls++;
      if (refusing) {
        throw new IllegalStateException("no common read");
      }
      return delegate.loadHOTPagesTogether(references, count);
    }

    @Override
    protected StorageEngineReader delegate() {
      return delegate;
    }
  }
}
