/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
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
import io.sirix.io.StorageType;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How many groups and parts a read of all groups asks for with one request, and when it asks (FMT-605).
 *
 * <p>
 * The unit is the common read: how many pages one names, and after how many groups it comes. That the
 * leaves really come with few accesses to the file is {@link TemporalAggregateGroupScanWorkBudgetTest}.
 */
@Isolated
final class TemporalAggregateGroupWindowWorkBudgetTest {
  private static final int MAXIMUM_GROUPS = 1_024;
  private static final int MAXIMUM_PARTS = 4_096;
  private static final int PARTS_OF_A_GROUP = 8;
  private static final int GROUPS_OF_A_WINDOW = MAXIMUM_PARTS / PARTS_OF_A_GROUP;
  private static final int PARTS_OF_NO_GROUP = 4_000;

  @TempDir
  Path directory;

  @Test
  @Verifies("FMT-605")
  @DisplayName("a request holds the groups until they have 4,096 parts, and one page is read alone")
  void aRequestEndsWithThePartsItMayHold() {
    final Scan scan = scan(4 * GROUPS_OF_A_WINDOW, PARTS_OF_A_GROUP, false);

    assertEquals(MAXIMUM_PARTS, scan.largestRequestForParts());
    final int alone = scan.onlyGroupWithALoneRead();
    assertTrue(alone <= GROUPS_OF_A_WINDOW, () -> "a page was read alone for group " + alone);
    for (final Request request : scan.forParts()) {
      assertTrue(request.groupsBefore == alone || request.groupsBefore % GROUPS_OF_A_WINDOW == 0, request::toString);
    }
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("a request holds 1,024 groups at most")
  void aRequestEndsWithTheGroupsItMayHold() {
    final Scan scan = scan(3 * MAXIMUM_GROUPS, 1, false);

    assertEquals(MAXIMUM_GROUPS, scan.largestRequestForParts());
    // The request behind the groups among which a page was missing is the first for parts.
    final int alone = scan.onlyGroupWithALoneRead();
    final int asked = scan.forParts().getFirst().groupsBefore();
    assertTrue(asked - MAXIMUM_GROUPS < alone && alone <= asked, () -> alone + " before the request at " + asked);
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("once no page is missing, the tree is not gone down ahead again")
  void nothingIsAskedForWhileNoPageIsMissing() {
    final Scan scan = scan(6 * GROUPS_OF_A_WINDOW, PARTS_OF_A_GROUP, true);

    assertFalse(scan.forParts().isEmpty());
    // The first groups bring the eight parts, those of the next request find them, and no later one asks.
    for (final Request request : scan.forParts()) {
      assertTrue(request.groupsBefore <= GROUPS_OF_A_WINDOW, request::toString);
    }
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("the leaves of the heads come two at first, then twice as many, sixteen at most")
  void theLeavesOfTheHeadsComeWithTheirSiblings() {
    final List<Integer> ofOneLevel = sizesOfRequestsForHeads(8_000);
    assertEquals(List.of(2, 4, 8), ofOneLevel.subList(0, 3), ofOneLevel::toString);
    final List<Integer> ofTwoLevels = sizesOfRequestsForHeads(12_000);
    assertEquals(16, ofTwoLevels.stream().mapToInt(Integer::intValue).max().orElseThrow(), ofTwoLevels::toString);
  }

  private List<Integer> sizesOfRequestsForHeads(final int groups) {
    return scan(groups, PARTS_OF_A_GROUP, true).requests.stream().filter(request -> request.groupsBefore == 0)
                                                        .map(Request::pages).toList();
  }

  @Test
  @Verifies("FMT-605")
  @DisplayName("with more groups than the caller allows none is given out")
  void moreGroupsThanAllowedAreRefused() {
    final Path path = store(40, 2, false);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("resource");
        StorageEngineReader engine = session.beginStorageEngineReader();
        TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(engine, 0)) {
      final List<byte[]> keys = new ArrayList<>();
      assertFalse(storage.groupsWithParts(39, (key, group) -> keys.add(key)));
      assertEquals(0, keys.size());
      assertTrue(storage.groupsWithParts(40, (key, group) -> keys.add(key)));
      assertEquals(40, keys.size());
    }
  }

  private record Request(int pages, int groupsBefore) {
  }

  /** What one cold read of all groups asked for, and the groups, counted from 1, that read a page alone. */
  private record Scan(List<Request> requests, List<Integer> groupsWithALoneRead) {
    private List<Request> forParts() {
      return requests.stream().filter(request -> request.groupsBefore > 0).toList();
    }

    /** The leaves of the heads bring the first leaves of the parts with them; the first page behind them is read alone. */
    private int onlyGroupWithALoneRead() {
      assertEquals(1, groupsWithALoneRead.size(), groupsWithALoneRead::toString);
      return groupsWithALoneRead.getFirst();
    }

    private int largestRequestForParts() {
      return forParts().stream().mapToInt(Request::pages).max().orElseThrow();
    }
  }

  private Scan scan(final int groups, final int partsOfAGroup, final boolean shared) {
    final Path path = store(groups, partsOfAGroup, shared);
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        JsonResourceSession session = database.beginResourceSession("resource");
        StorageEngineReader engine = session.beginStorageEngineReader()) {
      final CommonReads common = new CommonReads(engine);
      final List<Integer> alone = new ArrayList<>();
      try (TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(common, 0)) {
        assertTrue(storage.groupsWithParts(groups, (key, group) -> {
          final long before = engine.hotPagesReadAlone();
          common.groups++;
          for (final long part : group.parts()) {
            assertEquals(part(part).length, storage.parts().read(part, 0).length);
          }
          if (engine.hotPagesReadAlone() != before) {
            alone.add(common.groups);
          }
        }));
      }
      assertEquals(groups, common.groups);
      return new Scan(common.requests, alone);
    }
  }

  /** Groups with parts of their own, or with the same parts for all, far behind the heads, written by one commit. */
  private Path store(final int groups, final int partsOfAGroup, final boolean shared) {
    final Path path = directory.resolve("database-" + groups);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(
          ResourceConfiguration.newBuilder("resource").storageType(StorageType.FILE_CHANNEL).build());
      try (JsonResourceSession session = database.beginResourceSession("resource");
          JsonNodeTrx writer = session.beginNodeTrx();
          TemporalAggregateStorage storage = new TemporalAggregateStorage(writer.getStorageEngineWriter(), 0)) {
        final int parts = shared ? PARTS_OF_NO_GROUP + partsOfAGroup : groups * partsOfAGroup;
        for (int part = 1; part <= parts; part++) {
          storage.putPart(part, part(part));
        }
        final byte[] tiers = new byte[partsOfAGroup];
        tiers[0] = 3;
        for (int group = 0; group < groups; group++) {
          final long[] ids = new long[partsOfAGroup];
          final int first = 1 + (shared ? PARTS_OF_NO_GROUP : group * partsOfAGroup);
          Arrays.setAll(ids, index -> first + index);
          storage.put(new byte[] {1, (byte) (group >>> 8), (byte) group}, new GroupHead(1, 3, ids, tiers).encode());
        }
        writer.commit();
      }
    }
    return path;
  }

  private static byte[] part(final long id) {
    final byte[] bytes = new byte[40 + (int) (id % 60)];
    Arrays.fill(bytes, (byte) id);
    return bytes;
  }

  private static final class CommonReads extends AbstractForwardingStorageEngineReader {
    private final StorageEngineReader delegate;
    private final List<Request> requests = new ArrayList<>();
    private int groups;

    private CommonReads(final StorageEngineReader delegate) {
      this.delegate = delegate;
    }

    @Override
    public int loadHOTPagesTogether(final PageReference[] references, final int count) {
      requests.add(new Request(count, groups));
      return super.loadHOTPagesTogether(references, count);
    }

    @Override
    protected StorageEngineReader delegate() {
      return delegate;
    }
  }
}
