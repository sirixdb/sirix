/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import it.unimi.dsi.fastutil.longs.LongArrayList;
import io.brackit.query.jdm.Type;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.RemovalStore.Change;
import io.sirix.access.trx.node.RemovalStore.Content;
import io.sirix.access.trx.node.RemovalStore.Kind;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.BulkSpliceTestBridge;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.path.JsonPathText;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-711: the memory that the leaves of a new index take when all of them are built. The oracle is
 * an index whose leaves never leave the memory before the commit.
 */
@Isolated("counts the frames of the shared pool")
@Verifies("TXN-711")
final class IndexCreationMemoryBoundTest {

  /** The bound of a flush here, in leaves; production derives it from the memory pool. */
  private static final int BOUND = 16;

  /** More than any fixture has: nothing is written before the commit. */
  private static final int NEVER = 1 << 20;

  /** The leaves of the nodes that are not complete: the indexes here have at most two levels. */
  private static final int OPEN_NODES = 2 * 32;

  private static final int RECORDS = 16_000;

  /** Records of a bulk load, whose index has short texts and therefore fewer leaves. */
  private static final int LOADED = 4 * RECORDS;

  private static final List<IndexType> ALL = List.of(IndexType.CAS, IndexType.PATH, IndexType.NAME);

  /** Two runs of the same change differ by some words, as their commit times compress differently. */
  private static final double COMMIT_TIMES = 64;

  @TempDir
  Path directory;

  private int stores;

  private long mostFrameBytes;

  @AfterEach
  void restoreTheSeams() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
    BulkSpliceTestBridge.observePublications(null);
  }

  static Stream<Arguments> creations() {
    final List<Arguments> creations = new ArrayList<>();
    for (final boolean xml : new boolean[] {false, true}) {
      for (final VersioningType versioning : VersioningType.values()) {
        creations.add(Arguments.of(new Kind(xml, HashType.ROLLING, versioning, false, false),
            AfterCommitState.KEEP_OPEN, List.of(IndexType.CAS)));
      }
      final Kind kind = new Kind(xml, HashType.NONE, VersioningType.SLIDING_SNAPSHOT, false, true);
      creations.add(Arguments.of(kind, AfterCommitState.KEEP_OPEN, ALL));
      creations.add(Arguments.of(kind, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH, ALL));
    }
    return creations.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("creations")
  @DisplayName("a new index holds no more leaves than a flush allows, and stores what it stores without a flush")
  void aNewIndexHoldsABoundedNumberOfLeaves(final Kind kind, final AfterCommitState mode,
      final List<IndexType> indexes) {
    StorageEpochTestSupport.setPlainTransactionBound(NEVER);
    final Created unflushed = created(kind, AfterCommitState.KEEP_OPEN, indexes, RECORDS);
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final Created small = created(kind, mode, indexes, RECORDS / 2);
    final Created large = created(kind, mode, indexes, RECORDS);

    assertEquals(0, unflushed.flushes, "below its bound a creation writes nothing");
    final int most = BOUND + OPEN_NODES;
    assertTrue(unflushed.leaves > most, "the index has many more leaves: " + unflushed.leaves);
    assertTrue(small.leaves <= most && large.leaves <= most,
        "leaves in memory, small " + small.leaves + " and large " + large.leaves);
    assertEquals(unflushed.uncommitted, large.uncommitted, "what the transaction reads before its commit");
    assertEquals(large.uncommitted, large.after, "the commit stores what the transaction read");
    assertTrue(RemovalStore.entries(large.after, IndexType.CAS) > RECORDS, "every text has its entry");
    if (mode == AfterCommitState.KEEP_OPEN) {
      assertEquals(unflushed.bytes, large.bytes, COMMIT_TIMES, "bytes that the commit added");
    }
  }

  @ParameterizedTest
  @EnumSource(value = IndexType.class, names = {"PATH", "NAME"})
  @DisplayName("a new PATH or NAME index over many different names stays within the bound")
  void aNewIndexOverManyNamesHoldsABoundedNumberOfLeaves(final IndexType index) {
    final Path path = directory.resolve("store" + stores++);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final int names = 60_000;
    final StringBuilder json = new StringBuilder("{");
    for (int name = 0; name < names; name++) {
      json.append(name == 0
          ? "\""
          : ",\"").append("name-").append(name).append("\":1");
    }
    final IndexDef definition = index == IndexType.PATH
        ? IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON)
        : IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r")) {
        try (final var wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append('}').toString()),
              JsonNodeTrx.Commit.NO);
          wtx.commit();
        }
        StorageEpochTestSupport.setPlainTransactionBound(NEVER);
        try (final var wtx = session.beginNodeTrx()) {
          final int leaves = mostLeavesDuring(
              () -> session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(definition), wtx));
          assertTrue(leaves > BOUND + OPEN_NODES, "the index has many more leaves: " + leaves);
          wtx.rollback();
        }
        StorageEpochTestSupport.setPlainTransactionBound(BOUND);
        try (final var wtx = session.beginNodeTrx()) {
          final var controller = session.getWtxIndexController(wtx.getRevisionNumber());
          final int leaves = mostLeavesDuring(() -> controller.createIndexes(Set.of(definition), wtx));
          assertTrue(leaves <= BOUND + OPEN_NODES, "leaves in memory: " + leaves);
          wtx.commit();
        }
        try (final var rtx = session.beginNodeReadOnlyTrx()) {
          final var controller = session.getRtxIndexController(rtx.getRevisionNumber());
          final var hits = index == IndexType.PATH
              ? controller.openPathIndex(rtx.getStorageEngineReader(), definition, null)
              : controller.openNameIndex(rtx.getStorageEngineReader(), definition,
                  controller.createNameFilter(Set.of()));
          long members = 0;
          while (hits.hasNext()) {
            members += hits.next().getNodeKeys().getLongCardinality();
          }
          assertEquals(names, members, "every member is in the index");
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(names = {"KEEP_OPEN", "CLOSE", "KEEP_OPEN_ASYNC_FLUSH"})
  @DisplayName("a new valid-time index, which grows with every record, stays within the bound as well")
  void aNewValidTimeIndexHoldsABoundedNumberOfLeaves(final AfterCommitState mode) {
    StorageEpochTestSupport.setPlainTransactionBound(NEVER);
    final ValidTime unflushed = validTime(AfterCommitState.KEEP_OPEN);
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final ValidTime flushed = validTime(mode);

    assertTrue(unflushed.leaves > 4 * BOUND, "the index has many more leaves: " + unflushed.leaves);
    assertTrue(flushed.leaves <= 2 * BOUND, "leaves in memory: " + flushed.leaves);
    if (mode != AfterCommitState.KEEP_OPEN_ASYNC_FLUSH) {
      assertEquals(unflushed.bytes, flushed.bytes, COMMIT_TIMES, "bytes that the commit added");
    }
  }

  /**
   * TXN-309: the memory of a load does not grow with its size in any mode, its indexes included. The
   * parallel loader builds them when it has read its last record.
   */
  @ParameterizedTest
  @EnumSource(names = {"KEEP_OPEN", "KEEP_OPEN_ASYNC_FLUSH", "KEEP_OPEN_ASYNC_COMMIT"})
  @Verifies("TXN-309")
  @DisplayName("the indexes of a bulk load stay within the bound in every mode")
  void theIndexesOfABulkLoadHoldABoundedNumberOfLeaves(final AfterCommitState mode) throws IOException {
    StorageEpochTestSupport.setPlainTransactionBound(NEVER);
    final int unflushed = leavesOfALoad(AfterCommitState.KEEP_OPEN);
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final int flushed = leavesOfALoad(mode);

    assertTrue(unflushed > BOUND + OPEN_NODES, "the indexes have many more leaves: " + unflushed);
    assertTrue(flushed <= BOUND + OPEN_NODES, "leaves in memory: " + flushed);
  }

  /** Loads records with a text and a number of their own, and counts what a cold read finds. */
  private int leavesOfALoad(final AfterCommitState mode) throws IOException {
    final Path path = directory.resolve("store" + stores++);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final StringBuilder json = new StringBuilder("[");
    for (int record = 0; record < LOADED; record++) {
      json.append(record == 0
          ? ""
          : ",").append("{\"text\":\"text-").append(record * 7919L % LOADED).append("\"}");
    }
    final IndexDef cas = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(JsonPathText.parse("/[]/text")), 0,
        IndexDef.DbType.JSON);
    final int leaves;
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").build());
      try (final var session = database.beginResourceSession("r"); final var wtx = session.beginNodeTrx(mode)) {
        session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(cas), wtx);
        ParallelBulkJsonImporter.assemble(wtx, new StringReader(json.append(']').toString()), 1 << 16, 2);
        leaves = StorageEpochTestSupport.indexLeavesInMemory(wtx);
        wtx.commit();
        // The transaction goes on: a change after the load is in the index too.
        wtx.moveToDocumentRoot();
        wtx.moveToFirstChild();
        wtx.insertObjectAsFirstChild();
        wtx.insertObjectRecordAsFirstChild("text", new StringValue("text-of-its-own"));
        wtx.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession("r")) {
      assertEquals(LOADED, textsInTheIndex(session, 1, cas), "every record of the load");
      assertEquals(LOADED + 1, textsInTheIndex(session, 2, cas), "and the one behind it");
    }
    return leaves;
  }

  private static long textsInTheIndex(final JsonResourceSession session, final int revision, final IndexDef cas) {
    try (final var rtx = session.beginNodeReadOnlyTrx(revision)) {
      final var controller = session.getRtxIndexController(revision);
      final var hits = controller.openCASIndex(rtx.getStorageEngineReader(), cas,
          controller.createCASFilter(Set.of("/[]/text"), null, SearchMode.EQUAL, new JsonPCRCollector(rtx)));
      long texts = 0;
      while (hits.hasNext()) {
        texts += hits.next().getNodeKeys().getLongCardinality();
      }
      return texts;
    }
  }

  private record ValidTime(int leaves, long bytes) {
  }

  /** Creates the index over random intervals and asks it for some instants, against a plain list. */
  private ValidTime validTime(final AfterCommitState mode) {
    final Path path = directory.resolve("store" + stores++);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Random random = new Random(11);
    final int records = 9_000;
    final Instant[] from = new Instant[records];
    final Instant[] to = new Instant[records];
    final StringBuilder json = new StringBuilder("[");
    for (int record = 0; record < records; record++) {
      from[record] = Instant.ofEpochSecond(random.nextInt(Integer.MAX_VALUE));
      to[record] = from[record].plusSeconds(random.nextInt(1 << 28));
      json.append(record == 0
          ? ""
          : ",").append("{\"from\":\"").append(from[record]).append("\",\"to\":\"").append(to[record]).append("\"}");
    }
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").validTimePaths("from", "to").build());
      try (final var session = database.beginResourceSession("r")) {
        final long bytesBefore;
        final int leaves;
        try (final var wtx = session.beginNodeTrx()) {
          wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
              JsonNodeTrx.Commit.NO);
          wtx.commit();
        }
        bytesBefore = RemovalStore.usedBytes(path);
        try (final var wtx = session.beginNodeTrx(mode)) {
          session.getWtxIndexController(wtx.getRevisionNumber())
                 .createIndexes(Set.of(IndexDefs.createValidTimeIdxDef(
                     Set.of(JsonPathText.parse("/[]/from"), JsonPathText.parse("/[]/to")), 0, IndexDef.DbType.JSON)),
                     wtx);
          leaves = StorageEpochTestSupport.indexLeavesInMemory(wtx);
          wtx.commit();
        }
        try (final var rtx = session.beginNodeReadOnlyTrx()) {
          final IntervalDomain domain = new IntervalDomain();
          final var index = ValidTimeIntervalIndexFactory.createReaderTree(rtx.getStorageEngineReader(), 0, domain);
          for (int probe = 0; probe < 20; probe++) {
            final Instant instant = Instant.ofEpochSecond(random.nextInt(Integer.MAX_VALUE));
            int expected = 0;
            for (int record = 0; record < records; record++) {
              if (!instant.isBefore(from[record]) && instant.isBefore(to[record])) {
                expected++;
              }
            }
            final LongArrayList valid = new LongArrayList();
            index.stab(domain.point(instant), valid::add);
            assertEquals(expected, valid.size(), "records valid at " + instant);
          }
        }
        return new ValidTime(leaves, RemovalStore.usedBytes(path) - bytesBefore);
      }
    }
  }

  @ParameterizedTest(name = "xml={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("the transaction goes on where it stood: a change finds the index, a rollback takes it away")
  void theTransactionGoesOn(final boolean xml) {
    final Kind kind = new Kind(xml, HashType.ROLLING, VersioningType.SLIDING_SNAPSHOT, false, false);
    StorageEpochTestSupport.setPlainTransactionBound(NEVER);
    final Content unflushed = changedAfterCreation(kind);
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final Content flushed = changedAfterCreation(kind);
    assertEquals(unflushed, flushed);
    assertTrue(RemovalStore.entries(flushed, IndexType.CAS) > 0, "the entries beside the removed subtree");

    final Path path = directory.resolve("store" + stores++);
    RemovalStore.create(path, kind, RECORDS / 2);
    try (final RemovalStore store = RemovalStore.open(path, kind);
        final NodeTrx wtx = store.begin(AfterCommitState.KEEP_OPEN)) {
      final Content before = store.content(1);
      store.createIndexes(wtx, ALL);
      wtx.rollback();
      assertEquals(before, store.content(wtx), "after the rollback");
      store.createIndexes(wtx, ALL);
      wtx.commit();
      assertEquals(before, store.content(1), "the revision before has no index");
      assertEquals(before.nodes(), store.content(2).nodes());
      assertTrue(RemovalStore.entries(store.content(2), IndexType.CAS) > RECORDS / 2);
    }
  }

  private Content changedAfterCreation(final Kind kind) {
    final Path path = directory.resolve("store" + stores++);
    RemovalStore.create(path, kind, RECORDS / 2);
    try (final RemovalStore store = RemovalStore.open(path, kind);
        final NodeTrx wtx = store.begin(AfterCommitState.KEEP_OPEN)) {
      final NodeCursor cursor = (NodeCursor) wtx;
      cursor.moveToDocumentRoot();
      cursor.moveToFirstChild();
      cursor.moveToFirstChild();
      final long key = cursor.getNodeKey();
      store.createIndexes(wtx, ALL);
      assertEquals(key, cursor.getNodeKey(), "the cursor stands where it stood");
      assertTrue(cursor.moveToRightSibling(), "and reads the record it stands on");
      store.change(wtx, Change.REMOVE);
      wtx.commit();
    }
    try (final RemovalStore store = RemovalStore.open(path, kind)) {
      return store.content(2);
    }
  }

  /** The frames, in leaves, that a creation has taken when a built index is about to be published. */
  private int mostLeavesDuring(final Runnable creation) {
    final long before = FrameSlotAllocator.getInstance().getActiveMemoryBytes();
    mostFrameBytes = before;
    BulkSpliceTestBridge.observePublications(
        () -> mostFrameBytes = Math.max(mostFrameBytes, FrameSlotAllocator.getInstance().getActiveMemoryBytes()));
    creation.run();
    BulkSpliceTestBridge.observePublications(null);
    return (int) ((mostFrameBytes - before) / HOTLeafPage.DEFAULT_SIZE);
  }

  /** What a creation held when its leaves were built, and what a cold read finds after its commit. */
  private record Created(int flushes, int leaves, Content uncommitted, Content after, long bytes) {
  }

  private Created created(final Kind kind, final AfterCommitState mode, final List<IndexType> indexes,
      final int records) {
    final Path path = directory.resolve("store" + stores++);
    RemovalStore.create(path, kind, records);
    final long bytesBefore = RemovalStore.usedBytes(path);
    final int flushes;
    final Content uncommitted;
    final int leaves;
    try (final RemovalStore store = RemovalStore.open(path, kind); final NodeTrx wtx = store.begin(mode)) {
      // Every page of the document is in the cache then, and only the index takes new frames.
      store.content(wtx);
      leaves = mostLeavesDuring(() -> store.createIndexes(wtx, indexes));
      flushes = StorageEpochTestSupport.rotatedEpochs(wtx);
      uncommitted = store.content(wtx);
      wtx.commit();
    }
    try (final RemovalStore store = RemovalStore.open(path, kind)) {
      return new Created(flushes, leaves, uncommitted, store.content(2), RemovalStore.usedBytes(path) - bytesBefore);
    }
  }
}
