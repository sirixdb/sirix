/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.trx.node.RemovalStore.Change;
import io.sirix.access.trx.node.RemovalStore.Content;
import io.sirix.access.trx.node.RemovalStore.Kind;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.NodeTrx;
import io.sirix.index.IndexType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-710 in the engine's own units: the entries of the intent log and the index leaves in memory.
 * The oracle is a removal that never writes a page before its commit.
 */
final class RemovalMemoryBoundTest {

  /** The bound a flush gets here, in pages; production derives it from the memory pool. */
  private static final int BOUND = 16;

  /** More than any fixture touches: the removal keeps every page until its commit. */
  private static final int NEVER = 1 << 20;

  /**
   * The operation behind the last flush may bring back the leaves below the nodes on the way to one
   * entry: a node has at most 32 children, and the indexes here have at most two such nodes.
   */
  private static final int ONE_OPERATION = 2 * 32;

  private static final int RECORDS = 16_000;

  @TempDir
  Path directory;

  private int stores;

  @AfterEach
  void restoreTheBound() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  static Stream<Arguments> removals() {
    final List<Arguments> removals = new ArrayList<>();
    for (final boolean xml : new boolean[] {false, true}) {
      for (final VersioningType versioning : VersioningType.values()) {
        final HashType hashes = versioning == VersioningType.SLIDING_SNAPSHOT || versioning == VersioningType.FULL
            ? HashType.ROLLING
            : HashType.NONE;
        removals.add(
            Arguments.of(new Kind(xml, hashes, versioning, true, false), AfterCommitState.KEEP_OPEN, Change.REMOVE));
      }
      final Kind indexed = new Kind(xml, HashType.ROLLING, VersioningType.SLIDING_SNAPSHOT, true, true);
      removals.add(Arguments.of(indexed, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH, Change.REMOVE));
      removals.add(Arguments.of(indexed, AfterCommitState.KEEP_OPEN, Change.REPLACE));
      removals.add(Arguments.of(new Kind(xml, HashType.ROLLING, VersioningType.SLIDING_SNAPSHOT, false, false),
          AfterCommitState.KEEP_OPEN, Change.REMOVE));
    }
    return removals.stream();
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("removals")
  @Verifies("TXN-710")
  @DisplayName("a removal holds no more pages than a flush allows, and stores what an unflushed one stores")
  void aRemovalHoldsABoundedNumberOfPages(final Kind kind, final AfterCommitState mode, final Change change) {
    StorageEpochTestSupport.setPlainTransactionBound(NEVER);
    final Removed unflushed = removed(kind, AfterCommitState.KEEP_OPEN, change, RECORDS);
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final Removed small = removed(kind, mode, change, RECORDS / 4);
    final Removed large = removed(kind, mode, change, RECORDS);

    assertEquals(0, unflushed.flushes, "below its bound a removal writes nothing");
    assertTrue(unflushed.pages > 4 * BOUND, "the removal touches many more pages than one flush: " + unflushed.pages);
    assertTrue(small.pages <= 2 * BOUND && large.pages <= 2 * BOUND,
        "pages in memory after a removal, small " + small.pages + " and large " + large.pages);
    if (kind.indexes()) {
      final int most = change == Change.REPLACE
          ? BOUND + ONE_OPERATION
          : 2 * BOUND;
      assertTrue(unflushed.leaves > most, "and many more index leaves: " + unflushed.leaves);
      assertTrue(small.leaves <= most && large.leaves <= most,
          "index leaves in memory, small " + small.leaves + " and large " + large.leaves);
      assertTrue(RemovalStore.entries(large.before, IndexType.CAS) > RECORDS, "the older revision has its entries");
    }
    assertEquals(unflushed.before, large.before, "the revision before");
    assertEquals(unflushed.uncommitted, large.uncommitted, "what the transaction reads before its commit");
    assertEquals(unflushed.after, large.after, "the revision of the removal");
    assertEquals(large.uncommitted, large.after, "the commit stores what the transaction read");
    if (mode == AfterCommitState.KEEP_OPEN) {
      assertEquals(unflushed.bytes, large.bytes, "bytes in the store");
    }
  }

  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("removals")
  @Verifies("TXN-710")
  @DisplayName("after a rollback or a close without a commit the revision before is whole and can be changed")
  void anAbandonedRemovalLeavesNothing(final Kind kind, final AfterCommitState mode, final Change change) {
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final Path path = directory.resolve("store" + stores++);
    RemovalStore.create(path, kind, RECORDS / 4);
    final Content before;
    final Content after;
    try (final RemovalStore store = RemovalStore.open(path, kind)) {
      before = store.content(1);
      final NodeTrx wtx = store.begin(mode);
      store.change(wtx, change);
      after = store.content(wtx);
      wtx.rollback();
      assertEquals(before, store.content(wtx), "after the rollback");
      store.change(wtx, change);
      assertEquals(1, store.newestRevision());
      assertEquals(before, store.content(1), "beside the open change");
      // The session ends here, and the transaction with it.
    }
    try (final RemovalStore store = RemovalStore.open(path, kind)) {
      assertEquals(before, store.content(1), "read again from the files");
      try (final NodeTrx wtx = store.begin(mode)) {
        store.change(wtx, change);
        wtx.commit();
      }
    }
    try (final RemovalStore store = RemovalStore.open(path, kind)) {
      assertEquals(before, store.content(1));
      if (change == Change.REMOVE) {
        // A replacement gets a new key each time.
        assertEquals(after, store.content(2));
      }
    }
  }

  /** What a removal left in memory before its commit, and what a cold read finds after it. */
  private record Removed(int flushes, int pages, int leaves, Content before, Content uncommitted, Content after,
      long bytes) {
  }

  private Removed removed(final Kind kind, final AfterCommitState mode, final Change change, final int records) {
    final Path path = directory.resolve("store" + stores++);
    RemovalStore.create(path, kind, records);
    final int flushes;
    final int pages;
    final int leaves;
    final Content uncommitted;
    try (final RemovalStore store = RemovalStore.open(path, kind); final NodeTrx wtx = store.begin(mode)) {
      store.change(wtx, change);
      flushes = StorageEpochTestSupport.rotatedEpochs(wtx);
      pages = StorageEpochTestSupport.liveLogEntries(wtx);
      leaves = StorageEpochTestSupport.indexLeavesInMemory(wtx);
      uncommitted = store.content(wtx);
      wtx.commit();
    }
    try (final RemovalStore store = RemovalStore.open(path, kind)) {
      return new Removed(flushes, pages, leaves, store.content(1), uncommitted, store.content(2), bytesOf(path));
    }
  }

  private static long bytesOf(final Path path) {
    try (final Stream<Path> files = Files.walk(path)) {
      return files.filter(file -> file.getFileName().toString().equals("sirix.data"))
                  .mapToLong(file -> file.toFile().length())
                  .sum();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
