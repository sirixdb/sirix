/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.trx.node.RemovalStore.Change;
import io.sirix.access.trx.node.RemovalStore.Content;
import io.sirix.access.trx.node.RemovalStore.Kind;
import io.sirix.access.trx.page.StorageEpochTestSupport;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.NodeTrx;
import io.sirix.access.Databases;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-710 for single changes: the bound is asked for before each of them, and a commit takes
 * written-out leaves.
 */
@Verifies("TXN-710")
final class ParkedIndexLeavesTest {

  private static final int BOUND = 16;
  private static final int RECORDS = 4_000;

  @TempDir
  Path directory;

  @AfterEach
  void restoreTheBound() {
    StorageEpochTestSupport.setPlainTransactionBound(0);
  }

  @ParameterizedTest(name = "{0} index={1}")
  @CsvSource({"KEEP_OPEN, true", "KEEP_OPEN, false", "KEEP_OPEN_ASYNC_FLUSH, true"})
  @DisplayName("a change writes pages out first exactly if the bound is reached")
  void aChangeFlushesAtTheBound(final AfterCommitState mode, final boolean indexes) {
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final Kind kind = new Kind(false, HashType.ROLLING, VersioningType.SLIDING_SNAPSHOT, indexes, false);
    final Path path = directory.resolve("store");
    RemovalStore.create(path, kind, RECORDS);
    int flushes = 0;
    int atTheBound = 0;
    try (final RemovalStore store = RemovalStore.open(path, kind); final NodeTrx trx = store.begin(mode)) {
      final JsonNodeTrx wtx = (JsonNodeTrx) trx;
      final Random random = new Random(3);
      toFirstRecord(wtx);
      for (int record = 0; record < RECORDS; record++) {
        final long key = wtx.getNodeKey();
        if (record % 8 == 0) {
          final int pages = StorageEpochTestSupport.liveLogEntries(wtx);
          final int leaves = StorageEpochTestSupport.indexLeavesInMemory(wtx);
          final int epochs = StorageEpochTestSupport.rotatedEpochs(wtx);
          changeText(wtx, random, 1);
          final boolean isFlushed = StorageEpochTestSupport.rotatedEpochs(wtx) > epochs;
          assertEquals(pages >= BOUND || leaves >= BOUND, isFlushed, () -> pages + " pages and " + leaves + " leaves");
          flushes += isFlushed
              ? 1
              : 0;
          atTheBound += Math.max(pages, leaves) == BOUND
              ? 1
              : 0;
        }
        wtx.moveTo(key);
        wtx.moveToRightSibling();
      }
      wtx.commit();
    }
    assertTrue(flushes > 0 && atTheBound > 0, flushes + " flushes, " + atTheBound + " of them at the bound itself");
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @DisplayName("a commit that finds every index leaf written out stores what it stores with all in memory")
  void aCommitTakesWrittenOutLeaves(final VersioningType versioning) {
    final Kind kind = new Kind(false, HashType.ROLLING, versioning, true, false);
    final Content resident = changed(directory.resolve("resident"), kind, false);
    final Content parked = changed(directory.resolve("parked"), kind, true);
    assertEquals(resident, parked);
  }

  private static Content changed(final Path path, final Kind kind, final boolean park) {
    RemovalStore.create(path, kind, RECORDS / 4);
    final Content read;
    try (final RemovalStore store = RemovalStore.open(path, kind);
        final NodeTrx trx = store.begin(AfterCommitState.KEEP_OPEN)) {
      final JsonNodeTrx wtx = (JsonNodeTrx) trx;
      final Random random = new Random(5);
      toFirstRecord(wtx);
      for (int record = 0; record < 900; record++) {
        final long key = wtx.getNodeKey();
        if (record % 3 == 0) {
          wtx.moveToRightSibling();
          final long next = wtx.getNodeKey();
          wtx.moveTo(key);
          wtx.remove();
          wtx.moveTo(next);
        } else {
          // Long texts: leaves split, and the commit puts the nodes above them in order.
          changeText(wtx, random, 60);
          wtx.moveTo(key);
          wtx.moveToRightSibling();
        }
      }
      read = store.content(wtx);
      if (park) {
        StorageEpochTestSupport.parkIndexLeaves(wtx);
        assertTrue(StorageEpochTestSupport.parkedIndexLeaves(wtx) > 3, "several leaves are out");
        assertEquals(0, StorageEpochTestSupport.indexLeavesInMemory(wtx));
      }
      wtx.commit();
    }
    try (final RemovalStore store = RemovalStore.open(path, kind)) {
      assertEquals(read, store.content(2), "the commit stores what the transaction read");
      return read;
    }
  }

  @ParameterizedTest(name = "xml={0}")
  @ValueSource(booleans = {false, true})
  @DisplayName("a removal gives every frame back")
  void aRemovalLeavesNoFrame(final boolean xml) {
    StorageEpochTestSupport.setPlainTransactionBound(BOUND);
    final Kind kind = new Kind(xml, HashType.ROLLING, VersioningType.SLIDING_SNAPSHOT, true, false);
    final Path path = directory.resolve("store");
    RemovalStore.create(path, kind, RECORDS);
    Databases.clearGlobalCaches();
    final long before = FrameSlotAllocator.getInstance().getActiveMemoryBytes();
    try (final RemovalStore store = RemovalStore.open(path, kind);
        final NodeTrx wtx = store.begin(AfterCommitState.KEEP_OPEN)) {
      store.change(wtx, Change.REMOVE);
      assertTrue(StorageEpochTestSupport.rotatedEpochs(wtx) > 1, "pages were written out in between");
      wtx.commit();
    }
    Databases.clearGlobalCaches();
    assertEquals(before, FrameSlotAllocator.getInstance().getActiveMemoryBytes());
  }

  private static void toFirstRecord(final JsonNodeTrx wtx) {
    wtx.moveToDocumentRoot();
    wtx.moveToFirstChild();
    wtx.moveToFirstChild();
    wtx.moveToRightSibling();
    assertTrue(wtx.moveToFirstChild());
  }

  private static void changeText(final JsonNodeTrx wtx, final Random random, final int words) {
    assertTrue(wtx.moveToFirstChild() && wtx.moveToRightSibling());
    final StringBuilder text = new StringBuilder(words * 17);
    for (int word = 0; word < words; word++) {
      text.append(Long.toHexString(random.nextLong())).append(' ');
    }
    wtx.setStringValue(text.toString());
  }
}
