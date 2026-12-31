/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index;

import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.pageskip.PageSkipRegistry;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * What a process keeps of the indexes of a revision does not answer for the commit that takes the
 * revision's number after a truncation (TXN-404).
 */
@Verifies("TXN-404")
final class IndexMemoryAfterTruncationTest {

  @TempDir
  java.nio.file.Path root;

  /** The removed revision had the definitions of the one before it, so it has no catalogue file. */
  @Test
  void aCommitWithAnIndexTakesTheNumberOfOneWithout() throws Exception {
    assertDefinitionsFollowTheCommit(false);
  }

  @Test
  void aCommitWithoutAnIndexTakesTheNumberOfOneWith() throws Exception {
    assertDefinitionsFollowTheCommit(true);
  }

  private void assertDefinitionsFollowTheCommit(final boolean removedHasIndex) throws Exception {
    final java.nio.file.Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      commit(session, writer, 2, false);
      commit(session, writer, 3, removedHasIndex);
      assertEquals(removedHasIndex
          ? 1
          : 0, definitions(session, 3));

      writer.truncateTo(2);
      writer.rollback();
      commit(session, writer, 3, !removedHasIndex);

      assertEquals(removedHasIndex
          ? 0
          : 1, definitions(session, 3));
      assertEquals(0, definitions(session, 2));
    }
  }

  @Test
  void aTruncationForgetsWhichPagesAScanMaySkip() throws Exception {
    final java.nio.file.Path store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    try (final var database = FaultedStore.open(store, Flavor.JSON);
        final var session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      commit(session, writer, 2, false);
      final String resource = session.getResourceConfig().getResource().toAbsolutePath().toString();
      PageSkipRegistry.handleFor(resource);
      assertNotNull(PageSkipRegistry.lookup(resource));

      writer.truncateTo(1);

      assertNull(PageSkipRegistry.lookup(resource));
    } finally {
      PageSkipRegistry.clear();
    }
  }

  private static void commit(final JsonResourceSession session, final JsonNodeTrx writer, final int revision,
      final boolean withIndex) {
    FaultedStore.insert(writer, revision);
    if (withIndex) {
      session.getWtxIndexController(writer.getRevisionNumber())
             .createIndexes(Set.of(
                 IndexDefs.createPathIdxDef(Set.of(Path.parse("/[]", PathParser.Type.JSON)), 0, IndexDef.DbType.JSON)),
                 writer);
    }
    writer.commit();
    assertEquals(revision, session.getMostRecentRevisionNumber());
  }

  private static int definitions(final JsonResourceSession session, final int revision) {
    return session.getRtxIndexController(revision).getIndexes().getIndexDefs().size();
  }
}
