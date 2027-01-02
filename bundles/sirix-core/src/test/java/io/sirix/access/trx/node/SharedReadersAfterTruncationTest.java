/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.OpenFiles;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The readers a session keeps between calls, across a truncation (TXN-404): one of a revision that
 * goes holds it, so the truncation refuses until the reader is closed, and those of a kept revision
 * stay.
 */
final class SharedReadersAfterTruncationTest {

  /** Revision 1 has no values, and revision n has n - 1 of them. */
  private static final int NEWEST = 5;

  @TempDir
  Path root;

  private Path store;

  private Database<? extends ResourceSession<?, ?>> database;

  private JsonResourceSession session;

  @BeforeEach
  void open() throws Exception {
    store = root.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    database = FaultedStore.open(store, Flavor.JSON);
    session = (JsonResourceSession) database.beginResourceSession(FaultedStore.RESOURCE);
    try (final NodeTrx writer = session.beginNodeTrx()) {
      for (int revision = 2; revision <= NEWEST; revision++) {
        FaultedStore.insert(writer, revision);
        writer.commit();
      }
    }
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  @Test
  @Verifies("TXN-404")
  void aSharedReaderAnswersForTheCommitThatTookTheNumber() {
    final JsonNodeReadOnlyTrx target = session.getOrCreateSharedReadOnlyTrx(2);
    final JsonNodeReadOnlyTrx removed = session.getOrCreateSharedReadOnlyTrx(4);
    assertEquals(3, values(removed));

    assertThrows(SirixRevisionInUseException.class, () -> truncateTo(2));
    assertEquals(3, values(removed));
    session.closeSharedReadOnlyTrxs(4);
    truncateTo(2);
    commit(3);
    commitNothing(4);

    final JsonNodeReadOnlyTrx reissued = session.getOrCreateSharedReadOnlyTrx(4);
    assertNotSame(removed, reissued);
    assertTrue(removed.isClosed());
    assertEquals(2, values(reissued));

    assertSame(target, session.getOrCreateSharedReadOnlyTrx(2));
    assertFalse(target.isClosed());
    assertEquals(1, values(target));
  }

  /** Its caller closes the reader itself, and the session does not hand it out again. */
  @Test
  @Verifies("TXN-404")
  void twoTruncationsPassWhenTheReadersAreClosed() {
    final JsonNodeReadOnlyTrx kept = session.getOrCreateSharedReadOnlyTrx(1);
    final JsonNodeReadOnlyTrx removed = session.getOrCreateSharedReadOnlyTrx(3);
    assertThrows(SirixRevisionInUseException.class, () -> truncateTo(1));
    removed.close();

    truncateTo(1);
    commit(2);
    commit(3);
    commit(4);
    truncateTo(3);

    assertSame(kept, session.getOrCreateSharedReadOnlyTrx(1));
    final JsonNodeReadOnlyTrx reissued = session.getOrCreateSharedReadOnlyTrx(3);
    assertNotSame(removed, reissued);
    assertEquals(2, values(reissued));
  }

  /** The session keeps a reader of the newest revision for path summaries of that revision. */
  @Test
  @Verifies("TXN-404")
  void aKeptReaderOfARemovedRevisionLetsItsFilesGo() throws Exception {
    session.openPathSummary(1).close();

    truncateTo(1);

    session.getOrCreateSharedReadOnlyTrx(1);
    session.closeSharedReadOnlyTrxs(1);
    OpenFiles.assertNoneOfTheResources(store);
  }

  /** A path summary answers for the commit that took the number, not for the one it was read in. */
  @Test
  @Verifies("TXN-404")
  void aPathSummaryAnswersForTheCommitThatTookTheNumber() {
    truncateTo(NEWEST - 1);
    commitField("removed");
    assertEquals(Set.of("removed"), fields(NEWEST));

    truncateTo(NEWEST - 1);
    commitField("reissued");

    assertEquals(Set.of("reissued"), fields(NEWEST));
    assertEquals(Set.of(), fields(NEWEST - 1));
  }

  private void commitField(final String name) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"" + name + "\":1}"), JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    assertEquals(NEWEST, session.getMostRecentRevisionNumber());
  }

  private Set<String> fields(final int revision) {
    final Set<String> names = new HashSet<>();
    try (final PathSummaryReader summary = session.openPathSummary(revision)) {
      for (final var axis = new DescendantAxis(summary); axis.hasNext();) {
        axis.nextLong();
        if (summary.getPathKind() != NodeKind.ARRAY) {
          names.add(summary.getName().getLocalName());
        }
      }
    }
    return names;
  }

  /** {@link ResourceSession#closeSharedReadOnlyTrxs(int)}. */
  @Test
  void theReadersOfOneRevisionAreClosedAlone() {
    final JsonNodeReadOnlyTrx before = session.getOrCreateSharedReadOnlyTrx(1);
    final JsonNodeReadOnlyTrx closed = session.getOrCreateSharedReadOnlyTrx(2);
    final JsonNodeReadOnlyTrx after = session.getOrCreateSharedReadOnlyTrx(3);

    session.closeSharedReadOnlyTrxs(2);

    assertTrue(closed.isClosed());
    assertNotSame(closed, session.getOrCreateSharedReadOnlyTrx(2));
    assertSame(before, session.getOrCreateSharedReadOnlyTrx(1));
    assertSame(after, session.getOrCreateSharedReadOnlyTrx(3));
  }

  private void truncateTo(final int revision) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      writer.truncateTo(revision);
    }
  }

  private void commit(final int value) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      FaultedStore.insert(writer, value);
      writer.commit();
      assertEquals(value, session.getMostRecentRevisionNumber());
    }
  }

  /** A revision with the values of the one before it. */
  private void commitNothing(final int revision) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      writer.commit();
      assertEquals(revision, session.getMostRecentRevisionNumber());
    }
  }

  private static long values(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    reader.moveToFirstChild();
    return reader.getChildCount();
  }
}
