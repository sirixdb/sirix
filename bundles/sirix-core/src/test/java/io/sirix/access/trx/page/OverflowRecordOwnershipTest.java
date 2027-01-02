package io.sirix.access.trx.page;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.index.IndexType;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.fault.ForceFaults;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.Constants;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Value ownership across commits, eviction and transaction-local persistence boundaries. */
@Verifies("MEM-204")
@Isolated
final class OverflowRecordOwnershipTest {
  private static final String RESOURCE = "overflow-ownership";
  private static final String FIRST = value(1);
  private static final String SECOND = value(2);
  private static final String SPILLED = value(3);
  private static final String FLUSHED = value(4);
  private static final String ABORTED = value(5);
  private static final String UNCHANGED = value(6);

  @TempDir
  Path directory;

  static Stream<Arguments> configurations() {
    return Arrays.stream(VersioningType.values())
                 .flatMap(
                     versioning -> Arrays.stream(StringCompressionType.values())
                                         .flatMap(compression -> Stream.of(Arguments.of(versioning, compression, true),
                                             Arguments.of(versioning, compression, false))));
  }

  @ParameterizedTest
  @MethodSource("configurations")
  void storedAndUnstoredValuesSurviveTheirOwnershipBoundaries(final VersioningType versioning,
      final StringCompressionType compression, final boolean xml) {
    final Path databasePath = directory.resolve("db");
    createDatabase(databasePath, xml);
    try (var database = openDatabase(databasePath, xml)) {
      database.createResource(configuration(versioning, compression));
      try (var session = database.beginResourceSession(RESOURCE)) {
        exercise(session);
      }
    }
  }

  @ParameterizedTest
  @MethodSource("configurations")
  @Verifies("TXN-705")
  @Verifies("TXN-706")
  void failedWritesAndUncertainCommitsPreserveAcknowledgedOverflowValues(final VersioningType versioning,
      final StringCompressionType compression, final boolean xml) throws IOException {
    final Path databasePath = directory.resolve("faulted-db");
    final long key;
    final long unchangedKey;
    final int published;
    final CommitOutcomeUnknownException unknown;
    try (final ForceFaults faults = ForceFaults.install(directory.toRealPath())) {
      createDatabase(databasePath, xml);
      try (var database = openDatabase(databasePath, xml)) {
        database.createResource(configuration(versioning, compression));
        try (var session = database.beginResourceSession(RESOURCE)) {
          try (NodeTrx writer = session.beginNodeTrx()) {
            key = insert(writer);
            unchangedKey = insertUnchangedSibling(writer);
            writer.commit();
          }
          final int firstRevision = session.getMostRecentRevisionNumber();
          try (NodeTrx writer = session.beginNodeTrx()) {
            setValue(writer, key, SECOND);
            assertValue(writer, key, SECOND);
            faults.armWrite(1);
            final RuntimeException failure = assertThrows(RuntimeException.class, writer::commit);
            Throwable cause = failure;
            while (cause.getCause() != null) {
              cause = cause.getCause();
            }
            assertInstanceOf(ForceFaults.InjectedWriteFailure.class, cause);
            assertNull(CommitOutcomeUnknownException.findIn(failure));
            assertEquals(firstRevision, session.getMostRecentRevisionNumber());
            faults.arm(0, ForceFaults.Loss.KEPT);
            writer.rollback();
            assertValue(writer, key, FIRST);
            setValue(writer, key, SECOND);
            writer.commit();
          }
          published = session.getMostRecentRevisionNumber();
          assertEquals(firstRevision + 1, published);
          try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(published)) {
            assertValue(reader, key, SECOND);
            assertValue(reader, unchangedKey, UNCHANGED);
          }

          final NodeTrx writer = session.beginNodeTrx();
          setValue(writer, key, SPILLED);
          assertValue(writer, key, SPILLED);
          faults.arm(1, ForceFaults.Loss.LOST);
          unknown = assertThrows(CommitOutcomeUnknownException.class, writer::commit);
          assertEquals(published + 1, unknown.getRevision());
          assertEquals(CommitOutcome.UNKNOWN,
              session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
          assertThrows(CommitOutcomeUnknownException.class, writer::rollback);
          assertDoesNotThrow(writer::close);
          assertThrows(CommitOutcomeUnknownException.class, session::beginNodeTrx);
          assertEquals(published, session.getMostRecentRevisionNumber());
        }
      }
      assertEquals(0, faults.barriersAfterFailure());
      faults.arm(0, ForceFaults.Loss.KEPT);
      Databases.clearGlobalCaches();
      try (var database = openDatabase(databasePath, xml); var session = database.beginResourceSession(RESOURCE)) {
        // The first durability barrier failed before the candidate's publication.
        assertEquals(CommitOutcome.NOT_COMMITTED,
            session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
        assertEquals(published, session.getMostRecentRevisionNumber());
        try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          assertValue(reader, key, SECOND);
          assertValue(reader, unchangedKey, UNCHANGED);
        }
        try (NodeTrx writer = session.beginNodeTrx()) {
          setValue(writer, key, SPILLED);
          writer.commit();
        }
        try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          assertValue(reader, key, SPILLED);
          assertValue(reader, unchangedKey, UNCHANGED);
        }
      }
    }
  }

  private static ResourceConfiguration configuration(final VersioningType versioning,
      final StringCompressionType compression) {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .versioningApproach(versioning)
                                .maxNumberOfRevisionsToRestore(3)
                                .stringCompressionType(compression)
                                .hashType(HashType.NONE)
                                .buildPathSummary(false)
                                .storageType(StorageType.FILE_CHANNEL)
                                .build();
  }

  private static void createDatabase(final Path databasePath, final boolean xml) {
    if (xml) {
      Databases.createXmlDatabase(new DatabaseConfiguration(databasePath));
    } else {
      Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    }
  }

  private static Database<? extends ResourceSession<?, ?>> openDatabase(final Path databasePath, final boolean xml) {
    return xml
        ? Databases.openXmlDatabase(databasePath)
        : Databases.openJsonDatabase(databasePath);
  }

  private static void exercise(final ResourceSession<?, ?> session) {
    final long key;
    final long unchangedKey;
    try (NodeTrx writer = session.beginNodeTrx()) {
      key = insert(writer);
      unchangedKey = insertUnchangedSibling(writer);
      writer.commit();
    }
    final int firstRevision = session.getMostRecentRevisionNumber();
    try (NodeReadOnlyTrx held = session.beginNodeReadOnlyTrx(firstRevision)) {
      assertValue(held, key, FIRST);

      try (NodeTrx writer = session.beginNodeTrx()) {
        setValue(writer, key, SECOND);
        final var manager = held.getStorageEngineReader().getBufferManager();
        manager.getRecordPageCache().clear();
        manager.getRecordPageFragmentCache().clear();
        assertEquals(FIRST, held.getValue(), "a positioned reader keeps its value across eviction");
        assertValue(writer, key, SECOND);

        final AtomicBoolean failOnce = new AtomicBoolean(true);
        final IllegalStateException veto = new IllegalStateException("retryable pre-commit veto");
        writer.addPreCommitHook(view -> {
          if (failOnce.getAndSet(false)) {
            throw veto;
          }
        });
        assertSame(veto, assertThrows(IllegalStateException.class, writer::commit));
        assertEquals(firstRevision, session.getMostRecentRevisionNumber());
        assertValue(writer, key, SECOND);
        writer.commit();
      }
      assertValue(held, key, FIRST);

      try (NodeTrx writer = session.beginNodeTrx()) {
        setValue(writer, key, SPILLED);
        final var storage = writer.getStorageEngineWriter();
        storage.asyncFlushStorageEpoch();
        storage.awaitPendingAsyncFlush();
        assertCarrierWritten(storage, key, true);
        rotatePastFlushedPage(storage);
        assertValue(writer, unchangedKey, UNCHANGED);
        assertValue(writer, key, SPILLED);
        writer.commit();
      }

      try (NodeTrx writer = session.beginNodeTrx(Integer.MAX_VALUE, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        setValue(writer, key, FLUSHED);
        insertNewerDocumentPages(writer);
        final var storage = writer.getStorageEngineWriter();
        storage.asyncFlush();
        storage.awaitPendingAsyncFlush();
        assertCarrierWritten(storage, key, false);
        rotatePastFlushedPage(storage);
        assertValue(writer, unchangedKey, UNCHANGED);
        assertValue(writer, key, FLUSHED);
        writer.commit();
      }
      final int finalRevision = session.getMostRecentRevisionNumber();
      try (NodeTrx writer = session.beginNodeTrx()) {
        setValue(writer, key, ABORTED);
        assertValue(writer, key, ABORTED);
        writer.rollback();
      }
      assertEquals(finalRevision, session.getMostRecentRevisionNumber());
      assertValue(held, key, FIRST);
      final var manager = held.getStorageEngineReader().getBufferManager();
      manager.getRecordPageCache().clear();
      manager.getRecordPageFragmentCache().clear();
      try (NodeReadOnlyTrx latest = session.beginNodeReadOnlyTrx(finalRevision);
          NodeReadOnlyTrx second = session.beginNodeReadOnlyTrx(firstRevision + 1);
          NodeReadOnlyTrx spilled = session.beginNodeReadOnlyTrx(firstRevision + 2)) {
        assertValue(latest, key, FLUSHED);
        assertValue(second, key, SECOND);
        assertValue(spilled, key, SPILLED);
        assertValue(latest, unchangedKey, UNCHANGED);
        assertValue(second, unchangedKey, UNCHANGED);
        assertValue(spilled, unchangedKey, UNCHANGED);
        assertValue(held, unchangedKey, UNCHANGED);
      }
      // MEM-204 / TXN-912: replacing an overflow value with an inline value must retire
      // its old representation, without changing a reader of an earlier revision.
      try (NodeTrx writer = session.beginNodeTrx()) {
        setValue(writer, key, "small");
        setValue(writer, unchangedKey, "short sibling");
        assertValue(writer, key, "small");
        assertValue(writer, unchangedKey, "short sibling");
        writer.commit();
      }
      try (NodeReadOnlyTrx latest = session.beginNodeReadOnlyTrx()) {
        assertValue(latest, key, "small");
        assertValue(latest, unchangedKey, "short sibling");
      }
      assertValue(held, key, FIRST);
      assertValue(held, unchangedKey, UNCHANGED);
    }
  }

  private static long insert(final NodeTrx writer) {
    if (writer instanceof XmlNodeTrx xml) {
      xml.insertElementAsFirstChild(new QNm("root"));
      return xml.insertTextAsFirstChild(FIRST).getNodeKey();
    }
    final JsonNodeTrx json = (JsonNodeTrx) writer;
    json.insertArrayAsFirstChild();
    return json.insertStringValueAsFirstChild(FIRST).getNodeKey();
  }

  private static long insertUnchangedSibling(final NodeTrx writer) {
    if (writer instanceof XmlNodeTrx xml) {
      return xml.insertCommentAsRightSibling(UNCHANGED).getNodeKey();
    }
    return ((JsonNodeTrx) writer).insertStringValueAsRightSibling(UNCHANGED).getNodeKey();
  }

  /**
   * An epoch leaves the two newest document pages open (TXN-701): insert two, so that it writes the
   * first.
   */
  private static void insertNewerDocumentPages(final NodeTrx writer) {
    for (int i = 0; i < 2 * Constants.NDP_NODE_COUNT; i++) {
      if (writer instanceof XmlNodeTrx xml) {
        xml.insertCommentAsRightSibling("newer");
      } else {
        ((JsonNodeTrx) writer).insertStringValueAsRightSibling("newer");
      }
    }
  }

  private static void assertCarrierWritten(final StorageEngineWriter storage, final long key, final boolean spilled) {
    final var leaf = currentDocumentPageReference(storage, key);
    final var container = storage.getLog().get(leaf);
    // The carrier is written before the leaf. An unbound FSST leaf may remain in the log
    // until final encoding, even after its carrier has been written and released.
    final PageReference written;
    if (container == null) {
      written = leaf;
    } else {
      final var page = assertInstanceOf(KeyValueLeafPage.class, container.getModified());
      written = page.getPageReference(key);
      assertNotNull(written);
      assertNull(written.getPage());
    }
    assertTrue(spilled
        ? IOStorage.isSpillKey(written.getKey())
        : written.getKey() >= 0, "overflow carrier was written to the expected storage");
  }

  private static void rotatePastFlushedPage(final StorageEngineWriter storage) {
    // The first flush can defer the document page until its side pages have been stored.
    final long key = storage.getActualRevisionRootPage().getMaxNodeKeyInChangedNodesIndex() + 1;
    storage.createRecord(new RevisionReferencesNode(key, new int[] {1}), IndexType.CHANGED_NODES, -1);
    storage.asyncFlush();
    storage.awaitPendingAsyncFlush();
  }

  private static PageReference currentDocumentPageReference(final StorageEngineWriter writer, final long key) {
    final var reader = (NodeStorageEngineReader) writer.getStorageEngineReader();
    final var root = writer.getActualRevisionRootPage();
    final var documentRoot = reader.getPageReference(root, IndexType.DOCUMENT, -1);
    final var reference = reader.getLeafPageReference(documentRoot, key >> Constants.NDP_NODE_COUNT_EXPONENT, -1,
        IndexType.DOCUMENT, root);
    assertNotNull(reference);
    reference.refreshTransactionLogReference();
    return reference;
  }

  private static void setValue(final NodeTrx writer, final long key, final String value) {
    assertTrue(writer.moveTo(key));
    if (writer instanceof XmlNodeTrx xml) {
      xml.setValue(value);
    } else {
      ((JsonNodeTrx) writer).setStringValue(value);
    }
  }

  private static void assertValue(final NodeReadOnlyTrx reader, final long key, final String value) {
    assertTrue(reader.moveTo(key));
    assertEquals(value, reader.getValue());
  }

  private static String value(final int seed) {
    final Random random = new Random(seed);
    final StringBuilder builder = new StringBuilder(100_000);
    for (int i = 0; i < 100_000; i++) {
      builder.append((char) ('a' + random.nextInt(26)));
    }
    return builder.toString();
  }
}
