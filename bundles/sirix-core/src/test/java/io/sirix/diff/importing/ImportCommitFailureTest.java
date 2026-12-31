package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.DatabasesInternals;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.service.FMSEImport;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.io.fault.FaultInjectingWriter.SimulatedCrashException;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.ThrowingConsumer;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-310: the commit of an import into a session that stays open fails. */
@Isolated
@Timeout(60)
@Verifies("JAPI-310")
final class ImportCommitFailureTest {

  private static final String TARGET = "target";

  private static final String FIRST = "<l><p id=\"a\">alpha</p></l>";

  private static final String SECOND = "<l><p id=\"b\">beta</p><p id=\"a\">alpha</p></l>";

  @TempDir
  Path directory;

  @BeforeEach
  void installFaults() {
    FaultInjectingStorage.install(directory);
  }

  @AfterEach
  void removeFaults() {
    FaultInjectingStorage.uninstall();
  }

  /** The caller keeps its session, so nobody else would end the writer. */
  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_WRITE", "AFTER_WRITE"})
  void aFailedImportIntoAnOpenSessionLeavesItToTheNextWriter(final Point point) throws IOException {
    importTwice(() -> FaultInjectingStorage.failInNextWriterOf(TARGET, point, 1), false);
  }

  /** Nobody knows whether the revision is stored, so the import does not say that it failed. */
  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_UBER_PAGE_REFERENCE_WRITE", "AFTER_UBER_PAGE_REFERENCE_WRITE"})
  @Verifies("TXN-705")
  void anImportWithAnUnknownOutcomeReportsItAndLeavesNoWriter(final Point point) throws IOException {
    withStoredDocument(session -> {
      FaultInjectingStorage.failInNextWriterOf(TARGET, point, 1);
      final var unknown = assertThrows(CommitOutcomeUnknownException.class, () -> importDocument(session, SECOND));
      assertFalse(unknown.isRefusal());
      assertEquals(2, unknown.getRevision());
      checkNothingIsLeftBehind(session);

      final var refused = assertThrows(CommitOutcomeUnknownException.class, () -> importDocument(session, SECOND));
      assertTrue(refused.isRefusal());
      checkNothingIsLeftBehind(session);
    });
  }

  /** The first failure is the one that is reported, with that of the cleanup in it. */
  @Test
  void aFailedCleanupDoesNotHideWhyTheImportFailed() throws IOException {
    importTwice(() -> FaultInjectingStorage.failInNextWriterOf(TARGET, Point.BEFORE_WRITE, Point.BEFORE_CLOSE), true);
  }

  private void importTwice(final Runnable fault, final boolean cleanupFails) throws IOException {
    withStoredDocument(session -> {
      fault.run();
      final SimulatedCrashException failure =
          assertThrows(SimulatedCrashException.class, () -> importDocument(session, SECOND));
      assertTrue(FaultInjectingStorage.hasFailedInWriter());
      assertEquals(cleanupFails,
          Arrays.stream(failure.getSuppressed()).anyMatch(SimulatedCrashException.class::isInstance));
      checkNothingIsLeftBehind(session);
      assertEquals(1, session.getMostRecentRevisionNumber());

      assertEquals(2, importDocument(session, SECOND));
      checkNothingIsLeftBehind(session);
      assertEquals(2, session.getMostRecentRevisionNumber());
    });
  }

  /** Rule 6: the revision is stored, so the import succeeded and names it. */
  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_CLOSE", "AFTER_CLOSE"})
  @Verifies("TXN-307")
  void anImportWhoseCloseFailsReturnsTheStoredRevision(final Point point) throws IOException {
    withStoredDocument(session -> {
      FaultInjectingStorage.failInCloseAfterCommitOf(TARGET, point);
      assertEquals(2, importDocument(session, SECOND));
      assertTrue(FaultInjectingStorage.hasFailedInWriter());
      checkNothingIsLeftBehind(session);
      assertEquals(2, session.getMostRecentRevisionNumber());

      assertEquals(3, importDocument(session, FIRST));
      checkNothingIsLeftBehind(session);
      assertEquals(3, session.getMostRecentRevisionNumber());
    });
  }

  /**
   * The staged document is closed after the commit of the target; that failure is no failure of the
   * import.
   */
  @Test
  @Verifies("TXN-307")
  void aStagedDocumentThatCannotBeClosedDoesNotHideTheStoredRevision() throws IOException {
    withStoredDocument(session -> {
      final XmlResourceSession observed = (XmlResourceSession) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] {XmlResourceSession.class}, (_, called, arguments) -> {
            if (called.getName().equals("beginNodeTrx")) {
              FaultInjectingStorage.failNextStorageCloseOf("shredded");
            }
            return called.invoke(session, arguments);
          });
      assertEquals(2, importDocument(observed, SECOND));
      assertFalse(FaultInjectingStorage.isStorageCloseFailureArmed(), "the staged document was not closed");
      checkNothingIsLeftBehind(session);
      assertEquals(2, session.getMostRecentRevisionNumber());
    });
    // TXN-307 cleanup must release database ownership as well as return the stored revision.
    final Path owned = directory.toRealPath();
    assertTrue(DatabasesInternals.getOpenDatabases().keySet().stream().noneMatch(open -> open.startsWith(owned)),
        "the target and every staged database must release their handles");
  }

  /** The importers that open the database themselves. */
  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_CLOSE", "AFTER_CLOSE"})
  @Verifies("TXN-307")
  void anImportOfAFileWhoseCloseFailsIsNoFailure(final Point point) throws IOException {
    final Path xml = directory.resolve("xml");
    new FMSEImport().shredder(write(FIRST), xml);
    // The staged document is a resource of the same name, and it is stored first.
    FaultInjectingStorage.failInCloseAfterCommitOf("shredded", point, 3);
    new FMSEImport().xmlDataImport(xml, write(SECOND), new QNm("id"));
    assertTrue(FaultInjectingStorage.hasFailedInWriter());
    try (final var database = Databases.openXmlDatabase(xml);
        final var session = database.beginResourceSession("shredded")) {
      assertEquals(2, session.getMostRecentRevisionNumber());
    }

    final Path json = directory.resolve("json");
    new JsonFMSEImport().shredder(write("[1,2]"), json);
    FaultInjectingStorage.failInCloseAfterCommitOf("shredded", point, 3);
    new JsonFMSEImport().jsonDataImport(json, write("[1,2,3]"));
    assertTrue(FaultInjectingStorage.hasFailedInWriter());
    try (final var database = Databases.openJsonDatabase(json);
        final var session = database.beginResourceSession("shredded")) {
      assertEquals(2, session.getMostRecentRevisionNumber());
    }
  }

  private static int importDocument(final XmlResourceSession session, final String document) throws IOException {
    return new FMSEImport().importNewVersion(session, XmlShredder.createStringReader(document), new QNm("id"));
  }

  private void withStoredDocument(final ThrowingConsumer<XmlResourceSession> test) throws IOException {
    final Path file = directory.resolve("database");
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder(TARGET).storageType(StorageType.FILE_CHANNEL).build());
      try (final XmlResourceSession session = database.beginResourceSession(TARGET)) {
        assertEquals(1, importDocument(session, FIRST));
        assertDoesNotThrow(() -> test.accept(session));
      }
    }
  }

  private void checkNothingIsLeftBehind(final XmlResourceSession session) throws IOException {
    assertFalse(session.hasRunningNodeWriteTrx(), "a write transaction is open");
    try (final Stream<Path> files = Files.walk(directory)) {
      assertEquals(List.of(), files.filter(path -> path.toString().contains("-import-")).toList());
    }
  }

  private Path write(final String document) throws IOException {
    return Files.writeString(Files.createTempFile(directory, "document", ".xml"), document);
  }
}
