package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.service.FMSEImport;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.io.fault.FaultInjectingWriter.SimulatedCrashException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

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
  @EnumSource(value = Point.class, names = {"BEFORE_WRITE", "AFTER_WRITE", "BEFORE_UBER_PAGE_REFERENCE_WRITE"})
  void aFailedImportIntoAnOpenSessionLeavesItToTheNextWriter(final Point point) throws IOException {
    importTwice(() -> FaultInjectingStorage.failInNextWriterOf(TARGET, point, 1), false);
  }

  /** The first failure is the one that is reported, with that of the cleanup in it. */
  @Test
  void aFailedCleanupDoesNotHideWhyTheImportFailed() throws IOException {
    importTwice(() -> FaultInjectingStorage.failInNextWriterOf(TARGET, Point.BEFORE_WRITE, Point.BEFORE_CLOSE), true);
  }

  private void importTwice(final Runnable fault, final boolean cleanupFails) throws IOException {
    final Path file = directory.resolve("database");
    final Path staged = directory.resolve("staged");
    final Path first = directory.resolve("first");
    new FMSEImport().shredder(write("<l><p id=\"a\">alpha</p></l>"), first);
    new FMSEImport().shredder(write("<l><p id=\"b\">beta</p><p id=\"a\">alpha</p></l>"), staged);
    Databases.createXmlDatabase(new DatabaseConfiguration(file));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(file)) {
      database.createResource(ResourceConfiguration.newBuilder(TARGET).storageType(StorageType.FILE_CHANNEL).build());
      try (final XmlResourceSession session = database.beginResourceSession(TARGET)) {
        FMSEImport.importStaged(session, first, new QNm("id"));
        fault.run();

        final SimulatedCrashException failure =
            assertThrows(SimulatedCrashException.class, () -> FMSEImport.importStaged(session, staged, new QNm("id")));
        assertTrue(FaultInjectingStorage.hasFailedInWriter());
        assertEquals(cleanupFails,
            Arrays.stream(failure.getSuppressed()).anyMatch(SimulatedCrashException.class::isInstance));
        assertFalse(session.hasRunningNodeWriteTrx(), "a write transaction is open");
        assertEquals(1, session.getMostRecentRevisionNumber());

        FMSEImport.importStaged(session, staged, new QNm("id"));
        assertFalse(session.hasRunningNodeWriteTrx(), "a write transaction is open");
        assertEquals(2, session.getMostRecentRevisionNumber());
      }
    }
  }

  private Path write(final String document) throws IOException {
    return Files.writeString(Files.createTempFile(directory, "document", ".xml"), document);
  }
}
