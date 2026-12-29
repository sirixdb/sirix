package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.diff.service.FMSEImport;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.io.fault.FaultInjectingWriter.SimulatedCrashException;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-310: the importer of the Java API while somebody else reads the resource. */
@Isolated
@Timeout(60)
@Verifies("JAPI-310")
final class ImportCommitFailureTest {

  private static final String RESOURCE = "shredded";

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

  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_WRITE", "AFTER_WRITE", "BEFORE_UBER_PAGE_REFERENCE_WRITE"})
  void aFailedImportLeavesTheResourceToTheNextWriter(final Point point) throws IOException {
    final Path target = directory.resolve("database");
    new FMSEImport().shredder(write("<l><p id=\"a\">alpha</p></l>"), target);
    final Path document = write("<l><p id=\"b\">beta</p><p id=\"a\">alpha</p></l>");

    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(target);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      FaultInjectingStorage.failInNextWriterOf(RESOURCE, point, 1);
      assertThrows(SimulatedCrashException.class,
          () -> new FMSEImport().xmlDataImport(target, document, new QNm("id")));
      assertTrue(FaultInjectingStorage.hasFailedInWriter());
      assertFalse(session.hasRunningNodeWriteTrx(), "a write transaction is open");
      assertEquals(1, session.getMostRecentRevisionNumber());

      new FMSEImport().xmlDataImport(target, document, new QNm("id"));
      assertEquals(2, session.getMostRecentRevisionNumber());
    }
  }

  private Path write(final String document) throws IOException {
    return Files.writeString(Files.createTempFile(directory, "document", ".xml"), document);
  }
}
