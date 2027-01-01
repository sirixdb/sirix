package io.sirix.access.trx.node;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-307: the close of a writer whose commit returned, for a call that owns both. */
@Isolated
@Timeout(60)
@Verifies("TXN-307")
final class CommittedWriterTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  private final ListAppender<ILoggingEvent> log = new ListAppender<>();

  @BeforeEach
  void open() throws IOException {
    final Path root = directory.toRealPath();
    FaultInjectingStorage.install(root);
    final Path path = root.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
    session = database.beginResourceSession(RESOURCE);
    log.start();
    ((Logger) LoggerFactory.getLogger(CommittedWriter.class)).addAppender(log);
  }

  @AfterEach
  void close() {
    ((Logger) LoggerFactory.getLogger(CommittedWriter.class)).detachAppender(log);
    try {
      database.close();
    } finally {
      FaultInjectingStorage.uninstall();
    }
  }

  @Test
  void aCloseThatWorksNamesTheRevisionAndLogsNothing() {
    final JsonNodeTrx writer = session.beginNodeTrx();
    writer.insertArrayAsFirstChild().commit();

    assertEquals(1, CommittedWriter.close(writer));

    assertTrue(writer.isClosed());
    assertEquals(List.of(), log.list);
  }

  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_CLOSE", "AFTER_CLOSE"})
  void aCloseThatFailsNamesTheRevisionAndIsLogged(final Point point) {
    FaultInjectingStorage.failInCloseAfterCommitOf(RESOURCE, point);
    final JsonNodeTrx writer = session.beginNodeTrx();
    writer.insertArrayAsFirstChild().commit();

    assertEquals(1, CommittedWriter.close(writer));

    assertTrue(FaultInjectingStorage.hasFailedInWriter());
    assertTrue(writer.isClosed());
    assertFalse(session.hasRunningNodeWriteTrx(), "a write transaction is open");
    assertTrue(Files.exists(((InternalResourceSession<?, ?>) session).getCommitFile()), "not flagged for repair");
    assertEquals(1, log.list.size());
    assertEquals(Level.ERROR, log.list.getFirst().getLevel());
    assertTrue(log.list.getFirst().getFormattedMessage().contains("Revision 1 "));

    final JsonNodeTrx next = session.beginNodeTrx();
    next.moveToFirstChild();
    next.insertNullValueAsFirstChild().commit();
    assertEquals(2, CommittedWriter.close(next));
    assertEquals(2, session.getMostRecentRevisionNumber());
  }

  /** Changes that nobody committed are not lost in silence, and the writer can still commit them. */
  @Test
  void aCloseThatIsRefusedIsReported() {
    final JsonNodeTrx writer = session.beginNodeTrx();
    writer.insertArrayAsFirstChild().commit();
    writer.moveToFirstChild();
    writer.insertNullValueAsFirstChild();

    assertThrows(SirixUsageException.class, () -> CommittedWriter.close(writer));

    assertFalse(writer.isClosed());
    writer.commit();
    assertEquals(2, CommittedWriter.close(writer));
  }
}
