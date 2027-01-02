package io.sirix.service.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.DatabasesInternals;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.io.fault.FaultInjectingWriter.SimulatedCrashException;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.StringWriter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-118, rule 3: a call that fails before its revision is durable leaves nothing in the way. */
@Isolated
@Timeout(60)
@Verifies("JAPI-118")
final class JsonNewVersionFailureTest {

  private static final String RESOURCE = "orders";

  private static final String FIRST = "{\"id\":1,\"price\":100,\"items\":[{\"n\":1},{\"n\":2}]}";

  private static final String FAILED = "{\"id\":1,\"price\":95,\"items\":[{\"n\":2},{\"n\":3}],\"x\":null}";

  private static final String SECOND = "{\"id\":1,\"price\":90,\"items\":[]}";

  @TempDir
  Path directory;

  private Path path;

  @BeforeEach
  void install() throws IOException {
    path = directory.toRealPath().resolve("shop");
    FaultInjectingStorage.install(directory.toRealPath());
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storageType(StorageType.FILE_CHANNEL).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        JsonNewVersion.store(session, FIRST);
      }
    }
  }

  @AfterEach
  void uninstall() {
    FaultInjectingStorage.uninstall();
  }

  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_WRITE", "AFTER_WRITE"})
  void theCallAfterAFailedCommitWorks(final Point point) throws IOException {
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      FaultInjectingStorage.injectAtNextWriterOf(RESOURCE, point, 1);
      assertThrows(SimulatedCrashException.class, () -> JsonNewVersion.store(session, FAILED));
      checkNothingRemains(session);

      JsonNewVersion.store(session, SECOND);
      checkBothVersions(session);
    }
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      checkBothVersions(session);
    }
  }

  /**
   * The data is forced and the write that makes the revision the newest one fails: nobody can tell
   * how much of it arrived, so the call after it has to wait for the reopen (TXN-705).
   */
  @Test
  @Verifies("TXN-705")
  void theCallAfterAnUnknownOutcomeWorksOnceTheDatabaseIsReopened() throws IOException {
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      FaultInjectingStorage.injectAtNextWriterOf(RESOURCE, Point.BEFORE_UBER_PAGE_REFERENCE_WRITE, 1);
      final var unknown =
          assertThrows(CommitOutcomeUnknownException.class, () -> JsonNewVersion.store(session, FAILED));
      assertInstanceOf(SimulatedCrashException.class, unknown.getCause());
      assertEquals(2, unknown.getRevision());
      checkNothingRemains(session);

      final var refusal =
          assertThrows(CommitOutcomeUnknownException.class, () -> JsonNewVersion.store(session, SECOND));
      assertTrue(refusal.isRefusal());
      checkNothingRemains(session);
    }
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      checkNothingRemains(session);
      JsonNewVersion.store(session, SECOND);
      checkBothVersions(session);
    }
  }

  /** The storage fails once more while the failed changes are taken back. */
  @Test
  void theCallAfterAFailedCommitAndAFailedRollbackWorks() throws IOException {
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      FaultInjectingStorage.injectAtNextWriterAndItsSuccessorOf(RESOURCE, Point.BEFORE_WRITE, 1);
      final var failure = assertThrows(SimulatedCrashException.class, () -> JsonNewVersion.store(session, FAILED));
      assertFalse(FaultInjectingStorage.isWriterCreationFailureArmed(), "the second fault was reached");
      assertEquals(1, failure.getSuppressed().length, "the caller gets the first failure, and the second with it");
      checkNothingRemains(session);

      JsonNewVersion.store(session, SECOND);
      checkBothVersions(session);
    }
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      checkBothVersions(session);
    }
  }

  /** The first writer of a call belongs to the staged document, so the target is not even opened. */
  @Test
  void theCallAfterAFailedStagingWorks() throws IOException {
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      FaultInjectingStorage.injectAtNextWriterOf("shredded", Point.BEFORE_WRITE, 1);
      assertThrows(SimulatedCrashException.class, () -> JsonNewVersion.store(session, FAILED));
      checkNothingRemains(session);

      JsonNewVersion.store(session, SECOND);
      checkBothVersions(session);
    }
  }

  /**
   * One of the edits is refused after others were made. No document is known that the store takes
   * when it is staged and refuses afterwards, so the refusal is put in front of the writer.
   */
  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3})
  void theCallAfterAFailedEditWorks(final int refusedEdit) throws IOException {
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      final var edits = new AtomicInteger();
      final var refusing = refusingEdit(session, refusedEdit, edits);
      assertThrows(RefusedEditException.class, () -> JsonNewVersion.store(refusing, FAILED));
      assertEquals(refusedEdit, edits.get(), "the refused edit was reached");
      checkNothingRemains(session);

      JsonNewVersion.store(session, SECOND);
      checkBothVersions(session);
    }
  }

  /**
   * Rule 2: the revision is stored, so the caller gets the answer and has no reason to call again.
   */
  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_CLOSE", "AFTER_CLOSE"})
  @Verifies("TXN-307")
  void aCallWhoseCloseFailsAnswersWithTheStoredRevision(final Point point) throws IOException {
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      FaultInjectingStorage.failInCloseAfterCommitOf(RESOURCE, point);
      final String answer = JsonNewVersion.store(session, SECOND);
      assertTrue(FaultInjectingStorage.hasFailedInWriter());
      assertEquals(new BasicJsonDiff("shop").generateDiff(session, 1, 2), answer);
      assertTrue(answer.contains("\"new-revision\":2"), answer);
      checkBothVersions(session);
      checkNothingIsLeftBehind(session);

      JsonNewVersion.store(session, FIRST);
      assertEquals(3, session.getMostRecentRevisionNumber());
    }
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      assertEquals(List.of(FIRST, SECOND, FIRST), List.of(text(session, 1), text(session, 2), text(session, 3)));
    }
  }

  /** The staged document is closed after the commit of the target. */
  @Test
  @Verifies("TXN-307")
  void aStagedDocumentThatCannotBeClosedDoesNotHideTheStoredRevision() throws IOException {
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      final var readers = new AtomicInteger();
      final JsonResourceSession observed = intercept(session, "beginNodeTrx", () -> {
        readers.incrementAndGet();
        FaultInjectingStorage.failNextStorageCloseOf("shredded");
      });
      final String answer = JsonNewVersion.store(observed, SECOND);
      assertEquals(1, readers.get());
      assertFalse(FaultInjectingStorage.isStorageCloseFailureArmed(), "the fault was reached");
      assertTrue(answer.contains("\"new-revision\":2"), answer);
      checkBothVersions(session);
      checkNothingIsLeftBehind(session);
    }
    // TXN-307 cleanup must release database ownership as well as return the stored revision.
    final Path owned = directory.toRealPath();
    assertTrue(DatabasesInternals.getOpenDatabases().keySet().stream().noneMatch(open -> open.startsWith(owned)),
        "the target and every staged database must release their handles");
  }

  /** The document is stored, and then the two revisions cannot be read for the answer. */
  @Test
  void aDifferenceThatCannotBeReadSaysWhichRevisionIsStored() throws IOException {
    try (final var database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE)) {
      final var unreadable = new IllegalStateException("unreadable");
      final JsonResourceSession broken = intercept(session, "beginNodeReadOnlyTrx", () -> {
        throw unreadable;
      });
      final var failure = assertThrows(SirixIOException.class, () -> JsonNewVersion.store(broken, SECOND));
      assertSame(unreadable, failure.getCause());
      assertEquals("The document is stored as revision 2 of resource 'orders', but its difference to revision 1 "
          + "could not be read. Do not store it again.", failure.getMessage());
      checkBothVersions(session);
      checkNothingIsLeftBehind(session);
    }
  }

  /** The session, with something that happens before each call of one of its methods. */
  private static JsonResourceSession intercept(final JsonResourceSession session, final String method,
      final Runnable before) {
    return (JsonResourceSession) Proxy.newProxyInstance(JsonNewVersionFailureTest.class.getClassLoader(),
        new Class<?>[] {JsonResourceSession.class}, (_, called, arguments) -> {
          if (called.getName().equals(method)) {
            before.run();
          }
          try {
            return called.invoke(session, arguments);
          } catch (final InvocationTargetException failure) {
            throw failure.getCause();
          }
        });
  }

  private static final class RefusedEditException extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  /** {@code session} with writers that refuse their edit number {@code refusedEdit}. */
  private static JsonResourceSession refusingEdit(final JsonResourceSession session, final int refusedEdit,
      final AtomicInteger edits) {
    return proxy(JsonResourceSession.class, session, (method, result) -> result instanceof JsonNodeTrx writer
        ? proxy(JsonNodeTrx.class, writer, (edit, ignored) -> ignored, edit -> {
          if (EDIT.matcher(edit).lookingAt() && edits.incrementAndGet() == refusedEdit) {
            throw new RefusedEditException();
          }
        })
        : result, method -> {
        });
  }

  private static final Pattern EDIT =
      Pattern.compile("insert|set[A-Z].*Value|setObjectKeyName|replace|remove|moveSubtree");

  private static <T> T proxy(final Class<T> type, final T target, final BiFunction<String, Object, Object> after,
      final Consumer<String> before) {
    return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (self, method, arguments) -> {
      before.accept(method.getName());
      try {
        return after.apply(method.getName(), method.invoke(target, arguments));
      } catch (final InvocationTargetException failure) {
        throw failure.getCause();
      }
    }));
  }

  private void checkNothingRemains(final JsonResourceSession session) throws IOException {
    checkNothingRemains(session, 1);
  }

  private void checkNothingRemains(final JsonResourceSession session, final int revisions) throws IOException {
    assertEquals(revisions, session.getMostRecentRevisionNumber());
    assertEquals(FIRST, text(session, revisions));
    checkNothingIsLeftBehind(session);
  }

  private void checkNothingIsLeftBehind(final JsonResourceSession session) throws IOException {
    assertTrue(session.getNodeTrx().isEmpty(), "no write transaction stays open");
    try (final Stream<Path> files = Files.walk(path)) {
      assertEquals(List.of(), files.filter(file -> file.toString().contains("import")).toList());
    }
  }

  private static void checkBothVersions(final JsonResourceSession session) {
    assertEquals(2, session.getMostRecentRevisionNumber());
    assertEquals(FIRST, text(session, 1));
    assertEquals(SECOND, text(session, 2));
  }

  private static String text(final JsonResourceSession session, final int revision) {
    final StringWriter text = new StringWriter();
    new JsonSerializer.Builder(session, text, revision).build().call();
    return text.toString();
  }
}
