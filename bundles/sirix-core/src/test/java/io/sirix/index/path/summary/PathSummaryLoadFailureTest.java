package io.sirix.index.path.summary;

import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.exception.SirixIOException;
import io.sirix.index.IndexType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Fixed;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911 clause 5: a path summary is read whole or not at all.
 *
 * <p>
 * The document {@code {"a":{"b":0},"c":1}} has the path classes {@code /c}, {@code /a} and
 * {@code /a/b}, in stored order, so the damaged record is in turn a right sibling, the first child
 * of a class and the first child of the root.
 */
@Verifies("TXN-911")
@Isolated("clears the process-wide caches")
final class PathSummaryLoadFailureTest {
  private static final String DOCUMENT = "{\"a\":{\"b\":0},\"c\":1}";

  @TempDir
  Path directory;

  @BeforeEach
  void store() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(DOCUMENT));
        // A second revision: a session keeps pooled readers of its head, and the test damages the one
        // it opens for revision 1.
        writer.moveToDocumentRoot();
        writer.commit();
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"/a, true", "/a/b, true", "/c, true", "/a, false", "/a/b, false", "/c, false"})
  @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void anUnreadableRecordFailsTheOpenAndLeavesNoPartialSummaryBehind(final String label, final boolean ioFailure) {
    try (final var database = Databases.openJsonDatabase(directory);
        final var session = database.beginResourceSession("res")) {
      final long damaged = keyOf(session, label);
      Databases.clearGlobalCaches();

      final StorageEngineReader reader = damagedReader(session, damaged, ioFailure);
      final JsonResourceSession damagedSession = Mockito.spy(session);
      Mockito.doReturn(reader).when(damagedSession).beginStorageEngineReader(1);

      final SirixIOException refused = assertThrows(SirixIOException.class, () -> damagedSession.openPathSummary(1));
      assertTrue(refused.getMessage().contains(Long.toString(damaged)), refused.getMessage());
      if (ioFailure) {
        assertEquals("unreadable", refused.getCause().getMessage());
      }
      assertTrue(reader.isClosed(), "the refused open leaves its reader, and the revision it pins, open");

      try (final PathSummaryReader paths = session.openPathSummary(1)) {
        assertEquals(Set.of("/a", "/a/b", "/c"), labels(paths));
      }
    }
  }

  /** The root is a class of every summary, so a cursor that cannot reach it has read a failure. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anOpenSummaryWhoseRootCannotBeReadRefusesThePathLookup(final boolean ioFailure) {
    try (final var database = Databases.openJsonDatabase(directory);
        final var session = database.beginResourceSession("res")) {
      final long a = keyOf(session, "/a");
      final long c = keyOf(session, "/c");
      final StorageEngineReader reader = Mockito.spy(session.beginStorageEngineReader(1));
      final var path = parse("/c", PathParser.Type.JSON);
      try (final PathSummaryReader paths = PathSummaryReader.getInstance(reader, session)) {
        assertTrue(paths.moveTo(a));
        damage(reader, Fixed.DOCUMENT_NODE_KEY.getStandardProperty(), ioFailure);

        final SirixIOException refused = assertThrows(SirixIOException.class, () -> paths.getPCRsForPath(path));
        if (ioFailure) {
          assertEquals("unreadable", refused.getCause().getMessage());
        }

        Mockito.doCallRealMethod()
               .when(reader)
               .getRecord(Fixed.DOCUMENT_NODE_KEY.getStandardProperty(), IndexType.PATH_SUMMARY, 0);
        assertEquals(Set.of(c), paths.getPCRsForPath(path));
      }
    }
  }

  @Test
  void aFailureToReleaseTheReaderDoesNotHideWhyTheOpenWasRefused() {
    try (final var database = Databases.openJsonDatabase(directory);
        final var session = database.beginResourceSession("res")) {
      final long damaged = keyOf(session, "/a");
      Databases.clearGlobalCaches();

      final IllegalStateException releaseFailure = new IllegalStateException("release");
      final StorageEngineReader reader = damagedReader(session, damaged, true);
      Mockito.doAnswer(call -> {
        call.callRealMethod();
        throw releaseFailure;
      }).when(reader).close();
      final JsonResourceSession damagedSession = Mockito.spy(session);
      Mockito.doReturn(reader).when(damagedSession).beginStorageEngineReader(1);

      final SirixIOException refused = assertThrows(SirixIOException.class, () -> damagedSession.openPathSummary(1));
      assertArrayEquals(new Throwable[] {releaseFailure}, refused.getSuppressed());
    }
  }

  /**
   * A reader of revision 1 whose {@code damaged} path-summary record fails to load, or is not there.
   */
  private static StorageEngineReader damagedReader(final JsonResourceSession session, final long damaged,
      final boolean ioFailure) {
    final StorageEngineReader reader = Mockito.spy(session.beginStorageEngineReader(1));
    damage(reader, damaged, ioFailure);
    return reader;
  }

  private static void damage(final StorageEngineReader reader, final long damaged, final boolean ioFailure) {
    final Answer<Object> failure = call -> {
      if (ioFailure) {
        throw new SirixIOException("unreadable");
      }
      return null;
    };
    Mockito.doAnswer(failure).when(reader).getRecord(damaged, IndexType.PATH_SUMMARY, 0);
  }

  private static long keyOf(final JsonResourceSession session, final String label) {
    try (final PathSummaryReader paths = session.openPathSummary(1)) {
      for (final var axis = new DescendantAxis(paths); axis.hasNext();) {
        final long key = axis.nextLong();
        if (label.equals(String.valueOf(paths.getPath()))) {
          return key;
        }
      }
    }
    throw new AssertionError("no path class " + label);
  }

  private static Set<String> labels(final PathSummaryReader paths) {
    final Set<String> labels = new HashSet<>();
    for (final var axis = new DescendantAxis(paths); axis.hasNext();) {
      axis.nextLong();
      labels.add(String.valueOf(paths.getPath()));
    }
    return labels;
  }
}
