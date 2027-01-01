package io.sirix.query.function.xml.io;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultInjectingStorage;
import io.sirix.io.fault.FaultInjectingWriter.Point;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBNode;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.spec.Verifies;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-310: an import whose commit fails says so, commits nothing and leaves the resource to the
 * next writer. Each file operation of the commit fails once, and in a resource of its own.
 */
@Isolated
@Timeout(120)
@Verifies("JAPI-310")
final class ImportCommitFailureTest {

  /** Operations without which there is no revision. */
  private static final Set<Point> WRITES = EnumSet.of(Point.BEFORE_WRITE, Point.AFTER_WRITE);

  private static final String STORED = "<l><p>alpha</p><p>beta</p></l>";
  private static final String LOST = "<l><p>gamma</p><p>alpha</p><p>beta</p></l>";
  private static final String NEXT = "<l><p>alpha</p><q>delta</q><p>beta</p></l>";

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
  @EnumSource(value = Point.class, mode = EnumSource.Mode.EXCLUDE,
      names = {"BEFORE_UBER_PAGE_REFERENCE_WRITE", "AFTER_UBER_PAGE_REFERENCE_WRITE"})
  void theNextImportWorksAfterAFailedCommit(final Point point) throws IOException {
    int calls = 0;
    while (importAfterFault(point, calls + 1)) {
      calls++;
    }
    // Each commit writes pages and the record of its revision; the other operations depend on the
    // storage.
    assertTrue(calls > 0 || !WRITES.contains(point), "no fault at " + point);
  }

  /** Whether there was a call of the operation with that number. */
  private boolean importAfterFault(final Point point, final int call) throws IOException {
    final Path location = Files.createDirectory(directory.resolve("store" + call));
    final boolean fault;
    final List<String> expected = new ArrayList<>(List.of(STORED));
    try (final var store = open(location);
        final var context = SirixQueryContext.createWithNodeStore(store);
        final var chain = SirixCompileChain.createWithNodeStore(store)) {
      store.create("versions", "doc", new DocumentParser(STORED));

      FaultInjectingStorage.failInNextWriterOf("doc", point, call);
      final Throwable failure = importOf(chain, context, LOST);
      fault = FaultInjectingStorage.hasFailedInWriter();

      // A fault in the cleanup after the commit is no failure of it (TXN-307).
      assertTrue(failure == null || fault, () -> "failed without a fault: " + failure);
      assertTrue(failure != null || !fault || !WRITES.contains(point), "a lost page was not reported");
      if (failure == null) {
        expected.add(LOST);
      }
      assertRevisions(expected, chain, context);
      assertNoStagedDatabase(location);

      assertNull(importOf(chain, context, NEXT), "the next import");
      expected.add(NEXT);
      assertRevisions(expected, chain, context);
    }
    assertRevisionsAfterReopen(expected, location);
    return fault;
  }

  /**
   * TXN-705: the write that makes the revision the newest one fails, before or after it took effect.
   */
  @ParameterizedTest
  @EnumSource(value = Point.class, names = {"BEFORE_UBER_PAGE_REFERENCE_WRITE", "AFTER_UBER_PAGE_REFERENCE_WRITE"})
  void anUnknownOutcomeIsAWholeRevisionOrNoneAndLeavesNoWriter(final Point point) throws IOException {
    final List<String> found;
    try (final var store = open(directory);
        final var context = SirixQueryContext.createWithNodeStore(store);
        final var chain = SirixCompileChain.createWithNodeStore(store)) {
      store.create("versions", "doc", new DocumentParser(STORED));

      FaultInjectingStorage.failInNextWriterOf("doc", point, 1);
      final var unknown = CommitOutcomeUnknownException.findIn(importOf(chain, context, LOST));
      assertNotNull(unknown);
      assertFalse(unknown.isRefusal());
      final var refused = CommitOutcomeUnknownException.findIn(importOf(chain, context, NEXT));
      assertNotNull(refused);
      assertTrue(refused.isRefusal());

      assertFalse(session(chain, context).hasRunningNodeWriteTrx(), "a write transaction is open");
      assertNoStagedDatabase(directory);
    }
    try (final var store = open(directory);
        final var context = SirixQueryContext.createWithNodeStore(store);
        final var chain = SirixCompileChain.createWithNodeStore(store)) {
      found = new ArrayList<>(revisions(session(chain, context)));
      assertTrue(found.equals(List.of(STORED)) || found.equals(List.of(STORED, LOST)), found::toString);

      assertNull(importOf(chain, context, NEXT), "the next import");
      found.add(NEXT);
      assertRevisions(found, chain, context);
    }
  }

  private static BasicXmlDBStore open(final Path location) {
    return BasicXmlDBStore.newBuilder().location(location).storageType(StorageType.FILE_CHANNEL).build();
  }

  private static void assertRevisions(final List<String> expected, final SirixCompileChain chain,
      final SirixQueryContext context) {
    final XmlResourceSession session = session(chain, context);
    assertEquals(expected, revisions(session));
    assertFalse(session.hasRunningNodeWriteTrx(), "a write transaction is open");
  }

  private static void assertRevisionsAfterReopen(final List<String> expected, final Path location) {
    try (final var store = open(location);
        final var context = SirixQueryContext.createWithNodeStore(store);
        final var chain = SirixCompileChain.createWithNodeStore(store)) {
      assertRevisions(expected, chain, context);
    }
  }

  private static @Nullable Throwable importOf(final SirixCompileChain chain, final SirixQueryContext context,
      final String document) {
    try {
      new Query(chain, "xn:import('versions','doc','" + document + "')").evaluate(context);
      return null;
    } catch (final RuntimeException failure) {
      return failure;
    }
  }

  private static XmlResourceSession session(final SirixCompileChain chain, final SirixQueryContext context) {
    return ((XmlDBNode) new Query(chain, "xn:doc('versions','doc')").evaluate(context)).getTrx().getResourceSession();
  }

  private static List<String> revisions(final XmlResourceSession session) {
    return Stream.iterate(1, revision -> revision + 1).limit(session.getMostRecentRevisionNumber()).map(revision -> {
      final var out = new ByteArrayOutputStream();
      new XmlSerializer.XmlSerializerBuilder(session, out, revision).build().call();
      return out.toString(StandardCharsets.UTF_8);
    }).toList();
  }

  private static void assertNoStagedDatabase(final Path location) throws IOException {
    try (Stream<Path> files = Files.walk(location)) {
      assertEquals(List.of(),
          files.filter(file -> file.getFileName().toString().startsWith(".sirix-xml-import-")).toList());
    }
  }
}
