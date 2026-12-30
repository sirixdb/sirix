package io.sirix.query;

import io.brackit.query.atomic.Str;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.node.stream.ArrayStream;
import io.sirix.access.Databases;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.InjectedBarrierFailure;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

/**
 * A store whose {@code create} cannot make its commit durable. The call removes what it wrote
 * (JAPI-311), which settles the outcome: it reports an ordinary failure, and the name is free. Only
 * if the removal fails may the document be durable; then the unknown outcome is the failure, and
 * nobody is told that the name is free (TXN-705 clause 5).
 */
@Isolated
@Verifies("JAPI-311")
@Verifies("TXN-705")
final class UnknownOutcomeOfACreationTest {

  private static final String NAME = "shop";

  /** Every way a store creates a database with content. */
  enum Creation {
    JSON_TEXT, JSON_PARALLEL, JSON_STRINGS, JSON_PATHS, JSON_PARTITIONS, XML_SINGLE, XML_WORKERS;

    void create(final Path location) {
      if (isXml()) {
        try (var store = BasicXmlDBStore.newBuilder().location(location).build()) {
          final NodeSubtreeParser parser = new DocumentParser("<order>1</order>");
          if (this == XML_SINGLE) {
            store.create(NAME, parser);
          } else {
            store.create(NAME, new ArrayStream<>(new NodeSubtreeParser[] {parser}));
          }
        }
        return;
      }
      try (var store = BasicJsonDBStore.newBuilder().location(location).build()) {
        switch (this) {
          case JSON_TEXT -> store.create(NAME, null, "[1]");
          case JSON_PARALLEL -> store.createParallel(NAME, null, new StringReader("[1]"));
          case JSON_STRINGS -> store.createFromJsonStrings(NAME, new ArrayStream<>(new Str[] {new Str("[1]")}));
          case JSON_PATHS ->
            store.createFromPaths(NAME, new ArrayStream<>(new Path[] {location.resolveSibling("order.json")}));
          case JSON_PARTITIONS -> store.create(NAME, Set.of(JsonShredder.createStringReader("[1]")));
          default -> throw new AssertionError(this);
        }
      }
    }

    private boolean isXml() {
      return this == XML_SINGLE || this == XML_WORKERS;
    }

    Database<? extends ResourceSession<?, ?>> open(final Path database) {
      return isXml()
          ? Databases.openXmlDatabase(database)
          : Databases.openJsonDatabase(database);
    }
  }

  @TempDir
  Path directory;

  private ForceFaults faults;

  @BeforeEach
  void installFaults() throws IOException {
    faults = ForceFaults.install(directory.toRealPath());
    Files.writeString(directory.resolve("order.json"), "[1]");
  }

  @AfterEach
  void removeFaults() {
    faults.close();
  }

  @ParameterizedTest
  @EnumSource
  void aCreationThatRemovedItsDatabaseFailsAndLeavesTheNameFree(final Creation creation) throws IOException {
    int failed = 0;
    for (int barrier = 1;; barrier++) {
      final Path location = Files.createDirectory(directory.resolve("removed-" + barrier));
      final RuntimeException failure = create(creation, location, barrier);
      if (!faults.fired()) {
        break;
      }
      if (failure == null) {
        requireContent(creation, location); // the barrier came after the commit point
        continue;
      }
      failed++;
      assertNull(CommitOutcomeUnknownException.findIn(failure), () -> "nothing is left to resolve: " + failure);
      assertInstanceOf(InjectedBarrierFailure.class, rootOf(failure));
      assertFalse(Files.exists(location.resolve(NAME)), "the name is not free");
      assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());

      faults.arm(0, Loss.KEPT);
      creation.create(location);
      requireContent(creation, location);
    }
    assertTrue(failed > 0, "no barrier made the creation fail");
  }

  @ParameterizedTest
  @EnumSource
  void aCreationThatCouldNotRemoveItsDatabaseReportsTheUnknownOutcome(final Creation creation) throws IOException {
    final List<CommitOutcomeUnknownException> reports = new ArrayList<>();
    for (int barrier = 1;; barrier++) {
      final Path location = Files.createDirectory(directory.resolve("kept-" + barrier));
      final IllegalStateException denied = new IllegalStateException("removal denied");
      final List<Database<?>> opened = new ArrayList<>();
      final RuntimeException failure;
      try (MockedStatic<Databases> _ = mockStatic(Databases.class, invocation -> {
        if (invocation.getMethod().getName().equals("removeDatabase")) {
          opened.forEach(Database::close); // as the removal does before it deletes anything
          throw denied;
        }
        final Object result = invocation.callRealMethod();
        if (result instanceof final Database<?> database) {
          opened.add(database);
        }
        return result;
      })) {
        failure = create(creation, location, barrier);
      }
      if (!faults.fired()) {
        break;
      }
      if (failure == null) {
        continue;
      }
      assertTrue(tells(failure, denied), () -> "the failed removal is told: " + failure);
      final CommitOutcomeUnknownException unknown = CommitOutcomeUnknownException.findIn(failure);
      faults.arm(0, Loss.KEPT);
      if (unknown == null) {
        continue;
      }
      reports.add(unknown);
      assertEquals(NAME, unknown.getDatabaseName());
      try (var database = creation.open(location.resolve(NAME));
          var session = database.beginResourceSession(unknown.getResourceName())) {
        final CommitOutcome outcome =
            session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp());
        assertNotEquals(CommitOutcome.UNKNOWN, outcome);
        assertEquals(outcome == CommitOutcome.COMMITTED, session.getMostRecentRevisionNumber() == unknown.getRevision());
      }
    }
    if (creation == Creation.JSON_PATHS || creation == Creation.JSON_PARTITIONS) {
      // The shared loader has removed its resources itself: there is nothing to resolve.
      assertEquals(List.of(), reports);
    } else {
      assertFalse(reports.isEmpty(), "no barrier left the outcome unknown");
    }
  }

  private RuntimeException create(final Creation creation, final Path location, final int barrier) {
    faults.arm(barrier, Loss.KEPT);
    try {
      creation.create(location);
      return null;
    } catch (final RuntimeException failure) {
      return failure;
    }
  }

  private static void requireContent(final Creation creation, final Path location) {
    try (var database = creation.open(location.resolve(NAME));
        var session = database.beginResourceSession("resource1")) {
      assertEquals(1, session.getMostRecentRevisionNumber());
    }
  }

  private static boolean tells(final Throwable failure, final Throwable cleanupFailure) {
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      if (List.of(cause.getSuppressed()).contains(cleanupFailure)) {
        return true;
      }
    }
    return false;
  }

  private static Throwable rootOf(final Throwable failure) {
    Throwable root = failure;
    while (root.getCause() != null) {
      root = root.getCause();
    }
    return root;
  }
}
