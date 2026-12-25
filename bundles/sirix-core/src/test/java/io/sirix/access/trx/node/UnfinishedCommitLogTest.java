/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedShape;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultyFileSystem;
import io.sirix.io.fault.FaultyFileSystem.Fault;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The log says where an open and a recovery went back to ({@code spec: TXN-706} clause 5), and that
 * a commit has no diff file (clause 6).
 */
@Isolated
@Verifies("TXN-706")
final class UnfinishedCommitLogTest {

  private final FaultyFileSystem files = new FaultyFileSystem();

  private final ListAppender<ILoggingEvent> log = new ListAppender<>();

  private Path root;

  private Path database;

  @BeforeEach
  void setUp() throws IOException {
    root = Files.createTempDirectory("sirix-unfinished-commit");
    database = files.path(root.resolve("db"));
    FaultedShape.JSON.create(database, StorageType.FILE_CHANNEL);
    log.start();
    logger().setLevel(Level.INFO);
    logger().addAppender(log);
  }

  @AfterEach
  void tearDown() throws IOException {
    logger().detachAppender(log);
    logger().setLevel(null);
    Databases.clearGlobalCaches();
    FaultedStore.deleteRecursive(root);
  }

  private static Logger logger() {
    return (Logger) LoggerFactory.getLogger("io.sirix.access.trx.node");
  }

  private List<String> messages(final Level level) {
    return log.list.stream()
                   .filter(event -> event.getLevel() == level)
                   .map(ILoggingEvent::getFormattedMessage)
                   .toList();
  }

  /**
   * Commits revision 2 and fails the given file operation of the commit of revision 3, whose outcome
   * is then unknown, so that the marker of its commit stays.
   */
  private void failRevisionThree(final String operation) {
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      files.arm(0, Fault.REFUSED);
      append(session, 2);
      final List<String> trace = files.trace();
      final int failing = operation.equals("the first force")
          ? indexOf(trace, false)
          : indexOf(trace, true);
      files.arm(failing, Fault.REFUSED);
      assertThrows(CommitOutcomeUnknownException.class, () -> append(session, 3));
    }
    Databases.clearGlobalCaches();
    log.list.clear();
  }

  /** The number of the first or the last force of the data file among the operations of a commit. */
  private static int indexOf(final List<String> trace, final boolean last) {
    final List<String> forces = trace.stream().filter(line -> line.endsWith("FORCE sirix.data")).toList();
    final String force = last
        ? forces.getLast()
        : forces.getFirst();
    return trace.indexOf(force) + 1;
  }

  private static void append(final ResourceSession<?, ?> session, final int revision) {
    try (final NodeTrx wtx = session.beginNodeTrx()) {
      FaultedShape.JSON.append(wtx, revision);
      wtx.commit();
    }
  }

  @ParameterizedTest
  @CsvSource({"the first force, 2", "the last force, 3"})
  void anOpenAfterAnUnfinishedCommitNamesTheResourceAndTheRevisionItOpensAt(final String operation,
      final int revision) {
    failRevisionThree(operation);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final ResourceSession<?, ?> second = db.beginResourceSession(FaultedStore.RESOURCE)) {
      assertEquals(revision, session.getMostRecentRevisionNumber());
      assertEquals(revision, second.getMostRecentRevisionNumber());
      final List<String> warnings = messages(Level.WARN);
      assertEquals(1, warnings.size(), warnings::toString);
      assertTrue(
          warnings.getFirst()
                  .contains(root.resolve("db").resolve("resources").resolve(FaultedStore.RESOURCE).toString()),
          warnings::toString);
      assertTrue(warnings.getFirst().contains("revision " + revision + ","), warnings::toString);
      assertEquals(List.of(), messages(Level.INFO), "nothing was recovered before a writer came");

      append(session, revision + 1);
      final List<String> recovered = messages(Level.INFO);
      assertEquals(1, recovered.size(), recovered::toString);
      assertTrue(
          recovered.getFirst()
                   .contains(root.resolve("db").resolve("resources").resolve(FaultedStore.RESOURCE).toString()),
          recovered::toString);
      assertTrue(recovered.getFirst().contains("revision " + revision + " "), recovered::toString);
    }
  }

  @Test
  void anOpenAfterACompletedCommitSaysNothing() {
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      append(session, 2);
    }
    Databases.clearGlobalCaches();
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      append(session, 3);
    }
    assertEquals(List.of(), messages(Level.WARN));
    assertEquals(List.of(), messages(Level.INFO));
  }

  @Test
  void aCommitWithoutItsDiffFileReturnsLeavesNoTornFileAndTheLogNamesItsRevision() throws IOException {
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      files.arm(0, Fault.REFUSED);
      append(session, 2);
      final String write =
          files.trace().stream().filter(line -> line.contains("WRITE diffFrom")).findFirst().orElseThrow();
      files.arm(files.trace().indexOf(write) + 1, Fault.CUT_SHORT);
      append(session, 3);
      assertTrue(files.fired().contains("WRITE diffFromRev2toRev3.json"), files::fired);

      assertEquals(3, session.getMostRecentRevisionNumber());
      final List<String> errors = messages(Level.ERROR);
      assertEquals(1, errors.size(), errors::toString);
      assertTrue(errors.getFirst().contains("Revision 3 "), errors::toString);
      try (final Stream<Path> left =
          Files.list(root.resolve("db/resources").resolve(FaultedStore.RESOURCE).resolve("update-operations"))) {
        assertEquals(List.of("diffFromRev1toRev2.json"), left.map(file -> file.getFileName().toString()).toList());
      }
    }
  }
}
