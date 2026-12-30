/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.property;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedShape;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultyFileSystem;
import io.sirix.io.fault.FaultyFileSystem.Fault;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Assume;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code spec: TXN-706} against a model: the list of what each revision answered when its commit
 * returned.
 *
 * <p>
 * A generated run is a sequence of processes. Each one opens the store, compares it with the model,
 * commits records through one writer or through a new one for each commit, and has one file
 * operation fail at a generated position and in a generated way; the position counts from the open,
 * so that it also falls into the recovery the last failure made necessary. A commit that returned
 * adds its revision to the model, one that failed adds nothing, and after an unknown outcome the
 * reopened store decides between the two, and between nothing else.
 */
@Verifies("TXN-706")
final class FailedWritePropertyTest {

  /** One process: how many records it commits, and which of its file operations fails. */
  record Run(int commits, boolean oneWriter, int failing, Fault fault) {
  }

  @Provide
  Arbitrary<List<Run>> runs() {
    return Combinators.combine(Arbitraries.integers().between(1, 4), Arbitraries.of(true, false),
        Arbitraries.integers().between(0, 45), Arbitraries.of(Fault.class))
                      .as(Run::new)
                      .list()
                      .ofMinSize(2)
                      .ofMaxSize(5);
  }

  @Property(tries = 60)
  void theStoreHoldsWhatReturned(@ForAll("runs") final List<Run> runs, @ForAll final FaultedShape shape,
      @ForAll final boolean memoryMapped) throws IOException {
    // Windows cannot shrink a file while a mapping of it may still be live, which recovery needs.
    Assume.that(!(memoryMapped && OS.isWindows()));
    final Path root = Files.createTempDirectory("sirix-failed-write-property-");
    try {
      final FaultyFileSystem files = new FaultyFileSystem();
      final Path database = files.path(root.resolve("db"));
      shape.create(database, memoryMapped
          ? StorageType.MEMORY_MAPPED
          : StorageType.FILE_CHANNEL);
      final List<String> model = new ArrayList<>();
      boolean candidate = false;
      for (final Run run : runs) {
        candidate = process(shape, database, files, run, model, candidate);
      }
      process(shape, database, files, new Run(1, true, 0, Fault.REFUSED), model, candidate);
      process(shape, database, files, new Run(0, true, 0, Fault.REFUSED), model, false);
    } finally {
      Databases.clearGlobalCaches();
      FaultedStore.deleteRecursive(root);
    }
  }

  /** Runs one process; returns whether its last commit left an unknown outcome. */
  // The first close may fail and is repeated once the disk has room, which no resource variable does.
  @SuppressWarnings("java:S2093")
  private static boolean process(final FaultedShape shape, final Path database, final FaultyFileSystem files,
      final Run run, final List<String> model, final boolean candidate) {
    Databases.clearGlobalCaches();
    boolean unknown = false;
    final Database<? extends ResourceSession<?, ?>> db = shape.open(database);
    try {
      final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
      shape.pausedDerived(session);
      takeUp(shape, session, model, candidate);
      files.arm(run.failing(), run.fault());
      try {
        commit(shape, session, run, model);
        files.free();
      } catch (final CommitOutcomeUnknownException failure) {
        assertNotNull(files.fired(), () -> "nothing failed: " + failure);
        unknown = true;
      } catch (final SirixIOException | IllegalStateException | AssertionError failure) {
        // An ordinary failure, or the refusal of a writer that a failed cleanup has ended; its cursor
        // refuses with an assertion.
        assertNotNull(files.fired(), () -> "nothing failed: " + failure);
      }
      assertHolds(shape, session, model);
    } finally {
      try {
        db.close();
      } catch (final SirixIOException _) {
        // The disk is still full, or the force of the closing writer failed: the second close ends it.
        files.free();
        db.close();
      }
      files.free();
    }
    return unknown;
  }

  private static void commit(final FaultedShape shape, final ResourceSession<?, ?> session, final Run run,
      final List<String> model) {
    NodeTrx wtx = null;
    for (int commit = 0; commit < run.commits(); commit++) {
      if (wtx == null) {
        wtx = session.beginNodeTrx();
      }
      final int revision = model.size() + 1;
      shape.append(wtx, revision);
      wtx.commit();
      model.add(shape.answers(session, revision, revision));
      if (!run.oneWriter()) {
        wtx.close();
        wtx = null;
      }
    }
  }

  /** The reopened store has the model's revisions, and the candidate of an unknown outcome or not. */
  private static void takeUp(final FaultedShape shape, final ResourceSession<?, ?> session, final List<String> model,
      final boolean candidate) {
    final int newest = session.getMostRecentRevisionNumber();
    if (model.isEmpty() || (candidate && newest == model.size() + 1)) {
      final String answers = shape.answers(session, newest, newest);
      assertTrue(answers.contains("v" + newest) || !answers.contains("\"v"), "the candidate is complete");
      model.add(answers);
    }
    assertHolds(shape, session, model);
  }

  private static void assertHolds(final FaultedShape shape, final ResourceSession<?, ?> session,
      final List<String> model) {
    assertEquals(model.size(), session.getMostRecentRevisionNumber(), "the newest revision");
    for (int revision = 1; revision <= model.size(); revision++) {
      assertEquals(model.get(revision - 1), shape.answers(session, revision, revision), "revision " + revision);
    }
  }
}
