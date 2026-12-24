/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.property;

import io.sirix.access.Databases;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import net.jqwik.api.Assume;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code spec: TXN-705} against a model: a list of the documents the committed revisions hold.
 *
 * <p>
 * A generated run commits a few revisions and fails up to two durability barriers at generated
 * positions, with the unforced bytes kept or lost. After each unknown outcome the database is
 * closed and opened again, and the model takes the resolved outcome: the candidate's document is
 * appended when the outcome is {@code COMMITTED} and dropped when it is {@code NOT_COMMITTED}. The
 * store must then hold exactly the model's revisions, and it must do so again at the end, so a
 * wrong answer, a half-committed candidate and a damaged earlier revision all show.
 */
@Verifies("TXN-705")
final class UnknownCommitOutcomePropertyTest {

  @Property(tries = 40)
  void theResolvedOutcomeIsWhatTheReopenedStoreShows(@ForAll @IntRange(min = 1, max = 5) final int commits,
      @ForAll @IntRange(min = 1, max = 3) final int insertsPerCommit,
      @ForAll @IntRange(min = 0, max = 12) final int firstFailure,
      @ForAll @IntRange(min = 0, max = 12) final int secondFailure, @ForAll final Loss loss,
      @ForAll final boolean memoryMapped, @ForAll final boolean cold) throws IOException {
    // Windows cannot shrink a file while a mapping of it may still be live, which recovery and the
    // loss of unforced bytes both need -- see docs/KNOWN_LIMITATIONS.md.
    Assume.that(!(memoryMapped && OS.isWindows()));
    final Path root = Files.createTempDirectory("sirix-unknown-outcome-property-").toRealPath();
    final Path database = root.resolve("db");
    final ForceFaults faults = ForceFaults.install(root);
    try {
      FaultedStore.create(database, Flavor.JSON, memoryMapped
          ? StorageType.MEMORY_MAPPED
          : StorageType.FILE_CHANNEL);
      // The model: model.get(r - 1) is the document of revision r. Revision 1 is the empty array.
      final List<String> model = new ArrayList<>();
      model.add("[]");
      List<Integer> committed = new ArrayList<>();
      final Deque<Integer> failures = new ArrayDeque<>(List.of(firstFailure, secondFailure));
      int nextValue = 0;
      int attempts = 0;
      while (attempts < commits) {
        CommitOutcomeUnknownException unknown = null;
        final List<Integer> pending = new ArrayList<>(committed);
        try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
            final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
          assertStoreIsModel(session, model);
          final NodeTrx wtx = session.beginNodeTrx();
          try {
            // Armed after the writer was admitted, so the failing barrier belongs to this writer
            // and not to the recovery that admission may run.
            faults.arm(failures.isEmpty()
                ? 0
                : failures.poll(), loss);
            while (attempts < commits && unknown == null && !faults.fired()) {
              for (int insert = 0; insert < insertsPerCommit; insert++) {
                FaultedStore.insert(wtx, nextValue);
                pending.addFirst(nextValue++);
              }
              attempts++;
              try {
                wtx.commit();
                committed = new ArrayList<>(pending);
                model.add(render(committed));
              } catch (final CommitOutcomeUnknownException failure) {
                unknown = failure;
              }
            }
            if (unknown != null) {
              assertEquals(model.size() + 1, unknown.getRevision());
              assertThrows(CommitOutcomeUnknownException.class, () -> FaultedStore.mutateInPlace(wtx));
              assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
            }
          } finally {
            try {
              wtx.close();
            } catch (final RuntimeException closeFailure) {
              // Only the force that a close issues after acknowledged commits may fail a close: it
              // belongs to no commit, so no outcome is unknown and the model is unchanged.
              assertTrue(faults.fired() && unknown == null, () -> "unexpected close failure: " + closeFailure);
            }
          }
          if (unknown != null) {
            assertEquals(CommitOutcome.UNKNOWN,
                session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp()));
          }
        }
        if (unknown == null && !faults.fired()) {
          break;
        }
        assertEquals(0, faults.barriersAfterFailure(), () -> "barriers: " + faults.trace());
        if (cold) {
          Databases.clearGlobalCaches();
        }
        faults.arm(0, loss);
        try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
            final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
          if (unknown != null) {
            final CommitOutcome outcome =
                session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp());
            assertNotEquals(CommitOutcome.UNKNOWN, outcome, "a reopened resource knows the outcome");
            if (outcome == CommitOutcome.COMMITTED) {
              committed = pending;
              model.add(render(committed));
            }
          }
          assertStoreIsModel(session, model);
        }
      }
      if (cold) {
        Databases.clearGlobalCaches();
      }
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedStore.open(database, Flavor.JSON);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        assertStoreIsModel(session, model);
      }
    } finally {
      faults.close();
      Databases.removeDatabase(database);
      FaultedStore.deleteRecursive(root);
    }
  }

  private static void assertStoreIsModel(final ResourceSession<?, ?> session, final List<String> model) {
    assertEquals(model.size(), session.getMostRecentRevisionNumber(), "the number of revisions");
    for (int revision = 1; revision <= model.size(); revision++) {
      assertEquals(model.get(revision - 1), FaultedStore.content(session, revision), "revision " + revision);
    }
  }

  private static String render(final List<Integer> values) {
    final StringBuilder document = new StringBuilder("[");
    for (int index = 0; index < values.size(); index++) {
      if (index > 0) {
        document.append(',');
      }
      document.append(values.get(index));
    }
    return document.append(']').toString();
  }
}
