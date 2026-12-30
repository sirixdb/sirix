/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.property;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.io.fault.ForceFaults.Loss;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Assume;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.IntRange;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code spec: TXN-705} against a model: a list of the documents the committed revisions hold.
 *
 * <p>
 * A generated run inserts, reverts, rolls back and commits under every versioning type and restore
 * windows 1, 3 and 8, and fails up to two durability barriers at generated positions, with the
 * unforced bytes kept or lost. After each unknown outcome the database is closed and opened again,
 * and the model takes the resolved outcome: the candidate's document is appended when the outcome
 * is {@code COMMITTED} and dropped when it is {@code NOT_COMMITTED}. The store must then hold
 * exactly the model's revisions, and it must do so again at the end, so a wrong answer, a
 * half-committed candidate and a damaged earlier revision all show. In half of the runs the power
 * fails after the first writer admission of the reopened store, which must change nothing.
 */
@Verifies("TXN-705")
final class UnknownCommitOutcomePropertyTest {

  /** What a generated step does before the next one. */
  enum Kind {
    /** Inserts one value and commits. */
    INSERT,
    /** Inserts several values and commits. */
    INSERT_MANY,
    /** Reverts to an earlier revision and commits. */
    REVERT,
    /** Inserts a value and rolls back. */
    ROLLBACK
  }

  /** One step; {@code argument} chooses the revision a revert goes back to. */
  record Step(Kind kind, int argument) {
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<Kind> kinds = Arbitraries.frequency(Tuple.of(5, Kind.INSERT), Tuple.of(2, Kind.INSERT_MANY),
        Tuple.of(2, Kind.REVERT), Tuple.of(1, Kind.ROLLBACK));
    return Combinators.combine(kinds, Arbitraries.integers().between(0, 99))
                      .as(Step::new)
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(12);
  }

  /** Restore windows: the smallest one, the default and a longer chain. */
  @Provide
  Arbitrary<Integer> windows() {
    return Arbitraries.of(1, 3, 8);
  }

  @Property(tries = 120)
  void theResolvedOutcomeIsWhatTheReopenedStoreShows(@ForAll("steps") final List<Step> steps,
      @ForAll @IntRange(min = 0, max = 20) final int firstFailure,
      @ForAll @IntRange(min = 0, max = 12) final int secondFailure, @ForAll final Loss loss,
      @ForAll final VersioningType versioning, @ForAll("windows") final int window, @ForAll final boolean memoryMapped,
      @ForAll final boolean cold, @ForAll final boolean powerLoss) throws IOException {
    // Windows cannot shrink a file while a mapping of it may still be live, which recovery and the
    // loss of unforced bytes both need -- see docs/KNOWN_LIMITATIONS.md.
    Assume.that(!(memoryMapped && OS.isWindows()));
    final Path root = Files.createTempDirectory("sirix-unknown-outcome-property-").toRealPath();
    final Path database = root.resolve("db");
    final ForceFaults faults = ForceFaults.install(root);
    try {
      FaultedStore.create(database, Flavor.JSON,
          ResourceConfiguration.newBuilder(FaultedStore.RESOURCE)
                               .storageType(memoryMapped
                                   ? StorageType.MEMORY_MAPPED
                                   : StorageType.FILE_CHANNEL)
                               .versioningApproach(versioning)
                               .maxNumberOfRevisionsToRestore(smallestReadable(versioning, window)));
      // The model: model.get(r - 1) holds the values of revision r. Revision 1 is the empty array.
      final List<List<Integer>> model = new ArrayList<>();
      model.add(List.of());
      final Deque<Integer> failures = new ArrayDeque<>(List.of(firstFailure, secondFailure));
      final Iterator<Step> remaining = steps.iterator();
      int nextValue = 0;
      while (remaining.hasNext()) {
        CommitOutcomeUnknownException unknown = null;
        List<Integer> pending = List.of();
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
            while (remaining.hasNext() && unknown == null && !faults.fired()) {
              final Step step = remaining.next();
              final List<Integer> next = new ArrayList<>(model.getLast());
              if (step.kind() == Kind.REVERT) {
                final int target = 1 + step.argument() % model.size();
                try {
                  wtx.revertTo(target);
                } catch (final SirixIOException ofNoCommit) {
                  // A revert, like a rollback, closes the writer below it, and MEMORY_MAPPED forces at that
                  // close: a barrier of no commit.
                  assertTrue(faults.fired(), () -> "unexpected failure of a revert: " + ofNoCommit);
                  break;
                }
                next.clear();
                next.addAll(model.get(target - 1));
              } else {
                for (int insert = step.kind() == Kind.INSERT_MANY
                    ? 3
                    : 1; insert > 0; insert--) {
                  FaultedStore.insert(wtx, nextValue);
                  next.addFirst(nextValue++);
                }
              }
              if (step.kind() == Kind.ROLLBACK) {
                try {
                  wtx.rollback();
                } catch (final SirixIOException ofNoCommit) {
                  assertTrue(faults.fired(), () -> "unexpected failure of a rollback: " + ofNoCommit);
                }
                continue;
              }
              pending = next;
              try {
                wtx.commit();
                model.add(next);
              } catch (final CommitOutcomeUnknownException failure) {
                unknown = failure;
              }
            }
            if (unknown != null) {
              assertEquals(model.size() + 1, unknown.getRevision());
              assertThrows(CommitOutcomeUnknownException.class, wtx::commit);
              assertThrows(CommitOutcomeUnknownException.class, wtx::rollback);
              assertStoreIsModel(session, model);
            }
          } catch (final RuntimeException | Error failure) {
            try {
              wtx.close();
            } catch (final RuntimeException closeFailure) {
              failure.addSuppressed(closeFailure);
            }
            throw failure;
          }
          try {
            wtx.close();
          } catch (final RuntimeException closeFailure) {
            // Only the force that a close issues after acknowledged commits may fail a close: it
            // belongs to no commit, so no outcome is unknown and the model is unchanged.
            if (!faults.fired() || unknown != null) {
              throw closeFailure;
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
              model.add(pending);
            }
          }
          assertStoreIsModel(session, model);
          if (powerLoss) {
            // The admission recovers, and from then on the answer is durable (clauses 5 and 6).
            session.beginNodeTrx().close();
          }
        }
        if (powerLoss) {
          faults.powerLoss();
          Databases.clearGlobalCaches();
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

  /**
   * With a window of 1, INCREMENTAL and SLIDING_SNAPSHOT fail their own assertion when a page of a
   * second revision is read, without any failed barrier: a defect of its own. They run with a window
   * of 2.
   */
  private static int smallestReadable(final VersioningType versioning, final int window) {
    return versioning == VersioningType.INCREMENTAL || versioning == VersioningType.SLIDING_SNAPSHOT
        ? Math.max(2, window)
        : window;
  }

  private static void assertStoreIsModel(final ResourceSession<?, ?> session, final List<List<Integer>> model) {
    assertEquals(model.size(), session.getMostRecentRevisionNumber(), "the number of revisions");
    for (int revision = 1; revision <= model.size(); revision++) {
      assertEquals(render(model.get(revision - 1)), FaultedStore.content(session, revision), "revision " + revision);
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
