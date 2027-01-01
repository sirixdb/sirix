/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.sirix.access.Databases;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.From;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.LongStream;
import net.jqwik.api.lifecycle.AddLifecycleHook;

/**
 * TXN-313 and the index contents over generated histories. {@link HOTIndexHistory} compares each
 * commit with a model: the revision reads as the model, and the pages it stored are the pages whose
 * content changed, found by reading the trie after every operation instead of asking the writer.
 */
@Verifies("TXN-313")
@AddLifecycleHook(ExhaustiveStructuralChecks.class)
final class HOTUnchangedPagePropertyTest {

  /** Dense ids over several leaves, whose nodes tell only the low bits apart. */
  private static final long RUN = 5L << 20;
  private static final int RUN_LENGTH = 1_100;
  private static final int LOW_BITS = 10;
  private static final int HIGH_BITS = 27;

  enum Action {
    PUT, REMOVE, COMMIT, ROLLBACK, REVERT, REOPEN
  }

  /**
   * @param flippedBit the bit in which the id differs from an id of the run, or 0 for an id of the
   *        run
   */
  record Step(Action action, int index, int flippedBit, int payload) {
    long id() {
      return flippedBit == 0
          ? RUN + index
          : RUN + index ^ 1L << flippedBit;
    }
  }

  /** How the store of a history is configured. */
  record Store(HOTIndexKind kind, VersioningType versioning, int window, boolean evicting, int consolidationInterval) {
  }

  @Provide
  Arbitrary<Store> stores() {
    return Combinators.combine(Arbitraries.of(HOTIndexKind.class), Arbitraries.of(VersioningType.class),
        Arbitraries.of(1, 2, 3, 8), Arbitraries.of(true, false), Arbitraries.of(0, 3)).as(Store::new);
  }

  @Provide
  Arbitrary<Step> steps() {
    final Arbitrary<Action> actions =
        Arbitraries.frequency(Tuple.of(12, Action.PUT), Tuple.of(4, Action.REMOVE), Tuple.of(4, Action.COMMIT),
            Tuple.of(1, Action.ROLLBACK), Tuple.of(1, Action.REVERT), Tuple.of(1, Action.REOPEN));
    final Arbitrary<Integer> flippedBits = Arbitraries.frequencyOf(Tuple.of(1, Arbitraries.just(0)),
        Tuple.of(1, Arbitraries.integers().between(LOW_BITS, HIGH_BITS)));
    // Few payloads, so that a put often repeats the value that is there.
    return Combinators.combine(actions, Arbitraries.integers().between(0, RUN_LENGTH - 1), flippedBits,
        Arbitraries.integers().between(1, 3)).as(Step::new);
  }

  @Property(tries = 120)
  void aCommitStoresExactlyThePagesThatChanged(@ForAll("stores") final Store store,
      @ForAll @Size(min = 1, max = 60) final List<@From("steps") Step> steps) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-hot-unchanged-");
    AbstractHOTIndexWriter.setConsolidationIntervalForTesting(store.consolidationInterval);
    try (HOTIndexHistory history =
        new HOTIndexHistory(directory.resolve("database"), store.kind, store.versioning, store.window)) {
      history.load(LongStream.range(RUN, RUN + RUN_LENGTH).boxed().toList(), 1);
      history.commit();
      history.evicting(store.evicting);
      for (final Step step : steps) {
        switch (step.action) {
          case PUT -> history.put(step.id(), step.payload);
          case REMOVE -> history.remove(step.id(), step.payload);
          case COMMIT -> history.commit();
          case ROLLBACK -> history.rollback();
          case REVERT -> {
            history.commit();
            history.revertTo(1 + step.index % history.head());
          }
          case REOPEN -> {
            history.commit();
            history.verifyAllRevisions();
            history.reopen();
          }
          default -> throw new AssertionError(step);
        }
      }
      history.commit();
      history.verifyAllRevisions();
      history.reopen();
      history.verifyAllRevisions();
    } finally {
      AbstractHOTIndexWriter.setConsolidationIntervalForTesting(0);
      Databases.clearGlobalCaches();
      SirixFiles.recursiveRemove(directory);
    }
  }
}
