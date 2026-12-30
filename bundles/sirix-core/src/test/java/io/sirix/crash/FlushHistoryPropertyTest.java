package io.sirix.crash;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.crash.FlushHistory.Action;
import io.sirix.crash.FlushHistory.Step;
import io.sirix.crash.FlushHistory.Store;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.RandomDistribution;
import net.jqwik.api.Tuple;
import net.jqwik.api.statistics.Statistics;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

/**
 * TXN-314: whatever a flush writes or holds back, every revision reads as the model says. A frame
 * that a page gives back is wiped, so a read from it does not go unnoticed.
 */
@Verifies("TXN-314")
class FlushHistoryPropertyTest {

  @Provide
  static Arbitrary<Store> stores() {
    return Combinators.combine(Arbitraries.of(true, false), Arbitraries.of(VersioningType.class),
        Arbitraries.of(HashType.NONE, HashType.ROLLING), Arbitraries.of(20, 150, 1_024, Integer.MAX_VALUE))
                      .as(Store::new);
  }

  @Provide
  static Arbitrary<List<Step>> steps() {
    final Arbitrary<Action> actions = Arbitraries.frequency(Tuple.of(8, Action.IMPORT), Tuple.of(1, Action.WIDE),
        Tuple.of(4, Action.SET), Tuple.of(2, Action.SET_LONG), Tuple.of(3, Action.REWRITE), Tuple.of(3, Action.RENAME),
        Tuple.of(3, Action.ADD), Tuple.of(3, Action.REMOVE_VALUE), Tuple.of(2, Action.REMOVE_ROW),
        Tuple.of(6, Action.FLUSH), Tuple.of(3, Action.FLUSH_AND_WAIT), Tuple.of(5, Action.COMMIT),
        Tuple.of(2, Action.ROLLBACK), Tuple.of(1, Action.REOPEN));
    return Combinators.combine(actions, Arbitraries.integers().between(1, 40), Arbitraries.longs())
                      .as(Step::new)
                      .list()
                      .ofMinSize(1)
                      .ofMaxSize(40)
                      .withSizeDistribution(RandomDistribution.uniform());
  }

  @Property(tries = 100)
  // Sonar S2093: the inner statement closes the history; the outer one undoes what surrounds it.
  @SuppressWarnings("java:S2093")
  void everyRevisionReadsAsTheModelSays(@ForAll("stores") final Store store, @ForAll("steps") final List<Step> steps)
      throws IOException {
    final Path directory = Files.createTempDirectory("sirix-flush-history-");
    FrameSlotAllocator.setPoisonOnReleaseForTesting(true);
    try {
      final FlushHistory history = new FlushHistory(directory.resolve("database"), store, revision -> {
      });
      try (history) {
        history.run(steps);
      }
      history.verifyClosed();
      Statistics.label("explicit flushes").collect(Math.min(5, history.flushes()));
    } finally {
      FrameSlotAllocator.setPoisonOnReleaseForTesting(false);
      Databases.clearGlobalCaches();
      SirixFiles.recursiveRemove(directory);
    }
  }
}
