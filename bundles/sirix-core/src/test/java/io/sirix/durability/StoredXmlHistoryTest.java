package io.sirix.durability;

import io.sirix.access.Databases;
import io.sirix.durability.StoredHistory.Plan;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The counterpart of {@link StoredHistoryDifferentialTest} for XML: a random
 * {@link StoredXmlHistory}, read back completely from every revision after every commit, through
 * the cursor and the NAME, PATH and CAS indexes, and in some stores through a projection as well.
 */
final class StoredXmlHistoryTest {

  private static final int COUNT = Integer.getInteger("sirix.history.count", 1);
  private static final int STEPS = Integer.getInteger("sirix.history.steps", 9);
  private static final int RECORDS = Integer.getInteger("sirix.history.records", 40);
  private static final long SEED = Long.getLong("sirix.history.seed", 1);

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3, 8}) {
        stores.add(Arguments.of(versioning, window));
      }
    }
    return stores.stream();
  }

  static Stream<Arguments> storesWithAProjection() {
    final List<Arguments> stores = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      stores.add(Arguments.of(versioning, 3, true, true));
      stores.add(Arguments.of(versioning, 2, true, false));
      stores.add(Arguments.of(versioning, 8, false, true));
    }
    return stores.stream();
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "{0}, window {1}")
  @MethodSource("stores")
  @Verifies("VER-101")
  @Verifies("VER-301")
  @Verifies("VER-307")
  @Verifies("TXN-204")
  void everyRevisionIsWholeAfterEveryCommit(final VersioningType versioning, final int window) {
    histories(versioning, window, false, false);
  }

  /**
   * The projection keeps whole values in dictionaries, and the store asks for symbol tables or does
   * not.
   */
  @ParameterizedTest(name = "{0}, window {1}, symbol tables {2}, dictionaries {3}")
  @MethodSource("storesWithAProjection")
  @Verifies("FMT-275")
  void everyRevisionKeepsItsValues(final VersioningType versioning, final int window, final boolean symbolTables,
      final boolean dictionaries) {
    Phrases.withDictionaries(dictionaries, () -> histories(versioning, window, symbolTables, dictionaries));
  }

  private void histories(final VersioningType versioning, final int window, final boolean symbolTables,
      final boolean dictionaries) {
    long compared = 0;
    long values = 0;
    int written = 0;
    for (int i = 0; i < COUNT; i++) {
      final Path store = directory.resolve("history-" + i);
      final Plan plan = new Plan(versioning, window, SEED + i, RECORDS, i % 4 == 3
          ? 70_000
          : 3_000, symbolTables);
      final StoredXmlHistory history = new StoredXmlHistory(plan, dictionaries, store);
      long valuesOfHistory = 0;
      try {
        history.create();
        written++;
        compared += history.everyRevision(store, history.newestRevision(), "after the load", false);
        for (int step = 1; step <= STEPS; step++) {
          Databases.clearGlobalCaches();
          final String what = "step " + step + ": " + history.step();
          written++;
          compared += history.everyRevision(store, history.newestRevision(), what, false);
          final Phrases.Use use = history.valuePageUse();
          valuesOfHistory = Math.max(valuesOfHistory, use.valueKeys());
          // Only the strings of JSON are compressed with symbol tables.
          assertEquals(0, use.symbolTables(), "symbol tables of an XML store");
        }
      } catch (final RuntimeException e) {
        throw new AssertionError(plan + ": the store failed", e);
      }
      assertEquals(dictionaries, valuesOfHistory > 0, "the store has whole values");
      values = Math.max(values, valuesOfHistory);
      Databases.clearGlobalCaches();
      Databases.removeDatabase(store);
    }
    System.out.printf(
        "XML, %s, window %d, symbol tables asked for %b, dictionaries %b: %d histories from seed %d, %d revisions"
            + " written, up to %d keys of values, %d answers compared%n",
        versioning, window, symbolTables, dictionaries, COUNT, SEED, written, values, compared);
  }
}
