/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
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
 * FMT-275: random histories of {@link StoredHistory} in stores whose texts are compressed with
 * symbol tables, whose projection keeps whole values in dictionaries, or both. The vocabulary of
 * the texts changes, so that a history goes through several tables. After every step the store is
 * opened again and every revision is compared with the model: through the cursor, each index and
 * each cell of the projection. The steps are commits, rollbacks, reverts and truncations.
 *
 * <p>
 * {@code -Dsirix.history.count=N} runs N histories for each store, with
 * {@code -Dsirix.history.steps}, {@code -Dsirix.history.records} and {@code -Dsirix.history.seed}
 * (the first seed) as wanted.
 */
@Verifies("FMT-275")
final class StoredValueHistoryDifferentialTest {

  private static final int COUNT = Integer.getInteger("sirix.history.count", 1);
  private static final int STEPS = Integer.getInteger("sirix.history.steps", 9);
  private static final int RECORDS = Integer.getInteger("sirix.history.records", 14);
  private static final long SEED = Long.getLong("sirix.history.seed", 1);

  @TempDir
  Path directory;

  static Stream<Arguments> stores() {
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

  @ParameterizedTest(name = "{0}, window {1}, symbol tables {2}, dictionaries {3}")
  @MethodSource("stores")
  void everyRevisionKeepsItsSymbolTableAndItsValues(final VersioningType versioning, final int window,
      final boolean symbolTables, final boolean dictionaries) {
    Phrases.withDictionaries(dictionaries, () -> histories(versioning, window, symbolTables, dictionaries));
  }

  private void histories(final VersioningType versioning, final int window, final boolean symbolTables,
      final boolean dictionaries) {
    long compared = 0;
    long tables = 0;
    long values = 0;
    int written = 0;
    for (int i = 0; i < COUNT; i++) {
      final Plan plan = new Plan(versioning, window, SEED + i, RECORDS, 3_000, symbolTables);
      final Path location = directory.resolve("history-" + i);
      final StoredHistory history = new StoredHistory(plan, location);
      long tablesOfHistory = 0;
      long valuesOfHistory = 0;
      try {
        history.create();
        compared += StoredHistoryCheck.everyRevision(history, location, history.newestRevision(), "after the load");
        written++;
        for (int step = 1; step <= STEPS; step++) {
          Databases.clearGlobalCaches();
          final String what = history.step();
          written++;
          compared += StoredHistoryCheck.everyRevision(history, location, history.newestRevision(),
              "step " + step + ": " + what);
          final Phrases.Use use = history.valuePageUse();
          tablesOfHistory = Math.max(tablesOfHistory, use.symbolTables());
          valuesOfHistory = Math.max(valuesOfHistory, use.valueKeys());
        }
        assertEquals(symbolTables, tablesOfHistory > 0, "the store has symbol tables");
        assertEquals(dictionaries, valuesOfHistory > 0, "the store has whole values");
        tables = Math.max(tables, tablesOfHistory);
        values = Math.max(values, valuesOfHistory);
      } catch (final RuntimeException e) {
        throw new AssertionError(plan + ": the store failed", e);
      }
      Databases.clearGlobalCaches();
      Databases.removeDatabase(location);
    }
    System.out.printf(
        "%s, window %d, symbol tables %b, dictionaries %b: %d histories from seed %d, %d revisions written, up to %d"
            + " symbol tables and %d keys of values, %d answers compared%n",
        versioning, window, symbolTables, dictionaries, COUNT, SEED, written, tables, values, compared);
  }
}
