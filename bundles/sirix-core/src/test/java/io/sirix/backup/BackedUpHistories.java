package io.sirix.backup;

import io.sirix.access.Databases;
import io.sirix.durability.ModelledHistory;
import io.sirix.durability.Phrases;
import io.sirix.durability.StoredHistory;
import io.sirix.durability.StoredHistory.Plan;
import io.sirix.durability.StoredXmlHistory;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One database whose resources are random histories with a model of every revision beside them.
 *
 * <p>
 * A JSON resource has an index of every kind, a projection, a change log, vectors and temporal
 * aggregates in its hidden derived resource; an XML resource has every index of XML. One of the
 * resources keeps symbol tables (JSON) and dictionaries of whole values below its value page.
 */
final class BackedUpHistories {

  private final Path location;
  private final Map<String, ModelledHistory> histories;
  /** How many truncations below a pinned revision were refused. */
  private int refusedTruncations;

  private BackedUpHistories(final Path location, final Map<String, ModelledHistory> histories) {
    this.location = location;
    this.histories = histories;
  }

  /** Makes a database at {@code location} with {@code steps} random steps in each resource. */
  static BackedUpHistories create(final BackupTestStore.Model model, final VersioningType versioning, final long seed,
      final Path location, final int steps) {
    final boolean json = model == BackupTestStore.Model.JSON;
    final Map<String, ModelledHistory> histories = new LinkedHashMap<>();
    // The first resource has values beneath its value page, the second has none.
    final Plan values = new Plan(versioning, 3, seed, 12, 3_000, json);
    final Plan plain = new Plan(versioning, 2, seed + 1, 9, 70_000, false);
    histories.put("values", json
        ? new StoredHistory(values, location, "values")
        : new StoredXmlHistory(values, true, location, "values"));
    histories.put("plain", json
        ? new StoredHistory(plain, location, "plain")
        : new StoredXmlHistory(plain, false, location, "plain"));
    final BackedUpHistories store = new BackedUpHistories(location, histories);
    Phrases.withDictionaries(true, () -> {
      histories.values().forEach(ModelledHistory::create);
      for (int step = 0; step < steps; step++) {
        store.step();
      }
    });
    final Phrases.Use use = histories.get("values").valuePageUse();
    assertTrue(use.valueKeys() > 0, "the store has whole values beneath its value page");
    assertEquals(json, use.symbolTables() > 0, "a JSON store has symbol tables beneath its value page");
    return store;
  }

  Path location() {
    return location;
  }

  /** One more step in every resource; a truncation below a pin is refused and changes nothing. */
  void step() {
    for (final ModelledHistory history : histories.values()) {
      try {
        history.step();
      } catch (final SirixRevisionInUseException refused) {
        refusedTruncations++;
      }
    }
  }

  int refusedTruncations() {
    return refusedTruncations;
  }

  Map<String, Integer> heads() {
    final Map<String, Integer> heads = new TreeMap<>();
    histories.forEach((name, history) -> heads.put(name, history.newestRevision()));
    return heads;
  }

  /** Compares every revision of every resource with its model, with empty caches. */
  long everyRevision(final String what, final boolean recovered) {
    long compared = 0;
    for (final Map.Entry<String, ModelledHistory> resource : histories.entrySet()) {
      final ModelledHistory history = resource.getValue();
      compared += history.everyRevision(location, history.newestRevision(), what + ", resource " + resource.getKey(),
          recovered);
    }
    return compared;
  }

  /** The same histories up to {@code heads}, in a copy of the database at {@code copy}. */
  BackedUpHistories copiedTo(final Path copy, final Map<String, Integer> heads) {
    final Map<String, ModelledHistory> copies = new LinkedHashMap<>();
    histories.forEach((name, history) -> copies.put(name, history.continuedAt(copy, heads.get(name))));
    return new BackedUpHistories(copy, copies);
  }

  /** Another process reverted {@code resource} to {@code revision} and committed that. */
  void revertedElsewhere(final String resource, final int revision) {
    histories.get(resource).revertedElsewhere(revision);
  }

  /** Opens {@code resource} after a crash and says its newest revision. */
  int recoveredRevision(final String resource) {
    Databases.clearGlobalCaches();
    return histories.get(resource).recoveredRevision(location);
  }
}
