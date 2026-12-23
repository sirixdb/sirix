/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.settings.VersioningType;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.constraints.Size;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * FMT-307: over generated histories of loads, appends, flushes, commits, rollbacks and reopens, the
 * dictionary of every revision answers exactly as a set of values kept beside it.
 */
final class GlobalValueDictionaryHistoryPropertyTest {

  private static final String FIELD = "code";

  /** How one transaction ends. */
  enum End {
    COMMIT, ROLLBACK, CLOSE_AFTER_ROLLBACK
  }

  /**
   * One transaction: it appends {@code count} records whose values start at {@code first}, so
   * transactions share values, and flushes every {@code epochNodes} nodes.
   */
  record Step(int first, int count, int epochNodes, End end) {
  }

  @Provide
  Arbitrary<Step> steps() {
    return Combinators.combine(Arbitraries.integers().between(0, 400), Arbitraries.integers().between(1, 250),
        Arbitraries.of(64, 200, 1_000_000), Arbitraries.of(End.COMMIT, End.COMMIT, End.ROLLBACK, End.CLOSE_AFTER_ROLLBACK))
                      .as(Step::new);
  }

  @Property(tries = 40, shrinking = ShrinkingMode.BOUNDED)
  void everyRevisionAnswersLikeTheModel(@ForAll final VersioningType versioning,
      @ForAll("steps") final Step load, @ForAll @Size(max = 6) final List<@net.jqwik.api.From("steps") Step> steps)
      throws IOException {
    final String priorMode = DictionaryFixture.forceGlobalDictionaries();
    final Path root = Files.createTempDirectory("sirix-dictionary-history-");
    final Path database = root.resolve("db");
    try {
      DictionaryFixture.create(database, versioning);
      final Set<String> current = new HashSet<>(values(load));
      DictionaryFixture.load(database, DictionaryFixture.array(FIELD, values(load)), load.epochNodes(), FIELD);
      final List<Set<String>> model = new ArrayList<>(List.of(Set.of(), Set.copyOf(current)));
      for (final Step step : steps) {
        try (final Database<JsonResourceSession> db = Databases.openJsonDatabase(database);
            final JsonResourceSession session = db.beginResourceSession(DictionaryFixture.RESOURCE);
            final JsonNodeTrx writer =
                session.beginNodeTrx(step.epochNodes(), AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
          GlobalValueDictionaryHistoryTest.appendAll(writer, values(step));
          if (step.end() != End.COMMIT) {
            writer.rollback();
          }
          if (step.end() == End.ROLLBACK) {
            // The same transaction goes on with other values after its rollback.
            GlobalValueDictionaryHistoryTest.appendAll(writer, List.of("after-" + step.first()));
            current.add("after-" + step.first());
          } else if (step.end() == End.COMMIT) {
            current.addAll(values(step));
          }
          if (step.end() != End.CLOSE_AFTER_ROLLBACK) {
            writer.commit();
            model.add(Set.copyOf(current));
          }
        }
        Databases.clearGlobalCaches();
      }
      GlobalValueDictionaryHistoryTest.assertHistory(database, 0, model);
    } finally {
      DictionaryFixture.restoreMode(priorMode);
      Databases.removeDatabase(database);
      Files.delete(root);
    }
  }

  private static List<String> values(final Step step) {
    final List<String> values = new ArrayList<>(step.count());
    for (int value = 0; value < step.count(); value++) {
      values.add(DictionaryFixture.value("v", step.first() + value));
    }
    return values;
  }
}
