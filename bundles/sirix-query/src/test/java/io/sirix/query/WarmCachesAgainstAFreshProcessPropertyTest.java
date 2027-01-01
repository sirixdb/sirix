package io.sirix.query;

import io.sirix.access.Databases;
import io.sirix.query.HistoryInAProcess.Change;
import io.sirix.query.HistoryInAProcess.Document;
import io.sirix.query.HistoryInAProcess.Other;
import io.sirix.page.ForcedForms;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * TXN-404 and TXN-405 for everything a process remembers of a resource: after any history of edits,
 * reverts, truncations, rollbacks and replacements, a process whose caches are warm from every step
 * answers each question about each revision exactly as a process that has never seen the store.
 */
@Verifies("TXN-404")
final class WarmCachesAgainstAFreshProcessPropertyTest {

  /** A change in this process, or something that happens around it. */
  enum Kind {
    INSERT, REMOVE, RENAME, CREATE_INDEXES, REVERT, TRUNCATE, ROLL_BACK, REOPEN, REPLACE_RESOURCE, REPLACE_DATABASE,
    /** This process closes the store, and another one truncates it and goes on. */
    TRUNCATE_ELSEWHERE
  }

  record Step(Kind kind, int number) {
  }

  private static @Nullable Path logs;
  /** Asked once about each store, so it is a fresh process for every one of them. */
  private static @Nullable Other fresh;
  private static @Nullable Other editor;

  @BeforeContainer
  static void startProcesses() throws IOException {
    final Path directory = Files.createTempDirectory("sirix-other-processes-");
    logs = directory;
    fresh = new Other(directory.resolve("fresh.log"));
    editor = new Other(directory.resolve("editor.log"));
  }

  @AfterContainer
  static void stopProcesses() throws Exception {
    requireNonNull(fresh).close();
    requireNonNull(editor).close();
    try (Stream<Path> files = Files.list(requireNonNull(logs))) {
      for (final Path file : files.toList()) {
        Files.delete(file);
      }
    }
    Files.delete(requireNonNull(logs));
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return Combinators.combine(
        Arbitraries.frequency(Tuple.of(8, Kind.INSERT), Tuple.of(2, Kind.REMOVE), Tuple.of(4, Kind.RENAME),
            Tuple.of(2, Kind.CREATE_INDEXES), Tuple.of(3, Kind.REVERT), Tuple.of(6, Kind.TRUNCATE),
            Tuple.of(1, Kind.ROLL_BACK), Tuple.of(1, Kind.REOPEN), Tuple.of(1, Kind.REPLACE_RESOURCE),
            Tuple.of(1, Kind.REPLACE_DATABASE), Tuple.of(2, Kind.TRUNCATE_ELSEWHERE)),
        Arbitraries.integers().between(0, 999)).as(Step::new).list().ofMinSize(5).ofMaxSize(12);
  }

  /** The pages are in the form that the writer chooses, or all in rows, whose shapes a process keeps too. */
  @Property(tries = 60)
  void warmCachesAnswerAsAFreshProcess(@ForAll("steps") final List<Step> steps, @ForAll final Document document,
      @ForAll final VersioningType versioning, @ForAll final boolean rows) throws Exception {
    final ForcedForms forms = rows
        ? ForcedForms.rows()
        : null;
    try {
      compareWithAFreshProcess(steps, document, versioning);
    } finally {
      if (forms != null) {
        forms.close();
      }
    }
  }

  private static void compareWithAFreshProcess(final List<Step> steps, final Document document,
      final VersioningType versioning) throws Exception {
    final Path root = Files.createTempDirectory("sirix-warm-caches-");
    HistoryInAProcess.create(root, document, versioning, steps.size());
    HistoryInAProcess history = HistoryInAProcess.open(root, document);
    try {
      warm(history, 0);
      for (final Step step : steps) {
        final int number = step.number();
        switch (step.kind()) {
          case REOPEN, REPLACE_RESOURCE, REPLACE_DATABASE, TRUNCATE_ELSEWHERE -> {
            history.close();
            switch (step.kind()) {
              case REPLACE_RESOURCE, REPLACE_DATABASE -> {
                HistoryInAProcess.remove(root, document, step.kind() == Kind.REPLACE_DATABASE);
                HistoryInAProcess.create(root, document, versioning, number);
              }
              case TRUNCATE_ELSEWHERE -> requireNonNull(editor).truncateAndContinue(root, document, number);
              default -> {
              }
            }
            history = HistoryInAProcess.open(root, document);
          }
          default -> history.change(Change.valueOf(step.kind().name()), number);
        }
        warm(history, number);
      }
      final List<List<String>> warm = new ArrayList<>();
      for (int revision = 1; revision <= history.newestRevision(); revision++) {
        warm.add(history.answers(revision));
      }
      history.close();
      final List<List<String>> expected = requireNonNull(fresh).answers(root, document);
      assertEquals(expected.size(), warm.size(), "revisions");
      for (int revision = 1; revision <= expected.size(); revision++) {
        assertEquals(String.join("\n", expected.get(revision - 1)), String.join("\n", warm.get(revision - 1)),
            "revision " + revision);
      }
    } finally {
      history.close();
      Databases.removeDatabase(root.resolve("db"));
      Files.delete(root);
    }
  }

  /** Asks everything about the newest revision and about another one. */
  private static void warm(final HistoryInAProcess history, final int number) {
    final int newest = history.newestRevision();
    history.answers(newest);
    history.answers(1 + number % newest);
  }
}
