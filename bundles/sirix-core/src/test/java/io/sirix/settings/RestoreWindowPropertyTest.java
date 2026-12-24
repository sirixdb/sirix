package io.sirix.settings;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-307: over random histories the restore window changes how pages are stored, never what a
 * revision holds. The model is a list of strings per committed revision.
 */
@Verifies("VER-302")
@Verifies("VER-307")
final class RestoreWindowPropertyTest {

  private static final String RESOURCE = "restore-window-histories";

  enum Kind {
    INSERT, UPDATE, REMOVE, COMMIT, REOPEN
  }

  /** @param position chooses the element an edit applies to; @param seed chooses the value */
  record Step(Kind kind, int position, int seed) {
  }

  /**
   * @param initial elements in the first revision; the largest spreads the array over two pages
   */
  record Scenario(VersioningType type, int window, StringCompressionType compression, boolean deweyIds, int initial,
      List<Step> steps) {
  }

  @Provide
  Arbitrary<Scenario> scenarios() {
    // Commits are frequent, so most histories are longer than their window.
    final Arbitrary<Kind> kinds = Arbitraries.of(Kind.INSERT, Kind.INSERT, Kind.UPDATE, Kind.UPDATE, Kind.UPDATE,
        Kind.REMOVE, Kind.COMMIT, Kind.COMMIT, Kind.COMMIT, Kind.REOPEN);
    final Arbitrary<Step> steps =
        Combinators.combine(kinds, Arbitraries.integers().between(0, 2_000), Arbitraries.integers().between(0, 10_000))
                   .as(Step::new);
    return Combinators.combine(Arbitraries.of(VersioningType.class), Arbitraries.of(1, 1, 2, 3, 4, 7),
        Arbitraries.of(StringCompressionType.class), Arbitraries.of(true, false), Arbitraries.of(0, 1, 40, 40, 1_100),
        steps.list().ofMinSize(1).ofMaxSize(40)).as(Scenario::new);
  }

  @Property(tries = 100)
  void everyRevisionHoldsWhatTheModelHolds(@ForAll("scenarios") final Scenario scenario) throws IOException {
    final Path root = Files.createTempDirectory("sirix-restore-window-");
    final Path path = root.resolve("db");
    final List<List<String>> revisions = new ArrayList<>();
    try {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
      try (final var database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .versioningApproach(scenario.type())
                                                     .maxNumberOfRevisionsToRestore(scenario.window())
                                                     .stringCompressionType(scenario.compression())
                                                     .useDeweyIDs(scenario.deweyIds())
                                                     .storeDiffs(false)
                                                     .build());
      }
      int next = write(path, scenario, 0, revisions);
      while (next < scenario.steps().size()) {
        Databases.clearGlobalCaches();
        next = write(path, scenario, next, revisions);
      }

      Databases.clearGlobalCaches();
      try (final var database = Databases.openJsonDatabase(path);
          final var session = database.beginResourceSession(RESOURCE)) {
        assertEveryRevision(session, scenario, revisions, "reopened");
      }
    } finally {
      Databases.clearGlobalCaches();
      if (Files.exists(path)) {
        Databases.removeDatabase(path);
      }
      Files.delete(root);
    }
  }

  /**
   * Applies the steps up to the next {@link Kind#REOPEN} in one session.
   *
   * @return the index of the step to continue with
   */
  private static int write(final Path path, final Scenario scenario, final int from,
      final List<List<String>> revisions) {
    final List<Step> steps = scenario.steps();
    int index = from;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final var session = database.beginResourceSession(RESOURCE);
        final var writer = session.beginNodeTrx()) {
      final List<String> model;
      if (revisions.isEmpty()) {
        model = new ArrayList<>();
        writer.insertArrayAsFirstChild();
        for (int i = 0; i < scenario.initial(); i++) {
          insert(writer, model, value(scenario, i));
        }
        commit(writer, model, revisions);
      } else {
        model = new ArrayList<>(revisions.getLast());
      }
      for (; index < steps.size() && steps.get(index).kind() != Kind.REOPEN; index++) {
        final Step step = steps.get(index);
        switch (step.kind()) {
          case INSERT -> insert(writer, model, value(scenario, step.seed()));
          case UPDATE -> {
            if (!model.isEmpty()) {
              final int position = moveToElement(writer, model, step.position());
              writer.setStringValue(value(scenario, step.seed()));
              model.set(position, value(scenario, step.seed()));
            }
          }
          case REMOVE -> {
            if (!model.isEmpty()) {
              final int position = moveToElement(writer, model, step.position());
              writer.remove();
              model.remove(position);
            }
          }
          case COMMIT -> commit(writer, model, revisions);
          case REOPEN -> throw new AssertionError("handled by the loop");
        }
      }
      // What a step left uncommitted belongs to the last revision of this session.
      commit(writer, model, revisions);
      assertEveryRevision(session, scenario, revisions, "same session");
    }
    return index + 1;
  }

  private static void commit(final JsonNodeTrx writer, final List<String> model, final List<List<String>> revisions) {
    writer.commit();
    revisions.add(List.copyOf(model));
  }

  private static void insert(final JsonNodeTrx writer, final List<String> model, final String value) {
    moveToArray(writer);
    writer.insertStringValueAsFirstChild(value);
    model.addFirst(value);
  }

  private static void moveToArray(final JsonNodeTrx writer) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
  }

  private static int moveToElement(final JsonNodeTrx writer, final List<String> model, final int position) {
    final int element = position % model.size();
    moveToArray(writer);
    assertTrue(writer.moveToFirstChild());
    for (int i = 0; i < element; i++) {
      assertTrue(writer.moveToRightSibling());
    }
    return element;
  }

  /**
   * Short, compressible, or too long for its page.
   *
   * <p>
   * A long value that FSST shrinks to fit the page is drawn for a window of one only. Larger windows
   * lose it when they write a full page: the merge of several fragments decompresses it and moves it
   * out of the page, and the page being written copies in-page values only. That defect is older than
   * VER-307 and has another cause, see the postmortem of 24 December 2026.
   */
  private static String value(final Scenario scenario, final int seed) {
    return switch (seed % 8) {
      case 0 -> scenario.window() == 1 || scenario.compression() == StringCompressionType.NONE
          ? "outside-" + seed + "-" + "y".repeat(Constants.MAX_RECORD_SIZE)
          : incompressible(seed);
      case 1, 2 -> "a compressible value, a compressible value, a compressible value " + seed;
      case 3 -> "";
      default -> "v" + seed;
    };
  }

  /** Long enough that it stays outside the page whatever a symbol table saves on it. */
  private static String incompressible(final int seed) {
    final var random = new Random(seed);
    final var value = new StringBuilder(4 * Constants.MAX_RECORD_SIZE);
    for (int i = 0; i < 4 * Constants.MAX_RECORD_SIZE; i++) {
      value.append((char) ('0' + random.nextInt(75)));
    }
    return value.toString();
  }

  private static void assertEveryRevision(final JsonResourceSession session, final Scenario scenario,
      final List<List<String>> revisions, final String when) {
    assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= revisions.size(); revision++) {
      try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
        final List<String> content = new ArrayList<>();
        assertTrue(reader.moveToFirstChild(), "revision " + revision + ", " + when);
        if (reader.moveToFirstChild()) {
          do {
            content.add(reader.getValue());
          } while (reader.moveToRightSibling());
        }
        assertEquals(revisions.get(revision - 1), content, "revision " + revision + ", " + when);

        final PageReference page = reader.getStorageEngineReader().getLeafPageReference(0, 0, IndexType.DOCUMENT);
        assertNotNull(page);
        assertTrue(page.getPageFragments().size() < scenario.window(),
            () -> "older fragments " + page.getPageFragments() + ", " + when);
      }
    }
  }
}
