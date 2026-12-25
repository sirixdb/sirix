package io.sirix.settings;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.brackit.query.atomic.QNm;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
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
    INSERT, UPDATE, REMOVE, COMMIT, ROLLBACK, REVERT, TRUNCATE, REOPEN
  }

  /**
   * @param position chooses the element an edit applies to, or the revision to go back to
   * @param seed chooses the value
   */
  record Step(Kind kind, int position, int seed) {
  }

  /**
   * @param initial elements in the first revision; the largest spreads them over two pages
   */
  record Scenario(boolean xml, VersioningType type, int window, StringCompressionType compression, boolean deweyIds,
      int initial, List<Step> steps) {
  }

  @Provide
  Arbitrary<Scenario> scenarios() {
    // Commits are frequent, so most histories are longer than their window.
    final Arbitrary<Kind> kinds = Arbitraries.of(Kind.INSERT, Kind.INSERT, Kind.UPDATE, Kind.UPDATE, Kind.UPDATE,
        Kind.REMOVE, Kind.COMMIT, Kind.COMMIT, Kind.COMMIT, Kind.ROLLBACK, Kind.REVERT, Kind.TRUNCATE, Kind.REOPEN);
    final Arbitrary<Step> steps =
        Combinators.combine(kinds, Arbitraries.integers().between(0, 2_000), Arbitraries.integers().between(0, 10_000))
                   .as(Step::new);
    return Combinators.combine(Arbitraries.of(true, false), Arbitraries.of(VersioningType.class),
        Arbitraries.of(1, 1, 2, 3, 4, 8), Arbitraries.of(StringCompressionType.class), Arbitraries.of(true, false),
        Arbitraries.of(0, 1, 40, 40, 1_100), steps.list().ofMinSize(1).ofMaxSize(40)).as(Scenario::new);
  }

  @Property(tries = 200)
  void everyRevisionHoldsWhatTheModelHolds(@ForAll("scenarios") final Scenario scenario) throws IOException {
    if (scenario.xml()) {
      run(scenario, XML);
    } else {
      run(scenario, JSON);
    }
  }

  private static <S extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void run(
      final Scenario scenario, final Format<S, R, W> format) throws IOException {
    final Path root = Files.createTempDirectory("sirix-restore-window-");
    final Path path = root.resolve("db");
    final List<List<String>> revisions = new ArrayList<>();
    try {
      format.create(path);
      try (final var database = format.open(path)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .versioningApproach(scenario.type())
                                                     .maxNumberOfRevisionsToRestore(scenario.window())
                                                     .stringCompressionType(scenario.compression())
                                                     .useDeweyIDs(scenario.deweyIds())
                                                     .storeDiffs(false)
                                                     .build());
      }
      int next = 0;
      do {
        Databases.clearGlobalCaches();
        next = write(path, scenario, format, next, revisions);
      } while (next < scenario.steps().size());

      Databases.clearGlobalCaches();
      try (final var database = format.open(path); final var session = database.beginResourceSession(RESOURCE)) {
        assertEveryRevision(session, scenario, format, revisions, "reopened");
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
   * Applies the steps up to the next {@link Kind#REOPEN} in one session. A {@link Kind#TRUNCATE} ends
   * the write transaction but not the session, so the revisions written next reuse the numbers and
   * the file space of the removed ones while the caches are warm.
   *
   * @return the index of the step to continue with
   */
  private static <S extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> int write(
      final Path path, final Scenario scenario, final Format<S, R, W> format, final int from,
      final List<List<String>> revisions) {
    final List<Step> steps = scenario.steps();
    int index = from;
    try (final var database = format.open(path); final var session = database.beginResourceSession(RESOURCE)) {
      boolean truncated;
      do {
        truncated = false;
        try (final W writer = session.beginNodeTrx()) {
          final List<String> model;
          if (revisions.isEmpty()) {
            model = new ArrayList<>();
            format.insertRoot(writer);
            for (int i = 0; i < scenario.initial(); i++) {
              insert(writer, format, model, value(scenario, i));
            }
            commit(writer, model, revisions);
          } else {
            model = new ArrayList<>(revisions.getLast());
          }
          for (; !truncated && index < steps.size() && steps.get(index).kind() != Kind.REOPEN; index++) {
            truncated = apply(writer, scenario, format, steps.get(index), model, revisions);
          }
          if (!truncated) {
            // What a step left uncommitted belongs to the last revision of this session.
            commit(writer, model, revisions);
          }
        }
        assertEveryRevision(session, scenario, format, revisions, "same session");
      } while (truncated);
    }
    return index + 1;
  }

  /** @return whether the step truncated the history, which ends the write transaction */
  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> boolean apply(final W writer,
      final Scenario scenario, final Format<?, R, W> format, final Step step, final List<String> model,
      final List<List<String>> revisions) {
    switch (step.kind()) {
      case INSERT -> insert(writer, format, model, value(scenario, step.seed()));
      case UPDATE -> {
        if (!model.isEmpty()) {
          final int position = moveToElement(writer, model, step.position());
          format.setValue(writer, value(scenario, step.seed()));
          model.set(position, value(scenario, step.seed()));
        }
      }
      case REMOVE -> {
        if (!model.isEmpty()) {
          final int position = moveToElement(writer, model, step.position());
          format.remove(writer);
          model.remove(position);
        }
      }
      case COMMIT -> commit(writer, model, revisions);
      case ROLLBACK -> {
        writer.rollback();
        model.clear();
        model.addAll(revisions.getLast());
      }
      case REVERT -> {
        final int revision = 1 + step.position() % revisions.size();
        writer.revertTo(revision);
        model.clear();
        model.addAll(revisions.get(revision - 1));
      }
      case TRUNCATE -> {
        if (revisions.size() > 1) {
          final int revision = 1 + step.position() % (revisions.size() - 1);
          writer.rollback();
          writer.truncateTo(revision);
          revisions.subList(revision, revisions.size()).clear();
          return true;
        }
      }
      case REOPEN -> throw new AssertionError("handled by the loop");
    }
    return false;
  }

  private static void commit(final NodeTrx writer, final List<String> model, final List<List<String>> revisions) {
    writer.commit();
    revisions.add(List.copyOf(model));
  }

  private static <W extends NodeTrx & NodeCursor> void insert(final W writer, final Format<?, ?, W> format,
      final List<String> model, final String value) {
    moveToRoot(writer);
    format.insertElement(writer, value);
    model.addFirst(value);
  }

  private static void moveToRoot(final NodeCursor writer) {
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild());
  }

  private static int moveToElement(final NodeCursor writer, final List<String> model, final int position) {
    final int element = position % model.size();
    moveToRoot(writer);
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

  private static <S extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void assertEveryRevision(
      final S session, final Scenario scenario, final Format<S, R, W> format, final List<List<String>> revisions,
      final String when) {
    assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
    for (int revision = 1; revision <= revisions.size(); revision++) {
      try (final R reader = session.beginNodeReadOnlyTrx(revision)) {
        final List<String> content = new ArrayList<>();
        assertTrue(reader.moveToFirstChild(), "revision " + revision + ", " + when);
        if (reader.moveToFirstChild()) {
          do {
            content.add(format.value(reader));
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

  private static final Format<JsonResourceSession, JsonNodeReadOnlyTrx, JsonNodeTrx> JSON = new JsonFormat();

  private static final Format<XmlResourceSession, XmlNodeReadOnlyTrx, XmlNodeTrx> XML = new XmlFormat();

  /** A flat document: a root and its elements, each of them one string. */
  private interface Format<S extends ResourceSession<R, W>, R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> {
    void create(Path path);

    Database<S> open(Path path);

    void insertRoot(W writer);

    /** Inserts a first element; the cursor is at the root. */
    void insertElement(W writer, String value);

    /** Sets the string of the element the cursor is at. */
    void setValue(W writer, String value);

    /** Removes the element the cursor is at. */
    void remove(W writer);

    /** The string of the element the cursor is at. The cursor stays there. */
    String value(R reader);
  }

  /** An array of strings. */
  private static final class JsonFormat implements Format<JsonResourceSession, JsonNodeReadOnlyTrx, JsonNodeTrx> {
    @Override
    public void create(final Path path) {
      Databases.createJsonDatabase(new DatabaseConfiguration(path));
    }

    @Override
    public Database<JsonResourceSession> open(final Path path) {
      return Databases.openJsonDatabase(path);
    }

    @Override
    public void insertRoot(final JsonNodeTrx writer) {
      writer.insertArrayAsFirstChild();
    }

    @Override
    public void insertElement(final JsonNodeTrx writer, final String value) {
      writer.insertStringValueAsFirstChild(value);
    }

    @Override
    public void setValue(final JsonNodeTrx writer, final String value) {
      writer.setStringValue(value);
    }

    @Override
    public void remove(final JsonNodeTrx writer) {
      writer.remove();
    }

    @Override
    public String value(final JsonNodeReadOnlyTrx reader) {
      return reader.getValue();
    }
  }

  /** Elements with one text each; the empty string is an element without a text. */
  private static final class XmlFormat implements Format<XmlResourceSession, XmlNodeReadOnlyTrx, XmlNodeTrx> {
    @Override
    public void create(final Path path) {
      Databases.createXmlDatabase(new DatabaseConfiguration(path));
    }

    @Override
    public Database<XmlResourceSession> open(final Path path) {
      return Databases.openXmlDatabase(path);
    }

    @Override
    public void insertRoot(final XmlNodeTrx writer) {
      writer.insertElementAsFirstChild(new QNm("root"));
    }

    @Override
    public void insertElement(final XmlNodeTrx writer, final String value) {
      writer.insertElementAsFirstChild(new QNm("element"));
      if (!value.isEmpty()) {
        writer.insertTextAsFirstChild(value);
      }
    }

    @Override
    public void setValue(final XmlNodeTrx writer, final String value) {
      final boolean hasText = writer.moveToFirstChild();
      if (hasText && value.isEmpty()) {
        writer.remove();
      } else if (hasText) {
        writer.setValue(value);
      } else if (!value.isEmpty()) {
        writer.insertTextAsFirstChild(value);
      }
    }

    @Override
    public void remove(final XmlNodeTrx writer) {
      writer.remove();
    }

    @Override
    public String value(final XmlNodeReadOnlyTrx reader) {
      if (!reader.moveToFirstChild()) {
        return "";
      }
      final String value = reader.getValue();
      assertTrue(reader.moveToParent());
      return value;
    }
  }
}
