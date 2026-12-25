package io.sirix.property;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-404 over generated histories of commits, truncations and reads: whatever a process has read
 * before, a revision answers with the names, the values and the paths of the history that exists
 * now. The model is the plain list of what each revision holds. Every read warms the process's
 * caches for the reads after the next truncation.
 */
@Verifies("TXN-404")
final class TruncatedHistoryReadPropertyTest {

  private static final String RESOURCE = "resource";

  enum Model {
    JSON, XML
  }

  enum Kind {
    COMMIT, TRUNCATE, READ, REOPEN
  }

  /** One step; {@code choice} selects the revision a step refers to. */
  record Step(Kind kind, int choice) {
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<Kind> kinds = Arbitraries.frequency(Tuple.of(4, Kind.COMMIT), Tuple.of(2, Kind.TRUNCATE),
        Tuple.of(3, Kind.READ), Tuple.of(1, Kind.REOPEN));
    return Combinators.combine(kinds, Arbitraries.integers().between(0, 1000))
                      .as(Step::new)
                      .list()
                      .ofMinSize(6)
                      .ofMaxSize(20);
  }

  /** A versioning type with its restore window. */
  record Versioning(VersioningType type, int window) {
  }

  /**
   * Windows 1, 3 and 8. INCREMENTAL and SLIDING_SNAPSHOT start at 2: with a window of 1 their first
   * commit already fails an assertion of {@code VersioningType.combineRecordPages}, truncated or not.
   */
  @Provide
  Arbitrary<Versioning> versionings() {
    return Combinators.combine(Arbitraries.of(VersioningType.class), Arbitraries.of(1, 3, 8))
                      .as((type, window) -> new Versioning(type,
                          type == VersioningType.INCREMENTAL || type == VersioningType.SLIDING_SNAPSHOT
                              ? Math.max(2, window)
                              : window));
  }

  @Property(tries = 80)
  void everyRevisionAnswersFromTheHistoryThatExists(@ForAll("steps") final List<Step> steps, @ForAll final Model model,
      @ForAll("versionings") final Versioning versioning) throws Exception {
    final Path root = Files.createTempDirectory("sirix-truncated-history-");
    final Path path = root.resolve("db");
    try {
      new History(path, model, versioning).run(steps);
    } finally {
      Databases.removeDatabase(path);
      Files.delete(root);
    }
  }

  /** A resource next to the model of it. */
  private static final class History {
    private final Path path;
    private final Model model;
    /** The names below the root in document order, by revision; revision 0 is empty. */
    private final List<List<String>> revisions = new ArrayList<>(List.of(List.of()));
    private int written;

    History(final Path path, final Model model, final Versioning versioning) {
      this.path = path;
      this.model = model;
      final DatabaseConfiguration configuration = new DatabaseConfiguration(path);
      assertTrue(model == Model.JSON
          ? Databases.createJsonDatabase(configuration)
          : Databases.createXmlDatabase(configuration));
      try (Database<? extends ResourceSession<?, ?>> database = open()) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .versioningApproach(versioning.type())
                                                     .maxNumberOfRevisionsToRestore(versioning.window())
                                                     .buildPathSummary(true)
                                                     .build());
      }
    }

    private Database<? extends ResourceSession<?, ?>> open() {
      return model == Model.JSON
          ? Databases.openJsonDatabase(path)
          : Databases.openXmlDatabase(path);
    }

    void run(final List<Step> steps) {
      int next = 0;
      while (next < steps.size()) {
        try (Database<? extends ResourceSession<?, ?>> database = open();
            ResourceSession<?, ?> session = database.beginResourceSession(RESOURCE)) {
          while (next < steps.size() && steps.get(next).kind() != Kind.REOPEN) {
            apply(steps.get(next++), session);
          }
          next++;
          for (int revision = 1; revision < revisions.size(); revision++) {
            check(session, revision);
          }
        }
      }
    }

    private void apply(final Step step, final ResourceSession<?, ?> session) {
      final int revision = step.choice() % revisions.size();
      switch (step.kind()) {
        case COMMIT -> commit(session);
        case TRUNCATE -> {
          try (NodeTrx writer = session.beginNodeTrx()) {
            writer.truncateTo(revision);
          }
          revisions.subList(revision + 1, revisions.size()).clear();
        }
        case READ -> check(session, revision);
        case REOPEN -> throw new IllegalArgumentException("handled by the caller");
      }
      assertEquals(revisions.size() - 1, session.getMostRecentRevisionNumber());
    }

    private void commit(final ResourceSession<?, ?> session) {
      final String name = "n" + written++;
      try (NodeTrx writer = session.beginNodeTrx()) {
        final NodeCursor cursor = (NodeCursor) writer;
        cursor.moveToDocumentRoot();
        final boolean hasRoot = cursor.moveToFirstChild();
        if (writer instanceof JsonNodeTrx json) {
          if (!hasRoot) {
            json.insertObjectAsFirstChild();
          }
          json.insertObjectRecordAsFirstChild(name, new NumberValue(written));
        } else {
          final XmlNodeTrx xml = (XmlNodeTrx) writer;
          if (!hasRoot) {
            xml.insertElementAsFirstChild(new QNm("root"));
          }
          xml.insertElementAsFirstChild(new QNm(name));
        }
        writer.commit();
      }
      final List<String> names = new ArrayList<>(List.of(name));
      names.addAll(revisions.getLast());
      revisions.add(names);
    }

    private void check(final ResourceSession<?, ?> session, final int revision) {
      final List<String> expected = revisions.get(revision);
      try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        reader.moveTo(0);
        assertEquals(expected, names((NodeCursor) reader, reader::getName), () -> "names of revision " + revision);
      }
      try (PathSummaryReader summary = session.openPathSummary(revision)) {
        final Set<String> paths = new TreeSet<>(names(summary, summary::getName));
        assertEquals(new TreeSet<>(expected), paths, () -> "paths of revision " + revision);
      }
    }

    private static List<String> names(final NodeCursor cursor, final Supplier<QNm> nameOf) {
      final List<String> names = new ArrayList<>();
      for (final DescendantAxis axis = new DescendantAxis(cursor); axis.hasNext();) {
        axis.nextLong();
        final QNm name = nameOf.get();
        if (name != null && !"root".equals(name.getLocalName()) && !isStructural(name)) {
          names.add(name.getLocalName());
        }
      }
      return names;
    }

    /** JSON gives its unnamed containers a synthetic name. */
    private static boolean isStructural(final QNm name) {
      return name.getLocalName().startsWith("__");
    }
  }
}
