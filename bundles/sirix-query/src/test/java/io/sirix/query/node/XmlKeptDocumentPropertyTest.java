package io.sirix.query.node;

import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.settings.VersioningType;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * QRY-805 over random histories: after any sequence of commits, truncations, selections and closed
 * readers, a selection answers what a list of the revisions that exist answers.
 */
final class XmlKeptDocumentPropertyTest {
  private static final Instant FAR_FUTURE = Instant.parse("2100-01-01T00:00:00Z");
  private static final String COLLECTION = "data";

  private enum Kind {
    COMMIT, TRUNCATE, SELECT_REVISION, SELECT_INSTANT, SELECT_FUTURE, CLOSE_READER
  }

  /** {@code choice} picks the revision; {@code otherHandle} the database handle that writes. */
  private record Step(Kind kind, int choice, boolean otherHandle) {
  }

  /** One retained revision of the model. */
  private record Revision(String text, Instant committed) {
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<Kind> kinds =
        Arbitraries.frequency(Tuple.of(4, Kind.COMMIT), Tuple.of(2, Kind.TRUNCATE), Tuple.of(3, Kind.SELECT_REVISION),
            Tuple.of(3, Kind.SELECT_INSTANT), Tuple.of(1, Kind.SELECT_FUTURE), Tuple.of(1, Kind.CLOSE_READER));
    return Combinators.combine(kinds, Arbitraries.integers().between(0, 1000), Arbitraries.of(true, false))
                      .as(Step::new)
                      .list()
                      .ofMinSize(6)
                      .ofMaxSize(24);
  }

  @Property(tries = 60)
  void aSelectionAnswersFromTheHistoryThatExists(@ForAll("steps") final List<Step> steps,
      @ForAll final VersioningType versioning) throws IOException {
    final Path directory = Files.createTempDirectory("sirix-kept-document-");
    try (BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).versioningType(versioning).build()) {
      final XmlDBCollection collection = store.create(COLLECTION, new DocumentParser("<r>t0</r>"));
      final String resource = collection.getDatabase().listResources().getFirst().getFileName().toString();
      try (Database<XmlResourceSession> other = Databases.openXmlDatabase(directory.resolve(COLLECTION));
          XmlResourceSession otherSession = other.beginResourceSession(resource)) {
        new History(collection, resource, collection.getDatabase().beginResourceSession(resource), otherSession).run(
            steps);
      }
    } finally {
      Databases.removeDatabase(directory.resolve(COLLECTION));
      Files.delete(directory);
    }
  }

  /**
   * The collection next to the list of its revisions; revision {@code n} is element {@code n - 1}.
   */
  private static final class History {
    private final XmlDBCollection collection;
    private final String resource;
    private final XmlResourceSession own;
    private final XmlResourceSession other;
    private final List<Revision> revisions = new ArrayList<>();
    private final List<XmlDBNode> given = new ArrayList<>();
    private int written;

    History(final XmlDBCollection collection, final String resource, final XmlResourceSession own,
        final XmlResourceSession other) {
      this.collection = collection;
      this.resource = resource;
      this.own = own;
      this.other = other;
      remember("t0");
    }

    void run(final List<Step> steps) {
      for (final Step step : steps) {
        apply(step);
      }
      for (int revision = 1; revision <= revisions.size(); revision++) {
        checkRevision(revision);
        checkInstant(revision);
      }
      checkFuture();
    }

    private void apply(final Step step) {
      final XmlResourceSession writing = step.otherHandle()
          ? other
          : own;
      final int revision = 1 + step.choice() % revisions.size();
      switch (step.kind()) {
        case COMMIT -> {
          final String text = "t" + ++written;
          XmlKeptDocumentTest.commit(writing, text);
          remember(text);
        }
        case TRUNCATE -> {
          if (revision < revisions.size()) {
            XmlKeptDocumentTest.truncate(writing, revision, givenAbove(revision));
            revisions.subList(revision, revisions.size()).clear();
          }
        }
        case SELECT_REVISION -> checkRevision(revision);
        case SELECT_INSTANT -> checkInstant(revision);
        case SELECT_FUTURE -> checkFuture();
        case CLOSE_READER -> at(revision).getTrx().close();
      }
    }

    /** Every document of a later revision this test was given: it is their holder. */
    private XmlDBNode[] givenAbove(final int revision) {
      return given.stream()
                  .filter(document -> !document.getTrx().isClosed() && document.getTrx().getRevisionNumber() > revision)
                  .toArray(XmlDBNode[]::new);
    }

    private XmlDBNode at(final int revision) {
      return give(collection.getDocument(resource, revision));
    }

    private XmlDBNode at(final Instant instant) {
      return give(collection.getDocument(resource, instant));
    }

    private XmlDBNode give(final XmlDBNode document) {
      if (document != null) {
        given.add(document);
      }
      return document;
    }

    private void remember(final String text) {
      revisions.add(new Revision(text, own.getHistory(1).getFirst().getRevisionTimestamp()));
    }

    private void checkRevision(final int revision) {
      assertEquals(revisions.get(revision - 1).text(), textOf(at(revision)), () -> "revision " + revision);
    }

    /** At the commit of a revision, and one microsecond before it, which is its predecessor's time. */
    private void checkInstant(final int revision) {
      final Instant committed = revisions.get(revision - 1).committed();
      assertEquals(revisions.get(revision - 1).text(), textOf(at(committed)),
          () -> "at the commit of revision " + revision);
      final XmlDBNode before = at(committed.minusNanos(1_000));
      if (revision == 1) {
        assertNull(before);
      } else {
        assertEquals(revisions.get(revision - 2).text(), textOf(before), () -> "before revision " + revision);
      }
    }

    private void checkFuture() {
      assertEquals(revisions.getLast().text(), textOf(at(FAR_FUTURE)));
    }

    private static String textOf(final XmlDBNode document) {
      return XmlKeptDocumentTest.text(document);
    }
  }
}
