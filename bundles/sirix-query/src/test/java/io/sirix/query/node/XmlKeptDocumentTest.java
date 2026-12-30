package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.ref.WeakReference;
import java.nio.file.Path;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * QRY-805: a collection answers a selection by revision or instant with the document that exists
 * when the selection is evaluated, whatever it answered before.
 */
final class XmlKeptDocumentTest {
  private static final String COLLECTION = "data";
  private static final Instant FAR_FUTURE = Instant.parse("2100-01-01T00:00:00Z");

  @TempDir
  Path directory;

  private BasicXmlDBStore store;
  private XmlDBCollection collection;
  private XmlResourceSession session;
  private String resource;

  /** How a selection names revision 2 or a later one. */
  enum Selection {
    REVISION {
      @Override
      XmlDBNode of(final XmlDBCollection collection, final String resource, final int revision, final Instant instant) {
        return collection.getDocument(resource, revision);
      }
    },
    SINGLE_REVISION {
      @Override
      XmlDBNode of(final XmlDBCollection collection, final String resource, final int revision, final Instant instant) {
        return collection.getDocument(revision);
      }
    },
    INSTANT {
      @Override
      XmlDBNode of(final XmlDBCollection collection, final String resource, final int revision, final Instant instant) {
        return collection.getDocument(resource, instant);
      }
    },
    SINGLE_INSTANT {
      @Override
      XmlDBNode of(final XmlDBCollection collection, final String resource, final int revision, final Instant instant) {
        return collection.getDocument(instant);
      }
    };

    abstract XmlDBNode of(XmlDBCollection collection, String resource, int revision, Instant instant);
  }

  @BeforeEach
  void openStore() {
    store = BasicXmlDBStore.newBuilder().location(directory).build();
    collection = store.create(COLLECTION, new DocumentParser("<r>first</r>"));
    resource = collection.getDatabase().listResources().getFirst().getFileName().toString();
    session = collection.getDatabase().beginResourceSession(resource);
  }

  @AfterEach
  void closeStore() {
    store.close();
  }

  @ParameterizedTest
  @EnumSource(Selection.class)
  @Verifies("QRY-805")
  void aSelectionAfterATruncationAnswersTheRevisionThatReusesTheNumber(final Selection selection) {
    commit(session, "removed");
    final XmlDBNode removed = selection.of(collection, resource, 2, FAR_FUTURE);
    assertEquals("removed", text(removed));

    truncate(session, 1, removed);
    commit(session, "second");

    assertEquals("second", text(selection.of(collection, resource, 2, FAR_FUTURE)));
  }

  /** The collection learns of a truncation it had no part in. */
  @Test
  @Verifies("QRY-805")
  void aTruncationThroughAnotherDatabaseHandleCounts() {
    commit(session, "removed");
    final XmlDBNode removed = collection.getDocument(resource, 2);
    assertEquals("removed", text(removed));

    try (Database<XmlResourceSession> other = Databases.openXmlDatabase(directory.resolve(COLLECTION));
        XmlResourceSession otherSession = other.beginResourceSession(resource)) {
      truncate(otherSession, 1, removed);
      commit(otherSession, "second");
    }

    assertEquals("second", text(collection.getDocument(resource, 2)));
  }

  /** Without a new commit, an instant falls back to the revision the truncation kept. */
  @Test
  @Verifies("QRY-805")
  void anInstantAfterATruncationSelectsTheRetainedHead() {
    commit(session, "removed");
    final XmlDBNode removed = collection.getDocument(resource, FAR_FUTURE);
    assertEquals("removed", text(removed));

    truncate(session, 1, removed);

    assertEquals("first", text(collection.getDocument(resource, FAR_FUTURE)));
  }

  /** No truncation is needed for an instant after the head to change its revision. */
  @Test
  @Verifies("QRY-805")
  void anInstantAfterTheHeadFollowsLaterCommits() {
    assertEquals("first", text(collection.getDocument(resource, FAR_FUTURE)));
    commit(session, "second");
    assertEquals("second", text(collection.getDocument(resource, FAR_FUTURE)));
  }

  @Test
  @Verifies("QRY-805")
  void anInstantBeforeTheFirstCommitHoldsNoDocument() {
    assertNull(collection.getDocument(resource, Instant.EPOCH));
    commit(session, "second");
    assertNull(collection.getDocument(resource, Instant.EPOCH));
  }

  @ParameterizedTest
  @EnumSource(Selection.class)
  @Verifies("QRY-805")
  void aDocumentWhoseReaderIsClosedIsNotAnswered(final Selection selection) {
    commit(session, "second");
    selection.of(collection, resource, 2, FAR_FUTURE).getTrx().close();
    assertEquals("second", text(selection.of(collection, resource, 2, FAR_FUTURE)));
  }

  @ParameterizedTest
  @EnumSource(Selection.class)
  @Verifies("QRY-805")
  void aKeptDocumentIsAnsweredAgain(final Selection selection) {
    commit(session, "second");
    final XmlDBNode document = selection.of(collection, resource, 2, FAR_FUTURE);
    commit(session, "third");
    assertSame(document, collection.getDocument(resource, 2));
    assertSame(document, collection.getDocument(resource, document.getTrx().getRevisionTimestamp()));
  }

  /** A caller goes on reading a retained revision through the document it was given. */
  @Test
  @Verifies("QRY-805")
  void aRetainedDocumentStaysReadableWhenItIsReplaced() {
    final XmlDBNode first = collection.getDocument(resource, 1);
    commit(session, "removed");
    truncate(session, 1, first);

    final XmlDBNode again = collection.getDocument(resource, 1);

    assertEquals("first", text(again));
    assertFalse(first.getTrx().isClosed());
    assertEquals("first", text(first));
    assertSame(again, collection.getDocument(resource, 1));
  }

  /** Only the collection could still hold the document, so the collector takes it once it lets go. */
  @Test
  @Verifies("QRY-805")
  void aReleasedResourceLeavesNoDocumentBehind() throws InterruptedException {
    final WeakReference<XmlDBNode> document = new WeakReference<>(collection.getDocument(resource, 1));

    collection.releaseResourceSession(resource);

    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (document.get() != null && System.nanoTime() < deadline) {
      System.gc();
      Thread.sleep(25);
    }
    assertNull(document.get());
    assertEquals("first", text(collection.getDocument(resource, 1)));
  }

  @Test
  @Verifies("QRY-805")
  void queriesFollowTheHistoryThatExists() {
    final String byRevision = "xn:doc('data','" + resource + "',2)/r/text()";
    final String byInstant = "xn:open('data','" + resource + "',xs:dateTime('2100-01-01T00:00:00Z'))/r/text()";
    commit(session, "removed");
    try (SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      assertEquals("removed", answer(chain, context, byRevision));
      assertEquals("removed", answer(chain, context, byInstant));

      truncate(session, 1, collection.getDocument(resource, 2));
      commit(session, "second");

      assertEquals("second", answer(chain, context, byRevision));
      assertEquals("second", answer(chain, context, byInstant));
    }
  }

  static void commit(final XmlResourceSession session, final String text) {
    try (XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      writer.setValue(text);
      writer.commit();
    }
  }

  /**
   * Truncate while {@code open} is being read. TXN-404 has a truncation refused that would remove the
   * revision of an open reader, so after a refusal its holder lets go and the call is repeated.
   */
  static void truncate(final XmlResourceSession session, final int revision, final XmlDBNode... open) {
    try (XmlNodeTrx writer = session.beginNodeTrx()) {
      try {
        writer.truncateTo(revision);
      } catch (final RuntimeException refusal) {
        for (final XmlDBNode document : open) {
          // A kept document may have been given out more than once.
          if (!document.getTrx().isClosed()) {
            document.getTrx().close();
          }
        }
        writer.truncateTo(revision);
      }
    }
    assertEquals(revision, session.getMostRecentRevisionNumber());
  }

  static String text(final XmlDBNode document) {
    return document.getFirstChild().getFirstChild().getValue().stringValue();
  }

  private static String answer(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final StringWriter result = new StringWriter();
    try (PrintWriter writer = new PrintWriter(result)) {
      new Query(chain, query).serialize(context, writer);
    }
    return result.toString();
  }
}
