package io.sirix.access.trx.node;

import com.google.gson.stream.JsonReader;
import io.brackit.query.atomic.QNm;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.PreCommitHook;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.index.IndexType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Where the cursor of a write transaction stands after the transaction was put back on a retained
 * revision. Every history starts with an empty container in revision 1 and one node in it in
 * revision 2.
 */
@Verifies("TXN-401")
@DisplayName("TXN-401: the cursor after a rollback")
final class RollbackCursorConformanceTest {

  private static final Duration LIMIT = Duration.ofSeconds(30);
  private static final long DOCUMENT_NODE = 0L;
  private static final long CONTAINER = 1L;
  private static final int HARMLESS_LIMIT = 1_000_000;

  /** A way back to revision 2, or to the revision it says, from a cursor on a node made later. */
  private enum Way {
    ROLLBACK {
      @Override
      void run(final NodeTrx writer) {
        FaultedStore.insert(writer, 2);
        writer.rollback();
      }
    },

    ROLLBACK_AFTER_A_FAILED_COMMIT_WITH_A_MESSAGE {
      @Override
      void run(final NodeTrx writer) {
        final Veto veto = new Veto();
        writer.addPreCommitHook(veto);
        FaultedStore.insert(writer, 2);
        assertThrows(VetoException.class, () -> writer.commit("a message"));
        veto.ends = true;
        writer.rollback();
      }
    },

    ROLLBACK_AFTER_A_FAILED_AUTOMATIC_COMMIT_BY_COUNT {
      @Override
      NodeTrx begin(final ResourceSession<?, ?> session) {
        return session.beginNodeTrx(4);
      }

      @Override
      void run(final NodeTrx writer) {
        final Veto veto = new Veto();
        writer.addPreCommitHook(veto);
        FaultedStore.insert(writer, 2);
        assertThrows(VetoException.class, () -> {
          for (int i = 0; i < 20; i++) {
            insertBeside(writer);
          }
        });
        assertTrue(writer.getNodeKey() > CONTAINER + 1, "the cursor is on a node of the lost revision");
        veto.ends = true;
        writer.rollback();
      }
    },

    ROLLBACK_AFTER_A_FAILED_AUTOMATIC_COMMIT_BY_TIME {
      @Override
      NodeTrx begin(final ResourceSession<?, ?> session) {
        return session.beginNodeTrx(200, TimeUnit.MILLISECONDS);
      }

      @Override
      void run(final NodeTrx writer) throws InterruptedException {
        final Veto veto = new Veto();
        writer.addPreCommitHook(veto);
        FaultedStore.insert(writer, 2);
        assertTrue(veto.asked.await(30, TimeUnit.SECONDS));
        writer.rollback();
        veto.ends = true;
      }
    },

    ROLLBACK_OF_A_FAILED_BULK_LOAD {
      @Override
      void run(final NodeTrx writer) {
        writer.moveTo(CONTAINER);
        assertThrows(RuntimeException.class, () -> load(writer, InsertPosition.AS_FIRST_CHILD, "[1,[2,", "<a><b><c/>"));
        insertedLast(writer);
        writer.rollback();
      }
    },

    ROLLBACK_AFTER_A_TRUNCATION {
      @Override
      void run(final NodeTrx writer) {
        FaultedStore.insert(writer, 2);
        writer.commit();
        writer.truncateTo(2);
        writer.rollback();
      }
    },

    ROLLBACK_AFTER_A_TRUNCATION_WITH_UNCOMMITTED_CHANGES {
      @Override
      void run(final NodeTrx writer) {
        FaultedStore.insert(writer, 2);
        writer.commit();
        FaultedStore.insert(writer, 3);
        writer.truncateTo(2);
        writer.rollback();
      }
    },

    ROLLBACK_AFTER_A_TRUNCATION_TO_THE_LAST_REVISION {
      @Override
      void run(final NodeTrx writer) {
        FaultedStore.insert(writer, 2);
        writer.truncateTo(2);
        writer.rollback();
      }
    },

    ROLLBACK_AFTER_A_TRUNCATION_BY_THE_ENGINE {
      @Override
      void run(final NodeTrx writer) {
        FaultedStore.insert(writer, 2);
        writer.commit();
        writer.getStorageEngineWriter().truncateTo(2);
        writer.rollback();
      }
    },

    REVERT {
      @Override
      void run(final NodeTrx writer) {
        FaultedStore.insert(writer, 2);
        writer.commit();
        writer.revertTo(2);
      }

      @Override
      int lastRevision() {
        return 3;
      }
    };

    NodeTrx begin(final ResourceSession<?, ?> session) {
      return session.beginNodeTrx();
    }

    abstract void run(NodeTrx writer) throws InterruptedException;

    int lastRevision() {
      return 2;
    }
  }

  private static final class VetoException extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  /** Lets every commit fail until it ends. */
  private static final class Veto implements PreCommitHook {
    private final CountDownLatch asked = new CountDownLatch(1);
    private volatile boolean ends;

    @Override
    public void preCommit(final NodeReadOnlyTrx rtx) {
      if (!ends) {
        asked.countDown();
        throw new VetoException();
      }
    }
  }

  @TempDir
  Path directory;

  static Stream<Arguments> ways() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Flavor flavor : Flavor.values()) {
      for (final Way way : Way.values()) {
        cases.add(Arguments.of(flavor, way));
      }
    }
    return cases.stream();
  }

  /**
   * The document node, a bulk load there and a commit that holds the restored revision and the load.
   */
  @ParameterizedTest(name = "{0} {1}")
  @MethodSource("ways")
  void theCursorStandsOnTheDocumentNodeWhenItsNodeIsGone(final Flavor flavor, final Way way) throws Exception {
    final Path expected = directory.resolve("expected");
    FaultedStore.create(expected, flavor, ResourceConfiguration.newBuilder(FaultedStore.RESOURCE));
    final String content;
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(expected, flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx writer = session.beginNodeTrx()) {
      FaultedStore.insert(writer, 1);
      writer.commit();
      FaultedStore.bulkInsert(writer, 5);
      writer.commit();
      content = FaultedStore.content(session, 3);
    }

    final Path store = directory.resolve("store");
    FaultedStore.create(store, flavor, ResourceConfiguration.newBuilder(FaultedStore.RESOURCE));
    try (final Database<? extends ResourceSession<?, ?>> database = FaultedStore.open(store, flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      insertTheFirst(session);
      try (final NodeTrx writer = way.begin(session)) {
        way.run(writer);

        assertEquals(DOCUMENT_NODE, writer.getNodeKey());
        assertTrue(writer.isDocumentRoot());
        assertTrue(cursor(writer).hasFirstChild());
        assertEquals(way.lastRevision(), session.getMostRecentRevisionNumber());
        assertEquals(way.lastRevision() + 1, writer.getRevisionNumber());

        assertTimeoutPreemptively(LIMIT, () -> {
          // A place beside the document node does not exist: an error, and not a search without end.
          assertThrows(RuntimeException.class, () -> load(writer, InsertPosition.AS_RIGHT_SIBLING, "[1]", "<a/>"));
          FaultedStore.bulkInsert(writer, 5);
          writer.commit();
        });
      }
      // The writer that commits by count does so within the load as well.
      final int last = session.getMostRecentRevisionNumber();
      assertTrue(last > way.lastRevision(), "the load is in a revision of its own");
      assertEquals(content, FaultedStore.content(session, last));
    }
  }

  /** A node that the restored revision has keeps the cursor. */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void theCursorStaysOnANodeOfTheRestoredRevision(final Flavor flavor) {
    FaultedStore.create(directory.resolve("store"), flavor, ResourceConfiguration.newBuilder(FaultedStore.RESOURCE));
    try (
        final Database<? extends ResourceSession<?, ?>> database =
            FaultedStore.open(directory.resolve("store"), flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      final long key = insertTheFirst(session);
      try (final NodeTrx writer = session.beginNodeTrx()) {
        FaultedStore.insert(writer, 2);
        writer.moveTo(key);
        writer.rollback();
        assertEquals(key, writer.getNodeKey());
        assertFalse(cursor(writer).hasLeftSibling(), "the node in front of it is gone");

        FaultedStore.insert(writer, 2);
        writer.commit();
        writer.moveTo(key);
        writer.truncateTo(2);
        writer.rollback();
        assertEquals(key, writer.getNodeKey());
        assertFalse(cursor(writer).hasLeftSibling(), "the node in front of it is gone");

        writer.moveTo(key);
        writer.revertTo(1);
        assertEquals(DOCUMENT_NODE, writer.getNodeKey());
        writer.rollback();
      }
    }
  }

  /** The rollback leaves nothing uncommitted behind, so the writer can be closed at once. */
  @ParameterizedTest
  @EnumSource(Flavor.class)
  void aWriterThatTruncatedToTheFirstRevisionGoesOnFromThere(final Flavor flavor) {
    FaultedStore.create(directory.resolve("store"), flavor, ResourceConfiguration.newBuilder(FaultedStore.RESOURCE));
    try (
        final Database<? extends ResourceSession<?, ?>> database =
            FaultedStore.open(directory.resolve("store"), flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      insertTheFirst(session);
      try (final NodeTrx writer = session.beginNodeTrx()) {
        FaultedStore.insert(writer, 2);
        writer.truncateTo(0);
        writer.rollback();
        assertEquals(DOCUMENT_NODE, writer.getNodeKey());
        assertFalse(cursor(writer).hasFirstChild());
        assertEquals(1, writer.getRevisionNumber());
      }
      assertEquals(0, session.getMostRecentRevisionNumber());
    }
  }

  static Stream<Arguments> loads() {
    final List<Arguments> cases = new ArrayList<>();
    for (final Flavor flavor : Flavor.values()) {
      for (final HashType hashes : new HashType[] {HashType.NONE, HashType.ROLLING}) {
        for (final InsertPosition position : InsertPosition.values()) {
          if (flavor == Flavor.JSON || position != InsertPosition.AS_LAST_CHILD) {
            cases.add(Arguments.of(flavor, hashes, position));
          }
        }
      }
    }
    return cases.stream();
  }

  /**
   * Only a caller of the storage engine can take the node from under a cursor. A load is refused
   * before it changes anything.
   */
  @ParameterizedTest(name = "{0} {1} {2}")
  @MethodSource("loads")
  void aBulkLoadWithoutANodeUnderTheCursorIsAnErrorAtOnce(final Flavor flavor, final HashType hashes,
      final InsertPosition position) {
    FaultedStore.create(directory.resolve("store"), flavor,
        ResourceConfiguration.newBuilder(FaultedStore.RESOURCE).hashType(hashes));
    try (
        final Database<? extends ResourceSession<?, ?>> database =
            FaultedStore.open(directory.resolve("store"), flavor);
        final ResourceSession<?, ?> session = database.beginResourceSession(FaultedStore.RESOURCE)) {
      insertTheFirst(session);
      // The limit is not reached: it makes the load maintain hashes and counts per node.
      for (final int limit : new int[] {0, HARMLESS_LIMIT}) {
        try (final NodeTrx writer = limit == 0
            ? session.beginNodeTrx()
            : session.beginNodeTrx(limit)) {
          insertBesideTheFirst(writer);
          final long gone = writer.getNodeKey();
          writer.getStorageEngineWriter().removeRecord(gone, IndexType.DOCUMENT, -1);

          final IllegalStateException refusal = assertTimeoutPreemptively(LIMIT,
              () -> assertThrows(IllegalStateException.class, () -> load(writer, position, "[1,[2]]", "<a><b/></a>")));

          assertTrue(refusal.getMessage().contains(Long.toString(gone)), refusal.getMessage());
          assertEquals(gone, writer.getNodeKey());
          writer.rollback();
          assertEquals(DOCUMENT_NODE, writer.getNodeKey());
        }
        assertEquals(2, session.getMostRecentRevisionNumber());
      }
    }
  }

  private static long insertTheFirst(final ResourceSession<?, ?> session) {
    try (final NodeTrx writer = session.beginNodeTrx()) {
      FaultedStore.insert(writer, 1);
      final long key = writer.getNodeKey();
      writer.commit();
      return key;
    }
  }

  /** A container as the first child, so that a load can go below it and to both of its sides. */
  private static void insertBesideTheFirst(final NodeTrx writer) {
    writer.moveTo(CONTAINER);
    if (writer instanceof final JsonNodeTrx json) {
      json.insertArrayAsFirstChild();
    } else {
      ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm("new"));
    }
  }

  private static NodeCursor cursor(final NodeTrx writer) {
    return (NodeCursor) writer;
  }

  private static void insertBeside(final NodeTrx writer) {
    if (writer instanceof final JsonNodeTrx json) {
      json.insertNumberValueAsRightSibling(7);
    } else {
      ((XmlNodeTrx) writer).insertElementAsRightSibling(new QNm("beside"));
    }
  }

  /** Puts the cursor on a node that the failed load left. */
  private static void insertedLast(final NodeTrx writer) {
    writer.moveTo(CONTAINER);
    cursor(writer).moveToFirstChild();
    assertTrue(writer.getNodeKey() > CONTAINER + 1, "the load has stored something");
  }

  private static void load(final NodeTrx writer, final InsertPosition position, final String json, final String xml) {
    if (writer instanceof final JsonNodeTrx jsonWriter) {
      final JsonReader reader = JsonShredder.createStringReader(json);
      switch (position) {
        case AS_FIRST_CHILD -> jsonWriter.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
        case AS_LAST_CHILD -> jsonWriter.insertSubtreeAsLastChild(reader, JsonNodeTrx.Commit.NO);
        case AS_LEFT_SIBLING -> jsonWriter.insertSubtreeAsLeftSibling(reader, JsonNodeTrx.Commit.NO);
        case AS_RIGHT_SIBLING -> jsonWriter.insertSubtreeAsRightSibling(reader, JsonNodeTrx.Commit.NO);
      }
    } else {
      final XmlNodeTrx xmlWriter = (XmlNodeTrx) writer;
      final var reader = XmlShredder.createStringReader(xml);
      switch (position) {
        case AS_FIRST_CHILD -> xmlWriter.insertSubtreeAsFirstChild(reader, XmlNodeTrx.Commit.No);
        case AS_LEFT_SIBLING -> xmlWriter.insertSubtreeAsLeftSibling(reader, XmlNodeTrx.Commit.No);
        case AS_RIGHT_SIBLING -> xmlWriter.insertSubtreeAsRightSibling(reader, XmlNodeTrx.Commit.No);
        default -> throw new IllegalArgumentException("XML has no such position: " + position);
      }
    }
  }
}
