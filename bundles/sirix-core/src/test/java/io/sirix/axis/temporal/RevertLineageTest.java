package io.sirix.axis.temporal;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.InternalResourceSession;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.io.IOStorage;
import io.sirix.spec.Verifies;
import io.sirix.utils.CommitTimestamps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207: how many storage readers a history read holds and opens. Revision 1 holds a member,
 * every even revision up to 20 writes it - takes it away in the XML resource, which stores no list
 * - and every odd one from 3 to 21 reverts to revision 1.
 */
@Verifies("VER-207")
final class RevertLineageTest {

  private static final String RESOURCE = "resource";

  private static final int REVERTS = 10;

  private static final int HEAD = 1 + 2 * REVERTS;

  private static final long MEMBER = 2;

  /** The element every XML revision hangs the member below. */
  private static final long ROOT = 1;

  @TempDir
  Path directory;

  @AfterEach
  void clearGlobalCaches() {
    Databases.clearGlobalCaches();
  }

  @Test
  void aReadOfOneKeyHoldsTwoReadersHoweverManyRevertsThereAre() {
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        write(session);
        final int[] opened = new int[1];
        final int[] mostHeld = new int[1];
        try (final StorageEngineReader pin = session.beginStorageEngineReader()) {
          final int before = held(session);
          assertArrayEquals(IntStream.rangeClosed(1, HEAD).toArray(),
              RecordRevisionsLookup.revisionsFor(observed(pin, session, opened, mostHeld), MEMBER));
          assertEquals(REVERTS, opened[0], "one reader for the revision before each revert");
          assertEquals(2, mostHeld[0] - before, "the readers held at a time");
          assertEquals(before, held(session), "the read closes every reader it opened");
        }
      }
    }
  }

  /**
   * The first stored entry is the revision that created the node (VER-104), so no revert before it
   * can have changed the node: the read opens no revision from before the creation.
   */
  @Test
  void aReadOpensNoRevisionFromBeforeTheNodeWasCreated() {
    final Path path = directory.resolve("created-later");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        write(session);
        final long before;
        final long within;
        final long removed;
        final long never;
        final long after;
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          before = insert(writer, "before");
          writer.commit(); // 22
          writer.revertTo(1);
          within = insert(writer, "within");
          removed = insert(writer, "removed");
          never = insert(writer, "never");
          assertTrue(writer.moveTo(never));
          writer.remove();
          writer.commit(); // 23, a revert that takes "before" away
          assertTrue(writer.moveTo(removed));
          writer.remove();
          after = insert(writer, "after");
          writer.commit(); // 24
          assertTrue(writer.moveTo(after));
          writer.setStringValue("changed");
          writer.commit(); // 25
        }
        assertHistory(session, after, 0, 24, 25);
        assertHistory(session, within, 0, 23);
        assertHistory(session, removed, 0, 23, 24);
        assertHistory(session, never, 0);
        assertHistory(session, before, 1, 22, 23);
      }
    }
  }

  /**
   * VER-207: the lineage that many keys share asks once for a revision that retention has pruned
   * (VER-303). Every key that needs it is refused, a key that does not need it is answered.
   */
  @Test
  void aSharedLineageAsksOnceForAPrunedRevision() throws IOException {
    final Path path = directory.resolve("pruned");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final long later;
    final Path revisions;
    final long timestampMicros;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        write(session);
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          later = insert(writer, "later");
          writer.commit(); // 22
        }
        revisions = session.getResourceConfig().getResource().resolve("data").resolve(IOStorage.REVISIONS_FILENAME);
        try (final JsonNodeReadOnlyTrx beforeTheRevert = session.beginNodeReadOnlyTrx(HEAD - 1)) {
          timestampMicros = CommitTimestamps.toEpochMicros(beforeTheRevert.getRevisionTimestamp());
        }
      }
    }
    final ByteBuffer tombstone = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE);
    try (final FileChannel channel = FileChannel.open(revisions, StandardOpenOption.WRITE)) {
      IOStorage.writePrunedRevisionRecord(tombstone, timestampMicros);
      channel.write(tombstone.flip(), IOStorage.revisionsFileOffset(HEAD - 1));
    }
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final StorageEngineReader pin = session.beginStorageEngineReader()) {
      final int before = held(session);
      final int[] asked = new int[1];
      final ResourceSession<?, ?> counting = proxy(InternalResourceSession.class, (proxy, method, arguments) -> {
        if ("beginStorageEngineReader".equals(method.getName())) {
          asked[0]++;
        }
        return invoke(() -> method.invoke(session, arguments));
      });
      final StorageEngineReader observed = withSession(pin, counting);
      try (final RevertLineage lineage = RevertLineage.of(observed)) {
        assertThrows(SirixRevisionPrunedException.class,
            () -> RecordRevisionsLookup.revisionsFor(observed, lineage, MEMBER));
        assertArrayEquals(new int[] {HEAD + 1}, RecordRevisionsLookup.revisionsFor(observed, lineage, later),
            "a node created after the last revert needs no older revision");
        final SirixRevisionPrunedException again = assertThrows(SirixRevisionPrunedException.class,
            () -> RecordRevisionsLookup.revisionsFor(observed, lineage, 1));
        assertEquals(HEAD - 1, again.getRevision());
        assertEquals(1, asked[0], "the pruned revision is asked for once, not once for each key");
      }
      assertEquals(before, held(session), "a refused read leaves no reader open");
    }
  }

  /**
   * The XML writer records no record-to-revisions index, whatever {@code storeNodeHistory} says, so
   * such a resource has no stored list (VER-207): a history read of it reports none and reads no
   * revert, however many reverts the resource holds.
   */
  @Test
  void aHistoryReadOfAnXmlResourceWithoutAStoredListOpensNoReader() {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE).storeNodeHistory(true).build()));
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        writeXml(session);
        assertTrue(session.getResourceConfig().storeNodeHistory(), "the resource was created with it");
        assertFalse(((InternalResourceSession<?, ?>) session).storesNodeHistory(), "the XML writer records none");
        final int[] opened = new int[1];
        try (final StorageEngineReader pin = session.beginStorageEngineReader()) {
          assertNull(RecordRevisionsLookup.revisionsFor(observed(pin, session, opened, new int[1]), MEMBER));
        }
        assertEquals(0, opened[0], "a resource without a stored list reads no revert");
        assertArrayEquals(new int[0], session.getRecordChangeRevisions(MEMBER));
      }
    }
  }

  /**
   * The member of revision 1, taken away by every even revision and brought back by every odd one.
   */
  private static void writeXml(final XmlResourceSession session) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm("root"));
      assertEquals(ROOT, writer.getNodeKey());
      writer.insertElementAsFirstChild(new QNm("member"));
      assertEquals(MEMBER, writer.getNodeKey());
      writer.commit();
      for (int revert = 0; revert < REVERTS; revert++) {
        assertTrue(writer.moveTo(MEMBER));
        writer.remove();
        writer.commit();
        writer.revertTo(1);
        writer.commit();
      }
    }
    assertEquals(HEAD, session.getMostRecentRevisionNumber());
  }

  private static long insert(final JsonNodeTrx writer, final String name) {
    assertTrue(writer.moveTo(1));
    writer.insertObjectRecordAsLastChild(name, new StringValue("new"));
    return writer.getNodeKey();
  }

  /** The history of a node, none for no revision, and the readers the read opens. */
  private static void assertHistory(final JsonResourceSession session, final long node, final int readers,
      final int... revisions) {
    final int[] opened = new int[1];
    try (final StorageEngineReader pin = session.beginStorageEngineReader()) {
      assertArrayEquals(revisions.length == 0
          ? null
          : revisions, RecordRevisionsLookup.revisionsFor(observed(pin, session, opened, new int[1]), node));
    }
    assertEquals(readers, opened[0], "readers opened for node " + node);
  }

  private static void write(final JsonResourceSession session) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      writer.insertObjectRecordAsFirstChild("a", new StringValue("one"));
      assertEquals(MEMBER, writer.getNodeKey());
      writer.commit();
      for (int revert = 0; revert < REVERTS; revert++) {
        assertTrue(writer.moveTo(MEMBER));
        writer.setStringValue("value " + revert);
        writer.commit();
        writer.revertTo(1);
        writer.commit();
      }
    }
    assertEquals(HEAD, session.getMostRecentRevisionNumber());
  }

  private static int held(final ResourceSession<?, ?> session) {
    return ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
  }

  /** The pin, whose session notes how many readers are open each time another one is opened. */
  private static StorageEngineReader observed(final StorageEngineReader pin, final ResourceSession<?, ?> session,
      final int[] opened, final int[] mostHeld) {
    final ResourceSession<?, ?> observing = proxy(InternalResourceSession.class, (proxy, method, arguments) -> {
      final Object result = invoke(() -> method.invoke(session, arguments));
      if ("beginStorageEngineReader".equals(method.getName())) {
        opened[0]++;
        mostHeld[0] = Math.max(mostHeld[0], held(session));
      }
      return result;
    });
    return withSession(pin, observing);
  }

  private static StorageEngineReader withSession(final StorageEngineReader pin, final ResourceSession<?, ?> session) {
    return proxy(StorageEngineReader.class, (proxy, method, arguments) -> "getResourceSession".equals(method.getName())
        ? session
        : invoke(() -> method.invoke(pin, arguments)));
  }

  @FunctionalInterface
  private interface Call {
    Object run() throws ReflectiveOperationException;
  }

  private static Object invoke(final Call call) throws Throwable {
    try {
      return call.run();
    } catch (final InvocationTargetException failure) {
      throw failure.getCause();
    }
  }

  private static <T> T proxy(final Class<T> type, final InvocationHandler handler) {
    return type.cast(Proxy.newProxyInstance(RevertLineageTest.class.getClassLoader(), new Class<?>[] {type}, handler));
  }
}
