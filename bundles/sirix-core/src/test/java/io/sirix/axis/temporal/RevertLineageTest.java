package io.sirix.axis.temporal;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207: how many storage readers a history read holds and opens. Revision 1 holds a member,
 * every even revision up to 20 writes it and every odd one from 3 to 21 reverts to revision 1.
 */
@Verifies("VER-207")
final class RevertLineageTest {

  private static final String RESOURCE = "resource";

  private static final int REVERTS = 10;

  private static final int HEAD = 1 + 2 * REVERTS;

  private static final long MEMBER = 2;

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

  private static int held(final JsonResourceSession session) {
    return ((AbstractResourceSession<?, ?>) session).activeStorageEngineReaderCount();
  }

  /** The pin, whose session notes how many readers are open each time another one is opened. */
  private static StorageEngineReader observed(final StorageEngineReader pin, final JsonResourceSession session,
      final int[] opened, final int[] mostHeld) {
    final ResourceSession<?, ?> observing = proxy(ResourceSession.class, (proxy, method, arguments) -> {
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
