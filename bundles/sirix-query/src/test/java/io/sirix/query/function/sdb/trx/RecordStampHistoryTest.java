package io.sirix.query.function.sdb.trx;

import io.brackit.query.Query;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.spec.Verifies;
import io.brackit.query.util.io.IOUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207: what {@code sdb:item-history} reports and opens on a resource without a stored history.
 */
@Verifies("VER-207")
final class RecordStampHistoryTest {

  private static final String DATABASE = "database";

  private static final long MEMBER = 2;

  @TempDir
  Path directory;

  private BasicJsonDBStore store;

  private SirixQueryContext context;

  private SirixCompileChain chain;

  @BeforeEach
  void open() {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve(DATABASE)));
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    context = SirixQueryContext.createWithJsonStore(store);
    chain = SirixCompileChain.createWithJsonStore(store);
  }

  @AfterEach
  void close() {
    chain.close();
    context.close();
    store.close();
    Databases.clearGlobalCaches();
  }

  @Test
  void withoutARevertTheRecordAloneNamesTheOlderRevision() {
    resource("one", writer -> {
    });
    resource("three", writer -> {
      write(writer, "two"); // 2
      writer.commit(); // 3 leaves the member alone
      write(writer, "four"); // 4
    });
    assertEquals("1", history("one"));
    assertEquals("1 2 4", history("three"));
    assertEquals(2, opened("three") - opened("one"), "the two further revisions reported, and no other");
  }

  /** Revision 5 reverts to 1, revision 6 to 4; revision 7 leaves the member alone. */
  @Test
  void afterARevertTheRevisionsBeforeTheRevertsAreRead() {
    resource("reverted", writer -> {
      write(writer, "two"); // 2
      writer.commit(); // 3
      write(writer, "four"); // 4
      writer.revertTo(1);
      writer.commit(); // 5
      writer.revertTo(4);
      writer.commit(); // 6
      writer.commit(); // 7
    });
    assertEquals("1 2 4 5 7", history("reverted"));
  }

  /** The stamps of a member written by the commit of a revert name the member of the target. */
  @Test
  void aWriteInTheCommitOfARevertFollowsTheRevisionBeforeIt() {
    resource("plain", writer -> {
      write(writer, "two"); // 2
      write(writer, "three"); // 3
    });
    resource("reverted", writer -> {
      write(writer, "two"); // 2
      writer.revertTo(1);
      write(writer, "three"); // 3
    });
    assertEquals("1 2 3", history("reverted"));
    assertEquals(1, opened("reverted") - opened("plain"), "the revision before the revert is opened once more");
  }

  /**
   * The member is gone in source revision 2, where the copy starts, and back in 3: in the copy only
   * revision 2 ever held it.
   */
  @Test
  void aNodeThatARevertBroughtIntoACopyHasNoOlderRevision() {
    resource("source", writer -> {
      assertTrue(writer.moveTo(MEMBER));
      writer.remove();
      writer.commit(); // 2
      writer.revertTo(1);
      writer.commit(); // 3
    });
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve(DATABASE))) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder("copy").storeNodeHistory(false).build()));
      try (final JsonResourceSession source = database.beginResourceSession("source");
          final JsonResourceSession copy = database.beginResourceSession("copy");
          final JsonNodeReadOnlyTrx from = source.beginNodeReadOnlyTrx(2);
          final JsonNodeTrx writer = copy.beginNodeTrx()) {
        new JsonResourceCopy.Builder(writer, from, InsertPosition.AS_FIRST_CHILD).copyAllRevisionsUpToMostRecent()
                                                                                 .build()
                                                                                 .call();
      }
    }
    assertEquals("2", history("copy"));
  }

  /** Revision 1 holds the member; {@code later} commits the others. */
  private void resource(final String name, final Consumer<JsonNodeTrx> later) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.resolve(DATABASE))) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(name).storeNodeHistory(false).build()));
      try (final JsonResourceSession session = database.beginResourceSession(name);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertObjectAsFirstChild();
        writer.insertObjectRecordAsFirstChild("a", new StringValue("one"));
        assertEquals(MEMBER, writer.getNodeKey());
        writer.commit(); // 1
        later.accept(writer);
      }
    }
  }

  private static void write(final JsonNodeTrx writer, final String value) {
    assertTrue(writer.moveTo(MEMBER));
    writer.setStringValue(value);
    writer.commit();
  }

  private String history(final String resource) {
    final var buffer = IOUtils.createBuffer();
    try (final var serializer = new StringSerializer(buffer)) {
      serializer.serialize(new Query(chain, "for $item in sdb:item-history(sdb:select-item(jn:doc('" + DATABASE + "','"
          + resource + "'), " + MEMBER + ")) return sdb:revision($item)").execute(context));
    }
    return buffer.toString();
  }

  /** The read transactions one query begins. */
  private int opened(final String resource) {
    history(resource);
    final JsonResourceSession session = store.lookup(DATABASE).getDatabase().beginResourceSession(resource);
    final int before = nextId(session);
    final int step = nextId(session) - before;
    history(resource);
    return (nextId(session) - before) / step - 2;
  }

  private static int nextId(final JsonResourceSession session) {
    try (final JsonNodeReadOnlyTrx probe = session.beginNodeReadOnlyTrx()) {
      return probe.getId();
    }
  }
}
