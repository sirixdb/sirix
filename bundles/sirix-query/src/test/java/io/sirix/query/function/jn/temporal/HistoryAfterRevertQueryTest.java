package io.sirix.query.function.jn.temporal;

import io.brackit.query.Query;
import io.brackit.query.util.io.IOUtils;
import io.brackit.query.util.serialize.StringSerializer;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixRevisionPrunedException;
import io.sirix.io.IOStorage;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import io.sirix.utils.CommitTimestamps;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-207 and VER-208 through the query functions: the history of a node and the temporal axes
 * after reverts, on a resource that stores node histories.
 *
 * <p>
 * The history, with member {@code a} under key 2 and member {@code z} under key 3:
 *
 * <pre>
 * revision  a       z      how
 * 1         one     zed    insert both
 * 2         two     -      set a, remove z
 * 3         one     zed    revert to 1
 * 4         two     -      revert to 2
 * 5         five    -      set a
 * </pre>
 *
 * Every revision changed {@code a}; {@code z} changed in revisions 1 to 4 and is in revisions 1 and
 * 3. The entry stored in revision 5 names 1, 2 and 5 for {@code a} and 1 and 2 for {@code z}: the
 * second revert republished the entries of revision 2.
 */
@Verifies("VER-207")
@Verifies("VER-208")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class HistoryAfterRevertQueryTest {

  private static final String DB = "reverts";

  private static final String RES = "res";

  /** The same history in a resource that stores no node history. */
  private static final String PLAIN = "plain";

  private static final long A = 2;

  private static final long Z = 3;

  private BasicJsonDBStore store;

  private SirixQueryContext ctx;

  private SirixCompileChain chain;

  @BeforeAll
  void createHistory(@TempDir final Path directory) {
    final Path path = directory.resolve(DB);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      write(database, RES, true);
      write(database, PLAIN, false);
    }
    store = BasicJsonDBStore.newBuilder().location(directory).build();
    ctx = SirixQueryContext.createWithJsonStore(store);
    chain = SirixCompileChain.createWithJsonStore(store);
  }

  private static void write(final Database<JsonResourceSession> database, final String resource,
      final boolean storeNodeHistory) {
    assertTrue(
        database.createResource(ResourceConfiguration.newBuilder(resource).storeNodeHistory(storeNodeHistory).build()));
    try (final JsonResourceSession session = database.beginResourceSession(resource);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertObjectAsFirstChild();
      writer.insertObjectRecordAsLastChild("a", new StringValue("one"));
      assertEquals(A, writer.getNodeKey());
      assertTrue(writer.moveTo(1));
      writer.insertObjectRecordAsLastChild("z", new StringValue("zed"));
      assertEquals(Z, writer.getNodeKey());
      writer.commit(); // 1
      assertTrue(writer.moveTo(A));
      writer.setStringValue("two");
      assertTrue(writer.moveTo(Z));
      writer.remove();
      writer.commit(); // 2
      writer.revertTo(1);
      writer.commit(); // 3
      writer.revertTo(2);
      writer.commit(); // 4
      assertTrue(writer.moveTo(A));
      writer.setStringValue("five");
      writer.commit(); // 5
    }
  }

  @AfterAll
  void close() {
    chain.close();
    ctx.close();
    store.close();
  }

  @Test
  void theFixtureIsTheHistoryOfTheTable() {
    assertEquals("{\"a\":\"one\",\"z\":\"zed\"}", query("jn:doc('" + DB + "','" + RES + "', 1)"));
    assertEquals("{\"a\":\"two\"}", query("jn:doc('" + DB + "','" + RES + "', 2)"));
    assertEquals("{\"a\":\"one\",\"z\":\"zed\"}", query("jn:doc('" + DB + "','" + RES + "', 3)"));
    assertEquals("{\"a\":\"two\"}", query("jn:doc('" + DB + "','" + RES + "', 4)"));
    assertEquals("{\"a\":\"five\"}", query("jn:doc('" + DB + "','" + RES + "')"));
  }

  @Test
  void theItemHistoryNamesEveryRevisionThatChangedTheNode() {
    assertEquals("1 2 3 4 5", revisionsOf("sdb:item-history(" + item(A, 5) + ")"));
    assertEquals("1 2 3 4 5", revisionsOf("sdb:item-history(" + item(A, 1) + ")"),
        "the history does not depend on the revision the item was selected in");
  }

  @Test
  void theItemHistoryOfANodeThatARevertBroughtBackHoldsBothOfItsRuns() {
    assertEquals("1 3", revisionsOf("sdb:item-history(" + item(Z, 1) + ")"));
  }

  @Test
  void lastExistingFindsTheRevisionARevertBroughtTheNodeBackIn() {
    assertEquals("3", query("sdb:revision(jn:last-existing(" + item(Z, 1) + "))"));
    assertEquals("5", query("sdb:revision(jn:last-existing(" + item(A, 2) + "))"));
  }

  /**
   * The newest revision holds the node, so {@code jn:last-existing} needs no history: a revision
   * before a revert that retention has pruned, which the history does need, does not matter.
   */
  @Test
  void lastExistingOfANodeInTheNewestRevisionReadsNoHistory(@TempDir final Path directory) throws IOException {
    final Path path = directory.resolve(DB);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Path revisions;
    final long timestampMicros;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      write(database, RES, true);
      try (final JsonResourceSession session = database.beginResourceSession(RES);
          final JsonNodeReadOnlyTrx second = session.beginNodeReadOnlyTrx(2)) {
        revisions = session.getResourceConfig().getResource().resolve("data").resolve(IOStorage.REVISIONS_FILENAME);
        timestampMicros = CommitTimestamps.toEpochMicros(second.getRevisionTimestamp());
      }
    }
    final ByteBuffer pruned = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE);
    try (final FileChannel channel = FileChannel.open(revisions, StandardOpenOption.WRITE)) {
      IOStorage.writePrunedRevisionRecord(pruned, timestampMicros);
      channel.write(pruned.flip(), IOStorage.revisionsFileOffset(2));
    }
    Databases.clearGlobalCaches();
    try (final BasicJsonDBStore prunedStore = BasicJsonDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(prunedStore);
        final SirixCompileChain compiler = SirixCompileChain.createWithJsonStore(prunedStore)) {
      assertEquals("5", query(compiler, context, "sdb:revision(jn:last-existing(" + item(A, 1) + "))"));
      final var value = "count(sdb:item-history(" + item(A, 1) + "))";
      assertThrows(SirixRevisionPrunedException.class, () -> query(compiler, context, value),
          "fixture: the history needs the pruned revision");
    }
  }

  @Test
  void lastExistingOfANodeThatOnlyTheFirstRevisionHoldsIsThatRevision(@TempDir final Path directory) {
    final Path path = directory.resolve(DB);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      for (final String resource : List.of(RES, PLAIN)) {
        assertTrue(database.createResource(
            ResourceConfiguration.newBuilder(resource).storeNodeHistory(RES.equals(resource)).build()));
        try (final JsonResourceSession session = database.beginResourceSession(resource);
            final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertObjectAsFirstChild();
          writer.insertObjectRecordAsLastChild("a", new StringValue("one"));
          assertEquals(A, writer.getNodeKey());
          writer.commit(); // 1
          writer.remove();
          writer.commit(); // 2
          writer.commit(); // 3
        }
      }
    }
    try (final BasicJsonDBStore removed = BasicJsonDBStore.newBuilder().location(directory).build();
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(removed);
        final SirixCompileChain compiler = SirixCompileChain.createWithJsonStore(removed)) {
      for (final String resource : List.of(RES, PLAIN)) {
        assertEquals("1", query(compiler, context, "sdb:revision(jn:last-existing(" + item(resource, A, 1) + "))"),
            resource);
      }
    }
  }

  @Test
  void theTemporalFunctionsFollowANodeAcrossTheGap() {
    assertEquals("1 3", revisionsOf("jn:all-times(" + item(Z, 1) + ")"));
    assertEquals("1 3", revisionsOf("jn:all-times(" + item(Z, 3) + ")"));
    assertEquals("3", revisionsOf("jn:future(" + item(Z, 1) + ")"));
    assertEquals("1 3", revisionsOf("jn:future(" + item(Z, 1) + ", true())"));
    assertEquals("1", revisionsOf("jn:past(" + item(Z, 3) + ")"));
    assertEquals("3 1", revisionsOf("jn:past(" + item(Z, 3) + ", true())"));
    assertEquals("1 2 3 4 5", revisionsOf("jn:all-times(" + item(A, 4) + ")"));
  }

  @Test
  void theTemporalFunctionsReturnTheValueOfEveryRevision() {
    assertEquals("\"one\" \"two\" \"one\" \"two\" \"five\"", query("jn:all-times(" + item(A, 1) + ")"));
  }

  @Test
  void withoutAStoredHistoryTheTemporalFunctionsAndLastExistingScanTheRevisions() {
    assertEquals("1 3", revisionsOf("jn:all-times(" + item(PLAIN, Z, 1) + ")"));
    assertEquals("3", revisionsOf("jn:future(" + item(PLAIN, Z, 1) + ")"));
    assertEquals("1", revisionsOf("jn:past(" + item(PLAIN, Z, 3) + ")"));
    assertEquals("3", query("sdb:revision(jn:last-existing(" + item(PLAIN, Z, 1) + "))"));
  }

  @Test
  void firstExistingIsTheRevisionThatCreatedTheNode() {
    assertEquals("1", query("sdb:revision(jn:first-existing(" + item(Z, 3) + "))"));
    assertEquals("1", query("sdb:revision(jn:first-existing(" + item(A, 5) + "))"));
    assertEquals("1", query("sdb:revision(jn:first-existing(" + item(PLAIN, Z, 3) + "))"));
  }

  @Test
  void isDeletedAsksTheNewestRevision() {
    for (final String resource : List.of(RES, PLAIN)) {
      assertEquals("true", query("sdb:is-deleted(" + item(resource, Z, 3) + ")"));
      assertEquals("false", query("sdb:is-deleted(" + item(resource, A, 1) + ")"));
    }
  }

  @Test
  void withoutAStoredHistoryTheItemHistoryNamesEveryRevisionThatChangedTheNode() {
    assertEquals("1 2 3 4 5", revisionsOf("sdb:item-history(" + item(PLAIN, A, 5) + ")"));
    assertEquals("1 3", revisionsOf("sdb:item-history(" + item(PLAIN, Z, 1) + ")"));
  }

  private static String item(final long key, final int revision) {
    return item(RES, key, revision);
  }

  private static String item(final String resource, final long key, final int revision) {
    return "sdb:select-item(jn:doc('" + DB + "','" + resource + "', " + revision + "), " + key + ")";
  }

  private String revisionsOf(final String items) {
    return query("for $item in " + items + " return sdb:revision($item)");
  }

  private String query(final String query) {
    return query(chain, ctx, query);
  }

  private static String query(final SirixCompileChain chain, final SirixQueryContext ctx, final String query) {
    final var buf = IOUtils.createBuffer();
    try (final var serializer = new StringSerializer(buf)) {
      serializer.serialize(new Query(chain, query).execute(ctx));
    }
    return buf.toString();
  }
}
