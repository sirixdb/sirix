package io.sirix.query.function.xml.io;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.access.Databases;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.node.XmlDBNode;
import java.time.Instant;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code xn:drop-resource} (docs/STORE_LOAD_FUNCTIONS_SPEC.md, "Drop"): the XML counterpart of
 * {@code jn:drop-resource} that the migration message of the removed {@code $create-new} argument
 * names. It removes one resource with its history, keeps every other one, and refuses an absent
 * resource with {@code SIRIXDBF0007}.
 */
final class DropResourceTest {

  @TempDir
  private Path directory;

  @Test
  void aDroppedResourceIsGoneAndTheRestIsKept() {
    withDatabase((chain, context, store) -> {
      final XmlDBNode revision = store.lookup("db").getDocument("first", 1);
      final XmlDBNode timestamp = store.lookup("db").getDocument("first", Instant.parse("2100-01-01T00:00:00Z"));
      run(chain, context, "xn:drop-resource('db','first')");
      assertTrue(revision.getTrx().isClosed(), "drop releases the caller's revision reader");
      assertTrue(timestamp.getTrx().isClosed(), "drop releases the caller's timestamp reader");
      assertEquals(List.of("other"), resources(store));
      assertTrue(run(chain, context, "xn:doc('db','other')").contains("other"), "the rest must be readable");
      // The name is free again, so an ordinary store may use it.
      run(chain, context, "xn:store('db','first',<first-again/>)");
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  @Test
  void anAbsentResourceIsRefusedAndNothingIsRemoved() {
    withDatabase((chain, context, store) -> {
      final QueryException refused =
          assertThrows(QueryException.class, () -> run(chain, context, "xn:drop-resource('db','missing')"));
      assertEquals(XMLFun.ERR_RESOURCE_NOT_FOUND, refused.getCode(), refused.getMessage());
      assertEquals("SIRIXDBF0007", refused.getCode().getLocalName());
      assertEquals(List.of("first", "other"), resources(store));

      final QueryException absentDatabase =
          assertThrows(QueryException.class, () -> run(chain, context, "xn:drop-resource('nodb','first')"));
      assertEquals(XMLFun.ERR_RESOURCE_NOT_FOUND, absentDatabase.getCode(), absentDatabase.getMessage());
    });
  }

  /** A session another caller holds refuses the drop, and the resource keeps its history. */
  @Test
  void aHeldResourceIsRefusedAndKeptIntact() {
    withDatabase((chain, context, store) -> {
      final Path databasePath = store.lookup("db").getDatabase().getDatabaseConfig().getDatabaseFile();
      try (final var otherCaller = Databases.openXmlDatabase(databasePath);
          final XmlResourceSession holder = otherCaller.beginResourceSession("first")) {
        assertEquals(1, holder.getMostRecentRevisionNumber());
        final Throwable refused =
            assertThrows(Throwable.class, () -> run(chain, context, "xn:drop-resource('db','first')"));
        assertTrue(
            String.valueOf(refused.getMessage()).contains("first")
                || String.valueOf(refused.getCause()).contains("first"),
            "the refusal must name the resource: " + refused);
      }
      assertEquals(List.of("first", "other"), resources(store), "the resource must survive the refusal");
      assertTrue(run(chain, context, "xn:doc('db','first')").contains("first"));
    });
  }

  private interface Body {
    void run(SirixCompileChain chain, SirixQueryContext context, BasicXmlDBStore store);
  }

  private void withDatabase(final Body body) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("drop")).build();
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      run(chain, context, "xn:store('db','first',<first/>)");
      run(chain, context, "xn:store('db','other',<other/>)");
      body.run(chain, context, store);
    }
  }

  private static List<String> resources(final BasicXmlDBStore store) {
    return store.lookup("db")
                .getDatabase()
                .listResources()
                .stream()
                .map(path -> path.getFileName().toString())
                .sorted()
                .toList();
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final StringWriter out = new StringWriter();
    try (final PrintWriter writer = new PrintWriter(out)) {
      new Query(chain, query).serialize(context, writer);
    }
    return out.toString();
  }
}
