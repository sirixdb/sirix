package io.sirix.query.function.jn.io;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.jn.JNFun;
import io.sirix.query.json.BasicJsonDBStore;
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
 * {@code jn:drop-resource} (docs/STORE_LOAD_FUNCTIONS_SPEC.md, "Drop"): it removes one resource
 * with its history, keeps every other one, refuses an absent target with {@code SIRIXDBF0007}, and
 * is refused while another caller holds the resource.
 */
final class DropResourceTest {

  @TempDir
  private Path directory;

  @Test
  void aDroppedResourceIsGoneAndTheRestIsKept() {
    withDatabase("drop", (chain, context, store) -> {
      run(chain, context, "jn:drop-resource('db','first')");
      assertEquals(List.of("other"), resources(store));
      assertEquals("{\"v\":\"other\"}", run(chain, context, "jn:doc('db','other')"), "the rest is readable");
      assertEquals(1, revisions(store, "other"), "the rest keeps its history");
      // The name is free again, so an ordinary store may use it.
      run(chain, context, "jn:store('db','first','{\"v\":\"again\"}')");
      assertEquals(List.of("first", "other"), resources(store));
    });
  }

  @Test
  void anAbsentResourceIsRefusedAndNothingIsRemoved() {
    withDatabase("drop-absent", (chain, context, store) -> {
      final QueryException refused =
          assertThrows(QueryException.class, () -> run(chain, context, "jn:drop-resource('db','missing')"));
      assertEquals(JNFun.ERR_RESOURCE_NOT_FOUND, refused.getCode(), refused.getMessage());
      assertEquals("SIRIXDBF0007", refused.getCode().getLocalName());
      assertEquals(List.of("first", "other"), resources(store));

      final QueryException absentDatabase =
          assertThrows(QueryException.class, () -> run(chain, context, "jn:drop-resource('nodb','first')"));
      assertEquals(JNFun.ERR_RESOURCE_NOT_FOUND, absentDatabase.getCode(), absentDatabase.getMessage());
    });
  }

  /** A session another caller holds refuses the drop, and the resource keeps its history. */
  @Test
  void aHeldResourceIsRefusedAndKeptIntact() {
    withDatabase("drop-held", (chain, context, store) -> {
      final Path databasePath = store.lookup("db").getDatabase().getDatabaseConfig().getDatabaseFile();
      try (final var otherCaller = io.sirix.access.Databases.openJsonDatabase(databasePath);
          final JsonResourceSession holder = otherCaller.beginResourceSession("first")) {
        assertEquals(2, holder.getMostRecentRevisionNumber());
        final Throwable refused =
            assertThrows(Throwable.class, () -> run(chain, context, "jn:drop-resource('db','first')"));
        assertTrue(
            String.valueOf(refused.getMessage()).contains("first")
                || String.valueOf(refused.getCause()).contains("first"),
            "the refusal must name the resource: " + refused);
      }
      assertEquals(List.of("first", "other"), resources(store), "the resource must survive the refusal");
      assertEquals("{\"v\":\"first-2\"}", run(chain, context, "jn:doc('db','first')"));
      assertEquals(2, revisions(store, "first"));
    });
  }

  private interface Body {
    void run(SirixCompileChain chain, SirixQueryContext context, BasicJsonDBStore store);
  }

  /** Database {@code db}: {@code first} with two revisions, {@code other} with one. */
  private void withDatabase(final String name, final Body body) {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory.resolve(name)).build();
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
        final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
      run(chain, context, "jn:store('db','first','{\"v\":\"first-1\"}')");
      run(chain, context, "jn:store('db','other','{\"v\":\"other\"}')");
      run(chain, context, "replace json value of jn:doc('db','first').v with 'first-2'");
      body.run(chain, context, store);
    }
  }

  private static List<String> resources(final BasicJsonDBStore store) {
    return store.lookup("db")
                .getDatabase()
                .listResources()
                .stream()
                .map(path -> path.getFileName().toString())
                .sorted()
                .toList();
  }

  private static int revisions(final BasicJsonDBStore store, final String resource) {
    try (final JsonResourceSession session = store.lookup("db").getDatabase().beginResourceSession(resource)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final StringWriter out = new StringWriter();
    try (final PrintWriter writer = new PrintWriter(out)) {
      new Query(chain, query).serialize(context, writer);
    }
    return out.toString();
  }
}
