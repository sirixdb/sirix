package io.sirix.query.function.xml.io;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.function.xml.XMLFun;
import io.sirix.query.node.BasicXmlDBStore;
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
      run(chain, context, "xn:drop-resource('db','first')");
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
