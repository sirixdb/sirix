package io.sirix.query.function;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The removed {@code $create-new} argument (docs/STORE_LOAD_FUNCTIONS_SPEC.md, "Removed
 * $create-new and migration"): a retired call is refused with a message naming the replace and
 * drop functions, nothing is written, and the fourth argument now carries the options
 * ({@code jn}) or the commit message ({@code xn}).
 */
final class RetiredStoreFlagTest {

  @TempDir
  private Path directory;

  /** A retired JSON call is refused while the query is compiled, so nothing is evaluated. */
  @ParameterizedTest
  @ValueSource(strings = {"jn:store('db','added','{\"v\":1}',false())", "jn:store('db','added','{\"v\":1}',true())",
      "jn:store('db','added','{\"v\":1}',true(),{})", "jn:load('db','added','{\"v\":1}',false())",
      "jn:load('db','added','{\"v\":1}',true(),{})"})
  void aRetiredJsonCallIsRefusedBeforeAnythingIsWritten(final String query) {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        final QueryException refused = assertThrows(QueryException.class, () -> run(chain, context, query));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
        assertEquals(List.of("first"), resources(store), "a refused call writes nothing");
      }
    });
  }

  /** A retired XML call is refused the same way, naming the XML functions. */
  @ParameterizedTest
  @ValueSource(strings = {"xn:store('db','added',<a/>,false())", "xn:store('db','added',<a/>,true())",
      "xn:store('db','added',<a/>,true(),'message')",
      "xn:store('db','added',<a/>,true(),'message',xs:dateTime('2024-01-01T00:00:00Z'))",
      "xn:load('db','added','<a/>',false())",
      "xn:load('db','added','<a/>',true(),'message',xs:dateTime('2024-01-01T00:00:00Z'))"})
  void aRetiredXmlCallIsRefusedBeforeAnythingIsWritten(final String query) {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        final QueryException refused = assertThrows(QueryException.class, () -> run(chain, context, query));
        assertNamesTheReplacements(refused, "xn:replace-resource", "xn:drop-resource");
        assertEquals(List.of("first"), xmlResources(store), "a refused call writes nothing");
      }
    });
  }

  /**
   * A retired call anywhere in the query refuses the whole query before it runs, so a store that
   * would have come first writes nothing either.
   */
  @Test
  void aRetiredCallRefusesTheWholeQueryBeforeAnyPartOfItRuns() {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        final QueryException refused = assertThrows(QueryException.class, () -> run(chain, context,
            "(jn:store('db','x','{\"v\":1}'), jn:store('db','y','{\"v\":2}',true()))"));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
        assertEquals(List.of("first"), resources(store), "neither store may have run");
      }
    });
  }

  /** A dynamically boolean fourth argument is refused before any effect for load as well. */
  @Test
  void aDynamicallyBooleanFourthArgumentOfLoadIsRefusedBeforeAnyEffect() {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        final QueryException refused = assertThrows(QueryException.class, () -> run(chain, context,
            "let $flag := (1 = 1) return jn:load('db','added','{\"v\":1}',$flag)"));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
        assertEquals(List.of("first"), resources(store), "a refused call writes nothing");
      }
    });
  }

  /**
   * The XML functions carry the commit message in that position, so a boolean that is only known
   * at run time is refused as a type error — before any effect, which is what the clause requires.
   */
  @Test
  void aDynamicallyBooleanFourthXmlArgumentIsRefusedBeforeAnyEffect() {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        assertThrows(QueryException.class, () -> run(chain, context,
            "let $flag := (1 = 1) return xn:store('db','added',<a/>,$flag)"));
        assertEquals(List.of("first"), xmlResources(store), "a refused call writes nothing");
      }
    });
  }

  /** A fourth argument that is neither an options object nor the retired flag is a type error. */
  @ParameterizedTest
  @ValueSource(strings = {"jn:store('db','added','{\"v\":1}','not-an-object')",
      "jn:store('db','added','{\"v\":1}',42)", "jn:load('db','added','{\"v\":1}','not-an-object')"})
  void aFourthArgumentOfTheWrongKindIsATypeError(final String query) {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        final QueryException refused = assertThrows(QueryException.class, () -> run(chain, context, query), query);
        final String message = String.valueOf(refused.getMessage()) + " " + refused.getCode();
        assertTrue(message.contains("options") || message.contains("XPTY0004") || message.contains("type"),
            "the refusal must be a type error, not an add: " + message);
        assertEquals(List.of("first"), resources(store), "a refused call writes nothing");
      }
    });
  }

  /**
   * A fourth argument that is a boolean only at run time cannot be refused while the query is
   * compiled — a call binds by name and arity — so it is refused before any effect instead.
   */
  @Test
  void aDynamicallyBooleanFourthArgumentIsRefusedBeforeAnyEffect() {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        final QueryException refused = assertThrows(QueryException.class, () -> run(chain, context,
            "let $flag := (1 = 1) return jn:store('db','added','{\"v\":1}',$flag)"));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
        assertEquals(List.of("first"), resources(store), "a refused call writes nothing");
      }
    });
  }

  /** The fourth argument is now the options object, and a JSON store still adds the resource. */
  @Test
  void theFourthJsonArgumentIsTheOptionsObject() {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        run(chain, context, "jn:store('db','added','{\"v\":1}',{\"commitMessage\":\"added\"})");
        assertEquals(List.of("added", "first"), resources(store));
        assertEquals("{\"v\":1}", run(chain, context, "jn:doc('db','added')"));
      }
    });
  }

  /** The fourth XML argument is now the commit message, and the fifth its timestamp. */
  @Test
  void theFourthXmlArgumentIsTheCommitMessage() {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        run(chain, context, "xn:store('db','added',<a/>,'added')");
        assertTrue(run(chain, context, "xn:doc('db','added')").contains("<a"), "the resource must be readable");
      }
    });
  }

  private static void assertNamesTheReplacements(final QueryException refused, final String replace,
      final String drop) {
    final String message = String.valueOf(refused.getMessage()) + " " + String.valueOf(refused.getCode());
    assertTrue(message.contains(replace), "the refusal must name " + replace + ": " + message);
    assertTrue(message.contains(drop), "the refusal must name " + drop + ": " + message);
    assertTrue(message.contains("$create-new"), "the refusal must name the removed argument: " + message);
  }

  private void withJsonDatabase(final java.util.function.Consumer<BasicJsonDBStore> body) {
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory.resolve("json")).build()) {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        run(chain, context, "jn:store('db','first','{\"v\":\"first\"}')");
      }
      body.accept(store);
    }
  }

  private void withXmlDatabase(final java.util.function.Consumer<BasicXmlDBStore> body) {
    try (final BasicXmlDBStore store =
        BasicXmlDBStore.newBuilder().location(directory.resolve("xml")).build()) {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        run(chain, context, "xn:store('db','first',<first/>)");
      }
      body.accept(store);
    }
  }

  private static List<String> xmlResources(final BasicXmlDBStore store) {
    return store.lookup("db")
                .getDatabase()
                .listResources()
                .stream()
                .map(path -> path.getFileName().toString())
                .sorted()
                .toList();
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

  private static String run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    final StringWriter out = new StringWriter();
    try (final PrintWriter writer = new PrintWriter(out)) {
      new Query(chain, query).serialize(context, writer);
    }
    return out.toString();
  }
}
