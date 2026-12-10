package io.sirix.query.function;

import io.brackit.query.Query;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Bool;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Sequence;
import io.brackit.query.module.Namespaces;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.query.function.xml.io.Load;
import io.sirix.query.function.xml.io.Store;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.nio.file.Files;
import java.time.Instant;
import java.util.List;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The removed {@code $create-new} argument (docs/STORE_LOAD_FUNCTIONS_SPEC.md, "Removed $create-new
 * and migration"): a retired call is refused with a message naming the replace and drop functions,
 * nothing is written, and the fourth argument now carries the options ({@code jn}) or the commit
 * message ({@code xn}).
 */
final class RetiredStoreFlagTest {

  private static final Pattern MIGRATION_FUNCTION_NAMES = Pattern.compile("(?:jn|xn):[a-z-]+");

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
        final QueryException refused = assertThrows(QueryException.class,
            () -> run(chain, context, "(jn:store('db','x','{\"v\":1}'), jn:store('db','y','{\"v\":2}',true()))"));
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
        final QueryException refused = assertThrows(QueryException.class,
            () -> run(chain, context, "let $flag := (1 = 1) return jn:load('db','added','{\"v\":1}',$flag)"));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
        assertEquals(List.of("first"), resources(store), "a refused call writes nothing");
      }
    });
  }

  @ParameterizedTest
  @CsvSource({"store,none", "store,legacy", "store,timestamp", "load,none", "load,legacy", "load,timestamp"})
  void aDynamicallyBooleanFourthXmlArgumentReportsMigrationBeforeAnyEffect(final String name,
      final String metadataKind) {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        final String input = name.equals("store")
            ? "<a/>"
            : "'file:///absent.xml'";
        final String metadata = switch (metadataKind) {
          case "none" -> "";
          case "legacy" -> ",'message'";
          case "timestamp" -> ",xs:dateTime('2026-11-24T00:00:00Z')";
          default -> throw new AssertionError(metadataKind);
        };
        for (final String flag : List.of("1 = 1", "1 = 2")) {
          final Query query = new Query(chain,
              "let $flag := (" + flag + ") return xn:" + name + "('db','added'," + input + ",$flag" + metadata + ")");
          final QueryException refused =
              assertThrows(QueryException.class, () -> query.serialize(context, new PrintWriter(new StringWriter())));
          assertNamesTheReplacements(refused, "xn:replace-resource", "xn:drop-resource");
          assertEquals(List.of("first"), xmlResources(store), "a refused call writes nothing");
        }
      }
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"42", "<message/>"})
  void xmlCommitMessagesRejectOtherKindsBeforeAnyEffect(final String message) {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        for (final String name : List.of("store", "load")) {
          for (final String timestamp : List.of("", ",xs:dateTime('2026-11-24T00:00:00Z')")) {
            final String input = name.equals("store")
                ? "<a/>"
                : "'file:///absent.xml'";
            final QueryException refused = assertThrows(QueryException.class,
                () -> run(chain, context, "xn:" + name + "('db','added'," + input + "," + message + timestamp + ")"));
            assertTrue(refused.toString().contains("XPTY0004"));
            assertEquals(List.of("first"), xmlResources(store));
          }
        }
      }
    });
  }

  @ParameterizedTest
  @CsvSource({"store,true", "store,false", "load,true", "load,false"})
  void legacyXmlMessageArgumentsAreRefusedDuringCompilation(final String name, final boolean flag) {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
        final String input = name.equals("store")
            ? "<a/>"
            : "'file:///absent.xml'";
        final QueryException refused = assertThrows(QueryException.class,
            () -> new Query(chain, "xn:" + name + "('db','added'," + input + ",fn:" + flag + "(),'message')"));
        assertNamesTheReplacements(refused, "xn:replace-resource", "xn:drop-resource");
        assertEquals(List.of("first"), xmlResources(store));
      }
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"store", "load"})
  void invalidXmlTimestampsAreRefusedBeforeAnyEffect(final String name) {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        final String input = name.equals("store")
            ? "<a/>"
            : "'file:///absent.xml'";
        for (final String timestamp : List.of("'message'", "()", "42",
            "(xs:dateTime('2024-01-01T00:00:00Z'), xs:dateTime('2024-01-02T00:00:00Z'))")) {
          final QueryException refused = assertThrows(QueryException.class,
              () -> run(chain, context, "xn:" + name + "('db','added'," + input + ",'message'," + timestamp + ")"));
          assertTrue(refused.toString().contains("XPTY0004"), refused.toString());
          assertEquals(List.of("first"), xmlResources(store));
        }
      }
    });
  }

  /** The public function interface reports the migration error before inspecting XML or a URI. */
  @ParameterizedTest
  @ValueSource(strings = {"store", "load"})
  void embeddedXmlCallsRefuseTheRetiredFlagBeforeAnyEffect(final String name) {
    withXmlDatabase(store -> {
      try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        final Sequence input = name.equals("store")
            ? store.lookup("db").getDocument("first")
            : new Str(directory.resolve("absent.xml").toUri().toString());
        final Sequence[] arguments = {new Str("db"), new Str("added"), input, Bool.TRUE};
        final QueryException refused = assertThrows(QueryException.class, () -> {
          if (name.equals("store")) {
            new Store().execute(null, context, arguments);
          } else {
            new Load().execute(null, context, arguments);
          }
        });
        assertNamesTheReplacements(refused, "xn:replace-resource", "xn:drop-resource");
        assertEquals(List.of("first"), xmlResources(store), "a refused call writes nothing");
      }
    });
  }

  /** A fourth argument that is neither an options object nor the retired flag is a type error. */
  @ParameterizedTest
  @ValueSource(strings = {"jn:store('db','added','{\"v\":1}','not-an-object')", "jn:store('db','added','{\"v\":1}',42)",
      "jn:load('db','added','{\"v\":1}','not-an-object')"})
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
        final QueryException refused = assertThrows(QueryException.class,
            () -> run(chain, context, "let $flag := (1 = 1) return jn:store('db','added','{\"v\":1}',$flag)"));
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

  /** The flag-free XML forms preserve optional metadata for store and file-based load. */
  @ParameterizedTest
  @ValueSource(strings = {"store", "load"})
  void xmlOptionalArgumentsPersistTheSpecifiedCommitMetadata(final String function) throws Exception {
    final Path source = Files.writeString(directory.resolve("input.xml"), "<v>added</v>");
    final String input = function.equals("store")
        ? "<v>added</v>"
        : "'" + source.toUri() + "'";
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        run(chain, context, "xn:" + function + "('db','message'," + input + ",'added')");
        run(chain, context,
            "xn:" + function + "('db','stamped'," + input + ",'stamped',xs:dateTime('2024-01-01T00:00:00Z'))");
        run(chain, context,
            "xn:" + function + "('db','untyped'," + input + ",'untyped',<timestamp>2024-01-01T00:00:00Z</timestamp>)");
        final var database = store.lookup("db").getDatabase();
        try (final var session = database.beginResourceSession("untyped")) {
          assertEquals("untyped", session.getHistory().getFirst().getCommitMessage().orElseThrow());
          assertEquals(Instant.parse("2024-01-01T00:00:00Z"), session.getHistory().getFirst().getRevisionTimestamp());
        }
        try (final var session = database.beginResourceSession("message")) {
          assertEquals("added", session.getHistory().getFirst().getCommitMessage().orElseThrow());
        }
        try (final var session = database.beginResourceSession("stamped")) {
          assertEquals("stamped", session.getHistory().getFirst().getCommitMessage().orElseThrow());
          assertEquals(Instant.parse("2024-01-01T00:00:00Z"), session.getHistory().getFirst().getRevisionTimestamp());
        }
      }
    });
  }

  /** Declaring a default namespace must neither bypass nor broaden the migration refusal. */
  @Test
  void aDeclaredDefaultFunctionNamespaceSelectsTheFunctionFamily() {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        assertEquals("1", run(chain, context, "declare default function namespace 'urn:application'; "
            + "declare function store($a,$b,$c,$d) { $a }; store(1,2,3,fn:true())"));
        for (final String namespace : List.of("http://jsoniq.org/functions", "https://sirix.io/xml")) {
          final QueryException refused = assertThrows(QueryException.class, () -> new Query(chain,
              "declare default function namespace '" + namespace + "'; store('db','added','ignored',fn:true())"));
          assertNamesTheReplacements(refused, namespace.equals("http://jsoniq.org/functions")
              ? "jn:replace-resource"
              : "xn:replace-resource",
              namespace.equals("http://jsoniq.org/functions")
                  ? "jn:drop-resource"
                  : "xn:drop-resource");
        }
      }
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"1 = 1", "1 eq 1", "<a/> is <a/>", "fn:true() and fn:false()", "fn:true() or fn:false()",
      "some $v in (1,2) satisfies $v = 1", "every $v in (1,2) satisfies $v > 0", "1 instance of xs:integer",
      "'1' castable as xs:integer", "fn:true()", "fn:false()", "fn:not(())", "fn:boolean(1)", "fn:exists(1)",
      "fn:empty(())", "1 cast as xs:boolean", "xs:boolean(1)"})
  void booleanExpressionsAreRefusedDuringCompilation(final String expression) {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        for (final String function : List.of("jn:store", "jn:load", "xn:store", "xn:load")) {
          final QueryException refused = assertThrows(QueryException.class, () -> new Query(chain,
              "xquery version '3.1'; " + function + "('db','added','ignored',(" + expression + "))"));
          final boolean json = function.startsWith("jn:");
          assertNamesTheReplacements(refused, json
              ? "jn:replace-resource"
              : "xn:replace-resource",
              json
                  ? "jn:drop-resource"
                  : "xn:drop-resource");
        }
      }
    });
  }

  @Test
  void namespaceIdentityDeterminesWhichFunctionsAreRefused() {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        for (final String name : List.of("store", "load")) {
          assertEquals("1", run(chain, context,
              "declare function local:" + name + "($a,$b,$c,$d) { $a }; local:" + name + "(1,2,3,true())"));
        }
        assertEquals("",
            run(chain, context, "declare function local:true() { {} }; jn:store('db','added','{}',local:true())"));
        for (final String namespace : List.of("http://jsoniq.org/functions", "https://sirix.io/xml")) {
          final QueryException refused = assertThrows(QueryException.class, () -> new Query(chain,
              "declare namespace db = '" + namespace + "'; db:store('db','r','ignored',true())"));
          assertTrue(String.valueOf(refused.getCode()).contains("$create-new"));
        }
      }
    });
  }

  /** Compiling an imported library has the same migration contract as compiling a main module. */
  @Test
  void libraryNamespaceAliasesRetainCompileTimeMigrationErrors() {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        final QueryException refused = assertThrows(QueryException.class,
            () -> chain.compile(
                "module namespace lib = 'urn:library'; declare namespace db = 'http://jsoniq.org/functions'; "
                    + "declare function lib:write() { db:store('db','added','{}',fn:true()) };"));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
      }
    });
  }

  @Test
  void theDefaultFunctionNamespaceUsesBrackitsResolvedFunctionIdentity() {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        final QueryException refused =
            assertThrows(QueryException.class, () -> new Query(chain, "store('db','added','{}',true())"));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
      }
    });
  }

  /** The published JSONiq builtin namespace resolves unprefixed boolean and store functions. */
  @ParameterizedTest
  @ValueSource(strings = {"true()", "boolean(1)"})
  void anExplicitBuiltinDefaultNamespaceKeepsCompileTimeMigrationErrors(final String expression) {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        final QueryException refused =
            assertThrows(QueryException.class, () -> new Query(chain, "declare default function namespace '"
                + Namespaces.DEFAULT_FN_NSURI + "'; store('db','added','{}'," + expression + ")"));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
      }
    });
  }

  @Test
  void localFunctionsAreNotRefusedInAnXmlQuery() {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        for (final String name : List.of("store", "load")) {
          assertEquals("1", run(chain, context,
              "declare function local:" + name + "($a,$b,$c,$d) { $a }; local:" + name + "(1,2,3,true())"));
        }
      }
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"store", "load"})
  void unprefixedObsoleteAritiesHaveTheMigrationMessage(final String name) {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        final QueryException refused =
            assertThrows(QueryException.class, () -> new Query(chain, name + "('db','r','{}',true(),{})"));
        assertNamesTheReplacements(refused, "jn:replace-resource", "jn:drop-resource");
      }
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"1 cast as schema:boolean", "schema:boolean(1)"})
  void booleanTypesAreRecognizedByTheirResolvedNamespace(final String expression) {
    withJsonDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
        for (final String function : List.of("jn:store", "jn:load", "xn:store", "xn:load")) {
          final QueryException refused = assertThrows(QueryException.class,
              () -> new Query(chain, "declare namespace schema = 'http://www.w3.org/2001/XMLSchema'; " + function
                  + "('db','r','ignored',(" + expression + "))"));
          final boolean json = function.startsWith("jn:");
          assertNamesTheReplacements(refused, json
              ? "jn:replace-resource"
              : "xn:replace-resource",
              json
                  ? "jn:drop-resource"
                  : "xn:drop-resource");
        }
      }
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {"1 cast as xs:string", "('message')", "fn:string(1)", "xs:string(1)", "string(1)"})
  void aNonBooleanExpressionStillWorksAsAnXmlCommitMessage(final String expression) {
    withXmlDatabase(store -> {
      try (final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
        run(chain, context, "xn:store('db','added',<v>created</v>," + expression + ")");
        assertTrue(run(chain, context, "xn:doc('db','added')").contains("created"));
      }
    });
  }

  private static void assertNamesTheReplacements(final QueryException refused, final String replace,
      final String drop) {
    final String message = String.valueOf(refused.getMessage()) + " " + String.valueOf(refused.getCode());
    // These are the public migration diagnostic's function names, not implementation source.
    final Set<String> namedFunctions = new HashSet<>();
    final Matcher functions = MIGRATION_FUNCTION_NAMES.matcher(message);
    while (functions.find()) {
      namedFunctions.add(functions.group());
    }
    assertTrue(namedFunctions.contains(replace), "the refusal must name " + replace + ": " + message);
    assertTrue(namedFunctions.contains(replace + "-from"), "the refusal must name " + replace + "-from: " + message);
    assertTrue(namedFunctions.contains(drop), "the refusal must name " + drop + ": " + message);
    assertTrue(message.contains(replace.startsWith("jn:")
        ? "options object"
        : "commit message"), "the refusal must explain the fourth argument: " + message);
    assertTrue(message.contains("$create-new"), "the refusal must name the removed argument: " + message);
  }

  private void withJsonDatabase(final Consumer<BasicJsonDBStore> body) {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory.resolve("json")).build()) {
      try (final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store)) {
        run(chain, context, "jn:store('db','first','{\"v\":\"first\"}')");
      }
      body.accept(store);
    }
  }

  private void withXmlDatabase(final Consumer<BasicXmlDBStore> body) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("xml")).build()) {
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
