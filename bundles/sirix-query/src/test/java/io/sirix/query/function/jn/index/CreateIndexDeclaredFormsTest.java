package io.sirix.query.function.jn.index;

import io.brackit.query.Query;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.spec.Verifies;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** An argument that is left out means what the empty sequence means in its place. */
@Verifies("QRY-808")
final class CreateIndexDeclaredFormsTest {

  private static final String XML = "<r a=\"t\"><x>t</x><y b=\"2\"/></r>";

  private static final String JSON = "{\"a\":\"t\",\"b\":[\"t\",{\"a\":1}]}";

  /** r with its attribute, x, y with its attribute. */
  private static final String XML_PATH_SCAN = "count(xn:scan-path-index($d, 0, ()))";

  private static final String XML_NAME_SCAN =
      "count(xn:scan-name-index($d, xn:find-name-index($d, xs:QName('x')), ()))";

  /** The attribute of r and the text of x. */
  private static final String XML_CAS_SCAN = "count(xn:scan-cas-index($d, 0, 't', true(), '==', ()))";

  private static final String JSON_PATH_SCAN = "count(jn:scan-path-index($d, 0, ()))";

  private static final String JSON_NAME_SCAN = "count(jn:scan-name-index($d, jn:find-name-index($d, 'b'), ()))";

  private static final String JSON_CAS_SCAN = "count(jn:scan-cas-index($d, 0, 't', '==', ()))";

  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"xn:create-path-index | ($d) | ($d, ()) | " + XML_PATH_SCAN + " | 5",
          "xn:create-name-index | ($d) | ($d, ()) | " + XML_NAME_SCAN + " | 5",
          "xn:create-cas-index | ($d) | ($d, (), ()) | " + XML_CAS_SCAN + " | 2",
          "xn:create-cas-index | ($d) | ($d, 'string', ()) | " + XML_CAS_SCAN + " | 2",
          "xn:create-cas-index | ($d, 'string') | ($d, 'string', ()) | " + XML_CAS_SCAN + " | 2"})
  void xml(final String function, final String shortForm, final String longForm, final String scan,
      final String expected) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      run(store, null, "xn:store('db', 'short', " + XML + ")");
      run(store, null, "xn:store('db2', 'long', " + XML + ")");
    }
    final String shortDocument = "let $d := xn:doc('db', 'short') ";
    final String longDocument = "let $d := xn:doc('db2', 'long') ";
    final String created = xml(shortDocument + "let $i := " + function + shortForm + " return ($i, sdb:commit($d))");
    assertEquals(xml(longDocument + "let $i := " + function + longForm + " return ($i, sdb:commit($d))"), created);
    assertEquals(expected, xml(shortDocument + "return " + scan));
    assertEquals(expected, xml(longDocument + "return " + scan));
  }

  /** An argument that is given restricts the index, also in a scan that asks for everything. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"xn:create-path-index($d, '/r/x') | " + XML_PATH_SCAN + " | 1",
          "xn:create-name-index($d, xs:QName('x')) | " + XML_NAME_SCAN + " | 1",
          "xn:create-cas-index($d, 'string', '/r/x') | " + XML_CAS_SCAN + " | 1"})
  void xmlRestricted(final String creation, final String scan, final String expected) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      run(store, null, "xn:store('db', 'r', " + XML + ")");
    }
    xml("let $d := xn:doc('db', 'r') let $i := " + creation + " return sdb:commit($d)");
    assertEquals(expected, xml("let $d := xn:doc('db', 'r') return " + scan));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"jn:create-path-index($d, '/a') | " + JSON_PATH_SCAN + " | 1",
          "jn:create-name-index($d, 'b') | " + JSON_NAME_SCAN + " | 1",
          "jn:create-cas-index($d, 'string', '/a') | " + JSON_CAS_SCAN + " | 1"})
  void jsonRestricted(final String creation, final String scan, final String expected) {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      run(null, store, "jn:store('db', 'r', '" + JSON + "')");
    }
    json("let $d := jn:doc('db', 'r') let $i := " + creation + " return sdb:commit($d)");
    assertEquals(expected, json("let $d := jn:doc('db', 'r') return " + scan));
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"jn:create-path-index | ($d) | ($d, ()) | " + JSON_PATH_SCAN,
          "jn:create-name-index | ($d) | ($d, ()) | " + JSON_NAME_SCAN,
          "jn:create-cas-index | ($d) | ($d, (), ()) | " + JSON_CAS_SCAN,
          "jn:create-cas-index | ($d) | ($d, 'string', ()) | " + JSON_CAS_SCAN,
          "jn:create-cas-index | ($d, 'string') | ($d, 'string', ()) | " + JSON_CAS_SCAN})
  void json(final String function, final String shortForm, final String longForm, final String scan) {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      run(null, store, "jn:store('db', 'short', '" + JSON + "')");
      run(null, store, "jn:store('db2', 'long', '" + JSON + "')");
    }
    final String shortDocument = "let $d := jn:doc('db', 'short') ";
    final String longDocument = "let $d := jn:doc('db2', 'long') ";
    final String created = json(shortDocument + "let $i := " + function + shortForm + " return ($i, sdb:commit($d))");
    assertEquals(json(longDocument + "let $i := " + function + longForm + " return ($i, sdb:commit($d))"), created);
    final String expected = switch (function) {
      // a, b and the a below it; for the paths also the array below b.
      case "jn:create-name-index" -> "3";
      case "jn:create-path-index" -> "4";
      default -> "2";
    };
    assertEquals(expected, json(shortDocument + "return " + scan));
    assertEquals(expected, json(longDocument + "return " + scan));
  }

  private String xml(final String query) {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory).build()) {
      return run(store, null, query);
    }
  }

  private String json(final String query) {
    try (final BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      return run(null, store, query);
    }
  }

  private static String run(final @Nullable BasicXmlDBStore nodes, final @Nullable BasicJsonDBStore items,
      final String query) {
    try (final SirixQueryContext context = nodes != null
        ? SirixQueryContext.createWithNodeStore(nodes)
        : SirixQueryContext.createWithJsonStore(items);
        final SirixCompileChain chain = nodes != null
            ? SirixCompileChain.createWithNodeStore(nodes)
            : SirixCompileChain.createWithJsonStore(items)) {
      final StringWriter output = new StringWriter();
      try (final PrintWriter writer = new PrintWriter(output)) {
        new Query(chain, query).serialize(context, writer);
      }
      return output.toString();
    }
  }
}
