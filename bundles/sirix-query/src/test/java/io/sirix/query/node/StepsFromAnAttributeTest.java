package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * QRY-810: what follows an attribute begins with the children of its element, and what precedes it
 * is what precedes its element, in every kind of query that can take these steps.
 */
@Verifies("QRY-810")
final class StepsFromAnAttributeTest {

  /**
   * In document order: comment 1, r 2, a 3 (i), b 4, text one 5, c 6 (i, j), text two 7, d 8 (i), b 9
   * (i).
   */
  private static final String DOCUMENT =
      "<!--z--><r><a i=\"1\"><b>one</b></a><c i=\"2\" j=\"x\">two</c><d i=\"3\"/><b i=\"4\"/></r>";

  @TempDir
  Path directory;

  private BasicXmlDBStore store(final boolean deweyIds) {
    return BasicXmlDBStore.newBuilder()
                          .location(directory)
                          .storageType(StorageType.FILE_CHANNEL)
                          .storeDeweyIds(deweyIds)
                          .build();
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', value = {
      // The element's own content comes first, then what follows the element.
      "$d//a/@i/following::node() | b one c two d b", "$d//a/@i/following::* | b c d b", "$d//a/@i/following::b | b b",
      "$d//a/@i/following::text() | one two", "$d//c/@i/following::node() | two d b",
      "$d//c/@j/following::node() | two d b", "$d//d/@i/following::node() | b", "$d/r/b/@i/following::node() | ''",
      "$d//a/@i/following::d | d", "$d//a/@i/following::element(b) | b b", "$d//a/@i/following::b[?$$/@i eq '4'] | b",
      "$d//a/@i/following::b/text() | one", "$d//a/@i/following::*/@i/following::b | b",
      "$d//a/@i/following::b/descendant-or-self::node() | b one b",
      // Of several attributes: each node once, in document order.
      "$d//@i/following::* | b c d b", "$d//@i/following::*/descendant-or-self::b | b b",
      "$d//c/@*/following::node() | two d b",
      // Attributes are on neither axis, and the element of the attribute precedes nothing of it.
      "$d//a/@i/following::attribute() | ''", "$d//c/@i/preceding::attribute() | ''", "$d//a/@i/preceding::node() | z",
      "$d//a/@i/preceding::* | ''", "$d//c/@i/preceding::node() | z a b one", "$d//c/@j/preceding::* | a b",
      "$d//c/@j/preceding::c | ''", "$d//d/@i/preceding::node() | z a b one c two", "$d//d/@i/preceding::b | b",
      "$d//d/@i/preceding::text() | one two", "$d//d/@i/preceding::element(c) | c",
      "$d/r/b/@i/preceding::*[?$$/@i eq '2'] | c", "$d//@i/preceding::* | a b c d"})
  void aStepFromAnAttributeAnswersAsXPathSays(final String steps, final String expected) {
    try (final BasicXmlDBStore plain = store(false)) {
      plain.create("plain", "r", new DocumentParser(DOCUMENT));
      assertEquals(expected, names(plain, "plain", steps));
    }
    try (final BasicXmlDBStore dewey = store(true)) {
      dewey.create("dewey", "r", new DocumentParser(DOCUMENT));
      assertEquals(expected, names(dewey, "dewey", steps), "with Dewey IDs");
    }
  }

  /** An index gives out attributes as well; the step is the same from there. */
  @ParameterizedTest
  @ValueSource(strings = {"xn:scan-cas-index($d, 0, '2', true(), '==', '//@i')", "xn:scan-path-index($d, 0, '/r/c/@i')",
      "xn:scan-path-index($d, 0, '//c/@i')"})
  void aStepFromAnAttributeOfAnIndexAnswersTheSame(final String scan) {
    final boolean values = scan.contains("cas");
    try (final BasicXmlDBStore store = store(false)) {
      store.create("index", "r", new DocumentParser(DOCUMENT));
      run(store, "let $d := xn:doc('index','r') let $s := " + (values
          ? "xn:create-cas-index($d, 'xs:string', '//@i')"
          : "xn:create-path-index($d, ('//@i'))") + " return sdb:commit($d)");
      assertEquals("2", run(store, head("index") + "for $a in " + scan + " return string($a)"));
      for (final String[] step : new String[][] {{"following::node()", "two d b"}, {"following::b", "b"},
          {"preceding::node()", "z a b one"}, {"preceding::b", "b"}}) {
        assertEquals(step[1], names(store, "index", "for $a in " + scan + " return $a/" + step[0]));
      }
    }
  }

  private static String head(final String database) {
    return "let $d := xn:doc('" + database + "','r') ";
  }

  private static String names(final BasicXmlDBStore store, final String database, final String nodes) {
    return run(store, head(database) + "for $n in (" + nodes
        + ") return if ($n instance of element()) then local-name($n) else string($n)");
  }

  private static String run(final BasicXmlDBStore store, final String query) {
    final StringWriter output = new StringWriter();
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store);
        final PrintWriter writer = new PrintWriter(output)) {
      new Query(chain, query).serialize(context, writer);
    }
    return output.toString();
  }
}
