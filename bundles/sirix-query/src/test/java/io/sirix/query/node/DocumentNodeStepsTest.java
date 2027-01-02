package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.jdm.Stream;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * A step from a node that has nothing on the axis selects nothing, above all from a document node.
 */
@Verifies("QRY-809")
final class DocumentNodeStepsTest {

  /** Seven nodes without the attributes: the document, a comment, a, b, a text, c and b. */
  private static final String DOCUMENT = "<!--c--><a id=\"1\" k=\"2\"><b id=\"3\">t</b><c/><b id=\"4\"/></a>";

  private static final String JSON = "{\"a\":[1,{\"b\":2}],\"c\":null}";

  /** Steps and the number of nodes that XPath selects with them. */
  private static final String[][] STEPS = {
      // From the document node.
      {"$d/@id", "0"}, {"$d/@*", "0"}, {"$d/attribute::node()", "0"}, {"$d/attribute::attribute(id)", "0"},
      {"$d/parent::node()", "0"}, {"$d/parent::*", "0"}, {"$d/..", "0"}, {"$d/ancestor::node()", "0"},
      {"$d/ancestor-or-self::node()", "1"}, {"$d/self::node()", "1"}, {"$d/self::document-node()", "1"},
      {"$d/following::node()", "0"}, {"$d/preceding::node()", "0"}, {"$d/following-sibling::node()", "0"},
      {"$d/preceding-sibling::node()", "0"}, {"$d/following::b", "0"}, {"$d/preceding::b", "0"},
      {"$d/following-sibling::b", "0"}, {"$d/preceding-sibling::b", "0"}, {"$d/child::node()", "2"},
      {"$d/descendant::node()", "6"}, {"$d/descendant-or-self::node()", "7"},
      // Through the document node, and through every other node without the attribute.
      {"$d//@id", "3"}, {"$d//@k", "1"}, {"$d//@none", "0"}, {"$d//@*", "4"}, {"$d//attribute::attribute(id)", "3"},
      {"$d/descendant-or-self::node()/@id", "3"}, {"$d/comment()/@id", "0"}, {"$d/a/b/text()/@id", "0"},
      {"$d/a/@id/@id", "0"}, {"$d/a/c/@id", "0"}, {"$d/a/@none", "0"}, {"$d/a/@k", "1"},
      // To the document node and along the top level.
      {"$d/a/parent::node()", "1"}, {"$d/comment()/parent::node()", "1"}, {"$d/a/ancestor::node()", "1"},
      {"$d/a/preceding-sibling::node()", "1"}, {"$d/comment()/following-sibling::node()", "1"},
      {"$d/comment()/following::node()", "5"}, {"$d/a/following::node()", "0"}};

  @TempDir
  Path directory;

  private BasicXmlDBStore store(final boolean deweyIds) {
    return BasicXmlDBStore.newBuilder()
                          .location(directory)
                          .storageType(StorageType.FILE_CHANNEL)
                          .storeDeweyIds(deweyIds)
                          .build();
  }

  @TestFactory
  List<DynamicTest> aStepSelectsWhatThereIs() {
    final List<DynamicTest> cases = new ArrayList<>();
    for (final boolean deweyIds : new boolean[] {false, true}) {
      for (final boolean library : new boolean[] {false, true}) {
        for (final String[] step : STEPS) {
          final String name = "steps" + cases.size();
          cases.add(DynamicTest.dynamicTest(step[0] + ", library chain " + library + ", Dewey IDs " + deweyIds, () -> {
            try (final BasicXmlDBStore store = store(deweyIds)) {
              store.create(name, "r", new DocumentParser(DOCUMENT));
              assertEquals(step[1], xml(store, library, name, "count(" + step[0] + ")"));
            }
          }));
        }
      }
    }
    return cases;
  }

  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void theAttributesArriveInDocumentOrder(final boolean deweyIds, final boolean library) {
    try (final BasicXmlDBStore store = store(deweyIds)) {
      store.create("order", "r", new DocumentParser(DOCUMENT));
      assertEquals("1 3 4", xml(store, library, "order", "for $i in $d//@id return string($i)"));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theDocumentNodeHasNothingBesideOrAboveIt(final boolean deweyIds) {
    try (final BasicXmlDBStore store = store(deweyIds)) {
      final XmlDBCollection collection = store.create("api", "r", new DocumentParser(DOCUMENT));
      final XmlDBNode document = collection.getDocument("r");
      assertNull(document.getAttribute(new QNm("id")));
      assertNull(document.getParent());
      assertNull(document.getNextSibling());
      assertNull(document.getPreviousSibling());
      try (final Stream<XmlDBNode> attributes = document.getAttributes()) {
        assertNull(attributes.next());
      }

      final XmlDBNode comment = document.getFirstChild();
      final XmlDBNode root = comment.getNextSibling();
      final XmlDBNode first = root.getFirstChild();
      final XmlDBNode text = first.getFirstChild();
      final XmlDBNode attribute = root.getAttribute(new QNm("id"));
      assertNotNull(attribute);
      assertEquals("1", attribute.getValue().stringValue());
      assertNull(root.getAttribute(new QNm("none")));
      for (final XmlDBNode other : new XmlDBNode[] {comment, text, attribute}) {
        assertNull(other.getAttribute(new QNm("id")));
      }
      final XmlDBNode[] nodes = {document, comment, root, first, text, attribute};
      for (final XmlDBNode one : nodes) {
        for (final XmlDBNode two : nodes) {
          assertEquals(one == attribute && two == root, one.isAttributeOf(two),
              () -> one.getNodeKey() + " of " + two.getNodeKey());
        }
      }
    }
  }

  /** Another document, with the same keys, has other attributes. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anAttributeBelongsToItsDocument(final boolean deweyIds) {
    try (final BasicXmlDBStore store = store(deweyIds)) {
      final XmlDBCollection collection = store.create("two", "r", new DocumentParser(DOCUMENT));
      final XmlDBNode root = collection.getDocument("r").getFirstChild().getNextSibling();
      assertNotNull(collection.add("s", new DocumentParser(DOCUMENT)));
      final XmlDBNode other = collection.getDocument("s").getFirstChild().getNextSibling();
      final XmlNodeReadOnlyTrx trx = other.getTrx();
      assertEquals(root.getNodeKey(), trx.getNodeKey());
      assertFalse(root.getAttribute(new QNm("id")).isAttributeOf(other));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theFunctionsOnAnXmlDocumentNodeAnswerNothing(final boolean library) {
    try (final BasicXmlDBStore store = store(false)) {
      store.create("functions", "r", new DocumentParser(DOCUMENT));
      assertEquals("", xml(store, library, "functions", "sdb:path($d)"));
      assertEquals("/a", xml(store, library, "functions", "sdb:path($d/a)"));
      assertEquals("", xml(store, library, "functions", "sdb:path($d)"));
      assertEquals("0", xml(store, library, "functions", "count((sdb:path($d/a), sdb:path($d))[2])"));
      assertEquals("0", xml(store, library, "functions", "count(sdb:select-parent($d))"));
      assertEquals("0", xml(store, library, "functions", "sdb:nodekey(sdb:select-parent($d/a))"));
      assertEquals("true", xml(store, library, "functions", "empty(sdb:select-parent($d))"));
    }
  }

  @ParameterizedTest
  @CsvSource({"object, false", "object, true", "array, false", "array, true"})
  void theFunctionsOnAJsonDocumentNodeAnswerNothing(final String form, final boolean library) {
    final String json = form.equals("object")
        ? JSON
        : "[" + JSON + "]";
    try (final BasicJsonDBStore store =
        BasicJsonDBStore.newBuilder().location(directory).storageType(StorageType.FILE_CHANNEL).build()) {
      store.create("json", "r", json);
      assertEquals("0", json(store, library, "sdb:nodekey(sdb:select-item($d, 0))"));
      assertEquals("", json(store, library, "sdb:path(sdb:select-item($d, 0))"));
      assertEquals(form.equals("object")
          ? "/a/[]"
          : "/[0]/a/[]",
          json(store, library, "sdb:path(sdb:select-item($d, " + (form.equals("object")
              ? 2
              : 3) + "))"));
      assertEquals("", json(store, library, "sdb:path(sdb:select-item($d, 0))"));
      assertEquals("0", json(store, library, "count(sdb:select-parent(sdb:select-item($d, 0)))"));
      assertEquals("true", json(store, library, "empty(sdb:select-parent(sdb:select-item($d, 0)))"));
      assertEquals("0", json(store, library, "sdb:nodekey(sdb:select-parent($d))"));
    }
  }

  private static String xml(final BasicXmlDBStore store, final boolean library, final String database,
      final String expression) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithNodeStore(store)) {
      return answer(library
          ? new CompileChain()
          : chain, context, "let $d := xn:doc('" + database + "','r') return " + expression);
    }
  }

  private static String json(final BasicJsonDBStore store, final boolean library, final String expression) {
    try (final SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
        final SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store)) {
      return answer(library
          ? new CompileChain()
          : chain, context, "let $d := jn:doc('json','r') return " + expression);
    }
  }

  private static String answer(final CompileChain chain, final SirixQueryContext context, final String query) {
    final StringWriter output = new StringWriter();
    try (final PrintWriter writer = new PrintWriter(output)) {
      new Query(chain, query).serialize(context, writer);
    }
    return output.toString();
  }
}
