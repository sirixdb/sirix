package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * JAPI-314 for the node API and the update expressions: a replacement puts the new nodes in the
 * place of the node it was called for, and touches no other one.
 */
@Verifies("JAPI-314")
final class XmlDBNodeReplacementTest {

  private static final String[] NODES = {"text", "<e/>", "<!--c-->", "<?p i?>"};
  private static final String[][] NEIGHBOURS = {{"", ""}, {"<l/>", ""}, {"", "<r/>"}, {"<l/>", "<r/>"},
      {"left", "right"}, {"left", ""}, {"", "right"}, {"<!--l-->", "right"}, {"left", "<!--r-->"}};

  /** How the content reaches the call. */
  private enum Form {
    KIND, NODE, PARSER
  }

  @TempDir
  Path directory;

  private BasicXmlDBStore store;

  private SirixCompileChain chain;

  @BeforeEach
  void setUp() {
    store = BasicXmlDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithNodeStore(store);
  }

  @AfterEach
  void tearDown() {
    chain.close();
    store.close();
  }

  /** Every kind is replaced by every kind in every neighbourhood, in one writer that rolls back. */
  @ParameterizedTest
  @EnumSource(Form.class)
  void aNodeIsReplacedWhereItStands(final Form form) {
    for (final String[] neighbours : NEIGHBOURS) {
      for (final String target : NODES) {
        if (target.equals("text") && (neighbours[0] + neighbours[1]).matches("left.*|.*right")) {
          continue;
        }
        final String stored = "<x>" + neighbours[0] + target + neighbours[1] + "</x>";
        update("xn:store('db','r',<x>" + neighbours[0] + target + neighbours[1] + "</x>)");
        for (final String content : NODES) {
          final Node<?> constructed = constructed(content);
          try (final XmlNodeTrx writer = session().beginNodeTrx()) {
            writer.moveToFirstChild();
            writer.moveToFirstChild();
            if (!neighbours[0].isEmpty()) {
              writer.moveToRightSibling();
            }
            final XmlDBNode node = new XmlDBNode(writer, store.lookup("db"));
            final XmlDBNode replaced = switch (form) {
              case KIND -> node.replaceWith(constructed.getKind(), constructed.getName(), constructed.getValue());
              case NODE -> node.replaceWith(constructed);
              case PARSER -> node.replaceWith((NodeSubtreeParser) constructed::parse);
            };
            final String context = content + " into " + stored;
            assertEquals(constructed.getKind(), replaced.getKind(), context);
            writer.commit();
            assertEquals("<x>" + neighbours[0] + content + neighbours[1] + "</x>", document(), context);
            writer.revertTo(session().getMostRecentRevisionNumber() - 1);
            writer.commit();
          }
        }
        store.drop("db");
      }
    }
  }

  /** The nodes around the parent stay, whether the replaced node has a left sibling or not. */
  @ParameterizedTest
  @EnumSource(Form.class)
  void theNodesBesideTheParentAreNotTouched(final Form form) {
    update("xn:store('db','r',<x><b/><a><old/></a><d/></x>)");
    final Node<?> constructed = constructed("<new/>");
    final XmlDBNode old =
        store.lookup("db").getDocument("r").getFirstChild().getFirstChild().getNextSibling().getFirstChild();
    final XmlDBNode replaced = switch (form) {
      case KIND -> old.replaceWith(Kind.ELEMENT, new QNm("new"), null);
      case NODE -> old.replaceWith(constructed);
      case PARSER -> old.replaceWith((NodeSubtreeParser) constructed::parse);
    };
    commit(replaced);
    assertEquals("<x><b/><a><new/></a><d/></x>", document());
  }

  /** A document that is given as a node brings all its nodes, of whatever kind the first one is. */
  @Test
  void aDocumentNodeBringsItsChildren() {
    update("xn:store('db','r',<x>left<old/>right</x>)");
    final Node<?> document = constructed("document { (<!--1-->, <new/>) }");
    final XmlDBNode old = store.lookup("db").getDocument("r").getFirstChild().getFirstChild().getNextSibling();
    final XmlDBNode replaced = old.replaceWith(document);
    assertEquals(Kind.COMMENT, replaced.getKind());
    commit(replaced);
    assertEquals("<x>left<!--1--><new/>right</x>", document());
  }

  /** An attribute gives way to an attribute, given as a kind or as a node. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anAttributeIsReplacedByAnAttribute(final boolean constructed) {
    update("xn:store('db','r',<x><a k='v'><i/></a></x>)");
    final Node<?> source = constructed("<s n='w'/>");
    final XmlDBNode attribute =
        store.lookup("db").getDocument("r").getFirstChild().getFirstChild().getAttribute(new QNm("k"));
    final XmlDBNode replaced = constructed
        ? attribute.replaceWith(source.getAttribute(new QNm("n")))
        : attribute.replaceWith(Kind.ATTRIBUTE, new QNm("n"), new Str("w"));
    assertEquals("w", replaced.getValue().stringValue());
    commit(replaced);
    assertEquals("<x><a n=\"w\"><i/></a></x>", document());
  }

  /** Clause 3: an attribute and a node of another kind cannot replace each other. */
  @ParameterizedTest
  @CsvSource({"true,ELEMENT", "true,TEXT", "true,NAMESPACE", "false,ATTRIBUTE", "false,NAMESPACE", "false,DOCUMENT"})
  void aNodeThatDoesNotFitIsRefused(final boolean attribute, final Kind kind) {
    update("xn:store('db','r',<x><a k='v'><i/></a></x>)");
    final XmlDBNode element = store.lookup("db").getDocument("r").getFirstChild().getFirstChild();
    final XmlDBNode target = attribute
        ? element.getAttribute(new QNm("k"))
        : element.getFirstChild();
    assertThrows(IllegalStateException.class, () -> target.replaceWith(kind, new QNm("n"), new Str("w")));
    assertFalse(session().hasRunningNodeWriteTrx());
    assertEquals("<x><a k=\"v\"><i/></a></x>", document());
  }

  /** The update expression, below an element and at the top level. */
  @Test
  void anUpdateExpressionReplacesTheNode() {
    update("xn:store('db','r',<x>left<old/>right</x>)");
    update("insert node <!--c--> before xn:doc('db','r')/x");
    update("replace node xn:doc('db','r')/x/old with <new/>");
    assertEquals("<!--c--><x>left<new/>right</x>", document());
    update("replace node xn:doc('db','r')/x/new with text { '-' }");
    assertEquals("<!--c--><x>left-right</x>", document());
    update("replace node xn:doc('db','r')/x/text() with 'other'");
    assertEquals("<!--c--><x>other</x>", document());
    update("replace node xn:doc('db','r')/x with <y k='v'>z</y>");
    assertEquals("<!--c--><y k=\"v\">z</y>", document());
    update("replace node xn:doc('db','r')/y with (<!--1-->, <x/>, <!--2-->)");
    assertEquals("<!--c--><!--1--><x/><!--2-->", document());
  }

  private static void commit(final XmlDBNode node) {
    try (final XmlNodeTrx writer = (XmlNodeTrx) node.getTrx()) {
      writer.commit();
    }
  }

  private Node<?> constructed(final String content) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      return (Node<?>) new Query(chain, content.matches("(?s)(<|document ).*")
          ? content
          : "text { '" + content + "' }").evaluate(context);
    }
  }

  private void update(final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      new Query(chain, query).execute(context);
    }
  }

  private String document() {
    return XmlStoredDocument.text(session(), session().getMostRecentRevisionNumber());
  }

  private XmlResourceSession session() {
    return store.lookup("db").getDatabase().beginResourceSession("r");
  }
}
