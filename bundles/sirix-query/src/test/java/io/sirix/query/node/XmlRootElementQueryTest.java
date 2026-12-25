package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.atomic.Una;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeHandler;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixException;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * JAPI-304 through the query language: the root element of a stored XML document is replaced while
 * comments and processing instructions stand beside it, an element is inserted into a document
 * without a root element, and a second root element is refused by every update expression.
 */
@Verifies("JAPI-304")
final class XmlRootElementQueryTest {

  private static final String DOC = "xn:doc('db','r')";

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

  /** The three statements of the report, then the same with the node after the root element. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {"<!--c--> before|<!--c--><s/>", "<!--c--> after|<s/><!--c-->",
      "<?p x?> before|<?p x?><s/>", "<?p x?> after|<s/><?p x?>"})
  void theRootElementIsReplacedBesideAnotherNode(final String insertion, final String expected) {
    update("xn:store('db','r',<r/>)");
    update("insert node " + insertion + " " + DOC + "/r");
    update("replace node " + DOC + "/r with <s/>");
    assertEquals(expected, document());
  }

  @ParameterizedTest
  @ValueSource(strings = {"<!--c-->,<!--d-->", "<?p x?>,<?q y?>", "<!--c-->,<?q y?>", "<?p x?>,<!--d-->"})
  void theRootElementIsReplacedBetweenTwoNodes(final String misc) {
    final String[] nodes = misc.split(",");
    storeWith(nodes[0], nodes[1]);
    final String around = document();
    final List<Long> keys = XmlStoredDocument.childKeys(session());

    update("replace node " + DOC + "/r with <s k=\"v\">text<t/></s>");

    assertEquals(around.replace("<r><a/></r>", "<s k=\"v\">text<t/></s>"), document());
    final List<Long> after = XmlStoredDocument.childKeys(session());
    assertEquals(3, after.size());
    assertEquals(keys.getFirst(), after.getFirst(), "the node before the root element is the same node");
    assertEquals(keys.getLast(), after.getLast(), "the node after the root element is the same node");
    assertEquals(around, XmlStoredDocument.text(session(), mostRecentRevision() - 1),
        "the earlier revision is unchanged");
  }

  /** The content of one replacement may bring nodes of its own around the new root element. */
  @Test
  void theRootElementIsReplacedByASequenceWithOneElement() {
    storeWith("<!--c-->", "<?q y?>");
    update("replace node " + DOC + "/r with (<!--x-->, <s/>, <?z z?>)");
    assertEquals("<!--c--><!--x--><s/><?z z?><?q y?>", document());
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"<!--c-->|<!--d-->", "<!--c-->|", "|<!--d-->", "<?p x?>|<?q y?>", "<?p x?>|", "|<?q y?>"})
  void theRootElementIsNotReplacedByTwoElements(final String before, final String after) {
    storeWith(before, after);
    assertRefused("replace node " + DOC + "/r with (<s/>, <t/>)");
  }

  /** Clause 3, for each update expression and each node a second root element could stand beside. */
  @ParameterizedTest
  @ValueSource(strings = {"insert node <s/> before $doc/r", "insert node <s/> after $doc/r",
      "insert node <s/> before $doc/comment()", "insert node <s/> after $doc/comment()",
      "insert node <s/> before $doc/processing-instruction()", "insert node <s/> after $doc/processing-instruction()",
      "insert node <s/> into $doc", "insert node <s/> as first into $doc", "insert node <s/> as last into $doc",
      "replace node $doc/comment() with <s/>", "replace node $doc/processing-instruction() with <s/>"})
  void aSecondRootElementIsRefused(final String expression) {
    storeWith("<!--c-->", "<?q y?>");
    assertRefused(expression.replace("$doc", DOC));
    update("delete node " + DOC + "/comment()");
    update("delete node " + DOC + "/processing-instruction()");
    if (expression.contains("/r") || expression.contains("into")) {
      assertRefused(expression.replace("$doc", DOC));
    }
  }

  /** A document without a root element takes one, wherever the expression puts it. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"before $doc/comment()|<s/><!--c--><?q y?>", "after $doc/comment()|<!--c--><s/><?q y?>",
          "before $doc/processing-instruction()|<!--c--><s/><?q y?>",
          "after $doc/processing-instruction()|<!--c--><?q y?><s/>", "into $doc|<!--c--><?q y?><s/>",
          "as first into $doc|<s/><!--c--><?q y?>", "as last into $doc|<!--c--><?q y?><s/>"})
  void anElementIsInsertedIntoADocumentWithoutARootElement(final String place, final String expected) {
    storeWith("<!--c-->", "<?q y?>");
    update("delete node " + DOC + "/r");
    update("insert node <s/> " + place.replace("$doc", DOC));
    assertEquals(expected, document());
    assertRefused("insert node <t/> " + place.replace("$doc", DOC));
  }

  /**
   * Adding a document under the name of an existing resource writes into that resource: refused
   * without a new revision while it has a root element, and accepted when it has none.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aDocumentIsAddedToAnExistingResourceOnlyWithoutARootElement(final boolean bulkImport) {
    storeWith("<!--c-->", "");
    final String before = document();
    final int revision = mostRecentRevision();

    assertThrows(IllegalStateException.class, () -> addToExistingResource(bulkImport));
    assertEquals(before, document());
    assertEquals(revision, mostRecentRevision(), "a refused document commits nothing");

    update("delete node " + DOC + "/r");
    addToExistingResource(bulkImport);
    assertEquals("<s/><!--c-->", document());
  }

  private void addToExistingResource(final boolean bulkImport) {
    final XmlDBCollection collection = store.lookup("db");
    if (bulkImport) {
      collection.importResource("r", new DocumentParser("<s/>"), null, null);
    } else {
      collection.add("r", new DocumentParser("<s/>")).getTrx().close();
    }
  }

  /** Clause 5: a query's inserts are applied before its deletes. */
  @Test
  void anInsertBesideARootElementTheSameQueryDeletesIsRefused() {
    storeWith("<!--c-->", "");
    assertRefused("(delete node " + DOC + "/r, insert node <s/> after " + DOC + "/r)");
  }

  /**
   * An update script of {@code xn:diff} that replaces the root element is applied to the old
   * revision.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"<!--c-->|", "|<!--d-->", "<!--c-->|<!--d-->", "<?p x?>|", "|<?q y?>", "<?p x?>|<?q y?>"})
  void aDiffScriptReplacesTheRootElement(final String before, final String after) {
    storeWith(before, after);
    final int old = mostRecentRevision();
    update("replace node " + DOC + "/r with <s k=\"v\"><t/></s>");
    final String expected = document();
    final int changed = mostRecentRevision();
    final String script = evaluateString("xn:diff('db','r'," + old + "," + changed + ")");
    assertTrue(script.contains("replace node"), script);

    update(script);

    assertEquals(changed + 1, mostRecentRevision());
    assertEquals(expected, document());
  }

  /**
   * The node API replaces the root element too: by a constructed node, a parser and a stored node.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"<!--c-->|", "|<!--d-->", "<!--c-->|<!--d-->", "<?p x?>|", "|<?q y?>", "<?p x?>|<?q y?>"})
  void theNodeApiReplacesTheRootElement(final String before, final String after) {
    storeWith(before, after);
    update("xn:store('other','o',<s k=\"v\"><t/></s>)");
    final String expected = document().replace("<r><a/></r>", "<s k=\"v\"><t/></s>");
    final int old = mostRecentRevision();

    for (int form = 0; form < 3; form++) {
      // The end of a query ends the transactions of its store: construct the node first.
      final Node<?> element = constructed("<s k=\"v\"><t/></s>");
      final XmlNodeTrx writer = session().beginNodeTrx();
      final XmlDBNode root = rootElement(writer);
      final XmlDBNode replaced = switch (form) {
        case 0 -> root.replaceWith(element);
        case 1 -> root.replaceWith(new DocumentParser("<s k=\"v\"><t/></s>"));
        default -> root.replaceWith(store.lookup("other").getDocument("o").getFirstChild());
      };
      assertEquals(writer.getNodeKey(), replaced.getNodeKey());
      assertTrue(writer.isElement(), "the cursor is on the new root element");
      assertEquals(new QNm("s"), writer.getName());
      writer.commit();
      writer.close();
      assertEquals(expected, document(), "form " + form);
      restore(old);
    }
  }

  /** A parser's element is refused at every place beside a root element, the first one included. */
  @Test
  void theNodeApiRefusesASecondRootElement() {
    storeWith("<!--c-->", "<?q y?>");
    final String document = document();
    final int revision = mostRecentRevision();
    final Node<?> element = constructed("<s/>");
    final XmlResourceSession session = session();
    for (int form = 0; form < 6; form++) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        final XmlDBNode node = new XmlDBNode(writer, store.lookup("db"));
        final XmlDBNode comment = node.getFirstChild();
        final int chosen = form;
        assertThrows(IllegalStateException.class, () -> {
          switch (chosen) {
            case 0 -> node.prepend(new DocumentParser("<s/>"));
            case 1 -> node.append(new DocumentParser("<s/>"));
            case 2 -> comment.insertBefore(new DocumentParser("<s/>"));
            case 3 -> comment.insertAfter(new DocumentParser("<s/>"));
            case 4 -> comment.replaceWith(new DocumentParser("<s/>"));
            default -> comment.replaceWith(element);
          }
        }, "form " + form);
        writer.rollback();
      }
    }
    assertEquals(revision, mostRecentRevision());
    assertEquals(document, document());
  }

  /**
   * Clause 8: a node of a read transaction opens the writer itself, so a refused call must not leave
   * it behind: the resource can be written again, and the node can still be read.
   */
  @Test
  void aRefusedCallOnAReadNodeReleasesItsWriter() {
    storeWith("<!--c-->", "<?q y?>");
    final String document = document();
    final int revision = mostRecentRevision();
    final Node<?> element = constructed("<s/>");
    for (int form = 0; form < 10; form++) {
      final XmlDBNode node = store.lookup("db").getDocument("r");
      final XmlDBNode comment = node.getFirstChild();
      final int chosen = form;
      assertThrows(IllegalStateException.class, () -> {
        switch (chosen) {
          case 0 -> node.prepend(new DocumentParser("<s/>"));
          case 1 -> node.append(new DocumentParser("<s/>"));
          case 2 -> comment.insertBefore(new DocumentParser("<s/>"));
          case 3 -> comment.insertAfter(new DocumentParser("<s/>"));
          case 4 -> comment.replaceWith(new DocumentParser("<s/>"));
          case 5 -> node.prepend(element);
          case 6 -> node.append(element);
          case 7 -> comment.insertBefore(element);
          case 8 -> comment.insertAfter(element);
          default -> comment.replaceWith(element);
        }
      }, "form " + form);
      assertFalse(session().hasRunningNodeWriteTrx(), "form " + form);
      assertEquals("c", comment.getValue().stringValue(), "the node of the read transaction is still there");
      try (final XmlNodeTrx writer = session().beginNodeTrx()) {
        assertEquals(revision + 1, writer.getRevisionNumber(), "form " + form);
      }
    }
    assertEquals(revision, mostRecentRevision());
    assertEquals(document, document());
  }

  /** Clause 8 for the calls that take a single node or an attribute, which open a writer as well. */
  @ParameterizedTest
  @ValueSource(strings = {"append", "prepend", "insertBefore", "insertAfter", "replaceWith", "setAttribute(node)",
      "setAttribute(name)", "deleteAttribute"})
  void aRefusedSingleNodeOnAReadNodeReleasesTheWriter(final String call) {
    storeWith("<!--c-->", "<?q y?>");
    final String document = document();
    final QNm name = new QNm("k");
    final Str value = new Str("v");
    final Node<?> attribute = constructed("<s k='v'/>").getAttribute(name);
    final XmlDBNode node = store.lookup("db").getDocument("r");
    final XmlDBNode comment = node.getFirstChild();

    assertThrows(RuntimeException.class, () -> {
      switch (call) {
        // An attribute has no place beside or below a node that is no element.
        case "append" -> node.append(Kind.ATTRIBUTE, name, value);
        case "prepend" -> node.prepend(Kind.ATTRIBUTE, name, value);
        case "insertBefore" -> comment.insertBefore(Kind.ATTRIBUTE, name, value);
        case "insertAfter" -> comment.insertAfter(Kind.ATTRIBUTE, name, value);
        case "replaceWith" -> comment.replaceWith(Kind.ATTRIBUTE, name, value);
        case "setAttribute(node)" -> comment.setAttribute(attribute);
        case "setAttribute(name)" -> comment.setAttribute(name, value);
        default -> comment.deleteAttribute(name);
      }
    });

    assertFalse(session().hasRunningNodeWriteTrx());
    session().beginNodeTrx().close();
    assertEquals(document, document());
  }

  /** A single node goes where the call puts it, and the caller commits it with the node it gets. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"append|<!--c--><r><a/></r><?q y?><!--v-->", "prepend|<!--v--><!--c--><r><a/></r><?q y?>",
          "append(node)|<!--c--><r><a/></r><?q y?><!--v-->", "prepend(node)|<!--v--><!--c--><r><a/></r><?q y?>"})
  void aSingleNodeIsPutBelowTheDocument(final String call, final String expected) {
    storeWith("<!--c-->", "<?q y?>");
    final int old = mostRecentRevision();
    final Str value = new Str("v");
    for (final boolean ownWriter : new boolean[] {false, true}) {
      final Node<?> comment = constructed("<!--v-->");
      final XmlDBNode document = ownWriter
          ? new XmlDBNode(session().beginNodeTrx(), store.lookup("db"))
          : store.lookup("db").getDocument("r");
      final XmlDBNode inserted = switch (call) {
        case "append" -> document.append(Kind.COMMENT, null, value);
        case "prepend" -> document.prepend(Kind.COMMENT, null, value);
        case "append(node)" -> document.append(comment);
        default -> document.prepend(comment);
      };
      assertEquals("v", inserted.getValue().stringValue(), "the call returns the new node");
      try (final XmlNodeTrx writer = (XmlNodeTrx) inserted.getTrx()) {
        writer.commit();
      }
      assertEquals(expected, document());
      restore(old);
    }
  }

  /** A node that cannot be stored ends the writer, whose content is then unknown. */
  @Test
  void aSingleNodeThatCannotBeStoredEndsTheWriter() {
    storeWith("", "");
    final XmlNodeTrx writer = mock(XmlNodeTrx.class);
    when(writer.getResourceSession()).thenReturn(session());
    when(writer.moveTo(anyLong())).thenReturn(true);
    final SirixException cause = new SirixException("the node cannot be stored");
    when(writer.insertCommentAsFirstChild("v")).thenThrow(cause);
    final XmlDBNode node = new XmlDBNode(writer, store.lookup("db"));

    final DocumentException failure =
        assertThrows(DocumentException.class, () -> node.append(Kind.COMMENT, null, new Str("v")));

    assertSame(cause, failure.getCause());
    final InOrder order = inOrder(writer);
    order.verify(writer).rollback();
    order.verify(writer).close();
  }

  /** Clause 8: a node the open writer has deleted is refused, and the writer stays with its owner. */
  @Test
  void aCallOnANodeTheOpenWriterDeletedLeavesTheWriterOpen() {
    storeWith("<!--c-->", "");
    final XmlDBNode comment = store.lookup("db").getDocument("r").getFirstChild();
    try (final XmlNodeTrx writer = session().beginNodeTrx()) {
      assertTrue(writer.moveToFirstChild());
      writer.remove();
      assertThrows(DocumentException.class, () -> comment.insertAfter(Kind.COMMENT, null, new Str("v")));
      writer.commit();
    }
    assertEquals("<r><a/></r>", document());
  }

  /** Clause 6: the content of a parser may start with a text, which is then the first new node. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"prepend|<r>x<s/><a/></r>", "append|<r><a/>x<s/></r>", "replaceWith|<r>x<s/></r>"})
  void aParserMayStartWithAText(final String call, final String expected) {
    update("xn:store('db','r',<r><a/></r>)");
    final NodeSubtreeParser content = handler -> {
      handler.text(new Str("x"));
      handler.startElement(new QNm("s"));
      handler.endElement(new QNm("s"));
    };
    for (final boolean ownWriter : new boolean[] {false, true}) {
      final XmlDBNode root = ownWriter
          ? rootElement(session().beginNodeTrx())
          : store.lookup("db").getDocument("r").getFirstChild();
      final XmlDBNode inserted = switch (call) {
        case "prepend" -> root.prepend(content);
        case "append" -> root.append(content);
        default -> root.getFirstChild().replaceWith(content);
      };
      assertEquals(Kind.TEXT, inserted.getKind(), "the call returns the first new node");
      try (final XmlNodeTrx writer = (XmlNodeTrx) inserted.getTrx()) {
        writer.commit();
      }
      assertEquals(expected, document());
      restore(1);
    }
  }

  /**
   * Clause 8: the caller learns why the call failed, also when the writer can no longer be rolled
   * back.
   */
  @Test
  void theFailureOfTheContentIsReportedWhenTheRollbackFailsToo() {
    storeWith("<!--c-->", "");
    final String document = document();
    final IllegalStateException cause = new IllegalStateException("the content breaks off");
    final NodeSubtreeParser content = handler -> {
      final XmlNodeTrx writer = session().getNodeTrx().orElseThrow();
      writer.rollback();
      writer.close();
      throw cause;
    };
    final XmlDBNode node = store.lookup("db").getDocument("r");
    assertSame(cause, assertThrows(IllegalStateException.class, () -> node.append(content)));
    assertEquals(1, cause.getSuppressed().length, "the failure of the rollback is attached");
    assertFalse(session().hasRunningNodeWriteTrx());
    assertEquals(document, document());
  }

  /** Clause 8 for a document that is added to an existing resource. */
  @Test
  void theFailureOfADocumentIsReportedWhenTheRollbackFailsToo() {
    storeWith("<!--c-->", "");
    final String document = document();
    final IllegalStateException cause = new IllegalStateException("the content breaks off");
    final NodeSubtreeParser content = handler -> {
      final XmlNodeTrx writer = session().getNodeTrx().orElseThrow();
      writer.rollback();
      writer.close();
      throw cause;
    };
    final XmlDBCollection collection = store.lookup("db");
    assertSame(cause, assertThrows(IllegalStateException.class, () -> collection.add("r", content)));
    assertEquals(1, cause.getSuppressed().length, "the failure of the rollback is attached");
    assertEquals(document, document());
  }

  /** A writer that was open before the call belongs to its owner, who keeps what is pending in it. */
  @Test
  void aRefusedCallLeavesTheWriterOfItsOwnerOpen() {
    storeWith("<!--c-->", "");
    final XmlDBNode node = store.lookup("db").getDocument("r");
    try (final XmlNodeTrx writer = session().beginNodeTrx()) {
      assertTrue(writer.moveToFirstChild());
      writer.insertPIAsLeftSibling("p", "pending");
      assertThrows(IllegalStateException.class, () -> node.prepend(new DocumentParser("<s/>")));
      assertThrows(IllegalStateException.class, () -> node.getFirstChild().insertAfter(new DocumentParser("<s/>")));
      writer.commit();
    }
    assertEquals("<?p pending?><!--c--><r><a/></r>", document());
  }

  /** The content of a parser may have several top-level nodes, of which the first is no element. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"|", "<!--c-->|", "|<!--d-->", "<!--c-->|<!--d-->", "<?p x?>|", "|<?q y?>", "<?p x?>|<?q y?>"})
  void theNodeApiReplacesTheRootElementBySeveralNodes(final String before, final String after) {
    storeWith(before, after);
    final String document = document();
    final int old = mostRecentRevision();
    for (final boolean instructionFirst : new boolean[] {false, true}) {
      final XmlNodeTrx writer = session().beginNodeTrx();
      final XmlDBNode replaced =
          rootElement(writer).replaceWith((NodeSubtreeParser) handler -> parseSeveral(handler, instructionFirst));
      assertEquals(instructionFirst
          ? Kind.PROCESSING_INSTRUCTION
          : Kind.COMMENT, replaced.getKind(), "the call returns the first new node");
      writer.commit();
      writer.close();
      assertEquals(document.replace("<r><a/></r>", instructionFirst
          ? "<?z z?><!--x--><s/>"
          : "<!--x--><?z z?><s/>"), document());
      restore(old);
    }
  }

  private static void parseSeveral(final NodeSubtreeHandler handler, final boolean instructionFirst) {
    if (instructionFirst) {
      handler.processingInstruction(new QNm("z"), new Str("z"));
    }
    handler.comment(new Str("x"));
    if (!instructionFirst) {
      handler.processingInstruction(new QNm("z"), new Str("z"));
    }
    handler.startElement(new QNm("s"));
    handler.endElement(new QNm("s"));
  }

  /** Clause 6: at each place the node API offers, the nodes of a parser stand together, in order. */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"prepend|<!--x--><?z z?><s/><!--c--><?q y?>", "append|<!--c--><?q y?><!--x--><?z z?><s/>",
          "insertBefore|<!--c--><!--x--><?z z?><s/><?q y?>", "insertAfter|<!--c--><?q y?><!--x--><?z z?><s/>"})
  void theNodesOfAParserStandWhereTheCallPutsThem(final String call, final String expected) {
    storeWith("<!--c-->", "<?q y?>");
    update("delete node " + DOC + "/r");
    final NodeSubtreeParser content = handler -> parseSeveral(handler, false);
    final XmlDBNode document = store.lookup("db").getDocument("r");
    final XmlDBNode instruction = document.getLastChild();
    final XmlDBNode inserted = switch (call) {
      case "prepend" -> document.prepend(content);
      case "append" -> document.append(content);
      case "insertBefore" -> instruction.insertBefore(content);
      default -> instruction.insertAfter(content);
    };
    assertEquals("x", inserted.getValue().stringValue(), "the call returns the first new node");
    try (final XmlNodeTrx writer = (XmlNodeTrx) inserted.getTrx()) {
      writer.commit();
    }
    assertEquals(expected, document());
  }

  /** An empty document takes its root element from every call that puts a node below another one. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theNodeApiPutsARootElementIntoAnEmptyDocument(final boolean append) {
    update("xn:store('db','r',<r/>)");
    update("delete node " + DOC + "/r");
    final XmlDBNode document = store.lookup("db").getDocument("r");
    final XmlDBNode root = append
        ? document.append(new DocumentParser("<s/>"))
        : document.prepend(new DocumentParser("<s/>"));
    try (final XmlNodeTrx writer = (XmlNodeTrx) root.getTrx()) {
      writer.commit();
    }
    assertEquals("<s/>", document());
  }

  /**
   * Clause 6: a replacement by a single node removes the node it was called for, wherever that is.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"0|COMMENT|<!--v--><r><a/></r><?q y?>", "0|PROCESSING_INSTRUCTION|<?n v?><r><a/></r><?q y?>",
          "1|COMMENT|<!--c--><!--v--><?q y?>", "1|ELEMENT|<!--c--><n/><?q y?>", "2|COMMENT|<!--c--><r><a/></r><!--v-->",
          "2|PROCESSING_INSTRUCTION|<!--c--><r><a/></r><?n v?>"})
  void aNodeIsReplacedByASingleNode(final int child, final Kind kind, final String expected) {
    storeWith("<!--c-->", "<?q y?>");
    for (final boolean ownWriter : new boolean[] {false, true}) {
      final int old = mostRecentRevision();
      final XmlDBCollection collection = store.lookup("db");
      final XmlNodeTrx open = ownWriter
          ? session().beginNodeTrx()
          : null;
      XmlDBNode node = (ownWriter
          ? new XmlDBNode(open, collection)
          : collection.getDocument("r")).getFirstChild();
      for (int i = 0; i < child; i++) {
        node = node.getNextSibling();
      }
      final XmlDBNode replaced = node.replaceWith(kind, new QNm("n"), new Str("v"));
      assertEquals(kind, replaced.getKind());
      try (final XmlNodeTrx writer = (XmlNodeTrx) replaced.getTrx()) {
        writer.commit();
      }
      assertEquals(expected, document());
      restore(old);
    }
  }

  /** The value of a text and of an attribute is replaced as well, where the kind stays the same. */
  @Test
  void aTextAndAnAttributeAreReplacedByTheirOwnKind() {
    update("xn:store('db','r',<r k=\"old\">old<a/></r>)");
    final XmlDBNode root = store.lookup("db").getDocument("r").getFirstChild();
    final XmlDBNode text = root.getFirstChild().replaceWith(Kind.TEXT, null, new Str("new"));
    assertEquals("new", text.getValue().stringValue());
    final XmlDBNode attribute =
        root.getAttribute(new QNm("k")).replaceWith(Kind.ATTRIBUTE, new QNm("k"), new Una("new"));
    assertEquals("new", attribute.getValue().stringValue());
    try (final XmlNodeTrx writer = (XmlNodeTrx) attribute.getTrx()) {
      writer.commit();
    }
    assertEquals("<r k=\"new\">new<a/></r>", document());
  }

  /** Clause 8: a refused document commits nothing, and the resource can be written again. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRefusedDocumentReleasesTheWriterOfAnExistingResource(final boolean bulkImport) {
    storeWith("<!--c-->", "");
    final int before = session().getMostRecentRevisionNumber();
    assertThrows(IllegalStateException.class, () -> addToExistingResource(bulkImport));
    assertFalse(session().hasRunningNodeWriteTrx());
    assertEquals(before, session().getMostRecentRevisionNumber());
    update("replace node " + DOC + "/r with <s/>");
    assertEquals("<!--c--><s/>", document());
  }

  /** A document that breaks off after its first node leaves no writer and no part of itself. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aDocumentThatBreaksOffLeavesAnExistingResourceAsItWas(final boolean bulkImport) {
    storeWith("<!--c-->", "");
    update("delete node " + DOC + "/r");
    final XmlDBCollection collection = store.lookup("db");
    final NodeSubtreeParser broken = handler -> {
      handler.startElement(new QNm("s"));
      throw new DocumentException("broken off");
    };
    final DocumentException failure = assertThrows(DocumentException.class, () -> {
      if (bulkImport) {
        collection.importResource("r", broken, null, null);
      } else {
        collection.add("r", broken);
      }
    });
    assertEquals("broken off", failure.getMessage().replaceFirst("^.*: ", ""), "the cause reaches the caller");
    assertFalse(session().hasRunningNodeWriteTrx());
    assertEquals("<!--c-->", document());
    addToExistingResource(bulkImport);
    assertEquals("<s/><!--c-->", document());
  }

  /** Storing a document keeps the nodes around its root element. */
  @Test
  void aStoredDocumentKeepsTheNodesAroundItsRootElement() {
    store.create("db", "r", handler -> {
      handler.comment(new Str("c"));
      handler.processingInstruction(new QNm("p"), new Str("x"));
      handler.startElement(new QNm("r"));
      handler.endElement(new QNm("r"));
      handler.comment(new Str("d"));
    });
    assertEquals("<!--c--><?p x?><r/><!--d-->", document());
    update("replace node " + DOC + "/r with <s/>");
    assertEquals("<!--c--><?p x?><s/><!--d-->", document());
  }

  private void restore(final int revision) {
    try (final XmlNodeTrx writer = session().beginNodeTrx()) {
      writer.revertTo(revision);
      writer.commit();
    }
  }

  private XmlDBNode rootElement(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    while (!writer.isElement()) {
      assertTrue(writer.moveToRightSibling());
    }
    return new XmlDBNode(writer, store.lookup("db"));
  }

  private Node<?> constructed(final String element) {
    return (Node<?>) evaluate(element);
  }

  /** Stores {@code <r><a/></r>} and puts one node before and one after it, each if it is given. */
  private void storeWith(final String before, final String after) {
    update("xn:store('db','r',<r><a/></r>)");
    if (before != null && !before.isEmpty()) {
      update("insert node " + before + " before " + DOC + "/r");
    }
    if (after != null && !after.isEmpty()) {
      update("insert node " + after + " after " + DOC + "/r");
    }
  }

  private void assertRefused(final String query) {
    final String document = document();
    final int revision = mostRecentRevision();
    assertThrows(IllegalStateException.class, () -> update(query), query);
    assertEquals(revision, mostRecentRevision(), "a refused query commits nothing");
    assertEquals(document, document());
  }

  private void update(final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      new Query(chain, query).execute(context);
    }
  }

  private Object evaluate(final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      return new Query(chain, query).evaluate(context);
    }
  }

  private String evaluateString(final String query) {
    return ((Str) evaluate(query)).stringValue();
  }

  private String document() {
    return XmlStoredDocument.text(session(), mostRecentRevision());
  }

  private XmlResourceSession session() {
    return store.lookup("db").getDatabase().beginResourceSession("r");
  }

  private int mostRecentRevision() {
    return session().getMostRecentRevisionNumber();
  }
}
