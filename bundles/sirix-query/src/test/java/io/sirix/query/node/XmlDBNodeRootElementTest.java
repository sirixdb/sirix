package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.DocumentException;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.node.parser.DocumentParser;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.exception.SirixUsageException;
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
import org.mockito.InOrder;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * JAPI-304 for the node API of the query module: no call makes a second root element, whether it
 * takes a node kind, a node or a parser, and a call that fails releases the writer it opened.
 */
@Verifies("JAPI-304")
final class XmlDBNodeRootElementTest {

  private static final String DOC = "xn:doc('db','r')";
  private static final QNm NAME = new QNm("s");

  /** What a call inserts: each form is an element {@code <s/>}. */
  private enum Form {
    KIND, NODE, PARSER
  }

  /** Where a call inserts, relative to the document node or to its first child. */
  private enum Place {
    APPEND, PREPEND, BEFORE, AFTER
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

  /** Clauses 1, 2, 3 and 5: a node of a reader opens the writer itself and releases it. */
  @ParameterizedTest
  @EnumSource(Form.class)
  void aSecondRootElementIsRefusedAndTheWriterIsReleased(final Form form) {
    storeWithNeighbours();
    final String document = document();
    final int revision = mostRecentRevision();
    final Node<?> element = constructed();
    for (final Place place : Place.values()) {
      final XmlDBNode node = store.lookup("db").getDocument("r");
      assertThrows(IllegalStateException.class, () -> insert(node, place, form, element), place.name());
      assertFalse(session().hasRunningNodeWriteTrx(), place.name());
      assertEquals("c", node.getFirstChild().getValue().stringValue(), "the node of the reader is still there");
      try (final XmlNodeTrx writer = session().beginNodeTrx()) {
        assertEquals(revision + 1, writer.getRevisionNumber(), place.name());
      }
    }
    assertEquals(revision, mostRecentRevision());
    assertEquals(document, document());
  }

  /** Clause 3: a node of a writer leaves the writer and what is pending in it to its owner. */
  @ParameterizedTest
  @EnumSource(Form.class)
  void aSecondRootElementIsRefusedAndTheWriterOfTheCallerGoesOn(final Form form) {
    storeWithNeighbours();
    final Node<?> element = constructed();
    try (final XmlNodeTrx writer = session().beginNodeTrx()) {
      assertTrue(writer.moveToFirstChild());
      writer.insertPIAsLeftSibling("p", "pending");
      for (final Place place : Place.values()) {
        assertTrue(writer.moveToDocumentRoot());
        final XmlDBNode node = new XmlDBNode(writer, store.lookup("db"));
        assertThrows(IllegalStateException.class, () -> insert(node, place, form, element), place.name());
        final XmlDBNode reader = store.lookup("db").getDocument("r");
        assertThrows(IllegalStateException.class, () -> insert(reader, place, form, element), place.name());
      }
      writer.commit();
    }
    assertEquals("<?p pending?><!--c--><r><a/></r><?q y?>", document());
  }

  /** Clause 1: a document without a root element takes one from every call. */
  @ParameterizedTest
  @CsvSource({"APPEND,<!--c--><?q y?><s/>", "PREPEND,<s/><!--c--><?q y?>", "BEFORE,<s/><!--c--><?q y?>",
      "AFTER,<!--c--><s/><?q y?>"})
  void aDocumentWithoutARootElementTakesOne(final Place place, final String expected) {
    storeWithNeighbours();
    update("delete node " + DOC + "/r");
    final int old = mostRecentRevision();
    for (final Form form : Form.values()) {
      final Node<?> element = constructed();
      final XmlDBNode inserted = insert(store.lookup("db").getDocument("r"), place, form, element);
      try (final XmlNodeTrx writer = (XmlNodeTrx) inserted.getTrx()) {
        assertEquals(NAME, writer.getName(), "the call returns the new element");
        writer.commit();
      }
      assertEquals(expected, document(), form.name());
      try (final XmlNodeTrx writer = session().beginNodeTrx()) {
        writer.revertTo(old);
        writer.commit();
      }
    }
  }

  /** Clause 4: the root element gives way to the new one, alone and beside comments. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theRootElementIsReplacedByEveryForm(final boolean comments) {
    if (comments) {
      storeWithNeighbours();
    } else {
      update("xn:store('db','r',<r><a/></r>)");
    }
    final String expected = document().replace("<r><a/></r>", "<s/>");
    final int old = mostRecentRevision();
    for (final Form form : Form.values()) {
      final Node<?> element = constructed();
      final XmlDBNode root = rootElement(store.lookup("db").getDocument("r"));
      final XmlDBNode replaced = replace(root, form, element);
      try (final XmlNodeTrx writer = (XmlNodeTrx) replaced.getTrx()) {
        assertEquals(NAME, replaced.getName());
        writer.commit();
      }
      assertEquals(expected, document(), form.name());
      try (final XmlNodeTrx writer = session().beginNodeTrx()) {
        writer.revertTo(old);
        writer.commit();
      }
    }
  }

  /** Clauses 4 and 5: content that breaks off after the root element is gone commits nothing. */
  @Test
  void aReplacementThatBreaksOffCommitsNothing() {
    storeWithNeighbours();
    final String document = document();
    final int revision = mostRecentRevision();
    final IllegalStateException cause = new IllegalStateException("the content breaks off");
    final NodeSubtreeParser broken = handler -> {
      handler.startElement(NAME);
      // No commit gets in between, not even one of the content itself.
      assertThrows(SirixUsageException.class, () -> session().getNodeTrx().orElseThrow().commit());
      throw cause;
    };

    final XmlDBNode root = rootElement(store.lookup("db").getDocument("r"));
    assertSame(cause, assertThrows(IllegalStateException.class, () -> root.replaceWith(broken)));
    assertFalse(session().hasRunningNodeWriteTrx());

    try (final XmlNodeTrx writer = session().beginNodeTrx()) {
      final XmlDBNode own = rootElement(new XmlDBNode(writer, store.lookup("db")));
      assertSame(cause, assertThrows(IllegalStateException.class, () -> own.replaceWith(broken)));
      assertThrows(SirixUsageException.class, writer::commit);
      writer.rollback();
    }
    assertEquals(revision, mostRecentRevision());
    assertEquals(document, document());
  }

  /** Clause 5 for a failure that no refusal is, and for a writer that cannot be rolled back. */
  @Test
  void theFailureIsReportedWhenTheRollbackFailsToo() {
    storeWithNeighbours();
    final AssertionError cause = new AssertionError("the content breaks off");
    final NodeSubtreeParser broken = handler -> {
      final XmlNodeTrx writer = session().getNodeTrx().orElseThrow();
      writer.rollback();
      writer.close();
      throw cause;
    };
    final XmlDBNode node = store.lookup("db").getDocument("r");
    assertSame(cause, assertThrows(AssertionError.class, () -> node.append(broken)));
    assertEquals(1, cause.getSuppressed().length, "the failure of the rollback is attached");
    assertFalse(session().hasRunningNodeWriteTrx());
  }

  /** Clause 5 for every form of a replacement and for a new attribute: a failure ends the writer. */
  @ParameterizedTest
  @ValueSource(strings = {"kind", "node", "parser", "attribute"})
  void aReplacementThatIsRefusedReleasesItsWriter(final String form) {
    storeWithNeighbours();
    final String document = document();
    final Node<?> element = constructed();
    final XmlDBNode comment = store.lookup("db").getDocument("r").getFirstChild();
    assertThrows(RuntimeException.class, () -> {
      switch (form) {
        case "kind" -> comment.replaceWith(Kind.ELEMENT, NAME, null);
        case "node" -> comment.replaceWith(element);
        case "parser" -> comment.replaceWith(new DocumentParser("<s/>"));
        default -> comment.setAttribute(element);
      }
    });
    assertFalse(session().hasRunningNodeWriteTrx());
    assertEquals(document, document());
  }

  /** A call on a node of an older revision changes that revision, not the newest one. */
  @Test
  void aCallOnAnOlderRevisionStartsFromThatRevision() {
    update("xn:store('db','r',<r><a/></r>)");
    final int revision = mostRecentRevision();
    update("insert node <late/> into " + DOC + "/r");
    final XmlDBNode old = store.lookup("db").getDocument("r", revision).getFirstChild();
    final XmlDBNode inserted = old.getFirstChild().append(Kind.ELEMENT, NAME, null);
    try (final XmlNodeTrx writer = (XmlNodeTrx) inserted.getTrx()) {
      writer.commit();
    }
    assertEquals("<r><a><s/></a></r>", document());
  }

  /** Clause 5 when the call fails before its first change. */
  @Test
  void aWriterThatCannotShowTheRevisionOfTheNodeIsReleased() {
    final XmlNodeReadOnlyTrx reader = mock(XmlNodeReadOnlyTrx.class);
    final XmlResourceSession resource = mock(XmlResourceSession.class);
    final XmlNodeTrx writer = mock(XmlNodeTrx.class);
    final SirixUsageException cause = new SirixUsageException("no such revision");
    when(reader.getResourceSession()).thenReturn(resource);
    when(resource.getResourceConfig()).thenReturn(ResourceConfiguration.newBuilder("r").build());
    when(reader.getRevisionNumber()).thenReturn(1);
    when(reader.moveTo(anyLong())).thenReturn(true);
    when(resource.getMostRecentRevisionNumber()).thenReturn(2);
    when(resource.beginNodeTrx()).thenReturn(writer);
    when(writer.revertTo(1)).thenThrow(cause);
    final XmlDBNode node = new XmlDBNode(reader, mock(XmlDBCollection.class));
    assertSame(cause, assertThrows(SirixUsageException.class, () -> node.append(Kind.ELEMENT, NAME, null)));
    final InOrder order = inOrder(writer);
    order.verify(writer).rollback();
    order.verify(writer).close();
  }

  /** Only a node of an older revision takes the document back to it. */
  @Test
  void aCallOnTheNewestRevisionRevertsNothing() {
    final XmlNodeReadOnlyTrx reader = mock(XmlNodeReadOnlyTrx.class);
    final XmlResourceSession resource = mock(XmlResourceSession.class);
    final XmlNodeTrx writer = mock(XmlNodeTrx.class);
    when(reader.getResourceSession()).thenReturn(resource);
    when(resource.getResourceConfig()).thenReturn(ResourceConfiguration.newBuilder("r").build());
    when(reader.getRevisionNumber()).thenReturn(2);
    when(reader.moveTo(anyLong())).thenReturn(true);
    when(resource.getMostRecentRevisionNumber()).thenReturn(2);
    when(resource.beginNodeTrx()).thenReturn(writer);
    when(writer.getResourceSession()).thenReturn(resource);
    when(writer.moveTo(anyLong())).thenReturn(true);
    new XmlDBNode(reader, mock(XmlDBCollection.class)).append(Kind.ELEMENT, NAME, null);
    verify(writer).insertElementAsFirstChild(NAME);
    verify(writer, never()).revertTo(anyInt());
  }

  /** Clause 5 for a node that cannot be stored where the call puts it. */
  @ParameterizedTest
  @ValueSource(strings = {"append", "prepend", "insertBefore", "insertAfter", "setAttribute", "deleteAttribute"})
  void aCallWhoseNodeDoesNotFitReleasesItsWriter(final String call) {
    storeWithNeighbours();
    final String document = document();
    final XmlDBNode node = store.lookup("db").getDocument("r");
    final QNm name = new QNm("k");
    final Str value = new Str("v");
    assertThrows(RuntimeException.class, () -> {
      switch (call) {
        case "append" -> node.append(Kind.ATTRIBUTE, name, value);
        case "prepend" -> node.prepend(Kind.ATTRIBUTE, name, value);
        case "insertBefore" -> node.getFirstChild().insertBefore(Kind.ATTRIBUTE, name, value);
        case "insertAfter" -> node.getFirstChild().insertAfter(Kind.ATTRIBUTE, name, value);
        case "setAttribute" -> node.getFirstChild().setAttribute(name, value);
        default -> node.getFirstChild().deleteAttribute(name);
      }
    });
    assertFalse(session().hasRunningNodeWriteTrx());
    assertEquals(document, document());
  }

  /** Clause 2: an existing resource takes another document only while it has no root element. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aDocumentIsAddedToAnExistingResourceOnlyWithoutARootElement(final boolean bulkImport) {
    storeWithNeighbours();
    final String before = document();
    final int revision = mostRecentRevision();
    assertThrows(IllegalStateException.class, () -> addToExistingResource(bulkImport, "<s/>"));
    assertFalse(session().hasRunningNodeWriteTrx());
    assertEquals(revision, mostRecentRevision(), "a refused document commits nothing");
    assertEquals(before, document());

    update("delete node " + DOC + "/r");
    addToExistingResource(bulkImport, "<s/>");
    assertEquals("<s/><!--c--><?q y?>", document());
  }

  /** Clause 5: a document that breaks off leaves no writer behind and no part of itself. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aDocumentThatBreaksOffLeavesAnExistingResourceAsItWas(final boolean bulkImport) {
    storeWithNeighbours();
    update("delete node " + DOC + "/r");
    final XmlDBCollection collection = store.lookup("db");
    final DocumentException cause = new DocumentException("broken off");
    final NodeSubtreeParser broken = handler -> {
      handler.startElement(NAME);
      throw cause;
    };
    assertSame(cause, assertThrows(DocumentException.class, () -> {
      if (bulkImport) {
        collection.importResource("r", broken, null, null);
      } else {
        collection.add("r", broken);
      }
    }));
    assertFalse(session().hasRunningNodeWriteTrx());
    assertEquals("<!--c--><?q y?>", document());
  }

  /** The caller learns why the document broke off, also when the writer cannot be rolled back. */
  @Test
  void theFailureOfADocumentIsReportedWhenTheRollbackFailsToo() {
    storeWithNeighbours();
    final IllegalStateException cause = new IllegalStateException("broken off");
    final NodeSubtreeParser broken = handler -> {
      final XmlNodeTrx writer = session().getNodeTrx().orElseThrow();
      writer.rollback();
      writer.close();
      throw cause;
    };
    final XmlDBCollection collection = store.lookup("db");
    assertSame(cause, assertThrows(IllegalStateException.class, () -> collection.add("r", broken)));
    assertEquals(1, cause.getSuppressed().length, "the failure of the rollback is attached");
    assertEquals("<!--c--><r><a/></r><?q y?>", document());
  }

  /** Clauses 2 and 3 for the update expressions of a query. */
  @ParameterizedTest
  @ValueSource(strings = {"insert node <s/> before $doc/r", "insert node <s/> after $doc/r",
      "insert node <s/> before $doc/comment()", "insert node <s/> after $doc/processing-instruction()",
      "insert node <s/> into $doc", "insert node <s/> as first into $doc", "insert node <s/> as last into $doc"})
  void anUpdateExpressionCannotMakeASecondRootElement(final String expression) {
    storeWithNeighbours();
    final String document = document();
    final int revision = mostRecentRevision();
    assertThrows(IllegalStateException.class, () -> update(expression.replace("$doc", DOC)));
    assertEquals(revision, mostRecentRevision());
    assertEquals(document, document());
    update("delete node " + DOC + "/r/a");
    assertEquals("<!--c--><r/><?q y?>", document());
  }

  private XmlDBNode insert(final XmlDBNode node, final Place place, final Form form, final Node<?> element) {
    return switch (place) {
      case APPEND -> switch (form) {
        case KIND -> node.append(Kind.ELEMENT, NAME, null);
        case NODE -> node.append(element);
        case PARSER -> node.append(new DocumentParser("<s/>"));
      };
      case PREPEND -> switch (form) {
        case KIND -> node.prepend(Kind.ELEMENT, NAME, null);
        case NODE -> node.prepend(element);
        case PARSER -> node.prepend(new DocumentParser("<s/>"));
      };
      case BEFORE -> switch (form) {
        case KIND -> node.getFirstChild().insertBefore(Kind.ELEMENT, NAME, null);
        case NODE -> node.getFirstChild().insertBefore(element);
        case PARSER -> node.getFirstChild().insertBefore(new DocumentParser("<s/>"));
      };
      case AFTER -> switch (form) {
        case KIND -> node.getFirstChild().insertAfter(Kind.ELEMENT, NAME, null);
        case NODE -> node.getFirstChild().insertAfter(element);
        case PARSER -> node.getFirstChild().insertAfter(new DocumentParser("<s/>"));
      };
    };
  }

  private static XmlDBNode replace(final XmlDBNode node, final Form form, final Node<?> element) {
    return switch (form) {
      case KIND -> node.replaceWith(Kind.ELEMENT, NAME, null);
      case NODE -> node.replaceWith(element);
      case PARSER -> node.replaceWith(new DocumentParser("<s/>"));
    };
  }

  private static XmlDBNode rootElement(final XmlDBNode document) {
    XmlDBNode node = document.getFirstChild();
    while (node.getKind() != Kind.ELEMENT) {
      node = node.getNextSibling();
    }
    return node;
  }

  private void addToExistingResource(final boolean bulkImport, final String content) {
    final XmlDBCollection collection = store.lookup("db");
    if (bulkImport) {
      collection.importResource("r", new DocumentParser(content), null, null);
    } else {
      collection.add("r", new DocumentParser(content)).getTrx().close();
    }
  }

  private Node<?> constructed() {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      return (Node<?>) new Query(chain, "<s/>").evaluate(context);
    }
  }

  /** Stores {@code <r><a/></r>} with a comment before and an instruction after it. */
  private void storeWithNeighbours() {
    update("xn:store('db','r',<r><a/></r>)");
    update("insert node <!--c--> before " + DOC + "/r");
    update("insert node <?q y?> after " + DOC + "/r");
  }

  private void update(final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      new Query(chain, query).execute(context);
    }
  }

  private String document() {
    return XmlStoredDocument.text(session(), mostRecentRevision());
  }

  private int mostRecentRevision() {
    return session().getMostRecentRevisionNumber();
  }

  private XmlResourceSession session() {
    return store.lookup("db").getDatabase().beginResourceSession("r");
  }
}
