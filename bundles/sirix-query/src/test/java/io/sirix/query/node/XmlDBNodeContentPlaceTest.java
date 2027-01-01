package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.node.parser.NodeSubtreeParser;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.access.Databases;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-315 for the calls of the node API that take a parser: the nodes stand together where the
 * call puts them, in the order of the content, whatever kind the first one has.
 */
@Verifies("JAPI-315")
final class XmlDBNodeContentPlaceTest {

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

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"append|a|<r><b/><a><i/><k/>%s</a><d/></r>", "prepend|a|<r><b/><a>%s<i/><k/></a><d/></r>",
          "insertBefore|a|<r><b/>%s<a><i/><k/></a><d/></r>", "insertAfter|a|<r><b/><a><i/><k/></a>%s<d/></r>",
          "append|b|<r><b>%s</b><a><i/><k/></a><d/></r>", "prepend|b|<r><b>%s</b><a><i/><k/></a><d/></r>",
          "insertBefore|b|<r>%s<b/><a><i/><k/></a><d/></r>", "insertAfter|d|<r><b/><a><i/><k/></a><d/>%s</r>"})
  void theContentStandsWhereTheCallPutsIt(final String call, final String anchor, final String expected) {
    for (final boolean writing : new boolean[] {false, true}) {
      putContent(call, anchor, expected, writing);
    }
  }

  /** Calls a node of a read transaction, or one of a writer. */
  private void putContent(final String call, final String anchor, final String expected, final boolean writing) {
    for (final String first : new String[] {"<!--x-->", "<?x y?>", "x", "<x/>"}) {
      update("xn:store('db','r',<r><b/><a><i/><k/></a><d/></r>)");
      XmlDBNode node = store.lookup("db").getDocument("r").getFirstChild().getFirstChild();
      while (!anchor.equals(node.getName().stringValue())) {
        node = node.getNextSibling();
      }
      if (writing) {
        final XmlNodeTrx writer = node.getTrx().getResourceSession().beginNodeTrx();
        writer.moveTo(node.getNodeKey());
        node = new XmlDBNode(writer, store.lookup("db"));
      }
      final NodeSubtreeParser content = handler -> {
        switch (first) {
          case "<!--x-->" -> handler.comment(new Str("x"));
          case "<?x y?>" -> handler.processingInstruction(new QNm("x"), new Str("y"));
          case "x" -> handler.text(new Str("x"));
          default -> {
            handler.startElement(new QNm("x"));
            handler.endElement(new QNm("x"));
          }
        }
        handler.startElement(new QNm("s"));
        handler.text(new Str("t"));
        handler.endElement(new QNm("s"));
        handler.comment(new Str("z"));
      };
      final XmlDBNode inserted = switch (call) {
        case "append" -> node.append(content);
        case "prepend" -> node.prepend(content);
        case "insertBefore" -> node.insertBefore(content);
        default -> node.insertAfter(content);
      };
      assertEquals("s", inserted.getNextSibling().getName().stringValue(), "the call returns the first new node");
      try (final XmlNodeTrx writer = (XmlNodeTrx) inserted.getTrx()) {
        writer.commit();
      }
      try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r")) {
        assertEquals(expected.formatted(first + "<s>t</s><!--z-->"),
            XmlStoredDocument.text(session, session.getMostRecentRevisionNumber()));
      }
      store.drop("db");
    }
  }

  @Test
  void parserContentStaysAheadOfTheFollowingText() {
    update("xn:store('db','r',<r>right</r>)");
    final XmlDBNode root = store.lookup("db").getDocument("r").getFirstChild();
    final XmlDBNode inserted = root.prepend(handler -> {
      handler.text(new Str(" "));
      handler.startElement(new QNm("new"));
      handler.endElement(new QNm("new"));
    });
    try (final XmlNodeTrx writer = (XmlNodeTrx) inserted.getTrx()) {
      writer.commit();
    }
    try (final XmlResourceSession session = store.lookup("db").getDatabase().beginResourceSession("r")) {
      assertEquals("<r> <new/>right</r>", XmlStoredDocument.text(session, session.getMostRecentRevisionNumber()));
    }
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|',
      value = {"append|<r><anchor/><p> a </p></r>", "prepend|<r><p> a </p><anchor/></r>",
          "insertBefore|<r><p> a </p><anchor/></r>", "insertAfter|<r><anchor/><p> a </p></r>",
          "replaceWith|<r><p> a </p></r>"})
  void documentParserEditsRetainLiteralTextAfterReopening(final String action, final String expected) {
    final Path databasePath;
    try (final BasicXmlDBStore edits = BasicXmlDBStore.newBuilder().location(directory.resolve("edits")).build()) {
      final XmlDBCollection collection = edits.create("db", "r", new DocumentParser("<r><anchor/></r>"));
      databasePath = collection.getDatabase().getDatabaseConfig().getDatabaseFile();
      final XmlDBNode root = collection.getDocument("r").getFirstChild();
      final XmlDBNode anchor = root.getFirstChild();
      final DocumentParser parser = new DocumentParser("<p> a </p>");
      final XmlDBNode changed = switch (action) {
        case "append" -> root.append(parser);
        case "prepend" -> root.prepend(parser);
        case "insertBefore" -> anchor.insertBefore(parser);
        case "insertAfter" -> anchor.insertAfter(parser);
        default -> anchor.replaceWith(parser);
      };
      try (final XmlNodeTrx writer = (XmlNodeTrx) changed.getTrx()) {
        writer.commit();
      }
    }
    try (final var database = Databases.openXmlDatabase(databasePath);
        final var session = database.beginResourceSession("r")) {
      assertEquals(expected, XmlStoredDocument.text(session, session.getMostRecentRevisionNumber()));
      assertEquals("<r><anchor/></r>", XmlStoredDocument.text(session, 1));
    }
  }

  private void update(final String query) {
    try (final SirixQueryContext context = SirixQueryContext.createWithNodeStore(store)) {
      new Query(chain, query).execute(context);
    }
  }
}
