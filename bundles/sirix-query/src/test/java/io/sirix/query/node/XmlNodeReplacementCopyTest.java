package io.sirix.query.node;

import io.brackit.query.BrackitQueryContext;
import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.compiler.CompileChain;
import io.brackit.query.node.parser.DocumentParser;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-303: replacing a stored node by another one, {@code XmlDBNode.replaceWith(Node)}, inserts an
 * exact copy, with the white space, the empty comments and the attribute order of the original.
 */
final class XmlNodeReplacementCopyTest {

  /** The serializer writes a space on both sides of a comment; the stored comment is empty. */
  private static final String RECORD =
      "<b zeta=\" 1 \" alpha=\"2\" mid=\"3\" beta=\"4\">  text <c/>   <!--  --> tail </b>";

  @TempDir
  Path directory;

  @Test
  void aStoredNodeReplacesAnotherExactly() {
    try (final BasicXmlDBStore store = BasicXmlDBStore.newBuilder().location(directory.resolve("store")).build()) {
      final XmlDBCollection collection = store.create("data", new DocumentParser("<r><a/><b/></r>"));
      writeRecord(collection.getDocument(1).getTrx().getResourceSession());
      final XmlDBNode document = collection.getDocument(2);
      final XmlDBNode target = document.getFirstChild().getFirstChild();
      final XmlDBNode record = target.getNextSibling();

      try (final XmlNodeTrx writer = (XmlNodeTrx) target.replaceWith(record).getTrx()) {
        writer.commit();
      }

      assertEquals("<r>" + RECORD + RECORD + "</r>", serialize(collection.getDocument(3)));
      assertEquals("<r><a/>" + RECORD + "</r>", serialize(document));
    }
  }

  private static void writeRecord(final XmlResourceSession session) {
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToRightSibling());
      final long record = writer.getNodeKey();
      for (final String[] attribute : new String[][] {{"zeta", " 1 "}, {"alpha", "2"}, {"mid", "3"}, {"beta", "4"}}) {
        writer.insertAttribute(new QNm(attribute[0]), attribute[1]);
        assertTrue(writer.moveTo(record));
      }
      writer.insertTextAsFirstChild("  text ");
      writer.insertElementAsRightSibling(new QNm("c"));
      writer.insertTextAsRightSibling("   ");
      writer.insertCommentAsRightSibling("");
      writer.insertTextAsRightSibling(" tail ");
      writer.commit();
    }
  }

  private static String serialize(final XmlDBNode document) {
    final BrackitQueryContext context = new BrackitQueryContext();
    context.setContextItem(document);
    final StringWriter output = new StringWriter();
    new Query(new CompileChain(), "$$").serialize(context, new PrintWriter(output));
    return output.toString();
  }
}
