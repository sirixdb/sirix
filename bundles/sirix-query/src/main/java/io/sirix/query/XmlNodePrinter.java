package io.sirix.query;

import io.brackit.query.ErrorCode;
import io.brackit.query.QueryException;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Kind;
import io.brackit.query.jdm.node.Node;
import io.brackit.query.node.parser.DefaultHandler;
import io.sirix.access.trx.node.xml.ForwardingXmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.node.NodeKind;
import io.sirix.query.node.XmlDBNode;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.jspecify.annotations.Nullable;

import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Writes the nodes of a query result as XML with the content they have (JAPI-314): each comment,
 * processing instruction and text with its own characters, and of a document node every child, not
 * the root element alone. Pretty printing adds white space only where it is no text of the
 * document: not inside an element that has a text child, and not below one.
 */
final class XmlNodePrinter {

  private final PrintWriter out;

  /** One level of indentation, or {@code null} if no white space is added. */
  private final @Nullable String indent;

  XmlNodePrinter(final PrintWriter out, final @Nullable String indent) {
    this.out = requireNonNull(out);
    this.indent = indent;
  }

  /**
   * Writes a node.
   *
   * @throws QueryException if the node is an attribute or a namespace, which have no XML text
   */
  void print(final Node<?> node) {
    final Kind kind = node.getKind();
    if (kind == Kind.ATTRIBUTE || kind == Kind.NAMESPACE) {
      throw new QueryException(ErrorCode.ERR_SERIALIZE_ATTRIBUTE_OR_NAMESPACE_NODE);
    }
    if (kind != Kind.DOCUMENT) {
      printTree(node);
      return;
    }
    for (Node<?> child = node.getFirstChild(); child != null; child = child.getNextSibling()) {
      printTree(child);
    }
  }

  private void printTree(final Node<?> node) {
    if (indent == null) {
      node.parse(new Writer(null));
      return;
    }
    node.parse(new Writer(mixedElements(node)));
    out.println();
  }

  /** The elements of a tree that have a text child, by their number in document order. */
  private static BitSet mixedElements(final Node<?> node) {
    if (node instanceof final XmlDBNode stored) {
      return mixedElements(stored);
    }
    final MixedContent mixed = new MixedContent();
    node.parse(mixed);
    return mixed.elements;
  }

  /** Walks a stored tree with the moves of the cursor, which cost no allocation per node. */
  private static BitSet mixedElements(final XmlDBNode node) {
    // The reader of a query looks up the reader of the thread on each call; one look-up is enough.
    final XmlNodeReadOnlyTrx cursor = node.getRtx() instanceof final ForwardingXmlNodeReadOnlyTrx shared
        ? shared.nodeReadOnlyTrxDelegate()
        : node.getRtx();
    final BitSet mixed = new BitSet();
    // The numbers of the elements around the current node, the innermost one on top.
    final IntArrayList open = new IntArrayList();
    int number = -1;
    while (true) {
      final NodeKind kind = cursor.getKind();
      if (kind == NodeKind.ELEMENT) {
        number++;
      } else if (kind == NodeKind.TEXT && !open.isEmpty()) {
        mixed.set(open.topInt());
      }
      if (cursor.moveToFirstChild()) {
        open.push(number);
        continue;
      }
      while (!open.isEmpty() && !cursor.moveToRightSibling()) {
        cursor.moveToParent();
        open.popInt();
      }
      if (open.isEmpty()) {
        return mixed;
      }
    }
  }

  /** Finds the elements that have a text child in a tree that is not stored. */
  private static final class MixedContent extends DefaultHandler {

    private final BitSet elements = new BitSet();

    private final IntArrayList open = new IntArrayList();

    private int count;

    @Override
    public void startElement(final QNm name) {
      open.push(count++);
    }

    @Override
    public void endElement(final QNm name) {
      open.popInt();
    }

    @Override
    public void text(final Atomic content) {
      if (!open.isEmpty()) {
        elements.set(open.topInt());
      }
    }
  }

  private final class Writer extends DefaultHandler {

    private final @Nullable BitSet mixed;

    private final List<String> prefixes = new ArrayList<>();

    private final List<String> uris = new ArrayList<>();

    private int elements;

    private int level;

    /** The level of the outermost open element with a text child, or 0. */
    private int mixedLevel;

    private boolean tagIsOpen;

    private Writer(final @Nullable BitSet mixed) {
      this.mixed = mixed;
    }

    /** Ends the start tag before the first child, and puts the child on a line of its own if it may. */
    private void beginChild() {
      endStartTag();
      if (level > 0) {
        newLine(level);
      }
    }

    private void endStartTag() {
      if (tagIsOpen) {
        out.write('>');
        tagIsOpen = false;
      }
    }

    private void newLine(final int depth) {
      if (indent != null && mixedLevel == 0) {
        out.println();
        for (int i = 0; i < depth; i++) {
          out.write(indent);
        }
      }
    }

    @Override
    public void startMapping(final String prefix, final String uri) {
      prefixes.add(prefix);
      uris.add(uri);
    }

    @Override
    public void startElement(final QNm name) {
      beginChild();
      out.write('<');
      out.print(name);
      for (int i = prefixes.size() - 1; i >= 0; i--) {
        final String prefix = prefixes.get(i);
        out.write(" xmlns");
        if (prefix != null && !prefix.isEmpty()) {
          out.write(':');
          out.write(prefix);
        }
        out.write("=\"");
        writeEscaped(uris.get(i), true);
        out.write('"');
      }
      prefixes.clear();
      uris.clear();
      level++;
      if (mixedLevel == 0 && mixed != null && mixed.get(elements)) {
        mixedLevel = level;
      }
      elements++;
      tagIsOpen = true;
    }

    @Override
    public void attribute(final QNm name, final Atomic value) {
      out.write(' ');
      out.print(name);
      out.write("=\"");
      writeEscaped(value.stringValue(), true);
      out.write('"');
    }

    @Override
    public void endElement(final QNm name) {
      if (tagIsOpen) {
        out.write("/>");
        tagIsOpen = false;
      } else {
        newLine(level - 1);
        out.write("</");
        out.print(name);
        out.write('>');
      }
      if (mixedLevel == level) {
        mixedLevel = 0;
      }
      level--;
    }

    @Override
    public void text(final Atomic content) {
      endStartTag();
      writeEscaped(content.stringValue(), false);
    }

    @Override
    public void comment(final Atomic content) {
      beginChild();
      out.write("<!--");
      out.write(content.stringValue());
      out.write("-->");
    }

    @Override
    public void processingInstruction(final QNm target, final Atomic content) {
      beginChild();
      out.write("<?");
      out.print(target);
      out.write(' ');
      out.write(content.stringValue());
      out.write("?>");
    }
  }

  /** Character references keep what a parser would otherwise change: a line break of its own kind. */
  private void writeEscaped(final String value, final boolean attribute) {
    int start = 0;
    for (int i = 0, length = value.length(); i < length; i++) {
      final String escape = switch (value.charAt(i)) {
        case '&' -> "&amp;";
        case '<' -> "&lt;";
        case '>' -> "&gt;";
        case '\r' -> "&#xD;";
        case '"' -> attribute
            ? "&quot;"
            : null;
        case '\n' -> attribute
            ? "&#xA;"
            : null;
        case '\t' -> attribute
            ? "&#x9;"
            : null;
        default -> null;
      };
      if (escape != null) {
        out.write(value, start, i - start);
        out.write(escape);
        start = i + 1;
      }
    }
    out.write(value, start, value.length() - start);
  }
}
