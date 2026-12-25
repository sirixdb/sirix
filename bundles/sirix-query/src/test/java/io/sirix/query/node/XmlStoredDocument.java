package io.sirix.query.node;

import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;

import java.util.ArrayList;
import java.util.List;

/**
 * Writes the stored nodes of a document as text. {@code xn:doc} serializes only the root element,
 * so the comments and processing instructions beside it have to be read from the nodes themselves.
 * Namespace nodes are left out.
 */
final class XmlStoredDocument {

  private XmlStoredDocument() {
    throw new AssertionError("no instances");
  }

  /** The children of the document node of one revision, as text. */
  static String text(final XmlResourceSession session, final int revision) {
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      final StringBuilder text = new StringBuilder();
      rtx.moveToDocumentRoot();
      writeChildren(rtx, text);
      return text.toString();
    }
  }

  /** The node keys of the children of the document node of the newest revision, in order. */
  static List<Long> childKeys(final XmlResourceSession session) {
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      final List<Long> keys = new ArrayList<>();
      rtx.moveToDocumentRoot();
      for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
        keys.add(rtx.getNodeKey());
      }
      return keys;
    }
  }

  private static void writeChildren(final XmlNodeReadOnlyTrx rtx, final StringBuilder text) {
    for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
      write(rtx, text);
    }
  }

  private static void write(final XmlNodeReadOnlyTrx rtx, final StringBuilder text) {
    final long key = rtx.getNodeKey();
    if (rtx.getKind() == NodeKind.COMMENT) {
      text.append("<!--").append(rtx.getValue()).append("-->");
    } else if (rtx.getKind() == NodeKind.PROCESSING_INSTRUCTION) {
      text.append("<?").append(rtx.getName().getLocalName()).append(' ').append(rtx.getValue()).append("?>");
    } else if (rtx.getKind() == NodeKind.TEXT) {
      text.append(rtx.getValue());
    } else {
      final String name = rtx.getName().getLocalName();
      text.append('<').append(name);
      for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
        rtx.moveToAttribute(i);
        text.append(' ').append(rtx.getName().getLocalName()).append("=\"").append(rtx.getValue()).append('"');
        rtx.moveTo(key);
      }
      if (rtx.hasFirstChild()) {
        text.append('>');
        writeChildren(rtx, text);
        text.append("</").append(name).append('>');
      } else {
        text.append("/>");
      }
    }
    rtx.moveTo(key);
  }
}
