package io.sirix.service.validtime;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;

import java.util.ArrayList;
import java.util.List;

/**
 * Reads stored XML through the plain cursor, for tests: as text with everything in its stored order
 * and no white space added, and node by node with the keys.
 */
final class StoredXml {
  private StoredXml() {}

  /** The node {@code nodeKey} as XML text; values are not escaped, attributes stand in '. */
  static String read(final XmlNodeReadOnlyTrx rtx, final long nodeKey) {
    final StringBuilder xml = new StringBuilder();
    append(rtx, nodeKey, xml);
    return xml.toString();
  }

  /** The children of the document element as XML text. */
  static String readRecords(final XmlNodeReadOnlyTrx rtx) {
    final StringBuilder xml = new StringBuilder();
    for (final long child : childKeys(rtx, 1)) {
      append(rtx, child, xml);
    }
    return xml.toString();
  }

  private static void append(final XmlNodeReadOnlyTrx rtx, final long nodeKey, final StringBuilder xml) {
    if (!rtx.moveTo(nodeKey)) {
      throw new IllegalArgumentException("no node " + nodeKey);
    }
    final NodeKind kind = rtx.getKind();
    if (kind == NodeKind.TEXT) {
      xml.append(rtx.getValue());
    } else if (kind == NodeKind.COMMENT) {
      xml.append("<!--").append(rtx.getValue()).append("-->");
    } else if (kind == NodeKind.PROCESSING_INSTRUCTION) {
      xml.append("<?").append(name(rtx)).append(' ').append(rtx.getValue()).append("?>");
    } else {
      final String name = name(rtx);
      xml.append('<').append(name);
      for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
        rtx.moveToNamespace(i);
        final String prefix = rtx.getName().getPrefix();
        xml.append(" xmlns")
           .append(prefix.isEmpty()
               ? ""
               : ":" + prefix)
           .append("='")
           .append(rtx.getName().getNamespaceURI())
           .append('\'');
        rtx.moveTo(nodeKey);
      }
      for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
        rtx.moveToAttribute(i);
        xml.append(' ').append(name(rtx)).append("='").append(rtx.getValue()).append('\'');
        rtx.moveTo(nodeKey);
      }
      final List<Long> children = childKeys(rtx, nodeKey);
      xml.append(children.isEmpty()
          ? "/>"
          : ">");
      for (final long child : children) {
        append(rtx, child, xml);
      }
      if (!children.isEmpty()) {
        xml.append("</").append(name).append('>');
      }
    }
  }

  private static String name(final XmlNodeReadOnlyTrx rtx) {
    final QNm name = rtx.getName();
    return name.getPrefix().isEmpty()
        ? name.getLocalName()
        : name.getPrefix() + ":" + name.getLocalName();
  }

  /** The node keys of the children of {@code nodeKey}, in order. */
  static List<Long> childKeys(final XmlNodeReadOnlyTrx rtx, final long nodeKey) {
    final List<Long> keys = new ArrayList<>();
    rtx.moveTo(nodeKey);
    for (long child = rtx.getFirstChildKey(); rtx.moveTo(child); child = rtx.getRightSiblingKey()) {
      keys.add(child);
    }
    return keys;
  }

  /** The node key of the first element of that local name in document order. */
  static long key(final XmlNodeReadOnlyTrx rtx, final String localName) {
    rtx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
      final long key = axis.nextLong();
      if (rtx.isElement() && rtx.getName().getLocalName().equals(localName)) {
        return key;
      }
    }
    throw new IllegalArgumentException("no element " + localName);
  }

  /** Every node of the document with its key, kind, expanded name, prefix and value. */
  static String nodes(final XmlNodeReadOnlyTrx rtx) {
    final StringBuilder nodes = new StringBuilder();
    final long cursor = rtx.getNodeKey();
    rtx.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(rtx); axis.hasNext();) {
      final long key = axis.nextLong();
      appendNode(rtx, nodes);
      if (rtx.isElement()) {
        for (int i = 0, count = rtx.getNamespaceCount(); i < count; i++) {
          rtx.moveToNamespace(i);
          appendNode(rtx, nodes);
          rtx.moveTo(key);
        }
        for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
          rtx.moveToAttribute(i);
          appendNode(rtx, nodes);
          rtx.moveTo(key);
        }
      }
    }
    rtx.moveTo(cursor);
    return nodes.toString();
  }

  private static void appendNode(final XmlNodeReadOnlyTrx rtx, final StringBuilder nodes) {
    nodes.append(rtx.getNodeKey()).append(' ').append(rtx.getKind()).append(' ');
    if (rtx.getName() != null) {
      nodes.append('{').append(rtx.getName().getNamespaceURI()).append('}').append(name(rtx)).append(' ');
    }
    nodes.append(rtx.getValue()).append('\n');
  }
}
