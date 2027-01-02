/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.brackit.query.atomic.QNm;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.shredder.XmlShredder;

import java.util.Random;

/**
 * Documents and changes of XML with everything that a document can have: namespaces, attributes, repeated and empty elements, mixed content, comments,
 * processing instructions, text between elements, times of day and values that need an overflow page. The same seed gives the same history.
 */
public final class XmlHistory {

  private static final String[] NAMES = {"a", "b", "item", "note", "x-y"};

  private final Random random;
  private final boolean withLargeValues;

  public XmlHistory(final long seed, final boolean withLargeValues) {
    this.random = new Random(seed);
    this.withLargeValues = withLargeValues;
  }

  /** A document with so many records below its root. */
  public String document(final int records) {
    final StringBuilder xml = new StringBuilder("<?start of=\"it\"?><!-- all --><list xmlns=\"urn:d\" xmlns:p=\"urn:p\" p:v=\"1\">");
    for (int i = 0; i < records; i++) {
      xml.append("\n  ");
      switch (i % 11) {
        case 9 -> mixed(xml, i);
        case 10 -> deep(xml, 1 + random.nextInt(8));
        default -> record(xml, i);
      }
    }
    return xml.append("\n</list><!-- end -->").toString();
  }

  private void record(final StringBuilder xml, final int i) {
    xml.append("<p:rec id=\"r").append(i).append("\" at=\"2024-02-").append(10 + i % 19).append("T0").append(i % 10).append(":15:30Z\"");
    if (i % 7 == 0) {
      xml.append(" xmlns:q=\"urn:q\" q:more=\"").append(random.nextInt()).append("\" none=\"\"");
    }
    xml.append("><title>title ").append(random.nextInt(50)).append(" é</title>");
    for (int author = random.nextInt(7); author >= 0; author--) {
      xml.append("<author>").append(random.nextInt(30)).append("</author>");
    }
    xml.append("<year>").append(1_990 + i % 30).append("</year><empty/><at>2024-03-01</at>");
    if (i % 13 == 0) {
      xml.append("<!-- c").append(i).append(" --><?pi target ").append(i).append("?><![CDATA[<&>]]>");
    }
    if (withLargeValues && i % 40 == 5) {
      xml.append("<large>").append("x".repeat(1_200 + i)).append("</large>");
    }
    xml.append("</p:rec>");
  }

  private void mixed(final StringBuilder xml, final int i) {
    xml.append("<p>some <b>bold</b> text and <i>more <b>of</b> it</i> then ").append(i).append("<br/></p>");
  }

  private void deep(final StringBuilder xml, final int depth) {
    xml.append("<d>".repeat(depth)).append(depth).append("</d>".repeat(depth));
  }

  /** Change the document of a writer somewhere, in one of the ways that there are. The document keeps its root element. */
  public void change(final XmlNodeTrx writer) {
    for (int attempt = 0; attempt < 200; attempt++) {
      if (writer.moveTo(1 + random.nextLong(writer.getMaxNodeKey())) && change(writer, writer.getKind())) {
        return;
      }
    }
  }

  private boolean change(final XmlNodeTrx writer, final NodeKind kind) {
    final boolean isBelowRoot = writer.getParentKey() != 0;
    switch (kind) {
      case TEXT, COMMENT, ATTRIBUTE, PROCESSING_INSTRUCTION -> {
        if (kind == NodeKind.PROCESSING_INSTRUCTION && !isBelowRoot) {
          return false;
        }
        writer.setValue(value());
        return true;
      }
      case ELEMENT -> {
        return changeElement(writer, isBelowRoot);
      }
      default -> {
        return false;
      }
    }
  }

  private boolean changeElement(final XmlNodeTrx writer, final boolean isBelowRoot) {
    final long key = writer.getNodeKey();
    switch (random.nextInt(isBelowRoot
        ? 12
        : 5)) {
      case 0 -> writer.insertElementAsFirstChild(name());
      case 1 -> {
        if (!writer.hasFirstChild() || !writer.moveToFirstChild() || writer.isText()) {
          return false;
        }
        writer.moveTo(key);
        writer.insertTextAsFirstChild(value());
      }
      case 2 -> {
        final String attribute = "n" + random.nextInt(1_000);
        for (int i = 0; i < writer.getAttributeCount(); i++) {
          writer.moveToAttribute(i);
          final boolean isThere = attribute.equals(writer.getName().getLocalName());
          writer.moveTo(key);
          if (isThere) {
            return false;
          }
        }
        writer.insertAttribute(new QNm(attribute), value());
      }
      case 3 -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(subtree()), XmlNodeTrx.Commit.No);
      case 4 -> {
        if (writer.getNamespaceCount() > 0) {
          return false; // it may bind the prefix of the new name to another URI
        }
        writer.setName(name());
      }
      case 5 -> writer.insertCommentAsRightSibling("new " + random.nextInt(100));
      case 6 -> writer.insertElementAsRightSibling(name());
      case 7 -> writer.insertSubtreeAsRightSibling(XmlShredder.createStringReader(subtree()), XmlNodeTrx.Commit.No);
      case 8 -> writer.insertPIAsRightSibling("go", "on " + random.nextInt(100));
      case 9 -> {
        if (random.nextBoolean()) {
          return false;
        }
        writer.remove();
      }
      default -> {
        return move(writer, key);
      }
    }
    return true;
  }

  /** Move an element behind another one that is not below it. */
  private boolean move(final XmlNodeTrx writer, final long key) {
    final long target = 1 + random.nextLong(writer.getMaxNodeKey());
    if (!writer.moveTo(target) || !writer.isElement() || writer.getParentKey() == 0) {
      return false;
    }
    do {
      if (writer.getNodeKey() == key) {
        return false;
      }
    } while (writer.moveToParent());
    writer.moveTo(target);
    if (writer.getRightSiblingKey() == key) {
      return false;
    }
    writer.moveSubtreeToRightSibling(key);
    return true;
  }

  private QNm name() {
    final String local = NAMES[random.nextInt(NAMES.length)];
    return random.nextInt(4) == 0
        ? new QNm("urn:p", "p", local)
        : new QNm(local);
  }

  private String subtree() {
    final StringBuilder xml = new StringBuilder("<new n=\"").append(random.nextInt(9)).append("\">");
    for (int i = random.nextInt(4); i >= 0; i--) {
      xml.append("<k><v>").append(random.nextInt(1_000)).append("</v><w/></k>");
    }
    return xml.append("</new>").toString();
  }

  private String value() {
    return switch (random.nextInt(withLargeValues
        ? 8
        : 7)) {
      case 0 -> "2024-05-0" + (1 + random.nextInt(9)) + "T10:20:30Z";
      case 1 -> Integer.toString(random.nextInt());
      case 2 -> "a much longer text " + "z".repeat(random.nextInt(300));
      case 7 -> "y".repeat(1_100 + random.nextInt(900));
      default -> "v" + random.nextInt(40);
    };
  }

  /** All that a cursor says of a node, with each way to its neighbours. */
  public static String describe(final XmlNodeReadOnlyTrx cursor, final long key) {
    final StringBuilder text = new StringBuilder(160);
    final NodeKind kind = cursor.getKind();
    text.append(kind).append(' ').append(cursor.getNodeKey()).append(" parent ").append(cursor.getParentKey());
    if (kind != NodeKind.ATTRIBUTE && kind != NodeKind.NAMESPACE) {
      text.append(" left ").append(cursor.getLeftSiblingKey()).append(" right ").append(cursor.getRightSiblingKey());
      text.append(" first ").append(cursor.getFirstChildKey()).append(" last ").append(cursor.getLastChildKey());
      text.append(" children ").append(cursor.getChildCount()).append(" descendants ").append(cursor.getDescendantCount());
      text.append(" ways");
      if (cursor.moveToFirstChild()) {
        text.append(' ').append(cursor.getNodeKey()).append(cursor.getKind());
        cursor.moveToLastChild();
        cursor.moveTo(key);
      }
      if (cursor.moveToRightSibling()) {
        text.append(' ').append(cursor.getNodeKey()).append(cursor.getValue());
        cursor.moveTo(key);
      }
      if (cursor.moveToLeftSibling()) {
        text.append(' ').append(cursor.getNodeKey()).append(cursor.getPathNodeKey());
        cursor.moveTo(key);
      }
    }
    text.append(" hash ").append(cursor.getHash()).append(" revisions ").append(cursor.getNode().getPreviousRevisionNumber()).append(' ')
        .append(cursor.getNode().getLastModifiedRevisionNumber());
    text.append(" label ").append(cursor.getDeweyID());
    if (cursor.isNameNode()) {
      text.append(" name ").append(cursor.getName()).append(' ').append(cursor.getPrefixKey()).append(' ')
          .append(cursor.getLocalNameKey()).append(' ').append(cursor.getURIKey()).append(" path ").append(cursor.getPathNodeKey());
    }
    if (cursor.isValueNode()) {
      text.append(" value ").append(cursor.getValue());
    }
    if (kind == NodeKind.ELEMENT) {
      describeKeys(cursor, key, text);
    }
    return text.toString();
  }

  private static void describeKeys(final XmlNodeReadOnlyTrx cursor, final long key, final StringBuilder text) {
    final int attributes = cursor.getAttributeCount();
    final int namespaces = cursor.getNamespaceCount();
    text.append(" attributes ").append(cursor.getAttributeKeys()).append(" namespaces ").append(cursor.getNamespaceKeys());
    for (int i = 0; i < attributes; i++) {
      text.append(' ').append(cursor.getAttributeKey(i));
      cursor.moveToAttribute(i);
      text.append('=').append(cursor.getName()).append(cursor.getValue());
      cursor.moveTo(key);
    }
    for (int i = 0; i < namespaces; i++) {
      cursor.moveToNamespace(i);
      text.append(' ').append(cursor.getNodeKey()).append(cursor.getName()).append(cursor.getNamespaceURI());
      cursor.moveTo(key);
    }
  }
}
