/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.xml.serialize.XmlSerializer;

import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;

/** The text of an XML revision, read again with the parser of the JDK, has to hold the same nodes. */
public final class XmlText {

  /** The number of texts compared. */
  int texts;
  /** Revisions that no XML text can express: no single root element, a prefix that nobody declares, or a character XML has none for. */
  int without;

  void check(final XmlResourceSession session, final int revision) {
    final List<String> expected = new ArrayList<>();
    final boolean possible;
    try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      reader.moveToDocumentRoot();
      int roots = 0;
      boolean text = false;
      if (reader.moveToFirstChild()) {
        do {
          roots += reader.getKind() == NodeKind.ELEMENT
              ? 1
              : 0;
          text |= reader.getKind() == NodeKind.TEXT;
        } while (reader.moveToRightSibling());
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        siblings(reader, expected);
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        text |= !bound(reader);
      }
      possible = roots == 1 && !text && expected.stream().allMatch(XmlText::expressible);
    }
    if (!possible) {
      without++;
      return;
    }
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).emitXMLDeclaration().build().call();
    final List<String> found = new ArrayList<>();
    try {
      parse(out.toByteArray(), found);
    } catch (final XMLStreamException e) {
      throw new IllegalStateException("revision " + revision + ", the XML text cannot be read", e);
    }
    for (int i = 0; i < Math.max(expected.size(), found.size()); i++) {
      final String one = i < expected.size()
          ? expected.get(i)
          : "the end";
      final String two = i < found.size()
          ? found.get(i)
          : "the end";
      if (!one.equals(two)) {
        int at = 0;
        while (at < one.length() && at < two.length() && one.charAt(at) == two.charAt(at)) {
          at++;
        }
        throw new IllegalStateException("revision " + revision + ", node " + i + " of the XML text, character " + at
            + ": " + around(two, at) + " instead of " + around(one, at));
      }
    }
    texts++;
  }

  private static String around(final String text, final int at) {
    return text.substring(0, Math.min(20, text.length())) + " ... " + text.substring(Math.max(0, at - 10),
        Math.min(text.length(), at + 30)).replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t");
  }

  private static boolean expressible(final String node) {
    return node.codePoints()
               .allMatch(c -> c == '\t' || c == '\n' || c == '\r' || c >= 0x20 && c <= 0xD7FF || c >= 0xE000 && c <= 0xFFFD
                   || c >= 0x10000);
  }

  /** Whether each name means what the declarations around it say. The store keeps names that nobody has declared. */
  public static boolean bound(final XmlNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    return !reader.moveToFirstChild() || bound(reader, Map.of("", ""));
  }

  private static boolean bound(final XmlNodeReadOnlyTrx reader, final Map<String, String> outer) {
    boolean all = true;
    do {
      if (reader.getKind() != NodeKind.ELEMENT) {
        continue;
      }
      final long key = reader.getNodeKey();
      final Map<String, String> spaces = new HashMap<>(outer);
      for (int i = 0; i < reader.getNamespaceCount(); i++) {
        reader.moveToNamespace(i);
        spaces.put(reader.getName().getPrefix(), reader.getName().getNamespaceURI());
        reader.moveTo(key);
      }
      all = reader.getName().getNamespaceURI().equals(spaces.get(reader.getName().getPrefix()));
      for (int i = 0; i < reader.getAttributeCount(); i++) {
        reader.moveToAttribute(i);
        all &= reader.getName().getPrefix().isEmpty() || reader.getName().getNamespaceURI().equals(
            spaces.get(reader.getName().getPrefix()));
        reader.moveTo(key);
      }
      if (reader.moveToFirstChild()) {
        all &= bound(reader, spaces);
        reader.moveTo(key);
      }
    } while (all && reader.moveToRightSibling());
    return all;
  }

  /** One line per node in document order; texts beside each other are one text. */
  private static void siblings(final XmlNodeReadOnlyTrx reader, final List<String> nodes) {
    boolean more = true;
    while (more) {
      final long key = reader.getNodeKey();
      final NodeKind kind = reader.getKind();
      if (kind == NodeKind.ELEMENT) {
        final TreeSet<String> attributes = new TreeSet<>();
        for (int i = 0; i < reader.getAttributeCount(); i++) {
          reader.moveToAttribute(i);
          attributes.add(reader.getName().getLocalName() + "=" + reader.getValue());
          reader.moveTo(key);
        }
        nodes.add("element " + name(reader) + attributes);
        if (reader.moveToFirstChild()) {
          siblings(reader, nodes);
          reader.moveTo(key);
        }
        nodes.add("end");
      } else if (kind == NodeKind.TEXT) {
        text(nodes, reader.getValue());
      } else if (kind == NodeKind.COMMENT) {
        nodes.add("comment " + reader.getValue());
      } else {
        nodes.add("instruction " + reader.getName().getLocalName() + " " + reader.getValue());
      }
      more = reader.moveToRightSibling();
    }
  }

  private static String name(final XmlNodeReadOnlyTrx reader) {
    return "{" + Objects.requireNonNullElse(reader.getName().getNamespaceURI(), "") + "}"
        + reader.getName().getLocalName();
  }

  private static void text(final List<String> nodes, final String text) {
    if (text.isEmpty()) {
      return;
    }
    if (!nodes.isEmpty() && nodes.getLast().startsWith("text ")) {
      nodes.add(nodes.removeLast() + text);
    } else {
      nodes.add("text " + text);
    }
  }

  private static void parse(final byte[] bytes, final List<String> nodes) throws XMLStreamException {
    final XMLInputFactory factory = XMLInputFactory.newDefaultFactory();
    factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    final XMLStreamReader parser =
        factory.createXMLStreamReader(new ByteArrayInputStream(bytes), StandardCharsets.UTF_8.name());
    while (parser.hasNext()) {
      switch (parser.next()) {
        case XMLStreamConstants.START_ELEMENT -> {
          final TreeSet<String> attributes = new TreeSet<>();
          for (int i = 0; i < parser.getAttributeCount(); i++) {
            attributes.add(parser.getAttributeLocalName(i) + "=" + parser.getAttributeValue(i));
          }
          nodes.add("element {" + Objects.requireNonNullElse(parser.getNamespaceURI(), "") + "}" + parser.getLocalName()
              + attributes);
        }
        case XMLStreamConstants.END_ELEMENT -> nodes.add("end");
        case XMLStreamConstants.CHARACTERS, XMLStreamConstants.CDATA, XMLStreamConstants.SPACE -> text(nodes, parser.getText());
        case XMLStreamConstants.COMMENT -> nodes.add("comment " + parser.getText());
        case XMLStreamConstants.PROCESSING_INSTRUCTION -> nodes.add(
            "instruction " + parser.getPITarget() + " " + Objects.requireNonNullElse(parser.getPIData(), ""));
        default -> {
          // The beginning and the end of the document.
        }
      }
    }
  }
}
