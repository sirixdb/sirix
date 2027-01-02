/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.fidelity;

/** Writes the XML text of a model, apart from the serializer under test. */
final class XmlText {

  private XmlText() {}

  /**
   * The chars of XML 1.0: tab, line feed, carriage return, and all others from U+0020 but U+FFFE,
   * U+FFFF and halves.
   */
  static boolean legal(final String text) {
    return RandomText.firstHalfPair(text) < 0
        && text.chars().allMatch(c -> c >= ' ' && c < 0xFFFE || c == '\t' || c == '\n' || c == '\r');
  }

  static String write(final XmlHistory.XmlNode node) {
    final StringBuilder text = new StringBuilder();
    write(node, text);
    return text.toString();
  }

  private static void write(final XmlHistory.XmlNode node, final StringBuilder text) {
    switch (node.kind) {
      case TEXT -> escape(node.value, text);
      case COMMENT -> text.append("<!--").append(node.value).append("-->");
      case PI -> text.append("<?").append(node.name().getLocalName()).append(' ').append(node.value).append("?>");
      case ELEMENT -> {
        final String prefix = node.name().getPrefix();
        final String tag = prefix.isEmpty()
            ? node.name().getLocalName()
            : prefix + ":" + node.name().getLocalName();
        text.append('<').append(tag);
        if (!prefix.isEmpty()) {
          text.append(" xmlns:").append(prefix).append("=\"");
          escape(node.name().getNamespaceURI(), text);
          text.append('"');
        }
        node.attributes.forEach((name, value) -> {
          text.append(' ').append(name.substring(name.indexOf('|') + 1)).append("=\"");
          escape(value, text);
          text.append('"');
        });
        text.append('>');
        node.children.forEach(child -> write(child, text));
        text.append("</").append(tag).append('>');
      }
    }
  }

  private static void escape(final String value, final StringBuilder text) {
    value.codePoints().forEach(c -> {
      if (c == '<' || c == '>' || c == '&' || c == '"' || c < ' ') {
        text.append("&#").append(c).append(';');
      } else {
        text.appendCodePoint(c);
      }
    });
  }
}
