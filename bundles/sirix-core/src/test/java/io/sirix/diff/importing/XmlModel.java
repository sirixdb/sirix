package io.sirix.diff.importing;

import io.brackit.query.atomic.QNm;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;

import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An XML document as plain objects, with random documents and random edits. It is the oracle of the
 * import tests and knows nothing of Sirix but how to write itself into an empty resource and how to
 * describe what a resource holds.
 */
final class XmlModel {

  /** The kinds of a node below the document. */
  enum Kind {
    ELEMENT, TEXT, COMMENT, INSTRUCTION
  }

  private static final String[] WORDS = {"law", "court", "shall", "the", "of", "duty", "person", "act", "may", "fee"};

  private static final String[] TEXTS = {" ", "&", "<", "a", "a", "b", "  b ", "\u00e9", "\ud83d\ude00", "]]>"};

  private static final String[] LOCAL_NAMES = {"a", "b", "p", "p", "section"};

  /** One node. Only elements have attributes, namespaces and children. */
  static final class Node {
    private final Kind kind;
    private QNm name = new QNm("");
    private String value = "";
    private final Map<QNm, String> attributes = new LinkedHashMap<>();
    private final Map<String, String> namespaces = new LinkedHashMap<>();
    private final List<Node> children = new ArrayList<>();

    private Node(final Kind kind) {
      this.kind = kind;
    }

    private Node copy() {
      final Node copy = new Node(kind);
      copy.name = name;
      copy.value = value;
      copy.attributes.putAll(attributes);
      copy.namespaces.putAll(namespaces);
      children.forEach(child -> copy.children.add(child.copy()));
      return copy;
    }
  }

  /** The nodes below the document node: the root element and comments and instructions beside it. */
  private final List<Node> top = new ArrayList<>();

  private XmlModel() {}

  static XmlModel random(final Random random, final int size) {
    final XmlModel model = new XmlModel();
    final Node root = element(random);
    for (int i = 0; i < size; i++) {
      final List<Node> elements = elements(root);
      final List<Node> siblings = elements.get(random.nextInt(elements.size())).children;
      siblings.add(random.nextInt(siblings.size() + 1), node(random));
    }
    model.top.add(root);
    model.decorateTop(random);
    normalize(model.top);
    return model;
  }

  /** This document after some random edits; the document itself is unchanged. */
  XmlModel edited(final Random random, final int edits) {
    final XmlModel model = new XmlModel();
    top.forEach(node -> model.top.add(node.copy()));
    for (int i = 0; i < edits; i++) {
      model.edit(random);
      normalize(model.top);
    }
    return model;
  }

  private Node root() {
    return top.stream().filter(node -> node.kind == Kind.ELEMENT).findFirst().orElseThrow();
  }

  private void decorateTop(final Random random) {
    top.removeIf(node -> node.kind != Kind.ELEMENT);
    while (random.nextInt(3) == 0) {
      top.add(random.nextInt(top.size() + 1), random.nextBoolean()
          ? comment(random)
          : instruction(random));
    }
  }

  private void edit(final Random random) {
    final Node root = root();
    final List<Node> elements = elements(root);
    final Node element = elements.get(random.nextInt(elements.size()));
    final List<Node> children = element.children;
    final @Nullable Node child = children.isEmpty()
        ? null
        : children.get(random.nextInt(children.size()));
    switch (random.nextInt(12)) {
      case 0 -> children.add(random.nextInt(children.size() + 1), node(random));
      case 1 -> children.addFirst(node(random));
      case 2 -> children.remove(child);
      case 3 -> {
        if (child != null) {
          // The copy of a subtree is an ambiguity that a matching must survive.
          children.add(random.nextInt(children.size() + 1), child.copy());
        }
      }
      case 4 -> {
        if (child != null) {
          children.remove(child);
          final List<Node> targets = elements(root);
          final List<Node> siblings = targets.get(random.nextInt(targets.size())).children;
          siblings.add(random.nextInt(siblings.size() + 1), child);
        }
      }
      case 5 -> Collections.shuffle(children, random);
      case 6 -> {
        if (child != null && child.kind != Kind.ELEMENT) {
          child.value = child.kind == Kind.TEXT
              ? child.value + WORDS[random.nextInt(WORDS.length)]
              : words(random);
        }
      }
      case 7 -> decorate(element, random);
      case 8 -> {
        element.name = name(random);
        bind(element);
      }
      case 9 -> {
        if (child != null) {
          final Node wrapper = element(random);
          wrapper.children.add(child);
          children.set(children.indexOf(child), wrapper);
        }
      }
      case 10 -> {
        if (child != null && child.kind == Kind.ELEMENT) {
          final int position = children.indexOf(child);
          children.remove(position);
          children.addAll(position, child.children);
        }
      }
      default -> {
        if (root.children.stream().anyMatch(node -> node.kind == Kind.ELEMENT) && random.nextBoolean()) {
          // A part of the document becomes the document.
          final Node part = root.children.stream().filter(node -> node.kind == Kind.ELEMENT).findFirst().orElseThrow();
          top.set(top.indexOf(root), part);
        }
        decorateTop(random);
      }
    }
  }

  private static List<Node> elements(final Node node) {
    final List<Node> elements = new ArrayList<>();
    elements.add(node);
    for (int i = 0; i < elements.size(); i++) {
      elements.get(i).children.stream().filter(child -> child.kind == Kind.ELEMENT).forEach(elements::add);
    }
    return elements;
  }

  /** Neighbouring texts are one text, and an empty text is none. */
  private static void normalize(final List<Node> children) {
    children.removeIf(child -> child.kind == Kind.TEXT && child.value.isEmpty());
    for (int i = children.size() - 1; i > 0; i--) {
      if (children.get(i).kind == Kind.TEXT && children.get(i - 1).kind == Kind.TEXT) {
        children.get(i - 1).value += children.remove(i).value;
      }
    }
    children.forEach(child -> normalize(child.children));
  }

  private static Node node(final Random random) {
    return switch (random.nextInt(8)) {
      case 0 -> comment(random);
      case 1 -> instruction(random);
      case 2, 3, 4 -> element(random);
      default -> text(random);
    };
  }

  private static Node text(final Random random) {
    final Node text = new Node(Kind.TEXT);
    text.value = random.nextInt(4) == 0
        ? TEXTS[random.nextInt(TEXTS.length)]
        : words(random);
    return text;
  }

  private static Node comment(final Random random) {
    final Node comment = new Node(Kind.COMMENT);
    comment.value = random.nextInt(4) == 0
        ? ""
        : words(random);
    return comment;
  }

  private static Node instruction(final Random random) {
    final Node instruction = new Node(Kind.INSTRUCTION);
    instruction.name = new QNm(random.nextBoolean()
        ? "print"
        : "style");
    instruction.value = random.nextInt(4) == 0
        ? ""
        : words(random);
    return instruction;
  }

  private static Node element(final Random random) {
    final Node element = new Node(Kind.ELEMENT);
    element.name = name(random);
    decorate(element, random);
    if (random.nextInt(3) > 0) {
      element.children.add(text(random));
    }
    return element;
  }

  /** Gives an element new attributes and namespace declarations. Ids are few, so that some repeat. */
  private static void decorate(final Node element, final Random random) {
    if (random.nextInt(3) == 0) {
      element.attributes.clear();
      element.namespaces.clear();
    }
    while (random.nextInt(2) == 0) {
      final QNm name = name(random);
      element.attributes.remove(name);
      element.attributes.put(name, random.nextInt(5) == 0
          ? ""
          : words(random));
    }
    if (random.nextInt(2) == 0) {
      element.attributes.put(new QNm("id"), Integer.toString(random.nextInt(8)));
    }
    if (random.nextInt(4) == 0) {
      element.namespaces.put(random.nextBoolean()
          ? "q"
          : "", "urn:" + random.nextInt(2));
    }
    bind(element);
  }

  /** An element without a prefix is in the default namespace that it declares, as XML has it. */
  private static void bind(final Node element) {
    if (element.name.getPrefix().isEmpty()) {
      element.name = new QNm(element.namespaces.getOrDefault("", ""), "", element.name.getLocalName());
    }
  }

  private static QNm name(final Random random) {
    final String local = LOCAL_NAMES[random.nextInt(LOCAL_NAMES.length)];
    return switch (random.nextInt(8)) {
      case 0 -> new QNm("urn:0", "n", local);
      case 1 -> new QNm("urn:0", "m", local);
      default -> new QNm(local);
    };
  }

  private static String words(final Random random) {
    final StringBuilder words = new StringBuilder(WORDS[random.nextInt(WORDS.length)]);
    while (random.nextInt(4) > 0) {
      words.append(' ').append(WORDS[random.nextInt(WORDS.length)]);
    }
    return words.toString();
  }

  /** Writes the document into the empty resource of the writer and commits it. */
  void write(final XmlNodeTrx writer) {
    writer.moveToDocumentRoot();
    boolean first = true;
    for (final Node node : top) {
      write(writer, node, first);
      first = false;
    }
    writer.commit();
  }

  private static void write(final XmlNodeTrx writer, final Node node, final boolean first) {
    switch (node.kind) {
      case ELEMENT -> {
        if (first) {
          writer.insertElementAsFirstChild(node.name);
        } else {
          writer.insertElementAsRightSibling(node.name);
        }
        node.namespaces.forEach((prefix, uri) -> writer.insertNamespace(new QNm(uri, prefix, ""), Movement.TOPARENT));
        node.attributes.forEach((name, value) -> writer.insertAttribute(name, value, Movement.TOPARENT));
        final long key = writer.getNodeKey();
        boolean firstChild = true;
        for (final Node child : node.children) {
          write(writer, child, firstChild);
          firstChild = false;
        }
        assertTrue(writer.moveTo(key));
      }
      case TEXT -> {
        if (first) {
          writer.insertTextAsFirstChild(node.value);
        } else {
          writer.insertTextAsRightSibling(node.value);
        }
      }
      case COMMENT -> {
        if (first) {
          writer.insertCommentAsFirstChild(node.value);
        } else {
          writer.insertCommentAsRightSibling(node.value);
        }
      }
      case INSTRUCTION -> {
        if (first) {
          writer.insertPIAsFirstChild(node.name.getLocalName(), node.value);
        } else {
          writer.insertPIAsRightSibling(node.name.getLocalName(), node.value);
        }
      }
    }
  }

  /** Everything the document says, attributes and namespace declarations in a fixed order. */
  @Override
  public String toString() {
    final StringBuilder out = new StringBuilder();
    top.forEach(node -> describe(node, 0, out));
    return out.toString();
  }

  private static void describe(final Node node, final int depth, final StringBuilder out) {
    out.append("  ".repeat(depth)).append(node.kind);
    if (node.kind == Kind.ELEMENT || node.kind == Kind.INSTRUCTION) {
      out.append(' ').append(describe(node.name));
    }
    if (node.kind == Kind.ELEMENT) {
      final List<String> properties = new ArrayList<>();
      node.attributes.forEach((name, value) -> properties.add(" @" + describe(name) + "='" + value + "'"));
      node.namespaces.forEach((prefix, uri) -> properties.add(" #" + prefix + "='" + uri + "'"));
      Collections.sort(properties);
      properties.forEach(out::append);
    } else {
      out.append(" '").append(node.value).append('\'');
    }
    out.append('\n');
    node.children.forEach(child -> describe(child, depth + 1, out));
  }

  /**
   * What a resource holds, in the form of {@link #toString()}. Checks the stored counts on the way.
   */
  static String describe(final XmlNodeReadOnlyTrx reader) {
    final StringBuilder out = new StringBuilder();
    reader.moveToDocumentRoot();
    long descendants = 0;
    long children = 0;
    for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
      descendants += 1 + describe(reader, 0, out);
      children++;
    }
    reader.moveToDocumentRoot();
    assertEquals(descendants, reader.getDescendantCount(), "descendants of the document");
    assertEquals(children, reader.getChildCount(), "children of the document");
    return out.toString();
  }

  private static long describe(final XmlNodeReadOnlyTrx reader, final int depth, final StringBuilder out) {
    final long key = reader.getNodeKey();
    out.append("  ".repeat(depth));
    switch (reader.getKind()) {
      case ELEMENT -> {
        out.append(Kind.ELEMENT).append(' ').append(describe(reader.getName()));
        final List<String> properties = new ArrayList<>();
        for (int i = 0, count = reader.getAttributeCount(); i < count; i++) {
          reader.moveToAttribute(i);
          properties.add(" @" + describe(reader.getName()) + "='" + reader.getValue() + "'");
          reader.moveTo(key);
        }
        for (int i = 0, count = reader.getNamespaceCount(); i < count; i++) {
          reader.moveToNamespace(i);
          properties.add(" #" + reader.getName().getPrefix() + "='" + reader.getName().getNamespaceURI() + "'");
          reader.moveTo(key);
        }
        Collections.sort(properties);
        properties.forEach(out::append);
      }
      case TEXT -> out.append(Kind.TEXT).append(" '").append(reader.getValue()).append('\'');
      case COMMENT -> out.append(Kind.COMMENT).append(" '").append(reader.getValue()).append('\'');
      case PROCESSING_INSTRUCTION -> out.append(Kind.INSTRUCTION)
                                        .append(' ')
                                        .append(describe(reader.getName()))
                                        .append(" '")
                                        .append(reader.getValue())
                                        .append('\'');
      default -> throw new AssertionError(reader.getKind());
    }
    out.append('\n');
    long descendants = 0;
    long children = 0;
    for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
      descendants += 1 + describe(reader, depth + 1, out);
      children++;
    }
    reader.moveTo(key);
    assertEquals(descendants, reader.getDescendantCount(), "descendants of " + key);
    assertEquals(children, reader.getChildCount(), "children of " + key);
    return descendants;
  }

  private static String describe(final QNm name) {
    final String prefix = name.getPrefix() == null || name.getPrefix().isEmpty()
        ? ""
        : name.getPrefix() + ":";
    return prefix + name.getLocalName() + "{" + (name.getNamespaceURI() == null
        ? ""
        : name.getNamespaceURI()) + "}";
  }
}
