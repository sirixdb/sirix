package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.node.NodeKind;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Tuple;
import org.w3c.dom.Attr;
import org.w3c.dom.Document;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.xml.sax.InputSource;
import org.xml.sax.SAXException;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * XML trees as plain values: random ones for jqwik, a way to store one through the node insert
 * calls, to read one back from a resource or, with the DOM parser of the JDK, from text, and the
 * views in which two of them are compared. Nothing here uses the shredder, the serializer or a
 * query.
 */
public final class XmlTrees {

  /** Within the 1,000 characters that the parser of the JDK allows for a name. */
  private static final String LONG_NAME = "n".repeat(900);

  /** A node with everything below it. */
  public sealed interface Tree {
  }

  public record Element(QNm name, List<QNm> namespaces, List<Attribute> attributes,
      List<Tree> children) implements Tree {
  }

  public record Attribute(QNm name, String value) {
  }

  public record Text(String value) implements Tree {
  }

  public record Comment(String value) implements Tree {
  }

  public record Instruction(String target, String data) implements Tree {
  }

  private XmlTrees() {
    throw new AssertionError("no instances");
  }

  // ------------------------------------------------------------- random trees

  /** Elements whose names may have a prefix nobody declares, as the node insert calls allow. */
  public static Arbitrary<Tree> elements() {
    return element(3);
  }

  /** Elements in which every prefix stands for the namespace of the names that carry it. */
  public static Arbitrary<Tree> boundElements() {
    return elements().map(tree -> bind(tree, Map.of()));
  }

  /** A comment, a processing instruction or a text that is not empty. */
  public static Arbitrary<Tree> leaves() {
    final Arbitrary<Tree> text = value().filter(value -> !value.isEmpty()).map(Text::new);
    final Arbitrary<Tree> comment =
        value().filter(value -> !value.contains("--") && !value.endsWith("-")).map(Comment::new);
    final Arbitrary<Tree> instruction =
        Combinators.combine(Arbitraries.of("t", "target", "xml-t"), value().filter(value -> !value.contains("?>")))
                   .as(Instruction::new);
    return Arbitraries.oneOf(text, comment, instruction);
  }

  private static Arbitrary<Tree> element(final int depth) {
    final Arbitrary<List<Tree>> children = depth == 0
        ? leaves().list().ofMaxSize(3)
        : Arbitraries.frequencyOf(Tuple.of(3, leaves()), Tuple.of(2, Arbitraries.lazy(() -> element(depth - 1))))
                     .list()
                     .ofMaxSize(5);
    final Arbitrary<List<QNm>> namespaces =
        Combinators.combine(Arbitraries.of("", "p", "q"), Arbitraries.of("urn:a", "urn:b"))
                   .as((prefix, uri) -> new QNm(uri, prefix, ""))
                   .list()
                   .ofMaxSize(3)
                   .uniqueElements(QNm::getPrefix);
    final Arbitrary<List<Attribute>> attributes =
        Combinators.combine(name(), value()).as(Attribute::new).list().ofMaxSize(6).uniqueElements(Attribute::name);
    return Combinators.combine(name(), namespaces, attributes, children).as(Element::new);
  }

  private static Arbitrary<QNm> name() {
    return Combinators.combine(Arbitraries.of("", "p", "q"), Arbitraries.of("urn:a", "urn:b"),
        Arbitraries.of("a", "b", "zeta", "alpha", "omega", "x-y.z", "\u00e9t\u00e9", LONG_NAME))
                      .as((prefix, uri, local) -> prefix.isEmpty()
                          ? new QNm(local)
                          : new QNm(uri, prefix, local));
  }

  /** White space of all kinds, markup characters and characters outside ASCII and the BMP. */
  private static Arbitrary<String> value() {
    return Arbitraries.of(" ", "  ", "\t", "\n", "\r", "\u00a0", "a", "b c", "&", "&amp;", "<", ">", "\"", "'", "]]>",
        "{", "}", "-", "?", "\u00e9", "\ud83d\ude00", "\udbff\udffd")
                      .list()
                      .ofMaxSize(6)
                      .map(parts -> String.join("", parts));
  }

  /**
   * Gives every prefixed name the namespace its prefix has at that place, or declares the prefix
   * there when it has none; an unprefixed element gets the default namespace. Below a default
   * namespace every second level removes it again. Attributes that then have the same name are
   * dropped.
   */
  private static Tree bind(final Tree tree, final Map<String, String> outer) {
    if (!(tree instanceof final Element element)) {
      return tree;
    }
    final Map<String, String> scope = new HashMap<>(outer);
    final List<QNm> namespaces = new ArrayList<>(element.namespaces());
    for (final QNm namespace : namespaces) {
      scope.put(namespace.getPrefix(), namespace.getNamespaceURI());
    }
    if (!outer.getOrDefault("", "").isEmpty() && namespaces.isEmpty()) {
      namespaces.add(new QNm("", "", ""));
      scope.put("", "");
    }
    final QNm name = bind(element.name(), scope, namespaces);
    final List<Attribute> attributes = new ArrayList<>();
    final Set<String> names = new HashSet<>();
    for (final Attribute attribute : element.attributes()) {
      final QNm bound = attribute.name().getPrefix().isEmpty()
          ? attribute.name()
          : bind(attribute.name(), scope, namespaces);
      if (names.add(bound.getNamespaceURI() + ' ' + bound.getLocalName())) {
        attributes.add(new Attribute(bound, attribute.value()));
      }
    }
    return new Element(name, namespaces, attributes,
        element.children().stream().map(child -> bind(child, scope)).toList());
  }

  private static QNm bind(final QNm name, final Map<String, String> scope, final List<QNm> namespaces) {
    final String prefix = name.getPrefix();
    if (!prefix.isEmpty() && !scope.containsKey(prefix)) {
      scope.put(prefix, name.getNamespaceURI());
      namespaces.add(new QNm(name.getNamespaceURI(), prefix, ""));
    }
    return new QNm(scope.getOrDefault(prefix, ""), prefix, name.getLocalName());
  }

  // ------------------------------------------------------------- store and read

  /** Where {@link #insert} puts a tree, seen from the cursor. */
  public enum Place {
    FIRST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  /** Stores a tree with one insert call per node and leaves the cursor on its root. */
  public static void insert(final XmlNodeTrx writer, final Tree tree, final Place place) {
    switch (tree) {
      case final Text text -> {
        switch (place) {
          case FIRST_CHILD -> writer.insertTextAsFirstChild(text.value());
          case LEFT_SIBLING -> writer.insertTextAsLeftSibling(text.value());
          case RIGHT_SIBLING -> writer.insertTextAsRightSibling(text.value());
        }
      }
      case final Comment comment -> {
        switch (place) {
          case FIRST_CHILD -> writer.insertCommentAsFirstChild(comment.value());
          case LEFT_SIBLING -> writer.insertCommentAsLeftSibling(comment.value());
          case RIGHT_SIBLING -> writer.insertCommentAsRightSibling(comment.value());
        }
      }
      case final Instruction instruction -> {
        switch (place) {
          case FIRST_CHILD -> writer.insertPIAsFirstChild(instruction.target(), instruction.data());
          case LEFT_SIBLING -> writer.insertPIAsLeftSibling(instruction.target(), instruction.data());
          case RIGHT_SIBLING -> writer.insertPIAsRightSibling(instruction.target(), instruction.data());
        }
      }
      case final Element element -> {
        switch (place) {
          case FIRST_CHILD -> writer.insertElementAsFirstChild(element.name());
          case LEFT_SIBLING -> writer.insertElementAsLeftSibling(element.name());
          case RIGHT_SIBLING -> writer.insertElementAsRightSibling(element.name());
        }
        for (final QNm namespace : element.namespaces()) {
          writer.insertNamespace(namespace, Movement.TOPARENT);
        }
        for (final Attribute attribute : element.attributes()) {
          writer.insertAttribute(attribute.name(), attribute.value(), Movement.TOPARENT);
        }
        final long key = writer.getNodeKey();
        Place next = Place.FIRST_CHILD;
        for (final Tree child : element.children()) {
          insert(writer, child, next);
          next = Place.RIGHT_SIBLING;
        }
        assertTrue(writer.moveTo(key));
      }
    }
  }

  /** Reads the subtree of a node; the cursor is left on that node. */
  public static Tree read(final XmlNodeReadOnlyTrx reader, final long key) {
    assertTrue(reader.moveTo(key));
    final NodeKind kind = reader.getKind();
    return switch (kind) {
      case TEXT -> new Text(reader.getValue());
      case COMMENT -> new Comment(reader.getValue());
      case PROCESSING_INSTRUCTION -> new Instruction(reader.getName().getLocalName(), reader.getValue());
      case ELEMENT -> {
        final QNm name = reader.getName();
        final List<QNm> namespaces = new ArrayList<>();
        for (int i = 0, count = reader.getNamespaceCount(); i < count; i++) {
          assertTrue(reader.moveToNamespace(i));
          namespaces.add(new QNm(reader.getName().getNamespaceURI(), reader.getName().getPrefix(), ""));
          assertTrue(reader.moveTo(key));
        }
        final List<Attribute> attributes = new ArrayList<>();
        for (int i = 0, count = reader.getAttributeCount(); i < count; i++) {
          assertTrue(reader.moveToAttribute(i));
          attributes.add(new Attribute(reader.getName(), reader.getValue()));
          assertTrue(reader.moveTo(key));
        }
        final List<Tree> children = new ArrayList<>();
        for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
          children.add(read(reader, reader.getNodeKey()));
        }
        assertTrue(reader.moveTo(key));
        yield new Element(name, namespaces, attributes, children);
      }
      default -> throw new AssertionError("no subtree is rooted at a node of kind " + kind);
    };
  }

  /** Parses a document with the DOM parser of the JDK and answers its root element. */
  public static Tree parse(final String xml) {
    final DocumentBuilderFactory factory = DocumentBuilderFactory.newDefaultInstance();
    factory.setNamespaceAware(true);
    factory.setCoalescing(true);
    try {
      final var builder = factory.newDocumentBuilder();
      builder.setErrorHandler(null);
      final Document document = builder.parse(new InputSource(new StringReader(xml)));
      return convert(document.getDocumentElement());
    } catch (final SAXException e) {
      throw new AssertionError("not well-formed: " + e.getMessage() + "\n" + xml, e);
    } catch (final ParserConfigurationException | IOException e) {
      throw new AssertionError(e);
    }
  }

  private static Tree convert(final Node node) {
    return switch (node.getNodeType()) {
      case Node.TEXT_NODE -> new Text(node.getNodeValue());
      case Node.COMMENT_NODE -> new Comment(node.getNodeValue());
      case Node.PROCESSING_INSTRUCTION_NODE -> new Instruction(node.getNodeName(), node.getNodeValue());
      case Node.ELEMENT_NODE -> {
        final List<QNm> namespaces = new ArrayList<>();
        final List<Attribute> attributes = new ArrayList<>();
        final NamedNodeMap all = node.getAttributes();
        for (int i = 0; i < all.getLength(); i++) {
          final Attr attribute = (Attr) all.item(i);
          if (XMLConstants.XMLNS_ATTRIBUTE_NS_URI.equals(attribute.getNamespaceURI())) {
            namespaces.add(new QNm(attribute.getValue(), attribute.getPrefix() == null
                ? ""
                : attribute.getLocalName(), ""));
          } else {
            attributes.add(new Attribute(name(attribute), attribute.getValue()));
          }
        }
        final List<Tree> children = new ArrayList<>();
        for (Node child = node.getFirstChild(); child != null; child = child.getNextSibling()) {
          children.add(convert(child));
        }
        yield new Element(name(node), namespaces, attributes, children);
      }
      default -> throw new AssertionError("unexpected node " + node);
    };
  }

  private static QNm name(final Node node) {
    return new QNm(emptyIfNull(node.getNamespaceURI()), emptyIfNull(node.getPrefix()), node.getLocalName());
  }

  private static String emptyIfNull(final String value) {
    return value == null
        ? ""
        : value;
  }

  // ------------------------------------------------------------- write

  /**
   * Writes a tree as XML text. Every second run of character data is a CDATA section where one can
   * hold it; comments and the data of processing instructions have no escapes and are written as they
   * are.
   */
  public static String toXml(final Tree tree) {
    final StringBuilder xml = new StringBuilder();
    write(tree, xml);
    return xml.toString();
  }

  private static void write(final Tree tree, final StringBuilder xml) {
    switch (tree) {
      case final Text text -> {
        final String value = text.value();
        if (value.length() % 2 == 0 && !value.contains("]]>") && value.indexOf('\r') < 0) {
          xml.append("<![CDATA[").append(value).append("]]>");
        } else {
          xml.append(escape(value));
        }
      }
      case final Comment comment -> xml.append("<!--").append(comment.value()).append("-->");
      case final Instruction instruction ->
        xml.append("<?").append(instruction.target()).append(' ').append(instruction.data()).append("?>");
      case final Element element -> {
        final String name = element.name().toString();
        xml.append('<').append(name);
        for (final QNm namespace : element.namespaces()) {
          xml.append(namespace.getPrefix().isEmpty()
              ? " xmlns"
              : " xmlns:" + namespace.getPrefix());
          xml.append("=\"").append(escape(namespace.getNamespaceURI())).append('"');
        }
        for (final Attribute attribute : element.attributes()) {
          xml.append(' ').append(attribute.name()).append("=\"").append(escape(attribute.value())).append('"');
        }
        xml.append('>');
        element.children().forEach(child -> write(child, xml));
        xml.append("</").append(name).append('>');
      }
    }
  }

  private static String escape(final String value) {
    return value.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("\r", "&#13;")
                .replace("\n", "&#10;")
                .replace("\t", "&#9;");
  }

  // ------------------------------------------------------------- what a route may change

  /** What a parser reads of a tree that was written as XML: the three things XML cannot represent. */
  public static Tree asWritten(final Tree tree) {
    return switch (tree) {
      case final Text text -> text;
      case final Comment comment -> new Comment(lineFeeds(comment.value()));
      case final Instruction instruction ->
        new Instruction(instruction.target(), lineFeeds(instruction.data()).replaceFirst("^[ \t\n]+", ""));
      case final Element element -> new Element(element.name(), element.namespaces(), element.attributes(),
          mergeTexts(element.children().stream().map(XmlTrees::asWritten).toList()));
    };
  }

  private static String lineFeeds(final String value) {
    return value.replace("\r\n", "\n").replace('\r', '\n');
  }

  /**
   * What an import stores of a parsed tree: each run of character data trimmed, an empty run and an
   * empty comment dropped, and texts that then stand side by side joined.
   */
  public static Tree asImported(final Tree tree) {
    if (!(tree instanceof final Element element)) {
      return tree;
    }
    final List<Tree> kept = new ArrayList<>();
    for (final Tree child : mergeTexts(element.children())) {
      final Tree stored = child instanceof final Text text
          ? new Text(text.value().trim())
          : asImported(child);
      if (!stored.equals(new Text("")) && !stored.equals(new Comment(""))) {
        kept.add(stored);
      }
    }
    return new Element(element.name(), element.namespaces(), element.attributes(), mergeTexts(kept));
  }

  /** Joins the texts that stand side by side, as the data model has it. */
  public static Tree joined(final Tree tree) {
    return tree instanceof final Element element
        ? new Element(element.name(), element.namespaces(), element.attributes(),
            mergeTexts(element.children().stream().map(XmlTrees::joined).toList()))
        : tree;
  }

  private static List<Tree> mergeTexts(final List<Tree> children) {
    final List<Tree> merged = new ArrayList<>(children.size());
    for (final Tree child : children) {
      if (child instanceof final Text text && !merged.isEmpty() && merged.getLast() instanceof final Text before) {
        merged.set(merged.size() - 1, new Text(before.value() + text.value()));
      } else {
        merged.add(child);
      }
    }
    return merged;
  }

  // ------------------------------------------------------------- views to compare

  /** One line per node, attribute and declaration, all in document or stored order. */
  public static String exact(final Tree tree) {
    final StringBuilder lines = new StringBuilder();
    exact(tree, 0, lines);
    return lines.toString();
  }

  private static void exact(final Tree tree, final int depth, final StringBuilder lines) {
    lines.append(depth).append(' ');
    if (!(tree instanceof final Element element)) {
      lines.append(leaf(tree)).append('\n');
      return;
    }
    lines.append("ELEMENT ").append(describe(element.name())).append('\n');
    for (final QNm namespace : element.namespaces()) {
      lines.append("  NAMESPACE ").append(namespace.getPrefix()).append('=').append(namespace.getNamespaceURI());
      lines.append('\n');
    }
    for (final Attribute attribute : element.attributes()) {
      lines.append("  ATTRIBUTE ").append(describe(attribute)).append('\n');
    }
    for (final Tree child : element.children()) {
      exact(child, depth + 1, lines);
    }
  }

  /**
   * One line per node with the bindings in scope: where a binding is declared, and the order of
   * attributes, which means nothing in XML, are left out.
   *
   * @param outer the bindings in scope where the tree stands
   */
  public static String inScope(final Tree tree, final Map<String, String> outer) {
    final StringBuilder lines = new StringBuilder();
    inScope(tree, 0, outer, lines);
    return lines.toString();
  }

  private static void inScope(final Tree tree, final int depth, final Map<String, String> outer,
      final StringBuilder lines) {
    lines.append(depth).append(' ');
    if (!(tree instanceof final Element element)) {
      lines.append(leaf(tree)).append('\n');
      return;
    }
    final Map<String, String> scope = new TreeMap<>(outer);
    for (final QNm namespace : element.namespaces()) {
      scope.put(namespace.getPrefix(), namespace.getNamespaceURI());
    }
    scope.values().removeIf(String::isEmpty);
    final Set<String> attributes = new TreeSet<>();
    for (final Attribute attribute : element.attributes()) {
      attributes.add(describe(attribute));
    }
    lines.append("ELEMENT ").append(describe(element.name())).append(' ').append(attributes);
    lines.append(" scope ").append(scope).append('\n');
    for (final Tree child : element.children()) {
      inScope(child, depth + 1, scope, lines);
    }
  }

  private static String leaf(final Tree tree) {
    return switch (tree) {
      case final Text text -> "TEXT " + quote(text.value());
      case final Comment comment -> "COMMENT " + quote(comment.value());
      case final Instruction instruction ->
        "PROCESSING_INSTRUCTION " + instruction.target() + ' ' + quote(instruction.data());
      case final Element element -> throw new AssertionError(element);
    };
  }

  private static String describe(final Attribute attribute) {
    return describe(attribute.name()) + '=' + quote(attribute.value());
  }

  private static String describe(final QNm name) {
    return '{' + name.getNamespaceURI() + '}' + name.getPrefix() + ':' + name.getLocalName();
  }

  private static String quote(final String value) {
    return '[' + value.replace("\r", "\\r").replace("\n", "\\n") + ']';
  }
}
