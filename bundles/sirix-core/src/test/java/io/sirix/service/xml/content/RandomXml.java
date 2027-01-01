package io.sirix.service.xml.content;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Tuple;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Random XML documents with their content. A document is a tree of items; the tree says how the
 * document is written and which items it has, so the expected content never comes from a parser.
 */
public final class RandomXml {

  /** The white space of XML 1.0. */
  private static final String WHITE_SPACE = " \t\r\n";

  private static final List<String> URIS = List.of("u:d", "u:p", "u:q", "u:p2");

  private RandomXml() {}

  /** A document. */
  public record Document(List<Node> before, Element root, List<Node> after, String space) {

    /** The text of the document. */
    public String text() {
      final StringBuilder text = new StringBuilder();
      before.forEach(node -> text.append(space).append(node.text()));
      text.append(space).append(root.text());
      after.forEach(node -> text.append(space).append(node.text()));
      return text.append(space).toString();
    }

    /** Its items, all of them. */
    public List<String> content() {
      return content(false);
    }

    /** Its items, those without its texts of white space only if {@code dropping}. */
    public List<String> content(final boolean dropping) {
      final Items items = new Items(dropping);
      before.forEach(node -> node.addTo(items, Map.of("", ""), false));
      root.addTo(items, Map.of("", ""), false);
      after.forEach(node -> node.addTo(items, Map.of("", ""), false));
      return items.items;
    }

    @Override
    public String toString() {
      return text().replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t");
    }
  }

  /** The items so far, and the run of text that no other item has ended yet. */
  private static final class Items {

    private final List<String> items = new ArrayList<>();

    private final StringBuilder run = new StringBuilder();

    private final boolean dropping;

    Items(final boolean dropping) {
      this.dropping = dropping;
    }

    void endRun(final boolean preserved) {
      final boolean onlyWhiteSpace = run.chars().allMatch(character -> WHITE_SPACE.indexOf(character) >= 0);
      if (!run.isEmpty() && (!dropping || preserved || !onlyWhiteSpace)) {
        items.add(XmlContent.text(run.toString()));
      }
      run.setLength(0);
    }
  }

  /** A part of a document. */
  public sealed interface Node {

    String text();

    void addTo(Items items, Map<String, String> scope, boolean preserved);
  }

  /** A part of a run of text: how it is written and what it means. */
  public record Text(String text, String value) implements Node {

    @Override
    public void addTo(final Items items, final Map<String, String> scope, final boolean preserved) {
      items.run.append(value);
    }
  }

  /** A comment. */
  public record Comment(String value) implements Node {

    @Override
    public String text() {
      return "<!--" + value + "-->";
    }

    @Override
    public void addTo(final Items items, final Map<String, String> scope, final boolean preserved) {
      items.endRun(preserved);
      items.items.add(XmlContent.comment(value));
    }
  }

  /** A processing instruction. */
  public record Instruction(String target, String space, String data) implements Node {

    @Override
    public String text() {
      return "<?" + target + (data.isEmpty()
          ? ""
          : space + data) + "?>";
    }

    @Override
    public void addTo(final Items items, final Map<String, String> scope, final boolean preserved) {
      items.endRun(preserved);
      items.items.add(XmlContent.instruction(target, data));
    }
  }

  /** An attribute; the prefix is one that the root element declares. */
  public record Attribute(String prefix, String local, List<Text> value) {
  }

  /** An element. A prefix without a declaration in scope is declared at the element. */
  public record Element(String prefix, String local, Map<String, String> bindings, List<Attribute> attributes,
      @Nullable String space, List<Node> children, boolean shortForm) implements Node {

    private String name() {
      return qualified(prefix, local);
    }

    /** The attributes without those that have the name of one before them. */
    private Map<String, Attribute> distinct() {
      final Map<String, Attribute> distinct = new HashMap<>();
      attributes.forEach(attribute -> distinct.putIfAbsent(qualified(attribute.prefix, attribute.local), attribute));
      return distinct;
    }

    @Override
    public String text() {
      final StringBuilder text = new StringBuilder("<").append(name());
      bindings.forEach((bound, uri) -> text.append(bound.isEmpty()
          ? " xmlns='"
          : " xmlns:" + bound + "='").append(uri).append("'"));
      if (space != null) {
        text.append(" xml:space='").append(space).append("'");
      }
      distinct().forEach((name, attribute) -> {
        text.append("\n ").append(name).append("=\"");
        attribute.value.forEach(part -> text.append(part.text));
        text.append("\"");
      });
      if (children.isEmpty() && shortForm) {
        return text.append("/>").toString();
      }
      text.append(">");
      children.forEach(child -> text.append(child.text()));
      return text.append("</").append(name()).append(" >").toString();
    }

    @Override
    public void addTo(final Items items, final Map<String, String> outer, final boolean preservedOutside) {
      items.endRun(preservedOutside);
      final boolean preserved = space == null
          ? preservedOutside
          : space.equals("preserve");
      final Map<String, String> scope = new HashMap<>(outer);
      scope.putAll(bindings);
      final TreeSet<String> declared = new TreeSet<>();
      bindings.forEach((bound, uri) -> declared.add(XmlContent.binding(bound, uri)));
      final TreeSet<String> values = new TreeSet<>();
      if (space != null) {
        values.add(XmlContent.attribute("xml:space", "http://www.w3.org/XML/1998/namespace", space));
      }
      distinct().forEach((name, attribute) -> {
        final StringBuilder value = new StringBuilder();
        attribute.value.forEach(part -> value.append(part.value));
        values.add(XmlContent.attribute(name, attribute.prefix.isEmpty()
            ? ""
            : scope.getOrDefault(attribute.prefix, ""), value.toString()));
      });
      items.items.add(XmlContent.start(name(), scope.getOrDefault(prefix, ""), declared, values));
      children.forEach(child -> child.addTo(items, scope, preserved));
      items.endRun(preserved);
      items.items.add("end");
    }
  }

  private static String qualified(final String prefix, final String local) {
    return prefix.isEmpty()
        ? local
        : prefix + ":" + local;
  }

  /** Documents of any content. */
  public static Arbitrary<Document> documents() {
    final Arbitrary<List<Node>> around =
        Arbitraries.<Node>oneOf(comments().map(node -> node), instructions().map(node -> node)).list().ofMaxSize(2);
    return Combinators.combine(around, elements(3), around, Arbitraries.of("", "", "\n", " \r\n\t"))
                      .as((before, root, after, space) -> {
                        // The names of all prefixes are bound at the root, so any element may use them.
                        final Map<String, String> bindings = new HashMap<>(root.bindings);
                        bindings.putIfAbsent("p", "u:p");
                        bindings.putIfAbsent("q", "u:q");
                        return new Document(before, new Element(root.prefix, root.local, bindings, root.attributes,
                            root.space, root.children, root.shortForm), after, space);
                      });
  }

  private static Arbitrary<Element> elements(final int depth) {
    final Arbitrary<String> prefix = Arbitraries.of("", "", "p", "q");
    final Arbitrary<Map<String, String>> bindings = Arbitraries.frequencyOf(Tuple.of(4, Arbitraries.just(Map.of())),
        Tuple.of(1, Arbitraries.of(URIS).map(uri -> Map.of("", uri))),
        Tuple.of(1, Arbitraries.of(Map.of("", ""), Map.of("p", "u:p2"), Map.of("n", "u:unused"))));
    final Arbitrary<Attribute> attribute =
        Combinators.combine(prefix, Arbitraries.of("x", "y"), values()).as(Attribute::new);
    Arbitrary<Node> child = Arbitraries.oneOf(texts().map(node -> node), texts().map(node -> node),
        comments().map(node -> node), instructions().map(node -> node));
    if (depth > 0) {
      child = Arbitraries.oneOf(child, elements(depth - 1).map(node -> node));
    }
    return Combinators.combine(prefix, Arbitraries.of("a", "b", "long-name"), bindings, attribute.list().ofMaxSize(2),
        Arbitraries.of("", "", "", "", "preserve", "default"), child.list().ofMaxSize(5), Arbitraries.of(true, false))
                      .as((bound, local, map, attributes, space, children, shortForm) -> new Element(bound, local, map,
                          attributes, space.isEmpty()
                              ? null
                              : space,
                          children, shortForm));
  }

  /** A character as it stands in a text, in a value of an attribute, and in neither changed. */
  private static Arbitrary<Text> characters(final boolean attribute) {
    return Arbitraries.of(new Text("a", "a"), new Text(" ", " "), new Text(" ", " "), new Text("  ", "  "),
        new Text("\n", attribute
            ? " "
            : "\n"),
        new Text("\r\n", attribute
            ? " "
            : "\n"),
        // A lone CR is a line end too.
        new Text("\rb", attribute
            ? " b"
            : "\nb"),
        new Text("\t", attribute
            ? " "
            : "\t"),
        new Text("&#13;", "\r"), new Text("&#xA;", "\n"), new Text("&#9;", "\t"), new Text("&#32;", " "),
        new Text("&amp;", "&"), new Text("&lt;", "<"), new Text("&gt;", ">"), new Text("&quot;", "\""),
        new Text("'", "'"), new Text("]]", "]]"), new Text("\u00e4", "\u00e4"), new Text("\u00a0", "\u00a0"),
        new Text("\u0085", "\u0085"), new Text("\u2028", "\u2028"), new Text("\ud83d\ude00", "\ud83d\ude00"),
        new Text("&#x1F600;", "\ud83d\ude00"));
  }

  private static Arbitrary<List<Text>> values() {
    return characters(true).list().ofMaxSize(4);
  }

  private static Arbitrary<Text> texts() {
    final Arbitrary<Text> plain = characters(false).list().ofMinSize(1).ofMaxSize(5).map(RandomXml::join);
    final Arbitrary<Text> section = Arbitraries.of("", " ", "\n", " a ", "<b> &amp; </b>", "\t\u00a0")
                                               .map(value -> new Text("<![CDATA[" + value + "]]>", value));
    // White space only, and a text longer than the buffers of a parser.
    final Arbitrary<Text> space = Arbitraries.of(" ", "\n  ", "\t", "\n\n").map(value -> new Text(value, value));
    final Arbitrary<Text> lengthy =
        Arbitraries.integers()
                   .between(2_000, 20_000)
                   .map(length -> new Text(" x\u00e4".repeat(length / 3), " x\u00e4".repeat(length / 3)));
    return Arbitraries.frequencyOf(Tuple.of(8, plain), Tuple.of(6, space), Tuple.of(4, section), Tuple.of(1, lengthy));
  }

  private static Text join(final List<Text> parts) {
    final StringBuilder text = new StringBuilder();
    final StringBuilder value = new StringBuilder();
    for (final Text part : parts) {
      text.append(part.text);
      value.append(part.value);
    }
    return new Text(text.toString(), value.toString());
  }

  private static Arbitrary<Comment> comments() {
    return Arbitraries.of("", " ", " a ", "a", "\n b & <c>\n", "\u00a0", "a - b").map(Comment::new);
  }

  private static Arbitrary<Instruction> instructions() {
    return Combinators.combine(Arbitraries.of("t", "audit"), Arbitraries.of(" ", " \n "),
        Arbitraries.of("", "a", "a  b ", "x='&amp;' <y>", "\u00e4\n")).as(Instruction::new);
  }
}
