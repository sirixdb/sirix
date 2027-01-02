/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.query.losssearch;

import io.brackit.query.Query;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.losssearch.PageForms;
import io.sirix.page.ForcedForms;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.node.BasicXmlDBStore;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.settings.VersioningType;
import java.io.ByteArrayOutputStream;
import java.io.PrintWriter;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.xml.sax.InputSource;

/**
 * Random histories of updating queries over an XML document. Every change is made to a plain tree of the test as well; each
 * revision is compared with the tree of its time, and scans of the indexes are compared with a count in the tree.
 *
 * <p>
 * Arguments: an empty directory and the seeds. {@code -Dloss.steps} sets the number of queries.
 */
public final class XmlUpdateQuerySearch {

  private static final String DOCUMENT = "xn:doc('db','r')";
  private static final String[] ELEMENTS = {"a", "b", "c", "rec", "é", "p-q"};
  private static final String[] ATTRIBUTES = {"i", "j", "k"};
  private static final String[] TEXTS = {"x", "1", "true", " a b ", "a text that is longer than sixteen bytes", "ü€", "🙂",
      "a<b&c>'\"", "]]>", "{curly}", "tab\tin"};

  private static final class Element {
    private String name;
    private final TreeMap<String, String> attributes = new TreeMap<>();
    /** Elements and texts; no text is empty, and no two stand side by side. */
    private final List<Object> children = new ArrayList<>();

    private Element(final String name) {
      this.name = name;
    }

    /** What the data model does after an update: texts side by side become one, and an empty one goes. */
    private void merge() {
      for (int i = children.size() - 1; i >= 0; i--) {
        if (!(children.get(i) instanceof final String text)) {
          ((Element) children.get(i)).merge();
        } else if (text.isEmpty()) {
          children.remove(i);
          if (i < children.size() && i > 0 && children.get(i) instanceof final String next
              && children.get(i - 1) instanceof final String before) {
            children.set(i - 1, before + next);
            children.remove(i);
          }
        } else if (i + 1 < children.size() && children.get(i + 1) instanceof final String next) {
          children.set(i, text + next);
          children.remove(i + 1);
        }
      }
    }
  }

  /** A child of an element, or the element itself if {@code at} is negative, and the path that a query takes there. */
  private record Place(Element parent, int at, String path) {
    private Object value() {
      return at < 0
          ? parent
          : parent.children.get(at);
    }
  }

  private final Random random;
  private final SirixCompileChain chain;
  private final SirixQueryContext context;
  private final List<String> revisions = new ArrayList<>();
  private final List<String> queries = new ArrayList<>();
  private final boolean trace = Boolean.getBoolean("loss.trace");
  private final boolean[] indexes = new boolean[3];
  private Element root;
  private int counted;

  private XmlUpdateQuerySearch(final Random random, final SirixCompileChain chain, final SirixQueryContext context) {
    this.random = random;
    this.chain = chain;
    this.context = context;
  }

  public static void main(final String[] args) throws Exception {
    boolean failed = false;
    for (int i = 1; i < args.length; i++) {
      final long seed = Long.parseLong(args[i]);
      final Path directory = Files.createDirectories(Path.of(args[0], "x" + seed));
      final Random random = new Random(seed * 0x9E3779B97F4A7C15L + 5);
      final VersioningType versioning = VersioningType.valueOf(System.getProperty("loss.versioning",
          VersioningType.values()[random.nextInt(4)].name()));
      final boolean summary = random.nextInt(6) != 0;
      final boolean dewey = random.nextInt(3) == 0;
      final HashType hashes = HashType.values()[random.nextInt(HashType.values().length)];
      final String plan = "seed " + seed + ' ' + versioning + " summary " + summary + " dewey " + dewey + " hashes " + hashes;
      XmlUpdateQuerySearch search = null;
      final PageForms forms = PageForms.of(seed);
      try (ForcedForms _ = forms.force(seed);
          var store = BasicXmlDBStore.newBuilder()
                                      .location(directory)
                                      .versioningType(versioning)
                                      .buildPathSummary(summary)
                                      .storeDeweyIds(dewey)
                                      .hashType(hashes)
                                      .storeNodeHistory(random.nextBoolean())
                                      .build();
          var context = SirixQueryContext.createWithNodeStore(store);
          var chain = SirixCompileChain.createWithNodeStore(store)) {
        search = new XmlUpdateQuerySearch(random, chain, context);
        search.live(Integer.getInteger("loss.steps", 60), summary);
        final Database<XmlResourceSession> database = store.lookup("db").getDatabase();
        try (XmlResourceSession session = database.beginResourceSession("r")) {
          search.compare(session);
        }
        System.out.println("OK xmlupdates histories=1 commits=" + search.revisions.size() + " queries=" + search.queries.size()
            + " counted=" + search.counted + ' ' + PageForms.counts() + " | " + plan + ' ' + forms);
      } catch (final Exception | AssertionError e) {
        failed = true;
        final StringWriter text = new StringWriter();
        e.printStackTrace(new PrintWriter(text));
        System.out.println("FAILED xmlupdates | " + plan + ' ' + forms + "\nlast queries:\n" + (search == null
            ? ""
            : String.join("\n", search.queries.subList(Math.max(0, search.queries.size() - 4), search.queries.size())))
            + '\n' + text);
      }
    }
    System.exit(failed
        ? 1
        : 0);
  }

  private void live(final int steps, final boolean summary) throws Exception {
    root = new Element("r");
    for (int i = random.nextInt(8); i >= 0; i--) {
      root.children.add(element(3));
    }
    root.merge();
    run("xn:store('db','r'," + constructor(root) + ")");
    revisions.add(print(root));
    for (int i = 0; i < steps; i++) {
      final int kind = random.nextInt(20);
      if (kind == 0) {
        index(summary);
      } else if (kind < 5) {
        count();
      } else {
        final String change = change();
        root.merge();
        run("let $d := " + DOCUMENT + " return " + change);
        revisions.add(print(root));
      }
    }
  }

  private void index(final boolean summary) throws Exception {
    final int kind = summary
        ? random.nextInt(3)
        : 2;
    if (indexes[kind]) {
      return;
    }
    final String made = switch (kind) {
      case 0 -> "xn:create-cas-index($d,'xs:string','//@i')";
      case 1 -> "xn:create-path-index($d,'//b')";
      default -> "xn:create-name-index($d,())";
    };
    run("let $d := " + DOCUMENT + " let $i := " + made + " return sdb:commit($d)");
    revisions.add(print(root));
    indexes[kind] = true;
  }

  /** Counts through an index where there is one, and through the document. */
  private void count() throws Exception {
    final List<Element> all = new ArrayList<>();
    collect(root, all);
    final String wanted = TEXTS[random.nextInt(4)];
    final String name = ELEMENTS[random.nextInt(4)];
    if (indexes[0]) {
      expect(all.stream().filter(element -> wanted.equals(element.attributes.get("i"))).count(),
          "count(xn:scan-cas-index(" + DOCUMENT + ", 0, '" + wanted + "', true(), '==', '//@i'))");
    }
    if (indexes[1]) {
      expect(all.stream().filter(element -> element.name.equals("b")).count(),
          "count(xn:scan-path-index(" + DOCUMENT + ", 0, '//b'))");
    }
    if (indexes[2]) {
      expect(all.stream().filter(element -> element.name.equals(name)).count(), "let $d := " + DOCUMENT
          + " return count(xn:scan-name-index($d, xn:find-name-index($d, xs:QName('" + name + "')), xs:QName('" + name + "')))");
    }
    expect(all.stream().filter(element -> element.name.equals(name) && wanted.equals(element.attributes.get("i"))).count(),
        "count(" + DOCUMENT + "//" + name + "[?@i = '" + wanted + "'])");
    expect(all.stream().filter(element -> element.name.equals(name)
        && element.children.stream().anyMatch(wanted::equals)).count(),
        "count(" + DOCUMENT + "//" + name + "[?text() = '" + wanted + "'])");
  }

  private void expect(final long expected, final String query) throws Exception {
    final String found = run(query);
    if (!String.valueOf(expected).equals(found)) {
      throw new AssertionError("counted " + found + " and not " + expected);
    }
    counted++;
  }

  private static void collect(final Element element, final List<Element> all) {
    all.add(element);
    for (final Object child : element.children) {
      if (child instanceof final Element one) {
        collect(one, all);
      }
    }
  }

  /** Changes the tree and gives the expression that does the same. */
  private String change() {
    final List<Place> places = new ArrayList<>();
    places.add(new Place(root, -1, "$d/r"));
    for (int i = 0; i < places.size(); i++) {
      if (places.get(i).value() instanceof final Element element) {
        for (int k = 0; k < element.children.size(); k++) {
          places.add(new Place(element, k, places.get(i).path + "/node()[?position()=" + (k + 1) + ']'));
        }
      }
    }
    for (;;) {
      final Place place = places.get(random.nextInt(places.size()));
      final boolean top = place.at < 0;
      final Object value = place.value();
      final Element element = value instanceof final Element one
          ? one
          : null;
      switch (random.nextInt(11)) {
        case 0, 1 -> {
          if (element != null) {
            final Object fresh = content();
            final boolean first = random.nextBoolean();
            element.children.add(first
                ? 0
                : element.children.size(), fresh);
            return "insert nodes " + constructor(fresh) + " as " + (first
                ? "first"
                : "last") + " into " + place.path;
          }
        }
        case 2, 3 -> {
          if (!top) {
            final Object fresh = content();
            final boolean before = random.nextBoolean();
            place.parent.children.add(before
                ? place.at
                : place.at + 1, fresh);
            return "insert nodes " + constructor(fresh) + (before
                ? " before "
                : " after ") + place.path;
          }
        }
        case 4 -> {
          if (!top) {
            place.parent.children.remove(place.at);
            return "delete nodes " + place.path;
          }
        }
        case 5 -> {
          if (!top) {
            final Object fresh = content();
            place.parent.children.set(place.at, fresh);
            return "replace node " + place.path + " with " + constructor(fresh);
          }
        }
        case 6 -> {
          final String text = text();
          if (element == null) {
            place.parent.children.set(place.at, text);
          } else if (!top) {
            element.children.clear();
            element.children.add(text);
          } else {
            continue;
          }
          return "replace value of node " + place.path + " with " + literal(text);
        }
        case 7 -> {
          if (element != null && !top) {
            element.name = ELEMENTS[random.nextInt(ELEMENTS.length)];
            return "rename node " + place.path + " as '" + element.name + '\'';
          }
        }
        default -> {
          if (element != null) {
            return attribute(place, element);
          }
        }
      }
    }
  }

  private String attribute(final Place place, final Element element) {
    final String name = ATTRIBUTES[random.nextInt(ATTRIBUTES.length)];
    final String text = text();
    final String there = place.path + "/@" + name;
    if (!element.attributes.containsKey(name)) {
      element.attributes.put(name, text);
      return "insert nodes attribute " + name + " {" + literal(text) + "} into " + place.path;
    }
    switch (random.nextInt(4)) {
      case 0 -> {
        element.attributes.remove(name);
        return "delete nodes " + there;
      }
      case 1 -> {
        element.attributes.put(name, text);
        return "replace value of node " + there + " with " + literal(text);
      }
      case 2 -> {
        final String other = "n" + random.nextInt(1_000_000);
        element.attributes.put(other, element.attributes.remove(name));
        return "rename node " + there + " as '" + other + '\'';
      }
      default -> {
        final String other = "m" + random.nextInt(1_000_000);
        element.attributes.remove(name);
        element.attributes.put(other, text);
        return "replace node " + there + " with attribute " + other + " {" + literal(text) + '}';
      }
    }
  }

  private Object content() {
    return random.nextInt(3) == 0
        ? text()
        : element(2);
  }

  private String text() {
    return random.nextInt(12) == 0
        ? "long ".repeat(1 + random.nextInt(600)) + random.nextInt(9)
        : TEXTS[random.nextInt(TEXTS.length)];
  }

  private Element element(final int depth) {
    final Element element = new Element(ELEMENTS[random.nextInt(ELEMENTS.length)]);
    for (final String name : ATTRIBUTES) {
      if (random.nextInt(3) == 0) {
        element.attributes.put(name, text());
      }
    }
    for (int i = depth == 0
        ? 0
        : random.nextInt(4); i > 0; i--) {
      element.children.add(random.nextBoolean()
          ? text()
          : element(depth - 1));
    }
    element.merge();
    return element;
  }

  /** The node in a query: computed constructors keep every space and need no escapes but those of a literal. */
  private static String constructor(final Object value) {
    if (value instanceof final String text) {
      return "text {" + literal(text) + '}';
    }
    final Element element = (Element) value;
    final List<String> parts = new ArrayList<>();
    element.attributes.forEach((name, text) -> parts.add("attribute " + name + " {" + literal(text) + '}'));
    for (final Object child : element.children) {
      parts.add(constructor(child));
    }
    return "element " + element.name + " {" + String.join(", ", parts) + '}';
  }

  private static String literal(final String text) {
    return '\'' + text.replace("&", "&amp;").replace("'", "''") + '\'';
  }

  private static String print(final Object value) {
    if (value instanceof final String text) {
      return escape(text);
    }
    final Element element = (Element) value;
    final StringBuilder text = new StringBuilder("<").append(element.name);
    element.attributes.forEach((name, one) -> text.append(' ').append(name).append("=\"").append(escape(one)).append('"'));
    text.append('>');
    for (final Object child : element.children) {
      text.append(print(child));
    }
    return text.append("</").append(element.name).append('>').toString();
  }

  private static String escape(final String text) {
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;").replace("\t", "&#9;");
  }

  private String run(final String query) throws Exception {
    queries.add(query);
    if (trace) {
      System.err.println(query);
    }
    final StringWriter text = new StringWriter();
    try (PrintWriter out = new PrintWriter(text)) {
      new Query(chain, query).serialize(context, out);
    }
    return text.toString();
  }

  private void compare(final XmlResourceSession session) throws Exception {
    if (session.getMostRecentRevisionNumber() != revisions.size()) {
      throw new AssertionError(session.getMostRecentRevisionNumber() + " revisions and not " + revisions.size());
    }
    for (int revision = 1; revision <= revisions.size(); revision++) {
      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      XmlSerializer.newBuilder(session, out, revision).build().call();
      final String found = canonical(out.toString(StandardCharsets.UTF_8));
      if (!revisions.get(revision - 1).equals(found)) {
        throw new AssertionError("revision " + revision + "\n expected " + revisions.get(revision - 1) + "\n found    " + found);
      }
    }
  }

  /** The same document with the attributes in the order of their names. */
  private static String canonical(final String xml) throws Exception {
    final Node document = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new InputSource(new StringReader(xml)));
    return print(tree(document.getFirstChild()));
  }

  private static Element tree(final Node node) {
    final Element element = new Element(node.getNodeName());
    final NamedNodeMap attributes = node.getAttributes();
    for (int i = 0; i < attributes.getLength(); i++) {
      if (attributes.item(i).getNodeName().equals("xmlns") && attributes.item(i).getNodeValue().isEmpty()) {
        continue; // It says what holds without it.
      }
      element.attributes.put(attributes.item(i).getNodeName(), attributes.item(i).getNodeValue());
    }
    for (Node child = node.getFirstChild(); child != null; child = child.getNextSibling()) {
      element.children.add(child.getNodeType() == Node.ELEMENT_NODE
          ? tree(child)
          : child.getNodeValue());
    }
    return element;
  }
}
