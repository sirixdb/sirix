package io.sirix.query.node;

import io.brackit.query.Query;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.node.Node;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.node.xml.XmlTrees;
import io.sirix.access.node.xml.XmlTrees.Attribute;
import io.sirix.access.node.xml.XmlTrees.Comment;
import io.sirix.access.node.xml.XmlTrees.Element;
import io.sirix.access.node.xml.XmlTrees.Instruction;
import io.sirix.access.node.xml.XmlTrees.Place;
import io.sirix.access.node.xml.XmlTrees.Text;
import io.sirix.access.node.xml.XmlTrees.Tree;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * QRY-908: a random tree that an updating expression inserts, or puts in the place of a node, is
 * stored node by node as the query holds it, whether the query constructs it or selects it from
 * another resource, and what the serializer writes of the result is read back as the same nodes.
 */
class XmlQueryInsertPropertyTest {

  private static final String DATABASE = "insert";

  private static final Tree MARK = new Element(new QNm("mark"), List.of(), List.of(), List.of());

  /** The places an updating expression names, each beside the only child {@code mark} of the root. */
  private enum Update {
    AS_FIRST("insert nodes %s as first into %s/*"), AS_LAST("insert nodes %s as last into %s/*"), INTO(
        "insert nodes %s into %s/*"), BEFORE("insert nodes %s before %s/*/*"), AFTER(
            "insert nodes %s after %s/*/*"), REPLACE("replace node %2$s/*/* with %1$s");

    private final String expression;

    Update(final String expression) {
      this.expression = expression;
    }
  }

  private enum Origin {
    CONSTRUCTED, STORED
  }

  private static Path directory;
  private static BasicXmlDBStore store;
  private static SirixCompileChain chain;
  private static SirixQueryContext context;
  private static XmlDBCollection collection;
  private static int resources;

  @BeforeContainer
  static void open() throws IOException {
    directory = Files.createTempDirectory("sirix-query-insert-property-");
    store = BasicXmlDBStore.newBuilder().location(directory).build();
    chain = SirixCompileChain.createWithNodeStore(store);
    context = SirixQueryContext.createWithNodeStore(store);
    collection = store.create(DATABASE);
  }

  @AfterContainer
  static void close() throws IOException {
    context.close();
    chain.close();
    store.close();
    try (final var files = Files.walk(directory)) {
      for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(file);
      }
    }
  }

  @Provide
  Arbitrary<Tree> trees() {
    return Arbitraries.frequencyOf(Tuple.of(4, XmlTrees.boundElements()), Tuple.of(1, XmlTrees.leaves()));
  }

  @Provide
  Arbitrary<String> defaultNamespaces() {
    return Arbitraries.of("", "urn:a", "urn:outer");
  }

  @Verifies("QRY-908")
  @Property(tries = 250)
  void whatAQueryInsertsIsStoredAndReadBack(@ForAll("trees") final Tree tree, @ForAll final Update update,
      @ForAll final Origin origin, @ForAll("defaultNamespaces") final String defaultNamespace) {
    final Tree content = origin == Origin.CONSTRUCTED
        ? parsable(XmlTrees.joined(tree))
        : XmlTrees.joined(tree);
    final XmlResourceSession target = create(defaultNamespace, MARK);
    final String source;
    if (origin == Origin.STORED) {
      create("", content);
      source = "xn:doc('" + DATABASE + "','r" + resources + "')/*/node()";
    } else {
      source = construct(content);
    }
    run(String.format(update.expression, source, "xn:doc('" + DATABASE + "','r" + (origin == Origin.STORED
        ? resources - 1
        : resources) + "')"));

    final Tree inserted = removesInheritedDefault(content);
    final Tree mark = new Element(new QNm(defaultNamespace, "", "mark"), List.of(), List.of(), List.of());
    assertStoredAndWritten(target, defaultNamespace, switch (update) {
      case AS_FIRST, BEFORE -> List.of(inserted, mark);
      case AS_LAST, INTO, AFTER -> List.of(mark, inserted);
      case REPLACE -> List.of(inserted);
    });
  }

  /** The node calls of the XML store take a node of another resource without a query. */
  @Verifies("QRY-908")
  @Property(tries = 100)
  void aNodeGivenToAnotherNodeIsStoredAndReadBack(@ForAll("trees") final Tree tree, @ForAll final Update update) {
    final Tree content = XmlTrees.joined(tree);
    final XmlResourceSession source = create("", content);
    final XmlResourceSession target = create("", MARK);
    try (final XmlNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
        final XmlNodeTrx writer = target.beginNodeTrx()) {
      reader.moveToFirstChild();
      reader.moveToFirstChild();
      final Node<?> node = new XmlDBNode(reader, collection);
      writer.moveToFirstChild();
      final XmlDBNode root = new XmlDBNode(writer, collection);
      writer.moveToFirstChild();
      final XmlDBNode mark = new XmlDBNode(writer, collection);
      switch (update) {
        case AS_FIRST -> root.prepend(node);
        case AS_LAST, INTO -> root.append(node);
        case BEFORE -> mark.insertBefore(node);
        case AFTER -> mark.insertAfter(node);
        case REPLACE -> mark.replaceWith(node);
      }
      writer.commit();
    }
    assertStoredAndWritten(target, "", switch (update) {
      case AS_FIRST, BEFORE -> List.of(content, MARK);
      case AS_LAST, INTO, AFTER -> List.of(MARK, content);
      case REPLACE -> List.of(content);
    });
  }

  @Provide
  Arbitrary<List<QNm>> attributeNames() {
    return Combinators.combine(Arbitraries.of("", "p", "ns_1"), Arbitraries.of("", "urn:a", "urn:b"),
        Arbitraries.of("a", "b", "c"))
                      .filter((prefix, uri, local) -> prefix.isEmpty() || !uri.isEmpty())
                      .as((prefix, uri, local) -> new QNm(uri, prefix, local))
                      .list()
                      .ofMaxSize(5);
  }

  @Provide
  Arbitrary<Map<String, String>> bindings() {
    return Arbitraries.maps(Arbitraries.of("", "p", "ns_1", "ns_2"), Arbitraries.of("urn:a", "urn:b")).ofMaxSize(3);
  }

  /**
   * Attributes set one after the other keep their namespaces and values, below any bindings. The
   * model is the scope of the element: it decides whether an attribute is refused and which prefix it
   * gets.
   */
  @Verifies("QRY-908")
  @Property(tries = 200)
  void anAttributeKeepsItsNamespaceBelowAnyBindings(@ForAll("bindings") final Map<String, String> outer,
      @ForAll("bindings") final Map<String, String> own, @ForAll("attributeNames") final List<QNm> names) {
    final Map<String, String> scope = new HashMap<>(outer);
    scope.putAll(own);
    final String defaultNamespace = scope.getOrDefault("", "");
    final List<QNm> declared = declarations(own);
    final XmlResourceSession target =
        create("", new Element(new QNm(outer.getOrDefault("", ""), "", "outer"), declarations(outer), List.of(),
            List.of(new Element(new QNm(defaultNamespace, "", "inner"), declared, List.of(), List.of()))));
    final Map<String, Attribute> attributes = new LinkedHashMap<>();
    for (int i = 0; i < names.size(); i++) {
      final QNm name = names.get(i);
      final String uri = name.getNamespaceURI();
      final String value = Integer.toString(i);
      final String update = "insert nodes attribute {QName('" + uri + "','" + name + "')} {'" + value
          + "'} into xn:doc('" + DATABASE + "','r" + resources + "')/*/*/*";
      String prefix = name.getPrefix();
      if (prefix.isEmpty() && !uri.isEmpty()) {
        int number = 1;
        while (!uri.equals(scope.getOrDefault("ns_" + number, uri))) {
          number++;
        }
        prefix = "ns_" + number;
      }
      if (!prefix.isEmpty() && !uri.equals(scope.getOrDefault(prefix, uri))) {
        assertThrows(AssertionError.class, () -> run(update));
        continue;
      }
      if (!prefix.isEmpty() && scope.putIfAbsent(prefix, uri) == null) {
        declared.add(new QNm(uri, prefix, ""));
      }
      run(update);
      // An attribute the element has already keeps its node, prefix included, and takes the value.
      final QNm stored = new QNm(uri, prefix, name.getLocalName());
      attributes.merge('{' + uri + '}' + name.getLocalName(), new Attribute(stored, value),
          (present, set) -> new Attribute(present.name(), set.value()));
    }
    assertStoredAndWritten(target, "",
        List.of(new Element(new QNm(outer.getOrDefault("", ""), "", "outer"), declarations(outer), List.of(),
            List.of(new Element(new QNm(defaultNamespace, "", "inner"), declared, List.copyOf(attributes.values()),
                List.of())))));
  }

  private static List<QNm> declarations(final Map<String, String> bindings) {
    final List<QNm> namespaces = new ArrayList<>();
    bindings.forEach((prefix, uri) -> namespaces.add(new QNm(uri, prefix, "")));
    return namespaces;
  }

  private static void run(final String query) {
    try {
      new Query(chain, query).execute(context);
    } catch (final RuntimeException failure) {
      context.setUpdateList(null);
      throw new AssertionError("the query cannot be applied: " + failure.getMessage() + "\n" + query, failure);
    }
  }

  /**
   * {@code <r>child</r>}, with a default namespace if one is given, as revision 1 of a new resource.
   */
  private static XmlResourceSession create(final String defaultNamespace, final Tree child) {
    final String name = "r" + ++resources;
    final var database = collection.getDatabase();
    database.createResource(ResourceConfiguration.newBuilder(name).build());
    final XmlResourceSession session = database.beginResourceSession(name);
    try (final XmlNodeTrx writer = session.beginNodeTrx()) {
      writer.insertElementAsFirstChild(new QNm(defaultNamespace, "", "r"));
      if (!defaultNamespace.isEmpty()) {
        writer.insertNamespace(new QNm(defaultNamespace, "", "")).moveToParent();
      }
      XmlTrees.insert(writer, child.equals(MARK)
          ? new Element(new QNm(defaultNamespace, "", "mark"), List.of(), List.of(), List.of())
          : child, Place.FIRST_CHILD);
      writer.commit();
    }
    return session;
  }

  private static void assertStoredAndWritten(final XmlResourceSession session, final String defaultNamespace,
      final List<Tree> children) {
    final Tree expected = new Element(new QNm(defaultNamespace, "", "r"), List.of(new QNm(defaultNamespace, "", "")),
        List.of(), children);
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      assertTrue(reader.moveToFirstChild());
      assertEquals(XmlTrees.inScope(expected, Map.of()),
          XmlTrees.inScope(XmlTrees.read(reader, reader.getNodeKey()), Map.of()), "stored");
    }
    final var written = new ByteArrayOutputStream();
    new XmlSerializer.XmlSerializerBuilder(session, written).build().call();
    assertEquals(XmlTrees.inScope(XmlTrees.asWritten(expected), Map.of()),
        XmlTrees.inScope(XmlTrees.parse(written.toString(StandardCharsets.UTF_8)), Map.of()), "written");
  }

  /**
   * The root of an inserted element has no default namespace unless it declares one, whatever the
   * default namespace of the target is.
   */
  private static Tree removesInheritedDefault(final Tree tree) {
    if (!(tree instanceof final Element element)
        || element.namespaces().stream().anyMatch(namespace -> namespace.getPrefix().isEmpty())) {
      return tree;
    }
    final List<QNm> namespaces = new ArrayList<>(element.namespaces());
    namespaces.add(new QNm("", "", ""));
    return new Element(element.name(), namespaces, element.attributes(), element.children());
  }

  // ------------------------------------------------------------- the tree as a query

  /** The query parser refuses a direct constructor with a full stop in a name (err:XPST0003). */
  private static Tree parsable(final Tree tree) {
    return tree instanceof final Element element
        ? new Element(parsable(element.name()), element.namespaces(),
            element.attributes()
                   .stream()
                   .map(attribute -> new Attribute(parsable(attribute.name()), attribute.value()))
                   .toList(),
            element.children().stream().map(XmlQueryInsertPropertyTest::parsable).toList())
        : tree;
  }

  private static QNm parsable(final QNm name) {
    return new QNm(name.getNamespaceURI(), name.getPrefix(), name.getLocalName().replace('.', '-'));
  }

  private static String construct(final Tree tree) {
    return switch (tree) {
      case final Text text -> "text {" + string(text.value()) + "}";
      case final Comment comment -> "comment {" + string(comment.value()) + "}";
      case final Instruction instruction ->
        "processing-instruction " + instruction.target() + " {" + string(instruction.data()) + "}";
      case final Element element -> {
        final StringBuilder query = new StringBuilder("<").append(element.name());
        for (final QNm namespace : element.namespaces()) {
          query.append(namespace.getPrefix().isEmpty()
              ? " xmlns"
              : " xmlns:" + namespace.getPrefix());
          query.append("=\"").append(namespace.getNamespaceURI()).append('"');
        }
        for (final Attribute attribute : element.attributes()) {
          query.append(' ').append(attribute.name()).append("=\"{").append(string(attribute.value())).append("}\"");
        }
        query.append('>');
        element.children().forEach(child -> query.append('{').append(construct(child)).append('}'));
        yield query.append("</").append(element.name()).append('>').toString();
      }
    };
  }

  /**
   * An expression for a string, by its code points: the query parser turns a carriage return in a
   * literal into a line feed, written as a reference or not, and refuses characters of plane 16.
   */
  private static String string(final String value) {
    return value.isEmpty()
        ? "''"
        : value.codePoints()
               .mapToObj(Integer::toString)
               .collect(Collectors.joining(",", "codepoints-to-string((", "))"));
  }
}
