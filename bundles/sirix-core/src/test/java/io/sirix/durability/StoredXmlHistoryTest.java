package io.sirix.durability;

import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import io.sirix.page.PageConstants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.roaringbitmap.longlong.LongIterator;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * The counterpart of {@link StoredHistoryDifferentialTest} for XML: elements, attributes, text,
 * comments and processing instructions of a random history, read back completely from every
 * revision after every commit, through the cursor and the NAME, PATH and CAS indexes.
 *
 * <p>
 * Two things are left out because the store fails in them whatever its format
 * (docs/FORMAT_INTEGRATION.md, "Found on main as well"): text compression and Dewey IDs.
 */
final class StoredXmlHistoryTest {

  private static final int COUNT = Integer.getInteger("sirix.history.count", 1);
  private static final int STEPS = Integer.getInteger("sirix.history.steps", 9);
  private static final int RECORDS = Integer.getInteger("sirix.history.records", 40);
  private static final long SEED = Long.getLong("sirix.history.seed", 1);
  private static final String RESOURCE = "resource";

  @TempDir
  java.nio.file.Path directory;

  private SplittableRandom random = new SplittableRandom(SEED);
  private int longest;
  private String when = "";
  private long compared;

  private static final class Node {
    long key = -1;
    final NodeKind kind;
    @Nullable
    String name;
    @Nullable
    String value;
    final List<Node> attributes = new ArrayList<>();
    final List<Node> children = new ArrayList<>();

    Node(final NodeKind kind, final @Nullable String name, final @Nullable String value) {
      this.kind = kind;
      this.name = name;
      this.value = value;
    }

    String text() {
      return Objects.requireNonNull(value, "value");
    }

    Node copy() {
      final Node copy = new Node(kind, name, value);
      copy.key = key;
      attributes.forEach(attribute -> copy.attributes.add(attribute.copy()));
      children.forEach(child -> copy.children.add(child.copy()));
      return copy;
    }

    void collect(final List<Node> nodes) {
      nodes.add(this);
      nodes.addAll(attributes);
      children.forEach(child -> child.collect(nodes));
    }

    List<Node> all() {
      final List<Node> nodes = new ArrayList<>();
      collect(nodes);
      return nodes;
    }
  }

  static Stream<Arguments> stores() {
    final List<Arguments> stores = new ArrayList<>();
    for (final VersioningType versioning : VersioningType.values()) {
      for (final int window : new int[] {1, 2, 3, 8}) {
        stores.add(Arguments.of(versioning, window));
      }
    }
    return stores.stream();
  }

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest(name = "{0}, window {1}")
  @MethodSource("stores")
  @Verifies("VER-101")
  @Verifies("VER-301")
  @Verifies("VER-307")
  @Verifies("TXN-204")
  void everyRevisionIsWholeAfterEveryCommit(final VersioningType versioning, final int window) {
    int written = 0;
    for (int i = 0; i < COUNT; i++) {
      final java.nio.file.Path store = directory.resolve("history-" + i);
      final String plan = "seed " + (SEED + i) + ", " + versioning + ", window " + window + ", " + RECORDS + " records";
      random = new SplittableRandom(SEED + i);
      longest = i % 4 == 3
          ? 70_000
          : 3_000;
      final List<Node> revisions = new ArrayList<>();
      try {
        when = plan + ", the load";
        create(store, versioning, window, revisions);
        readAll(store, revisions);
        for (int step = 1; step <= STEPS; step++) {
          when = plan + ", step " + step;
          Databases.clearGlobalCaches();
          step(store, revisions);
          readAll(store, revisions);
        }
      } catch (final RuntimeException e) {
        throw new AssertionError(when + ": the store failed", e);
      }
      written += revisions.size() - 1;
      Databases.clearGlobalCaches();
      Databases.removeDatabase(store);
    }
    System.out.printf(
        "XML, %s, window %d: %d histories from seed %d, %d revisions at their ends, %d answers compared%n", versioning,
        window, COUNT, SEED, written, compared);
  }

  // ---------------------------------------------------------------------------------------------
  // Writing
  // ---------------------------------------------------------------------------------------------

  private static Path<QNm> path(final String path) {
    return Path.parse(path);
  }

  private void create(final java.nio.file.Path store, final VersioningType versioning, final int window,
      final List<Node> revisions) {
    Databases.createXmlDatabase(new DatabaseConfiguration(store));
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .buildPathSummary(true)
                                                   .build());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE);
          XmlNodeTrx writer = session.beginNodeTrx()) {
        final Node root = new Node(NodeKind.ELEMENT, "root", null);
        writer.insertElementAsFirstChild(new QNm("root"));
        wrote(writer, root);
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML),
                   IndexDefs.createPathIdxDef(Set.of(path("/root/record/note")), 0, IndexDef.DbType.XML),
                   IndexDefs.createCASIdxDef(false, Type.LON, Set.of(path("/root/record/@price")), 0,
                       IndexDef.DbType.XML),
                   IndexDefs.createCASIdxDef(false, Type.STR, Set.of(path("/root/record/name")), 1,
                       IndexDef.DbType.XML)),
                   writer);
        for (int recordIndex = 0; recordIndex < RECORDS; recordIndex++) {
          insertRecord(writer, root);
        }
        writer.commit();
        revisions.add(new Node(NodeKind.ELEMENT, "none", null));
        revisions.add(root);
      }
    }
  }

  private void step(final java.nio.file.Path store, final List<Node> revisions) {
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store);
        XmlResourceSession session = database.beginResourceSession(RESOURCE);
        XmlNodeTrx writer = session.beginNodeTrx()) {
      final int newest = revisions.size() - 1;
      final int kind = random.nextInt(12);
      if (kind == 0 && newest > 4) {
        final int target = newest - random.nextInt(1, 4);
        when += ", truncate to " + target;
        writer.truncateTo(target);
        revisions.subList(target + 1, revisions.size()).clear();
        return;
      }
      Node root = revisions.getLast().copy();
      if (kind == 1) {
        when += ", rollback";
        edit(writer, root.copy(), 10);
        writer.rollback();
      } else if (kind == 2) {
        final int target = 1 + random.nextInt(newest);
        when += ", revert to " + target;
        writer.revertTo(target);
        root = revisions.get(target).copy();
      }
      final int edits = switch (kind) {
        case 2, 3 -> 0;
        case 4 -> 2 * RECORDS;
        case 5, 6 -> 1;
        default -> 1 + random.nextInt(40);
      };
      when += ", " + edits + " edits";
      edit(writer, root, edits);
      writer.commit();
      revisions.add(root);
    }
  }

  private void edit(final XmlNodeTrx writer, final Node root, final int edits) {
    for (int edit = 0; edit < edits; edit++) {
      final int kind = random.nextInt(12);
      if (root.children.size() < 2 || kind == 0) {
        insertRecord(writer, root);
        continue;
      }
      final Node recordNode = root.children.get(random.nextInt(root.children.size()));
      switch (kind) {
        case 1 -> {
          writer.moveTo(recordNode.key);
          writer.remove();
          root.children.remove(recordNode);
        }
        case 2, 3 -> move(writer, root, recordNode);
        case 4, 5 -> set(writer, recordNode.attributes.getFirst(), Integer.toString(random.nextInt(-20, 20)));
        case 6 -> {
          writer.moveTo(recordNode.attributes.getLast().key);
          writer.remove();
          recordNode.attributes.removeLast();
          attribute(writer, recordNode, "text", legal(OddValues.text(random)));
        }
        case 7 -> {
          final Node renamed = recordNode.children.get(1);
          final String name = "note".equals(renamed.name)
              ? "remark"
              : "note";
          writer.moveTo(renamed.key);
          writer.setName(new QNm(name));
          renamed.name = name;
        }
        default -> {
          final Node holder = recordNode.children.get(random.nextInt(recordNode.children.size()));
          set(writer, holder.kind == NodeKind.ELEMENT
              ? holder.children.getFirst()
              : holder, text());
        }
      }
    }
  }

  private void set(final XmlNodeTrx writer, final Node node, final String value) {
    if (value.equals(node.value)) {
      return;
    }
    writer.moveTo(node.key);
    writer.setValue(value);
    node.value = value;
  }

  private static void move(final XmlNodeTrx writer, final Node root, final Node recordNode) {
    if (root.children.getFirst() == recordNode) {
      return;
    }
    final Node neighbour = root.children.get(root.children.indexOf(recordNode) / 2);
    if (neighbour == root.children.getFirst()) {
      writer.moveTo(root.key);
      writer.moveSubtreeToFirstChild(recordNode.key);
    } else {
      writer.moveTo(neighbour.key);
      writer.moveSubtreeToLeftSibling(recordNode.key);
    }
    root.children.remove(recordNode);
    root.children.add(root.children.indexOf(neighbour), recordNode);
  }

  private void insertRecord(final XmlNodeTrx writer, final Node root) {
    final Node recordNode = new Node(NodeKind.ELEMENT, "record", null);
    final int at = root.children.isEmpty() || random.nextInt(4) != 0
        ? root.children.size()
        : random.nextInt(root.children.size());
    if (at == 0) {
      writer.moveTo(root.key);
      writer.insertElementAsFirstChild(new QNm("record"));
    } else {
      writer.moveTo(root.children.get(at - 1).key);
      writer.insertElementAsRightSibling(new QNm("record"));
    }
    root.children.add(at, recordNode);
    wrote(writer, recordNode);
    attribute(writer, recordNode, "price", Integer.toString(random.nextInt(-20, 20)));
    attribute(writer, recordNode, "text", legal(OddValues.text(random)));
    writer.moveTo(recordNode.key);
    writer.insertElementAsFirstChild(new QNm("name"));
    textElement(writer, recordNode, "name");
    writer.insertElementAsRightSibling(new QNm("note"));
    textElement(writer, recordNode, "note");
    final String comment = text();
    writer.insertCommentAsRightSibling(comment);
    child(writer, recordNode, new Node(NodeKind.COMMENT, null, comment));
    final String instruction = text();
    writer.insertPIAsRightSibling("target", instruction);
    child(writer, recordNode, new Node(NodeKind.PROCESSING_INSTRUCTION, "target", instruction));
  }

  private void textElement(final XmlNodeTrx writer, final Node recordNode, final String name) {
    final Node element = new Node(NodeKind.ELEMENT, name, null);
    child(writer, recordNode, element);
    final Node text = new Node(NodeKind.TEXT, null, text());
    writer.insertTextAsFirstChild(text.value);
    child(writer, element, text);
    writer.moveTo(element.key);
  }

  private void child(final XmlNodeTrx writer, final Node parent, final Node child) {
    parent.children.add(child);
    wrote(writer, child);
  }

  private void attribute(final XmlNodeTrx writer, final Node recordNode, final String name, final String value) {
    writer.moveTo(recordNode.key);
    writer.insertAttribute(new QNm(name), value);
    final Node attribute = new Node(NodeKind.ATTRIBUTE, name, value);
    recordNode.attributes.add(attribute);
    wrote(writer, attribute);
  }

  private static void wrote(final XmlNodeTrx writer, final Node node) {
    node.key = writer.getNodeKey();
  }

  /** A text that XML allows in a comment and in an instruction as well, and never an empty one. */
  private String text() {
    final String text = legal(random.nextInt(3) == 0
        ? OddValues.anySize(random, longest)
        : OddValues.text(random));
    return text.isEmpty()
        ? "x"
        : text;
  }

  private static String legal(final String text) {
    return text.replaceAll("[\\x00-\\x1f\\ufffe\\uffff]", "_").replace("-", "_").replace("?>", "__");
  }

  // ---------------------------------------------------------------------------------------------
  // Reading
  // ---------------------------------------------------------------------------------------------

  private void same(final @Nullable Object expected, final @Nullable Object found, final String what) {
    compared++;
    if (!Objects.equals(expected, found)) {
      throw new AssertionError(when + ": " + what + "\n  expected " + cut(expected) + "\n  found    " + cut(found));
    }
  }

  private static String cut(final @Nullable Object value) {
    final String text = String.valueOf(value);
    return text.length() <= 600
        ? text
        : text.substring(0, 600) + "... (" + text.length() + " characters)";
  }

  private void readAll(final java.nio.file.Path store, final List<Node> revisions) {
    final String step = when;
    Databases.clearGlobalCaches();
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store);
        XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      same(revisions.size() - 1, session.getMostRecentRevisionNumber(), "newest revision");
      for (int revision = 1; revision < revisions.size(); revision++) {
        when = step + "\n  revision " + revision;
        final Node root = revisions.get(revision);
        try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          reader.moveToDocumentRoot();
          same(true, reader.moveToFirstChild(), "the document has a node");
          node(reader, root, 0, -1);
          same(false, reader.moveToRightSibling(), "the document has a second node");
          for (final Node node : root.all()) {
            same(true, reader.moveTo(node.key), "node " + node.key + " exists");
            value(reader, node);
          }
          indexes(session, reader, root, revision);
        }
      }
    }
    when = step;
  }

  private void node(final XmlNodeReadOnlyTrx reader, final Node node, final long parent, final long left) {
    final String at = "node " + node.key;
    same(node.key, reader.getNodeKey(), "node key below " + parent + " behind " + left);
    same(parent, reader.getParentKey(), "parent of " + at);
    same(left, reader.hasLeftSibling()
        ? reader.getLeftSiblingKey()
        : -1L, "left sibling of " + at);
    value(reader, node);
    if (node.kind == NodeKind.ELEMENT) {
      same(node.attributes.size(), reader.getAttributeCount(), "attributes of " + at);
      final Set<Long> attributes = new TreeSet<>();
      for (int i = 0; i < node.attributes.size(); i++) {
        same(true, reader.moveToAttribute(i), "attribute " + i + " of " + at);
        attributes.add(reader.getNodeKey());
        reader.moveTo(node.key);
      }
      final Set<Long> expected = new TreeSet<>();
      node.attributes.forEach(attribute -> expected.add(attribute.key));
      same(expected, attributes, "attributes of " + at);
      same((long) node.children.size(), reader.getChildCount(), "children of " + at);
      long before = -1;
      boolean more = reader.moveToFirstChild();
      for (final Node child : node.children) {
        same(true, more, "child " + child.key + " of " + at + " exists");
        node(reader, child, node.key, before);
        before = child.key;
        more = reader.moveToRightSibling();
      }
      same(false, more, "more children of " + at);
      reader.moveTo(node.key);
    }
  }

  private void value(final XmlNodeReadOnlyTrx reader, final Node node) {
    same(node.kind, reader.getKind(), "kind of node " + node.key);
    if (node.name != null) {
      same(node.name, reader.getName().getLocalName(), "name of node " + node.key);
    }
    if (node.value != null) {
      same(node.value, reader.getValue(), "value of node " + node.key);
    }
  }

  private void indexes(final XmlResourceSession session, final XmlNodeReadOnlyTrx reader, final Node root,
      final int revision) {
    final var controller = session.getRtxIndexController(revision);
    final StorageEngineReader storage = reader.getStorageEngineReader();
    final IndexDef names = controller.getIndexes().getIndexDef(PageConstants.XML_NAME_INDEX_OFFSET, IndexType.NAME);
    final Map<String, Set<Long>> named = new TreeMap<>();
    for (final Node node : root.all()) {
      if (node.kind == NodeKind.ELEMENT) {
        named.computeIfAbsent(node.name, ignored -> new TreeSet<>()).add(node.key);
      }
    }
    for (final String name : List.of("root", "record", "name", "note", "remark", "absent")) {
      same(named.getOrDefault(name, Set.of()),
          collect(controller.openNameIndex(storage, names, controller.createNameFilter(Set.of(name)))),
          "name index, " + name);
    }
    final IndexDef paths = controller.getIndexes().getIndexDef(0, IndexType.PATH);
    same(named.getOrDefault("note", Set.of()),
        collect(
            controller.openPathIndex(storage, paths, controller.createPathFilter(Set.of("/root/record/note"), reader))),
        "path index");
    final IndexDef prices = controller.getIndexes().getIndexDef(0, IndexType.CAS);
    for (int price = -20; price < 20; price += 3) {
      final int bound = price;
      same(keys(root, node -> node.attributes.getFirst(), node -> Integer.parseInt(node.text()) == bound),
          collect(controller.openCASIndex(storage, prices, controller.createCASFilter(Set.of("/root/record/@price"),
              new Int64(price), SearchMode.EQUAL, new XmlPCRCollector(reader)))),
          "price = " + price);
      same(keys(root, node -> node.attributes.getFirst(), node -> Integer.parseInt(node.text()) > bound),
          collect(controller.openCASIndex(storage, prices, controller.createCASFilter(Set.of("/root/record/@price"),
              new Int64(price), SearchMode.GREATER, new XmlPCRCollector(reader)))),
          "price > " + price);
    }
    final IndexDef texts = controller.getIndexes().getIndexDef(1, IndexType.CAS);
    final Set<String> asked = new TreeSet<>();
    for (final Node recordNode : root.children) {
      final String text = recordNode.children.getFirst().children.getFirst().text();
      if (asked.add(text)) {
        same(keys(root, node -> node.children.getFirst().children.getFirst(), node -> text.equals(node.value)),
            collect(controller.openCASIndex(storage, texts, controller.createCASFilter(Set.of("/root/record/name"),
                new Str(text), SearchMode.EQUAL, new XmlPCRCollector(reader)))),
            "name = " + cut(text));
      }
    }
  }

  /** Which node of a record a value index lists. */
  @FunctionalInterface
  private interface Indexed {
    Node of(Node recordNode);
  }

  private static Set<Long> keys(final Node root, final Indexed indexed, final Predicate<Node> filter) {
    final Set<Long> keys = new TreeSet<>();
    for (final Node recordNode : root.children) {
      final Node node = indexed.of(recordNode);
      if (filter.test(node)) {
        keys.add(node.key);
      }
    }
    return keys;
  }

  private static Set<Long> collect(final Iterator<NodeReferences> hits) {
    final Set<Long> keys = new TreeSet<>();
    while (hits.hasNext()) {
      final LongIterator postings = hits.next().getNodeKeys().getLongIterator();
      while (postings.hasNext()) {
        if (!keys.add(postings.next())) {
          throw new AssertionError("an index names a node twice");
        }
      }
    }
    return keys;
  }
}
