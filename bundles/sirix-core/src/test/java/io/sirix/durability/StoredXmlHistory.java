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
import io.sirix.durability.StoredHistory.Plan;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.projection.GlobalValueDictionary;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.projection.ProjectionIndexMetadata;
import io.sirix.index.projection.ProjectionIndexRowGroupPage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.page.PageConstants;
import io.sirix.settings.StringCompressionType;
import org.jspecify.annotations.Nullable;
import org.roaringbitmap.longlong.LongIterator;

import java.nio.file.Files;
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

/**
 * The counterpart of {@link StoredHistory} for XML: elements, attributes, text, comments and
 * processing instructions, with NAME, PATH and CAS indexes, written by a random history, and beside
 * it a model of every revision in plain Java objects.
 *
 * <p>
 * The seed decides whether the store keeps Dewey IDs and whether it compresses long texts. Only the
 * strings of JSON are compressed with symbol tables, so a plan with them asks this store for
 * something that it does not do.
 */
public final class StoredXmlHistory implements ModelledHistory {

  private static final String RESOURCE = "resource";
  /** The elements of a record that the projection holds, in stores that have one. */
  private static final List<String> PROJECTED = List.of("name", "note");

  /** FMT-505: the type name of the resource has one occurrence in each of them. */
  private static final List<NodeKind> TYPE_NAME_DICTIONARIES =
      List.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE, NodeKind.NAMESPACE, NodeKind.PROCESSING_INSTRUCTION);

  private final Plan plan;
  /** Whether the store has a projection. */
  private final boolean projection;
  private final java.nio.file.Path location;
  private final String resource;
  /** Index 0 is the empty revision of the bootstrap. */
  private final List<Node> revisions = new ArrayList<>();
  private final SplittableRandom random;
  private String when = "";
  private long compared;
  /** The Dewey ID of the node read last; null in a store that keeps none. */
  private @Nullable SirixDeweyID last;

  public StoredXmlHistory(final Plan plan, final boolean projection, final java.nio.file.Path location) {
    this(plan, projection, location, RESOURCE);
  }

  /** The history of one resource; {@link #create} makes the database unless another one did. */
  public StoredXmlHistory(final Plan plan, final boolean projection, final java.nio.file.Path location,
      final String resource) {
    this.plan = plan;
    this.projection = projection;
    this.location = location;
    this.resource = resource;
    random = new SplittableRandom(plan.seed());
  }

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

  @Override
  public StoredXmlHistory continuedAt(final java.nio.file.Path copy, final int newest) {
    final StoredXmlHistory continued = new StoredXmlHistory(plan, projection, copy, resource);
    continued.revisions.addAll(revisions.subList(0, newest + 1));
    return continued;
  }

  @Override
  public void revertedElsewhere(final int revision) {
    revisions.add(revisions.get(revision).copy());
  }

  @Override
  public int newestRevision() {
    return revisions.size() - 1;
  }

  @Override
  public int recoveredRevision(final java.nio.file.Path crashed) {
    Databases.clearGlobalCaches();
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(crashed);
        XmlResourceSession session = database.beginResourceSession(resource)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  @Override
  public Phrases.Use valuePageUse() {
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(location);
        XmlResourceSession session = database.beginResourceSession(resource);
        XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      return Phrases.Use.of(reader.getStorageEngineReader());
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Writing
  // ---------------------------------------------------------------------------------------------

  private static Path<QNm> path(final String path) {
    return Path.parse(path);
  }

  @Override
  public void create() {
    if (!Files.exists(location)) {
      Databases.createXmlDatabase(new DatabaseConfiguration(location));
    }
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(location)) {
      database.createResource(ResourceConfiguration.newBuilder(resource)
                                                   .versioningApproach(plan.versioning())
                                                   .maxNumberOfRevisionsToRestore(plan.window())
                                                   .buildPathSummary(true)
                                                   .stringCompressionType(plan.symbolTables()
                                                       ? StringCompressionType.FSST
                                                       : StringCompressionType.NONE)
                                                   .useDeweyIDs(random.nextBoolean())
                                                   .useTextCompression(random.nextBoolean())
                                                   .build());
      try (XmlResourceSession session = database.beginResourceSession(resource);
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
        for (int row = 0; row < plan.records(); row++) {
          insertRecord(writer, root);
        }
        // A projection needs the path of its records.
        if (projection) {
          session.getWtxIndexController(writer.getRevisionNumber())
                 .createIndexes(Set.of(IndexDefs.createProjectionIdxDef(path("/root/record"),
                     PROJECTED.stream().map(name -> path("/root/record/" + name)).toList(), List.of(Type.STR, Type.STR),
                     0, IndexDef.DbType.XML)), writer);
        }
        writer.commit();
        revisions.add(new Node(NodeKind.ELEMENT, "none", null));
        revisions.add(root);
      }
    }
  }

  @Override
  public String step() {
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(location);
        XmlResourceSession session = database.beginResourceSession(resource);
        XmlNodeTrx writer = session.beginNodeTrx()) {
      final int newest = newestRevision();
      final int kind = random.nextInt(12);
      if (kind == 0 && newest > 4) {
        final int target = newest - random.nextInt(1, 4);
        writer.truncateTo(target);
        revisions.subList(target + 1, revisions.size()).clear();
        return "truncate to " + target;
      }
      final StringBuilder what = new StringBuilder();
      Node root = revisions.getLast().copy();
      if (kind == 1) {
        what.append("rollback, ");
        edit(writer, root.copy(), 10);
        writer.rollback();
      } else if (kind == 2) {
        final int target = 1 + random.nextInt(newest);
        what.append("revert to ").append(target).append(", ");
        writer.revertTo(target);
        root = revisions.get(target).copy();
      }
      final int edits = switch (kind) {
        case 2, 3 -> 0;
        case 4 -> 2 * plan.records();
        case 5, 6 -> 1;
        default -> 1 + random.nextInt(40);
      };
      edit(writer, root, edits);
      if (plan.symbolTables() && kind != 2 && kind != 3) {
        phrases(writer, root);
      }
      writer.commit();
      revisions.add(root);
      return what.append("commit of ").append(edits).append(" edits").toString();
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

  /** Puts phrases of the era into some records, or into all of them. */
  private void phrases(final XmlNodeTrx writer, final Node root) {
    final int share = 1 + random.nextInt(3);
    for (final Node recordNode : root.children) {
      if (random.nextInt(share) == 0) {
        for (final Node child : recordNode.children) {
          if ("phrase".equals(child.name)) {
            set(writer, child.children.getFirst(), Phrases.of(random, era()));
          }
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
    for (int phrase = 0; plan.symbolTables() && phrase < Phrases.PER_RECORD; phrase++) {
      writer.insertElementAsRightSibling(new QNm("phrase"));
      textElement(writer, recordNode, "phrase", Phrases.of(random, era()));
    }
  }

  private void textElement(final XmlNodeTrx writer, final Node recordNode, final String name) {
    textElement(writer, recordNode, name, text());
  }

  private void textElement(final XmlNodeTrx writer, final Node recordNode, final String name, final String value) {
    final Node element = new Node(NodeKind.ELEMENT, name, null);
    child(writer, recordNode, element);
    final Node text = new Node(NodeKind.TEXT, null, value);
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
        ? OddValues.anySize(random, plan.longestText())
        : OddValues.text(random));
    return text.isEmpty()
        ? "x"
        : text;
  }

  /** The vocabulary changes with every second revision. */
  private int era() {
    return revisions.size() / 2;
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

  @Override
  public long everyRevision(final java.nio.file.Path store, final int newest, final String what,
      final boolean recovered) {
    final long before = compared;
    Databases.clearGlobalCaches();
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(store);
        XmlResourceSession session = database.beginResourceSession(resource)) {
      when = plan + "\n  " + what;
      same(newest, session.getMostRecentRevisionNumber(), "newest revision");
      for (int revision = 1; revision <= newest; revision++) {
        when = plan + "\n  " + what + "\n  revision " + revision;
        final Node root = revisions.get(revision);
        try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          reader.moveToDocumentRoot();
          last = session.getResourceConfig().areDeweyIDsStored
              ? reader.getDeweyID()
              : null;
          same(true, reader.moveToFirstChild(), "the document has a node");
          for (final NodeKind kind : TYPE_NAME_DICTIONARIES) {
            same(1L, reader.getNameCount("xs:untyped", kind), "the type name among the names of " + kind);
          }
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
    return compared - before;
  }

  /** The Dewey IDs of the store give the order of the document. */
  private void follows(final XmlNodeReadOnlyTrx reader) {
    if (last != null) {
      final SirixDeweyID found = reader.getDeweyID();
      same(true, found != null && last.compareTo(found) < 0,
          "Dewey ID " + found + " of node " + reader.getNodeKey() + " follows " + last);
      last = found;
    }
  }

  private void node(final XmlNodeReadOnlyTrx reader, final Node node, final long parent, final long left) {
    final String at = "node " + node.key;
    follows(reader);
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
        follows(reader);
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
    if (projection) {
      projection(storage, root);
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

  /** Every cell of the projection that says it is exact has the text of the element. */
  private void projection(final StorageEngineReader storage, final Node root) {
    final ProjectionIndexMetadata metadata =
        ProjectionIndexMetadata.parse(ProjectionIndexHOTStorage.readMetadataBlob(storage, 0));
    same(true, metadata != null && !metadata.isStale(), "the projection is usable");
    final Map<Long, Node> records = new TreeMap<>();
    root.children.forEach(recordNode -> records.put(recordNode.key, recordNode));
    for (final byte[] payload : ProjectionIndexHOTStorage.readAllRowGroupsFromColumnSegmentSlots(storage, 0,
        metadata.rowGroupCount())) {
      final ProjectionIndexRowGroupPage rows = ProjectionIndexRowGroupPage.deserialize(payload);
      for (int row = 0; row < rows.getRowCount(); row++) {
        final Node recordNode = records.remove(rows.recordKeys()[row]);
        same(true, recordNode != null, "projection row " + rows.recordKeys()[row] + " belongs to a record");
        Objects.requireNonNull(recordNode);
        for (int column = 0; column < PROJECTED.size(); column++) {
          final String name = PROJECTED.get(column);
          final String at = "projection, record " + rows.recordKeys()[row] + ", " + name;
          final String text = recordNode.children.stream()
                                                 .filter(child -> name.equals(child.name))
                                                 .map(child -> child.children.getFirst().text())
                                                 .findFirst()
                                                 .orElse(null);
          if ((rows.presenceColumnBits(column)[row >> 6] >>> row & 1) == 0) {
            same(true, text == null || rows.columnUnrepresentable(column), at + " is absent and the column says so");
          } else if (!rows.columnUnrepresentable(column)) {
            same(ProjectionIndexRowGroupPage.COLUMN_KIND_STRING_GLOBAL, rows.columnKind(column), at + ", its column");
            same(text, GlobalValueDictionary.value(metadata.valueDictionaryHeaderKey(column),
                (int) rows.numericColumn(column)[row], storage), at);
          }
        }
      }
    }
    same(Set.of(), records.keySet(), "records without a row in the projection");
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
