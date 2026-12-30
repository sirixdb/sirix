/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.fidelity;

import static java.util.Objects.requireNonNull;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.RegionCompressionType;
import io.sirix.settings.StringCompressionType;
import io.sirix.settings.VersioningType;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.TreeMap;
import javax.xml.parsers.DocumentBuilderFactory;
import org.jspecify.annotations.Nullable;
import org.w3c.dom.Document;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;

/**
 * One random history of an XML resource against a model outside the store. The model is a tree of
 * nodes with their names, attributes, namespaces and values; adjacent texts are one text, as in the
 * XML data model.
 */
final class XmlHistory implements AutoCloseable {

  private static final String RESOURCE = "resource";

  /** Local names in pairs with one hash each. */
  private static final String[] LOCALS = {"Aa", "BB", "AaAa", "BBBB", "AaBB", "a", "b", "é", "x-1"};
  /**
   * Prefix and URI belong together, so that a printed document always binds each prefix to one URI.
   */
  private static final String[][] SPACES =
      {{"", ""}, {"", ""}, {"Aa", "urn:Aa"}, {"BB", "urn:BB"}, {"p", "urn:ü?&\"<"}};

  enum Kind {
    ELEMENT, TEXT, COMMENT, PI
  }

  static final class XmlNode {
    final Kind kind;
    @Nullable
    XmlNode parent;
    @Nullable
    QNm name;
    String value;
    final TreeMap<String, String> attributes = new TreeMap<>();
    final TreeMap<String, String> namespaces = new TreeMap<>();
    final List<XmlNode> children = new ArrayList<>();

    XmlNode(final Kind kind, final @Nullable QNm name, final String value) {
      this.kind = kind;
      this.name = name;
      this.value = value;
    }

    /** The name of a node that has one. */
    QNm name() {
      return requireNonNull(name);
    }

    XmlNode copy() {
      final XmlNode copy = new XmlNode(kind, name, value);
      copy.attributes.putAll(attributes);
      copy.namespaces.putAll(namespaces);
      children.forEach(child -> copy.add(copy.children.size(), child.copy()));
      return copy;
    }

    void add(final int index, final XmlNode child) {
      child.parent = this;
      children.add(index, child);
    }

    boolean within(final XmlNode other) {
      for (XmlNode node = this; node != null; node = node.parent) {
        if (node == other) {
          return true;
        }
      }
      return false;
    }

    void all(final List<XmlNode> nodes) {
      nodes.add(this);
      children.forEach(child -> child.all(nodes));
    }

    String text() {
      final StringBuilder text = new StringBuilder();
      print(text, true);
      return text.toString();
    }

    /**
     * With {@code pis} the space between a target and its data; see the note at
     * {@link XmlHistory#content}.
     */
    void print(final StringBuilder text, final boolean namespacesToo) {
      switch (kind) {
        case TEXT -> text.append("T[").append(value).append(']');
        case COMMENT -> text.append("C[").append(value).append(']');
        case PI -> text.append("P[").append(name().getLocalName()).append(' ').append(value).append(']');
        case ELEMENT -> {
          text.append("E[")
              .append(name().getNamespaceURI())
              .append('|')
              .append(name().getPrefix())
              .append('|')
              .append(name().getLocalName())
              .append(attributes);
          if (namespacesToo) {
            text.append(namespaces);
          }
          children.forEach(child -> child.print(text, namespacesToo));
          text.append(']');
        }
      }
    }
  }

  private final SplittableRandom random;
  private final Path store;
  private final int bad;
  private final boolean deweyIDs;
  private final List<XmlNode> revisions = new ArrayList<>();
  final List<String> log = new ArrayList<>();
  int refused;
  int commits;
  private Database<XmlResourceSession> database;
  private XmlResourceSession session;
  private XmlNodeTrx writer;
  private XmlNode document;

  XmlHistory(final Path store, final long seed, final int bad) {
    this.store = store;
    this.bad = bad;
    random = new SplittableRandom(seed);
    deweyIDs = random.nextInt(2) == 0;
    final HashType hash = random.nextBoolean()
        ? HashType.ROLLING
        : HashType.NONE;
    final boolean pathSummary = random.nextInt(4) != 0;
    final ResourceConfiguration configuration =
        ResourceConfiguration.newBuilder(RESOURCE)
                             .versioningApproach(
                                 VersioningType.values()[(int) Math.floorMod(seed, VersioningType.values().length)])
                             .maxNumberOfRevisionsToRestore(1 + random.nextInt(5))
                             .hashType(hash)
                             .descendantCounts(hash != HashType.NONE || random.nextBoolean())
                             .useDeweyIDs(deweyIDs)
                             .useTextCompression(random.nextInt(3) != 0)
                             .buildPathSummary(pathSummary)
                             .buildPathStatistics(pathSummary && random.nextBoolean())
                             .storeChildCount(random.nextInt(4) != 0)
                             .storeNodeHistory(random.nextInt(4) != 0)
                             .storeDiffs(random.nextInt(4) != 0)
                             .storageType(random.nextBoolean()
                                 ? StorageType.FILE_CHANNEL
                                 : StorageType.MEMORY_MAPPED)
                             .customCommitTimestamps(random.nextBoolean())
                             .verifyChecksumsOnRead(random.nextInt(4) != 0)
                             .saltRecordPages(random.nextInt(4) != 0)
                             .repairBulkInsertHashes(random.nextBoolean())
                             .deweyIdSiblingDistance(2 + 2 * random.nextInt(9))
                             .regionCompressionType(
                                 RegionCompressionType.values()[random.nextInt(RegionCompressionType.values().length)])
                             .stringCompressionType(random.nextBoolean()
                                 ? StringCompressionType.FSST
                                 : StringCompressionType.NONE)
                             .build();
    log.add(configuration + "");
    Databases.createXmlDatabase(new DatabaseConfiguration(store));
    database = Databases.openXmlDatabase(store);
    database.createResource(configuration);
    session = database.beginResourceSession(RESOURCE);
    writer = session.beginNodeTrx();
    document = new XmlNode(Kind.ELEMENT, new QNm("", "", "root"), "");
    writer.insertElementAsFirstChild(document.name());
    // The node API leaves it to its caller to declare the prefixes it uses.
    for (int i = 2; i < SPACES.length; i++) {
      writer.insertNamespace(new QNm(SPACES[i][1], SPACES[i][0], ""));
      writer.moveToParent();
      document.namespaces.put(SPACES[i][0], SPACES[i][1]);
    }
    revisions.add(document);
    commit();
  }

  void run(final int steps) {
    for (int step = 0; step < steps; step++) {
      step();
      checkTree(writer, document, "the writer");
    }
    commit();
    reopen();
    for (int revision = 1; revision < revisions.size(); revision++) {
      check(revision);
    }
  }

  private void step() {
    switch (random.nextInt(18)) {
      case 0, 1 -> commit();
      case 2 -> {
        commit();
        reopen();
      }
      case 3 -> {
        if (random.nextInt(3) == 0) {
          log.add("rollback");
          writer.rollback();
          document = revisions.getLast().copy();
        }
      }
      case 4 -> {
        if (random.nextInt(3) == 0) {
          commit();
          final int target = 1 + random.nextInt(revisions.size() - 1);
          log.add("revertTo " + target);
          writer.revertTo(target);
          document = revisions.get(target).copy();
          commit();
        }
      }
      case 5 -> rename();
      case 6 -> remove();
      case 7, 8, 9 -> move();
      case 10 -> setValue();
      case 11, 12 -> attribute();
      case 13 -> namespace();
      case 14 -> insertText();
      default -> insert();
    }
  }

  // ---- calls ----

  private boolean attempt(final String what, final boolean refuse, final Runnable call) {
    log.add(what);
    if (!refuse) {
      call.run();
      return true;
    }
    refused++;
    final long cursor = writer.getNodeKey();
    try {
      call.run();
    } catch (final RuntimeException _) {
      if (writer.getNodeKey() != cursor) {
        throw new AssertionError("a refused call moved the cursor");
      }
      return false;
    }
    throw new AssertionError("accepted: " + what);
  }

  private void insert() {
    final XmlNode at = any(null);
    final Kind kind = Kind.values()[random.nextInt(4)];
    final QNm name = kind == Kind.ELEMENT
        ? name()
        : kind == Kind.PI
            ? new QNm("", "", LOCALS[random.nextInt(LOCALS.length)])
            : null;
    final String value = kind == Kind.ELEMENT
        ? ""
        : content(kind);
    final int side = at.kind == Kind.ELEMENT && (at.parent == null || random.nextBoolean())
        ? 0
        : 1 + random.nextInt(2);
    if (at.parent == null && side != 0) {
      return;
    }
    if (kind == Kind.TEXT && (value.isEmpty() || nextToText(at, side))) {
      return;
    }
    go(at);
    final boolean done =
        attempt("insert " + kind + " " + name + " at " + path(at) + " side " + side + " " + show(value),
            !storable(value), () -> {
              switch (kind) {
                case ELEMENT -> {
                  switch (side) {
                    case 0 -> writer.insertElementAsFirstChild(name);
                    case 1 -> writer.insertElementAsLeftSibling(name);
                    default -> writer.insertElementAsRightSibling(name);
                  }
                }
                case TEXT -> {
                  switch (side) {
                    case 0 -> writer.insertTextAsFirstChild(value);
                    case 1 -> writer.insertTextAsLeftSibling(value);
                    default -> writer.insertTextAsRightSibling(value);
                  }
                }
                case COMMENT -> {
                  switch (side) {
                    case 0 -> writer.insertCommentAsFirstChild(value);
                    case 1 -> writer.insertCommentAsLeftSibling(value);
                    default -> writer.insertCommentAsRightSibling(value);
                  }
                }
                case PI -> {
                  switch (side) {
                    case 0 -> writer.insertPIAsFirstChild(requireNonNull(name).getLocalName(), value);
                    case 1 -> writer.insertPIAsLeftSibling(requireNonNull(name).getLocalName(), value);
                    default -> writer.insertPIAsRightSibling(requireNonNull(name).getLocalName(), value);
                  }
                }
              }
            });
    if (done) {
      place(new XmlNode(kind, name, value), at, side);
    }
  }

  private static boolean nextToText(final XmlNode at, final int side) {
    if (side == 0) {
      return !at.children.isEmpty() && at.children.getFirst().kind == Kind.TEXT;
    }
    final XmlNode parent = requireNonNull(at.parent);
    final int index = parent.children.indexOf(at) + (side == 1
        ? -1
        : 1);
    return at.kind == Kind.TEXT
        || index >= 0 && index < parent.children.size() && parent.children.get(index).kind == Kind.TEXT;
  }

  private static void place(final XmlNode node, final XmlNode at, final int side) {
    if (side == 0) {
      at.add(0, node);
    } else {
      final XmlNode parent = requireNonNull(at.parent);
      parent.add(parent.children.indexOf(at) + side - 1, node);
    }
  }

  private void insertText() {
    final XmlNode at = any(Kind.ELEMENT);
    final XmlNode tree = new XmlNode(Kind.ELEMENT, name(), "");
    for (int i = random.nextInt(12); i > 0; i--) {
      final List<XmlNode> nodes = new ArrayList<>();
      tree.all(nodes);
      final XmlNode parent = nodes.get(random.nextInt(nodes.size()));
      if (parent.kind != Kind.ELEMENT) {
        continue;
      }
      final Kind kind = Kind.values()[random.nextInt(4)];
      final XmlNode child = switch (kind) {
        case ELEMENT -> new XmlNode(kind, name(), "");
        case PI -> new XmlNode(kind, new QNm("", "", LOCALS[random.nextInt(LOCALS.length)]), content(kind));
        default -> new XmlNode(kind, null, content(kind));
      };
      if (!storable(child.value) || kind == Kind.TEXT && (child.value.trim().isEmpty()
          || !parent.children.isEmpty() && parent.children.getLast().kind == Kind.TEXT)) {
        continue;
      }
      if (kind == Kind.ELEMENT && random.nextBoolean()) {
        child.attributes.put("|" + LOCALS[random.nextInt(LOCALS.length)], "v" + i);
      }
      parent.add(parent.children.size(), child);
    }
    final String xml = XmlText.write(tree);
    go(at);
    attempt("insert xml at " + path(at) + " " + show(xml), false,
        () -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml), XmlNodeTrx.Commit.No));
    declare(tree);
    trim(tree);
    at.add(0, tree);
  }

  /** An import leaves out the white space around a text and empty comments, and joins neighbours. */
  private static void trim(final XmlNode node) {
    if (node.kind == Kind.TEXT) {
      node.value = node.value.trim();
    }
    final List<XmlNode> children = new ArrayList<>();
    for (final XmlNode child : node.children) {
      trim(child);
      if (child.kind == Kind.TEXT && !children.isEmpty() && children.getLast().kind == Kind.TEXT) {
        final XmlNode last = children.getLast();
        last.value = last.value.concat(child.value);
      } else if (child.kind != Kind.COMMENT || !child.value.isEmpty()) {
        children.add(child);
      }
    }
    node.children.clear();
    node.children.addAll(children);
  }

  /** The declarations {@link XmlText} writes. */
  private static void declare(final XmlNode node) {
    if (node.kind == Kind.ELEMENT && !node.name().getPrefix().isEmpty()) {
      node.namespaces.put(node.name().getPrefix(), node.name().getNamespaceURI());
    }
    node.children.forEach(XmlHistory::declare);
  }

  private void attribute() {
    final XmlNode at = any(Kind.ELEMENT);
    final String[] space = SPACES[random.nextInt(SPACES.length)];
    final QNm name = new QNm(space[1], space[0], LOCALS[random.nextInt(LOCALS.length)]);
    final String value = RandomText.text(random, bad);
    go(at);
    if (attempt("attribute " + name + " at " + path(at) + " " + show(value), !storable(value),
        () -> writer.insertAttribute(name, value))) {
      at.attributes.put(name.getNamespaceURI() + "|" + name.getLocalName(), value);
    }
  }

  private void namespace() {
    final XmlNode at = any(Kind.ELEMENT);
    final String[] space = SPACES[2 + random.nextInt(SPACES.length - 2)];
    final boolean half = bad > 0 && random.nextInt(bad) == 0;
    final String prefix = half
        ? "bad"
        : space[0];
    final String uri = half
        ? random.nextBoolean()
            ? "urn:\uD800"
            : "urn:\u0001"
        : space[1];
    go(at);
    if (attempt("namespace " + show(prefix + "=" + uri) + " at " + path(at), half || at.namespaces.containsKey(prefix),
        () -> writer.insertNamespace(new QNm(uri, prefix, "")))) {
      at.namespaces.put(prefix, uri);
    }
  }

  private void rename() {
    final XmlNode node = any(Kind.ELEMENT);
    final QNm name = name();
    go(node);
    attempt("rename " + path(node) + " to " + name, false, () -> writer.setName(name));
    node.name = name;
  }

  private void remove() {
    final XmlNode node = any(null);
    if (node.parent == null) {
      return;
    }
    go(node);
    attempt("remove " + path(node), false, writer::remove);
    final XmlNode parent = node.parent;
    parent.children.remove(node);
    join(parent);
  }

  private void move() {
    final XmlNode node = any(null);
    final XmlNode at = any(null);
    final int side = at.kind == Kind.ELEMENT && (at.parent == null || random.nextBoolean())
        ? 0
        : 1 + random.nextInt(2);
    if (node.parent == null || at.within(node) || at.parent == null && side != 0) {
      return;
    }
    go(node);
    final long key = writer.getNodeKey();
    go(at);
    attempt("move " + path(node) + " to " + path(at) + " side " + side, false, () -> {
      switch (side) {
        case 0 -> writer.moveSubtreeToFirstChild(key);
        case 1 -> writer.moveSubtreeToLeftSibling(key);
        default -> writer.moveSubtreeToRightSibling(key);
      }
    });
    final XmlNode parent = node.parent;
    parent.children.remove(node);
    place(node, at, side);
    join(parent);
    join(requireNonNull(node.parent));
  }

  private static void join(final XmlNode parent) {
    for (int i = parent.children.size() - 1; i > 0; i--) {
      final XmlNode left = parent.children.get(i - 1);
      if (left.kind == Kind.TEXT && parent.children.get(i).kind == Kind.TEXT) {
        left.value += parent.children.remove(i).value;
      }
    }
  }

  private void setValue() {
    final XmlNode node = any(null);
    if (node.kind == Kind.ELEMENT) {
      if (node.attributes.isEmpty()) {
        return;
      }
      final String key = node.attributes.firstKey();
      final String value = RandomText.text(random, bad);
      go(node);
      final int bar = key.indexOf('|');
      final boolean there = writer.moveToAttributeByName(new QNm(key.substring(0, bar), "", key.substring(bar + 1)));
      if (!there) {
        throw new AssertionError("no attribute " + key + " at " + path(node));
      }
      if (attempt("set attribute " + key + " of " + path(node) + " " + show(value), !storable(value),
          () -> writer.setValue(value))) {
        node.attributes.put(key, value);
      }
      return;
    }
    final String value = content(node.kind);
    if (value.isEmpty() && node.kind == Kind.TEXT) {
      return;
    }
    go(node);
    if (attempt("set " + path(node) + " " + show(value), !storable(value), () -> writer.setValue(value))) {
      node.value = value;
    }
  }

  // ---- random parts ----

  private XmlNode any(final @Nullable Kind kind) {
    final List<XmlNode> nodes = new ArrayList<>();
    document.all(nodes);
    if (kind != null) {
      nodes.removeIf(node -> node.kind != kind);
    }
    return nodes.get(random.nextInt(nodes.size()));
  }

  private QNm name() {
    final String[] space = SPACES[random.nextInt(SPACES.length)];
    return new QNm(space[1], space[0], LOCALS[random.nextInt(LOCALS.length)]);
  }

  /**
   * What the grammar of a comment and of a processing instruction can hold; XML has no escape in
   * them.
   */
  private String content(final Kind kind) {
    final String text = RandomText.text(random, bad);
    return switch (kind) {
      case COMMENT -> text.replace('-', '_').replace('\r', ' ');
      case PI -> text.replace("?>", "??").replace('\r', ' ').stripLeading();
      default -> text;
    };
  }

  private static boolean storable(final String value) {
    return XmlText.legal(value);
  }

  // ---- cursor ----

  private void go(final XmlNode node) {
    if (node.parent == null) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      return;
    }
    go(node.parent);
    int index = node.parent.children.indexOf(node);
    boolean moved = writer.moveToFirstChild();
    while (moved && index-- > 0) {
      moved = writer.moveToRightSibling();
    }
    if (!moved) {
      throw new AssertionError("no node at " + path(node));
    }
  }

  private static String path(final XmlNode node) {
    return node.parent == null
        ? "/"
        : path(node.parent) + node.parent.children.indexOf(node) + "/";
  }

  private static String show(final String text) {
    final StringBuilder shown = new StringBuilder();
    text.chars()
        .limit(80)
        .forEach(c -> shown.append(c >= ' ' && c < 127
            ? String.valueOf((char) c)
            : String.format("\\u%04x", c)));
    return "'" + shown + "'(" + text.length() + ")";
  }

  // ---- checks ----

  private void commit() {
    checkTree(writer, document, "the writer before the commit");
    writer.commit();
    commits++;
    revisions.add(document.copy());
    log.add("commit -> " + (revisions.size() - 1));
    checkTree(writer, document, "the writer after the commit");
    check(revisions.size() - 1);
  }

  private void reopen() {
    log.add("reopen");
    close();
    Databases.clearGlobalCaches();
    database = Databases.openXmlDatabase(store);
    session = database.beginResourceSession(RESOURCE);
    writer = session.beginNodeTrx();
    check(revisions.size() - 1);
  }

  private void check(final int revision) {
    final XmlNode model = revisions.get(revision);
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      checkTree(reader, model, "revision " + revision);
    }
    final ByteArrayOutputStream printed = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, printed, revision).emitXMLDeclaration().build().call();
    final XmlNode parsed;
    try {
      final DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
      factory.setNamespaceAware(true);
      final Document dom = factory.newDocumentBuilder().parse(new ByteArrayInputStream(printed.toByteArray()));
      parsed = ofDom(dom.getDocumentElement());
    } catch (final Exception failure) {
      throw new AssertionError("The printed revision " + revision + " does not parse: " + failure.getMessage(),
          failure);
    }
    final StringBuilder expected = new StringBuilder();
    model.print(expected, false);
    final StringBuilder found = new StringBuilder();
    parsed.print(found, false);
    same(expected.toString(), found.toString(), "the printed revision " + revision);
  }

  private static XmlNode ofDom(final Node dom) {
    final XmlNode node = switch (dom.getNodeType()) {
      case Node.ELEMENT_NODE -> new XmlNode(Kind.ELEMENT,
          new QNm(orEmpty(dom.getNamespaceURI()), orEmpty(dom.getPrefix()), dom.getLocalName()), "");
      case Node.COMMENT_NODE -> new XmlNode(Kind.COMMENT, null, dom.getNodeValue());
      case Node.PROCESSING_INSTRUCTION_NODE ->
        new XmlNode(Kind.PI, new QNm("", "", dom.getNodeName()), dom.getNodeValue());
      default -> new XmlNode(Kind.TEXT, null, dom.getNodeValue());
    };
    final NamedNodeMap attributes = dom.getAttributes();
    for (int i = 0; attributes != null && i < attributes.getLength(); i++) {
      final Node attribute = attributes.item(i);
      if (!"http://www.w3.org/2000/xmlns/".equals(attribute.getNamespaceURI())) {
        node.attributes.put(orEmpty(attribute.getNamespaceURI()) + "|" + attribute.getLocalName(),
            attribute.getNodeValue());
      }
    }
    for (Node child = dom.getFirstChild(); child != null; child = child.getNextSibling()) {
      node.add(node.children.size(), ofDom(child));
    }
    return node;
  }

  private static String orEmpty(final @Nullable String text) {
    return text == null
        ? ""
        : text;
  }

  private void checkTree(final XmlNodeReadOnlyTrx reader, final XmlNode model, final String where) {
    final long cursor = reader.getNodeKey();
    reader.moveToDocumentRoot();
    reader.moveToFirstChild();
    final List<SirixDeweyID> ids = new ArrayList<>();
    final XmlNode read = read(reader, ids);
    same(model.text(), read.text(), where);
    for (int i = 1; deweyIDs && i < ids.size(); i++) {
      if (ids.get(i - 1).compareTo(ids.get(i)) >= 0) {
        throw new AssertionError(where + ": DeweyID " + ids.get(i) + " does not follow " + ids.get(i - 1));
      }
    }
    reader.moveTo(cursor);
  }

  private XmlNode read(final XmlNodeReadOnlyTrx reader, final List<SirixDeweyID> ids) {
    final long key = reader.getNodeKey();
    if (deweyIDs) {
      ids.add(requireNonNull(reader.getDeweyID(), "no DeweyID"));
    }
    final NodeKind kind = reader.getKind();
    if (kind != NodeKind.ELEMENT) {
      return kind == NodeKind.TEXT
          ? new XmlNode(Kind.TEXT, null, reader.getValue())
          : kind == NodeKind.COMMENT
              ? new XmlNode(Kind.COMMENT, null, reader.getValue())
              : new XmlNode(Kind.PI, new QNm("", "", reader.getName().getLocalName()), reader.getValue());
    }
    final XmlNode node = new XmlNode(Kind.ELEMENT, reader.getName(), "");
    for (int i = 0, count = reader.getNamespaceCount(); i < count; i++) {
      reader.moveToNamespace(i);
      node.namespaces.put(reader.getName().getPrefix(), reader.getName().getNamespaceURI());
      nested(reader, ids);
      reader.moveTo(key);
    }
    for (int i = 0, count = reader.getAttributeCount(); i < count; i++) {
      reader.moveToAttribute(i);
      node.attributes.put(reader.getName().getNamespaceURI() + "|" + reader.getName().getLocalName(),
          reader.getValue());
      nested(reader, ids);
      reader.moveTo(key);
    }
    if (reader.moveToFirstChild()) {
      do {
        node.add(node.children.size(), read(reader, ids));
      } while (reader.moveToRightSibling());
    }
    reader.moveTo(key);
    return node;
  }

  private void nested(final XmlNodeReadOnlyTrx reader, final List<SirixDeweyID> ids) {
    if (deweyIDs) {
      ids.add(requireNonNull(reader.getDeweyID(), "no DeweyID"));
    }
  }

  private static void same(final String expected, final String found, final String where) {
    if (!expected.equals(found)) {
      int at = 0;
      while (at < expected.length() && at < found.length() && expected.charAt(at) == found.charAt(at)) {
        at++;
      }
      final int from = Math.max(0, at - 40);
      throw new AssertionError(where + ": expected " + show(expected.substring(from)) + " but read "
          + show(found.substring(Math.min(from, found.length()))));
    }
  }

  @Override
  public void close() {
    try {
      writer.close();
    } finally {
      session.close();
      database.close();
    }
  }
}
