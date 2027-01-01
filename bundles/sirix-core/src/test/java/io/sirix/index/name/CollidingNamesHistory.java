/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.name;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.path.PathFilter;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import io.sirix.settings.Fixed;
import io.sirix.settings.VersioningType;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;

/**
 * A random history of an XML resource whose names were chosen for their hash values, beside a plain
 * tree. The tree says which path classes a revision has, how many nodes each one has, and which
 * nodes the PATH, CAS and NAME indexes and the filters over the path summary answer with (FMT-504).
 */
final class CollidingNamesHistory {

  /**
   * One change.
   *
   * @param edit what is done
   * @param node which node is changed
   * @param prefix which prefix, and so which namespace, a new name has
   * @param local which local name it has
   */
  record Step(Edit edit, int node, int prefix, int local) {
  }

  enum Edit {
    CHILD, SIBLING, ATTRIBUTE, NAMESPACE, INSTRUCTION, RENAME, RENAME_ATTRIBUTE, REMOVE, REMOVE_ATTRIBUTE, MOVE, COMMIT, REVERT, REOPEN
  }

  private static final class Node {
    private final long key;
    private final NodeKind kind;
    private QNm name;
    private final String value;
    private final List<Node> children = new ArrayList<>();
    /** Attributes and namespaces. */
    private final List<Node> owned = new ArrayList<>();

    Node(final long key, final NodeKind kind, final QNm name, final String value) {
      this.key = key;
      this.kind = kind;
      this.name = name;
      this.value = value;
    }

    Node copy() {
      final Node copy = new Node(key, kind, name, value);
      children.forEach(child -> copy.children.add(child.copy()));
      owned.forEach(child -> copy.owned.add(child.copy()));
      return copy;
    }

    boolean contains(final Node other) {
      return this == other || children.stream().anyMatch(child -> child.contains(other));
    }
  }

  /** The nodes with one path. */
  private record PathClass(NodeKind kind, List<QNm> steps, Set<Long> nodes) {
    Path<QNm> path() {
      final Path<QNm> path = new Path<>();
      for (int i = 0; i < steps.size(); i++) {
        if (i == steps.size() - 1 && kind == NodeKind.ATTRIBUTE) {
          path.attribute(steps.get(i));
        } else {
          path.child(steps.get(i));
        }
      }
      return path;
    }
  }

  private static final IndexDef PATHS = IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.XML);
  private static final IndexDef VALUES = IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 1, IndexDef.DbType.XML);
  private static final IndexDef NAMES = IndexDefs.createNameIdxDef(2, IndexDef.DbType.XML);

  private final java.nio.file.Path location;
  private final List<String> prefixes;
  private final List<String> uris;
  private final List<String> locals;
  /** The tree of each revision. */
  private final List<@Nullable Node> revisions = new ArrayList<>();
  private Database<XmlResourceSession> database;
  private XmlResourceSession session;
  private XmlNodeTrx writer;
  private Node root;

  /**
   * @param location where the database is made
   * @param prefixes the prefixes; the first one is empty
   * @param uris the namespace of each prefix
   * @param locals the local names, and the targets of processing instructions
   */
  CollidingNamesHistory(final java.nio.file.Path location, final List<String> prefixes, final List<String> uris,
      final List<String> locals) {
    this.location = location;
    this.prefixes = prefixes;
    this.uris = uris;
    this.locals = locals;
  }

  /** This history up to {@code newest}, in a copy of its database at another place. */
  CollidingNamesHistory at(final java.nio.file.Path copy, final int newest) {
    final CollidingNamesHistory history = new CollidingNamesHistory(copy, prefixes, uris, locals);
    history.revisions.addAll(revisions.subList(0, newest + 1));
    return history;
  }

  int newestRevision() {
    return revisions.size() - 1;
  }

  /** Makes the database, and its first revision with one element and three indexes. */
  void create(final VersioningType versioning, final Step first) {
    Databases.createXmlDatabase(new DatabaseConfiguration(location));
    try {
      begin(versioning, first);
      commit();
    } finally {
      close();
    }
  }

  /** Opens the database, makes the changes of one more revision, commits them and closes it. */
  void commit(final List<Step> steps) {
    inWriter(() -> {
      steps.forEach(this::apply);
      commit();
    });
  }

  /** One more revision with the content of an older one. */
  void revertTo(final int revision) {
    inWriter(() -> {
      writer.revertTo(revision);
      root = revisions.get(revision).copy();
      commit();
    });
  }

  /** Takes the revisions behind {@code revision} away. */
  void truncateTo(final int revision) {
    inWriter(() -> writer.truncateTo(revision));
    revisions.subList(revision + 1, revisions.size()).clear();
  }

  private void inWriter(final Runnable change) {
    try {
      open();
      session = database.beginResourceSession("data");
      writer = session.beginNodeTrx();
      root = revisions.getLast().copy();
      change.run();
    } finally {
      close();
    }
  }

  /** Opens the database, which repairs it after a crash, and says its newest revision. */
  int storedRevision() {
    try {
      open();
      session = database.beginResourceSession("data");
      return session.getMostRecentRevisionNumber();
    } finally {
      close();
    }
  }

  /** Compares every stored revision with its tree, with empty caches. */
  void checkEveryRevision() {
    Databases.clearGlobalCaches();
    try {
      open();
      session = database.beginResourceSession("data");
      assertEquals(newestRevision(), session.getMostRecentRevisionNumber());
      for (int revision = 1; revision < revisions.size(); revision++) {
        check(revision);
      }
    } finally {
      close();
    }
  }

  /**
   * Runs the steps and compares every stored revision, in the process and after the caches are gone.
   */
  void replay(final VersioningType versioning, final Step first, final List<Step> steps) {
    Databases.createXmlDatabase(new DatabaseConfiguration(location));
    try {
      begin(versioning, first);
      for (final Step step : steps) {
        apply(step);
      }
      commit();
    } finally {
      close();
    }
    checkEveryRevision();
  }

  private void begin(final VersioningType versioning, final Step first) {
    open();
    database.createResource(ResourceConfiguration.newBuilder("data")
                                                 .buildPathSummary(true)
                                                 .versioningApproach(versioning)
                                                 .maxNumberOfRevisionsToRestore(3)
                                                 .build());
    session = database.beginResourceSession("data");
    writer = session.beginNodeTrx();
    session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(PATHS, VALUES, NAMES), writer);
    revisions.add(null);
    final QNm name = name(first);
    writer.insertElementAsFirstChild(name);
    root = new Node(writer.getNodeKey(), NodeKind.ELEMENT, name, "");
  }

  private void open() {
    database = Databases.openXmlDatabase(location);
  }

  private void close() {
    if (writer != null) {
      writer.rollback();
      writer.close();
      writer = null;
    }
    if (session != null) {
      session.close();
      session = null;
    }
    if (database != null) {
      database.close();
      database = null;
    }
  }

  private void commit() {
    writer.commit();
    revisions.add(root.copy());
    assertEquals(revisions.size() - 1, session.getMostRecentRevisionNumber());
  }

  private QNm name(final Step step) {
    final int prefix = step.prefix() % prefixes.size();
    return new QNm(uris.get(prefix), prefixes.get(prefix), locals.get(step.local() % locals.size()));
  }

  /** The elements with the element or document above each. */
  private List<Node[]> elements() {
    final List<Node[]> elements = new ArrayList<>();
    collect(root, null, elements);
    return elements;
  }

  private static void collect(final Node node, final @Nullable Node parent, final List<Node[]> elements) {
    if (node.kind == NodeKind.ELEMENT) {
      elements.add(new Node[] {node, parent});
      node.children.forEach(child -> collect(child, node, elements));
    }
  }

  private void apply(final Step step) {
    final List<Node[]> elements = elements();
    final Node[] chosen = elements.get(step.node() % elements.size());
    final Node node = chosen[0];
    final Node parent = chosen[1];
    final QNm name = name(step);
    writer.moveTo(node.key);
    switch (step.edit()) {
      case CHILD -> {
        writer.insertElementAsFirstChild(name);
        node.children.addFirst(new Node(writer.getNodeKey(), NodeKind.ELEMENT, name, ""));
      }
      case SIBLING -> {
        if (parent != null) {
          writer.insertElementAsRightSibling(name);
          parent.children.add(parent.children.indexOf(node) + 1,
              new Node(writer.getNodeKey(), NodeKind.ELEMENT, name, ""));
        }
      }
      case ATTRIBUTE -> {
        final QNm attribute = attribute(name);
        if (isFree(node, NodeKind.ATTRIBUTE, attribute)) {
          final String value = "v" + step.node() % 3;
          writer.insertAttribute(attribute, value);
          node.owned.add(new Node(writer.getNodeKey(), NodeKind.ATTRIBUTE, attribute, value));
        }
      }
      case NAMESPACE -> {
        final QNm namespace = new QNm(name.getNamespaceURI(), name.getPrefix(), "");
        if (!name.getPrefix().isEmpty() && isFree(node, NodeKind.NAMESPACE, namespace)) {
          writer.insertNamespace(namespace);
          node.owned.add(new Node(writer.getNodeKey(), NodeKind.NAMESPACE, namespace, ""));
        }
      }
      case INSTRUCTION -> {
        writer.insertPIAsFirstChild(name.getLocalName(), "content");
        node.children.addFirst(
            new Node(writer.getNodeKey(), NodeKind.PROCESSING_INSTRUCTION, new QNm(name.getLocalName()), "content"));
      }
      case RENAME -> {
        writer.setName(name);
        node.name = name;
      }
      case RENAME_ATTRIBUTE -> {
        final Node attribute = attributeOf(node);
        if (attribute != null && isFree(node, NodeKind.ATTRIBUTE, attribute(name))) {
          writer.moveTo(attribute.key);
          writer.setName(attribute(name));
          attribute.name = attribute(name);
        }
      }
      case REMOVE -> {
        if (parent != null) {
          writer.remove();
          parent.children.remove(node);
        }
      }
      case REMOVE_ATTRIBUTE -> {
        final Node attribute = attributeOf(node);
        if (attribute != null) {
          writer.moveTo(attribute.key);
          writer.remove();
          node.owned.remove(attribute);
        }
      }
      case MOVE -> {
        final Node target = elements.get(step.local() % elements.size())[0];
        if (parent != null && !node.contains(target)
            && (target.children.isEmpty() || target.children.getFirst() != node)) {
          writer.moveTo(target.key);
          writer.moveSubtreeToFirstChild(node.key);
          parent.children.remove(node);
          target.children.addFirst(node);
        }
      }
      case COMMIT -> {
        commit();
        check(revisions.size() - 1);
      }
      case REVERT -> {
        commit();
        final int target = 1 + step.node() % (revisions.size() - 1);
        writer.revertTo(target);
        root = revisions.get(target).copy();
        commit();
        check(revisions.size() - 1);
      }
      case REOPEN -> {
        commit();
        close();
        Databases.clearGlobalCaches();
        open();
        session = database.beginResourceSession("data");
        check(1 + step.node() % (revisions.size() - 1));
        writer = session.beginNodeTrx();
      }
    }
  }

  /** An attribute without a prefix is in no namespace. */
  private static QNm attribute(final QNm name) {
    return name.getPrefix().isEmpty()
        ? new QNm(name.getLocalName())
        : name;
  }

  private static @Nullable Node attributeOf(final Node element) {
    return element.owned.stream().filter(owned -> owned.kind == NodeKind.ATTRIBUTE).findFirst().orElse(null);
  }

  private static boolean isFree(final Node element, final NodeKind kind, final QNm name) {
    return element.owned.stream().noneMatch(owned -> owned.kind == kind && text(owned.name).equals(text(name)));
  }

  private static String text(final QNm name) {
    return "{" + name.getNamespaceURI() + "}" + (name.getPrefix() == null
        ? ""
        : name.getPrefix()) + ":" + name.getLocalName();
  }

  private static String text(final NodeKind kind, final List<QNm> steps) {
    final StringBuilder text = new StringBuilder(kind.name());
    steps.forEach(step -> text.append('/').append(text(step)));
    return text.toString();
  }

  private static void classify(final Node node, final List<QNm> above, final Map<String, PathClass> classes) {
    final List<QNm> steps = new ArrayList<>(above);
    steps.add(node.name);
    classes.computeIfAbsent(text(node.kind, steps), _ -> new PathClass(node.kind, steps, new TreeSet<>())).nodes.add(
        node.key);
    node.owned.forEach(owned -> classify(owned, steps, classes));
    node.children.forEach(child -> classify(child, steps, classes));
  }

  private static void nodes(final Node node, final List<Node> nodes) {
    nodes.add(node);
    nodes.addAll(node.owned);
    node.children.forEach(child -> nodes(child, nodes));
  }

  private void check(final int revision) {
    final Node tree = revisions.get(revision);
    final String when = "revision " + revision + ": ";
    final Map<String, PathClass> classes = new TreeMap<>();
    classify(tree, List.of(), classes);
    final List<Node> nodes = new ArrayList<>();
    nodes(tree, nodes);
    try (final XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision);
        final PathSummaryReader summary = session.openPathSummary(revision)) {
      for (final Node node : nodes) {
        assertTrue(reader.moveTo(node.key));
        assertEquals(text(node.name), text(reader.getName()), when + "name of node " + node.key);
      }
      final Map<String, Long> references = new TreeMap<>();
      classes.forEach((path, nodesOfPath) -> references.put(path, (long) nodesOfPath.nodes.size()));
      assertEquals(references, references(summary), when + "path classes");
      checkFilters(summary, nodes, when);
      checkIndexes(reader, classes.values(), nodes, when);
    }
  }

  /** The path classes of the summary with the number of nodes of each. */
  private static Map<String, Long> references(final PathSummaryReader summary) {
    final Map<String, Long> references = new TreeMap<>();
    for (final long key : keys(summary)) {
      summary.moveTo(key);
      references.merge(text(summary.getPathKind(), steps(summary)), summary.getReferences(), Long::sum);
    }
    return references;
  }

  private static List<Long> keys(final PathSummaryReader summary) {
    final List<Long> keys = new ArrayList<>();
    final Deque<Long> open = new ArrayDeque<>(List.of(Fixed.DOCUMENT_NODE_KEY.getStandardProperty()));
    while (!open.isEmpty()) {
      summary.moveTo(open.pop());
      if (summary.moveToFirstChild()) {
        do {
          keys.add(summary.getNodeKey());
          open.push(summary.getNodeKey());
        } while (summary.moveToRightSibling());
      }
    }
    return keys;
  }

  private static List<QNm> steps(final PathSummaryReader summary) {
    final long key = summary.getNodeKey();
    final List<QNm> steps = new ArrayList<>();
    do {
      steps.addFirst(summary.getName());
    } while (summary.moveToParent() && summary.getNodeKey() != Fixed.DOCUMENT_NODE_KEY.getStandardProperty());
    summary.moveTo(key);
    return steps;
  }

  /**
   * What an axis asks the path summary: the classes with a name, by the name alone and below a class.
   */
  private static void checkFilters(final PathSummaryReader summary, final List<Node> nodes, final String when) {
    final Map<String, Set<Long>> named = new TreeMap<>();
    for (final long key : keys(summary)) {
      summary.moveTo(key);
      named.computeIfAbsent(text(summary.getName()), _ -> new TreeSet<>()).add(key);
    }
    for (final QNm name : names(nodes)) {
      final Set<Long> expected = named.getOrDefault(text(name), Set.of());
      final Set<Long> matched = new TreeSet<>();
      summary.match(name, 0).stream().forEach(key -> matched.add((long) key));
      assertEquals(expected, matched, when + "classes named " + text(name));
      final Set<Long> below = new TreeSet<>();
      summary.matchDescendants(name, Fixed.DOCUMENT_NODE_KEY.getStandardProperty(), IncludeSelf.NO)
             .stream()
             .forEach(key -> below.add((long) key));
      assertEquals(expected, below, when + "classes named " + text(name) + " below the document");
    }
  }

  private static List<QNm> names(final List<Node> nodes) {
    final Map<String, QNm> names = new TreeMap<>();
    nodes.forEach(node -> names.put(text(node.name), node.name));
    return List.copyOf(names.values());
  }

  private void checkIndexes(final XmlNodeReadOnlyTrx reader, final Iterable<PathClass> classes, final List<Node> nodes,
      final String when) {
    final var controller = session.getRtxIndexController(reader.getRevisionNumber());
    final var pages = reader.getStorageEngineReader();
    final XmlPCRCollector collector = new XmlPCRCollector(reader);
    for (final PathClass path : classes) {
      if (path.kind != NodeKind.ELEMENT && path.kind != NodeKind.ATTRIBUTE) {
        continue;
      }
      final Set<Path<QNm>> asked = Set.of(path.path());
      assertEquals(path.nodes,
          only(reader, path.kind,
              controller.openPathIndex(pages, definition(reader, PATHS), new PathFilter(asked, collector))),
          when + "PATH index at " + path.path());
      if (path.kind == NodeKind.ATTRIBUTE) {
        for (final String value : List.of("v0", "v1", "v2")) {
          final Set<Long> expected = new TreeSet<>();
          nodes.stream()
               .filter(node -> node.value.equals(value) && path.nodes.contains(node.key))
               .forEach(node -> expected.add(node.key));
          assertEquals(expected,
              only(reader, path.kind,
                  controller.openCASIndex(pages, definition(reader, VALUES),
                      new CASFilter(asked, new Str(value), SearchMode.EQUAL, collector))),
              when + "CAS index for " + value + " at " + path.path());
        }
      }
    }
    for (final QNm name : names(nodes)) {
      for (final NodeKind kind : List.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE)) {
        final Set<Long> expected = new TreeSet<>();
        nodes.stream()
             .filter(node -> node.kind == kind && node.name.equals(name))
             .forEach(node -> expected.add(node.key));
        assertEquals(expected,
            only(reader, kind,
                controller.openNameIndex(pages, definition(reader, NAMES), new NameFilter(Set.of(name), Set.of()))),
            when + "NAME index for " + kind + " " + text(name));
      }
    }
  }

  private IndexDef definition(final XmlNodeReadOnlyTrx reader, final IndexDef created) {
    return session.getRtxIndexController(reader.getRevisionNumber())
                  .getIndexes()
                  .getIndexDefs()
                  .stream()
                  .filter(definition -> definition.getType() == created.getType())
                  .findFirst()
                  .orElseThrow();
  }

  private static Set<Long> only(final XmlNodeReadOnlyTrx reader, final NodeKind kind,
      final Iterator<NodeReferences> answer) {
    final Set<Long> found = new HashSet<>();
    answer.forEachRemaining(references -> references.getNodeKeys().forEach(found::add));
    final Set<Long> ofKind = new TreeSet<>();
    for (final long key : found) {
      assertTrue(reader.moveTo(key));
      if (reader.getKind() == kind) {
        ofKind.add(key);
      }
    }
    return ofKind;
  }
}
