/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.access.trx.node.xml;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.node.SirixDeweyID;
import io.sirix.settings.VersioningType;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Replays a history of edits on an XML resource that stores DeweyIDs and on a plain tree in memory,
 * and compares the two after every step (JAPI-305).
 *
 * <p>
 * The tree knows no DeweyID and no node key. It says what the document has to be after each edit;
 * {@link XmlStoredDeweyIds} says what that means for the DeweyIDs. Adjacent texts are one text, as
 * the engine merges them. A step also states which nodes it may renumber: the DeweyID of every
 * other node has to stay.
 */
public final class XmlDeweyIdHistory {

  /**
   * What a step does, with its share in a random history. Inserts outweigh what takes nodes away, a
   * removal, a rollback or a revert, so documents grow to several levels.
   */
  public enum Edit {
    INSERT_ELEMENT(8), INSERT_TEXT(3), INSERT_COMMENT(1), INSERT_INSTRUCTION(1), INSERT_ATTRIBUTE(5), INSERT_NAMESPACE(
        4), REMOVE(2), REMOVE_ATTRIBUTE(
            1), REMOVE_NAMESPACE(1), MOVE(7), MOVE_SAME_AGAIN(3), COPY(1), COMMIT(4), ROLLBACK(1), REVERT(1);

    private final int share;

    Edit(final int share) {
      this.share = share;
    }

    /**
     * Every edit as often as its share says.
     *
     * @return the edits to choose from
     */
    public static List<Edit> weighted() {
      final List<Edit> edits = new ArrayList<>();
      for (final Edit edit : values()) {
        edits.addAll(Collections.nCopies(edit.share, edit));
      }
      return edits;
    }
  }

  /** Where an edit puts a node relative to its anchor. */
  public enum Place {
    FIRST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  /**
   * One step. The numbers choose among what the document offers when the step runs, so every step is
   * applicable to every document; one that finds nothing to work on does nothing.
   *
   * @param edit what to do
   * @param place where to put a node
   * @param anchor chooses the node the edit is relative to
   * @param choice chooses the moved, copied or removed node, the name or the revision
   */
  public record Step(Edit edit, Place place, int anchor, int choice) {
  }

  private static final String RESOURCE = "resource";
  private static final String[] NAMES = {"a", "b", "c", "d"};
  private static final String[] PREFIXES = {"p", "q", "r"};

  private static final class Tree {
    final NodeKind kind;
    final String name;
    String value;
    long key = -1;
    Tree parent;
    final List<Tree> namespaces = new ArrayList<>(0);
    final List<Tree> attributes = new ArrayList<>(0);
    final List<Tree> children = new ArrayList<>(0);

    Tree(final NodeKind kind, final String name, final String value) {
      this.kind = kind;
      this.name = name;
      this.value = value;
    }

    Tree copy() {
      final Tree copy = new Tree(kind, name, value);
      copy.key = key;
      adopt(copy, copy.namespaces, namespaces);
      adopt(copy, copy.attributes, attributes);
      adopt(copy, copy.children, children);
      return copy;
    }

    private static void adopt(final Tree parent, final List<Tree> target, final List<Tree> source) {
      for (final Tree tree : source) {
        final Tree copy = tree.copy();
        copy.parent = parent;
        target.add(copy);
      }
    }

    boolean isSelfOrAncestorOf(final Tree other) {
      for (Tree tree = other; tree != null; tree = tree.parent) {
        if (tree == this) {
          return true;
        }
      }
      return false;
    }

    /** Every node below this one, without namespaces and attributes, in document order. */
    void collect(final List<Tree> target) {
      for (final Tree child : children) {
        target.add(child);
        child.collect(target);
      }
    }

    void collectKeys(final Set<Long> target) {
      target.add(key);
      namespaces.forEach(tree -> target.add(tree.key));
      attributes.forEach(tree -> target.add(tree.key));
      children.forEach(tree -> tree.collectKeys(target));
    }

    /** Two adjacent texts are one. */
    void mergeTexts() {
      for (int i = children.size() - 1; i > 0; i--) {
        if (children.get(i).kind == NodeKind.TEXT && children.get(i - 1).kind == NodeKind.TEXT) {
          children.get(i - 1).value += children.remove(i).value;
        }
      }
    }
  }

  private final XmlResourceSession session;
  private final XmlNodeTrx wtx;
  private final boolean explicitRevisionsOnly;
  private final List<Tree> committed = new ArrayList<>();
  private Tree document = new Tree(NodeKind.XML_DOCUMENT, "", "");
  private long lastMoved = -1;
  private Map<Long, SirixDeweyID> ids = Map.of();

  private XmlDeweyIdHistory(final XmlResourceSession session, final XmlNodeTrx wtx,
      final boolean explicitRevisionsOnly) {
    this.session = session;
    this.wtx = wtx;
    this.explicitRevisionsOnly = explicitRevisionsOnly;
  }

  /**
   * A history that depends on the seed alone.
   *
   * @param seed the seed
   * @param length the number of steps
   * @return the steps
   */
  public static List<Step> random(final long seed, final int length) {
    final Random random = new Random(seed);
    final List<Edit> edits = Edit.weighted();
    final List<Step> steps = new ArrayList<>(length);
    for (int i = 0; i < length; i++) {
      steps.add(new Step(edits.get(random.nextInt(edits.size())), Place.values()[random.nextInt(Place.values().length)],
          random.nextInt(1 << 16), random.nextInt(1 << 16)));
    }
    return steps;
  }

  /**
   * Replays the steps in a new database and checks the document after each of them, every committed
   * revision through a reader, and all revisions once more after a cold reopen.
   *
   * @param directory where to create the database; must not exist
   * @param versioning the versioning strategy
   * @param hashType the hash kind
   * @param maxNodes the auto-commit threshold, or 0 for none. With a threshold the engine decides
   *        which states become revisions, so rollbacks and reverts are left out.
   * @param steps the history
   */
  public static void replay(final Path directory, final VersioningType versioning, final HashType hashType,
      final int maxNodes, final List<Step> steps) {
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    final List<Tree> revisions;
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .useDeweyIDs(true)
                                                   .versioningApproach(versioning)
                                                   .hashType(hashType)
                                                   .build());
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx wtx = maxNodes == 0
              ? session.beginNodeTrx()
              : session.beginNodeTrx(maxNodes)) {
        final XmlDeweyIdHistory history = new XmlDeweyIdHistory(session, wtx, maxNodes == 0);
        history.start();
        for (int i = 0; i < steps.size(); i++) {
          final Step step = steps.get(i);
          history.apply(step, "step " + i + " " + step);
        }
        history.commit("the last commit");
        revisions = history.committed;
      }
    }
    if (maxNodes != 0) {
      return;
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision < revisions.size(); revision++) {
        try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
          compare(rtx, revisions.get(revision), "revision " + revision + " after a cold reopen");
        }
      }
    }
  }

  private void start() {
    committed.add(document.copy());
    insertRoot();
    ids = compare(wtx, document, "the start");
  }

  private void insertRoot() {
    assertTrue(wtx.moveToDocumentRoot());
    wtx.insertElementAsFirstChild(new QNm("root"));
    final Tree root = new Tree(NodeKind.ELEMENT, "root", "");
    root.parent = document;
    document.children.add(root);
  }

  private void apply(final Step step, final String when) {
    final Set<Long> renumbered = new HashSet<>();
    switch (step.edit()) {
      case COMMIT -> commit(when);
      case ROLLBACK -> {
        if (explicitRevisionsOnly) {
          wtx.rollback();
          restore(committed.size() - 1, when);
        }
      }
      case REVERT -> {
        if (explicitRevisionsOnly && committed.size() > 1) {
          final int revision = 1 + step.choice() % (committed.size() - 1);
          wtx.revertTo(revision);
          restore(revision, when);
        }
      }
      default -> edit(step, renumbered);
    }
    final Map<Long, SirixDeweyID> after = compare(wtx, document, when);
    ids.forEach((key, id) -> {
      if (!renumbered.contains(key) && after.containsKey(key)) {
        assertEquals(id, after.get(key), () -> when + " gave node " + key + " another DeweyID");
      }
    });
    ids = after;
  }

  private void commit(final String when) {
    wtx.commit();
    committed.add(document.copy());
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      if (explicitRevisionsOnly) {
        assertEquals(committed.size() - 1, rtx.getRevisionNumber(), when);
      }
      compare(rtx, document, when + ", read back");
    }
  }

  private void restore(final int revision, final String when) {
    document = committed.get(revision).copy();
    ids = compare(wtx, document, when);
  }

  private void edit(final Step step, final Set<Long> renumbered) {
    final List<Tree> nodes = new ArrayList<>();
    document.collect(nodes);
    if (nodes.isEmpty()) {
      // A rollback or a revert went back to a revision without a root element.
      insertRoot();
      return;
    }
    final Tree anchor = nodes.get(step.anchor() % nodes.size());
    switch (step.edit()) {
      case INSERT_ELEMENT, INSERT_TEXT, INSERT_COMMENT, INSERT_INSTRUCTION -> insert(step, anchor);
      case INSERT_ATTRIBUTE -> insertAttribute(anchor, step.choice());
      case INSERT_NAMESPACE -> insertNamespace(anchor, step.choice());
      case REMOVE -> remove(anchor);
      case REMOVE_ATTRIBUTE -> removeAttribute(anchor, step.choice());
      case REMOVE_NAMESPACE -> removeNamespace(anchor, step.choice());
      case MOVE -> move(nodes.get(step.choice() % nodes.size()), step.place(), anchor, renumbered);
      case MOVE_SAME_AGAIN -> {
        for (final Tree node : nodes) {
          if (node.key == lastMoved) {
            move(node, step.place(), anchor, renumbered);
            return;
          }
        }
      }
      case COPY -> copy(step, anchor);
      default -> throw new IllegalArgumentException("Not an edit: " + step.edit());
    }
  }

  /** The root element stays the only one, so nothing goes beside it. */
  private static boolean fits(final Place place, final Tree anchor) {
    return place == Place.FIRST_CHILD
        ? anchor.kind == NodeKind.ELEMENT
        : anchor.parent.kind == NodeKind.ELEMENT;
  }

  private static Tree parentOf(final Place place, final Tree anchor) {
    return place == Place.FIRST_CHILD
        ? anchor
        : anchor.parent;
  }

  private static void put(final Tree tree, final Place place, final Tree anchor) {
    final Tree parent = parentOf(place, anchor);
    tree.parent = parent;
    parent.children.add(switch (place) {
      case FIRST_CHILD -> 0;
      case LEFT_SIBLING -> parent.children.indexOf(anchor);
      case RIGHT_SIBLING -> parent.children.indexOf(anchor) + 1;
    }, tree);
  }

  private void insert(final Step step, final Tree anchor) {
    final Place place = step.place();
    if (!fits(place, anchor)) {
      return;
    }
    assertTrue(wtx.moveTo(anchor.key));
    final String name = NAMES[step.choice() % NAMES.length];
    final String value = "v" + step.choice() % 10;
    final Tree tree = switch (step.edit()) {
      case INSERT_ELEMENT -> {
        switch (place) {
          case FIRST_CHILD -> wtx.insertElementAsFirstChild(new QNm(name));
          case LEFT_SIBLING -> wtx.insertElementAsLeftSibling(new QNm(name));
          case RIGHT_SIBLING -> wtx.insertElementAsRightSibling(new QNm(name));
        }
        yield new Tree(NodeKind.ELEMENT, name, "");
      }
      case INSERT_TEXT -> {
        switch (place) {
          case FIRST_CHILD -> wtx.insertTextAsFirstChild(value);
          case LEFT_SIBLING -> wtx.insertTextAsLeftSibling(value);
          case RIGHT_SIBLING -> wtx.insertTextAsRightSibling(value);
        }
        yield new Tree(NodeKind.TEXT, "", value);
      }
      case INSERT_COMMENT -> {
        switch (place) {
          case FIRST_CHILD -> wtx.insertCommentAsFirstChild(value);
          case LEFT_SIBLING -> wtx.insertCommentAsLeftSibling(value);
          case RIGHT_SIBLING -> wtx.insertCommentAsRightSibling(value);
        }
        yield new Tree(NodeKind.COMMENT, "", value);
      }
      default -> {
        switch (place) {
          case FIRST_CHILD -> wtx.insertPIAsFirstChild(name, value);
          case LEFT_SIBLING -> wtx.insertPIAsLeftSibling(name, value);
          case RIGHT_SIBLING -> wtx.insertPIAsRightSibling(name, value);
        }
        yield new Tree(NodeKind.PROCESSING_INSTRUCTION, name, value);
      }
    };
    put(tree, place, anchor);
    tree.parent.mergeTexts();
  }

  private void insertAttribute(final Tree element, final int choice) {
    if (element.kind != NodeKind.ELEMENT) {
      return;
    }
    final String name = NAMES[choice % NAMES.length];
    final String value = "v" + choice % 10;
    assertTrue(wtx.moveTo(element.key));
    wtx.insertAttribute(new QNm(name), value, Movement.TOPARENT);
    for (final Tree attribute : element.attributes) {
      if (attribute.name.equals(name)) {
        attribute.value = value;
        return;
      }
    }
    final Tree attribute = new Tree(NodeKind.ATTRIBUTE, name, value);
    attribute.parent = element;
    element.attributes.add(attribute);
  }

  private void insertNamespace(final Tree element, final int choice) {
    final String prefix = PREFIXES[choice % PREFIXES.length];
    if (element.kind != NodeKind.ELEMENT
        || element.namespaces.stream().anyMatch(namespace -> namespace.name.equals(prefix))) {
      return;
    }
    assertTrue(wtx.moveTo(element.key));
    wtx.insertNamespace(new QNm("urn:" + prefix, prefix, ""), Movement.TOPARENT);
    final Tree namespace = new Tree(NodeKind.NAMESPACE, prefix, "urn:" + prefix);
    namespace.parent = element;
    element.namespaces.add(namespace);
  }

  private void remove(final Tree tree) {
    if (tree.parent == document) {
      return;
    }
    assertTrue(wtx.moveTo(tree.key));
    wtx.remove();
    tree.parent.children.remove(tree);
    tree.parent.mergeTexts();
  }

  private void removeAttribute(final Tree element, final int choice) {
    if (!element.attributes.isEmpty()) {
      final Tree attribute = element.attributes.remove(choice % element.attributes.size());
      assertTrue(wtx.moveTo(attribute.key));
      wtx.remove();
    }
  }

  private void removeNamespace(final Tree element, final int choice) {
    if (!element.namespaces.isEmpty()) {
      final Tree namespace = element.namespaces.remove(choice % element.namespaces.size());
      assertTrue(wtx.moveTo(namespace.key));
      wtx.remove();
    }
  }

  private void move(final Tree tree, final Place place, final Tree anchor, final Set<Long> renumbered) {
    if (tree == anchor || tree.isSelfOrAncestorOf(anchor) || !fits(place, anchor)) {
      return;
    }
    final Tree target = parentOf(place, anchor);
    final int gap = switch (place) {
      case FIRST_CHILD -> 0;
      case LEFT_SIBLING -> target.children.indexOf(anchor);
      case RIGHT_SIBLING -> target.children.indexOf(anchor) + 1;
    };
    final int position = target.children.indexOf(tree);
    final boolean stays = position >= 0 && (gap == position || gap == position + 1);
    assertTrue(wtx.moveTo(anchor.key));
    switch (place) {
      case FIRST_CHILD -> wtx.moveSubtreeToFirstChild(tree.key);
      case LEFT_SIBLING -> wtx.moveSubtreeToLeftSibling(tree.key);
      case RIGHT_SIBLING -> wtx.moveSubtreeToRightSibling(tree.key);
    }
    lastMoved = tree.key;
    if (stays) {
      return;
    }
    tree.collectKeys(renumbered);
    final Tree former = tree.parent;
    former.children.set(former.children.indexOf(tree), null);
    target.children.add(gap, tree);
    tree.parent = target;
    former.children.remove(null);
    former.mergeTexts();
    target.mergeTexts();
  }

  private void copy(final Step step, final Tree anchor) {
    final Place place = step.place();
    if (!explicitRevisionsOnly || committed.size() < 2 || !fits(place, anchor)) {
      // An auto-commit gives the revisions other numbers than the explicit commits alone.
      return;
    }
    final int revision = committed.size() - 1 - step.choice() / 7 % Math.min(3, committed.size() - 1);
    final List<Tree> sources = new ArrayList<>();
    committed.get(revision).collect(sources);
    if (sources.isEmpty()) {
      return;
    }
    final Tree source = sources.get(step.choice() % sources.size());
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(rtx.moveTo(source.key));
      assertTrue(wtx.moveTo(anchor.key));
      switch (place) {
        case FIRST_CHILD -> wtx.copySubtreeAsFirstChild(rtx);
        case LEFT_SIBLING -> wtx.copySubtreeAsLeftSibling(rtx);
        case RIGHT_SIBLING -> wtx.copySubtreeAsRightSibling(rtx);
      }
    }
    final Tree copy = source.copy();
    put(copy, place, anchor);
    copy.parent.mergeTexts();
  }

  /**
   * Compares the document with the tree, writes the node keys into the tree and checks the DeweyIDs.
   */
  private static Map<Long, SirixDeweyID> compare(final XmlNodeReadOnlyTrx rtx, final Tree document, final String when) {
    assertTrue(rtx.moveToDocumentRoot());
    compareNode(rtx, document, when);
    return XmlStoredDeweyIds.assertFollowDocument(rtx, when);
  }

  private static void compareNode(final XmlNodeReadOnlyTrx rtx, final Tree tree, final String when) {
    final long key = rtx.getNodeKey();
    tree.key = key;
    final NodeKind kind = rtx.getKind();
    assertEquals(tree.kind, kind, when);
    switch (kind) {
      case ELEMENT -> assertEquals(tree.name, rtx.getName().getLocalName(), when);
      case PROCESSING_INSTRUCTION -> {
        assertEquals(tree.name, rtx.getName().getLocalName(), when);
        assertEquals(tree.value, rtx.getValue(), when);
      }
      case TEXT, COMMENT -> assertEquals(tree.value, rtx.getValue(), when);
      default -> assertEquals(NodeKind.XML_DOCUMENT, kind, when);
    }
    if (kind == NodeKind.ELEMENT) {
      assertEquals(tree.namespaces.size(), rtx.getNamespaceCount(), when);
      for (int i = 0; i < tree.namespaces.size(); i++) {
        final Tree namespace = tree.namespaces.get(i);
        assertTrue(rtx.moveToNamespace(i), when);
        namespace.key = rtx.getNodeKey();
        assertEquals(namespace.name, rtx.getName().getPrefix(), when);
        assertTrue(rtx.moveTo(key), when);
      }
      assertEquals(tree.attributes.size(), rtx.getAttributeCount(), when);
      for (int i = 0; i < tree.attributes.size(); i++) {
        final Tree attribute = tree.attributes.get(i);
        assertTrue(rtx.moveToAttribute(i), when);
        attribute.key = rtx.getNodeKey();
        assertEquals(attribute.name, rtx.getName().getLocalName(), when);
        assertEquals(attribute.value, rtx.getValue(), when);
        assertTrue(rtx.moveTo(key), when);
      }
    }
    boolean found = rtx.moveToFirstChild();
    for (final Tree child : tree.children) {
      assertTrue(found, () -> when + ": a child of node " + key + " is missing");
      compareNode(rtx, child, when);
      found = rtx.moveToRightSibling();
    }
    assertTrue(!found, () -> when + ": node " + key + " has too many children");
    assertTrue(rtx.moveTo(key), when);
  }
}
