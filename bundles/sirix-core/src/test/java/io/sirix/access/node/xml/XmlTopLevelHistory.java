package io.sirix.access.node.xml;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.IndexController;
import io.sirix.access.trx.node.RollingHashOracle;
import io.sirix.access.trx.node.xml.XmlStoredDeweyIds;
import io.sirix.api.Database;
import io.sirix.api.Movement;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.name.NameFilter;
import io.sirix.index.path.PathFilter;
import io.sirix.index.path.summary.PathSummaryOracle;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.path.xml.XmlPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.service.InsertPosition;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.VersioningType;
import org.roaringbitmap.longlong.LongIterator;

import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.LongFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Applies random edits, half of them at the top level of the document, to an XML resource and to a
 * plain tree, and compares the two after every step and in every stored revision.
 *
 * <p>
 * The tree decides from the requirements alone which edit is refused: JAPI-304 (one root element),
 * JAPI-312 (a refused move changes nothing), JAPI-314 (a replacement is one change), JAPI-315 (an
 * import stands at its place) and TXN-315 (a load that fails commits no part). The path summary and
 * the indexes have to equal those of a resource that is built anew from the tree, node by node, and
 * indexed afterwards. With automatic commits, a step may store revisions; each of them has to hold
 * the tree before the step or the one after it. Only an import may also store a part of its content
 * (TXN-905): the nodes it read first. The path statistics of a stored revision count the values
 * that its document has (JAPI-321).
 *
 * <p>
 * Texts are kept below elements: the document node takes them, but no parser would read them back.
 */
public final class XmlTopLevelHistory {

  /** What a step does. */
  public enum Edit {
    INSERT_ELEMENT, INSERT_TEXT, INSERT_COMMENT, INSERT_INSTRUCTION, SET_ATTRIBUTE, REMOVE_ATTRIBUTE, MOVE, COPY, IMPORT, IMPORT_BROKEN, SHRED, SHRED_BROKEN, REPLACE_BY_COPY, REPLACE_BY_READER, REPLACE_BROKEN, SET_VALUE, RENAME, REMOVE, COMMIT, ROLLBACK, REVERT, TRUNCATE
  }

  /** Where an edit puts a node relative to its anchor. */
  public enum Place {
    FIRST_CHILD, LEFT_SIBLING, RIGHT_SIBLING
  }

  /**
   * One step. The numbers choose among what the document offers, so a step fits every document; an
   * even {@code anchor} chooses the document node or one of its children.
   *
   * @param edit what to do
   * @param place where to put a node
   * @param anchor chooses the node the edit is relative to
   * @param choice chooses the other node, the name, the value or the revision
   */
  public record Step(Edit edit, Place place, int anchor, int choice) {
  }

  /**
   * How the resource stores the document.
   *
   * @param versioning the versioning strategy
   * @param hashes the hash kind
   * @param autoCommit the number of modifications before an automatic commit, or 0 for none
   * @param window the number of revisions a page is restored from
   */
  public record Storage(VersioningType versioning, HashType hashes, int autoCommit, int window) {
  }

  private static final String[] NAMES = {"a", "b", "c"};
  private static final String[] VALUES = {"1", "2", "3"};
  private static final String RESOURCE = "resource";
  private static final String FRESH = "fresh";

  private static final class Tree {
    final NodeKind kind;
    String name;
    String value;
    long key = -1;
    Tree parent;
    final List<Tree> attributes = new ArrayList<>(0);
    final List<Tree> children = new ArrayList<>(0);

    Tree(final NodeKind kind, final String name, final String value) {
      this.kind = kind;
      this.name = name;
      this.value = value;
    }

    Tree with(final Tree... nodes) {
      for (final Tree node : nodes) {
        node.parent = this;
        children.add(node);
      }
      return this;
    }

    Tree copy() {
      final Tree copy = new Tree(kind, name, value);
      copy.key = key;
      for (final Tree attribute : attributes) {
        final Tree other = attribute.copy();
        other.parent = copy;
        copy.attributes.add(other);
      }
      for (final Tree child : children) {
        copy.with(child.copy());
      }
      return copy;
    }

    boolean isSelfOrAncestorOf(final Tree other) {
      Tree tree = other;
      while (tree != null && tree != this) {
        tree = tree.parent;
      }
      return tree == this;
    }

    void collect(final List<Tree> target) {
      target.add(this);
      children.forEach(child -> child.collect(target));
    }

    int size() {
      int size = 1 + attributes.size();
      for (final Tree child : children) {
        size += child.size();
      }
      return size;
    }

    void mergeTexts() {
      for (int i = children.size() - 1; i > 0; i--) {
        if (children.get(i).kind == NodeKind.TEXT && children.get(i - 1).kind == NodeKind.TEXT) {
          children.get(i - 1).value += children.remove(i).value;
        }
      }
    }

    String xml() {
      final StringBuilder text = new StringBuilder();
      switch (kind) {
        case TEXT -> text.append(value);
        case COMMENT -> text.append("<!--").append(value).append("-->");
        case PROCESSING_INSTRUCTION -> text.append("<?").append(name).append(' ').append(value).append("?>");
        default -> {
          text.append('<').append(name);
          attributes.forEach(
              attribute -> text.append(' ').append(attribute.name).append("='").append(attribute.value).append('\''));
          text.append('>');
          children.forEach(child -> text.append(child.xml()));
          text.append("</").append(name).append('>');
        }
      }
      return text.toString();
    }

    @Override
    public String toString() {
      return kind == NodeKind.XML_DOCUMENT
          ? children.toString()
          : xml();
    }
  }

  /** A tree, and what a resource that is built anew from it answers. */
  private record State(Tree document, Map<String, PathSummaryOracle.Entry> paths, List<String> assignments,
      Map<String, List<Integer>> indexes) {
  }

  /** A step whose content fails, or that brings a second root element out of a reader. */
  private static final class BrokenOff extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  /** A step that has to be refused without a change. */
  private static final class Refused extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  private final Database<XmlResourceSession> database;
  private final XmlResourceSession session;
  private final XmlNodeTrx wtx;
  private final Storage storage;
  private final Set<IndexDef> definitions;
  private final TreeMap<Integer, State> revisions = new TreeMap<>();
  private State state;
  private Tree document;
  /** What an import may have stored so far, if the step is one. */
  private List<Tree> prefixes = List.of();

  private XmlTopLevelHistory(final Database<XmlResourceSession> database, final XmlResourceSession session,
      final XmlNodeTrx wtx, final Storage storage, final Set<IndexDef> definitions) {
    this.database = database;
    this.session = session;
    this.wtx = wtx;
    this.storage = storage;
    this.definitions = definitions;
  }

  /**
   * Replays the steps in a new database.
   *
   * @param location the directory of the database; must not exist
   * @param storage how to store the document
   * @param renames whether elements are renamed; the resource then has an index on names only, since
   *        what the other ones store on a rename is not the subject here
   * @param steps the history
   */
  public static void replay(final String location, final Storage storage, final boolean renames,
      final List<Step> steps) {
    final Set<IndexDef> definitions = new HashSet<>();
    definitions.add(IndexDefs.createNameIdxDef(0, IndexDef.DbType.XML));
    if (!renames) {
      definitions.add(IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.XML));
      definitions.add(IndexDefs.createCASIdxDef(false, Type.STR, Set.of(), 0, IndexDef.DbType.XML));
    }
    final var directory = Paths.get(location);
    Databases.createXmlDatabase(new DatabaseConfiguration(directory));
    final TreeMap<Integer, State> revisions;
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory)) {
      createResource(database, RESOURCE, storage);
      try (final XmlResourceSession session = database.beginResourceSession(RESOURCE);
          final XmlNodeTrx wtx = storage.autoCommit() == 0
              ? session.beginNodeTrx()
              : session.beginNodeTrx(storage.autoCommit())) {
        final XmlTopLevelHistory history = new XmlTopLevelHistory(database, session, wtx, storage, definitions);
        history.start();
        for (int i = 0; i < steps.size(); i++) {
          final Step step = steps.get(i);
          if (renames || step.edit() != Edit.RENAME) {
            history.apply(step, "step " + i + " " + step + " on " + history.document);
          }
        }
        history.commit("the last commit");
        revisions = history.revisions;
      }
    }
    Databases.clearGlobalCaches();
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(directory);
        final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(revisions.lastKey(), session.getMostRecentRevisionNumber());
      revisions.forEach((revision, stored) -> compareStored(session, revision, storage, definitions, stored,
          "revision " + revision + " after a cold reopen"));
    }
  }

  private static void createResource(final Database<XmlResourceSession> database, final String name,
      final Storage storage) {
    database.createResource(ResourceConfiguration.newBuilder(name)
                                                 .useDeweyIDs(true)
                                                 .buildPathSummary(true)
                                                 .buildPathStatistics(true)
                                                 .descendantCounts(true)
                                                 .versioningApproach(storage.versioning())
                                                 .maxNumberOfRevisionsToRestore(storage.window())
                                                 .hashType(storage.hashes())
                                                 .build());
  }

  private void start() {
    session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(definitions, wtx);
    document = new Tree(NodeKind.XML_DOCUMENT, "", "");
    document.key = 0;
    state = newBuild(document, "the start");
    check("the start");
    commit("the first commit");
  }

  private void apply(final Step step, final String when) {
    final State before = state;
    final int stored = session.getMostRecentRevisionNumber();
    boolean rolledBack = false;
    prefixes = List.of();
    switch (step.edit()) {
      case COMMIT -> commit(when);
      case ROLLBACK -> rolledBack = true;
      case REVERT -> {
        final List<Integer> numbers = List.copyOf(revisions.keySet());
        final int revision = numbers.get(step.choice() % numbers.size());
        wtx.revertTo(revision);
        document = revisions.get(revision).document().copy();
      }
      case TRUNCATE -> {
        final List<Integer> numbers = List.copyOf(revisions.keySet());
        final int revision = numbers.get(numbers.size() - 1 - step.choice() % Math.min(3, numbers.size()));
        wtx.truncateTo(revision);
        revisions.tailMap(revision, false).clear();
        assertEquals(revision, session.getMostRecentRevisionNumber(), when);
        rolledBack = true;
      }
      default -> {
        final long cursor = wtx.getNodeKey();
        assertTrue(cursor >= 0);
        try {
          edit(step, when);
        } catch (final BrokenOff brokenOff) {
          assertThrows(SirixUsageException.class, wtx::commit, () -> when + ": a broken edit was committed");
          rolledBack = true;
        } catch (final Refused refused) {
          document = before.document().copy();
        }
      }
    }
    // After a truncation, too, the writer takes its next change only behind a rollback (TXN-404).
    if (rolledBack) {
      wtx.rollback();
    }
    final List<Integer> automatic = new ArrayList<>();
    for (int revision = stored + 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
      if (!revisions.containsKey(revision)) {
        automatic.add(revision);
      }
    }
    final State after = rolledBack
        ? before
        : newBuild(document, when);
    for (final int revision : automatic) {
      revisions.put(revision, held(revision, before, after, when + ", automatic revision " + revision));
    }
    state = rolledBack
        ? revisions.lastEntry().getValue()
        : after;
    document = state.document().copy();
    check(when);
  }

  /**
   * The state a revision that a step stored on its own holds: it has to be one the step may store.
   */
  private State held(final int revision, final State before, final State after, final String when) {
    final String text;
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision)) {
      text = read(rtx);
    }
    State held = before.document().toString().equals(text)
        ? before
        : after;
    if (!held.document().toString().equals(text)) {
      for (final Tree prefix : prefixes) {
        if (prefix.toString().equals(text)) {
          held = newBuild(prefix, when);
        }
      }
    }
    return compareStored(session, revision, storage, definitions, held, when);
  }

  private void commit(final String when) {
    wtx.commit();
    final int revision = session.getMostRecentRevisionNumber();
    revisions.put(revision, compareStored(session, revision, storage, definitions, state, when + ", read back"));
  }

  private void edit(final Step step, final String when) {
    final List<Tree> nodes = new ArrayList<>();
    if (step.anchor() % 2 == 0) {
      nodes.add(document);
      nodes.addAll(document.children);
    } else {
      document.collect(nodes);
    }
    final Tree anchor = nodes.get(step.anchor() / 2 % nodes.size());
    final String name = NAMES[step.choice() % NAMES.length];
    final String value = VALUES[step.choice() / 4 % VALUES.length];
    switch (step.edit()) {
      case INSERT_ELEMENT -> insert(new Tree(NodeKind.ELEMENT, name, ""), step.place(), anchor, when);
      case INSERT_TEXT -> insert(new Tree(NodeKind.TEXT, "", value), step.place(), anchor, when);
      case INSERT_COMMENT -> insert(new Tree(NodeKind.COMMENT, "", value), step.place(), anchor, when);
      case INSERT_INSTRUCTION ->
        insert(new Tree(NodeKind.PROCESSING_INSTRUCTION, name, value), step.place(), anchor, when);
      case SET_ATTRIBUTE -> setAttribute(anchor, name, value);
      case REMOVE_ATTRIBUTE -> {
        if (!anchor.attributes.isEmpty()) {
          final Tree attribute = anchor.attributes.remove(step.choice() % anchor.attributes.size());
          assertTrue(wtx.moveTo(attribute.key));
          wtx.remove();
        }
      }
      case MOVE -> {
        final List<Tree> all = new ArrayList<>();
        document.collect(all);
        move(all.get(step.choice() % all.size()), step.place(), anchor, when);
      }
      case COPY -> copy(step, anchor, when);
      case IMPORT, IMPORT_BROKEN -> importContent(step, anchor, when);
      case SHRED, SHRED_BROKEN -> shred(step, anchor, when);
      case REPLACE_BY_COPY -> replaceByCopy(step, anchor, when);
      case REPLACE_BY_READER, REPLACE_BROKEN -> replaceByReader(step, anchor, when);
      case SET_VALUE -> {
        if (anchor.kind != NodeKind.ELEMENT && anchor != document) {
          assertTrue(wtx.moveTo(anchor.key));
          wtx.setValue(value);
          anchor.value = value;
        }
      }
      case RENAME -> {
        if (anchor.kind == NodeKind.ELEMENT) {
          assertTrue(wtx.moveTo(anchor.key));
          wtx.setName(new QNm(name));
          anchor.name = name;
        }
      }
      case REMOVE -> {
        if (anchor != document) {
          assertTrue(wtx.moveTo(anchor.key));
          wtx.remove();
          anchor.parent.children.remove(anchor);
          anchor.parent.mergeTexts();
        }
      }
      default -> throw new IllegalArgumentException("Not an edit: " + step.edit());
    }
  }

  private static Tree parentOf(final Place place, final Tree anchor) {
    return place == Place.FIRST_CHILD
        ? anchor
        : anchor.parent;
  }

  private static int indexOf(final Place place, final Tree anchor) {
    return switch (place) {
      case FIRST_CHILD -> 0;
      case LEFT_SIBLING -> anchor.parent.children.indexOf(anchor);
      case RIGHT_SIBLING -> anchor.parent.children.indexOf(anchor) + 1;
    };
  }

  /** Whether the call makes sense: a node that has no children gets none. */
  private boolean applies(final Place place, final Tree anchor, final NodeKind kind) {
    if (place == Place.FIRST_CHILD) {
      return anchor.kind == NodeKind.ELEMENT || anchor == document && kind != NodeKind.TEXT;
    }
    // Beside the document node an element is tried: it has to be refused.
    return anchor == document
        ? kind == NodeKind.ELEMENT
        : anchor.parent != document || kind != NodeKind.TEXT;
  }

  /** Whether {@code kind} may not stand below {@code parent}, seen without {@code ignored}. */
  private boolean isRefused(final Tree parent, final NodeKind kind, final Tree ignored) {
    return parent == null || parent == document && kind == NodeKind.ELEMENT
        && document.children.stream().anyMatch(child -> child != ignored && child.kind == NodeKind.ELEMENT);
  }

  private static void put(final Place place, final Tree anchor, final List<Tree> nodes) {
    final Tree parent = parentOf(place, anchor);
    parent.children.addAll(indexOf(place, anchor), nodes);
    nodes.forEach(node -> node.parent = parent);
    parent.mergeTexts();
  }

  /** The call throws and leaves the cursor where it is. */
  private void refuse(final Tree anchor, final Runnable call, final String when) {
    assertTrue(wtx.moveTo(anchor.key));
    assertThrows(RuntimeException.class, call::run, () -> when + " was not refused");
    assertEquals(anchor.key, wtx.getNodeKey(), () -> when + " moved the cursor");
    throw new Refused();
  }

  private void insert(final Tree tree, final Place place, final Tree anchor, final String when) {
    if (!applies(place, anchor, tree.kind)) {
      return;
    }
    if (isRefused(parentOf(place, anchor), tree.kind, null)) {
      refuse(anchor, () -> insert(wtx, tree, place), when);
    }
    assertTrue(wtx.moveTo(anchor.key));
    insert(wtx, tree, place);
    put(place, anchor, List.of(tree));
  }

  private static void insert(final XmlNodeTrx writer, final Tree tree, final Place place) {
    switch (tree.kind) {
      case ELEMENT -> {
        switch (place) {
          case FIRST_CHILD -> writer.insertElementAsFirstChild(new QNm(tree.name));
          case LEFT_SIBLING -> writer.insertElementAsLeftSibling(new QNm(tree.name));
          case RIGHT_SIBLING -> writer.insertElementAsRightSibling(new QNm(tree.name));
        }
      }
      case TEXT -> {
        switch (place) {
          case FIRST_CHILD -> writer.insertTextAsFirstChild(tree.value);
          case LEFT_SIBLING -> writer.insertTextAsLeftSibling(tree.value);
          case RIGHT_SIBLING -> writer.insertTextAsRightSibling(tree.value);
        }
      }
      case COMMENT -> {
        switch (place) {
          case FIRST_CHILD -> writer.insertCommentAsFirstChild(tree.value);
          case LEFT_SIBLING -> writer.insertCommentAsLeftSibling(tree.value);
          case RIGHT_SIBLING -> writer.insertCommentAsRightSibling(tree.value);
        }
      }
      default -> {
        switch (place) {
          case FIRST_CHILD -> writer.insertPIAsFirstChild(tree.name, tree.value);
          case LEFT_SIBLING -> writer.insertPIAsLeftSibling(tree.name, tree.value);
          case RIGHT_SIBLING -> writer.insertPIAsRightSibling(tree.name, tree.value);
        }
      }
    }
  }

  private void setAttribute(final Tree element, final String name, final String value) {
    if (element.kind != NodeKind.ELEMENT) {
      return;
    }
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

  private void move(final Tree tree, final Place place, final Tree anchor, final String when) {
    if (tree == document || !applies(place, anchor, tree.kind)) {
      return;
    }
    final Runnable call = () -> {
      switch (place) {
        case FIRST_CHILD -> wtx.moveSubtreeToFirstChild(tree.key);
        case LEFT_SIBLING -> wtx.moveSubtreeToLeftSibling(tree.key);
        case RIGHT_SIBLING -> wtx.moveSubtreeToRightSibling(tree.key);
      }
    };
    final Tree target = parentOf(place, anchor);
    // JAPI-304, clause 3: no move puts a node at the first place below the document node.
    if (isRefused(target, tree.kind, tree) || tree.isSelfOrAncestorOf(anchor)
        || target == document && indexOf(place, anchor) == 0) {
      refuse(anchor, call, when);
    }
    assertTrue(wtx.moveTo(anchor.key));
    call.run();
    final Tree former = tree.parent;
    final int gap = indexOf(place, anchor);
    final int position = former.children.indexOf(tree);
    if (former == target && (gap == position || gap == position + 1)) {
      return;
    }
    former.children.set(position, null);
    target.children.add(gap, tree);
    tree.parent = target;
    former.children.remove(null);
    former.mergeTexts();
    target.mergeTexts();
  }

  /** A node of one of the last revisions, or null. */
  private Tree source(final Step step, final List<Integer> revision) {
    final List<Integer> numbers = List.copyOf(revisions.keySet());
    final int number = numbers.get(numbers.size() - 1 - step.choice() / 7 % Math.min(3, numbers.size()));
    revision.add(number);
    final List<Tree> sources = new ArrayList<>();
    revisions.get(number).document().collect(sources);
    return sources.size() == 1
        ? null
        : sources.get(1 + step.choice() % (sources.size() - 1));
  }

  private void copy(final Step step, final Tree anchor, final String when) {
    final List<Integer> revision = new ArrayList<>(1);
    final Tree source = source(step, revision);
    if (source == null || !applies(step.place(), anchor, source.kind)) {
      return;
    }
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision.getFirst())) {
      assertTrue(rtx.moveTo(source.key));
      final Runnable call = () -> {
        switch (step.place()) {
          case FIRST_CHILD -> wtx.copySubtreeAsFirstChild(rtx);
          case LEFT_SIBLING -> wtx.copySubtreeAsLeftSibling(rtx);
          case RIGHT_SIBLING -> wtx.copySubtreeAsRightSibling(rtx);
        }
      };
      if (isRefused(parentOf(step.place(), anchor), source.kind, null)) {
        refuse(anchor, call, when);
      }
      assertTrue(wtx.moveTo(anchor.key));
      call.run();
    }
    put(step.place(), anchor, List.of(source.copy()));
  }

  /** Content for a reader: at most one element at its top, and what a parser takes around it. */
  private static List<Tree> content(final int choice, final boolean replacement) {
    final String name = NAMES[choice % NAMES.length];
    final Tree element = new Tree(NodeKind.ELEMENT, name, "").with(new Tree(NodeKind.TEXT, "", "1"),
        new Tree(NodeKind.ELEMENT, "b", ""), new Tree(NodeKind.TEXT, "", "2"));
    final List<Tree> nodes = new ArrayList<>();
    if (choice / 3 % 2 == 0) {
      nodes.add(new Tree(NodeKind.COMMENT, "", "3"));
    }
    if (choice / 6 % 3 == 0) {
      nodes.add(new Tree(NodeKind.PROCESSING_INSTRUCTION, name, "1"));
    }
    nodes.add(replacement && choice / 18 % 3 == 0
        ? new Tree(NodeKind.ELEMENT, name, "")
        : element);
    return nodes;
  }

  private static String text(final List<Tree> nodes, final boolean broken) {
    final StringBuilder text = new StringBuilder();
    nodes.forEach(node -> text.append(node.xml()));
    if (broken) {
      text.setLength(text.lastIndexOf("</"));
    }
    return text.toString();
  }

  private void breakOff(final Runnable call, final String when) {
    assertThrows(RuntimeException.class, call::run, () -> when + " was not refused");
    throw new BrokenOff();
  }

  private void importContent(final Step step, final Tree anchor, final String when) {
    if (!applies(step.place(), anchor, NodeKind.ELEMENT)) {
      return;
    }
    final boolean broken = step.edit() == Edit.IMPORT_BROKEN;
    final List<Tree> nodes = content(step.choice(), false);
    final String text = text(nodes, broken);
    prefixes = prefixes(step.place(), anchor, step.choice());
    final Runnable call = () -> {
      switch (step.place()) {
        case FIRST_CHILD -> wtx.insertSubtreeAsFirstChild(XmlShredder.createStringReader(text), XmlNodeTrx.Commit.No);
        case LEFT_SIBLING -> wtx.insertSubtreeAsLeftSibling(XmlShredder.createStringReader(text), XmlNodeTrx.Commit.No);
        case RIGHT_SIBLING ->
          wtx.insertSubtreeAsRightSibling(XmlShredder.createStringReader(text), XmlNodeTrx.Commit.No);
      }
    };
    if (parentOf(step.place(), anchor) == null) {
      // No content fits beside the document node, so the call ends before it reads any.
      refuse(anchor, call, when);
    }
    assertTrue(wtx.moveTo(anchor.key));
    if (broken || isRefused(parentOf(step.place(), anchor), NodeKind.ELEMENT, null)) {
      breakOff(call, when);
    }
    call.run();
    put(step.place(), anchor, nodes);
  }

  /**
   * An import without the frame of {@code insertSubtreeAs…}: its first node may be refused (TXN-315).
   */
  private void shred(final Step step, final Tree anchor, final String when) {
    if (!applies(step.place(), anchor, NodeKind.ELEMENT)) {
      return;
    }
    final boolean broken = step.edit() == Edit.SHRED_BROKEN;
    final List<Tree> nodes = content(step.choice(), false);
    final InsertPosition position = switch (step.place()) {
      case FIRST_CHILD -> InsertPosition.AS_FIRST_CHILD;
      case LEFT_SIBLING -> InsertPosition.AS_LEFT_SIBLING;
      case RIGHT_SIBLING -> InsertPosition.AS_RIGHT_SIBLING;
    };
    prefixes = prefixes(step.place(), anchor, step.choice());
    final Runnable call =
        () -> new XmlShredder.Builder(wtx, XmlShredder.createStringReader(text(nodes, broken)), position).build()
                                                                                                         .call();
    final Tree parent = parentOf(step.place(), anchor);
    final boolean refused = isRefused(parent, NodeKind.ELEMENT, null);
    if (parent == null || refused && nodes.getFirst().kind == NodeKind.ELEMENT) {
      refuse(anchor, call, when);
    }
    assertTrue(wtx.moveTo(anchor.key));
    if (broken || refused) {
      breakOff(call, when);
    }
    call.run();
    put(step.place(), anchor, nodes);
  }

  /** The document with the first node, the first two nodes and so on of the imported content. */
  private List<Tree> prefixes(final Place place, final Tree anchor, final int choice) {
    if (anchor == document && place != Place.FIRST_CHILD) {
      return List.of();
    }
    final List<Tree> all = new ArrayList<>();
    content(choice, false).forEach(node -> node.collect(all));
    final List<Tree> documents = new ArrayList<>(all.size());
    for (int count = 1; count <= all.size(); count++) {
      final List<Tree> nodes = content(choice, false);
      final List<Tree> collected = new ArrayList<>();
      nodes.forEach(node -> node.collect(collected));
      for (final Tree late : collected.subList(count, collected.size())) {
        if (late.parent == null) {
          nodes.remove(late);
        } else {
          late.parent.children.remove(late);
        }
      }
      final Tree prefix = document.copy();
      final List<Tree> copies = new ArrayList<>();
      prefix.collect(copies);
      for (final Tree copy : copies) {
        if (copy.key == anchor.key) {
          put(place, copy, nodes);
          break;
        }
      }
      documents.add(prefix);
    }
    return documents;
  }

  private void replaceByCopy(final Step step, final Tree target, final String when) {
    final List<Integer> revision = new ArrayList<>(1);
    final Tree source = source(step, revision);
    if (source == null || target.parent == document && source.kind == NodeKind.TEXT) {
      return;
    }
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision.getFirst())) {
      assertTrue(rtx.moveTo(source.key));
      if (isRefused(target.parent, source.kind, target)) {
        refuse(target, () -> wtx.replaceNode(rtx), when);
      }
      assertTrue(wtx.moveTo(target.key));
      wtx.replaceNode(rtx);
    }
    exchange(target, List.of(source.copy()));
  }

  private void replaceByReader(final Step step, final Tree target, final String when) {
    final boolean broken = step.edit() == Edit.REPLACE_BROKEN;
    final List<Tree> nodes = content(step.choice(), true);
    final Runnable call = () -> wtx.replaceNode(XmlShredder.createStringReader(text(nodes, broken)));
    if (target == document) {
      refuse(target, call, when);
    }
    assertTrue(wtx.moveTo(target.key));
    if (broken || isRefused(target.parent, NodeKind.ELEMENT, target)) {
      breakOff(call, when);
    }
    call.run();
    exchange(target, nodes);
  }

  private static void exchange(final Tree target, final List<Tree> nodes) {
    final Tree parent = target.parent;
    final int index = parent.children.indexOf(target);
    parent.children.remove(index);
    parent.children.addAll(index, nodes);
    nodes.forEach(node -> node.parent = parent);
    parent.mergeTexts();
  }

  /** Compares the writer's document with the tree, and what is derived from it with the new build. */
  private void check(final String when) {
    compare(wtx, wtx.getPathSummary(), session.getWtxIndexController(wtx.getRevisionNumber()), storage, definitions,
        state, document, when);
  }

  private static void compare(final XmlNodeReadOnlyTrx rtx, final PathSummaryReader summary,
      final IndexController<?, ?> controller, final Storage storage, final Set<IndexDef> definitions,
      final State expected, final Tree tree, final String when) {
    final Map<Long, Integer> places = compare(rtx, tree, storage, when);
    PathSummaryOracle.assertConsistent(rtx, summary, true, when);
    assertEquals(expected.paths(), PathSummaryOracle.snapshot(summary), () -> when + ": path summary");
    assertEquals(expected.assignments(), PathSummaryOracle.assignments(rtx, summary),
        () -> when + ": paths of the nodes");
    assertEquals(expected.indexes(), indexes(rtx, controller, definitions, tree, places), () -> when + ": indexes");
  }

  private State newBuild(final Tree tree, final String when) {
    createResource(database, FRESH, storage);
    try {
      try (final XmlResourceSession freshSession = database.beginResourceSession(FRESH);
          final XmlNodeTrx fresh = freshSession.beginNodeTrx()) {
        final Tree copy = tree.copy();
        build(fresh, copy);
        final Map<Long, Integer> places = compare(fresh, copy, storage, when + ", the new build");
        final var controller = freshSession.getWtxIndexController(fresh.getRevisionNumber());
        controller.createIndexes(definitions, fresh);
        final State built = new State(tree.copy(), PathSummaryOracle.snapshot(fresh.getPathSummary()),
            PathSummaryOracle.assignments(fresh, fresh.getPathSummary()),
            indexes(fresh, controller, definitions, copy, places));
        fresh.rollback();
        return built;
      }
    } finally {
      database.removeResource(FRESH);
    }
  }

  private static void build(final XmlNodeTrx writer, final Tree tree) {
    long left = -1;
    for (final Tree child : tree.children) {
      assertTrue(writer.moveTo(left < 0
          ? tree.key
          : left));
      insert(writer, child, left < 0
          ? Place.FIRST_CHILD
          : Place.RIGHT_SIBLING);
      child.key = writer.getNodeKey();
      left = child.key;
      for (final Tree attribute : child.attributes) {
        writer.insertAttribute(new QNm(attribute.name), attribute.value, Movement.TOPARENT);
      }
      build(writer, child);
    }
  }

  /**
   * Compares a stored revision with a state and returns the state with the node keys of the revision.
   */
  private static State compareStored(final XmlResourceSession session, final int revision, final Storage storage,
      final Set<IndexDef> definitions, final State expected, final String when) {
    try (final XmlNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx(revision);
        final PathSummaryReader summary = session.openPathSummary(revision)) {
      final Tree tree = expected.document().copy();
      compare(rtx, summary, session.getRtxIndexController(revision), storage, definitions, expected, tree, when);
      compareValueCounts(rtx, summary, when);
      return new State(tree, expected.paths(), expected.assignments(), expected.indexes());
    }
  }

  /** The document as {@link Tree#toString()} writes it. */
  /** JAPI-321: a path counts the texts and attributes that the document has there. */
  private static void compareValueCounts(final XmlNodeReadOnlyTrx rtx, final PathSummaryReader summary,
      final String when) {
    final Map<Long, Long> counts = new TreeMap<>();
    rtx.moveToDocumentRoot();
    final var nodes = new DescendantAxis(rtx);
    while (nodes.hasNext()) {
      final long node = nodes.nextLong();
      final boolean text = rtx.getKind() == NodeKind.TEXT;
      if (text) {
        rtx.moveToParent();
      }
      if (rtx.getKind() != NodeKind.COMMENT) {
        counts.merge(rtx.getPathNodeKey(), text
            ? 1L
            : 0L, Long::sum);
      }
      rtx.moveTo(node);
      for (int i = 0, attributes = rtx.getAttributeCount(); i < attributes; i++) {
        rtx.moveToAttribute(i);
        counts.merge(rtx.getPathNodeKey(), 1L, Long::sum);
        rtx.moveTo(node);
      }
    }
    final Map<Long, Long> found = new TreeMap<>();
    for (final long path : counts.keySet()) {
      assertTrue(summary.moveTo(path), when);
      found.put(path, summary.getPathNode().getStatsValueCount());
    }
    assertEquals(counts, found, () -> when + ": values of the paths");
  }

  private static String read(final XmlNodeReadOnlyTrx rtx) {
    final Tree tree = new Tree(NodeKind.XML_DOCUMENT, "", "");
    assertTrue(rtx.moveToDocumentRoot());
    readChildren(rtx, tree);
    return tree.toString();
  }

  private static void readChildren(final XmlNodeReadOnlyTrx rtx, final Tree tree) {
    final long key = rtx.getNodeKey();
    for (boolean child = rtx.moveToFirstChild(); child; child = rtx.moveToRightSibling()) {
      final NodeKind kind = rtx.getKind();
      final Tree node = new Tree(kind, kind == NodeKind.ELEMENT || kind == NodeKind.PROCESSING_INSTRUCTION
          ? rtx.getName().getLocalName()
          : "",
          kind == NodeKind.ELEMENT
              ? ""
              : rtx.getValue());
      tree.with(node);
      if (kind == NodeKind.ELEMENT) {
        final long element = rtx.getNodeKey();
        for (int i = 0, count = rtx.getAttributeCount(); i < count; i++) {
          assertTrue(rtx.moveToAttribute(i));
          node.attributes.add(new Tree(NodeKind.ATTRIBUTE, rtx.getName().getLocalName(), rtx.getValue()));
          assertTrue(rtx.moveTo(element));
        }
        readChildren(rtx, node);
      }
    }
    assertTrue(rtx.moveTo(key));
  }

  /**
   * Compares the document with the tree, writes the node keys into the tree and returns the place of
   * each node in document order.
   */
  private static Map<Long, Integer> compare(final XmlNodeReadOnlyTrx rtx, final Tree document, final Storage storage,
      final String when) {
    assertEquals(document.toString(), read(rtx), when);
    assertTrue(document.children.stream().filter(child -> child.kind == NodeKind.ELEMENT).count() <= 1, when);
    final Map<Long, Integer> places = new HashMap<>();
    assertTrue(rtx.moveToDocumentRoot());
    compareLinks(rtx, document, places, when);
    XmlStoredDeweyIds.assertFollowDocument(rtx, when);
    // A document that never had a node has no hash yet.
    if (storage.hashes() == HashType.ROLLING && !document.children.isEmpty()) {
      final LongFunction<DataRecord> records =
          key -> rtx.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
      RollingHashOracle.assertStoredHashesEqualFullRehash(records, when);
    }
    return places;
  }

  private static void compareLinks(final XmlNodeReadOnlyTrx rtx, final Tree tree, final Map<Long, Integer> places,
      final String when) {
    final long key = rtx.getNodeKey();
    tree.key = key;
    places.put(key, places.size());
    if (tree.kind == NodeKind.ELEMENT || tree.kind == NodeKind.XML_DOCUMENT) {
      assertEquals(tree.children.size(), rtx.getChildCount(), () -> when + ": child count of " + key);
      assertEquals(tree.size() - 1, rtx.getDescendantCount() + attributesBelow(tree),
          () -> when + ": descendant count of " + key);
    }
    for (int i = 0; i < tree.attributes.size(); i++) {
      assertTrue(rtx.moveToAttribute(i));
      assertEquals(key, rtx.getParentKey());
      tree.attributes.get(i).key = rtx.getNodeKey();
      places.put(rtx.getNodeKey(), places.size());
      assertTrue(rtx.moveTo(key));
    }
    long left = -1;
    boolean found = rtx.moveToFirstChild();
    for (final Tree child : tree.children) {
      assertTrue(found);
      assertEquals(key, rtx.getParentKey(), when);
      assertEquals(left, rtx.getLeftSiblingKey(), when);
      left = rtx.getNodeKey();
      compareLinks(rtx, child, places, when);
      found = rtx.moveToRightSibling();
    }
    assertTrue(rtx.moveTo(key));
  }

  private static int attributesBelow(final Tree tree) {
    int count = tree.attributes.size();
    for (final Tree child : tree.children) {
      count += attributesBelow(child);
    }
    return count;
  }

  /** What each index answers for all keys, each name, each path and each value, as places. */
  private static Map<String, List<Integer>> indexes(final XmlNodeReadOnlyTrx rtx,
      final IndexController<?, ?> controller, final Set<IndexDef> definitions, final Tree document,
      final Map<Long, Integer> places) {
    final Map<String, List<Integer>> answers = new TreeMap<>();
    final List<Set<Path<QNm>>> paths = new ArrayList<>();
    paths.add(Set.of());
    collectPaths(document, new Path<>(), paths);
    final XmlPCRCollector collector = new XmlPCRCollector(rtx);
    for (final IndexDef definition : definitions) {
      switch (definition.getType()) {
        case NAME -> {
          final List<Set<QNm>> names = new ArrayList<>();
          names.add(Set.of());
          for (final String name : NAMES) {
            names.add(Set.of(new QNm(name)));
          }
          for (final Set<QNm> name : names) {
            answers.put("name " + name,
                places(
                    controller.openNameIndex(rtx.getStorageEngineReader(), definition, new NameFilter(name, Set.of())),
                    places));
          }
        }
        case PATH -> {
          for (final Set<Path<QNm>> path : paths) {
            answers.put("path " + path,
                places(
                    controller.openPathIndex(rtx.getStorageEngineReader(), definition, new PathFilter(path, collector)),
                    places));
          }
        }
        default -> {
          for (final Set<Path<QNm>> path : paths) {
            for (final String value : VALUES) {
              answers.put("value " + value + " at " + path, places(controller.openCASIndex(rtx.getStorageEngineReader(),
                  definition, new CASFilter(path, new Str(value), SearchMode.EQUAL, collector)), places));
            }
            answers.put("values from 0 at " + path, places(controller.openCASIndex(rtx.getStorageEngineReader(),
                definition, new CASFilter(path, new Str("0"), SearchMode.GREATER, collector)), places));
          }
        }
      }
    }
    return answers;
  }

  private static void collectPaths(final Tree tree, final Path<QNm> path, final List<Set<Path<QNm>>> paths) {
    for (final Tree attribute : tree.attributes) {
      addPath(path.copy().attribute(new QNm(attribute.name)), paths);
    }
    for (final Tree child : tree.children) {
      if (child.kind == NodeKind.ELEMENT || child.kind == NodeKind.PROCESSING_INSTRUCTION) {
        final Path<QNm> below = path.copy().child(new QNm(child.name));
        addPath(below, paths);
        collectPaths(child, below, paths);
      }
    }
  }

  private static void addPath(final Path<QNm> path, final List<Set<Path<QNm>>> paths) {
    final Set<Path<QNm>> single = Set.of(path);
    if (!paths.contains(single)) {
      paths.add(single);
    }
  }

  private static List<Integer> places(final Iterator<NodeReferences> postings, final Map<Long, Integer> places) {
    final List<Integer> found = new ArrayList<>();
    while (postings.hasNext()) {
      final LongIterator keys = postings.next().getNodeKeys().getLongIterator();
      while (keys.hasNext()) {
        // A key of no node of the document is an entry that should be gone.
        found.add(places.getOrDefault(keys.next(), -1));
      }
    }
    found.sort(null);
    return found;
  }
}
