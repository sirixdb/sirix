/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.losssearch;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.IndexController;
import io.sirix.api.Axis;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.losssearch.Checker.Wrong;
import io.sirix.losssearch.Model.Index;
import io.sirix.losssearch.Model.Node;
import io.sirix.losssearch.Model.Out;
import io.sirix.losssearch.Model.Rec;
import io.sirix.losssearch.Model.Revision;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Predicate;

/** The history of one resource: each step changes the store first and then the model the same way. */
abstract class Story<R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> {

  static final boolean TRACE = Boolean.getBoolean("loss.trace");

  final Scenario plan;
  final String resource;
  final Model model;
  ResourceSession<R, W> session;
  W w;
  /** Nodes of the tree, and some that have left it. */
  List<Node> all = new ArrayList<>();
  private final Out out;
  private int readLimit;
  private boolean dirty;
  private boolean reverted;
  private boolean resumed;
  private Database<?> database;
  private final Map<IndexType, Integer> given = new EnumMap<>(IndexType.class);
  private final List<R> held = new ArrayList<>();
  long commits;
  long edits;
  long readings;
  long bulks;

  /** The model file begins with the revisions a resumed history already has. */
  Story(final Scenario plan, final String resource, final OutputStream file, final Model model) {
    this.plan = plan;
    this.resource = resource;
    this.model = model;
    out = new Out(new DataOutputStream(new BufferedOutputStream(file, 1 << 16)));
    try {
      for (int revision = 1; revision <= model.head(); revision++) {
        out.announce(model.revisions.get(revision));
        out.acknowledge(revision);
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** The index numbers a history that goes on after a crash has given. */
  final void resumed() {
    resumed = model.head() > 0;
    for (final Revision revision : model.revisions) {
      for (final Index index : revision.indexes()) {
        given.merge(IndexType.valueOf(index.type()), index.id() + 1, Math::max);
      }
    }
  }

  abstract ResourceSession<R, W> session(Database<?> database);

  /** One change of the document that the specification allows. */
  abstract void edit(Random random);

  /** Fills an empty document. */
  abstract void begin(Random random);

  void open(final Database<?> database) {
    this.database = database;
    session = session(database);
    write();
    model.restore(model.head());
    refresh();
    dirty = false;
    reverted = false;
  }

  private void write() {
    w = plan.autoCommit > 0
        ? session.beginNodeTrx(plan.autoCommit, plan.after)
        : session.beginNodeTrx();
  }

  void close() {
    held.forEach(NodeReadOnlyTrx::close);
    held.clear();
    if (w != null) {
      if (dirty || reverted) {
        w.rollback();
      }
      w.close();
      w = null;
    }
    if (session != null) {
      session.close();
      session = null;
    }
  }

  void finish() {
    try {
      out.close();
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  static void trace(final String text) {
    if (TRACE) {
      System.out.println(text);
    }
  }

  final void refresh() {
    all = new ArrayList<>();
    for (final Node child : model.document.children) {
      child.collect(all, true);
    }
  }

  // ------------------------------------------------------------------------------------- the steps

  void step(final Random random) {
    final int commit = switch (plan.scale) {
      case TINY -> 450;
      case MIDDLE -> 80;
      case ARRAY, TEXT -> 250;
      case HUGE -> 3;
    };
    final int rare = plan.scale == Scenario.Scale.HUGE
        ? 1
        : 12;
    int roll = random.nextInt(1_000);
    if ((roll -= commit) < 0) {
      commit(random);
    } else if ((roll -= rare) < 0) {
      rollback();
    } else if ((roll -= rare) < 0) {
      revert(random);
    } else if ((roll -= rare / 2) < 0) {
      reopen(random);
    } else if ((roll -= rare) < 0) {
      hold(random);
    } else if ((roll -= rare / 2) < 0) {
      readOwnWrites();
    } else if ((roll -= rare / 6) < 0) {
      truncate(random);
    } else if (plan.summary && random.nextInt(plan.indexRate) == 0) {
      indexes(random);
    } else if (EMPTYING > 0 && hasOneRoot() && !model.document.children.isEmpty() && random.nextInt(EMPTYING) == 0) {
      changed(this::empty);
    } else if (model.document.children.isEmpty()) {
      changed(() -> begin(random));
    } else {
      changed(() -> edit(random));
    }
  }

  /** One of so many steps removes the whole document, so that it is loaded again. */
  private static final int EMPTYING = Integer.getInteger("loss.emptying", 0);

  /** Whether {@link #empty()} can remove the document: one subtree is all of it. */
  boolean hasOneRoot() {
    return false;
  }

  /** Removes the whole document. */
  void empty() {
    throw new UnsupportedOperationException("only for a document with one root");
  }

  /** Runs a change that may commit what was there before it. */
  private void changed(final Runnable change) {
    edits++;
    dirty = true;
    change.run();
    if (all.size() > 2_000 + 4 * model.revisions.getLast().records().length) {
      refresh();
    }
  }

  /**
   * Takes over the revisions that the store published by itself before the last call took effect, and
   * returns the revision being written.
   */
  final int pending() {
    final int writing = w.getRevisionNumber();
    while (model.head() + 1 < writing) {
      publish("autoCommit");
    }
    return writing;
  }

  private void publish(final String message) {
    final Revision revision = model.commit(message, reverted);
    trace("revision " + revision.number() + " " + message);
    reverted = false;
    try {
      out.announce(revision);
      out.acknowledge(revision.number());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    commits++;
  }

  void commit(final Random random) {
    final int kind = random.nextInt(6);
    final String message = kind == 0
        ? "message " + random.nextInt(100)
        : kind == 1
            ? "é".repeat(1 + random.nextInt(300))
            : null;
    pending();
    final int number = w.getRevisionNumber();
    Checker.same(model.head() + 1, number, "revision being written");
    final Revision revision = model.commit(message, reverted);
    try {
      out.announce(revision);
      trace("commit " + number + " " + message);
      w.commit(message);
      out.acknowledge(number);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    reverted = false;
    dirty = false;
    commits++;
    w.awaitPendingAsyncCommit();
    Checker.same(number, session.getMostRecentRevisionNumber(), "newest revision after the commit");
  }

  private void rollback() {
    trace("rollback");
    pending();
    w.rollback();
    model.restore(model.head());
    refresh();
    dirty = false;
    reverted = false;
    w.moveToDocumentRoot();
  }

  private void revert(final Random random) {
    pending();
    if (model.head() == 0) {
      return;
    }
    final int to = 1 + random.nextInt(model.head());
    trace("revertTo " + to);
    w.revertTo(to);
    model.restore(to);
    refresh();
    dirty = true;
    reverted = true;
  }

  private void reopen(final Random random) {
    trace("reopen the " + (random.nextBoolean()
        ? "writer"
        : "session"));
    pending();
    held.forEach(NodeReadOnlyTrx::close);
    held.clear();
    if (dirty || reverted) {
      w.rollback();
    }
    w.close();
    model.restore(model.head());
    refresh();
    dirty = false;
    reverted = false;
    write();
  }

  private void hold(final Random random) {
    pending();
    w.awaitPendingAsyncCommit();
    if (model.head() == 0) {
      return;
    }
    if (held.size() < 3 && random.nextBoolean()) {
      final int revision = 1 + random.nextInt(model.head());
      trace("hold " + revision);
      held.add(session.beginNodeReadOnlyTrx(revision));
    } else if (!held.isEmpty()) {
      final R reader = held.remove(random.nextInt(held.size()));
      trace("read held " + reader.getRevisionNumber());
      checker(random.nextLong()).document(reader, model.revisions.get(reader.getRevisionNumber()).records(),
          "held reader of revision " + reader.getRevisionNumber() + " while " + model.head() + " is there");
      reader.close();
      readings++;
    } else {
      final int revision = 1 + random.nextInt(model.head());
      trace("read " + revision);
      checker(random.nextLong()).revision(revision);
      readings++;
    }
  }

  private void readOwnWrites() {
    trace("read own writes");
    pending();
    final Checker<R, W> checker = checker(1);
    checker.own(w, model.records(), "uncommitted revision " + w.getRevisionNumber());
    w.moveToDocumentRoot();
    readings++;
  }

  final Checker<R, W> checker(final long seed) {
    return new Checker<>(session, model, seed);
  }

  private void truncate(final Random random) {
    pending();
    if (model.head() < 2 || plan.storage == StorageType.IN_MEMORY || Scenario.READERS > 0) {
      return;
    }
    final int to = 1 + random.nextInt(model.head() - 1);
    trace("truncateTo " + to);
    held.forEach(NodeReadOnlyTrx::close);
    held.clear();
    w.awaitPendingAsyncCommit();
    w.rollback();
    try {
      out.truncating(to);
      w.truncateTo(to);
      out.truncated(to);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    w.close();
    if (Scenario.AVOID) {
      session.close();
      Databases.getGlobalBufferManager().getPathSummaryCache().clear();
      session = session(database);
    }
    model.truncate(to);
    refresh();
    dirty = false;
    reverted = false;
    write();
  }

  // --------------------------------------------------------------------------------------- indexes

  static Path<QNm> path(final String path, final boolean json) {
    return Path.parse(path, json
        ? PathParser.Type.JSON
        : PathParser.Type.XML);
  }

  private void indexes(final Random random) {
    pending();
    final IndexController<R, W> controller = session.getWtxIndexController(w.getRevisionNumber());
    if (!model.indexes.isEmpty() && random.nextInt(3) == 0) {
      final Index index = model.indexes.get(random.nextInt(model.indexes.size()));
      final IndexDef definition = controller.getIndexes()
                                            .getIndexDefs()
                                            .stream()
                                            .filter(def -> def.getType().name().equals(index.type())
                                                && def.getID() == index.id())
                                            .findFirst()
                                            .orElseThrow(() -> new Wrong("the writer does not know " + index));
      trace("drop " + index);
      w.moveToDocumentRoot();
      controller.dropIndexes(Set.of(definition), w);
      model.indexes.remove(index);
      dirty = true;
      return;
    }
    final IndexDef.DbType type = plan.json
        ? IndexDef.DbType.JSON
        : IndexDef.DbType.XML;
    final int kind = random.nextInt(plan.records
        ? 8
        : 5);
    final IndexType indexType = switch (kind) {
      case 0 -> IndexType.NAME;
      case 1 -> IndexType.PATH;
      case 2, 3, 4 -> IndexType.CAS;
      case 5, 6 -> IndexType.PROJECTION;
      default -> IndexType.VALIDTIME;
    };
    // The physical place of a dropped index is not given out again, also not by a revert.
    final int id = given.getOrDefault(indexType, 0);
    final List<String> paths = new ArrayList<>();
    String content = null;
    final IndexDef definition;
    switch (indexType) {
      case NAME -> {
        if (id > 0) {
          return;
        }
        definition = IndexDefs.createNameIdxDef(0, type);
      }
      case PATH -> {
        final Set<Path<QNm>> chosen = somePath(random, paths);
        definition = IndexDefs.createPathIdxDef(chosen, id, type);
      }
      case CAS -> {
        final int number = plan.json
            ? random.nextInt(4)
            : 0;
        content = number < 2
            ? "STR"
            : number == 2
                ? "INR"
                : "DBL";
        final Set<Path<QNm>> chosen = somePath(random, paths);
        definition = IndexDefs.createCASIdxDef(false, number < 2
            ? Type.STR
            : number == 2
                ? Type.INR
                : Type.DBL, chosen, id, type);
      }
      case PROJECTION -> {
        if (model.document.children.isEmpty() || model.document.children.getFirst().kind != Model.ARRAY) {
          return;
        }
        paths.add("/[]");
        final List<Path<QNm>> fields = new ArrayList<>();
        final List<Type> types = new ArrayList<>();
        final StringBuilder contents = new StringBuilder();
        for (final String[] field : new String[][] {{"id", "LON"}, {"s", "STR"}, {"b", "BOOL"}, {"n", "LON"}}) {
          if (fields.isEmpty() || random.nextBoolean()) {
            paths.add("/[]/" + field[0]);
            fields.add(path("/[]/" + field[0], true));
            types.add(field[1].equals("LON")
                ? Type.LON
                : field[1].equals("STR")
                    ? Type.STR
                    : Type.BOOL);
            contents.append(contents.isEmpty()
                ? ""
                : ",").append(field[1]);
          }
        }
        content = contents.toString();
        definition = IndexDefs.createProjectionIdxDef(path("/[]", true), fields, types, id, type);
      }
      default -> {
        if (id > 0) {
          return;
        }
        paths.addAll(List.of("/[]/from", "/[]/to"));
        definition = IndexDefs.createValidTimeIdxDef(Set.of(path("/[]/from", true), path("/[]/to", true)), 0, type);
      }
    }
    trace("create " + indexType + ' ' + definition.getID() + ' ' + content + ' ' + paths);
    given.put(indexType, id + 1);
    w.moveToDocumentRoot();
    try {
      controller.createIndexes(Set.of(definition), w);
    } catch (final IllegalStateException e) {
      if (resumed && String.valueOf(e.getMessage()).contains("allocate a fresh id")) {
        return; // created and dropped within one revision before the crash, which no model file tells
      }
      throw e;
    }
    pending();
    model.indexes.add(new Index(indexType.name(), definition.getID(), content, paths));
    dirty = true;
    if (Scenario.AVOID && indexType == IndexType.PROJECTION) {
      commit(random);
    }
  }

  /** No path for all of them, or the path of a node that is there. */
  private Set<Path<QNm>> somePath(final Random random, final List<String> into) {
    if (random.nextBoolean()) {
      return Set.of();
    }
    final Node node = pick(random, at -> at.parent != null);
    final String text = node == null
        ? null
        : readable(node);
    if (text == null) {
      return Set.of();
    }
    into.add(text);
    return Set.of(path(text, plan.json));
  }

  private String readable(final Node node) {
    final StringBuilder path = new StringBuilder();
    for (Node at = node; at != model.document; at = at.parent) {
      if (at.kind == Model.NAMESPACE) {
        return null;
      }
      if (at.kind == Model.ARRAY) {
        path.insert(0, "/[]");
      }
      if (at.name != null) {
        final String local = at.name.substring(at.name.startsWith("{")
            ? at.name.indexOf(':') + 1
            : 0);
        if (local.length() > 100 || !local.chars().allMatch(c -> c < 128 && Character.isLetterOrDigit(c))
            || at.name.startsWith("{u")) {
          return null;
        }
        path.insert(0, (at.kind == Model.ATTRIBUTE
            ? "/@"
            : "/") + local);
      }
    }
    return path.isEmpty()
        ? null
        : path.toString();
  }

  // --------------------------------------------------------------------------------- the two trees

  final Node pick(final Random random, final Predicate<Node> wanted) {
    for (int i = 0; i < 30 && !all.isEmpty(); i++) {
      final Node node = all.get(random.nextInt(all.size()));
      if (node.within(model.document) && wanted.test(node)) {
        return node;
      }
    }
    return null;
  }

  /** Puts a new subtree into the model and stamps what it touches. */
  final void attach(final Node node, final Node parent, final int at, final int revision, final boolean fresh) {
    parent.children.add(at, node);
    node.parent = parent;
    parent.stamp(revision);
    if (at > 0) {
      parent.children.get(at - 1).stamp(revision);
    }
    if (at + 1 < parent.children.size()) {
      parent.children.get(at + 1).stamp(revision);
    }
    if (fresh) {
      final List<Node> nodes = new ArrayList<>();
      node.collect(nodes, true);
      for (final Node one : nodes) {
        one.created(revision);
        one.vague = false;
      }
      all.addAll(nodes);
    } else {
      node.stamp(revision);
    }
  }

  final int detach(final Node node, final int revision) {
    final Node parent = node.parent;
    final int at = node.index();
    parent.children.remove(at);
    parent.stamp(revision);
    if (at > 0) {
      parent.children.get(at - 1).stamp(revision);
    }
    if (at < parent.children.size()) {
      parent.children.get(at).stamp(revision);
    }
    node.parent = null;
    return at;
  }

  /** Moves the writer to the place in the store where the node with this index is. */
  final void place(final Node parent, final int at) {
    final boolean there = at == 0
        ? w.moveTo(parent.key) && w.moveToFirstChild()
        : w.moveTo(parent.children.get(at - 1).key) && w.moveToRightSibling();
    if (!there) {
      throw new Wrong("the node just inserted at " + at + " of " + parent.key + " is not there");
    }
  }

  /**
   * Gives a new subtree the keys the store chose and puts it into the model. An import may have
   * published parts of itself: each is what had been read so far.
   */
  final void arrived(final Node node, final Node parent, final int at, final boolean split) {
    place(parent, at);
    final List<Node> fresh = new ArrayList<>();
    node.collect(fresh, false);
    final Axis axis = new DescendantAxis(w, IncludeSelf.YES);
    for (final Node one : fresh) {
      if (!axis.hasNext()) {
        throw new Wrong("the new subtree " + node.key + " ends before " + Model.brief(one.name) + '='
            + Model.brief(one.value) + " of kind " + one.kind);
      }
      one.key = axis.nextLong();
      extraKeys(one, split);
      w.moveTo(one.key);
    }
    if (axis.hasNext()) {
      throw new Wrong("the new subtree " + node.key + " has more than " + fresh.size() + " nodes");
    }
    final int writing = w.getRevisionNumber();
    if (model.head() + 1 == writing) {
      attach(node, parent, at, writing, true);
      return;
    }
    if (!split) {
      pending();
      attach(node, parent, at, writing, true);
      return;
    }
    w.awaitPendingAsyncCommit();
    final List<Node> units = new ArrayList<>();
    node.collect(units, true);
    final Node[] parents = new Node[units.size()];
    for (int i = 0; i < parents.length; i++) {
      parents[i] = units.get(i).parent;
    }
    for (final Node one : units) {
      if (one.container()) {
        one.children.clear();
      }
      if (one.kind == Model.ELEMENT) {
        one.extras.clear();
      }
      one.parent = null;
    }
    int next = 0;
    for (int revision = model.head() + 1; revision <= writing; revision++) {
      int end = units.size();
      if (revision < writing) {
        try (R reader = session.beginNodeReadOnlyTrx(revision)) {
          end = next;
          while (end < units.size() && reader.moveTo(units.get(end).key)) {
            end++;
          }
        }
      }
      for (; next < end; next++) {
        final Node one = units.get(next);
        final Node to = parents[next] == null
            ? parent
            : parents[next];
        if (one.kind == Model.ATTRIBUTE || one.kind == Model.NAMESPACE) {
          one.parent = to;
          to.extras.add(one);
          to.stamp(revision);
          one.created(revision);
          all.add(one);
        } else {
          attach(one, to, next == 0
              ? at
              : to.children.size(), revision, true);
        }
      }
      if (revision < writing) {
        publish("autoCommit");
      }
    }
  }

  /**
   * Fills an empty document in one revision of its own. The keys follow the order of the document, so
   * the revision is announced before the store begins with it, and a writer may be killed at any moment.
   */
  final void announced(final Node root, final Runnable load) {
    final int writing = pending();
    final List<Node> fresh = new ArrayList<>();
    root.collect(fresh, false);
    long key = w.getMaxNodeKey();
    for (final Node one : fresh) {
      one.key = ++key;
    }
    attach(root, model.document, 0, writing, true);
    final Revision revision = model.commit(null, reverted);
    try {
      out.announce(revision);
      load.run();
      w.commit();
      out.acknowledge(writing);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    reverted = false;
    dirty = false;
    commits++;
    w.awaitPendingAsyncCommit();
    Checker.same(writing, session.getMostRecentRevisionNumber(), "newest revision after the bulk import");
    w.moveToDocumentRoot();
  }

  /**
   * Attributes and namespaces of an element get the keys of the store; the cursor is at the element.
   * An XML parser may hand over attributes in any order, so an import takes their order from the store.
   */
  void extraKeys(final Node element, final boolean anyOrder) {}

  final int revision() {
    return pending();
  }

  final Rec[] records() {
    return model.records();
  }

  static boolean asynchronous(final AfterCommitState state) {
    return state != AfterCommitState.KEEP_OPEN;
  }

  final ResourceConfiguration settings() {
    return session.getResourceConfig();
  }
}
