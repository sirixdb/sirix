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
import io.sirix.api.CommitOutcome;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.WritePrecondition;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.ProjectionSortedSpec;
import io.sirix.io.StorageType;
import io.sirix.losssearch.Checker.Wrong;
import io.sirix.losssearch.Model.Index;
import io.sirix.losssearch.Model.Node;
import io.sirix.losssearch.Model.Out;
import io.sirix.losssearch.Model.Rec;
import io.sirix.losssearch.Model.Revision;
import org.jspecify.annotations.Nullable;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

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
  /** What the hook before the next commit throws, or null if it lets the commit pass. */
  private RuntimeException veto;
  private boolean reverted;
  private boolean resumed;
  private Database<?> database;
  private final Map<IndexType, Integer> given = new EnumMap<>(IndexType.class);
  private final List<R> held = new ArrayList<>();
  /** The backups beside this writer, or null. */
  @Nullable Copies copies;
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
    // A handle that closes, as that of a backup does, may refuse a commit that has a hook (TXN-801).
    if (Scenario.CALLS && Copies.RATE == 0) {
      w.addPreCommitHook(_ -> {
        if (veto != null) {
          throw veto;
        }
      });
    }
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
    if (Scenario.REVERTING > 0 && random.nextInt(Scenario.REVERTING) == 0) {
      revert(random);
      return;
    }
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
    if (plan.givenTimes) {
      w.awaitPendingAsyncCommit();
    }
    final Instant newest = plan.givenTimes && model.head() > 0
        ? committedAt(model.head())
        : null;
    // VER-201, TXN-310: a time of the past, the same again and one after it.
    final Instant given = newest == null
        ? null
        : newest.plusNanos(switch (random.nextInt(4)) {
          case 0 -> -random.nextLong(1_000_000_000_000L);
          case 1 -> 0;
          case 2 -> random.nextInt(3_000);
          default -> random.nextInt(1_000_000);
        });
    if (Scenario.CALLS) {
      conditions(random);
      if (random.nextInt(5) == 0 && Copies.RATE == 0) {
        vetoed(message);
      }
    }
    final Revision revision = model.commit(message, reverted);
    try {
      out.announce(revision);
      trace("commit " + number + " " + message);
      if (given == null) {
        w.commit(message);
      } else {
        w.commit(message, given);
      }
      out.acknowledge(number);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    reverted = false;
    dirty = false;
    commits++;
    w.awaitPendingAsyncCommit();
    Checker.same(number, session.getMostRecentRevisionNumber(), "newest revision after the commit");
    if (Scenario.CALLS) {
      final Instant time = committedAt(number);
      Checker.same(CommitOutcome.COMMITTED, session.resolveCommitOutcome(number, time), "what became of revision " + number);
      Checker.same(CommitOutcome.NOT_COMMITTED, session.resolveCommitOutcome(number, time.plusSeconds(1)),
          "what became of revision " + number + " with another time");
    }
    if (given != null) {
      final Instant wanted = given.truncatedTo(ChronoUnit.MICROS);
      final Instant least = newest.plus(1, ChronoUnit.MICROS);
      Checker.same(wanted.isBefore(least)
          ? least
          : wanted, committedAt(number), "time of revision " + number);
    }
  }

  /** A hook refuses the commit with its own exception; the transaction stays as it is and can commit after it. */
  private void vetoed(final String message) {
    trace("veto");
    veto = new IllegalStateException("the hook of the history refuses");
    final int number = w.getRevisionNumber();
    try {
      w.commit(message);
      throw new AssertionError("a commit that its hook refuses went through");
    } catch (final IllegalStateException refused) {
      Checker.same(veto, refused, "the exception of a commit that its hook refuses");
    } finally {
      veto = null;
    }
    Checker.same(number, w.getRevisionNumber(), "revision being written after a refused commit");
    Checker.same(number - 1, session.getMostRecentRevisionNumber(), "newest revision after a refused commit");
  }

  /** JAPI-111: a write on the condition that a subtree is as it was goes on only if it is. */
  private void conditions(final Random random) {
    final Rec[] now = model.records();
    if (now.length == 0 || model.head() == 0) {
      return;
    }
    w.awaitPendingAsyncCommit();
    final long incarnation = session.getResourceConfig().getIncarnationId();
    for (int i = 0; i < 4; i++) {
      final Revision then = model.revisions.get(1 + random.nextInt(model.head()));
      final Rec top = now[random.nextInt(now.length)];
      try {
        w.checkPrecondition(WritePrecondition.subtreeUnchanged(incarnation, then.number(), top.key()));
      } catch (final SirixPreconditionFailedException refused) {
        continue;
      }
      Checker.same(subtree(then.records(), top.key()), subtree(now, top.key()),
          "subtree of " + top.key() + " taken as unchanged since revision " + then.number());
    }
  }

  private static List<String> subtree(final Rec[] records, final long key) {
    for (int i = 0; i < records.length; i++) {
      if (records[i].key() == key) {
        final List<String> nodes = new ArrayList<>();
        for (int at = i; at <= i + records[i].descendants(); at++) {
          final Rec rec = records[at];
          nodes.add(rec.key() + " " + rec.kind() + " " + (at == i
              ? ""
              : rec.parent()) + " " + rec.name() + " " + rec.value());
        }
        return nodes;
      }
    }
    return List.of("absent");
  }

  private Instant committedAt(final int revision) {
    try (var reader = session.beginNodeReadOnlyTrx(revision)) {
      return reader.getRevisionTimestamp();
    }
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
    final boolean copying = copies != null && copies.running();
    try {
      if (copying) {
        // TXN-404, TXN-614: a revision that a backup copies stays. The model is told once it is known.
        try {
          w.truncateTo(to);
        } catch (final SirixRevisionInUseException refused) {
          trace("refused");
          w.close();
          write();
          model.restore(model.head());
          refresh();
          dirty = false;
          reverted = false;
          return;
        }
        out.truncating(to);
      } else {
        out.truncating(to);
        w.truncateTo(to);
      }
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
    final int kind = random.nextInt(Scenario.FORMS
        ? 11
        : plan.records
            ? 8
            : 5);
    final IndexType indexType = switch (kind) {
      case 0 -> IndexType.NAME;
      case 1 -> IndexType.PATH;
      case 2, 3, 4 -> IndexType.CAS;
      case 7 -> plan.records
          ? IndexType.VALIDTIME
          : IndexType.PROJECTION;
      default -> IndexType.PROJECTION;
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
        if (model.document.children.isEmpty()) {
          return;
        }
        final Node root = model.document.children.getFirst();
        // An index whose records have no path yet is refused.
        if (plan.json
            ? root.kind != Model.ARRAY
            : !"{}:r".equals(root.name) || root.children.stream().noneMatch(child -> "{}:e".equals(child.name))) {
          return;
        }
        final Projection projection = projection(random, id);
        paths.addAll(projection.paths);
        content = projection.content;
        definition = projection.definition;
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

  /** A projection index that may be declared, and how the model names it. */
  record Projection(IndexDef definition, String content, List<String> paths) {
  }

  private static final String[][] FIELDS = {{"id", "LON"}, {"s", "STR"}, {"b", "BOOL"}, {"n", "LON"}};
  private static final String[][] MORE_FIELDS = {{"id", "LON"}, {"s", "STR"}, {"b", "BOOL"}, {"n", "LON"},
      {"at", "DATI"}, {"day", "DATE"}, {"dec", "DEC"}, {"dbl", "DBL"}, {"tags/[]", "SET"}};
  private static final String[][] XML_FIELDS = {{"@id", "LON"}, {"s", "STR"}, {"b", "BOOL"}, {"n", "LON"},
      {"@s", "STR"}, {"d", "DEC"}, {"c", "DBL"}};

  /** The number the next index of a type gets, which is not given out again, also not by a revert. */
  final int next(final IndexType type) {
    return given.getOrDefault(type, 0);
  }

  /** Says that an index was declared. */
  final void declared(final IndexDef definition, final String content, final List<String> paths) {
    given.put(definition.getType(), definition.getID() + 1);
    model.indexes.add(new Index(definition.getType().name(), definition.getID(), content, paths));
  }

  /** Some of the fields of a record, in any order with a sorted view. */
  final Projection projection(final Random random, final int id) {
    final String root = plan.json
        ? "/[]"
        : "/r/e";
    final List<String[]> given = new ArrayList<>(List.of(!Scenario.FORMS
        ? FIELDS
        : plan.json
            ? MORE_FIELDS
            : XML_FIELDS));
    if (Scenario.FORMS) {
      Collections.shuffle(given, random);
    }
    final List<String> paths = new ArrayList<>(List.of(root));
    final List<Path<QNm>> fields = new ArrayList<>();
    final List<Type> types = new ArrayList<>();
    final List<String> names = new ArrayList<>();
    final List<Integer> sortable = new ArrayList<>();
    for (final String[] field : given) {
      if (!fields.isEmpty() && !random.nextBoolean()) {
        continue;
      }
      paths.add(root + '/' + field[0]);
      if (!List.of("SET", "DEC", "DBL").contains(field[1])) {
        sortable.add(fields.size());
      }
      fields.add(path(root + '/' + field[0], plan.json));
      names.add(field[1]);
      types.add(switch (field[1]) {
        case "LON" -> Type.LON;
        case "BOOL" -> Type.BOOL;
        case "DATI" -> Type.DATI;
        case "DATE" -> Type.DATE;
        case "DEC" -> Type.DEC;
        case "DBL" -> Type.DBL;
        default -> Type.STR;
      });
    }
    final IndexDef.DbType type = plan.json
        ? IndexDef.DbType.JSON
        : IndexDef.DbType.XML;
    final String content = String.join(",", names);
    if (!Scenario.FORMS || sortable.isEmpty() || random.nextInt(3) == 0) {
      return new Projection(IndexDefs.createProjectionIdxDef(path(root, plan.json), fields, types, id, type), content,
          paths);
    }
    Collections.shuffle(sortable, random);
    final List<Integer> keys = List.copyOf(sortable.subList(0, 1 + random.nextInt(sortable.size())));
    return new Projection(
        IndexDefs.createProjectionIdxDef(path(root, plan.json), fields, types, id, type, new ProjectionSortedSpec(keys)),
        content + '|' + keys.stream().map(String::valueOf).collect(Collectors.joining(",")), paths);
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

  /** Gives a new subtree, at whose root the cursor is, the keys of the store. */
  private void keys(final Node node, final boolean split) {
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
  }

  /**
   * Gives a new subtree the keys the store chose and puts it into the model. An import may have
   * published parts of itself: each is what had been read so far.
   */
  final void arrived(final Node node, final Node parent, final int at, final boolean split) {
    arrived(List.of(node), parent, at, split);
  }

  /** The same for subtrees beside each other that came with one import. */
  final void arrived(final List<Node> tops, final Node parent, final int at, final boolean split) {
    Node before = null;
    for (final Node top : tops) {
      if (before == null) {
        place(parent, at);
      } else if (!w.moveTo(before.key) || !w.moveToRightSibling()) {
        throw new Wrong("the new subtrees end after " + before.key);
      }
      keys(top, split);
      top.parent = null;
      before = top;
    }
    final int writing = w.getRevisionNumber();
    if (model.head() + 1 == writing || !split) {
      pending();
      for (int i = 0; i < tops.size(); i++) {
        attach(tops.get(i), parent, at + i, writing, true);
      }
      return;
    }
    w.awaitPendingAsyncCommit();
    final List<Node> units = new ArrayList<>();
    for (final Node top : tops) {
      top.collect(units, true);
    }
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
    int placed = at;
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
          attach(one, to, parents[next] == null
              ? placed++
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
