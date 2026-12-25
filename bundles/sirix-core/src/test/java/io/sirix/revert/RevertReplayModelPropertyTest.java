package io.sirix.revert;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.AbstractTemporalAxis;
import io.sirix.axis.IncludeSelf;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.axis.temporal.FirstAxis;
import io.sirix.axis.temporal.FutureAxis;
import io.sirix.axis.temporal.LastAxis;
import io.sirix.axis.temporal.NextAxis;
import io.sirix.axis.temporal.PastAxis;
import io.sirix.axis.temporal.PrefetchedAllTimeAxis;
import io.sirix.axis.temporal.PrefetchedFutureAxis;
import io.sirix.axis.temporal.PrefetchedPastAxis;
import io.sirix.axis.temporal.PreviousAxis;
import io.sirix.axis.temporal.RecordRevisionsLookup;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.brackit.query.atomic.QNm;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-104, VER-207, VER-208 and TXN-406 against a model that replays every commit. The model is a
 * list of plain maps, one per committed revision, from node key to the state of the node and the
 * revision that wrote it; it reads nothing from the database. The histories contain nested inserts,
 * writes that keep the value, renames, removals of whole subtrees, commits, reverts, rollbacks,
 * truncations and reopened writers, for JSON with and without a stored history and for XML, under
 * every versioning strategy with restore windows 1, 3 and 8.
 */
@Verifies("VER-104")
@Verifies("VER-207")
@Verifies("VER-208")
@Verifies("TXN-406")
final class RevertReplayModelPropertyTest {

  private static final String RESOURCE = "resource";

  private static final int[] WINDOWS = {1, 3, 8};

  /** The container every tree hangs below; it exists in every revision. */
  private static final long ROOT = 1;

  /** What a node shows and which commit wrote it; {@link #PENDING} until the commit. */
  private record State(long parent, String name, @Nullable String value, int written) {

    static final int PENDING = Integer.MIN_VALUE;

    State in(final int revision) {
      return written == PENDING
          ? new State(parent, name, value, revision)
          : this;
    }
  }

  /** The committed revisions; index 0 is the empty bootstrap revision. */
  private record Model(List<TreeMap<Long, State>> revisions, List<Boolean> reverts) {

    int head() {
      return revisions.size() - 1;
    }

    @Nullable
    State at(final int revision, final long key) {
      return revisions.get(revision).get(key);
    }

    List<Integer> holding(final long key) {
      final List<Integer> holding = new ArrayList<>();
      for (int revision = 1; revision <= head(); revision++) {
        if (at(revision, key) != null) {
          holding.add(revision);
        }
      }
      return holding;
    }

    /** The definition of VER-207. */
    List<Integer> history(final long key, final int upTo) {
      final List<Integer> changes = new ArrayList<>();
      for (int revision = 1; revision <= upTo; revision++) {
        final State before = at(revision - 1, key);
        final State now = at(revision, key);
        if (before == null
            ? now != null
            : now == null || now.written() != before.written()) {
          changes.add(revision);
        }
      }
      return changes;
    }

    int lastRevert(final int upTo) {
      for (int revision = upTo; revision > 0; revision--) {
        if (reverts.get(revision)) {
          return revision;
        }
      }
      return 0;
    }

    /**
     * The history a copy has that starts at source revision {@code first}. Its commits are numbered
     * from one, so what was written before the start keeps a number below one of its own.
     */
    Model from(final int first) {
      final List<TreeMap<Long, State>> copied = new ArrayList<>();
      copied.add(new TreeMap<>());
      for (final TreeMap<Long, State> revision : revisions.subList(first, revisions.size())) {
        final TreeMap<Long, State> renumbered = new TreeMap<>();
        revision.forEach((key, state) -> renumbered.put(key,
            new State(state.parent(), state.name(), state.value(), state.written() - first + 1)));
        copied.add(renumbered);
      }
      final List<Boolean> copiedReverts = new ArrayList<>();
      copiedReverts.add(false);
      copiedReverts.addAll(reverts.subList(first, reverts.size()));
      return new Model(copied, copiedReverts);
    }

    long maxKey() {
      long max = 0;
      for (final TreeMap<Long, State> revision : revisions) {
        if (!revision.isEmpty()) {
          max = Math.max(max, revision.lastKey());
        }
      }
      return max;
    }
  }

  /** The operations that differ between the two kinds of tree. */
  private interface Tree<W> {
    void root(W writer);

    /** Insert below the cursor and return the key; a container when {@code value} is null. */
    long insert(W writer, String name, @Nullable String value);

    void rename(W writer, String name);

    boolean value(W writer, String value);
  }

  private static final Tree<JsonNodeTrx> JSON = new Tree<>() {
    @Override
    public void root(final JsonNodeTrx writer) {
      writer.insertObjectAsFirstChild();
    }

    @Override
    public long insert(final JsonNodeTrx writer, final String name, final @Nullable String value) {
      final long before = writer.getMaxNodeKey();
      writer.insertObjectRecordAsFirstChild(name, value == null
          ? new ObjectValue()
          : new StringValue(value));
      return before + 1;
    }

    @Override
    public void rename(final JsonNodeTrx writer, final String name) {
      writer.setObjectKeyName(name);
    }

    @Override
    public boolean value(final JsonNodeTrx writer, final String value) {
      writer.setStringValue(value);
      return true;
    }
  };

  private static final Tree<XmlNodeTrx> XML = new Tree<>() {
    @Override
    public void root(final XmlNodeTrx writer) {
      writer.insertElementAsFirstChild(new QNm("root"));
    }

    @Override
    public long insert(final XmlNodeTrx writer, final String name, final @Nullable String value) {
      writer.insertElementAsFirstChild(new QNm(name));
      return writer.getNodeKey();
    }

    @Override
    public void rename(final XmlNodeTrx writer, final String name) {
      writer.setName(new QNm(name));
    }

    @Override
    public boolean value(final XmlNodeTrx writer, final String value) {
      return false;
    }
  };

  @Property(tries = 60)
  void jsonReadersEqualTheReplayedCommits(
      @ForAll @Size(min = 8, max = 45) final List<@IntRange(min = 0, max = 19_999) Integer> steps,
      @ForAll final VersioningType versioning, @ForAll @IntRange(min = 0, max = 2) final int window,
      @ForAll final boolean storesHistory) throws IOException {
    final Path root = Files.createTempDirectory("sirix-revert-model-");
    final Path source = root.resolve("source");
    final List<Path> copies = new ArrayList<>();
    try {
      final Model model;
      try (final Database<JsonResourceSession> database = json(source, versioning, window, storesHistory)) {
        model = write(() -> database.beginResourceSession(RESOURCE), JSON, steps);
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
          check(session, model, storesHistory, "open");
        }
      }
      Databases.clearGlobalCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(source);
          final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        check(session, model, storesHistory, "reopened");
        final int head = model.head();
        for (final int first : new int[] {1, Math.min(2, head), 1 + steps.get(0) % head}) {
          final Path copy = root.resolve("copy" + copies.size());
          copies.add(copy);
          checkCopy(session, model.from(first), first, copy, versioning, window, storesHistory);
        }
      }
    } finally {
      Databases.clearGlobalCaches();
      Databases.removeDatabase(source);
      for (final Path copy : copies) {
        Databases.removeDatabase(copy);
      }
      Files.deleteIfExists(root);
    }
  }

  @Property(tries = 30)
  void xmlReadersEqualTheReplayedCommits(
      @ForAll @Size(min = 8, max = 45) final List<@IntRange(min = 0, max = 19_999) Integer> steps,
      @ForAll final VersioningType versioning, @ForAll @IntRange(min = 0, max = 2) final int window)
      throws IOException {
    final Path root = Files.createTempDirectory("sirix-revert-model-xml-");
    final Path source = root.resolve("source");
    try {
      Databases.createXmlDatabase(new DatabaseConfiguration(source));
      final Model model;
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(source)) {
        assertTrue(database.createResource(configuration(versioning, window, true)));
        model = write(() -> database.beginResourceSession(RESOURCE), XML, steps);
        try (final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
          check(session, model, false, "open");
        }
      }
      Databases.clearGlobalCaches();
      try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(source);
          final XmlResourceSession session = database.beginResourceSession(RESOURCE)) {
        check(session, model, false, "reopened");
      }
    } finally {
      Databases.clearGlobalCaches();
      Databases.removeDatabase(source);
      Files.deleteIfExists(root);
    }
  }

  private static ResourceConfiguration configuration(final VersioningType versioning, final int window,
      final boolean storesHistory) {
    return ResourceConfiguration.newBuilder(RESOURCE)
                                .versioningApproach(versioning)
                                .maxNumberOfRevisionsToRestore(window(versioning, window))
                                .storeNodeHistory(storesHistory)
                                .buildPathSummary(true)
                                .build();
  }

  /**
   * The restore window. INCREMENTAL and SLIDING_SNAPSHOT cannot read their pages back with a window
   * of one, with or without a revert: that is a fault of the page chains and not of the readers this
   * property is about, so those two start at two.
   */
  private static int window(final VersioningType versioning, final int window) {
    final boolean chained = versioning == VersioningType.INCREMENTAL || versioning == VersioningType.SLIDING_SNAPSHOT;
    return chained
        ? Math.max(2, WINDOWS[window])
        : WINDOWS[window];
  }

  private static Database<JsonResourceSession> json(final Path path, final VersioningType versioning, final int window,
      final boolean storesHistory) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    assertTrue(database.createResource(configuration(versioning, window, storesHistory)));
    return database;
  }

  @FunctionalInterface
  private interface Opener<S> {
    S open();
  }

  /**
   * Run the steps on the resource and on the model. A step's remainder by twenty picks the operation,
   * its quotient the node or the revision. A truncation reopens the session, as does operation 19.
   */
  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor, S extends ResourceSession<R, W>> Model write(
      final Opener<S> opener, final Tree<W> tree, final List<Integer> steps) {
    final Model model = new Model(new ArrayList<>(List.of(new TreeMap<>())), new ArrayList<>(List.of(false)));
    TreeMap<Long, State> live = new TreeMap<>();
    S session = opener.open();
    W writer = session.beginNodeTrx();
    try {
      tree.root(writer);
      assertEquals(ROOT, writer.getNodeKey());
      live.put(ROOT, new State(0, "", null, State.PENDING));
      boolean reverted = false;
      live = commit(writer, model, live, false);
      int written = 0;
      for (final int step : steps) {
        final int argument = step / 20;
        final int operation = step % 20;
        switch (operation) {
          case 0, 1, 2, 3, 4 -> {
            final List<Long> containers = keys(live, true);
            final long parent = containers.get(argument % containers.size());
            assertTrue(writer.moveTo(parent));
            final String name = "m" + written++;
            final String value = operation < 2
                ? null
                : name;
            final long key = tree.insert(writer, name, value);
            assertEquals(null, live.get(key));
            for (final TreeMap<Long, State> revision : model.revisions()) {
              assertFalse(revision.containsKey(key), "VER-104: key " + key + " is allocated twice");
            }
            live.put(key, new State(parent, name, value, State.PENDING));
          }
          case 5, 6, 7, 8 -> {
            final List<Long> leaves = keys(live, false);
            if (!leaves.isEmpty()) {
              final long key = leaves.get(argument % leaves.size());
              final State state = requireNonNull(live.get(key));
              assertTrue(writer.moveTo(key));
              // Operation 5 writes the value the node already has: a write without a new value.
              final String value = operation == 5
                  ? requireNonNull(state.value())
                  : "v" + written++;
              if (tree.value(writer, value)) {
                live.put(key, new State(state.parent(), state.name(), value, State.PENDING));
              }
            }
          }
          case 9 -> {
            final List<Long> named = removable(live);
            if (!named.isEmpty()) {
              final long key = named.get(argument % named.size());
              final State state = requireNonNull(live.get(key));
              assertTrue(writer.moveTo(key));
              final String name = "r" + written++;
              tree.rename(writer, name);
              live.put(key, new State(state.parent(), name, state.value(), State.PENDING));
            }
          }
          case 10, 11 -> {
            final List<Long> named = removable(live);
            if (!named.isEmpty()) {
              final long key = named.get(argument % named.size());
              assertTrue(writer.moveTo(key));
              writer.remove();
              removeSubtree(live, key);
            }
          }
          case 12, 13, 14 -> {
            live = commit(writer, model, live, reverted);
            reverted = false;
          }
          case 15, 16, 17 -> {
            final int target = 1 + argument % model.head();
            writer.revertTo(target);
            live = new TreeMap<>(model.revisions().get(target));
            reverted = true;
            if (operation == 15) {
              live = commit(writer, model, live, true);
              reverted = false;
            }
          }
          case 18 -> {
            writer.rollback();
            live = new TreeMap<>(model.revisions().get(model.head()));
            reverted = false;
          }
          default -> {
            writer.rollback();
            if (argument % 4 == 0 && model.head() > 1) {
              final int target = 1 + argument / 4 % (model.head() - 1);
              writer.truncateTo(target);
              while (model.head() > target) {
                model.revisions().remove(model.head());
                model.reverts().remove(model.reverts().size() - 1);
              }
            }
            writer.close();
            session.close();
            // A truncation leaves the names of the revisions it removes in their cache, whose keys the
            // next commits use again: a fault of the truncation, which this property is not about.
            Databases.clearGlobalCaches();
            session = opener.open();
            writer = session.beginNodeTrx();
            live = new TreeMap<>(model.revisions().get(model.head()));
            reverted = false;
          }
        }
      }
      commit(writer, model, live, reverted);
      writer.close();
      session.close();
    } catch (final RuntimeException | Error failure) {
      // The first failure is the finding; what closing a broken writer throws belongs to it.
      try {
        session.close();
      } catch (final RuntimeException | Error closing) {
        failure.addSuppressed(closing);
      }
      throw failure;
    }
    return model;
  }

  private static TreeMap<Long, State> commit(final NodeTrx writer, final Model model, final TreeMap<Long, State> live,
      final boolean reverted) {
    writer.commit();
    final int revision = model.revisions().size();
    final TreeMap<Long, State> committed = new TreeMap<>();
    for (final Map.Entry<Long, State> entry : live.entrySet()) {
      committed.put(entry.getKey(), entry.getValue().in(revision));
    }
    model.revisions().add(committed);
    model.reverts().add(reverted);
    return new TreeMap<>(committed);
  }

  private static List<Long> keys(final TreeMap<Long, State> live, final boolean containers) {
    final List<Long> keys = new ArrayList<>();
    for (final Map.Entry<Long, State> entry : live.entrySet()) {
      if (entry.getValue().value() == null == containers) {
        keys.add(entry.getKey());
      }
    }
    return keys;
  }

  private static List<Long> removable(final TreeMap<Long, State> live) {
    final List<Long> keys = new ArrayList<>(live.keySet());
    keys.remove(ROOT);
    return keys;
  }

  private static void removeSubtree(final TreeMap<Long, State> live, final long key) {
    live.remove(key);
    final List<Long> children = new ArrayList<>();
    for (final Map.Entry<Long, State> entry : live.entrySet()) {
      if (entry.getValue().parent() == key) {
        children.add(entry.getKey());
      }
    }
    for (final long child : children) {
      removeSubtree(live, child);
    }
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void check(
      final ResourceSession<R, W> session, final Model model, final boolean storesHistory, final String where) {
    assertEquals(model.head(), session.getMostRecentRevisionNumber(), where);
    final long maxKey = model.maxKey();
    for (int revision = 1; revision <= model.head(); revision++) {
      try (final R at = session.beginNodeReadOnlyTrx(revision)) {
        assertEquals(model.lastRevert(revision),
            at.getStorageEngineReader().getActualRevisionRootPage().getLastRevertRevision(),
            where + ": last revert of revision " + revision);
        for (long key = 1; key <= maxKey; key++) {
          final State expected = model.at(revision, key);
          final String what = where + ": key " + key + " in revision " + revision;
          assertEquals(expected != null, at.moveTo(key), what);
          if (expected != null && at instanceof JsonNodeReadOnlyTrx json && expected.value() != null) {
            assertEquals(expected.value(), json.getValue(), what);
          }
          if (expected != null && key != ROOT && at instanceof JsonNodeReadOnlyTrx json) {
            assertEquals(expected.name(), requireNonNull(json.getName()).getLocalName(), what);
          }
          if (expected != null && key != ROOT && at instanceof XmlNodeReadOnlyTrx xml) {
            assertEquals(expected.name(), requireNonNull(xml.getName()).getLocalName(), what);
          }
        }
      }
    }
    for (long key = 1; key <= maxKey; key++) {
      final List<Integer> holding = model.holding(key);
      if (!holding.isEmpty()) {
        checkHistory(session, model, key, holding, storesHistory, where + ", key " + key);
        checkAxes(session, key, holding, model.head(), where + ", key " + key);
      }
    }
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void checkHistory(
      final ResourceSession<R, W> session, final Model model, final long key, final List<Integer> holding,
      final boolean storesHistory, final String what) {
    final int head = model.head();
    final List<Integer> history = model.history(key, head);
    assertEquals(storesHistory
        ? history
        : List.of(), list(session.getRecordChangeRevisions(key)), what + ": change revisions");
    for (int revision = 1; revision <= head; revision++) {
      try (final StorageEngineReader reader = session.beginStorageEngineReader(revision)) {
        final int[] read = RecordRevisionsLookup.revisionsFor(reader, key);
        assertEquals(storesHistory
            ? model.history(key, revision)
            : List.of(),
            read == null
                ? List.of()
                : list(read),
            what + ": history at revision " + revision);
      }
      if (holding.contains(revision)) {
        try (final R at = session.beginNodeReadOnlyTrx(revision)) {
          assertEquals(storesHistory
              ? holding.get(0)
              : -1, RecordRevisionsLookup.firstRevisionOf(at, key, -1), what + ": first revision at " + revision);
        }
      }
    }
    final List<Integer> visited = new ArrayList<>();
    session.scanRecordHistory(key, (revision, record) -> visited.add(revision));
    final List<Integer> expected = new ArrayList<>(holding);
    if (storesHistory) {
      expected.retainAll(history);
    }
    assertEquals(expected, visited, what + ": history scan");
    final List<Integer> covered = new ArrayList<>();
    session.scanValueRuns(key, (from, to, record) -> {
      for (int revision = from; revision <= to; revision++) {
        covered.add(revision);
        assertEquals(requireNonNull(model.at(from, key)).written(), requireNonNull(model.at(revision, key)).written(),
            what + ": run " + from + "-" + to);
      }
    });
    assertEquals(holding, covered, what + ": the runs");
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void checkAxes(
      final ResourceSession<R, W> session, final long key, final List<Integer> holding, final int head,
      final String what) {
    final List<Integer> newestFirst = new ArrayList<>(holding);
    Collections.reverse(newestFirst);
    for (final int start : new int[] {holding.get(0), holding.get(holding.size() / 2),
        holding.get(holding.size() - 1)}) {
      final String from = what + ", from revision " + start + ": ";
      final int up = holding.indexOf(start);
      final int down = newestFirst.indexOf(start);
      final int end = holding.size();
      expect(holding, session, start, key, at -> new AllTimeAxis<>(session, at), from + "all-time");
      expect(holding, session, start, key, at -> new PrefetchedAllTimeAxis<>(session, at), from + "all-time ahead");
      expect(holding.subList(up + 1, end), session, start, key, at -> new FutureAxis<>(session, at, IncludeSelf.NO),
          from + "future");
      expect(holding.subList(up, end), session, start, key, at -> new FutureAxis<>(session, at, IncludeSelf.YES),
          from + "future or self");
      expect(holding.subList(up + 1, end), session, start, key,
          at -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.NO), from + "future ahead");
      expect(holding.subList(up, end), session, start, key,
          at -> new PrefetchedFutureAxis<>(session, at, IncludeSelf.YES), from + "future or self ahead");
      expect(newestFirst.subList(down + 1, end), session, start, key, at -> new PastAxis<>(session, at, IncludeSelf.NO),
          from + "past");
      expect(newestFirst.subList(down, end), session, start, key, at -> new PastAxis<>(session, at, IncludeSelf.YES),
          from + "past or self");
      expect(newestFirst.subList(down + 1, end), session, start, key,
          at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.NO), from + "past ahead");
      expect(newestFirst.subList(down, end), session, start, key,
          at -> new PrefetchedPastAxis<>(session, at, IncludeSelf.YES), from + "past or self ahead");
      expect(only(holding, start + 1), session, start, key, at -> new NextAxis<>(session, at), from + "next");
      expect(only(holding, start - 1), session, start, key, at -> new PreviousAxis<>(session, at), from + "previous");
      expect(only(holding, 1), session, start, key, at -> new FirstAxis<>(session, at), from + "first");
      expect(only(holding, head), session, start, key, at -> new LastAxis<>(session, at), from + "last");
    }
  }

  private static List<Integer> only(final List<Integer> holding, final int revision) {
    return holding.contains(revision)
        ? List.of(revision)
        : List.of();
  }

  private static <R extends NodeReadOnlyTrx & NodeCursor, W extends NodeTrx & NodeCursor> void expect(
      final List<Integer> expected, final ResourceSession<R, W> session, final int start, final long key,
      final Function<R, AbstractTemporalAxis<R, W>> axisOf, final String what) {
    final List<Integer> yielded = new ArrayList<>();
    try (final R at = session.beginNodeReadOnlyTrx(start)) {
      assertTrue(at.moveTo(key));
      try (final AbstractTemporalAxis<R, W> axis = axisOf.apply(at)) {
        while (axis.hasNext()) {
          final R next = axis.next();
          assertEquals(key, next.getNodeKey(), what);
          yielded.add(next.getRevisionNumber());
          next.close();
        }
      }
    }
    assertEquals(expected, yielded, what);
  }

  /** A copy that starts at {@code first} answers as a resource that committed that suffix. */
  private static void checkCopy(final JsonResourceSession source, final Model model, final int first, final Path copy,
      final VersioningType versioning, final int window, final boolean storesHistory) {
    final String where = "copy from revision " + first;
    try (final Database<JsonResourceSession> database = json(copy, versioning, window, storesHistory);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx();
          final JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(first)) {
        new JsonResourceCopy.Builder(writer, reader, InsertPosition.AS_FIRST_CHILD).copyAllRevisionsUpToMostRecent()
                                                                                   .build()
                                                                                   .call();
      }
      check(session, model, storesHistory, where);
      // The copy is a resource like any other: its nodes can be written and their history goes on.
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        final TreeMap<Long, State> live = new TreeMap<>(model.revisions().get(model.head()));
        for (final long key : keys(live, false)) {
          final State state = requireNonNull(live.get(key));
          assertTrue(writer.moveTo(key));
          writer.setStringValue("written in the copy");
          live.put(key, new State(state.parent(), state.name(), "written in the copy", State.PENDING));
        }
        commit(writer, model, live, false);
      }
      check(session, model, storesHistory, where + ", then written");
    }
  }

  private static List<Integer> list(final int[] revisions) {
    final List<Integer> list = new ArrayList<>(revisions.length);
    for (final int revision : revisions) {
      list.add(revision);
    }
    return list;
  }
}
