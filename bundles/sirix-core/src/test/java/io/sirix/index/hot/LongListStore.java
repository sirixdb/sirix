/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.hot;

import io.brackit.query.atomic.QNm;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HeldCommits;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.durability.ModelledHistory;
import io.sirix.durability.Phrases;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.cas.CASFilter;
import io.sirix.index.hot.page.HOTIndirectPage;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.StorageType;
import io.sirix.page.PageConstants;
import io.sirix.page.PageReference;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import org.roaringbitmap.longlong.LongIterator;

import java.io.IOException;
import java.nio.file.Files;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * FMT-290: a JSON store whose PATH, CAS, NAME and VALIDTIME indexes have lists above and below the
 * limit of a plain posting. Every key gets into a list and out of it by an edit of the document. A
 * record that takes an old value or an old name back is the same key inserted again.
 *
 * <p>
 * The model is a map of the records by their key. What an index has to answer follows from it
 * alone; the only thing it takes from the store is the key of a new node.
 */
public final class LongListStore implements ModelledHistory {

  /**
   * @param records how many there are after the first commit
   * @param filler nodes before the first record; near 65,536 the lists lie in two chunks
   */
  public record Plan(VersioningType versioning, int window, long seed, int records, int filler) {
  }

  /** What a history did, so that a test can say that it met the cases it is for. */
  public record Seen(int grownLong, int shrunkShort, int insertedAgain, int splits, int reverts,
      int truncations, int rollbacks, int overlapping) {
    static final Seen NOTHING = new Seen(0, 0, 0, 0, 0, 0, 0, 0);

    Seen plus(final Seen other) {
      return new Seen(grownLong + other.grownLong, shrunkShort + other.shrunkShort, insertedAgain + other.insertedAgain,
          splits + other.splits, reverts + other.reverts, truncations + other.truncations, rollbacks + other.rollbacks,
          overlapping + other.overlapping);
    }

    boolean hasEveryCase() {
      return grownLong > 0 && shrunkShort > 0 && insertedAgain > 0 && splits > 0 && reverts > 0 && truncations > 0
          && rollbacks > 0 && overlapping > 0;
    }
  }

  private enum Turn {
    EDIT, REVERT, REVERT_AND_EDIT, TRUNCATE, ROLLBACK, OVERLAPPING, TAKE_BACK, LOAD, REMOVE_MOST
  }

  /** One object: its member {@code name} has the key {@code member}. */
  private record Entry(long member, String name, String value, int from, int to) {
  }

  /** After that many steps a history had each kind of them once. */
  public static final int KINDS_OF_STEPS = Turn.values().length;

  private static final String RESOURCE = "long-lists";
  private static final List<String> NAMES = List.of("a", "b", "c", "d", "e");
  /** The first value is frequent, the last one is rare. */
  private static final List<String> VALUES = List.of("v0", "v1", "v2", "v3", "v4", "v5");
  private static final long DAY = 86_400;
  private static final long START = Instant.parse("2024-01-01T00:00:00Z").getEpochSecond();
  private static final int DAYS = 6;
  private static final int PLAIN = 64;

  private final Plan plan;
  private final java.nio.file.Path location;
  private final SplittableRandom random;
  private final List<TreeMap<Long, Entry>> revisions = new ArrayList<>();
  /** The turns still to come; each kind comes once before one comes again. */
  private final List<Turn> turns = new ArrayList<>();
  private long array = -1;
  private int grownLong;
  private int shrunkShort;
  private int insertedAgain;
  private int splits;
  private int leaves;
  private int reverts;
  private int truncations;
  private int rollbacks;
  private int overlapping;
  /** Every pair of a list and a key that ever was in a revision of this history. */
  private final Map<String, Set<Long>> ever = new HashMap<>();

  public LongListStore(final Plan plan, final java.nio.file.Path location) {
    this(plan, location, plan.seed);
  }

  private LongListStore(final Plan plan, final java.nio.file.Path location, final long seed) {
    this.plan = plan;
    this.location = location;
    random = new SplittableRandom(seed);
  }

  public Seen seen() {
    return new Seen(grownLong, shrunkShort, insertedAgain, splits, reverts, truncations, rollbacks, overlapping);
  }

  // ---------------------------------------------------------------------------------------------
  // Writing
  // ---------------------------------------------------------------------------------------------

  @Override
  public void create() {
    Databases.createJsonDatabase(new DatabaseConfiguration(location));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(plan.versioning)
                                                   .maxNumberOfRevisionsToRestore(plan.window)
                                                   .buildPathSummary(true)
                                                   .validTimePaths("lo", "hi")
                                                   .storeDiffs(false)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[" + filler() + "]]"),
            JsonNodeTrx.Commit.NO);
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        array = writer.getNodeKey();
        final TreeMap<Long, Entry> state = new TreeMap<>();
        // Half of the records are there when the indexes are built, the others come through the listeners.
        insert(writer, state, plan.records / 2);
        controller.createIndexes(definitions(), writer);
        insert(writer, state, plan.records - plan.records / 2);
        revisions.add(new TreeMap<>());
        writer.commit();
        remember(state);
      }
    }
  }

  private String filler() {
    return plan.filler == 0
        ? ""
        : "0" + ",0".repeat(plan.filler - 1);
  }

  private static Set<IndexDef> definitions() {
    final Set<Path<QNm>> members = new HashSet<>();
    NAMES.forEach(name -> members.add(path("/[]/" + name)));
    return Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
        IndexDefs.createPathIdxDef(members, 0, IndexDef.DbType.JSON),
        IndexDefs.createCASIdxDef(false, Type.STR, members, 0, IndexDef.DbType.JSON),
        IndexDefs.createValidTimeIdxDef(Set.of(path("/[]/lo"), path("/[]/hi")), 0, IndexDef.DbType.JSON));
  }

  private static Path<QNm> path(final String text) {
    return Path.parse(text, PathParser.Type.JSON);
  }

  @Override
  public String step() {
    if (turns.isEmpty()) {
      turns.addAll(List.of(Turn.values()));
      for (int at = turns.size() - 1; at > 0; at--) {
        turns.set(at, turns.set(random.nextInt(at + 1), turns.get(at)));
      }
      if (turns.getLast() == Turn.TRUNCATE) {
        // The first step has no revision that it could take away.
        turns.set(turns.size() - 1, turns.set(0, Turn.TRUNCATE));
      }
    }
    return step(turns.removeLast());
  }

  private String step(final Turn turn) {
    if (turn == Turn.OVERLAPPING) {
      return overlappingCommits(2 + random.nextInt(3));
    }
    return write((_, writer) -> {
      if (turn == Turn.TRUNCATE && newestRevision() > 1) {
        final int target = newestRevision() - 1 - random.nextInt(Math.min(2, newestRevision() - 1));
        writer.truncateTo(target);
        revisions.subList(target + 1, revisions.size()).clear();
        truncations++;
        leaves = 0;
        return "truncate to " + target;
      }
      TreeMap<Long, Entry> state = new TreeMap<>(revisions.getLast());
      final StringBuilder what = new StringBuilder();
      if (turn == Turn.ROLLBACK) {
        what.append(edit(writer, new TreeMap<>(state))).append(", rollback, ");
        writer.rollback();
        rollbacks++;
      } else if (turn == Turn.REVERT || turn == Turn.REVERT_AND_EDIT) {
        final int target = 1 + random.nextInt(newestRevision());
        writer.revertTo(target);
        state = new TreeMap<>(revisions.get(target));
        what.append("revert to ").append(target).append(", ");
        reverts++;
        leaves = 0;
      }
      switch (turn) {
        case REVERT -> {
        }
        case TAKE_BACK -> what.append(takeBack(writer, state));
        case LOAD -> {
          insert(writer, state, 2 * plan.records);
          what.append("load, ");
        }
        case REMOVE_MOST -> {
          final List<Long> keys = new ArrayList<>(state.keySet());
          final int kept = 20 + random.nextInt(60);
          for (int removed = keys.size(); removed > kept; removed--) {
            final Long key = keys.remove(random.nextInt(keys.size()));
            writer.moveTo(key);
            writer.remove();
            state.remove(key);
          }
          what.append("remove most, ");
        }
        default -> {
          for (int edits = 1 + random.nextInt(3); edits > 0; edits--) {
            what.append(edit(writer, state)).append(", ");
          }
        }
      }
      writer.commit();
      remember(state);
      return what.append("commit").toString();
    });
  }

  /** Other values for some records and, in the next transaction, the old ones: the same keys in the same lists. */
  private String takeBack(final JsonNodeTrx writer, final TreeMap<Long, Entry> state) {
    final List<Long> keys = some(state, 1 + random.nextInt(200));
    final TreeMap<Long, Entry> away = new TreeMap<>(state);
    for (final Long key : keys) {
      final Entry entry = state.get(key);
      final String value = VALUES.get((VALUES.indexOf(entry.value) + 1) % VALUES.size());
      final String name = NAMES.get((NAMES.indexOf(entry.name) + 1) % NAMES.size());
      writer.moveTo(entry.member);
      writer.setStringValue(value);
      writer.setObjectKeyName(name);
      away.put(key, new Entry(entry.member, name, value, entry.from, entry.to));
    }
    writer.commit();
    remember(away);
    for (final Long key : keys) {
      final Entry entry = state.get(key);
      writer.moveTo(entry.member);
      writer.setObjectKeyName(entry.name);
      writer.setStringValue(entry.value);
    }
    return keys.size() + " records away and back, ";
  }

  private interface Work {
    String in(JsonResourceSession session, JsonNodeTrx writer);
  }

  private String write(final Work work) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      return work.in(session, writer);
    }
  }

  /**
   * Commits that run into each other: each begins in the background while the edits of the next one
   * are made, and the last one waits for them.
   */
  public String overlappingCommits(final int commits) {
    final int edits = 3 + random.nextInt(40);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        HeldCommits held = new HeldCommits();
        JsonNodeTrx writer = session.beginNodeTrx(edits, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT)) {
      final int before = newestRevision();
      final TreeMap<Long, Entry> state = new TreeMap<>(revisions.getLast());
      // The same few records again and again, so that two commits change the same lists.
      final List<Long> few = some(state, Math.max(2, edits / 2));
      int revision = writer.getRevisionNumber();
      int editsUntilRelease = 0;
      for (int edit = 0; edit < commits * edits - 1 && !few.isEmpty(); edit++) {
        final Long key = few.get(random.nextInt(few.size()));
        final Entry old = state.get(key);
        final Entry changed = random.nextInt(3) == 0
            ? new Entry(old.member, other(NAMES, old.name), old.value, old.from, old.to)
            : new Entry(old.member, old.name, other(VALUES, old.value), old.from, old.to);
        writer.moveTo(old.member);
        if (changed.name.equals(old.name)) {
          writer.setStringValue(changed.value);
        } else {
          writer.setObjectKeyName(changed.name);
        }
        if (writer.getRevisionNumber() != revision) {
          // The edit that finds the count reached belongs to the next commit.
          revision = writer.getRevisionNumber();
          remember(new TreeMap<>(state));
          editsUntilRelease = 1 + random.nextInt(edits - 1);
        }
        state.put(key, changed);
        if (editsUntilRelease > 0 && --editsUntilRelease == 0) {
          if (session.getMostRecentRevisionNumber() >= newestRevision()) {
            throw new AssertionError("revision " + newestRevision() + " was stored before the next one had an edit");
          }
          overlapping++;
          held.letOneGo();
        }
      }
      if (editsUntilRelease > 0) {
        held.letOneGo();
      }
      writer.commit();
      remember(state);
      leaves = 0;
      return newestRevision() - before + " overlapping commits of " + edits + " edits";
    }
  }

  private String other(final List<String> all, final String old) {
    return all.get((all.indexOf(old) + 1 + random.nextInt(all.size() - 1)) % all.size());
  }

  /** One kind of change for one record, for a few, or for most of those that one list has. */
  private String edit(final JsonNodeTrx writer, final TreeMap<Long, Entry> state) {
    final int kind = random.nextInt(9);
    final List<Long> keys = random.nextInt(3) == 0
        ? some(state, 1 + random.nextInt(4))
        : most(state);
    switch (kind) {
      case 0 -> insert(writer, state, 1 + random.nextInt(Math.max(2, plan.records / 3)));
      case 1, 2 -> {
        if (state.size() > plan.records / 3) {
          for (final Long key : keys) {
            writer.moveTo(key);
            writer.remove();
            state.remove(key);
          }
        }
      }
      case 3, 4 -> {
        final String value = value();
        keys.forEach(key -> state.computeIfPresent(key, (_, old) -> {
          writer.moveTo(old.member);
          writer.setStringValue(value);
          return new Entry(old.member, old.name, value, old.from, old.to);
        }));
      }
      case 5 -> {
        final String name = name();
        keys.forEach(key -> state.computeIfPresent(key, (_, old) -> {
          writer.moveTo(old.member);
          writer.setObjectKeyName(name);
          return new Entry(old.member, name, old.value, old.from, old.to);
        }));
      }
      case 6 -> {
        // Out of its list and back into it within one commit.
        final String value = value();
        for (final Long key : keys) {
          final Entry entry = state.get(key);
          writer.moveTo(entry.member);
          writer.setStringValue(value);
          writer.setStringValue(entry.value);
        }
      }
      default -> {
        final int from = random.nextInt(DAYS);
        final int to = from + 1 + random.nextInt(DAYS);
        keys.forEach(key -> state.computeIfPresent(key, (_, old) -> {
          writer.moveTo(key);
          writer.moveToFirstChild();
          writer.moveToRightSibling();
          writer.setStringValue(time(from));
          writer.moveToRightSibling();
          writer.setStringValue(time(to));
          return new Entry(old.member, old.name, old.value, from, to);
        }));
      }
    }
    return "edit " + kind + " of " + keys.size();
  }

  private List<Long> some(final TreeMap<Long, Entry> state, final int count) {
    final List<Long> all = new ArrayList<>(state.keySet());
    final Set<Long> some = new TreeSet<>();
    for (int pick = 0; pick < count && !all.isEmpty(); pick++) {
      some.add(all.get(random.nextInt(all.size())));
    }
    return new ArrayList<>(some);
  }

  /** Most of the records with one value, so that a long list becomes short, or a dense run of records. */
  private List<Long> most(final TreeMap<Long, Entry> state) {
    final String value = value();
    final boolean run = random.nextInt(4) == 0;
    final int spared = 2 + random.nextInt(30);
    final List<Long> most = new ArrayList<>();
    state.forEach((key, entry) -> {
      if ((run || entry.value.equals(value)) && random.nextInt(spared) != 0) {
        most.add(key);
      }
    });
    return run
        ? new ArrayList<>(most.subList(most.size() / 3, most.size() / 2))
        : most;
  }

  private void insert(final JsonNodeTrx writer, final TreeMap<Long, Entry> state, final int count) {
    for (int inserted = 0; inserted < count; inserted++) {
      final int from = random.nextInt(DAYS);
      final int to = from + 1 + random.nextInt(DAYS);
      final String name = name();
      final String value = value();
      writer.moveTo(array);
      writer.insertSubtreeAsLastChild(
          JsonShredder.createStringReader("{\"" + name + "\":\"" + value + "\",\"lo\":\"" + time(from) + "\",\"hi\":\""
              + time(to) + "\"}"),
          JsonNodeTrx.Commit.NO);
      final long key = writer.getNodeKey();
      writer.moveToFirstChild();
      state.put(key, new Entry(writer.getNodeKey(), name, value, from, to));
    }
  }

  private String name() {
    return NAMES.get(random.nextInt(1 + random.nextInt(NAMES.size())));
  }

  private String value() {
    return VALUES.get(random.nextInt(1 + random.nextInt(VALUES.size())));
  }

  private static String time(final int day) {
    return Instant.ofEpochSecond(START + day * DAY).toString();
  }

  /** The model of the next revision, and what its lists went through since the one before. */
  private void remember(final TreeMap<Long, Entry> state) {
    final Map<String, Set<Long>> before = values(revisions.getLast());
    final Map<String, Set<Long>> after = values(state);
    final Set<String> lists = new HashSet<>(before.keySet());
    lists.addAll(after.keySet());
    for (final String list : lists) {
      final Set<Long> old = before.getOrDefault(list, Set.of());
      final Set<Long> now = after.getOrDefault(list, Set.of());
      if (old.size() <= PLAIN && now.size() > PLAIN) {
        grownLong++;
      } else if (old.size() > PLAIN && now.size() <= PLAIN) {
        shrunkShort++;
      }
      final Set<Long> known = ever.computeIfAbsent(list, _ -> new HashSet<>());
      for (final Long key : now) {
        if (!known.add(key) && !old.contains(key)) {
          insertedAgain++;
        }
      }
    }
    revisions.add(state);
  }

  // ---------------------------------------------------------------------------------------------
  // Reading
  // ---------------------------------------------------------------------------------------------

  @Override
  public long everyRevision(final java.nio.file.Path store, final int newest, final String what,
      final boolean recovered) {
    Databases.clearGlobalCaches();
    long compared = 0;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      if (session.getMostRecentRevisionNumber() != newest) {
        throw new AssertionError(plan + ", " + what + ": revision " + session.getMostRecentRevisionNumber()
            + " is the newest one, not " + newest);
      }
      for (int revision = 1; revision <= newest; revision++) {
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          final Check check = new Check(plan + ", " + what + ", revision " + revision, revisions.get(revision));
          check.indexes(session.getRtxIndexController(revision), reader);
          if (revision == newest) {
            final int now = leafPages(reader.getStorageEngineReader());
            if (leaves > 0 && now > leaves) {
              splits++;
            }
            leaves = now;
          }
          compared += check.compared;
        }
      }
    }
    return compared;
  }

  /** The leaf pages of the PATH, the CAS and the VALIDTIME index. */
  private static int leafPages(final StorageEngineReader storage) {
    int leaves = 0;
    for (final IndexType type : List.of(IndexType.PATH, IndexType.CAS, IndexType.VALIDTIME)) {
      leaves += LongListPagesTest.leafPages(storage, HOTInvariantValidator.resolveRootRef(storage, type, 0));
    }
    return leaves;
  }

  /** Where the leaf pages of the indexes of every revision begin in the data file. */
  Set<Long> leafPagesInFile() {
    final Set<Long> offsets = new TreeSet<>();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(location);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      for (int revision = 1; revision <= newestRevision(); revision++) {
        try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          final StorageEngineReader storage = reader.getStorageEngineReader();
          for (final IndexType type : List.of(IndexType.PATH, IndexType.CAS, IndexType.VALIDTIME)) {
            leafPagesInFile(storage, HOTInvariantValidator.resolveRootRef(storage, type, 0), offsets);
          }
        }
      }
    }
    return offsets;
  }

  private static void leafPagesInFile(final StorageEngineReader storage, final PageReference reference,
      final Set<Long> offsets) {
    if (!(storage.loadHOTPage(reference) instanceof HOTIndirectPage node)) {
      offsets.add(reference.getKey());
      return;
    }
    for (int child = 0; child < node.getNumChildren(); child++) {
      leafPagesInFile(storage, node.getChildReference(child), offsets);
    }
  }

  java.nio.file.Path dataFile() throws IOException {
    try (Stream<java.nio.file.Path> files = Files.walk(location)) {
      return files.filter(file -> file.endsWith("sirix.data")).findFirst().orElseThrow();
    }
  }

  private static Map<String, Set<Long>> values(final TreeMap<Long, Entry> state) {
    return group(state, entry -> entry.name + "=" + entry.value);
  }

  private static Map<String, Set<Long>> group(final TreeMap<Long, Entry> state,
      final Function<Entry, String> by) {
    final Map<String, Set<Long>> lists = new HashMap<>();
    state.values().forEach(entry -> lists.computeIfAbsent(by.apply(entry), _ -> new TreeSet<>()).add(entry.member));
    return lists;
  }

  /** The answers of the indexes of one revision. */
  private static final class Check {
    private final String where;
    private final TreeMap<Long, Entry> state;
    private long compared;

    Check(final String where, final TreeMap<Long, Entry> state) {
      this.where = where;
      this.state = state;
    }

    void indexes(final JsonIndexController controller, final JsonNodeReadOnlyTrx reader) {
      final StorageEngineReader storage = reader.getStorageEngineReader();
      final Map<String, Set<Long>> names = group(state, Entry::name);
      final Map<String, Set<Long>> values = values(state);
      final Set<Long> members = new TreeSet<>();
      names.values().forEach(members::addAll);
      final IndexDef byName = controller.getIndexes().getIndexDef(PageConstants.JSON_NAME_INDEX_OFFSET, IndexType.NAME);
      final IndexDef byPath = controller.getIndexes().getIndexDef(0, IndexType.PATH);
      final IndexDef byValue = controller.getIndexes().getIndexDef(0, IndexType.CAS);
      for (final String name : NAMES) {
        final Set<Long> expected = names.getOrDefault(name, Set.of());
        same(expected,
            collect(controller.openNameIndex(storage, byName, controller.createNameFilter(Set.of(name)))),
            "NAME " + name);
        same(expected,
            collect(controller.openPathIndex(storage, byPath, controller.createPathFilter(Set.of("/[]/" + name),
                reader))),
            "PATH " + name);
        for (final String value : VALUES) {
          same(values.getOrDefault(name + "=" + value, Set.of()), cas(controller, reader, byValue, name, value,
              SearchMode.EQUAL), "CAS " + name + " = " + value);
        }
        final Set<Long> greater = new TreeSet<>();
        VALUES.subList(2, VALUES.size())
              .forEach(value -> greater.addAll(values.getOrDefault(name + "=" + value, Set.of())));
        same(greater, cas(controller, reader, byValue, name, VALUES.get(1), SearchMode.GREATER), "CAS range " + name);
      }
      same(members, collect(controller.openPathIndex(storage, byPath, null)), "the whole PATH index");
      same(members, collect(controller.openCASIndex(storage, byValue, (CASFilter) null)),
          "the whole CAS index");
      validTime(storage);
    }

    private static Set<Long> cas(final JsonIndexController controller, final JsonNodeReadOnlyTrx reader,
        final IndexDef definition, final String name, final String value, final SearchMode mode) {
      return collect(controller.openCASIndex(reader.getStorageEngineReader(), definition,
          controller.createCASFilter(Set.of("/[]/" + name), new Str(value), mode, new JsonPCRCollector(reader))));
    }

    private void validTime(final StorageEngineReader storage) {
      final IntervalDomain domain = new IntervalDomain();
      final var tree = ValidTimeIntervalIndexFactory.createReaderTree(storage, 0, domain);
      final Set<Long> all = new TreeSet<>();
      tree.forEachRef(all::add);
      same(state.keySet(), all, "the whole VALIDTIME index");
      for (int half = 0; half < 4 * DAYS; half++) {
        final Set<Long> expected = new TreeSet<>();
        for (final Map.Entry<Long, Entry> entry : state.entrySet()) {
          // The index has closed intervals; a query compares the exact end afterwards.
          if (2 * entry.getValue().from <= half && half <= 2 * entry.getValue().to) {
            expected.add(entry.getKey());
          }
        }
        final Set<Long> hits = new TreeSet<>();
        tree.stab(domain.point(Instant.ofEpochSecond(START + half * DAY / 2)), hits::add);
        same(expected, hits, "VALIDTIME at half day " + half);
      }
    }

    private void same(final Collection<Long> expected, final Collection<Long> found, final String what) {
      compared += expected.size() + 1L;
      if (!new TreeSet<>(expected).equals(found)) {
        final Set<Long> lost = new TreeSet<>(expected);
        lost.removeAll(found);
        final Set<Long> foreign = new TreeSet<>(found);
        expected.forEach(foreign::remove);
        throw new AssertionError(where + ", " + what + ": lost " + lost + ", not in the model " + foreign);
      }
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

  // ---------------------------------------------------------------------------------------------
  // Crashes
  // ---------------------------------------------------------------------------------------------

  @Override
  public void revertedElsewhere(final int revision) {
    throw new UnsupportedOperationException("This store has one writer.");
  }

  @Override
  public int newestRevision() {
    return revisions.size() - 1;
  }

  @Override
  public LongListStore continuedAt(final java.nio.file.Path copy, final int newest) {
    final LongListStore continued = new LongListStore(plan, copy, plan.seed + 31L * newest + 1);
    continued.array = array;
    continued.revisions.addAll(revisions.subList(0, newest + 1));
    return continued;
  }

  @Override
  public int recoveredRevision(final java.nio.file.Path crashed) {
    Databases.clearGlobalCaches();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(crashed);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  @Override
  public Phrases.Use valuePageUse() {
    throw new UnsupportedOperationException("This store has no projection.");
  }
}
