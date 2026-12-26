package io.sirix.settings;

import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.changelog.ChangeLogSlab;
import io.sirix.index.changelog.ChangeLogStorage;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.index.projection.ProjectionIndexHOTStorage;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.service.json.shredder.JsonShredder;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.function.Supplier;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One history per page kind that is stored as fragments. Each history changes its pages in every
 * commit - a new entry, a changed entry and a removed entry, far fewer than the page holds - and
 * keeps the answer it expects in plain Java collections, so an entry that drops out of the restore
 * window is visible as a missing key.
 */
final class RestoreWindowHistories {

  /** Entries present after the first commit: many more than one commit touches, less than a page. */
  private static final int BASE_ENTRIES = 60;

  /** More than one HOT leaf holds, so the leaves hang under an inner page. */
  private static final int ENTRIES_OF_TWO_LEAVES = HOTLeafPage.MAX_ENTRIES + 8;

  private RestoreWindowHistories() {}

  /** A deterministic stream of changes to one page kind, and the model of its content. */
  interface History {
    default void configure(final ResourceConfiguration.Builder builder) {}

    void create(JsonResourceSession session, JsonNodeTrx wtx);

    void change(JsonNodeTrx wtx, int commit);

    /** The content after the latest change, as an immutable value. */
    Map<String, String> expected();

    /** The same content, read at the transaction's revision. */
    Map<String, String> read(JsonResourceSession session, JsonNodeReadOnlyTrx rtx);
  }

  /**
   * Every page kind that can carry a chain of fragments. Not here: DEWEYID_TO_RECORDID, whose trie is
   * never created, and VECTOR, whose later revisions do not reach the disk under any versioning type.
   */
  enum PageKind {
    DOCUMENT(DocumentHistory::new), PATH_SUMMARY(PathSummaryHistory::new), NAME_DICTIONARY(
        NameDictionaryHistory::new), RECORD_TO_REVISIONS(
            () -> new RecordHistory(IndexType.RECORD_TO_REVISIONS, 0, false)), CHANGED_NODES(
                () -> new RecordHistory(IndexType.CHANGED_NODES, -1, true)), HOT_PATH(PathIndexHistory::new), HOT_CAS(
                    () -> new CasIndexHistory(BASE_ENTRIES)), HOT_CAS_TWO_LEAVES(
                        () -> new CasIndexHistory(ENTRIES_OF_TWO_LEAVES)), HOT_NAME(
                            NameIndexHistory::new), HOT_VALIDTIME(ValidTimeHistory::new), HOT_PROJECTION(
                                ProjectionHistory::new), HOT_TEMPORAL_AGGREGATE(
                                    TemporalAggregateHistory::new), HOT_CHANGE_LOG(ChangeLogHistory::new);

    private final Supplier<History> factory;

    PageKind(final Supplier<History> factory) {
      this.factory = factory;
    }

    History newHistory() {
      return factory.get();
    }
  }

  private static String value(final int seed) {
    // Every fifth value is stored outside the page, as a reference.
    return "v" + seed + "-" + "x".repeat(seed % 5 == 0
        ? Constants.MAX_RECORD_SIZE + 500 + seed
        : seed % 40);
  }

  private static final class DocumentHistory implements History {
    private final TreeMap<Long, String> model = new TreeMap<>();
    private long array;

    @Override
    public void create(final JsonResourceSession session, final JsonNodeTrx wtx) {
      array = wtx.insertArrayAsFirstChild().getNodeKey();
      for (int i = 0; i < BASE_ENTRIES; i++) {
        insert(wtx, value(i));
      }
    }

    private void insert(final JsonNodeTrx wtx, final String value) {
      assertTrue(wtx.moveTo(array));
      model.put(wtx.insertStringValueAsFirstChild(value).getNodeKey(), value);
    }

    @Override
    public void change(final JsonNodeTrx wtx, final int commit) {
      final List<Long> keys = new ArrayList<>(model.keySet());
      final long updated = keys.get((commit * 7) % keys.size());
      final long removed = keys.get((commit * 7 + 3) % keys.size());
      assertTrue(wtx.moveTo(updated));
      wtx.setStringValue(value(1_000 + commit));
      model.put(updated, value(1_000 + commit));
      assertTrue(wtx.moveTo(removed));
      wtx.remove();
      model.remove(removed);
      insert(wtx, value(2_000 + commit));
    }

    @Override
    public Map<String, String> expected() {
      final Map<String, String> copy = new TreeMap<>();
      model.forEach((key, value) -> copy.put(key.toString(), value));
      return copy;
    }

    @Override
    public Map<String, String> read(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx) {
      final Map<String, String> content = new TreeMap<>();
      assertTrue(rtx.moveTo(array));
      for (boolean more = rtx.moveToFirstChild(); more; more = rtx.moveToRightSibling()) {
        content.put(Long.toString(rtx.getNodeKey()), rtx.getValue());
      }
      return content;
    }
  }

  /**
   * An object whose member names come and go: the shared source of the name and path histories. The
   * model holds how many members carry a name.
   */
  private abstract static class MemberHistory implements History {
    final TreeMap<String, Long> members = new TreeMap<>();
    final TreeSet<String> everUsed = new TreeSet<>();
    long object;

    @Override
    public void create(final JsonResourceSession session, final JsonNodeTrx wtx) {
      object = wtx.insertObjectAsFirstChild().getNodeKey();
      for (int i = 0; i < entries(); i++) {
        insert(wtx, "base" + i);
      }
    }

    private void insert(final JsonNodeTrx wtx, final String name) {
      assertTrue(wtx.moveTo(object));
      members.put(name, wtx.insertObjectRecordAsFirstChild(name, new StringValue("s-" + name)).getNodeKey());
      everUsed.add(name);
    }

    @Override
    public void change(final JsonNodeTrx wtx, final int commit) {
      final List<String> names = new ArrayList<>(members.keySet());
      final String removed = names.get((commit * 7) % names.size());
      assertTrue(wtx.moveTo(members.remove(removed)));
      wtx.remove();
      insert(wtx, "later" + commit);
    }

    @Override
    public Map<String, String> expected() {
      final Map<String, String> copy = new TreeMap<>();
      members.forEach((name, key) -> copy.put(name, describe(name, key)));
      return copy;
    }

    @Override
    public Map<String, String> read(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx) {
      final Map<String, String> content = new TreeMap<>();
      for (final String name : everUsed) {
        final String found = find(session, rtx, name);
        if (found != null) {
          content.put(name, found);
        }
      }
      return content;
    }

    int entries() {
      return BASE_ENTRIES;
    }

    abstract String describe(String name, long nodeKey);

    /**
     * What the page kind under test says about {@code name}, or {@code null} if it does not know it.
     */
    abstract String find(JsonResourceSession session, JsonNodeReadOnlyTrx rtx, String name);
  }

  private static final class PathSummaryHistory extends MemberHistory {
    @Override
    String describe(final String name, final long nodeKey) {
      return "references=1";
    }

    @Override
    String find(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx, final String name) {
      try (PathSummaryReader summary = session.openPathSummary(rtx.getRevisionNumber())) {
        final var pathNodes = summary.getPCRsForPath(parse("/" + name, PathParser.Type.JSON));
        if (pathNodes.isEmpty()) {
          return null;
        }
        return "references=" + summary.getPathNodeForPathNodeKey(pathNodes.iterator().nextLong()).getReferences();
      }
    }
  }

  private static final class NameDictionaryHistory extends MemberHistory {
    @Override
    String describe(final String name, final long nodeKey) {
      return name + " x1";
    }

    @Override
    String find(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx, final String name) {
      final int key = rtx.keyForName(name);
      final StorageEngineReader reader = rtx.getStorageEngineReader();
      final int count = reader.getNameCount(key, NodeKind.OBJECT_NAMED_STRING);
      return count <= 0
          ? null
          : reader.getName(key, NodeKind.OBJECT_NAMED_STRING) + " x" + count;
    }
  }

  private abstract static class MemberIndexHistory extends MemberHistory {
    private IndexDef definition;

    abstract IndexDef definition();

    @Override
    public void create(final JsonResourceSession session, final JsonNodeTrx wtx) {
      definition = definition();
      session.getWtxIndexController(wtx.getRevisionNumber()).createIndexes(Set.of(definition), wtx);
      super.create(session, wtx);
    }

    @Override
    String describe(final String name, final long nodeKey) {
      return "[" + nodeKey + "]";
    }

    @Override
    String find(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx, final String name) {
      final List<Long> keys = new ArrayList<>();
      final Iterator<NodeReferences> hits = open(session, rtx, definition, name);
      while (hits.hasNext()) {
        hits.next().getNodeKeys().forEach(keys::add);
      }
      return keys.isEmpty()
          ? null
          : keys.toString();
    }

    abstract Iterator<NodeReferences> open(JsonResourceSession session, JsonNodeReadOnlyTrx rtx, IndexDef definition,
        String name);
  }

  private static final class PathIndexHistory extends MemberIndexHistory {
    @Override
    IndexDef definition() {
      return IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON);
    }

    @Override
    Iterator<NodeReferences> open(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx,
        final IndexDef definition, final String name) {
      final var controller = session.getRtxIndexController(rtx.getRevisionNumber());
      return controller.openPathIndex(rtx.getStorageEngineReader(), definition,
          controller.createPathFilter(Set.of("/" + name), rtx));
    }
  }

  private static final class CasIndexHistory extends MemberIndexHistory {
    private final int entries;

    private CasIndexHistory(final int entries) {
      this.entries = entries;
    }

    @Override
    int entries() {
      return entries;
    }

    @Override
    IndexDef definition() {
      return IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse("/*", PathParser.Type.JSON)), 0,
          IndexDef.DbType.JSON);
    }

    @Override
    Iterator<NodeReferences> open(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx,
        final IndexDef definition, final String name) {
      final var controller = session.getRtxIndexController(rtx.getRevisionNumber());
      return controller.openCASIndex(rtx.getStorageEngineReader(), definition,
          controller.createCASFilter(Set.of("/*"), new Str("s-" + name), SearchMode.EQUAL, new JsonPCRCollector(rtx)));
    }
  }

  private static final class NameIndexHistory extends MemberIndexHistory {
    @Override
    IndexDef definition() {
      return IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
    }

    @Override
    Iterator<NodeReferences> open(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx,
        final IndexDef definition, final String name) {
      final var controller = session.getRtxIndexController(rtx.getRevisionNumber());
      return controller.openNameIndex(rtx.getStorageEngineReader(), definition,
          controller.createNameFilter(Set.of(name)));
    }
  }

  /** Records written straight to one of the record-page tries which node transactions share. */
  private static final class RecordHistory implements History {
    private final TreeMap<Long, int[]> model = new TreeMap<>();
    private final IndexType type;
    private final int index;
    private final boolean denseKeys;
    private long nextKey = 1;

    private RecordHistory(final IndexType type, final int index, final boolean denseKeys) {
      this.type = type;
      this.index = index;
      this.denseKeys = denseKeys;
    }

    @Override
    public void configure(final ResourceConfiguration.Builder builder) {
      builder.storeNodeHistory(false);
    }

    @Override
    public void create(final JsonResourceSession session, final JsonNodeTrx wtx) {
      for (int i = 0; i < BASE_ENTRIES; i++) {
        insert(wtx.getStorageEngineWriter(), i + 1);
      }
    }

    private void insert(final StorageEngineWriter writer, final int payload) {
      final long key = nextKey;
      nextKey += denseKeys
          ? 1
          : 3;
      final int[] revisions = {payload};
      writer.persistRecord(new RevisionReferencesNode(key, revisions), type, index);
      model.put(key, revisions);
    }

    @Override
    public void change(final JsonNodeTrx wtx, final int commit) {
      final StorageEngineWriter writer = wtx.getStorageEngineWriter();
      final List<Long> keys = new ArrayList<>(model.keySet());
      final long updated = keys.get((commit * 7) % keys.size());
      final long removed = keys.get((commit * 7 + 3) % keys.size());
      final RevisionReferencesNode record = writer.prepareRecordForModification(updated, type, index);
      record.addRevision(1_000 + commit);
      final int[] old = model.get(updated);
      final int[] extended = Arrays.copyOf(old, old.length + 1);
      extended[old.length] = 1_000 + commit;
      model.put(updated, extended);
      writer.removeRecord(removed, type, index);
      model.remove(removed);
      insert(writer, 2_000 + commit);
    }

    @Override
    public Map<String, String> expected() {
      final Map<String, String> copy = new TreeMap<>();
      model.forEach((key, revisions) -> copy.put(key.toString(), Arrays.toString(revisions)));
      return copy;
    }

    @Override
    public Map<String, String> read(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx) {
      final Map<String, String> content = new TreeMap<>();
      for (long key = 1; key < nextKey; key++) {
        final DataRecord record = rtx.getStorageEngineReader().getRecord(key, type, index);
        if (record instanceof RevisionReferencesNode revisions) {
          content.put(Long.toString(key), Arrays.toString(revisions.getRevisions()));
        }
      }
      return content;
    }
  }

  private static final class ValidTimeHistory implements History {
    private static final Instant BASE = Instant.parse("2020-01-01T00:00:00Z");
    private final TreeMap<Long, int[]> facts = new TreeMap<>();
    private long array;

    @Override
    public void configure(final ResourceConfiguration.Builder builder) {
      builder.validTimePaths("validFrom", "validTo");
    }

    @Override
    public void create(final JsonResourceSession session, final JsonNodeTrx wtx) {
      session.getWtxIndexController(wtx.getRevisionNumber())
             .createIndexes(Set.of(IndexDefs.createValidTimeIdxDef(
                 new LinkedHashSet<>(
                     List.of(parse("/[]/validFrom", PathParser.Type.JSON), parse("/[]/validTo", PathParser.Type.JSON))),
                 0, IndexDef.DbType.JSON)), wtx);
      array = wtx.insertArrayAsFirstChild().getNodeKey();
      for (int i = 0; i < BASE_ENTRIES; i++) {
        insert(wtx, i, i % 9);
      }
    }

    private void insert(final JsonNodeTrx wtx, final int fromDay, final int days) {
      assertTrue(wtx.moveTo(array));
      wtx.insertSubtreeAsLastChild(
          JsonShredder.createStringReader("{\"validFrom\":\"" + BASE.plus(fromDay, ChronoUnit.DAYS)
              + "\",\"validTo\":\"" + BASE.plus(fromDay + days, ChronoUnit.DAYS) + "\"}"),
          JsonNodeTrx.Commit.NO);
      facts.put(wtx.getNodeKey(), new int[] {fromDay, fromDay + days});
    }

    @Override
    public void change(final JsonNodeTrx wtx, final int commit) {
      final List<Long> keys = new ArrayList<>(facts.keySet());
      final long removed = keys.get((commit * 7 + 3) % keys.size());
      assertTrue(wtx.moveTo(removed));
      wtx.remove();
      facts.remove(removed);
      insert(wtx, (commit * 11) % BASE_ENTRIES, 5);
    }

    @Override
    public Map<String, String> expected() {
      return stabs(day -> {
        final TreeSet<Long> hits = new TreeSet<>();
        facts.forEach((key, bounds) -> {
          if (bounds[0] <= day && day <= bounds[1]) {
            hits.add(key);
          }
        });
        return hits;
      });
    }

    @Override
    public Map<String, String> read(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx) {
      final IntervalDomain domain = new IntervalDomain();
      final var tree = ValidTimeIntervalIndexFactory.createReaderTree(rtx.getStorageEngineReader(), 0, domain);
      return stabs(day -> {
        final TreeSet<Long> hits = new TreeSet<>();
        tree.stab(domain.point(BASE.plus(day, ChronoUnit.DAYS)), hits::add);
        return hits;
      });
    }

    private static Map<String, String> stabs(final Function<Integer, TreeSet<Long>> answer) {
      final Map<String, String> content = new TreeMap<>();
      for (int day = 0; day < BASE_ENTRIES + 10; day++) {
        content.put("day" + day, answer.apply(day).toString());
      }
      return content;
    }
  }

  private static final class ProjectionHistory implements History {
    private final TreeMap<Integer, byte[]> blobs = new TreeMap<>();
    private int next;

    @Override
    public void create(final JsonResourceSession session, final JsonNodeTrx wtx) {
      final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(wtx.getStorageEngineWriter(), 0);
      for (int i = 0; i < BASE_ENTRIES; i++) {
        put(storage, next++, i);
      }
    }

    private void put(final ProjectionIndexHOTStorage storage, final int block, final int seed) {
      final byte[] payload = value(seed).getBytes(StandardCharsets.UTF_8);
      storage.putBlob(slot(block), payload);
      blobs.put(block, payload);
    }

    private static long slot(final int block) {
      return ProjectionIndexHOTStorage.bloomBlockSlotKey(block);
    }

    @Override
    public void change(final JsonNodeTrx wtx, final int commit) {
      final ProjectionIndexHOTStorage storage = new ProjectionIndexHOTStorage(wtx.getStorageEngineWriter(), 0);
      final List<Integer> blocks = new ArrayList<>(blobs.keySet());
      final int removed = blocks.get((commit * 7 + 3) % blocks.size());
      put(storage, blocks.get((commit * 7) % blocks.size()), 1_000 + commit);
      storage.tombstoneBlob(slot(removed));
      blobs.remove(removed);
      put(storage, next++, 2_000 + commit);
    }

    @Override
    public Map<String, String> expected() {
      final Map<String, String> copy = new TreeMap<>();
      blobs.forEach((block, payload) -> copy.put(block.toString(), new String(payload, StandardCharsets.UTF_8)));
      return copy;
    }

    @Override
    public Map<String, String> read(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx) {
      final Map<String, String> content = new TreeMap<>();
      for (int block = 0; block < next; block++) {
        final byte[] payload = ProjectionIndexHOTStorage.readBlob(rtx.getStorageEngineReader(), 0, slot(block));
        if (payload != null) {
          content.put(Integer.toString(block), new String(payload, StandardCharsets.UTF_8));
        }
      }
      return content;
    }
  }

  private static final class TemporalAggregateHistory implements History {
    private final TreeMap<Integer, String> slots = new TreeMap<>();
    private int next;

    @Override
    public void create(final JsonResourceSession session, final JsonNodeTrx wtx) {
      try (TemporalAggregateStorage storage = new TemporalAggregateStorage(wtx.getStorageEngineWriter(), 0)) {
        for (int i = 0; i < BASE_ENTRIES; i++) {
          put(storage, next++, i);
        }
      }
    }

    private void put(final TemporalAggregateStorage storage, final int slot, final int seed) {
      slots.put(slot, "aggregate-" + seed);
      storage.put(key(slot), slots.get(slot).getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] key(final int slot) {
      return new byte[] {9, (byte) (slot >>> 8), (byte) slot};
    }

    @Override
    public void change(final JsonNodeTrx wtx, final int commit) {
      try (TemporalAggregateStorage storage = new TemporalAggregateStorage(wtx.getStorageEngineWriter(), 0)) {
        put(storage, (commit * 7) % next, 1_000 + commit);
        put(storage, next++, 2_000 + commit);
      }
    }

    @Override
    public Map<String, String> expected() {
      final Map<String, String> copy = new TreeMap<>();
      slots.forEach((slot, text) -> copy.put(slot.toString(), text));
      return copy;
    }

    @Override
    public Map<String, String> read(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx) {
      final Map<String, String> content = new TreeMap<>();
      final var reader = new TemporalAggregateStorage.Reader(rtx.getStorageEngineReader(), 0);
      for (int slot = 0; slot < next; slot++) {
        final byte[] payload = reader.get(key(slot));
        if (payload != null) {
          content.put(Integer.toString(slot), new String(payload, StandardCharsets.UTF_8));
        }
      }
      return content;
    }
  }

  private static final class ChangeLogHistory implements History {
    private static final byte[] KINDS = {ChangeLogSlab.LONG};
    private final TreeMap<Integer, String> slabs = new TreeMap<>();

    @Override
    public void create(final JsonResourceSession session, final JsonNodeTrx wtx) {
      try (ChangeLogStorage log = new ChangeLogStorage(wtx.getStorageEngineWriter(), 0)) {
        log.initialize(1, KINDS);
        for (int revision = 1; revision <= BASE_ENTRIES; revision++) {
          write(log, revision);
        }
      }
    }

    private void write(final ChangeLogStorage log, final int revision) {
      final ChangeLogSlab slab = new ChangeLogSlab(0, revision, revision - 1, KINDS, List.of());
      log.write(slab);
      slabs.put(revision, Arrays.toString(slab.encode()));
    }

    @Override
    public void change(final JsonNodeTrx wtx, final int commit) {
      try (ChangeLogStorage log = new ChangeLogStorage(wtx.getStorageEngineWriter(), 0)) {
        write(log, slabs.lastKey() + 1);
      }
    }

    @Override
    public Map<String, String> expected() {
      final Map<String, String> copy = new TreeMap<>();
      slabs.forEach((revision, bytes) -> copy.put(revision.toString(), bytes));
      return copy;
    }

    @Override
    public Map<String, String> read(final JsonResourceSession session, final JsonNodeReadOnlyTrx rtx) {
      final Map<String, String> content = new TreeMap<>();
      final int last = BASE_ENTRIES + rtx.getRevisionNumber() - 1;
      for (int revision = 1; revision <= last; revision++) {
        content.put(Integer.toString(revision),
            Arrays.toString(ChangeLogStorage.read(rtx.getStorageEngineReader(), 0, revision).encode()));
      }
      return content;
    }
  }
}
