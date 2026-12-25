package io.sirix.index.hot;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Dbl;
import io.brackit.query.atomic.Int32;
import io.brackit.query.atomic.Str;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.SearchMode;
import io.sirix.index.interval.IntervalDomain;
import io.sirix.index.interval.RelationalIntervalTree;
import io.sirix.index.interval.ValidTimeIntervalIndexFactory;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.io.IOStorage;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * FMT-210 and FMT-236 over whole stores: indexes whose leaves are written complete and sparse, read
 * back stored and merged, against a scan of the document at every revision. The document pages do
 * not use HOT leaves, so the scan is independent of what is tested.
 */
final class HOTLeafStoreLifecycleTest {
  private static final String RESOURCE = "orders";
  private static final long EPOCH = 1_700_000_000L;
  private static final String[] STATUS = {"open", "paid", "sent", "returned", ""};
  private static final int VALID_TIME = 0;

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    Databases.clearGlobalCaches();
  }

  @ParameterizedTest
  @EnumSource(VersioningType.class)
  @Verifies("FMT-210")
  @Verifies("FMT-236")
  void indexesAgreeWithTheDocumentThroughChangesRevertReopenAndCrash(final VersioningType versioning) throws Exception {
    final Path store = directory.resolve("store");
    final SplittableRandom random = new SplittableRandom(versioning.ordinal());
    create(store, versioning, random);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      for (int round = 0; round < 7; round++) {
        change(writer, random, 700 + 20 * round);
        writer.commit();
      }
      assertRevisions(session);
      writer.revertTo(3);
      writer.commit();
      assertEquals(fields(session, 3), fields(session, session.getMostRecentRevisionNumber()), "reverted content");
      change(writer, random, 900);
      writer.commit();
      assertRevisions(session);
    }

    // Cold: nothing of the writer's leaves survives in a cache.
    Databases.clearGlobalCaches();
    final int revisions;
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertRevisions(session);
      revisions = session.getMostRecentRevisionNumber();
    }

    final Path before = directory.resolve("before");
    copy(store, before);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      change(writer, random, 950);
      writer.commit();
    }
    // The process dies while it appends the pages of the next revision: some are written whole, one
    // in part, and neither the revision record nor the beacons name them.
    final byte[] durable = Files.readAllBytes(data(before));
    final byte[] written = Files.readAllBytes(data(store));
    // The file is preallocated with zeros, so its length says nothing about where pages end.
    final int pages = (int) IOStorage.DATA_REGION_START;
    final int from = pages + Arrays.mismatch(durable, pages, durable.length, written, pages, written.length);
    int to = written.length;
    while (written[to - 1] == 0) {
      to--;
    }
    assertTrue(from >= pages && to - from > 1000, "the last commit appended pages");
    for (int cut = 1; cut < 4; cut++) {
      final Path crashed = directory.resolve("crashed-" + cut);
      copy(before, crashed);
      final byte[] image = Arrays.copyOf(durable, Math.max(durable.length, to));
      System.arraycopy(written, from, image, from, (int) ((to - (long) from) * cut / 4) - 1);
      Files.write(data(crashed), image);
      Databases.clearGlobalCaches();
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(crashed);
          JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
        assertEquals(revisions, session.getMostRecentRevisionNumber());
        assertRevisions(session);
        try (JsonNodeTrx writer = session.beginNodeTrx()) {
          change(writer, new SplittableRandom(cut), 990);
          writer.commit();
        }
        assertRevision(session, revisions + 1);
      }
    }
  }

  private static Path data(final Path store) {
    return store.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile())
                .resolve(RESOURCE)
                .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                .resolve("sirix.data");
  }

  private static void copy(final Path from, final Path to) throws IOException {
    try (Stream<Path> files = Files.walk(from)) {
      for (final Path file : (Iterable<Path>) files::iterator) {
        Files.copy(file, to.resolve(from.relativize(file).toString()));
      }
    }
  }

  private static void create(final Path store, final VersioningType versioning, final SplittableRandom random) {
    assertTrue(Databases.createJsonDatabase(new DatabaseConfiguration(store)));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .versioningApproach(versioning)
                                                              .maxNumberOfRevisionsToRestore(3)
                                                              .validTimePaths("from", "to")
                                                              .buildPathSummary(true)
                                                              .build()));
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder text = new StringBuilder("[");
        for (int id = 0; id < 700; id++) {
          text.append(id == 0
              ? ""
              : ",").append(order(random, id));
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(text.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        session.getWtxIndexController(writer.getRevisionNumber())
               .createIndexes(new LinkedHashSet<>(List.of(cas("customer", Type.INR, 0), cas("status", Type.STR, 1),
                   cas("amount", Type.DBL, 2), IndexDefs.createPathIdxDef(Set.of(), 0, IndexDef.DbType.JSON),
                   IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON),
                   IndexDefs.createValidTimeIdxDef(
                       new LinkedHashSet<>(
                           List.of(parse("/[]/from", PathParser.Type.JSON), parse("/[]/to", PathParser.Type.JSON))),
                       VALID_TIME, IndexDef.DbType.JSON))),
                   writer);
        writer.commit();
      }
    }
  }

  private static IndexDef cas(final String field, final Type type, final int id) {
    return IndexDefs.createCASIdxDef(false, type, Set.of(parse("/[]/" + field, PathParser.Type.JSON)), id,
        IndexDef.DbType.JSON);
  }

  private static String order(final SplittableRandom random, final int id) {
    final long from = EPOCH + random.nextInt(1_000_000);
    return "{\"id\":" + id + ",\"customer\":" + (random.nextInt(60) - 30) + ",\"status\":\""
        + STATUS[random.nextInt(STATUS.length)] + "\",\"amount\":" + random.nextInt(4000) / 8.0 + ",\"from\":\""
        + Instant.ofEpochSecond(from, 1_000_000L * random.nextInt(1000)) + "\",\"to\":\""
        + Instant.ofEpochSecond(from + 1 + random.nextInt(500_000)) + "\"}";
  }

  /** Insert, update and delete some orders. */
  private static void change(final JsonNodeTrx writer, final SplittableRandom random, final int firstId) {
    final Map<String, TreeMap<String, TreeSet<Long>>> fields = fields(writer);
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    final long array = writer.getNodeKey();
    for (int i = 0; i < 20; i++) {
      writer.moveTo(array);
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(order(random, firstId + i)),
          JsonNodeTrx.Commit.NO);
    }
    final List<Long> customers = fields.get("customer").values().stream().flatMap(Set::stream).sorted().toList();
    for (int i = 0; i < 12; i++) {
      assertTrue(writer.moveTo(customers.get(random.nextInt(customers.size()))));
      writer.setNumberValue(random.nextInt(60) - 30);
    }
    final List<Long> records = fields.get("record").values().stream().flatMap(Set::stream).sorted().toList();
    for (int i = 0; i < 9; i++) {
      if (writer.moveTo(records.get(random.nextInt(records.size())))) {
        writer.remove();
      }
    }
  }

  // ------------------------------------------------------------------ checks

  private static void assertRevisions(final JsonResourceSession session) {
    for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
      assertRevision(session, revision);
    }
  }

  private static void assertRevision(final JsonResourceSession session, final int revision) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final Map<String, TreeMap<String, TreeSet<Long>>> fields = fields(reader);
      final JsonIndexController controller = session.getRtxIndexController(revision);
      final String at = "revision " + revision;
      for (int customer = -31; customer <= 31; customer++) {
        assertEquals(keys(fields, "customer", Integer.toString(customer)),
            equal(controller, reader, "customer", 0, new Int32(customer)), at + ", customer " + customer);
      }
      for (final String status : List.of("open", "paid", "sent", "returned", "", "ope", "open ", "zzz")) {
        assertEquals(keys(fields, "status", status), equal(controller, reader, "status", 1, new Str(status)),
            at + ", status " + status);
      }
      final TreeSet<Long> above = new TreeSet<>();
      fields.get("amount").forEach((amount, keys) -> {
        if (Double.parseDouble(amount) >= 250) {
          above.addAll(keys);
        }
      });
      assertEquals(above,
          collect(controller.openCASIndex(reader.getStorageEngineReader(),
              controller.getIndexes().getIndexDef(2, IndexType.CAS), controller.createCASFilter(Set.of("/[]/amount"),
                  new Dbl(250), SearchMode.GREATER_OR_EQUAL, new JsonPCRCollector(reader)))),
          at + ", amounts from 250");
      final TreeSet<Long> named = collect(controller.openNameIndex(reader.getStorageEngineReader(),
          definition(controller, IndexType.NAME), controller.createNameFilter(Set.of("customer"))));
      assertEquals(keys(fields, "customer").size(), named.size(), at + ", names");
      assertFalse(collect(controller.openPathIndex(reader.getStorageEngineReader(),
          controller.getIndexes().getIndexDef(0, IndexType.PATH), null)).isEmpty(), at);
      final IntervalDomain domain = new IntervalDomain();
      final RelationalIntervalTree tree =
          ValidTimeIntervalIndexFactory.createReaderTree(reader.getStorageEngineReader(), VALID_TIME, domain);
      for (int step = 0; step < 6; step++) {
        final Instant point = Instant.ofEpochSecond(EPOCH + 200_000L * step, 500_500_000L);
        final TreeSet<Long> expected = new TreeSet<>();
        fields.get("from").forEach((from, keys) -> {
          if (!Instant.parse(from).isAfter(point)) {
            keys.forEach(key -> expected.add(parent(reader, key)));
          }
        });
        fields.get("to").forEach((to, keys) -> {
          if (!Instant.parse(to).isAfter(point)) {
            keys.forEach(key -> expected.remove(parent(reader, key)));
          }
        });
        final TreeSet<Long> actual = new TreeSet<>();
        tree.stab(domain.point(point), actual::add);
        assertEquals(expected, actual, at + ", valid at " + point);
      }
    }
  }

  private static TreeSet<Long> equal(final JsonIndexController controller, final JsonNodeReadOnlyTrx reader,
      final String field, final int index, final Atomic value) {
    return collect(controller.openCASIndex(reader.getStorageEngineReader(),
        controller.getIndexes().getIndexDef(index, IndexType.CAS),
        controller.createCASFilter(Set.of("/[]/" + field), value, SearchMode.EQUAL, new JsonPCRCollector(reader))));
  }

  /** A NAME index gets the next free id behind the name dictionaries of the resource. */
  private static IndexDef definition(final JsonIndexController controller, final IndexType type) {
    for (final IndexDef definition : controller.getIndexes().getIndexDefs()) {
      if (definition.getType() == type) {
        return definition;
      }
    }
    throw new AssertionError("no index of kind " + type);
  }

  private static TreeSet<Long> collect(final Iterator<NodeReferences> references) {
    final TreeSet<Long> keys = new TreeSet<>();
    references.forEachRemaining(found -> {
      final var iterator = found.getNodeKeys().getLongIterator();
      while (iterator.hasNext()) {
        assertTrue(keys.add(iterator.next()), "a node is reported once");
      }
    });
    return keys;
  }

  private static TreeSet<Long> keys(final Map<String, TreeMap<String, TreeSet<Long>>> fields, final String field,
      final String value) {
    return fields.get(field).getOrDefault(value, new TreeSet<>());
  }

  private static TreeSet<Long> keys(final Map<String, TreeMap<String, TreeSet<Long>>> fields, final String field) {
    final TreeSet<Long> all = new TreeSet<>();
    fields.get(field).values().forEach(all::addAll);
    return all;
  }

  private static Map<String, TreeMap<String, TreeSet<Long>>> fields(final JsonResourceSession session,
      final int revision) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      return fields(reader);
    }
  }

  private static long parent(final JsonNodeReadOnlyTrx reader, final long key) {
    assertTrue(reader.moveTo(key));
    return record(reader);
  }

  /** The order object that holds the current value. */
  private static long record(final JsonNodeReadOnlyTrx reader) {
    while (!reader.isObject()) {
      assertTrue(reader.moveToParent());
    }
    return reader.getNodeKey();
  }

  /** Field name to value to the keys of its value nodes; the orders themselves are "record". */
  private static Map<String, TreeMap<String, TreeSet<Long>>> fields(final JsonNodeReadOnlyTrx reader) {
    final Map<String, TreeMap<String, TreeSet<Long>>> fields = new TreeMap<>();
    for (final String field : List.of("record", "id", "customer", "status", "amount", "from", "to")) {
      fields.put(field, new TreeMap<>());
    }
    reader.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(reader);
    while (axis.hasNext()) {
      final long key = axis.nextLong();
      if (reader.isObject()) {
        fields.get("record").computeIfAbsent("", ignored -> new TreeSet<>()).add(key);
      } else if (reader.isNumberValue() || reader.isStringValue()) {
        final String value = reader.getValue();
        if (reader.getName() == null) {
          reader.moveToParent();
        }
        fields.get(reader.getName().getLocalName()).computeIfAbsent(value, ignored -> new TreeSet<>()).add(key);
        reader.moveTo(key);
      }
    }
    return fields;
  }
}
