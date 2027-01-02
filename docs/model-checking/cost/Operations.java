package cost;

import com.sun.management.ThreadMXBean;
import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Axis;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.AncestorAxis;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.FollowingAxis;
import io.sirix.axis.FollowingSiblingAxis;
import io.sirix.axis.LevelOrderAxis;
import io.sirix.axis.PostOrderAxis;
import io.sirix.axis.PrecedingAxis;
import io.sirix.axis.PrecedingSiblingAxis;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.index.aggregate.TemporalAggregateDomain;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** Runs the operations whose cost must not grow and prints the smallest counts of several runs. */
public final class Operations {

  private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

  private static final int RECORDS = 4_000;

  private static final int STEPS = 1_000;

  private static final int GROUPS = 16;

  private static final int CHANGED = 200;

  private interface Operation {
    void run() throws Exception;
  }

  private Operations() {}

  public static void main(final String[] arguments) throws Throwable {
    System.out.println("operation\t" + String.join("\t", Counter.NAMES) + "\tbytes allocated by the thread");
    for (final StorageType storage : new StorageType[] {StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED}) {
      final Path store = Files.createTempDirectory(Path.of(arguments[0]), "cost").resolve("db");
      Databases.createJsonDatabase(new DatabaseConfiguration(store));
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store)) {
        database.createResource(ResourceConfiguration.newBuilder("r")
                                                     .storageType(storage)
                                                     .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                     .buildPathSummary(true)
                                                     .build());
        try (final JsonResourceSession session = database.beginResourceSession("r")) {
          commits(storage, session);
          flushes(storage, session);
          reads(storage, session);
        }
        derived(storage, database);
        named(storage, database, HashType.NONE);
        named(storage, database, HashType.ROLLING);
        axes(storage, database);
        firstCommits(storage, database, 100, 3, 4);
        firstCommits(storage, database, 1_000, 1, 1);
      }
      for (final HashType hashes : HashType.values()) {
        xml(storage, hashes, Files.createTempDirectory(Path.of(arguments[0]), "cost").resolve("xml"));
      }
    }
    places();
    // Threads of the pools must not keep the process.
    System.exit(0);
  }

  private static void commits(final StorageType storage, final JsonResourceSession session) throws Exception {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0 ? "" : ",").append("{\"id\":").append(i).append(",\"n\":\"v").append(i % 97).append("\"}");
    }
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      writer.commit();
      count(storage + " 1000 ordinary inserts", 20, 10, () -> {
        for (int i = 0; i < STEPS; i++) {
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.insertObjectAsFirstChild();
        }
      });
      writer.rollback();
      for (final int records : new int[] {1, 200, 20_000}) {
        count(storage + " commit of " + records + " records", records > 1_000 ? 4 : 12, records > 1_000 ? 4 : 8, () -> {
          for (int i = 0; i < records; i++) {
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.insertObjectAsFirstChild();
          }
          writer.commit();
        });
      }
    }
  }

  private static void recordsWithMembers(final JsonNodeTrx writer, final int records) {
    for (int i = 0; i < records; i++) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertObjectAsFirstChild();
      writer.insertObjectRecordAsFirstChild("id", new NumberValue(i));
      writer.moveToParent();
      writer.insertObjectRecordAsLastChild("n", new StringValue("v" + i % 97));
    }
  }

  private static String with(final HashType hashes) {
    return hashes == HashType.NONE
        ? ""
        : ", with hashes";
  }

  private static JsonResourceSession smallArray(final StorageType storage, final Database<JsonResourceSession> database,
      final String name, final HashType hashes) {
    database.createResource(ResourceConfiguration.newBuilder(name)
                                                 .storageType(storage)
                                                 .buildPathSummary(true)
                                                 .hashType(hashes)
                                                 .build());
    final JsonResourceSession session = database.beginResourceSession(name);
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"id\":0,\"n\":\"v\",\"o\":{\"m\":1}}]"),
          JsonNodeTrx.Commit.NO);
      writer.commit();
    }
    return session;
  }

  /** Writes of members, whose names their hashes cover, and reads of these hashes. */
  private static void named(final StorageType storage, final Database<JsonResourceSession> database,
      final HashType hashes) throws Exception {
    try (final JsonResourceSession session = smallArray(storage, database, "n" + hashes, hashes)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        count(storage + " 1000 inserts of an object with two members" + with(hashes), 10, 8,
            () -> recordsWithMembers(writer, STEPS));
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        final String[] names = {"ident", "id"};
        count(storage + " 1000 renames of a member" + with(hashes), 10, 8, () -> {
          for (int i = 0; i < STEPS; i++) {
            writer.setObjectKeyName(names[i % 2]);
          }
        });
        count(storage + " 1000 changes of a number" + with(hashes), 10, 8, () -> {
          for (int i = 0; i < STEPS; i++) {
            writer.setNumberValue(i);
          }
        });
        writer.commit();
        for (final int records : new int[] {1, 200}) {
          count(storage + " commit of " + records + " objects with two members" + with(hashes), 12, 8, () -> {
            recordsWithMembers(writer, records);
            writer.commit();
          });
        }
      }
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        final long[] sum = {0};
        count(storage + " scan that asks each node for its hash" + with(hashes), 10, 5, () -> {
          reader.moveToDocumentRoot();
          for (final DescendantAxis axis = new DescendantAxis(reader); axis.hasNext();) {
            axis.nextLong();
            sum[0] += reader.getHash();
          }
        });
      }
    }
  }

  /** Each axis over an array of 4,000 objects with two members, from a record in its middle. */
  private static void axes(final StorageType storage, final Database<JsonResourceSession> database) throws Exception {
    try (final JsonResourceSession session = smallArray(storage, database, "a", HashType.NONE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        recordsWithMembers(writer, RECORDS);
        writer.commit();
      }
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        final long array = reader.getNodeKey();
        reader.moveToFirstChild();
        for (int i = 0; i < RECORDS / 2; i++) {
          reader.moveToRightSibling();
        }
        final long middle = reader.getNodeKey();
        reader.moveToFirstChild();
        final long member = reader.getNodeKey();
        axis(storage, "child", reader, array, 1, () -> new ChildAxis(reader));
        axis(storage, "descendant", reader, array, 1, () -> new DescendantAxis(reader));
        axis(storage, "post-order", reader, array, 1, () -> new PostOrderAxis(reader));
        axis(storage, "level-order", reader, array, 1, () -> LevelOrderAxis.newBuilder(reader).build());
        axis(storage, "following", reader, middle, 1, () -> new FollowingAxis(reader));
        axis(storage, "preceding", reader, middle, 1, () -> new PrecedingAxis(reader));
        axis(storage, "following-sibling", reader, middle, 1, () -> new FollowingSiblingAxis(reader));
        axis(storage, "preceding-sibling", reader, middle, 1, () -> new PrecedingSiblingAxis(reader));
        axis(storage, "ancestor, 1000 times,", reader, member, STEPS, () -> new AncestorAxis(reader));
      }
    }
  }

  private static void axis(final StorageType storage, final String name, final JsonNodeReadOnlyTrx reader,
      final long start, final int times, final Supplier<Axis> axes) throws Exception {
    count(storage + " axis " + name, 10, 5, () -> {
      for (int i = 0; i < times; i++) {
        reader.moveTo(start);
        for (final Axis axis = axes.get(); axis.hasNext();) {
          axis.nextLong();
        }
      }
    });
  }

  /** The commits that a new resource begins with, one object in each. */
  private static void firstCommits(final StorageType storage, final Database<JsonResourceSession> database,
      final int commits, final int warmUps, final int runs) throws Exception {
    final int[] resource = {0};
    final JsonResourceSession[] open = {null};
    count(storage + " first " + commits + " commits of a resource, one object each", warmUps, runs, () -> {
      if (open[0] != null) {
        open[0].close();
      }
      open[0] = smallArray(storage, database, "first" + commits + "-" + resource[0]++, HashType.NONE);
    }, () -> {
      try (final JsonNodeTrx writer = open[0].beginNodeTrx()) {
        for (int i = 0; i < commits; i++) {
          recordsWithMembers(writer, 1);
          writer.commit();
        }
      }
    });
    open[0].close();
  }

  private static void elements(final XmlNodeTrx writer, final int elements) {
    for (int i = 0; i < elements; i++) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.insertElementAsFirstChild(new QNm("r"));
      writer.insertAttribute(new QNm("id"), "v" + i % 97);
      writer.moveToParent();
      writer.insertTextAsFirstChild("text");
    }
  }

  private static void xml(final StorageType storage, final HashType hashes, final Path store) throws Exception {
    Databases.createXmlDatabase(new DatabaseConfiguration(store));
    try (final Database<XmlResourceSession> database = Databases.openXmlDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder("x")
                                                   .storageType(storage)
                                                   .buildPathSummary(true)
                                                   .hashType(hashes)
                                                   .build());
      try (final XmlResourceSession session = database.beginResourceSession("x");
          final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertElementAsFirstChild(new QNm("rs"));
        elements(writer, RECORDS);
        writer.commit();
        count(storage + " XML: 1000 inserts of an element with attribute and text" + with(hashes), 10, 8,
            () -> elements(writer, STEPS));
        final String[] names = {"s", "r"};
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.moveToFirstChild();
        count(storage + " XML: 1000 renames of an element" + with(hashes), 10, 8, () -> {
          for (int i = 0; i < STEPS; i++) {
            writer.setName(new QNm(names[i % 2]));
          }
        });
        writer.commit();
        for (final int records : new int[] {1, 200}) {
          final String name =
              storage + " XML: commit of " + records + " elements with attribute and text" + with(hashes);
          count(name, 12, 8, () -> {
            elements(writer, records);
            writer.commit();
          });
        }
      }
    }
  }

  /** A commit whose pages the background wrote before, by a writer that never waits for a place in the queue. */
  private static void flushes(final StorageType storage, final JsonResourceSession session) throws Exception {
    for (final int flushes : new int[] {1, 5}) {
      try (final JsonNodeTrx writer = session.beginNodeTrx(1_000, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)) {
        count(storage + " commit of 1000 records with background flushes, times " + flushes, 8, 12, () -> {
          for (int i = 0; i < flushes * 1_000; i++) {
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.insertObjectAsFirstChild();
          }
          writer.commit();
        });
      }
    }
  }

  /** What a flush does to take a place in the queue and give it back, if there is one. */
  private static void places() throws Throwable {
    final Class<?> writer = Class.forName("io.sirix.access.trx.page.NodeStorageEngineWriter");
    final Class<?> type = Class.forName(writer.getName() + "$SnapshotAppendExecutor");
    final MethodHandles.Lookup lookup = MethodHandles.privateLookupIn(writer, MethodHandles.lookup());
    final Object executor = lookup.findStatic(writer, "createSnapshotAppendExecutor",
        MethodType.methodType(type, int.class, int.class)).invoke(1, 1);
    final MethodHandle take = lookup.findVirtual(type, "acquireAdmissionUntilProgressStalls",
        MethodType.methodType(boolean.class, long.class)).bindTo(executor);
    final MethodHandle giveBack = lookup.findVirtual(type, "releaseUnassignedAdmission",
        MethodType.methodType(void.class)).bindTo(executor);
    final long stallTime = TimeUnit.MINUTES.toNanos(2);
    count("1000 times take a free place in the queue of the flushes", 20, 10, () -> {
      try {
        for (int i = 0; i < STEPS; i++) {
          if (!(boolean) take.invokeExact(stallTime)) {
            throw new IllegalStateException("no place");
          }
          giveBack.invokeExact();
        }
      } catch (final Throwable failure) {
        throw new IllegalStateException(failure);
      }
    });
  }

  /** Commits to a resource with a temporal aggregate, their maintenance, and reads that the aggregate answers. */
  private static void derived(final StorageType storage, final Database<JsonResourceSession> database)
      throws Exception {
    database.createResource(ResourceConfiguration.newBuilder("d")
                                                 .storageType(storage)
                                                 .validTimePaths("lo", "hi")
                                                 .storeDiffs(false)
                                                 .build());
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0 ? "" : ",")
          .append("{\"g\":").append(i % GROUPS).append(",\"n\":").append(i)
          .append(",\"lo\":\"2024-01-01T00:00:00Z\",\"hi\":\"2025-01-01T00:00:00Z\"}");
    }
    try (final JsonResourceSession session = database.beginResourceSession("d");
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      final IndexDef projection = IndexDefs.createProjectionIdxDef(path(""),
          List.of(path("/g"), path("/n"), path("/lo"), path("/hi")), List.of(Type.LON, Type.LON, Type.STR, Type.STR), 0,
          IndexDef.DbType.JSON);
      session.getWtxIndexController(writer.getRevisionNumber()).createIndexes(Set.of(projection), writer);
      TemporalAggregateDeclarations.declare(session.getWtxIndexController(writer.getRevisionNumber()), writer, "/[]",
          List.of("g"), List.of("sum(n)", "min(n)", "max(n)"));
      writer.commit();
      final DerivedIndexMaintainer.Resource maintained = ((AbstractResourceSession<?, ?>) session).getDerivedResource();
      final long[] numbers = new long[CHANGED];
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      for (int i = 0; i < CHANGED; i++) {
        final long record = writer.getNodeKey();
        writer.moveToFirstChild();
        writer.moveToRightSibling();
        writer.moveToFirstChild();
        numbers[i] = writer.getNodeKey();
        writer.moveTo(record);
        writer.moveToRightSibling();
      }
      final long[] value = {RECORDS};
      final Operation commit = () -> {
        for (final long number : numbers) {
          writer.moveTo(number);
          writer.setNumberValue(value[0]++);
        }
        writer.commit();
      };
      maintained.awaitRevision(1, Duration.ofMinutes(1));
      maintained.pause();
      maintained.drain();
      count(storage + " commit of 200 changes, maintainer paused", 6, 8, maintained::drain, commit);
      maintained.drain();
      count(storage + " maintenance of that commit", 6, 8, () -> {
        maintained.drain();
        commit.run();
      }, maintained::maintainNextBatch);
      maintained.drain();
      maintained.resume();
      count(storage + " commit of 200 changes and its maintenance", 6, 8, () -> {
        commit.run();
        if (!maintained.awaitRevision(session.getMostRecentRevisionNumber(), Duration.ofMinutes(1))) {
          throw new IllegalStateException("not maintained", maintained.failure());
        }
      });
      maintained.pause();
      maintained.drain();
      final int revision = session.getMostRecentRevisionNumber();
      count(storage + " read through the aggregate", 50, 20, () -> aggregate(session, revision));
      count(storage + " read through the aggregate, cold caches", 3, 8, Operations::clearCaches,
          () -> aggregate(session, revision));
      maintained.resume();
    }
  }

  private static io.brackit.query.util.path.Path<io.brackit.query.atomic.QNm> path(final String field) {
    return io.brackit.query.util.path.Path.parse("/[]" + field, PathParser.Type.JSON);
  }

  private static void aggregate(final JsonResourceSession session, final int revision) {
    try (final StorageEngineReader source = session.beginStorageEngineReader(revision)) {
      final IndexDef definition =
          session.getRtxIndexController(revision).getIndexes().getIndexDef(0, IndexType.TEMPORAL_AGGREGATE);
      final TemporalAggregateDomain domain = new TemporalAggregateDomain();
      final TemporalAggregateParts parts =
          new TemporalAggregateParts(definition.getTemporalAggregateSpec(), domain.height());
      final long[] rows = {0};
      try (final TemporalAggregateStorage.Reader storage =
          new TemporalAggregateStorage.Reader(source.getDerivedIndexReader(), 0)) {
        storage.groups(GROUPS, (_, group) -> rows[0] += parts.point(storage.parts(), group.parts(),
            domain.point(Instant.parse("2024-06-01T00:00:00Z"))).count());
      }
      if (rows[0] != RECORDS) {
        throw new IllegalStateException(rows[0] + " rows");
      }
    }
  }

  private static void reads(final StorageType storage, final JsonResourceSession session) throws Exception {
    final int revision = session.getMostRecentRevisionNumber();
    count(storage + " open and close a storage reader", 50, 20,
        () -> session.beginStorageEngineReader(revision).close());
    count(storage + " open and close a node reader", 50, 20, () -> session.beginNodeReadOnlyTrx(revision).close());
    count(storage + " open a node reader, cold caches", 3, 5, () -> {
      clearCaches();
      session.beginNodeReadOnlyTrx(revision).close();
    });
    try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
      final Random random = new Random(1);
      final long[] keys = new long[STEPS];
      Arrays.setAll(keys, _ -> 1 + (long) (random.nextDouble() * reader.getMaxNodeKey()));
      count(storage + " 1000 point reads", 20, 10, () -> {
        for (final long key : keys) {
          reader.moveTo(key);
        }
      });
      count(storage + " scan of all nodes", 10, 5, () -> scan(reader));
      count(storage + " 1000 steps to the right sibling", 20, 10, () -> {
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        reader.moveToFirstChild();
        for (int i = 0; i < STEPS; i++) {
          reader.moveToRightSibling();
        }
      });
    }
    count(storage + " scan of all nodes, cold caches", 2, 3, () -> {
      clearCaches();
      try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        scan(reader);
      }
    });
  }

  private static void scan(final JsonNodeReadOnlyTrx reader) {
    reader.moveToDocumentRoot();
    final DescendantAxis axis = new DescendantAxis(reader);
    while (axis.hasNext()) {
      axis.nextLong();
    }
  }

  private static void clearCaches() {
    final boolean counted = Counter.on;
    Counter.on = false;
    Databases.clearGlobalCaches();
    Counter.on = counted;
  }

  private static void count(final String name, final int warmUps, final int runs, final Operation operation)
      throws Exception {
    count(name, warmUps, runs, () -> {
    }, operation);
  }

  private static void count(final String name, final int warmUps, final int runs, final Operation preparation,
      final Operation operation) throws Exception {
    for (int i = 0; i < warmUps; i++) {
      preparation.run();
      operation.run();
    }
    Counter.countLoaded();
    final int kinds = Counter.NAMES.length;
    final long[] least = new long[kinds + 1];
    Arrays.fill(least, Long.MAX_VALUE);
    for (int run = 0; run < runs; run++) {
      preparation.run();
      for (int kind = 0; kind < kinds; kind++) {
        Counter.COUNTS.set(kind, 0);
      }
      final long before = THREADS.getCurrentThreadAllocatedBytes();
      Counter.on = true;
      operation.run();
      Counter.on = false;
      least[kinds] = Math.min(least[kinds], THREADS.getCurrentThreadAllocatedBytes() - before);
      for (int kind = 0; kind < kinds; kind++) {
        least[kind] = Math.min(least[kind], Counter.COUNTS.get(kind));
      }
    }
    final StringBuilder line = new StringBuilder(name);
    for (final long value : least) {
      line.append('\t').append(value);
    }
    System.out.println(line);
  }
}
