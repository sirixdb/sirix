/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.AbstractAxis;
import io.sirix.axis.AncestorAxis;
import io.sirix.axis.ChildAxis;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.FollowingAxis;
import io.sirix.axis.FollowingSiblingAxis;
import io.sirix.axis.LevelOrderAxis;
import io.sirix.axis.PostOrderAxis;
import io.sirix.axis.PrecedingAxis;
import io.sirix.axis.PrecedingSiblingAxis;
import io.sirix.index.IndexType;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.service.json.shredder.JsonShredder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Path;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.LongPredicate;
import java.util.stream.LongStream;

/**
 * The timed leg of the counts in {@code docs/ROW_FORM_BUILD.md}: what a read, a step of an axis, the opening of a page, a query, a
 * commit and a load cost. The stores are those that {@code row-form-timing.sh} has made for the arm under
 * {@code -Dsirix.rowForm.dir}, each in the form that the writer of the arm chose.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class RowFormBenchmark {

  private static final int READS = 2_048;

  private static Path directory() {
    return Path.of(System.getProperty("sirix.rowForm.dir"));
  }

  /** The store of records with a cursor on its last revision. */
  @State(Scope.Benchmark)
  public static class Records {

    Database<JsonResourceSession> database;
    JsonResourceSession session;
    JsonNodeReadOnlyTrx cursor;

    @Setup(Level.Trial)
    public void open() {
      database = Databases.openJsonDatabase(directory().resolve("records"));
      session = database.beginResourceSession(RowFormStores.RESOURCE);
      cursor = session.beginNodeReadOnlyTrx();
    }

    @TearDown(Level.Trial)
    public void close() {
      cursor.close();
      session.close();
      database.close();
    }

    /** The nodes that are asked for, all of them in the order of their keys. */
    long[] keys(final LongPredicate wanted) {
      return LongStream.rangeClosed(1, cursor.getMaxNodeKey()).filter(key -> cursor.moveTo(key) && wanted.test(key)).toArray();
    }
  }

  /** What is read of a node, and the order in which the nodes are visited. */
  @State(Scope.Benchmark)
  public static class Reads {

    @Param({"MOVE", "LINKS", "NAME", "TEXT", "TIME", "NUMBER", "FIELDS", "COPY"})
    public String read;

    /** Anywhere in the store, 64 keys in a row, or a whole page from its first node to its last. */
    @Param({"RANDOM", "NEAR", "PAGE"})
    public String order;

    final long[] keys = new long[READS];

    @Setup(Level.Trial)
    public void choose(final Records records) {
      final JsonNodeReadOnlyTrx cursor = records.cursor;
      final long[] all = records.keys(switch (read) {
        case "NAME" -> _ -> cursor.getKind() == NodeKind.OBJECT_NAMED_STRING;
        case "TEXT" -> _ -> cursor.getKind() == NodeKind.OBJECT_NAMED_STRING && !cursor.getValue().startsWith("2024-");
        case "TIME" -> _ -> cursor.getKind() == NodeKind.OBJECT_NAMED_STRING && cursor.getValue().startsWith("2024-");
        case "NUMBER" -> _ -> cursor.getKind() == NodeKind.OBJECT_NAMED_NUMBER;
        case "FIELDS" -> _ -> cursor.getKind() == NodeKind.OBJECT;
        default -> _ -> true;
      });
      final long page = all[all.length / 2] / RowFormStores.PAGE * RowFormStores.PAGE;
      final long[] from = switch (order) {
        case "RANDOM" -> all;
        case "NEAR" -> LongStream.of(all).filter(key -> key >= page + 448 && key < page + 512).toArray();
        // Without the end of the page, whose neighbours are on the next one.
        case "PAGE" -> LongStream.of(all).filter(key -> key >= page && key < page + RowFormStores.PAGE - 64).toArray();
        default -> throw new IllegalArgumentException("unknown order " + order);
      };
      final SplittableRandom random = new SplittableRandom(20_261_230);
      for (int i = 0; i < READS; i++) {
        keys[i] = from[order.equals("PAGE")
            ? i % from.length
            : random.nextInt(from.length)];
      }
    }
  }

  /** Go to a node by its key and read it. */
  @Benchmark
  @OperationsPerInvocation(READS)
  public long read(final Records records, final Reads reads) {
    final JsonNodeReadOnlyTrx cursor = records.cursor;
    long sum = 0;
    switch (reads.read) {
      case "MOVE" -> {
        for (final long key : reads.keys) {
          sum += move(cursor, key);
        }
      }
      case "LINKS" -> {
        for (final long key : reads.keys) {
          sum += move(cursor, key) + cursor.getParentKey() + cursor.getFirstChildKey() + cursor.getLeftSiblingKey()
              + cursor.getRightSiblingKey() + cursor.getChildCount();
        }
      }
      case "NAME" -> {
        for (final long key : reads.keys) {
          sum += move(cursor, key) + cursor.getNameKey() + cursor.getPathNodeKey();
        }
      }
      case "TEXT", "TIME" -> {
        for (final long key : reads.keys) {
          sum += move(cursor, key) + cursor.getValue().length();
        }
      }
      case "NUMBER" -> {
        for (final long key : reads.keys) {
          sum += move(cursor, key) + cursor.getNumberValue().longValue();
        }
      }
      case "FIELDS" -> {
        for (final long key : reads.keys) {
          move(cursor, key);
          for (boolean found = cursor.moveToFirstChild(); found; found = cursor.moveToRightSibling()) {
            sum += cursor.getNodeKey();
          }
        }
      }
      case "COPY" -> {
        for (final long key : reads.keys) {
          final ImmutableNode node = cursor.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
          sum += node.getParentKey();
        }
      }
      default -> throw new IllegalArgumentException("unknown read " + reads.read);
    }
    return sum;
  }

  private static long move(final JsonNodeReadOnlyTrx cursor, final long key) {
    if (!cursor.moveTo(key)) {
      throw new IllegalStateException("no node " + key);
    }
    return cursor.getNodeKey();
  }

  /** An axis over the store, from the nodes that it starts at. */
  @State(Scope.Benchmark)
  public static class Walks {

    @Param({"CHILD", "DESCENDANT", "FOLLOWING", "PRECEDING", "FOLLOWING_SIBLING", "PRECEDING_SIBLING", "ANCESTOR", "POST_ORDER",
        "LEVEL_ORDER"})
    public String axis;

    long[] starts;

    @Setup(Level.Trial)
    public void choose(final Records records) {
      final JsonNodeReadOnlyTrx cursor = records.cursor;
      final long[] parents = records.keys(_ -> cursor.hasFirstChild());
      starts = switch (axis) {
        case "CHILD" -> parents;
        case "FOLLOWING", "FOLLOWING_SIBLING" -> children(cursor, parents, true);
        case "PRECEDING", "PRECEDING_SIBLING" -> children(cursor, parents, false);
        case "ANCESTOR" -> records.keys(_ -> true);
        default -> new long[] {0};
      };
      if (axis.equals("FOLLOWING")) {
        starts = new long[] {starts[1]};
      } else if (axis.equals("PRECEDING")) {
        starts = new long[] {starts[starts.length - 1]};
      }
    }

    private static long[] children(final JsonNodeReadOnlyTrx cursor, final long[] parents, final boolean first) {
      return LongStream.of(parents).map(parent -> {
        move(cursor, parent);
        return first
            ? cursor.getFirstChildKey()
            : cursor.getLastChildKey();
      }).toArray();
    }

    AbstractAxis from(final JsonNodeReadOnlyTrx cursor) {
      return switch (axis) {
        case "CHILD" -> new ChildAxis(cursor);
        case "DESCENDANT" -> new DescendantAxis(cursor);
        case "FOLLOWING" -> new FollowingAxis(cursor);
        case "PRECEDING" -> new PrecedingAxis(cursor);
        case "FOLLOWING_SIBLING" -> new FollowingSiblingAxis(cursor);
        case "PRECEDING_SIBLING" -> new PrecedingSiblingAxis(cursor);
        case "ANCESTOR" -> new AncestorAxis(cursor);
        case "POST_ORDER" -> new PostOrderAxis(cursor);
        case "LEVEL_ORDER" -> LevelOrderAxis.newBuilder(cursor).build();
        default -> throw new IllegalArgumentException("unknown axis " + axis);
      };
    }
  }

  /** Go along an axis over the whole store. Both arms visit the same nodes. */
  @Benchmark
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public long walk(final Records records, final Walks walks) {
    final JsonNodeReadOnlyTrx cursor = records.cursor;
    long sum = 0;
    for (final long start : walks.starts) {
      move(cursor, start);
      final AbstractAxis axis = walks.from(cursor);
      while (axis.hasNext()) {
        sum += axis.nextLong();
      }
    }
    return sum;
  }

  /** Read one node of each page with no page cached in the process. */
  @Benchmark
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public long open(final Records records) {
    Databases.clearGlobalCaches();
    long sum = 0;
    try (JsonNodeReadOnlyTrx cursor = records.session.beginNodeReadOnlyTrx()) {
      for (long key = 100; key <= cursor.getMaxNodeKey(); key += RowFormStores.PAGE) {
        sum += move(cursor, key);
      }
    }
    return sum;
  }

  /** A query over a store of the arm. */
  @State(Scope.Benchmark)
  public static class Queries {

    /** The workload and the number of the query, such as {@code CLICKBENCH-7}. */
    @Param({"CLICKBENCH-0"})
    public String query;

    @Param({"true", "false"})
    public boolean cached;

    private BasicJsonDBStore store;
    private SirixQueryContext context;
    private String text;

    @Setup(Level.Trial)
    public void open() {
      final int dash = query.indexOf('-');
      final String workload = query.substring(0, dash);
      text = RowFormStores.queries(workload).get(Integer.parseInt(query.substring(dash + 1)));
      if (text == null) {
        throw new IllegalArgumentException("no query " + query);
      }
      store = BasicJsonDBStore.newBuilder().location(directory().resolve(workload)).build();
      context = SirixQueryContext.createWithJsonStore(store);
    }

    @TearDown(Level.Trial)
    public void close() {
      context.close();
      store.close();
    }
  }

  /** Run a query, with the pages of the run before or with empty caches of the process. */
  @Benchmark
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  public String query(final Queries queries) throws IOException {
    if (!queries.cached) {
      ProjectionIndexCatalog.clearCache();
      Databases.clearGlobalCaches();
    }
    return RowFormStores.answer(queries.store, queries.context, queries.text);
  }

  /** A copy of the store of records that this process changes. The driver makes it before each process. */
  @State(Scope.Benchmark)
  public static class Changes {

    /** One record of the store, or one on every page. */
    @Param({"ONE", "PAGES"})
    public String changes;

    private Database<JsonResourceSession> database;
    private JsonResourceSession session;
    private JsonNodeTrx writer;
    private long[] keys;
    private int next;

    @Setup(Level.Trial)
    public void open() {
      database = Databases.openJsonDatabase(directory().resolve("changed"));
      session = database.beginResourceSession(RowFormStores.RESOURCE);
      writer = session.beginNodeTrx();
      keys = RowFormStores.aNumberOfEachPage(writer);
    }

    @TearDown(Level.Trial)
    public void close() {
      writer.close();
      session.close();
      database.close();
    }
  }

  /** Change one number, or one on each page, and commit. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  @Warmup(iterations = 100)
  @Measurement(iterations = 200)
  public long commit(final Changes changes) {
    final JsonNodeTrx writer = changes.writer;
    final int number = changes.next++;
    if (changes.changes.equals("ONE")) {
      change(writer, changes.keys[number % changes.keys.length], number);
    } else {
      for (final long key : changes.keys) {
        change(writer, key, number);
      }
    }
    writer.commit();
    return writer.getRevisionNumber();
  }

  private static void change(final JsonNodeTrx writer, final long key, final int number) {
    move(writer, key);
    writer.setNumberValue(number);
  }

  /** A database that gets a new resource for each load. */
  @State(Scope.Benchmark)
  public static class Loads {

    @Param({"10000"})
    public int records;

    /** One shape and texts that repeat, one shape and texts that all differ, or no shared shape. */
    @Param({"RECORDS", "CONTRACTS", "OWN_FIELDS"})
    public String data;

    private String document;
    private Database<JsonResourceSession> database;
    private int next;

    @Setup(Level.Trial)
    public void create() {
      document = switch (data) {
        case "RECORDS" -> RowFormStores.document(records);
        case "CONTRACTS" -> RowFormStores.contracts(records);
        case "OWN_FIELDS" -> RowFormStores.fieldsOfTheirOwn(records);
        default -> throw new IllegalArgumentException("no data named " + data);
      };
      database = Databases.openJsonDatabase(directory().resolve("changed"));
    }

    @TearDown(Level.Trial)
    public void close() {
      database.close();
    }

    @Setup(Level.Invocation)
    public void createResource() {
      RowFormStores.create(database, "load-" + ++next);
    }

    @TearDown(Level.Invocation)
    public void removeResource() {
      database.removeResource("load-" + next);
    }
  }

  /** Load a document into an empty resource and commit it. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @OutputTimeUnit(TimeUnit.MICROSECONDS)
  @Warmup(iterations = 20)
  @Measurement(iterations = 20)
  public long load(final Loads loads) {
    try (JsonResourceSession session = loads.database.beginResourceSession("load-" + loads.next);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(loads.document), JsonNodeTrx.Commit.NO);
      writer.commit();
      return writer.getMaxNodeKey();
    }
  }
}
