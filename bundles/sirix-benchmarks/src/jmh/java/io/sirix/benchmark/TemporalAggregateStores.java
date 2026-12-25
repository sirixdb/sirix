package io.sirix.benchmark;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.Path;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.TemporalAggregateDeclarations;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;

/**
 * Stores of records whose valid times are real times of day, with two temporal aggregate trees: one
 * of sums and counts only, one that also keeps extrema. Every shape and every change follows from a
 * fixed seed, so two builds of the code get the same content.
 */
final class TemporalAggregateStores {
  static final String RESOURCE = "records";
  static final long FIRST_SECOND = Instant.parse("2019-01-01T00:00:00Z").getEpochSecond();
  static final long LAST_SECOND = Instant.parse("2027-01-01T00:00:00Z").getEpochSecond();
  private static final String[] REGIONS = {"north", "south", "east", "west", "centre", "overseas"};

  /**
   * One store.
   *
   * @param rows records of the first commit
   * @param shops groups of the tree with extrema
   * @param sumsByShop whether the tree of sums has these groups too, instead of six regions
   * @param commits commits after the first one, each published on its own
   * @param changes records that each of these commits replaces
   */
  record Shape(int rows, int shops, boolean sumsByShop, int commits, int changes) {
  }

  private TemporalAggregateStores() {}

  static Shape shape(final String name) {
    return switch (name) {
      // The store of the byte counts in docs/TEMPORAL_AGGREGATE_BYTES.md.
      case "day" -> new Shape(20_000, 200, false, 30, 200);
      // Two or three rows per group: the smallest parts, whose descriptors outweigh their content.
      case "single" -> new Shape(4_000, 2_000, true, 0, 0);
      // Many small deltas beside each checkpoint: a point read opens all of them.
      case "deltas" -> new Shape(6_000, 20, false, 90, 12);
      default -> throw new IllegalArgumentException("Unknown store " + name);
    };
  }

  static void build(final java.nio.file.Path directory, final Shape shape) {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory)) {
      final Writer writer = Writer.load(database, shape, records(shape));
      try (writer) {
        for (int commit = 0; commit < shape.commits(); commit++) {
          writer.change(shape.changes());
          writer.commit();
          writer.publish();
        }
      }
    }
  }

  /** The records of the first commit as one JSON array. */
  static String records(final Shape shape) {
    final SplittableRandom random = new SplittableRandom(20261224L);
    final StringBuilder json = new StringBuilder(shape.rows() * 130).append('[');
    for (int row = 0; row < shape.rows(); row++) {
      if (row != 0) {
        json.append(',');
      }
      append(json, random, shape.shops());
    }
    return json.append(']').toString();
  }

  private static void append(final StringBuilder json, final SplittableRandom random, final int shops) {
    final long from = random.nextLong(FIRST_SECOND, LAST_SECOND);
    final long to = from + 1 + random.nextLong(400L * 86_400);
    json.append("{\"region\":\"")
        .append(REGIONS[random.nextInt(REGIONS.length)])
        .append("\",\"shop\":")
        .append(random.nextInt(shops))
        .append(",\"cents\":")
        .append(100 + random.nextInt(500_000))
        .append(",\"lo\":\"")
        .append(Instant.ofEpochSecond(from))
        .append("\",\"hi\":\"")
        .append(Instant.ofEpochSecond(to))
        .append("\"}");
  }

  /** The only writer of one store. Aggregates are published by {@link #publish()} alone. */
  static final class Writer implements AutoCloseable {
    private final JsonResourceSession session;
    private final JsonNodeTrx transaction;
    private final DerivedIndexMaintainer.Resource derived;
    private final SplittableRandom random = new SplittableRandom(7);
    private final LongArrayList records = new LongArrayList();
    private final StringBuilder json = new StringBuilder(160);
    private final int shops;
    private final long array;

    private Writer(final JsonResourceSession session, final JsonNodeTrx transaction, final int shops) {
      this.session = session;
      this.transaction = transaction;
      this.shops = shops;
      derived = Objects.requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
      derived.pause();
      transaction.moveToDocumentRoot();
      transaction.moveToFirstChild();
      array = transaction.getNodeKey();
      if (transaction.moveToFirstChild()) {
        do {
          records.add(transaction.getNodeKey());
        } while (transaction.moveToRightSibling());
      }
    }

    /**
     * Loads the records in one commit, with the projection and both trees declared, and publishes it.
     */
    static Writer load(final Database<JsonResourceSession> database, final Shape shape, final String records) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .validTimePaths("lo", "hi")
                                                   .storeDiffs(false)
                                                   .buildPathSummary(true)
                                                   .build());
      final JsonResourceSession session = database.beginResourceSession(RESOURCE);
      final JsonNodeTrx transaction = session.beginNodeTrx();
      transaction.insertSubtreeAsFirstChild(JsonShredder.createStringReader(records), JsonNodeTrx.Commit.NO);
      declare(session, transaction, shape.sumsByShop()
          ? "shop"
          : "region");
      final Writer writer = new Writer(session, transaction, shape.shops());
      writer.commit();
      writer.publish();
      return writer;
    }

    static Writer open(final Database<JsonResourceSession> database, final Shape shape) {
      final JsonResourceSession session = database.beginResourceSession(RESOURCE);
      return new Writer(session, session.beginNodeTrx(), shape.shops());
    }

    private static void declare(final JsonResourceSession session, final JsonNodeTrx transaction,
        final String sumGroup) {
      final IndexDef projection = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
          List.of(field("region"), field("shop"), field("cents"), field("lo"), field("hi")),
          List.of(Type.STR, Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
      final JsonIndexController controller = session.getWtxIndexController(transaction.getRevisionNumber());
      controller.createIndexes(Set.of(projection), transaction);
      TemporalAggregateDeclarations.declare(controller, transaction, "/[]", List.of(sumGroup), List.of("sum(cents)"));
      TemporalAggregateDeclarations.declare(controller, transaction, "/[]", List.of("shop"),
          List.of("sum(cents)", "min(cents)", "max(cents)"));
    }

    private static Path<QNm> field(final String name) {
      return Path.parse("/[]/" + name, PathParser.Type.JSON);
    }

    /** Replaces records, but every eighth one of a commit is only removed. */
    void change(final int changes) {
      for (int change = 0; change < changes; change++) {
        final int victim = random.nextInt(records.size());
        transaction.moveTo(records.getLong(victim));
        transaction.remove();
        final long last = records.removeLong(records.size() - 1);
        if (victim < records.size()) {
          records.set(victim, last);
        }
        if (change % 8 != 7) {
          json.setLength(0);
          append(json, random, shops);
          transaction.moveTo(array);
          transaction.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()),
              JsonNodeTrx.Commit.NO);
          transaction.moveTo(array);
          transaction.moveToFirstChild();
          records.add(transaction.getNodeKey());
        }
      }
    }

    void commit() {
      transaction.commit();
    }

    /** Brings the aggregates up to the last commit, on this thread. */
    void publish() {
      derived.drain();
      if (derived.failure() != null || derived.lag() != 0) {
        throw new IllegalStateException("Aggregates are not up to date", derived.failure());
      }
    }

    /**
     * Where the last revision of the records or of their aggregates ends in its file. The length of the
     * file says less, because it grows by large steps.
     */
    long end(final boolean aggregates) {
      try (StorageEngineReader reader = aggregates
          ? derived.openSummaryReader()
          : session.beginStorageEngineReader()) {
        return reader.getReader().getRevisionFileData(reader.getRevisionNumber()).offset();
      }
    }

    @Override
    public void close() {
      transaction.close();
      derived.resume();
      session.close();
    }
  }
}
