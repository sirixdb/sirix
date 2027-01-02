package io.sirix.index.aggregate;

import com.sun.management.ThreadMXBean;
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
import io.sirix.service.json.shredder.JsonShredder;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.SplittableRandom;

/**
 * Builds a JSON store whose valid times are real times of day, and counts the work of aggregate
 * point reads over any store: chunks read, bytes allocated and a hash of every answer. Two builds
 * of the code over the same content must print the same hash. Nothing is timed.
 *
 * <p>
 * Usage: {@code TemporalAggregateProbeMain build <database directory> <rows> <commits>
 * <changes per commit>} or
 * {@code TemporalAggregateProbeMain probe <database directory> <resource> <points per group>
 * <first instant> <last instant>}. Chunk counts need {@code -Dsirix.hot.mergeDiag=true}.
 */
public final class TemporalAggregateProbeMain {
  private static final long EPOCH = Instant.parse("2019-01-01T00:00:00Z").getEpochSecond();
  private static final long SPAN = Instant.parse("2027-01-01T00:00:00Z").getEpochSecond() - EPOCH;
  private static final String[] REGIONS = {"north", "south", "east", "west", "centre", "overseas"};

  private TemporalAggregateProbeMain() {}

  public static void main(final String[] args) {
    if (args[0].equals("build")) {
      build(new File(args[1]), Integer.parseInt(args[2]), Integer.parseInt(args[3]), Integer.parseInt(args[4]));
    } else if (args[0].equals("probe")) {
      probe(new File(args[1]), args[2], Integer.parseInt(args[3]), Instant.parse(args[4]).getEpochSecond(),
          Instant.parse(args[5]).getEpochSecond());
    } else {
      throw new IllegalArgumentException("Expected build or probe");
    }
  }

  private static void build(final File directory, final int rows, final int commits, final int changes) {
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.toPath()));
    final SplittableRandom random = new SplittableRandom(20261224L);
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.toPath())) {
      database.createResource(ResourceConfiguration.newBuilder("records")
                                                   .validTimePaths("lo", "hi")
                                                   .storeDiffs(false)
                                                   .buildPathSummary(true)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession("records");
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final StringBuilder json = new StringBuilder(rows * 130).append('[');
        for (int row = 0; row < rows; row++) {
          json.append(row == 0
              ? ""
              : ",").append(record(random));
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        declare(session, writer);
        final DerivedIndexMaintainer.Resource resource =
            Objects.requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
        resource.pause();
        writer.commit();
        resource.drain();
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        final long array = writer.getNodeKey();
        final List<Long> records = new ArrayList<>(rows);
        writer.moveToFirstChild();
        do {
          records.add(writer.getNodeKey());
        } while (writer.moveToRightSibling());
        for (int commit = 0; commit < commits; commit++) {
          for (int change = 0; change < changes; change++) {
            final int victim = random.nextInt(records.size());
            writer.moveTo(records.get(victim));
            writer.remove();
            records.set(victim, records.getLast());
            records.removeLast();
            if (change % 8 != 7) {
              writer.moveTo(array);
              writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(record(random)), JsonNodeTrx.Commit.NO);
              writer.moveTo(array);
              writer.moveToFirstChild();
              records.add(writer.getNodeKey());
            }
          }
          writer.commit();
          resource.drain();
        }
        resource.resume();
      }
    }
  }

  private static String record(final SplittableRandom random) {
    final long from = EPOCH + random.nextLong(SPAN);
    final long length = 1 + random.nextLong(400L * 86_400);
    return "{\"region\":\"" + REGIONS[random.nextInt(REGIONS.length)] + "\",\"shop\":" + random.nextInt(200)
        + ",\"cents\":" + (100 + random.nextInt(500_000)) + ",\"lo\":\"" + Instant.ofEpochSecond(from) + "\",\"hi\":\""
        + Instant.ofEpochSecond(from + length) + "\"}";
  }

  private static void declare(final JsonResourceSession session, final JsonNodeTrx writer) {
    final IndexDef projection = IndexDefs.createProjectionIdxDef(Path.parse("/[]", PathParser.Type.JSON),
        List.of(field("region"), field("shop"), field("cents"), field("lo"), field("hi")),
        List.of(Type.STR, Type.LON, Type.LON, Type.STR, Type.STR), 0, IndexDef.DbType.JSON);
    final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
    controller.createIndexes(Set.of(projection), writer);
    TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("region"), List.of("sum(cents)"));
    TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("shop"),
        List.of("sum(cents)", "min(cents)", "max(cents)"));
  }

  private static Path<QNm> field(final String name) {
    return Path.parse("/[]/" + name, PathParser.Type.JSON);
  }

  private static void probe(final File directory, final String resource, final int pointsPerGroup, final long first,
      final long last) {
    final TemporalAggregateDomain domain = new TemporalAggregateDomain();
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory.toPath());
        JsonResourceSession session = database.beginResourceSession(resource)) {
      DerivedIndexTestSupport.await(session);
      final int revision = session.getMostRecentRevisionNumber();
      try (StorageEngineReader source = session.beginStorageEngineReader(revision);
          StorageEngineReader derived = Objects.requireNonNull(session.openDerivedIndexReader(source))) {
        for (final IndexDef definition : session.getRtxIndexController(revision).getIndexes().getIndexDefs()) {
          if (!definition.isTemporalAggregateIndex()) {
            continue;
          }
          final TemporalAggregateParts parts =
              new TemporalAggregateParts(definition.getTemporalAggregateSpec(), domain.height());
          final List<long[]> groups = new ArrayList<>();
          try (TemporalAggregateStorage.Reader storage =
              new TemporalAggregateStorage.Reader(derived, definition.getID())) {
            storage.groups(Long.MAX_VALUE, (key, head) -> groups.add(head.parts()));
            final TemporalAggregateParts.PointReader reader = parts.reader(storage.parts());
            final SplittableRandom random = new SplittableRandom(7);
            long hash = 0;
            long partCount = 0;
            long allocated = 0;
            final long chunks = TemporalAggregateStorage.partChunksRead();
            for (final long[] group : groups) {
              partCount += group.length;
              for (int at = 0; at < pointsPerGroup; at++) {
                final long point = domain.point(Instant.ofEpochSecond(random.nextLong(first, last)));
                final long before = threads.getCurrentThreadAllocatedBytes();
                final AggregateSummary summary = reader.point(group, point);
                allocated += threads.getCurrentThreadAllocatedBytes() - before;
                hash = 31 * hash + summary.count();
                for (int lane = 0; lane < summary.lanes(); lane++) {
                  hash = 31 * hash + summary.present(lane);
                  hash = 31 * hash + summary.sum(lane).hashCode();
                  hash = 31 * hash + summary.min(lane);
                  hash = 31 * hash + summary.max(lane);
                }
              }
            }
            final long probes = (long) groups.size() * pointsPerGroup;
            System.out.printf(Locale.ROOT,
                "tree %d: groups %d, parts %d, probes %d, chunks %d (%.3f per part), allocated %.0f bytes per probe, answers %016x%n",
                definition.getID(), groups.size(), partCount, probes,
                TemporalAggregateStorage.partChunksRead() - chunks,
                (TemporalAggregateStorage.partChunksRead() - chunks) / (double) (partCount * pointsPerGroup),
                allocated / (double) probes, hash);
          }
        }
      }
    }
  }
}
