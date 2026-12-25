package io.sirix.benchmark;

import io.brackit.query.Query;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.aggregate.TemporalAggregateDomain;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.index.aggregate.TemporalAggregateStorage.GroupHead;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixStringSerializer;
import io.sirix.query.bench.bitemporal.BitemporalQueries;
import io.sirix.query.bench.bitemporal.BitemporalSchema;
import io.sirix.query.json.BasicJsonDBStore;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.SplittableRandom;
import java.util.stream.Stream;

/**
 * One operation of the timing kit {@code temporal-aggregate-timing.sh} on a store that the kit has
 * prepared. Timing, counting and the comparison of answers all run the operations of this class.
 *
 * <p>
 * Names: {@code <store>/<sums|extrema>/<first|last>/<point|groups>} reads one group at one instant,
 * or all groups; the stores are {@code sh1} and those of {@link TemporalAggregateStores#shape}.
 * {@code sh1/q<number>} runs a whole query. {@code commit/<rows>/<changes>},
 * {@code publish/<rows>/<changes>} and {@code load/<rows>} write.
 */
abstract class TemporalAggregateOperation implements AutoCloseable {
  /** Prepares one run, outside every measurement. */
  void prepare() {}

  /** Continues with the input that follows this many runs. */
  void skip(final int runs) {}

  /** The measured work. The result depends on every value read. */
  abstract long run();

  /** Completes one run, outside every measurement. */
  void complete() {}

  /** Whether runs change the store, so that both builds have to do equally many. */
  boolean writes() {
    return false;
  }

  /** Bytes that the runs so far have stored, up to a constant. */
  long storedBytes() {
    return 0;
  }

  @Override
  public abstract void close();

  /**
   * @param stores directory of the prepared stores of one build
   * @param work directory that a writing operation may use and clears
   */
  static TemporalAggregateOperation open(final String name, final Path stores, final Path work) {
    final String[] parts = name.split("/");
    if (parts.length == 2 && parts[0].equals("sh1")) {
      return new Sh1Query(stores.resolve("sh1"), Integer.parseInt(parts[1].substring(1)));
    }
    if (parts.length == 4) {
      final boolean sh1 = parts[0].equals("sh1");
      final Path directory = sh1
          ? stores.resolve("sh1").resolve(BitemporalSchema.DATABASE)
          : stores.resolve(parts[0]);
      return new Read(directory, sh1, parts[1].equals("extrema"), parts[2].equals("last"), parts[3].equals("groups"));
    }
    return switch (parts[0]) {
      case "commit", "publish" -> new Write(stores.resolve(commitStore(Integer.parseInt(parts[1]))), work,
          commitShape(Integer.parseInt(parts[1])), Integer.parseInt(parts[2]), parts[0].equals("publish"));
      case "load" -> new Load(work, commitShape(Integer.parseInt(parts[1])));
      default -> throw new IllegalArgumentException("Unknown operation " + name);
    };
  }

  static String commitStore(final int rows) {
    return "commit-" + rows;
  }

  static TemporalAggregateStores.Shape commitShape(final int rows) {
    return new TemporalAggregateStores.Shape(rows, 200, false, 0, 0);
  }

  static long hash(final long before, final AggregateSummary summary) {
    long hash = 31 * before + summary.count();
    for (int lane = 0; lane < summary.lanes(); lane++) {
      hash = 31 * hash + summary.present(lane);
      hash = 31 * hash + summary.min(lane);
      hash = 31 * hash + summary.max(lane);
      hash = 31 * hash + (summary.sumFitsLong(lane)
          ? summary.sumLongExact(lane)
          : summary.sum(lane).hashCode());
    }
    return hash;
  }

  /** Reads through the storage the way a grouped query does, without the query around it. */
  static final class Read extends TemporalAggregateOperation {
    private static final int POINTS = 1 << 12;
    private final Database<JsonResourceSession> database;
    private final JsonResourceSession session;
    private final StorageEngineReader source;
    private final StorageEngineReader derived;
    private final TemporalAggregateStorage.Reader storage;
    private final TemporalAggregateParts.PointReader reader;
    private final boolean groups;
    private final long[] points = new long[POINTS];
    private final byte[][] keys = new byte[POINTS][];
    private int next;
    private long hash;
    private long point;

    Read(final Path directory, final boolean sh1, final boolean extrema, final boolean last, final boolean groups) {
      this.groups = groups;
      database = Databases.openJsonDatabase(directory);
      session = database.beginResourceSession(sh1
          ? BitemporalSchema.CONTRACTS
          : TemporalAggregateStores.RESOURCE);
      final int revision = last
          ? session.getMostRecentRevisionNumber()
          : firstRevision(session);
      source = session.beginStorageEngineReader(revision);
      derived = Objects.requireNonNull(session.openDerivedIndexReader(source), "No aggregates at this revision");
      final IndexDef definition = definition(session, revision, extrema);
      final TemporalAggregateDomain domain = new TemporalAggregateDomain();
      storage = new TemporalAggregateStorage.Reader(derived, definition.getID());
      reader =
          new TemporalAggregateParts(definition.getTemporalAggregateSpec(), domain.height()).reader(storage.parts());
      final List<byte[]> all = new ArrayList<>();
      storage.groups(Long.MAX_VALUE, (key, head) -> all.add(key));
      final long from = sh1
          ? BitemporalSchema.day(0).getEpochSecond()
          : TemporalAggregateStores.FIRST_SECOND;
      final long to = sh1
          ? BitemporalSchema.day(BitemporalSchema.HORIZON_DAYS).getEpochSecond()
          : TemporalAggregateStores.LAST_SECOND;
      final SplittableRandom random = new SplittableRandom(3);
      for (int at = 0; at < POINTS; at++) {
        keys[at] = all.get(random.nextInt(all.size()));
        points[at] = domain.point(Instant.ofEpochSecond(random.nextLong(from, to)));
      }
    }

    /** The first revision for which aggregates were published. */
    static int firstRevision(final JsonResourceSession session) {
      for (int revision = 1; revision <= session.getMostRecentRevisionNumber(); revision++) {
        try (StorageEngineReader source = session.beginStorageEngineReader(revision);
            StorageEngineReader derived = session.openDerivedIndexReader(source)) {
          if (derived != null && session.getRtxIndexController(revision)
                                        .getIndexes()
                                        .getIndexDefs()
                                        .stream()
                                        .anyMatch(IndexDef::isTemporalAggregateIndex)) {
            return revision;
          }
        }
      }
      throw new IllegalStateException("The store has no temporal aggregates");
    }

    /** The first tree keeps sums, the second one extrema too, in all stores. */
    static IndexDef definition(final JsonResourceSession session, final int revision, final boolean extrema) {
      return session.getRtxIndexController(revision)
                    .getIndexes()
                    .getIndexDefs()
                    .stream()
                    .filter(IndexDef::isTemporalAggregateIndex)
                    .filter(definition -> extrema == definition.getTemporalAggregateSpec()
                                                               .lanes()
                                                               .stream()
                                                               .anyMatch(lane -> lane.hasExtrema()))
                    .findFirst()
                    .orElseThrow();
    }

    @Override
    void skip(final int runs) {
      next += runs;
    }

    @Override
    long run() {
      final int at = next++ & POINTS - 1;
      if (!groups) {
        return hash(0, reader.point(head(keys[at]).parts(), points[at]));
      }
      hash = 0;
      point = points[at];
      storage.groups(Long.MAX_VALUE, this::group);
      return hash;
    }

    private GroupHead head(final byte[] key) {
      return GroupHead.decode(Objects.requireNonNull(storage.get(key)));
    }

    private void group(final byte[] key, final GroupHead head) {
      hash = hash(hash, reader.point(head.parts(), point));
    }

    @Override
    public void close() {
      storage.close();
      derived.close();
      source.close();
      session.close();
      database.close();
    }
  }

  /** A query of Supply History 1, compiled and executed anew by every run. */
  static final class Sh1Query extends TemporalAggregateOperation {
    private final BasicJsonDBStore store;
    private final String text;

    Sh1Query(final Path root, final int number) {
      text = BitemporalQueries.all().get(number - 1).text();
      store = BasicJsonDBStore.newBuilder().location(root).build();
      Objects.requireNonNull(store.lookup(BitemporalSchema.DATABASE));
    }

    @Override
    long run() {
      return answer().hashCode();
    }

    String answer() {
      final StringWriter output = new StringWriter(1 << 12);
      try (SirixQueryContext context = SirixQueryContext.createWithJsonStore(store);
          SirixCompileChain chain = SirixCompileChain.createWithJsonStore(store);
          PrintWriter writer = new PrintWriter(output)) {
        new SirixStringSerializer(writer).serialize(new Query(chain, text).execute(context));
      }
      return output.toString();
    }

    @Override
    public void close() {
      store.close();
    }
  }

  /** Commits on a copy of a store. The foreground commit and the publication are measured apart. */
  static final class Write extends TemporalAggregateOperation {
    private final Path directory;
    private final Database<JsonResourceSession> database;
    private final TemporalAggregateStores.Writer writer;
    private final int changes;
    private final boolean publication;

    Write(final Path template, final Path work, final TemporalAggregateStores.Shape shape, final int changes,
        final boolean publication) {
      directory = work.resolve("commits");
      this.changes = changes;
      this.publication = publication;
      delete(directory);
      copy(template, directory);
      database = Databases.openJsonDatabase(directory);
      writer = TemporalAggregateStores.Writer.open(database, shape);
    }

    @Override
    void prepare() {
      if (publication) {
        change();
      }
    }

    private void change() {
      writer.change(changes);
      writer.commit();
    }

    @Override
    long run() {
      if (publication) {
        writer.publish();
      } else {
        change();
      }
      return changes;
    }

    @Override
    void complete() {
      if (!publication) {
        writer.publish();
      }
    }

    @Override
    boolean writes() {
      return true;
    }

    @Override
    long storedBytes() {
      return writer.end(publication);
    }

    @Override
    public void close() {
      writer.close();
      database.close();
      delete(directory);
    }
  }

  /** Loads a new store: the records in one commit, and the first publication of both trees. */
  static final class Load extends TemporalAggregateOperation {
    private final Path directory;
    private final TemporalAggregateStores.Shape shape;
    private final String records;
    private long stored;

    Load(final Path work, final TemporalAggregateStores.Shape shape) {
      directory = work.resolve("load");
      this.shape = shape;
      records = TemporalAggregateStores.records(shape);
    }

    @Override
    void prepare() {
      Databases.clearGlobalCaches();
      delete(directory);
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    }

    @Override
    long run() {
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory);
          TemporalAggregateStores.Writer writer = TemporalAggregateStores.Writer.load(database, shape, records)) {
        stored += writer.end(false) + writer.end(true);
        return shape.rows();
      }
    }

    @Override
    boolean writes() {
      return true;
    }

    @Override
    long storedBytes() {
      return stored;
    }

    @Override
    public void close() {
      delete(directory);
    }
  }

  /** Waits until the background maintainer has published the last revision of a resource. */
  static void settle(final JsonResourceSession session) {
    final DerivedIndexMaintainer.Resource resource = ((AbstractResourceSession<?, ?>) session).getDerivedResource();
    if (resource != null) {
      resource.pause();
      resource.drain();
      resource.resume();
      if (resource.lag() != 0) {
        throw new IllegalStateException("Aggregates are not up to date", resource.failure());
      }
    }
  }

  private static void copy(final Path from, final Path to) {
    try (Stream<Path> files = Files.walk(from)) {
      for (final Path file : (Iterable<Path>) files::iterator) {
        final Path target = to.resolve(from.relativize(file).toString());
        if (Files.isDirectory(file)) {
          Files.createDirectories(target);
        } else {
          Files.copy(file, target);
        }
      }
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }

  private static void delete(final Path directory) {
    if (!Files.exists(directory)) {
      return;
    }
    try (Stream<Path> files = Files.walk(directory)) {
      for (final Path file : (Iterable<Path>) files.sorted(Comparator.reverseOrder())::iterator) {
        Files.delete(file);
      }
    } catch (final IOException failure) {
      throw new UncheckedIOException(failure);
    }
  }
}
