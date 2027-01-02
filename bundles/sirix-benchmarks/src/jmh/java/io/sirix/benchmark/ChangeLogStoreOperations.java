package io.sirix.benchmark;

import io.brackit.query.Query;
import io.brackit.query.jdm.Type;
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
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionIndexRegistry;
import io.sirix.io.StorageType;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.compiler.translator.TemporalAggregateRoute;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBStore;
import io.sirix.query.json.ValidTimeIndexes;
import io.sirix.service.json.shredder.JsonShredder;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;

import static io.brackit.query.util.path.Path.parse;

/**
 * Reads, commits and index maintenance of a store whose projection keeps a change log, each as one
 * repeatable operation. The records have the shape of the bitemporal kit: a projection with two
 * timestamp columns, whose flags make every record an entry of the flag blocks, and two temporal
 * aggregates that are maintained from the log. Uses only API that main at 1ca9f8879 has too.
 *
 * <p>
 * Names of reads are {@code <caches>-<query>-<revision>}. Caches: {@code warm}, {@code uncached}
 * (every page cache of the process is emptied before) or {@code cold} (the store is opened by the
 * operation, to be run once in a fresh process behind an eviction). Queries: {@code point} (one
 * valid time by grade), {@code range} (thirty valid times), {@code aggregate} (minimum and maximum
 * of 2,000 groups) and {@code record} (one record, no aggregate). Revision: {@code first},
 * {@code last} or {@code tail}, which is a last revision that the aggregates trail by {@link #TAIL}
 * revisions, so that the read folds them from the log.
 *
 * <p>
 * {@code commit-*} changes that many records and commits, {@code maintain-*} lets the aggregates
 * catch up with one such commit. {@code flags} changes the flags of the records, {@code spread}
 * takes records from as many flag blocks as possible, {@code outlier} writes one value near 2^62
 * among small ones. {@code load-*} writes that many records into a new resource.
 *
 * <p>
 * Not thread-safe.
 * </p>
 */
public final class ChangeLogStoreOperations implements AutoCloseable {
  /** Revisions the aggregates are behind in the {@code tail} reads. */
  static final int TAIL = 8;

  private static final String DATABASE = "log";
  private static final String RESOURCE = "contracts";
  private static final String DAYS = "days";
  private static final int CHANGES = 200;
  private static final int GRADES = 4;
  private static final int SUPPLIERS = 500;
  private static final Instant EPOCH = Instant.parse("2024-01-01T00:00:00Z");
  private static final List<String> QUERIES = List.of("point", "range", "aggregate", "record");
  /** Every operation. */
  public static final List<String> NAMES = names();

  private final Path directory;
  private final String name;
  private final Random random = new Random(11);
  private Path copy;
  private BasicJsonDBStore store;
  private JsonDBStore borrowed;
  private SirixCompileChain chain;
  private Query query;
  private JsonResourceSession session;
  private JsonNodeTrx writer;
  private DerivedIndexMaintainer.Resource derived;
  private LongArrayList records;
  private long loadedBytes;
  private int measured;
  private int revision;
  private long turn;
  private long sum;
  private String answer = "";

  private static List<String> names() {
    final List<String> names = new ArrayList<>();
    for (final String caches : List.of("warm", "uncached", "cold")) {
      for (final String query : QUERIES) {
        names.add(caches + "-" + query + "-first");
        names.add(caches + "-" + query + "-last");
      }
    }
    for (final String caches : List.of("warm", "uncached")) {
      for (final String query : List.of("point", "range", "aggregate")) {
        names.add(caches + "-" + query + "-tail");
      }
    }
    for (final String step : List.of("commit", "maintain")) {
      for (final String change : List.of("1", "200", "flags-1", "flags-200", "spread-200", "outlier-200", "insert-200",
          "insert-5000")) {
        names.add(step + "-" + change);
      }
    }
    names.add("load-20000");
    return List.copyOf(names);
  }

  /**
   * @param directory where {@link #build} made the store; operations that write copy it first
   * @param name one of {@link #NAMES}
   */
  public ChangeLogStoreOperations(final Path directory, final String name) {
    if (!NAMES.contains(name)) {
      throw new IllegalArgumentException("Unknown operation " + name + ", expected one of " + NAMES);
    }
    this.directory = directory;
    this.name = name;
    final boolean reads = name.startsWith("warm") || name.startsWith("uncached") || name.startsWith("cold");
    if (name.startsWith("cold")) {
      return;
    }
    if (reads && !name.endsWith("tail")) {
      open(directory);
      return;
    }
    copy = temporary(directory);
    if (name.startsWith("load")) {
      Databases.createJsonDatabase(new DatabaseConfiguration(copy.resolve(DATABASE)));
      return;
    }
    copyTree(directory.resolve(DATABASE), copy.resolve(DATABASE));
    open(copy);
    derived = Objects.requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
    derived.pause();
    derived.drain();
    writer = session.beginNodeTrx();
    records = records(writer);
    if (reads) {
      for (int commit = 0; commit < TAIL; commit++) {
        change("200");
        commit(writer);
      }
      revision = session.getMostRecentRevisionNumber();
      query = new Query(chain, text(kind(), revision));
      if (derived.lag() != TAIL) {
        throw new IllegalStateException("The aggregates are " + derived.lag() + " revisions behind, not " + TAIL);
      }
    }
  }

  /**
   * What has to happen before each {@link #run} and is not part of the operation: empty caches, or
   * the commit that a maintenance follows and the maintenance of the commit before.
   */
  public void prepare() {
    if (name.startsWith("uncached")) {
      Databases.clearGlobalCaches();
      ProjectionIndexCatalog.clearCache();
      ProjectionIndexRegistry.clear();
    } else if (name.startsWith("maintain")) {
      change(name.substring(name.indexOf('-') + 1));
      commit(writer);
    } else if (name.startsWith("commit")) {
      derived.drain();
      change(name.substring(name.indexOf('-') + 1));
    }
  }

  /** Run the operation once. */
  public long run() {
    if (name.startsWith("commit")) {
      commit(writer);
      return ++sum;
    }
    if (name.startsWith("maintain")) {
      if (!derived.maintainNextBatch(1)) {
        throw new IllegalStateException("Nothing to maintain");
      }
      return ++sum;
    }
    if (name.startsWith("load")) {
      final String resource = "load" + turn++;
      try (Database<JsonResourceSession> database = Databases.openJsonDatabase(copy.resolve(DATABASE))) {
        load(database, resource, Integer.parseInt(name.substring(name.indexOf('-') + 1)));
      }
      return ++sum;
    }
    if (name.startsWith("cold")) {
      open(directory);
    }
    final StringWriter output = new StringWriter();
    // A new context for each read: a context keeps what it folded from the log.
    try (SirixQueryContext context = SirixQueryContext.createWithJsonStore(borrowed);
        PrintWriter printer = new PrintWriter(output)) {
      query.serialize(context, printer);
    }
    answer = output.toString();
    return sum += answer.length();
  }

  /** The bytes of the last read's answer, empty for the other operations. */
  public String answer() {
    return answer;
  }

  /**
   * Where the pages of the resources end that the operation writes to, so that the difference of two
   * calls is what the commits between them stored. Files grow in larger steps than that.
   */
  public long storeBytes() {
    if (copy == null) {
      return 0;
    }
    if (name.startsWith("load")) {
      while (measured < turn) {
        try (Database<JsonResourceSession> database = Databases.openJsonDatabase(copy.resolve(DATABASE));
            JsonResourceSession loaded = database.beginResourceSession("load" + measured++);
            StorageEngineReader reader = loaded.beginStorageEngineReader()) {
          loadedBytes += end(reader);
        }
      }
      return loadedBytes;
    }
    try (StorageEngineReader source = session.beginStorageEngineReader();
        StorageEngineReader aggregates = derived.openSummaryReader()) {
      return end(source) + end(aggregates);
    }
  }

  private static long end(final StorageEngineReader reader) {
    return reader.getReader().getRevisionFileData(reader.getActualRevisionRootPage().getRevision()).offset();
  }

  private void open(final Path location) {
    store = BasicJsonDBStore.newBuilder().location(location).storageType(StorageType.FILE_CHANNEL).build();
    // Closing a context closes its store, and here the store outlives every context.
    borrowed = (JsonDBStore) Proxy.newProxyInstance(JsonDBStore.class.getClassLoader(),
        new Class<?>[] {JsonDBStore.class}, (proxy, method, arguments) -> {
          if (method.getName().equals("close")) {
            return null;
          }
          try {
            return method.invoke(store, arguments);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
    chain = SirixCompileChain.createWithJsonStore(borrowed);
    session = store.lookup(DATABASE).getDatabase().beginResourceSession(RESOURCE);
    if (name.endsWith("first") || name.endsWith("last")) {
      // Resource creation commits revision 1 to fix the time axis; the records come with revision 2.
      revision = name.endsWith("first")
          ? 2
          : session.getMostRecentRevisionNumber();
      query = new Query(chain, text(kind(), revision));
    }
  }

  /** The query of a read: the middle part of its name. */
  private String kind() {
    return name.substring(name.indexOf('-') + 1, name.lastIndexOf('-'));
  }

  private static Instant time(final int revision) {
    return EPOCH.plus(revision, ChronoUnit.HOURS);
  }

  private static void commit(final JsonNodeTrx writer) {
    writer.commit("change", time(writer.getRevisionNumber()));
  }

  private static String text(final String query, final int revision) {
    final String source = "jn:open-bitemporal('" + DATABASE + "','" + RESOURCE + "',xs:dateTime('" + time(revision)
        + "'),xs:dateTime(" + (query.equals("range")
            ? "$d.ts"
            : "'2024-07-01T00:00:00Z'")
        + "))";
    return switch (query) {
      case "point" -> "for $c in " + source + " let $grade := $c.grade, $qty := $c.qty group by $grade "
          + "let $n := count($qty), $s := sum($qty) order by $grade return {\"grade\":$grade,\"n\":$n,\"qty\":$s}";
      case "range" -> "for $d in jn:doc('" + DATABASE + "','" + DAYS + "')[] for $c in " + source
          + " let $day := $d.day, $grade := $c.grade, $qty := $c.qty group by $day,$grade "
          + "let $n := count($qty), $s := sum($qty) order by $day,$grade "
          + "return {\"day\":$day,\"grade\":$grade,\"n\":$n,\"qty\":$s}";
      case "aggregate" -> "for $c in " + source + " let $sid := $c.sid, $grade := $c.grade, $cost := $c.cost "
          + "group by $sid,$grade let $n := count($cost), $l := min($cost), $h := max($cost) order by $sid,$grade "
          + "return {\"sid\":$sid,\"grade\":$grade,\"n\":$n,\"low\":$l,\"high\":$h}";
      case "record" -> "for $c in " + source + " where $c.id eq 17 return {\"id\":$c.id,\"cost\":$c.cost,"
          + "\"qty\":$c.qty,\"rate\":$c.rate}";
      default -> throw new AssertionError(query);
    };
  }

  /** Build the store: a load, then commits of 200 records each, all of them maintained. */
  public static void build(final Path directory, final int count, final int revisions) {
    if (count < CHANGES || revisions < 1) {
      throw new IllegalArgumentException("A store needs " + CHANGES + " records and one revision");
    }
    final Path path = directory.resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(DAYS).storageType(StorageType.FILE_CHANNEL).build());
      try (JsonResourceSession days = database.beginResourceSession(DAYS); JsonNodeTrx writer = days.beginNodeTrx()) {
        final StringBuilder json = new StringBuilder("[");
        for (int day = 0; day < 30; day++) {
          json.append(day == 0
              ? ""
              : ",").append("{\"day\":").append(day).append(",\"ts\":\"").append(day(150 + day)).append("\"}");
        }
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()));
      }
      load(database, RESOURCE, count);
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx writer = session.beginNodeTrx()) {
        final DerivedIndexMaintainer.Resource derived =
            Objects.requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
        final LongArrayList records = records(writer);
        final Random random = new Random(3);
        derived.pause();
        for (int commit = 0; commit < revisions; commit++) {
          for (int i = 0; i < CHANGES; i++) {
            final long record = records.getLong(random.nextInt(records.size()));
            number(writer, record, "qty", random.nextInt(50));
            if (i % 10 == 0) {
              number(writer, record, "grade", random.nextInt(GRADES));
            }
          }
          commit(writer);
          derived.drain();
        }
        // The maintenance stays paused: it ends with the database, and nothing is left to do.
      }
    }
    Databases.clearGlobalCaches();
  }

  private static void load(final Database<JsonResourceSession> database, final String resource, final int count) {
    database.createResource(ResourceConfiguration.newBuilder(resource)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .validTimePaths("vf", "vt")
                                                 .customCommitTimestamps(true)
                                                 .buildPathSummary(true)
                                                 .storeDiffs(false)
                                                 .build());
    try (JsonResourceSession session = database.beginResourceSession(resource);
        JsonNodeTrx writer = session.beginNodeTrx()) {
      final Random random = new Random(1);
      final StringBuilder json = new StringBuilder(count * 150).append('[');
      for (int id = 1; id <= count; id++) {
        json.append(id == 1
            ? ""
            : ",");
        record(json, random, id);
      }
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
          JsonNodeTrx.Commit.NO);
      ValidTimeIndexes.createValidTimeIndexesIfConfigured(session, writer, DATABASE);
      final var fields = Stream.of("id", "sid", "cost", "qty", "grade", "rate", "vf", "vt")
                               .map(field -> parse("/[]/" + field, PathParser.Type.JSON))
                               .toList();
      final IndexDef projection = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON), fields,
          List.of(Type.LON, Type.LON, Type.LON, Type.LON, Type.LON, Type.LON, Type.DATI, Type.DATI), 0,
          IndexDef.DbType.JSON);
      final JsonIndexController controller = session.getWtxIndexController(writer.getRevisionNumber());
      controller.createIndexes(Set.of(projection), writer);
      TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("grade"),
          List.of("count(qty)", "sum(qty)"));
      TemporalAggregateDeclarations.declare(controller, writer, "/[]", List.of("sid", "grade"),
          List.of("count(cost)", "min(cost)", "max(cost)"));
      final DerivedIndexMaintainer.Resource derived =
          Objects.requireNonNull(((AbstractResourceSession<?, ?>) session).getDerivedResource());
      derived.pause();
      commit(writer);
      if (resource.equals(RESOURCE)) {
        derived.drain();
      }
    }
  }

  private static Instant day(final int day) {
    return EPOCH.plus(day, ChronoUnit.DAYS);
  }

  private static void record(final StringBuilder json, final Random random, final int id) {
    final int from = random.nextInt(180);
    json.append("{\"id\":")
        .append(id)
        .append(",\"sid\":")
        .append(random.nextInt(SUPPLIERS))
        .append(",\"cost\":")
        .append(100 + random.nextInt(5_000))
        .append(",\"qty\":")
        .append(random.nextInt(50))
        .append(",\"grade\":")
        .append(random.nextInt(GRADES))
        .append(",\"rate\":")
        .append(random.nextInt(100))
        .append(",\"vf\":\"")
        .append(day(from))
        .append("\",\"vt\":\"")
        .append(day(from + 1 + random.nextInt(360)))
        .append("\"}");
  }

  /** Make the changes of the next commit. */
  private void change(final String kind) {
    turn++;
    final int count = Integer.parseInt(kind.substring(kind.lastIndexOf('-') + 1));
    if (kind.startsWith("insert")) {
      final StringBuilder json = new StringBuilder(count * 150);
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      final long array = writer.getNodeKey();
      for (int i = 0; i < count; i++) {
        json.setLength(0);
        record(json, random, 1_000_000 + i);
        writer.moveTo(array);
        writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
      }
      return;
    }
    final int first = random.nextInt(records.size());
    // Neighbours share a flag block; the spread takes one record from each of as many blocks as there
    // are.
    final int step = kind.startsWith("spread") || kind.equals("200")
        ? Math.max(1, records.size() / count)
        : 1;
    for (int i = 0; i < count; i++) {
      final long record = records.getLong((first + i * step) % records.size());
      if (kind.startsWith("flags") || kind.startsWith("spread")) {
        // A fraction is not integral, which is a flag; the next turn takes it back.
        decimal(writer, record, (turn & 1) == 0
            ? "7"
            : "7.5");
      } else {
        number(writer, record, "qty", kind.startsWith("outlier") && i == count / 2
            ? (1L << 62) + (turn & 7)
            : random.nextInt(50));
      }
    }
  }

  private static LongArrayList records(final JsonNodeTrx writer) {
    final LongArrayList records = new LongArrayList();
    writer.moveToDocumentRoot();
    writer.moveToFirstChild();
    for (boolean more = writer.moveToFirstChild(); more; more = writer.moveToRightSibling()) {
      records.add(writer.getNodeKey());
    }
    return records;
  }

  private static void number(final JsonNodeTrx writer, final long record, final String field, final long value) {
    moveToValue(writer, record, field);
    writer.setNumberValue(value);
  }

  private static void decimal(final JsonNodeTrx writer, final long record, final String value) {
    moveToValue(writer, record, "rate");
    if (value.indexOf('.') < 0) {
      writer.setNumberValue(Long.parseLong(value));
    } else {
      writer.setNumberValue(Double.parseDouble(value));
    }
  }

  private static void moveToValue(final JsonNodeTrx writer, final long record, final String field) {
    writer.moveTo(record);
    writer.moveToFirstChild();
    while (!field.equals(writer.getName().getLocalName())) {
      if (!writer.moveToRightSibling()) {
        throw new IllegalStateException("No field " + field);
      }
    }
    writer.moveToFirstChild();
  }

  /** Reads that were answered from the temporal aggregates since the process began. */
  public static long served() {
    return TemporalAggregateRoute.servedCount();
  }

  private static Path temporary(final Path directory) {
    try {
      Files.createDirectories(directory);
      return Files.createTempDirectory(directory, "copy");
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void copyTree(final Path from, final Path to) {
    try (Stream<Path> files = Files.walk(from)) {
      for (final Path file : (Iterable<Path>) files::iterator) {
        final Path target = to.resolve(from.relativize(file).toString());
        if (Files.isDirectory(file)) {
          Files.createDirectories(target);
        } else {
          Files.copy(file, target);
        }
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Override
  public void close() {
    if (writer != null) {
      writer.rollback();
      writer.close();
      writer = null;
    }
    if (chain != null) {
      session.close();
      chain.close();
      store.close();
      chain = null;
    }
    if (copy != null) {
      Databases.clearGlobalCaches();
      // Only the copy this object made.
      try (Stream<Path> files = Files.walk(copy)) {
        for (final Path file : files.sorted(Comparator.reverseOrder()).toList()) {
          Files.delete(file);
        }
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
      copy = null;
    }
  }

  @Override
  public String toString() {
    return name;
  }
}
