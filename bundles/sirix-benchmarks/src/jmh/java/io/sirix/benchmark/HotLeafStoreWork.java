package io.sirix.benchmark;

import io.brackit.query.Query;
import io.brackit.query.atomic.Atomic;
import io.brackit.query.atomic.Int64;
import io.brackit.query.atomic.Str;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.SearchMode;
import io.sirix.index.path.json.JsonPCRCollector;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;

/**
 * Reads of one revision of the order log that {@code bench/hot-leaf-bytes/HotLeafStores.java json}
 * builds, each through one kind of index. Every read gives an answer as text, by which the timing
 * kit compares the stores of both builds.
 */
public final class HotLeafStoreWork implements AutoCloseable {

  /** The resource that {@code HotLeafStores} writes. */
  static final String RESOURCE = "r";

  /** One read; the argument of each is drawn from a fixed seed. */
  public enum Read {
    /** Value index, a number that one record has. */
    NUMBER,
    /** Value index, a text that several records have. */
    TEXT,
    /** Value index, a number that no record has. */
    ABSENT,
    /** Value index, a range over 1,000 numbers. */
    RANGE,
    /** Value index, every text. */
    SCAN,
    /** Path index, one path: few leaves with large bitmaps. */
    PATH,
    /** Name index, one name. */
    NAME,
    /** Valid-time index, the records valid at one instant, through a query. */
    VALID_TIME,
    /** Projection index, a filtered count per group, through a query. */
    AGGREGATE,
    /** Projection index, one range of numbers summed, through a query. */
    RANGE_SUM
  }

  private final int records;
  private final int revision;
  private final String database;
  private final Database<JsonResourceSession> handle;
  private final JsonResourceSession session;
  private final JsonNodeReadOnlyTrx rtx;
  private final StorageEngineReader reader;
  private final JsonIndexController indexes;
  private final BasicJsonDBStore store;
  private final SirixQueryContext context;
  private final SirixCompileChain chain;
  private final SplittableRandom random = new SplittableRandom(20261225L);
  private final Map<String, IndexDef> valueIndexes = new HashMap<>();

  /**
   * @param path the database directory
   * @param records the records of its first revision
   * @param last whether to read the last revision, else the first
   */
  public HotLeafStoreWork(final Path path, final int records, final boolean last) {
    this.records = records;
    handle = Databases.openJsonDatabase(path);
    session = handle.beginResourceSession(RESOURCE);
    revision = last
        ? session.getMostRecentRevisionNumber()
        : 1;
    rtx = session.beginNodeReadOnlyTrx(revision);
    reader = rtx.getStorageEngineReader();
    indexes = session.getRtxIndexController(revision);
    database = path.getFileName().toString();
    store = BasicJsonDBStore.newBuilder().location(path.toAbsolutePath().getParent()).build();
    context = SirixQueryContext.createWithJsonStore(store);
    chain = SirixCompileChain.createWithJsonStore(store);
  }

  /** Run {@code read} once with the next argument of its series and return the answer. */
  public String run(final Read read) {
    return switch (read) {
      case NUMBER -> references(cas("/[]/id", number(1 + random.nextInt(records)), SearchMode.EQUAL));
      case TEXT -> references(
          cas("/[]/url", new Str("https://shop.example/item/" + random.nextInt(50_000) + "/detail"), SearchMode.EQUAL));
      case ABSENT -> references(cas("/[]/id", number(2_000_000_000 + random.nextInt(records)), SearchMode.EQUAL));
      case RANGE -> {
        final int low = random.nextInt(records);
        yield references(indexes.openCASIndex(reader, definition("/[]/id"), indexes.createCASFilterRange(
            Set.of("/[]/id"), number(low), number(low + 999), true, true, new JsonPCRCollector(rtx))));
      }
      case SCAN -> references(cas("/[]/url", new Str("https"), SearchMode.GREATER));
      case PATH -> references(indexes.openPathIndex(reader, definition(IndexKind.PATH),
          indexes.createPathFilter(Set.of("/[]/amount"), rtx)));
      case NAME -> references(
          indexes.openNameIndex(reader, definition(IndexKind.NAME), indexes.createNameFilter(Set.of("amount"))));
      case VALID_TIME -> query("count(jn:scan-valid-time-index(" + document() + ",xs:dateTime('2026-01-"
          + (10 + random.nextInt(20)) + "T12:00:00Z')))");
      case AGGREGATE -> query("for $o in " + document() + "[] where $o.customer lt " + (5_000 + random.nextInt(10_000))
          + " let $s := $o.status group by $s order by $s return {'s':$s,'n':count($o)}");
      case RANGE_SUM -> {
        final int low = random.nextInt(records);
        yield query("sum(for $o in " + document() + "[] where $o.id ge " + low + " and $o.id lt " + (low + 5_000)
            + " return $o.customer)");
      }
    };
  }

  private enum IndexKind {
    PATH, NAME
  }

  private static Int64 number(final long value) {
    return new Int64(value);
  }

  private String document() {
    return "jn:doc('" + database + "','" + RESOURCE + "'," + revision + ")";
  }

  private Iterator<NodeReferences> cas(final String path, final Atomic key, final SearchMode mode) {
    return indexes.openCASIndex(reader, definition(path),
        indexes.createCASFilter(Set.of(path), key, mode, new JsonPCRCollector(rtx)));
  }

  /**
   * The value index over {@code path}. It is looked up once: a search visits the definitions in the
   * order of a hash set, which differs between two stores, and builds a text for each it visits.
   */
  private IndexDef definition(final String path) {
    return valueIndexes.computeIfAbsent(path, this::findDefinition);
  }

  private IndexDef findDefinition(final String path) {
    for (final IndexDef definition : indexes.getIndexes().getIndexDefs()) {
      if (definition.isCasIndex() && definition.getPaths().iterator().next().toString().equals(path)) {
        return definition;
      }
    }
    throw new IllegalStateException("No value index over " + path);
  }

  private IndexDef definition(final IndexKind kind) {
    for (final IndexDef definition : indexes.getIndexes().getIndexDefs()) {
      if (kind == IndexKind.PATH
          ? definition.isPathIndex()
          : definition.isNameIndex()) {
        return definition;
      }
    }
    throw new IllegalStateException("No index " + kind);
  }

  private String query(final String text) {
    final StringWriter out = new StringWriter();
    new Query(chain, text).serialize(context, new PrintWriter(out));
    return out.toString();
  }

  private static String references(final Iterator<NodeReferences> found) {
    long entries = 0;
    long hash = 0;
    while (found.hasNext()) {
      final NodeReferences references = found.next();
      entries++;
      hash = hash * 31 + references.getNodeKeys().getLongCardinality();
      hash = hash * 31 + references.getNodeKeys().first();
      hash = hash * 31 + references.getNodeKeys().last();
    }
    return entries + ":" + Long.toHexString(hash);
  }

  @Override
  public void close() {
    chain.close();
    context.close();
    store.close();
    rtx.close();
    session.close();
    handle.close();
  }
}
