package io.sirix.benchmark;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.SearchMode;
import io.sirix.index.hot.CASKeySerializer;
import io.sirix.index.hot.HOTIndexReader;
import io.sirix.index.hot.HOTLongIndexReader;
import io.sirix.index.hot.NameKeySerializer;
import io.sirix.index.redblacktree.keyvalue.CASValue;
import io.sirix.index.redblacktree.keyvalue.NodeReferences;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonShredder;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.BenchmarkParams;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongConsumer;

import static io.brackit.query.util.path.Path.parse;

/**
 * What reading a HOT secondary index costs when every page is resident: a CAS range scan, a PATH
 * index scan and a NAME index point lookup (spec/CONV-conventions.md, CONV-305, "The HOT index-read
 * benchmark").
 *
 * <p>
 * The fixture is the repository's {@code movies.json} ({@code -Dsirix.bench.corpus} names another
 * file), stored as revision 1, with the one index the measured method reads created in revision 2
 * and read through one read-only transaction on that revision. Setup reads every key the method
 * will use once, so no measured operation pays I/O. Every reader is the one a query uses for that
 * index; the point lookups go through its lookup cache, as a query's do.
 * </p>
 * <ul>
 * <li>{@link #casRangeScan}: the CAS index on {@code /[]/title}: a lower-bound seek for a stored
 * key, then {@link #scanKeys} keys read in ascending order with their postings.</li>
 * <li>{@link #pathIndexScan}: the PATH index on {@code /[]/title}: the posting of the path, every
 * node key of it.</li>
 * <li>{@link #nameIndexPointGet}: the NAME index of every name: the postings of one name.</li>
 * </ul>
 *
 * <p>
 * Run with:
 * </p>
 *
 * <pre>
 * ./gradlew :sirix-benchmarks:jmh -Pjmh.includes='HotIndexReadBenchmark'
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
@State(Scope.Thread)
public class HotIndexReadBenchmark {

  /** The corpus every other HOT benchmark of the nightly set reads. */
  static final String DEFAULT_CORPUS = "bundles/sirix-core/src/test/resources/json/movies.json";

  static final String CORPUS_PROPERTY = "sirix.bench.corpus";

  private static final String RESOURCE = "hot-index-read";

  private static final String INDEXED_PATH = "/[]/title";

  private static final long SHUFFLE_SEED = 0x5EEDL;

  /** Keys one {@link #casRangeScan} reads after its seek. */
  @Param({"1000"})
  public int scanKeys;

  private Path databasePath;
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeReadOnlyTrx rtx;

  private HOTIndexReader<CASValue> casReader;
  /** Stored CAS keys that leave at least {@link #scanKeys} keys from themselves up, shuffled once. */
  private CASValue[] scanStarts;
  private int scanCursor;

  private HOTLongIndexReader pathReader;
  /** The path class reference of {@code /[]/title}, the PATH index's only key. */
  private long pathClassReference;

  private HOTIndexReader<QNm> nameReader;
  /** Every stored name, shuffled once. */
  private QNm[] names;
  private int nameCursor;

  /** Reused by {@link #pathIndexScan}: no consumer is allocated per scan. */
  private final KeySum keySum = new KeySum();

  /** The indexes a method of this class reads. */
  enum Index {
    CAS, PATH, NAME
  }

  /** The index the named benchmark method reads. */
  static Index indexOf(final String benchmark) {
    if (benchmark.endsWith(".casRangeScan")) {
      return Index.CAS;
    }
    if (benchmark.endsWith(".pathIndexScan")) {
      return Index.PATH;
    }
    if (benchmark.endsWith(".nameIndexPointGet")) {
      return Index.NAME;
    }
    throw new IllegalArgumentException("no index is defined for " + benchmark);
  }

  @Setup(Level.Trial)
  public void setUp(final BenchmarkParams params) throws Exception {
    if (scanKeys < 1) {
      throw new IllegalArgumentException("scanKeys must be at least 1, got " + scanKeys);
    }
    BenchLogging.silenceRootLogger();
    final Index index = indexOf(params.getBenchmark());
    final Path corpus = Paths.get(System.getProperty(CORPUS_PROPERTY, DEFAULT_CORPUS));
    if (!Files.isRegularFile(corpus)) {
      throw new IllegalStateException("the corpus " + corpus.toAbsolutePath() + " is not a file");
    }

    databasePath = Files.createTempDirectory("sirix-jmh-hot-index-read");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    database = Databases.openJsonDatabase(databasePath);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
    final IndexDef indexDef = definition(index);
    try (JsonResourceSession manager = database.beginResourceSession(RESOURCE);
        JsonNodeTrx trx = manager.beginNodeTrx()) {
      new JsonShredder.Builder(trx, JsonShredder.createFileReader(corpus),
          InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
      // The shredder committed, so the transaction writes revision 2; the index builder looks the
      // definition up through that revision's controller.
      manager.getWtxIndexController(trx.getRevisionNumber()).createIndexes(Set.of(indexDef), trx);
      trx.commit();
    }
    session = database.beginResourceSession(RESOURCE);
    rtx = session.beginNodeReadOnlyTrx();

    switch (index) {
      case CAS -> setUpCas(indexDef);
      case PATH -> setUpPath(indexDef);
      case NAME -> setUpName(indexDef);
    }
  }

  private static IndexDef definition(final Index index) {
    return switch (index) {
      case CAS -> IndexDefs.createCASIdxDef(false, Type.STR, Set.of(parse(INDEXED_PATH, PathParser.Type.JSON)), 0,
          IndexDef.DbType.JSON);
      case PATH ->
        IndexDefs.createPathIdxDef(Set.of(parse(INDEXED_PATH, PathParser.Type.JSON)), 0, IndexDef.DbType.JSON);
      case NAME -> IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON);
    };
  }

  private void setUpCas(final IndexDef indexDef) {
    casReader = HOTIndexReader.create(rtx.getStorageEngineReader(), CASKeySerializer.INSTANCE, indexDef.getType(),
        indexDef.getID());
    final List<CASValue> keys = new ArrayList<>();
    for (final Iterator<Map.Entry<CASValue, NodeReferences>> it = casReader.iterator(); it.hasNext();) {
      keys.add(it.next().getKey());
    }
    if (keys.size() < scanKeys) {
      throw new IllegalStateException(
          "the CAS index holds " + keys.size() + " keys, fewer than the " + scanKeys + " a scan reads");
    }
    // Starts from the lowest key up to the last one that still leaves scanKeys keys.
    final List<CASValue> starts = new ArrayList<>(keys.subList(0, keys.size() - scanKeys + 1));
    // The two extreme scans read every key the others can reach; they must be full and ascending.
    checkScan(starts.get(0));
    checkScan(starts.get(starts.size() - 1));
    Collections.shuffle(starts, new Random(SHUFFLE_SEED));
    scanStarts = starts.toArray(new CASValue[0]);
  }

  private void checkScan(final CASValue start) {
    final Iterator<Map.Entry<CASValue, NodeReferences>> it = casReader.iteratorFrom(start, true);
    CASValue previous = null;
    for (int i = 0; i < scanKeys; i++) {
      if (!it.hasNext()) {
        throw new IllegalStateException("a scan from " + start + " ends after " + i + " of " + scanKeys + " keys");
      }
      final Map.Entry<CASValue, NodeReferences> entry = it.next();
      final CASValue key = entry.getKey();
      if (i == 0 && key.compareTo(start) != 0) {
        throw new IllegalStateException("a scan from the stored key " + start + " starts at " + key);
      }
      if (previous != null && previous.compareTo(key) >= 0) {
        throw new IllegalStateException("a scan returns " + key + " after " + previous);
      }
      if (entry.getValue().cardinality() == 0) {
        throw new IllegalStateException("the CAS key " + key + " has no posting");
      }
      previous = key;
    }
  }

  private void setUpPath(final IndexDef indexDef) {
    pathReader = HOTLongIndexReader.create(rtx.getStorageEngineReader(), indexDef.getType(), indexDef.getID());
    final Iterator<Map.Entry<Long, NodeReferences>> it = pathReader.iterator();
    if (!it.hasNext()) {
      throw new IllegalStateException("the PATH index on " + INDEXED_PATH + " is empty");
    }
    pathClassReference = it.next().getKey();
    if (it.hasNext()) {
      throw new IllegalStateException("the PATH index on " + INDEXED_PATH + " holds more than one path");
    }
    final NodeReferences posting = pathReader.get(pathClassReference, SearchMode.EQUAL);
    if (posting == null || posting.cardinality() == 0) {
      throw new IllegalStateException("the path " + INDEXED_PATH + " has no posting");
    }
    posting.forEachNodeKey(nodeKey -> {
      if (!rtx.moveTo(nodeKey) || rtx.getPathNodeKey() != pathClassReference) {
        throw new IllegalStateException(
            "the posting of " + INDEXED_PATH + " names node " + nodeKey + ", which is not on that path");
      }
    });
  }

  private void setUpName(final IndexDef indexDef) {
    nameReader = HOTIndexReader.create(rtx.getStorageEngineReader(), NameKeySerializer.INSTANCE, indexDef.getType(),
        indexDef.getID());
    final List<QNm> stored = new ArrayList<>();
    for (final Iterator<Map.Entry<QNm, NodeReferences>> it = nameReader.iterator(); it.hasNext();) {
      stored.add(it.next().getKey());
    }
    if (stored.isEmpty()) {
      throw new IllegalStateException("the NAME index is empty");
    }
    for (final QNm name : stored) {
      final NodeReferences posting = nameReader.get(name, SearchMode.EQUAL);
      if (posting == null || posting.cardinality() == 0) {
        throw new IllegalStateException("the stored name " + name + " has no posting");
      }
    }
    Collections.shuffle(stored, new Random(SHUFFLE_SEED));
    names = stored.toArray(new QNm[0]);
  }

  @TearDown(Level.Trial)
  public void tearDown() {
    if (rtx != null) {
      rtx.close();
    }
    if (session != null) {
      session.close();
    }
    if (database != null) {
      database.close();
    }
    if (databasePath != null) {
      Databases.removeDatabase(databasePath);
    }
  }

  /**
   * One range scan: a lower-bound seek for the next start key, then {@link #scanKeys} keys in
   * ascending order. Returns the node references the scan read.
   */
  @Benchmark
  public long casRangeScan() {
    final int i = scanCursor;
    scanCursor = i + 1 == scanStarts.length
        ? 0
        : i + 1;
    final Iterator<Map.Entry<CASValue, NodeReferences>> it = casReader.iteratorFrom(scanStarts[i], true);
    long references = 0;
    for (int k = scanKeys; k > 0; k--) {
      references += it.next().getValue().cardinality();
    }
    return references;
  }

  /** One scan of the path's posting: its lookup and every node key of it. Returns their sum. */
  @Benchmark
  public long pathIndexScan() {
    final NodeReferences posting = pathReader.get(pathClassReference, SearchMode.EQUAL);
    final KeySum sum = keySum;
    sum.total = 0;
    posting.forEachNodeKey(sum);
    return sum.total;
  }

  /** One point lookup of the next stored name. Returns the size of its posting. */
  @Benchmark
  public long nameIndexPointGet() {
    final int i = nameCursor;
    nameCursor = i + 1 == names.length
        ? 0
        : i + 1;
    return nameReader.get(names[i], SearchMode.EQUAL).cardinality();
  }

  /** Sums node keys; one instance per trial. */
  private static final class KeySum implements LongConsumer {
    long total;

    @Override
    public void accept(final long nodeKey) {
      total += nodeKey;
    }
  }
}
