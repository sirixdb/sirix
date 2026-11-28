package io.sirix.benchmark;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.Fixed;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * What reading a stored JSON document through a read-only cursor costs when every page is resident
 * (spec/CONV-conventions.md, CONV-305, "The document-read benchmark").
 *
 * <p>
 * The fixture is one generated document, an array of {@link #records} uniform objects of
 * {@value #NODES_PER_RECORD} nodes each, committed once per trial and read through one read-only
 * transaction. Setup scans it and resolves every node key once, so no measured move pays I/O: the
 * figures are the cursor's own cost. Every operation is one cursor move:
 * </p>
 * <ul>
 * <li>{@link #moveToNodeKey}: random access, one {@code moveTo} of a node key from a fixed-seed
 * shuffle of all keys.</li>
 * <li>{@link #firstChildRightSiblingWalk}: navigation, one move of a pre-order walk made of
 * {@code moveToFirstChild}, {@code moveToRightSibling} and {@code moveToParent} only.</li>
 * <li>{@link #descendantScan}: the full document scan, one node of a {@link DescendantAxis} from
 * the document root, restarted at the end of the document.</li>
 * </ul>
 *
 * <p>
 * Run with:
 * </p>
 *
 * <pre>
 * ./gradlew :sirix-benchmarks:jmh -Pjmh.includes='JsonDocumentReadBenchmark'
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
@State(Scope.Thread)
public class JsonDocumentReadBenchmark {

  private static final String RESOURCE = "document-read";

  /**
   * Nodes of one stored record. A field is one named node that carries its key and its value, so a
   * record is the object, its six fields, the two strings of {@code tags} and the two fields of
   * {@code address}.
   */
  static final int NODES_PER_RECORD = 11;

  /** The document root and the top-level array. */
  private static final int NODES_OUTSIDE_RECORDS = 2;

  private static final long DOCUMENT_ROOT_KEY = Fixed.DOCUMENT_NODE_KEY.getStandardProperty();

  private static final long SHUFFLE_SEED = 0x5EEDL;

  /** Records of the generated document. */
  @Param({"10000"})
  public int records;

  private Path databasePath;
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;
  private JsonNodeReadOnlyTrx rtx;

  /** Every node key except the document root's, shuffled once. */
  private long[] shuffledKeys;
  private int keyCursor;

  /** The walk's only state besides the cursor position: whether its last move went up. */
  private boolean climbed;

  private DescendantAxis scan;

  @Setup(Level.Trial)
  public void setUp() throws Exception {
    if (records < 1) {
      throw new IllegalArgumentException("records must be at least 1, got " + records);
    }
    BenchLogging.silenceRootLogger();

    databasePath = Files.createTempDirectory("sirix-jmh-document-read");
    Databases.createJsonDatabase(new DatabaseConfiguration(databasePath));
    database = Databases.openJsonDatabase(databasePath);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
    session = database.beginResourceSession(RESOURCE);
    try (JsonNodeTrx wtx = session.beginNodeTrx()) {
      // Commits implicitly: the document is revision 1.
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document(records)));
    }
    rtx = session.beginNodeReadOnlyTrx(1);

    final long expectedNodes = NODES_OUTSIDE_RECORDS + (long) NODES_PER_RECORD * records;
    final long[] keys = new long[Math.toIntExact(expectedNodes - 1)];
    int count = 0;
    rtx.moveToDocumentRoot();
    final DescendantAxis collect = new DescendantAxis(rtx);
    while (collect.hasNext()) {
      final long key = collect.nextLong();
      if (count == keys.length) {
        throw new IllegalStateException("the document has more than the expected " + expectedNodes + " nodes");
      }
      keys[count++] = key;
    }
    if (count + 1 != expectedNodes) {
      throw new IllegalStateException("the document has " + (count + 1) + " nodes, expected " + expectedNodes);
    }
    for (final long key : keys) {
      if (!rtx.moveTo(key)) {
        throw new IllegalStateException("node key " + key + " from the scan does not resolve");
      }
    }
    shuffle(keys, new SplittableRandom(SHUFFLE_SEED));
    shuffledKeys = keys;

    rtx.moveToDocumentRoot();
    scan = new DescendantAxis(rtx);
    climbed = false;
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

  /** One random-access move to the next key of the shuffled set. */
  @Benchmark
  public boolean moveToNodeKey() {
    final int i = keyCursor;
    keyCursor = i + 1 == shuffledKeys.length
        ? 0
        : i + 1;
    return rtx.moveTo(shuffledKeys[i]);
  }

  /**
   * One successful move of a pre-order walk made of first-child, right-sibling and parent moves. The
   * cursor is shared with no other method of a trial: each JMH method runs in its own fork.
   */
  @Benchmark
  public boolean firstChildRightSiblingWalk() {
    final JsonNodeReadOnlyTrx cursor = rtx;
    if (climbed && cursor.getNodeKey() == DOCUMENT_ROOT_KEY) {
      // Back at the root from below: the walk starts again.
      climbed = false;
    }
    if (!climbed && cursor.hasFirstChild()) {
      return cursor.moveToFirstChild();
    }
    if (cursor.hasRightSibling()) {
      climbed = false;
      return cursor.moveToRightSibling();
    }
    climbed = true;
    return cursor.moveToParent();
  }

  /** One node of the full document scan; the axis restarts at the root when the document ends. */
  @Benchmark
  public long descendantScan() {
    final DescendantAxis axis = scan;
    if (!axis.hasNext()) {
      // reset reuses the axis's sibling stack: no allocation per scan.
      axis.reset(DOCUMENT_ROOT_KEY);
    }
    return axis.nextLong();
  }

  /**
   * The fixture document as JSON text: a top-level array of {@code count} records. Record i has, in
   * this order, id, name, active, score, tags and address (CONV-305).
   */
  static String document(final int count) {
    final StringBuilder json = new StringBuilder(count * 160);
    json.append('[');
    for (int i = 0; i < count; i++) {
      if (i > 0) {
        json.append(',');
      }
      json.append("{\"id\":")
          .append(i)
          .append(",\"name\":\"name-")
          .append(i)
          .append("\",\"active\":")
          .append((i & 1) == 0)
          .append(",\"score\":")
          .append(i / 4)
          .append('.')
          .append((i % 4) * 25 / 10)
          .append((i % 4) * 25 % 10)
          .append(",\"tags\":[\"t")
          .append(i % 17)
          .append("\",\"t")
          .append(i % 29)
          .append("\"],\"address\":{\"city\":\"c")
          .append(i % 101)
          .append("\",\"zip\":")
          .append(i % 100_000)
          .append("}}");
    }
    return json.append(']').toString();
  }

  private static void shuffle(final long[] keys, final SplittableRandom random) {
    for (int i = keys.length - 1; i > 0; i--) {
      final int j = random.nextInt(i + 1);
      final long swap = keys[i];
      keys[i] = keys[j];
      keys[j] = swap;
    }
  }
}
