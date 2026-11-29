package io.sirix.benchmark;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.page.StorageEpochBenchmarkSupport;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.io.StorageType;
import io.sirix.node.NodeKind;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.settings.Constants;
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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * The write-path benchmarks of TXN-908 (spec/TXN-transactions-durability.md): the CONV-302 timed
 * comparison that the descendant-count implementation (CONF-110, FMT-501, TXN-901 to TXN-907) must
 * pass before it merges. Written from the specification before the implementation exists; the gate
 * that runs and judges it is {@code bundles/sirix-query/bench/descendant-counts/txn908_gate.py}
 * (see the README beside it).
 *
 * <p>
 * Each benchmark runs for JSON and XML ({@code model}) and for the configurations TXN-908 compares
 * ({@code variant}). The two arms of a run carry the same parameters, so the timed gate pairs them
 * series by series; which arm a fork is measuring is stated by {@value #ARM_PROPERTY}, which every
 * fork must receive through {@code -jvmArgsAppend}:
 *
 * <table>
 * <caption>Resource configuration per arm and variant</caption>
 * <tr>
 * <th>variant</th>
 * <th>baseline (the {@code main} commit the implementation branches from)</th>
 * <th>candidate (the implementation)</th>
 * </tr>
 * <tr>
 * <td>{@code default}</td>
 * <td>its defaults: {@code hashKind} NONE, so no counts are stored or maintained</td>
 * <td>its defaults: {@code descendantCounts} true, {@code hashKind} NONE</td>
 * </tr>
 * <tr>
 * <td>{@code countsOff}</td>
 * <td>the same as {@code default}: the baseline keeps no counts either way</td>
 * <td>{@code descendantCounts(false)}, {@code hashKind} NONE</td>
 * </tr>
 * <tr>
 * <td>{@code rolling} (bulk import only)</td>
 * <td>{@code hashKind} ROLLING</td>
 * <td>{@code hashKind} ROLLING (counts are mandatory with hashes, CONF-110)</td>
 * </tr>
 * </table>
 *
 * <p>
 * {@code ResourceConfiguration.Builder.descendantCounts(boolean)} and
 * {@code ResourceConfiguration.hasDescendantCounts()} (JAPI-112) do not exist on the baseline, so
 * they are called reflectively. A candidate fork on a build without them fails at setup with a
 * message naming the member, and so does a baseline fork on a build that already has them: such a
 * build is not the pre-implementation {@code main} TXN-908 names as the baseline.
 *
 * <p>
 * Benchmark 2 must import at least eight times the storage-epoch intent-log bound. Setup fixes
 * that bound at 512 pages through the existing test seam on both arms. The corpus holds
 * {@value #IMPORT_ITEMS} items of three record slots each (4,500,000 slots, more than
 * 8 x 512 pages x 1,024 slots per page = 4,194,304). The separate 2 GiB off-heap budget lets the
 * baseline finish its post-import hash repair, which retains modified pages until commit.
 * Increasing memory must not increase the epoch bound and turn this into an in-memory import.
 * Setup also checks the configured async-flush floor and refuses a corpus that is too small.
 *
 * <p>
 * Every operation is timed in single-shot mode with its untimed preparation in an invocation-level
 * fixture. The allocation leg uses {@link OperationAllocationProfiler} to sample total thread
 * allocation inside each operation, excluding fixture preparation (CONV-302). No assertion here is timed; correctness of counts is the business of the
 * conformance tests (TXN-901 to TXN-907).
 */
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 20)
@Measurement(iterations = 50)
@Fork(value = 1,
    jvmArgs = {"--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-modules=jdk.incubator.vector", "--enable-native-access=ALL-UNNAMED", "--enable-preview",
        "-Ddisable.single.threaded.check", "-Dsirix.allocator.maxSize=2G", "-Xms2g", "-Xmx8g"})
public class DescendantCountWriteBenchmark {

  /** Names the arm a fork measures: {@code baseline} or {@code candidate}. Required. */
  public static final String ARM_PROPERTY = "sirix.bench.txn908.arm";

  static final String BASELINE = "baseline";
  static final String CANDIDATE = "candidate";

  static final String DEFAULT = "default";
  static final String COUNTS_OFF = "countsOff";
  static final String ROLLING = "rolling";

  /** Filler objects (JSON) of three records each: about 100,000 records beside the depth-8 chain. */
  static final int JSON_FILLER_OBJECTS = 33_333;

  /** Filler elements (XML) of two counted records each (element and text). */
  static final int XML_FILLER_ELEMENTS = 50_000;

  /** Benchmark 3b: the removed subtree holds exactly this many counted records. */
  static final int SUBTREE_RECORDS = 1_000;

  /**
   * Benchmark 2: items of three record slots each (JSON: object and two members; XML: element,
   * attribute, text).
   */
  static final int IMPORT_ITEMS = 1_500_000;

  static final int IMPORT_SLOTS_PER_ITEM = 3;

  /** TXN-908 benchmark 2: the corpus is at least this many times the storage-epoch bound. */
  static final int EPOCH_BOUND_MULTIPLE = 8;

  /** Fixed on both arms independently of the memory needed by the baseline's hash repair. */
  static final int IMPORT_EPOCH_BOUND_PAGES = 512;

  private static final String RESOURCE = "doc";

  // ===== benchmark 1: single-insert commits ===============================================

  /** One scalar inserted at depth 8 of a resource holding about 100,000 records, then committed. */
  @Benchmark
  public void singleInsertCommit(final SingleInsert state) {
    final long before = OperationAllocationProfiler.begin();
    try {
      state.store.insertScalarAtDepth8AndCommit();
    } finally {
      OperationAllocationProfiler.end(before);
    }
  }

  // ===== benchmark 2: bulk import ===========================================================

  /**
   * A streaming import at least eight times the storage-epoch bound, one commit at the end.
   *
   * <p>
   * Planned (TXN-908): the ROLLING baseline arm's timed comparison is pending the separate
   * baseline bug recorded in {@code docs/postmortems/2026-11-txn908-baseline-memory.md}. On current
   * main, JSON and XML imports of 1,500,000 items exhaust the fixed 256 MiB FrameSlotAllocator
   * during post-import hash reconstruction (exit 1, no measurement). JSON also fails with
   * record-page and fragment caches reduced to 8 MiB and 4 MiB. The 2 GiB smoke runs are not
   * CONV-302/303 acceptance evidence; this remains a runnable gate definition, with no timed run
   * recorded.
   */
  @Benchmark
  @Warmup(iterations = 2)
  @Measurement(iterations = 10)
  @OutputTimeUnit(TimeUnit.MILLISECONDS)
  public void bulkImport(final BulkImport state) {
    final long before = OperationAllocationProfiler.begin();
    try {
      state.importAndCommit();
    } finally {
      OperationAllocationProfiler.end(before);
    }
  }

  // ===== benchmark 3: deletes ===============================================================

  /** One scalar at depth 8 removed, then committed. */
  @Benchmark
  public void deleteScalarCommit(final ScalarDelete state) {
    final long before = OperationAllocationProfiler.begin();
    try {
      state.store.removeAndCommit(state.victim);
    } finally {
      OperationAllocationProfiler.end(before);
    }
  }

  /** A 1,000-record subtree rooted at depth 8 removed, then committed. */
  @Benchmark
  public void deleteSubtreeCommit(final SubtreeDelete state) {
    final long before = OperationAllocationProfiler.begin();
    try {
      state.store.removeAndCommit(state.victim);
    } finally {
      OperationAllocationProfiler.end(before);
    }
  }

  // ===== states ===========================================================================

  /** A resource with the depth-8 chain and the filler, open for writing for the whole trial. */
  @State(Scope.Thread)
  public static class Document {

    @Param({"JSON", "XML"})
    public String model;

    @Param({DEFAULT, COUNTS_OFF})
    public String variant;

    Store store;

    @Setup(Level.Trial)
    public void open() throws Exception {
      store = Store.create(model, configuration(RESOURCE, variant));
      store.loadDocument();
    }

    @TearDown(Level.Trial)
    public void close() {
      store.close();
    }
  }

  /** Benchmark 1 needs no per-operation preparation. */
  @State(Scope.Thread)
  public static class SingleInsert extends Document {
  }

  /** Benchmark 3a: inserts (and commits) the scalar the timed operation removes. */
  @State(Scope.Thread)
  public static class ScalarDelete extends Document {
    long victim;

    @Setup(Level.Invocation)
    public void prepare() {
      victim = store.insertScalarAtDepth8AndCommit();
    }
  }

  /** Benchmark 3b: inserts (and commits) the 1,000-record subtree the timed operation removes. */
  @State(Scope.Thread)
  public static class SubtreeDelete extends Document {
    long victim;

    @Setup(Level.Invocation)
    public void prepare() {
      victim = store.insertSubtreeAtDepth8AndCommit();
    }
  }

  /** Benchmark 2: a fresh resource per import, the previous one removed untimed. */
  @State(Scope.Thread)
  public static class BulkImport {

    @Param({"JSON", "XML"})
    public String model;

    @Param({DEFAULT, COUNTS_OFF, ROLLING})
    public String variant;

    private Path directory;
    private String corpus;
    private int generation;
    private Store store;

    @Setup(Level.Trial)
    public void corpus() throws Exception {
      final int boundPages = StorageEpochBenchmarkSupport.setBound(IMPORT_EPOCH_BOUND_PAGES);
      requireAtLeastEightEpochBounds(boundPages);
      directory = Files.createTempDirectory("sirix-jmh-txn908-import");
      corpus = "JSON".equals(model)
          ? jsonImportCorpus()
          : xmlImportCorpus();
    }

    @Setup(Level.Invocation)
    public void freshResource() throws Exception {
      if (store != null) {
        store.close();
      }
      generation++;
      store = Store.createIn(directory.resolve("db" + generation), model, configuration(RESOURCE, variant));
    }

    void importAndCommit() {
      store.importCorpusAndCommit(corpus);
    }

    @TearDown(Level.Trial)
    public void close() {
      try {
        if (store != null) {
          store.close();
        }
      } finally {
        StorageEpochBenchmarkSupport.setBound(0);
      }
    }
  }

  // ===== configuration of the arms ==========================================================

  /**
   * The resource configuration of {@code variant} on the arm this fork measures (see the class
   * comment).
   */
  static ResourceConfiguration configuration(final String resource, final String variant) {
    final String arm = System.getProperty(ARM_PROPERTY);
    if (!BASELINE.equals(arm) && !CANDIDATE.equals(arm)) {
      throw new IllegalStateException("TXN-908: pass -D" + ARM_PROPERTY + "=baseline or =candidate to every fork "
          + "(-jvmArgsAppend), got " + arm);
    }
    if (!DEFAULT.equals(variant) && !COUNTS_OFF.equals(variant) && !ROLLING.equals(variant)) {
      throw new IllegalArgumentException("TXN-908: unknown variant " + variant);
    }
    final Method option = descendantCountsOption();
    final ResourceConfiguration.Builder builder = ResourceConfiguration.newBuilder(resource)
                                                                       .storageType(StorageType.FILE_CHANNEL)
                                                                       .hashKind(ROLLING.equals(variant)
                                                                           ? HashType.ROLLING
                                                                           : HashType.NONE);
    if (BASELINE.equals(arm)) {
      if (option != null) {
        throw new IllegalStateException("TXN-908 baseline arm: this build already has "
            + "ResourceConfiguration.Builder.descendantCounts(boolean); the baseline is the main commit the "
            + "implementation branches from, which keeps no counts on its defaults");
      }
      return builder.build();
    }
    if (option == null) {
      throw new IllegalStateException("TXN-908 candidate arm: ResourceConfiguration.Builder.descendantCounts(boolean)"
          + " (JAPI-112) is missing; this build is not the descendant-count implementation");
    }
    if (COUNTS_OFF.equals(variant)) {
      invoke(option, builder, false);
    }
    final ResourceConfiguration configuration = builder.build();
    final boolean expected = !COUNTS_OFF.equals(variant);
    final boolean actual = hasDescendantCounts(configuration);
    if (actual != expected) {
      throw new IllegalStateException("TXN-908 candidate arm, variant " + variant + ": expected descendantCounts "
          + expected + " (CONF-110 default true, false only when asked), the configuration reports " + actual);
    }
    return configuration;
  }

  private static Method descendantCountsOption() {
    try {
      return ResourceConfiguration.Builder.class.getMethod("descendantCounts", boolean.class);
    } catch (final NoSuchMethodException absent) {
      return null;
    }
  }

  private static boolean hasDescendantCounts(final ResourceConfiguration configuration) {
    try {
      return (Boolean) ResourceConfiguration.class.getMethod("hasDescendantCounts").invoke(configuration);
    } catch (final NoSuchMethodException absent) {
      throw new IllegalStateException(
          "TXN-908 candidate arm: ResourceConfiguration.hasDescendantCounts() (JAPI-112) " + "is missing", absent);
    } catch (final IllegalAccessException | InvocationTargetException failure) {
      throw new IllegalStateException(failure);
    }
  }

  private static void invoke(final Method method, final Object target, final Object argument) {
    try {
      method.invoke(target, argument);
    } catch (final IllegalAccessException | InvocationTargetException failure) {
      throw new IllegalStateException("TXN-908: " + method + " failed", failure);
    }
  }

  // ===== corpora ============================================================================

  /**
   * JSON: the depth-8 chain first, then the filler. The insertion target is the inner array at depth
   * 7.
   */
  static String jsonDocument() {
    final StringBuilder json = new StringBuilder(JSON_FILLER_OBJECTS * 24);
    // JSON_DOCUMENT(0) > ARRAY(1) > OBJECT(2) > d3(3) > d4(4) > d5(5) > d6(6) > ARRAY(7) > scalar(8)
    json.append("[{\"d3\":{\"d4\":{\"d5\":{\"d6\":[[]]}}}}");
    for (int i = 0; i < JSON_FILLER_OBJECTS; i++) {
      json.append(",{\"a\":").append(i).append(",\"b\":").append(i).append('}');
    }
    return json.append(']').toString();
  }

  /** XML: the depth-8 chain first, then the filler. The insertion target is {@code d7} at depth 7. */
  static String xmlDocument() {
    final StringBuilder xml = new StringBuilder(XML_FILLER_ELEMENTS * 12);
    // XML_DOCUMENT(0) > r(1) > d2(2) > ... > d7(7) > comment(8)
    xml.append("<r><d2><d3><d4><d5><d6><d7/></d6></d5></d4></d3></d2>");
    for (int i = 0; i < XML_FILLER_ELEMENTS; i++) {
      xml.append("<f>t</f>");
    }
    return xml.append("</r>").toString();
  }

  /** A JSON object of exactly {@value #SUBTREE_RECORDS} records: the object and 999 fused members. */
  static String jsonSubtree() {
    final StringBuilder json = new StringBuilder(SUBTREE_RECORDS * 10).append('{');
    for (int i = 0; i < SUBTREE_RECORDS - 1; i++) {
      json.append(i == 0
          ? ""
          : ",").append("\"k").append(i).append("\":").append(i);
    }
    return json.append('}').toString();
  }

  /** An XML element holding 999 comments: exactly {@value #SUBTREE_RECORDS} counted records. */
  static String xmlSubtree() {
    return "<s>" + "<!--c-->".repeat(SUBTREE_RECORDS - 1) + "</s>";
  }

  static String jsonImportCorpus() {
    final StringBuilder json = new StringBuilder(IMPORT_ITEMS * 24).append('[');
    for (int i = 0; i < IMPORT_ITEMS; i++) {
      json.append(i == 0
          ? ""
          : ",").append("{\"a\":").append(i).append(",\"b\":\"v\"}");
    }
    return json.append(']').toString();
  }

  static String xmlImportCorpus() {
    final StringBuilder xml = new StringBuilder(IMPORT_ITEMS * 20).append("<r>");
    for (int i = 0; i < IMPORT_ITEMS; i++) {
      xml.append("<e a=\"").append(i).append("\">t</e>");
    }
    return xml.append("</r>").toString();
  }

  /** Refuses a corpus smaller than eight configured storage-epoch bounds. */
  static void requireAtLeastEightEpochBounds(final long boundPages) {
    final long corpusPages = (long) IMPORT_ITEMS * IMPORT_SLOTS_PER_ITEM / Constants.NDP_NODE_COUNT;
    if (corpusPages < EPOCH_BOUND_MULTIPLE * boundPages) {
      throw new IllegalStateException("TXN-908 benchmark 2: the corpus fills " + corpusPages
          + " record pages, fewer than " + EPOCH_BOUND_MULTIPLE + " x the storage-epoch bound of " + boundPages
          + " pages; lower sirix.asyncFlush.maxLogEntries to at most " + IMPORT_EPOCH_BOUND_PAGES);
    }
  }

  // ===== the two models ===================================================================

  /** One open database, resource session and writer of either model. */
  abstract static class Store implements AutoCloseable {
    final Path directory;
    long target;

    Store(final Path directory) {
      this.directory = directory;
    }

    static Store create(final String model, final ResourceConfiguration configuration) throws Exception {
      return createIn(Files.createTempDirectory("sirix-jmh-txn908").resolve("db"), model, configuration);
    }

    static Store createIn(final Path directory, final String model, final ResourceConfiguration configuration) {
      return switch (model) {
        case "JSON" -> new JsonStore(directory, configuration);
        case "XML" -> new XmlStore(directory, configuration);
        default -> throw new IllegalArgumentException("TXN-908: unknown model " + model);
      };
    }

    /** Loads the depth-8 chain and the filler, commits, and remembers the depth-7 target. */
    abstract void loadDocument();

    /** Inserts one scalar as the first child of the depth-7 target and commits; returns its key. */
    abstract long insertScalarAtDepth8AndCommit();

    /**
     * Inserts the 1,000-record subtree as the first child of the depth-7 target and commits; returns
     * its root.
     */
    abstract long insertSubtreeAtDepth8AndCommit();

    /** Removes the subtree rooted at {@code key} and commits. */
    abstract void removeAndCommit(long key);

    /** Imports the corpus as the first child of the document root, then commits once. */
    abstract void importCorpusAndCommit(String corpus);

    static void require(final boolean condition, final String what) {
      if (!condition) {
        throw new IllegalStateException("TXN-908 fixture: " + what);
      }
    }

    @Override
    public abstract void close();
  }

  static final class JsonStore extends Store {
    private final Database<JsonResourceSession> database;
    private final JsonResourceSession session;
    private final JsonNodeTrx writer;

    JsonStore(final Path directory, final ResourceConfiguration configuration) {
      super(directory);
      Databases.createJsonDatabase(new DatabaseConfiguration(directory));
      database = Databases.openJsonDatabase(directory);
      database.createResource(configuration);
      session = database.beginResourceSession(configuration.getName());
      writer = session.beginNodeTrx(AfterCommitState.KEEP_OPEN);
    }

    @Override
    void loadDocument() {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(jsonDocument()), JsonNodeTrx.Commit.NO);
      writer.commit();
      writer.moveToDocumentRoot();
      require(writer.moveToFirstChild() && writer.moveToFirstChild(), "the outer array holds the chain object");
      for (int depth = 3; depth <= 7; depth++) {
        require(writer.moveToFirstChild(), "the chain reaches depth " + depth);
      }
      require(writer.getKind() == NodeKind.ARRAY, "the depth-7 target is a plain array, was " + writer.getKind());
      target = writer.getNodeKey();
    }

    @Override
    long insertScalarAtDepth8AndCommit() {
      require(writer.moveTo(target), "the depth-7 target exists");
      writer.insertNumberValueAsFirstChild(42);
      final long key = writer.getNodeKey();
      writer.commit();
      return key;
    }

    @Override
    long insertSubtreeAtDepth8AndCommit() {
      require(writer.moveTo(target), "the depth-7 target exists");
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(jsonSubtree()), JsonNodeTrx.Commit.NO);
      require(writer.moveTo(target) && writer.moveToFirstChild(), "the subtree was inserted");
      final long key = writer.getNodeKey();
      writer.commit();
      return key;
    }

    @Override
    void removeAndCommit(final long key) {
      require(writer.moveTo(key), "the record to remove exists");
      writer.remove();
      writer.commit();
    }

    @Override
    void importCorpusAndCommit(final String corpus) {
      writer.moveToDocumentRoot();
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(corpus), JsonNodeTrx.Commit.NO);
      writer.commit();
    }

    @Override
    public void close() {
      writer.close();
      session.close();
      database.close();
      Databases.removeDatabase(directory);
    }
  }

  static final class XmlStore extends Store {
    private final Database<XmlResourceSession> database;
    private final XmlResourceSession session;
    private final XmlNodeTrx writer;

    XmlStore(final Path directory, final ResourceConfiguration configuration) {
      super(directory);
      Databases.createXmlDatabase(new DatabaseConfiguration(directory));
      database = Databases.openXmlDatabase(directory);
      database.createResource(configuration);
      session = database.beginResourceSession(configuration.getName());
      writer = session.beginNodeTrx(AfterCommitState.KEEP_OPEN);
    }

    @Override
    void loadDocument() {
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xmlDocument()), XmlNodeTrx.Commit.No);
      writer.commit();
      writer.moveToDocumentRoot();
      require(writer.moveToFirstChild(), "the root element exists");
      for (int depth = 2; depth <= 7; depth++) {
        require(writer.moveToFirstChild(), "the chain reaches depth " + depth);
      }
      require(new QNm("d7").equals(writer.getName()), "the depth-7 target is d7, was " + writer.getName());
      target = writer.getNodeKey();
    }

    @Override
    long insertScalarAtDepth8AndCommit() {
      require(writer.moveTo(target), "the depth-7 target exists");
      // A comment is a counted leaf that never merges with a neighbour (text would, TXN-902).
      writer.insertCommentAsFirstChild("s");
      final long key = writer.getNodeKey();
      writer.commit();
      return key;
    }

    @Override
    long insertSubtreeAtDepth8AndCommit() {
      require(writer.moveTo(target), "the depth-7 target exists");
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xmlSubtree()), XmlNodeTrx.Commit.No);
      require(writer.moveTo(target) && writer.moveToFirstChild(), "the subtree was inserted");
      final long key = writer.getNodeKey();
      writer.commit();
      return key;
    }

    @Override
    void removeAndCommit(final long key) {
      require(writer.moveTo(key), "the record to remove exists");
      writer.remove();
      writer.commit();
    }

    @Override
    void importCorpusAndCommit(final String corpus) {
      writer.moveToDocumentRoot();
      writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(corpus), XmlNodeTrx.Commit.No);
      writer.commit();
    }

    @Override
    public void close() {
      writer.close();
      session.close();
      database.close();
      Databases.removeDatabase(directory);
    }
  }
}
