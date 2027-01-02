/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.axis.temporal.AllTimeAxis;
import io.sirix.index.IndexType;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.settings.VersioningType;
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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * Reads and commits that touch the node-history index (FMT-241), over stores of the shapes in
 * {@link NodeHistoryStores.Shape}. It uses only API that both forms of the history page have, so
 * the same source is built against either. {@code scripts/node-history-timing.sh} pairs two builds.
 *
 * <p>
 * The stores are built once below {@code -Dsirix.historyBench.dir} and reused by later processes,
 * so a driver can evict their files from the operating system's cache before a cold process.
 * Without the property they are built in a temporary directory and removed with the process.
 * </p>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class NodeHistoryBenchmark {

  /** The nodes of one range read: four pages of the index. */
  static final int RANGE = 4_096;

  /** The records that {@link #commitMany} changes. */
  static final int MANY = 200;

  /** The store, without an open handle. */
  @State(Scope.Benchmark)
  public static class Store {

    @Param({"READINGS", "ALTERNATING", "MIXED", "COUNTERS", "HISTORIES", "SHARED", "BURSTS"})
    public String shape;

    /** Members of the array. */
    @Param({"300000"})
    public int size;

    int members;

    @Param({"SLIDING_SNAPSHOT"})
    public String versioning;

    NodeHistoryStores.Shape history;

    Path root;

    Path path;

    private boolean temporary;

    @Setup(Level.Trial)
    public void locate() throws IOException {
      BenchLogging.silenceRootLogger();
      final String directory = System.getProperty("sirix.historyBench.dir");
      temporary = directory == null;
      root = temporary
          ? Files.createTempDirectory("history-bench")
          : Path.of(directory);
      history = NodeHistoryStores.Shape.valueOf(shape);
      members = history.members(size);
      path = NodeHistoryStores.locate(root, history, size, VersioningType.valueOf(versioning));
    }

    @TearDown(Level.Trial)
    public void remove() throws IOException {
      if (temporary) {
        NodeHistoryStores.delete(root);
      }
    }
  }

  /** The store with an open read-only transaction. */
  @State(Scope.Benchmark)
  public static class OpenStore {

    /** The revision that is read: the load, or the newest one. */
    @Param({"FIRST", "LAST"})
    public String revision;

    private Database<JsonResourceSession> database;

    JsonResourceSession session;

    JsonNodeReadOnlyTrx rtx;

    long first;

    long next;

    @Setup(Level.Trial)
    public void open(final Store store) {
      database = Databases.openJsonDatabase(store.path);
      session = database.beginResourceSession(NodeHistoryStores.RESOURCE);
      rtx = beginAt(session, revision);
      first = NodeHistoryStores.firstMember(rtx);
    }

    @TearDown(Level.Trial)
    public void close() {
      rtx.close();
      session.close();
      database.close();
    }
  }

  /** The page caches of the process, emptied before every invocation. */
  @State(Scope.Benchmark)
  public static class EmptyCaches {

    long next;

    @Setup(Level.Invocation)
    public void empty() {
      Databases.clearGlobalCaches();
    }
  }

  /** A copy of the store with an open write transaction, so that commits leave the store as built. */
  @State(Scope.Benchmark)
  public static class WritableCopy {

    Path copy;

    private Database<JsonResourceSession> database;

    private JsonResourceSession session;

    JsonNodeTrx wtx;

    long first;

    long next;

    @Setup(Level.Trial)
    public void open(final Store store) throws IOException {
      copy = Files.createTempDirectory(store.root, "commit-copy");
      NodeHistoryStores.copy(store.path, copy);
      database = Databases.openJsonDatabase(copy);
      session = database.beginResourceSession(NodeHistoryStores.RESOURCE);
      wtx = session.beginNodeTrx();
      first = NodeHistoryStores.firstMember(wtx);
    }

    @TearDown(Level.Trial)
    public void close() throws IOException {
      wtx.close();
      session.close();
      database.close();
      Databases.clearGlobalCaches();
      NodeHistoryStores.delete(copy);
    }
  }

  /** A resource without content for every load. */
  @State(Scope.Benchmark)
  public static class EmptyResource {

    Path path;

    String json;

    private Database<JsonResourceSession> database;

    private JsonResourceSession session;

    JsonNodeTrx wtx;

    @Setup(Level.Trial)
    public void text(final Store store) {
      json = store.history.json(store.members);
    }

    @Setup(Level.Invocation)
    public void open(final Store store) throws IOException {
      path = Files.createTempDirectory(store.root, "load").resolve("db");
      NodeHistoryStores.create(path, VersioningType.valueOf(store.versioning));
      database = Databases.openJsonDatabase(path);
      session = database.beginResourceSession(NodeHistoryStores.RESOURCE);
      wtx = session.beginNodeTrx();
    }

    @TearDown(Level.Invocation)
    public void close() throws IOException {
      wtx.close();
      session.close();
      database.close();
      Databases.clearGlobalCaches();
      NodeHistoryStores.delete(path.getParent());
    }
  }

  // ------------------------------------------------------------------------------------- reads

  /** The history of one node through cached pages. */
  @Benchmark
  @OutputTimeUnit(TimeUnit.NANOSECONDS)
  public int pointRead(final OpenStore open, final Store store) {
    return history(open.rtx, store.history.numberKey(open.first, store.members, open.next++)).length;
  }

  /** The histories of {@link #RANGE} neighbours through cached pages. */
  @Benchmark
  public long rangeRead(final OpenStore open, final Store store) {
    final long from = open.first + open.next++ * RANGE % Math.max(store.members - RANGE, 1);
    return countChanges(open.rtx, from, from + RANGE);
  }

  /** The number of changes over all nodes, through cached pages. */
  @Benchmark
  public long countAll(final OpenStore open) {
    return countChanges(open.rtx, 0, open.rtx.getMaxNodeKey() + 1);
  }

  /** The changes of one node as the session answers them, with a storage reader of its own. */
  @Benchmark
  public int changeRevisions(final OpenStore open, final Store store) {
    return open.session.getRecordChangeRevisions(
        store.history.numberKey(open.first, store.members, open.next++)).length;
  }

  /** One node in all revisions: the temporal axis starts with the node's history. */
  @Benchmark
  public long allTimes(final OpenStore open, final Store store) {
    open.rtx.moveTo(store.history.numberKey(open.first, store.members, open.next++));
    long sum = 0;
    final var axis = new AllTimeAxis<>(open.session, open.rtx);
    while (axis.hasNext()) {
      try (JsonNodeReadOnlyTrx rtx = axis.next()) {
        sum += rtx.getNumberValue().longValue();
      }
    }
    return sum;
  }

  /**
   * All nodes of the document: record pages share code with the history pages and must not change.
   */
  @Benchmark
  public long documentScan(final OpenStore open) {
    open.rtx.moveToDocumentRoot();
    long sum = 0;
    for (final var axis = new DescendantAxis(open.rtx); axis.hasNext();) {
      sum += axis.nextLong();
    }
    return sum;
  }

  /** Open the store and read one history, with no page of it cached in the process. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 300)
  @Measurement(iterations = 1500)
  public int uncachedPointRead(final Store store, final EmptyCaches caches) {
    return openAndRead(store, "LAST", caches.next++);
  }

  /** Open the store and count all changes, with no page of it cached in the process. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 10)
  @Measurement(iterations = 20)
  public long uncachedCountAll(final Store store, final EmptyCaches caches) {
    return openAndCount(store, "LAST");
  }

  /** The first history that a fresh process reads. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 0)
  @Measurement(iterations = 1)
  public int coldPointRead(final Store store) {
    return openAndRead(store, "LAST", 0);
  }

  /** The first count over all histories in a fresh process. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 0)
  @Measurement(iterations = 1)
  public long coldCountAll(final Store store) {
    return openAndCount(store, "LAST");
  }

  // ------------------------------------------------------------------------------------- commits

  /** Change one number and commit: one page of the index is read, unpacked and written. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 200)
  @Measurement(iterations = 600)
  public long commitOne(final WritableCopy copy, final Store store) {
    return change(copy, store, 1);
  }

  /** Change {@link #MANY} numbers in different places and commit. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 30)
  @Measurement(iterations = 60)
  public long commitMany(final WritableCopy copy, final Store store) {
    return change(copy, store, MANY);
  }

  /** Load the document into an empty resource and commit. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 4)
  @Measurement(iterations = 6)
  public long bulkLoad(final EmptyResource resource) {
    NodeHistoryStores.load(resource.wtx, resource.json);
    return resource.wtx.getRevisionNumber();
  }

  // ------------------------------------------------------------------------------------- shared

  private static long change(final WritableCopy copy, final Store store, final int numbers) {
    for (int i = 0; i < numbers; i++) {
      final long change = copy.next++;
      NodeHistoryStores.setNumber(copy.wtx, store.history.numberKey(copy.first, store.members, change),
          200_000 + (int) (change % 1_000));
    }
    copy.wtx.commit();
    return copy.wtx.getRevisionNumber();
  }

  static JsonNodeReadOnlyTrx beginAt(final JsonResourceSession session, final String revision) {
    return "FIRST".equals(revision)
        ? session.beginNodeReadOnlyTrx(1)
        : session.beginNodeReadOnlyTrx();
  }

  static int[] history(final JsonNodeReadOnlyTrx rtx, final long nodeKey) {
    final DataRecord history = rtx.getStorageEngineReader().getRecord(nodeKey, IndexType.RECORD_TO_REVISIONS, 0);
    return history instanceof final RevisionReferencesNode revisions
        ? revisions.getRevisions()
        : NO_HISTORY;
  }

  private static final int[] NO_HISTORY = {};

  static long countChanges(final JsonNodeReadOnlyTrx rtx, final long from, final long to) {
    long changes = 0;
    for (long key = from; key < to; key++) {
      changes += history(rtx, key).length;
    }
    return changes;
  }

  private static int openAndRead(final Store store, final String revision, final long read) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store.path);
        JsonResourceSession session = database.beginResourceSession(NodeHistoryStores.RESOURCE);
        JsonNodeReadOnlyTrx rtx = beginAt(session, revision)) {
      // The array and its first member have the keys 1 and 2; no page of the document is read for them.
      return history(rtx, store.history.numberKey(2, store.members, read)).length;
    }
  }

  private static long openAndCount(final Store store, final String revision) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store.path);
        JsonResourceSession session = database.beginResourceSession(NodeHistoryStores.RESOURCE);
        JsonNodeReadOnlyTrx rtx = beginAt(session, revision)) {
      return countChanges(rtx, 0, rtx.getMaxNodeKey() + 1);
    }
  }
}
