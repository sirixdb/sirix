/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.shredder.JsonShredder;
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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Point reads and commits under a parent page that has every slot in use and whose children carry
 * the longest fragment lists the restore window allows. It is the timed leg for the stored form of
 * child references (issue 1395): the form changes how many bytes a cold read of that parent fetches
 * and decodes, and how many a commit writes for it. It uses only API that both forms have, so the
 * same source is built against either.
 *
 * <p>
 * The store is an array of {@link Store#objects} objects, committed {@code window + 6} times; every
 * commit changes a string in every leaf page. It is built once under the directory named by
 * {@code -Dsirix.parentBench.dir} and reused by later processes, so a driver can evict its files
 * from the operating system's cache before a cold process. Without the property it is built in a
 * temporary directory and removed with the process.
 * </p>
 *
 * <ul>
 * <li>{@link #coldOpenPointRead}: open the store, read one node, close. In a fresh process behind
 * an eviction, with {@code -bm ss -wi 0 -i 1}, it is the cold read.</li>
 * <li>{@link #uncachedPointRead}: the same in a warm process whose page caches are emptied before
 * every invocation: every page of the path is fetched and decoded again.</li>
 * <li>{@link #warmPointRead}: a read through pages that are cached and decoded.</li>
 * <li>{@link #commit}: change one string and commit, on a copy of the store.</li>
 * </ul>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1,
    jvmArgs = {"--add-modules=jdk.incubator.vector", "--enable-preview", "--enable-native-access=ALL-UNNAMED"})
public class ParentPageReadBenchmark {

  private static final String RESOURCE = "resource";

  private static final String READY = "ready";

  /** Every commit changes the string of each object at a multiple of this; a leaf holds more. */
  private static final int STRIDE = 100;

  /** The store, without an open handle. */
  @State(Scope.Benchmark)
  public static class Store {

    /** Restore window; the children of a parent then carry up to {@code window - 1} fragments. */
    @Param({"3", "32"})
    public int window;

    /** Objects of the array; 360,000 give more than 1,024 leaf pages. */
    @Param({"360000"})
    public int objects;

    @Param({"SLIDING_SNAPSHOT"})
    public String versioning;

    Path path;

    long maxNodeKey;

    private Path temporary;

    @Setup(Level.Trial)
    public void locate() throws IOException {
      final String directory = System.getProperty("sirix.parentBench.dir");
      final Path root;
      if (directory == null) {
        temporary = Files.createTempDirectory("parent-bench");
        root = temporary;
      } else {
        root = Path.of(directory);
        Files.createDirectories(root);
      }
      path = root.resolve("w" + window + "-" + versioning + "-" + objects);
      final Path ready = root.resolve(path.getFileName() + "." + READY);
      if (!Files.exists(ready)) {
        deleteRecursively(path);
        build(path, VersioningType.valueOf(versioning), window, objects);
        Databases.clearGlobalCaches();
        try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
            JsonResourceSession session = database.beginResourceSession(RESOURCE);
            JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
          Files.writeString(ready, Long.toString(rtx.getMaxNodeKey()));
        }
        Databases.clearGlobalCaches();
      }
      // Read from the marker, so that locating the store touches no page of it.
      maxNodeKey = Long.parseLong(Files.readString(ready).trim());
    }

    @TearDown(Level.Trial)
    public void remove() throws IOException {
      if (temporary != null) {
        deleteRecursively(temporary);
      }
    }
  }

  /** The store with an open read-only transaction on its last revision. */
  @State(Scope.Benchmark)
  public static class OpenStore {

    private Database<JsonResourceSession> database;

    private JsonResourceSession session;

    JsonNodeReadOnlyTrx rtx;

    long maxNodeKey;

    long next;

    @Setup(Level.Trial)
    public void open(final Store store) {
      database = Databases.openJsonDatabase(store.path);
      session = database.beginResourceSession(RESOURCE);
      rtx = session.beginNodeReadOnlyTrx();
      maxNodeKey = store.maxNodeKey;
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

    private Path copy;

    private Database<JsonResourceSession> database;

    private JsonResourceSession session;

    JsonNodeTrx wtx;

    long target;

    long commits;

    @Setup(Level.Trial)
    public void open(final Store store) throws IOException {
      copy = Files.createTempDirectory(store.path.getParent(), "commit-copy");
      try (Stream<Path> files = Files.walk(store.path)) {
        for (final Path file : (Iterable<Path>) files::iterator) {
          final Path destination = copy.resolve(store.path.relativize(file).toString());
          if (Files.isDirectory(file)) {
            Files.createDirectories(destination);
          } else {
            Files.copy(file, destination);
          }
        }
      }
      database = Databases.openJsonDatabase(copy);
      session = database.beginResourceSession(RESOURCE);
      wtx = session.beginNodeTrx();
      moveToArray(wtx);
      if (!wtx.moveToFirstChild()) {
        throw new IllegalStateException("the array has no object");
      }
      moveToString(wtx);
      target = wtx.getNodeKey();
    }

    @TearDown(Level.Trial)
    public void close() throws IOException {
      wtx.close();
      session.close();
      database.close();
      Databases.clearGlobalCaches();
      deleteRecursively(copy);
    }
  }

  /** Open the store, read one node, close. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 0)
  @Measurement(iterations = 1)
  public long coldOpenPointRead(final Store store) {
    return openAndRead(store, 0);
  }

  /** Open the store and read one node with no page of it cached in the process. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 300)
  @Measurement(iterations = 1500)
  public long uncachedPointRead(final Store store, final EmptyCaches caches) {
    return openAndRead(store, caches.next++);
  }

  /** Read one node through cached pages. */
  @Benchmark
  public long warmPointRead(final OpenStore store) {
    final JsonNodeReadOnlyTrx rtx = store.rtx;
    rtx.moveTo(nodeKey(store.next++, store.maxNodeKey));
    return rtx.getNodeKey();
  }

  /** Change one string and commit: the path of one leaf page is written again. */
  @Benchmark
  @BenchmarkMode(Mode.SingleShotTime)
  @Warmup(iterations = 100)
  @Measurement(iterations = 400)
  public long commit(final WritableCopy store) {
    final JsonNodeTrx wtx = store.wtx;
    wtx.moveTo(store.target);
    wtx.setStringValue((store.commits++ & 1) == 0
        ? "even"
        : "odd");
    wtx.commit();
    return wtx.getRevisionNumber();
  }

  private static long openAndRead(final Store store, final long read) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(store.path);
        JsonResourceSession session = database.beginResourceSession(RESOURCE);
        JsonNodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
      if (!rtx.moveTo(nodeKey(read, store.maxNodeKey))) {
        throw new IllegalStateException("the store misses a node");
      }
      return rtx.getNodeKey();
    }
  }

  /** The {@code read}-th node key of a fixed sequence spread over the document. */
  private static long nodeKey(final long read, final long maxNodeKey) {
    return 1 + ((read + 1) * 0x9E3779B97F4A7C15L >>> 1) % maxNodeKey;
  }

  private static void build(final Path path, final VersioningType versioning, final int window, final int objects) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      // The storage is named because its default differs between platforms.
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .build());
      try (JsonResourceSession session = database.beginResourceSession(RESOURCE);
          JsonNodeTrx wtx = session.beginNodeTrx()) {
        final StringBuilder json = new StringBuilder(objects * 24).append('[');
        for (int index = 0; index < objects; index++) {
          json.append(index == 0
              ? ""
              : ",").append("{\"p\":").append(index).append(",\"q\":\"s").append(index).append("\"}");
        }
        wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.append(']').toString()),
            JsonNodeTrx.Commit.NO);
        wtx.commit();
        for (int revision = 2; revision <= window + 6; revision++) {
          moveToArray(wtx);
          boolean more = wtx.moveToFirstChild();
          for (int position = 0; more; position++) {
            if (position % STRIDE == 0) {
              final long object = wtx.getNodeKey();
              moveToString(wtx);
              wtx.setStringValue("r" + revision);
              wtx.moveTo(object);
            }
            more = wtx.moveToRightSibling();
          }
          wtx.commit();
        }
      }
    }
  }

  private static void moveToArray(final JsonNodeReadOnlyTrx trx) {
    trx.moveToDocumentRoot();
    if (!trx.moveToFirstChild()) {
      throw new IllegalStateException("the document is empty");
    }
  }

  /** From an object, move to the string value of its field {@code q}. */
  private static void moveToString(final JsonNodeReadOnlyTrx trx) {
    boolean found = trx.moveToFirstChild();
    while (found && !"q".equals(trx.getName().getLocalName())) {
      found = trx.moveToRightSibling();
    }
    if (!found) {
      throw new IllegalStateException("the object has no field q");
    }
    if (!trx.isStringValue() && !trx.moveToFirstChild()) {
      throw new IllegalStateException("the field q has no value");
    }
  }

  private static void deleteRecursively(final Path root) throws IOException {
    if (!Files.exists(root)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(root)) {
      paths.sorted((left, right) -> right.compareTo(left)).forEach(path -> {
        try {
          Files.delete(path);
        } catch (final IOException failure) {
          throw new UncheckedIOException(failure);
        }
      });
    }
  }
}
