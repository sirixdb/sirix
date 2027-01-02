/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;

import java.io.Closeable;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.CompilationMXBean;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Runs one operation of {@link NodeHistoryBenchmark} or {@link NodeHistoryPageBenchmark} a fixed
 * number of times between two marks, so that {@code perf stat --control fifo:...} counts these and
 * neither the JVM's start nor the warm-up. Prints the bytes that all threads allocated, for a
 * commit the bytes it wrote to the data file, and the milliseconds of JIT compilation that were
 * counted too.
 *
 * <p>
 * The work of the JIT compiler counts like any other. An operation that leaves its store as it was
 * is therefore warmed up again until a whole warm-up passes without compilation. A commit is not:
 * both arms must have made the same number of them.
 * </p>
 *
 * <p>
 * Usage: {@code NodeHistoryCountMain <operation> <shape> <size> <warm-up operations> <operations>
 * [<control pipe> <acknowledgement pipe>]}.
 * </p>
 */
public final class NodeHistoryCountMain {

  /** One operation with what it needs; closing removes it. */
  private interface Operation extends Closeable {
    long run() throws IOException;

    /** What is done before every operation and not counted; only for operations that count alone. */
    default void prepare() throws IOException {}

    default boolean countsAlone() {
      return false;
    }

    /** The directory whose growth a commit is charged with, or {@code null}. */
    default Path grows() {
      return null;
    }

    @Override
    default void close() throws IOException {}
  }

  /** Warm-ups after which the count starts even if the JIT compiler still works. */
  private static final int MAX_WARMUPS = 20;

  private static final CompilationMXBean COMPILER = ManagementFactory.getCompilationMXBean();

  private static volatile long sink;

  private NodeHistoryCountMain() {}

  /** Entry point. */
  public static void main(final String[] args) throws IOException {
    BenchLogging.silenceRootLogger();
    final int warmup = Integer.parseInt(args[3]);
    final int operations = Integer.parseInt(args[4]);
    try (Operation operation = create(args[0], args[1], Integer.parseInt(args[2]));
        OutputStream control = args.length > 5
            ? new FileOutputStream(args[5])
            : OutputStream.nullOutputStream();
        InputStream acknowledgement = args.length > 5
            ? new FileInputStream(args[6])
            : null) {
      final Path grows = operation.grows();
      long result = 0;
      long compiledBefore;
      int warmups = 0;
      do {
        compiledBefore = COMPILER.getTotalCompilationTime();
        for (int i = 0; i < warmup; i++) {
          operation.prepare();
          result += operation.run();
        }
        warmups++;
      } while (grows == null && warmups < MAX_WARMUPS && COMPILER.getTotalCompilationTime() != compiledBefore);
      final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
      final long bytesBefore = grows == null
          ? 0
          : NodeHistoryStores.storedBytes(grows);
      long allocated = 0;
      compiledBefore = COMPILER.getTotalCompilationTime();
      if (operation.countsAlone()) {
        for (int i = 0; i < operations; i++) {
          operation.prepare();
          final long before = threads.getTotalThreadAllocatedBytes();
          mark("enable", control, acknowledgement);
          result += operation.run();
          mark("disable", control, acknowledgement);
          allocated += threads.getTotalThreadAllocatedBytes() - before;
        }
      } else {
        final long before = threads.getTotalThreadAllocatedBytes();
        mark("enable", control, acknowledgement);
        for (int i = 0; i < operations; i++) {
          result += operation.run();
        }
        mark("disable", control, acknowledgement);
        allocated = threads.getTotalThreadAllocatedBytes() - before;
      }
      final long compiled = COMPILER.getTotalCompilationTime() - compiledBefore;
      sink = result;
      final long grown = grows == null
          ? 0
          : NodeHistoryStores.storedBytes(grows) - bytesBefore;
      System.out.println("counted operations=" + operations + " allocated=" + allocated + " grown=" + grown
          + " compiled=" + compiled + " warmups=" + warmups);
    }
  }

  private static void mark(final String command, final OutputStream control, final InputStream acknowledgement)
      throws IOException {
    if (acknowledgement != null) {
      control.write((command + '\n').getBytes(StandardCharsets.US_ASCII));
      control.flush();
      int read;
      do {
        read = acknowledgement.read();
        if (read < 0) {
          throw new IOException("perf closed its acknowledgement pipe");
        }
      } while (read != '\n');
    }
  }

  private static Operation create(final String name, final String shape, final int size) throws IOException {
    if (name.endsWith("Page")) {
      return pageOperation(name, shape);
    }
    final NodeHistoryBenchmark benchmark = new NodeHistoryBenchmark();
    final NodeHistoryBenchmark.Store store = new NodeHistoryBenchmark.Store();
    store.shape = shape;
    store.size = size;
    store.versioning = System.getProperty("sirix.historyBench.versioning", "SLIDING_SNAPSHOT");
    store.locate();
    return switch (name) {
      case "commitOne", "commitMany" -> commitOperation(name, benchmark, store);
      case "bulkLoad" -> loadOperation(benchmark, store);
      case "uncachedPointRead", "uncachedCountAll" -> uncachedOperation(name, benchmark, store);
      default -> readOperation(name, benchmark, store);
    };
  }

  private static Operation readOperation(final String name, final NodeHistoryBenchmark benchmark,
      final NodeHistoryBenchmark.Store store) throws IOException {
    final boolean firstRevision = name.endsWith("First");
    final String read = firstRevision
        ? name.substring(0, name.length() - "First".length())
        : name;
    final NodeHistoryBenchmark.OpenStore open = new NodeHistoryBenchmark.OpenStore();
    open.revision = firstRevision
        ? "FIRST"
        : "LAST";
    open.open(store);
    return new Operation() {
      @Override
      public long run() {
        return switch (read) {
          case "pointRead" -> benchmark.pointRead(open, store);
          case "rangeRead" -> benchmark.rangeRead(open, store);
          case "countAll" -> benchmark.countAll(open);
          case "changeRevisions" -> benchmark.changeRevisions(open, store);
          case "allTimes" -> benchmark.allTimes(open, store);
          case "documentScan" -> benchmark.documentScan(open);
          default -> throw new IllegalArgumentException("no operation " + name);
        };
      }

      @Override
      public void close() throws IOException {
        open.close();
        store.remove();
      }
    };
  }

  private static Operation uncachedOperation(final String name, final NodeHistoryBenchmark benchmark,
      final NodeHistoryBenchmark.Store store) {
    final NodeHistoryBenchmark.EmptyCaches caches = new NodeHistoryBenchmark.EmptyCaches();
    return new Operation() {
      @Override
      public void prepare() {
        caches.empty();
      }

      @Override
      public boolean countsAlone() {
        return true;
      }

      @Override
      public long run() {
        return "uncachedPointRead".equals(name)
            ? benchmark.uncachedPointRead(store, caches)
            : benchmark.uncachedCountAll(store, caches);
      }

      @Override
      public void close() throws IOException {
        store.remove();
      }
    };
  }

  private static Operation commitOperation(final String name, final NodeHistoryBenchmark benchmark,
      final NodeHistoryBenchmark.Store store) throws IOException {
    final NodeHistoryBenchmark.WritableCopy copy = new NodeHistoryBenchmark.WritableCopy();
    copy.open(store);
    return new Operation() {
      @Override
      public long run() {
        return "commitOne".equals(name)
            ? benchmark.commitOne(copy, store)
            : benchmark.commitMany(copy, store);
      }

      @Override
      public Path grows() {
        return copy.copy;
      }

      @Override
      public void close() throws IOException {
        copy.close();
        store.remove();
      }
    };
  }

  private static Operation loadOperation(final NodeHistoryBenchmark benchmark, final NodeHistoryBenchmark.Store store) {
    final NodeHistoryBenchmark.EmptyResource resource = new NodeHistoryBenchmark.EmptyResource();
    resource.text(store);
    return new Operation() {
      @Override
      public void prepare() throws IOException {
        close();
        resource.open(store);
      }

      @Override
      public boolean countsAlone() {
        return true;
      }

      @Override
      public long run() {
        return benchmark.bulkLoad(resource);
      }

      @Override
      public void close() throws IOException {
        if (resource.wtx != null) {
          resource.close();
          resource.wtx = null;
        }
      }
    };
  }

  private static Operation pageOperation(final String name, final String content) throws IOException {
    final NodeHistoryPageBenchmark benchmark = new NodeHistoryPageBenchmark();
    final NodeHistoryPageBenchmark.Written written = new NodeHistoryPageBenchmark.Written();
    written.content = content;
    written.write();
    if ("decodePage".equals(name)) {
      return () -> benchmark.decodePage(written);
    }
    final NodeHistoryPageBenchmark.Working working = new NodeHistoryPageBenchmark.Working();
    return new Operation() {
      @Override
      public void prepare() throws IOException {
        close();
        working.fill(written);
      }

      @Override
      public boolean countsAlone() {
        return true;
      }

      @Override
      public long run() throws IOException {
        return benchmark.encodePage(written, working);
      }

      @Override
      public void close() {
        if (working.page != null) {
          working.release();
          working.page = null;
        }
      }
    };
  }

  static {
    // A missing directory would only show after the stores were built in the wrong place.
    final String directory = System.getProperty("sirix.historyBench.dir");
    if (directory != null && !Files.isDirectory(Path.of(directory))) {
      throw new IllegalStateException("no directory " + directory);
    }
  }
}
