/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.index.projection.ProjectionLaneKernels;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * The untimed half of {@code projection-forms-timing.sh}.
 *
 * <pre>
 * answers &lt;stores&gt; &lt;rows&gt; &lt;result&gt;
 * count &lt;stores&gt; &lt;rows&gt; &lt;result&gt; &lt;case&gt; &lt;seconds&gt; &lt;control&gt; &lt;ack&gt;
 * </pre>
 *
 * {@code answers} writes every query's answer on the first and on the last revision, one line each.
 * {@code count} runs one case after a warm-up, with the counters of a surrounding
 * {@code perf stat --delay=-1 --control=fifo:} on around it, and writes what the process counted
 * itself.
 *
 * <p>
 * A case is {@code lane/<shape>:<rows>:<operation>}, {@code warm/<query>@<revision>},
 * {@code uncached/<query>@<revision>}, {@code commit/<field>:<records>} or {@code load/<rows>}.
 */
public final class ProjectionFormsMain {

  private static final Path IO = Path.of("/proc/self/io");

  /** Keeps the compiler from dropping a case whose answer nobody reads. */
  private static Object answered;

  private ProjectionFormsMain() {}

  /** One run of a case. */
  private interface Case {
    Object run() throws IOException;

    /** Bytes the case has added to the store so far. */
    default long written() throws IOException {
      return 0;
    }

    default void close() throws IOException {
      // Most cases hold nothing.
    }
  }

  public static void main(final String... args) throws Exception {
    BenchLogging.silenceRootLogger();
    final Path stores = Path.of(args[1]);
    final int rows = Integer.parseInt(args[2]);
    // A file, because the logging starts on standard output.
    final Path result = Path.of(args[3]);
    switch (args[0]) {
      case "answers" -> answers(stores, rows, result);
      case "count" ->
        count(stores, rows, result, args[4], Double.parseDouble(args[5]), Path.of(args[6]), Path.of(args[7]));
      default -> throw new IllegalArgumentException("no command " + args[0]);
    }
  }

  private static void answers(final Path stores, final int rows, final Path target) throws IOException {
    final StringBuilder out = new StringBuilder();
    final Path store = ProjectionFormsStore.locate(stores, rows);
    for (final String revision : List.of("first", "last")) {
      try (ProjectionFormsStore.Reading reading = new ProjectionFormsStore.Reading(store, revision.equals("last"))) {
        for (final Map.Entry<String, String> query : ProjectionFormsStore.queries(rows).entrySet()) {
          final long served = ProjectionIndexCatalog.servedCount();
          final String answer = reading.answer(query.getValue());
          if (ProjectionIndexCatalog.servedCount() == served) {
            throw new IllegalStateException(query.getKey() + " was not answered from the projection");
          }
          out.append(query.getKey()).append('@').append(revision).append(' ').append(answer).append('\n');
        }
      }
    }
    Files.writeString(target, out);
  }

  private static void count(final Path stores, final int rows, final Path target, final String name,
      final double seconds, final Path control, final Path acknowledged) throws Exception {
    final Case measured = open(stores, rows, name);
    final String kind = name.substring(0, name.indexOf('/'));
    // Both arms do the same number of commits before the counted ones: their cost depends on it.
    final int fixed = switch (kind) {
      case "commit" -> name.endsWith(":1")
          ? 100
          : 20;
      case "load" -> 2;
      default -> 0;
    };
    long runs = 0;
    final long start = System.nanoTime();
    final long end = start + (long) (seconds * 1e9);
    while (fixed > 0
        ? runs < fixed
        : runs < 20 || System.nanoTime() < end) {
      answered = measured.run();
      runs++;
    }
    final double each = (System.nanoTime() - start) / 1e9 / runs;
    final int counted = switch (kind) {
      case "commit" -> name.endsWith(":1")
          ? 24
          : 8;
      case "load" -> 1;
      default -> (int) Math.clamp(0.5 / each, 5, 20_000);
    };
    // The compiler threads finish what the warm-up asked for.
    Thread.sleep(1_000);
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final long written = measured.written();
    final long[] ioBefore = io();
    signal("enable", control, acknowledged);
    final long allocatedBefore = threads.getTotalThreadAllocatedBytes();
    for (int run = 0; run < counted; run++) {
      answered = measured.run();
    }
    final long allocated = threads.getTotalThreadAllocatedBytes() - allocatedBefore;
    signal("disable", control, acknowledged);
    final long[] ioAfter = io();
    Files.write(target, List.of("runs " + counted, "allocated " + allocated, "read-calls " + (ioAfter[1] - ioBefore[1]),
        "read-bytes " + (ioAfter[0] - ioBefore[0]), "stored " + (measured.written() - written)));
    measured.close();
    if (answered == null) {
      throw new IllegalStateException(name + " gave no answer");
    }
  }

  private static Case open(final Path stores, final int rows, final String name) throws IOException {
    final int slash = name.indexOf('/');
    final String kind = name.substring(0, slash);
    final String rest = name.substring(slash + 1);
    switch (kind) {
      case "lane" -> {
        final String[] parts = rest.split(":");
        final var operation = ProjectionLaneKernels.operation(parts[0], Integer.parseInt(parts[1]), parts[2]);
        return operation::getAsLong;
      }
      case "warm", "uncached" -> {
        final int at = rest.indexOf('@');
        final String query = ProjectionFormsStore.queries(rows).get(rest.substring(0, at));
        final boolean last = rest.endsWith("@last");
        final Path store = ProjectionFormsStore.locate(stores, rows);
        if (kind.equals("uncached")) {
          return () -> {
            ProjectionFormsStore.dropCaches();
            try (ProjectionFormsStore.Reading reading = new ProjectionFormsStore.Reading(store, last)) {
              return reading.answer(query);
            }
          };
        }
        final var reading = new ProjectionFormsStore.Reading(store, last);
        return new Case() {
          @Override
          public Object run() {
            return reading.answer(query);
          }

          @Override
          public void close() {
            reading.close();
          }
        };
      }
      case "commit" -> {
        final int colon = rest.indexOf(':');
        final String field = rest.substring(0, colon);
        final int records = Integer.parseInt(rest.substring(colon + 1));
        final Path copy = ProjectionFormsStore.copy(ProjectionFormsStore.locate(stores, rows));
        final var writer = new ProjectionFormsStore.Writer(copy);
        return new Case() {
          @Override
          public Object run() {
            return writer.commit(field, records);
          }

          @Override
          public long written() throws IOException {
            return ProjectionFormsStore.dataBytes(copy);
          }

          @Override
          public void close() throws IOException {
            writer.close();
            ProjectionFormsStore.dropCaches();
            ProjectionFormsStore.delete(copy);
          }
        };
      }
      case "load" -> {
        final int loaded = Integer.parseInt(rest);
        final Path parent = Files.createTempDirectory(stores, "load");
        return new Case() {
          private int load;
          private Path loadedLast;
          private long bytes;

          @Override
          public Object run() throws IOException {
            if (loadedLast != null) {
              ProjectionFormsStore.delete(loadedLast);
            }
            loadedLast = parent.resolve("records" + load++);
            ProjectionFormsStore.load(loadedLast, loaded);
            ProjectionFormsStore.dropCaches();
            return loadedLast;
          }

          /** Only one load is counted. Its file is read here, where reading is not counted. */
          @Override
          public long written() throws IOException {
            bytes += ProjectionFormsStore.dataBytes(loadedLast);
            return bytes;
          }

          @Override
          public void close() throws IOException {
            ProjectionFormsStore.delete(parent);
          }
        };
      }
      default -> throw new IllegalArgumentException("no kind of case " + kind);
    }
  }

  /** Characters read and read calls of this process. */
  private static long[] io() throws IOException {
    final List<String> lines = Files.readAllLines(IO);
    return new long[] {field(lines, "rchar: "), field(lines, "syscr: ")};
  }

  private static long field(final List<String> lines, final String name) {
    for (final String line : lines) {
      if (line.startsWith(name)) {
        return Long.parseLong(line.substring(name.length()));
      }
    }
    throw new IllegalStateException("/proc/self/io has no " + name);
  }

  private static void signal(final String command, final Path control, final Path acknowledged) throws IOException {
    Files.writeString(control, command + "\n");
    try (var answer = Files.newInputStream(acknowledged)) {
      // "ack\n", which perf writes once the counters have changed.
      if (answer.readNBytes(4).length != 4) {
        throw new IOException("perf did not acknowledge " + command);
      }
    }
  }
}
