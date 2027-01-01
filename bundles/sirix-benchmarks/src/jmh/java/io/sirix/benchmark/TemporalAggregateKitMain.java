package io.sirix.benchmark;

import com.sun.management.ThreadMXBean;
import io.sirix.access.Databases;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.aggregate.AggregateSummary;
import io.sirix.index.aggregate.TemporalAggregateDomain;
import io.sirix.index.aggregate.TemporalAggregateParts;
import io.sirix.index.aggregate.TemporalAggregateStorage;
import io.sirix.query.bench.bitemporal.BitemporalQueries;
import io.sirix.query.bench.bitemporal.BitemporalSchema;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.SplittableRandom;

/**
 * The parts of {@code temporal-aggregate-timing.sh} that are not timed.
 *
 * <pre>
 *   build   &lt;stores&gt; &lt;name&gt;               one store: day, single, deltas or commit-&lt;rows&gt;
 *   settle  &lt;stores&gt;                      publishes the aggregates of the loaded store sh1
 *   answers &lt;stores&gt; &lt;output&gt; &lt;names...&gt;  every answer of the stores as text, for a comparison
 *   count   &lt;stores&gt; &lt;work&gt; &lt;operation&gt; &lt;warm-up seconds&gt; &lt;runs&gt;
 * </pre>
 *
 * <p>
 * {@code count} runs one operation after a warm-up and prints per run what the process can count
 * itself. When {@code -Dsirix.aggregateBench.control} and {@code .acknowledge} name the two pipes
 * of {@code perf stat --control}, only the counted runs are covered by its counters.
 */
public final class TemporalAggregateKitMain {
  private static final int POINTS_PER_GROUP = 64;
  private static final int COLD_RUNS = 32;
  /** Runs of a warm-up, however long one takes. */
  private static final int LEAST_WARM_UP = 3;

  private TemporalAggregateKitMain() {}

  public static void main(final String[] args) throws IOException {
    final Path stores = Path.of(args[1]);
    switch (args[0]) {
      case "build" -> TemporalAggregateStores.build(stores.resolve(args[2]), args[2].startsWith("commit-")
          ? TemporalAggregateOperation.commitShape(Integer.parseInt(args[2].substring("commit-".length())))
          : TemporalAggregateStores.shape(args[2]));
      case "settle" -> settle(stores.resolve("sh1").resolve(BitemporalSchema.DATABASE));
      case "answers" -> answers(stores, Path.of(args[2]), List.of(args).subList(3, args.length));
      case "count" -> count(stores, Path.of(args[2]), args[3], Integer.parseInt(args[4]), Integer.parseInt(args[5]));
      default -> throw new IllegalArgumentException("Unknown command " + args[0]);
    }
  }

  private static void settle(final Path directory) {
    try (Database<JsonResourceSession> database = Databases.openJsonDatabase(directory);
        JsonResourceSession session = database.beginResourceSession(BitemporalSchema.CONTRACTS)) {
      TemporalAggregateOperation.settle(session);
    }
  }

  private static void answers(final Path stores, final Path output, final List<String> names) throws IOException {
    Files.createDirectories(output);
    for (final String name : names) {
      final boolean sh1 = name.equals("sh1");
      final Path directory = sh1
          ? stores.resolve(name).resolve(BitemporalSchema.DATABASE)
          : stores.resolve(name);
      try (PrintWriter out = new PrintWriter(output.resolve(name + ".txt").toFile(), StandardCharsets.UTF_8);
          Database<JsonResourceSession> database = Databases.openJsonDatabase(directory);
          JsonResourceSession session = database.beginResourceSession(sh1
              ? BitemporalSchema.CONTRACTS
              : TemporalAggregateStores.RESOURCE)) {
        final int last = session.getMostRecentRevisionNumber();
        for (final int revision : new int[] {TemporalAggregateOperation.Read.firstRevision(session), last}) {
          for (final boolean extrema : new boolean[] {false, true}) {
            answers(session, revision, extrema, sh1, out);
          }
        }
      }
      if (sh1) {
        for (final BitemporalQueries.Query query : BitemporalQueries.all()) {
          try (TemporalAggregateOperation.Sh1Query operation =
              new TemporalAggregateOperation.Sh1Query(stores.resolve(name), query.index())) {
            Files.writeString(output.resolve("sh1-q" + query.index() + ".json"), operation.answer());
          }
        }
      }
    }
  }

  private static void answers(final JsonResourceSession session, final int revision, final boolean extrema,
      final boolean sh1, final PrintWriter out) {
    final TemporalAggregateDomain domain = new TemporalAggregateDomain();
    final long from = sh1
        ? BitemporalSchema.day(0).getEpochSecond()
        : TemporalAggregateStores.FIRST_SECOND;
    final long to = sh1
        ? BitemporalSchema.day(BitemporalSchema.HORIZON_DAYS).getEpochSecond()
        : TemporalAggregateStores.LAST_SECOND;
    try (StorageEngineReader source = session.beginStorageEngineReader(revision);
        StorageEngineReader derived = Objects.requireNonNull(session.openDerivedIndexReader(source))) {
      final IndexDef definition = TemporalAggregateOperation.Read.definition(session, revision, extrema);
      final List<long[]> groups = new ArrayList<>();
      long parts = 0;
      try (TemporalAggregateStorage.Reader storage = new TemporalAggregateStorage.Reader(derived, definition.getID())) {
        storage.groups(Long.MAX_VALUE, (key, head) -> groups.add(head.parts()));
        final TemporalAggregateParts.PointReader reader =
            new TemporalAggregateParts(definition.getTemporalAggregateSpec(), domain.height()).reader(storage.parts());
        final SplittableRandom random = new SplittableRandom(5);
        for (final long[] group : groups) {
          parts += group.length;
          for (int at = 0; at < POINTS_PER_GROUP; at++) {
            // Boundaries fall on whole seconds; every fourth point is one second beside a whole day.
            final long second = random.nextLong(from, to);
            final long point = domain.point(Instant.ofEpochSecond(at % 4 == 0
                ? Math.max(from, second - second % 86_400 - 1)
                : second));
            write(out, reader.point(group, point));
          }
        }
      }
      System.out.printf("revision %d %s: %d groups, %d parts, %d answers%n", revision, extrema
          ? "extrema"
          : "sums", groups.size(), parts, groups.size() * POINTS_PER_GROUP);
    }
  }

  private static void write(final PrintWriter out, final AggregateSummary summary) {
    out.print(summary.count());
    for (int lane = 0; lane < summary.lanes(); lane++) {
      out.append(' ')
         .append(Long.toString(summary.present(lane)))
         .append(' ')
         .append(summary.sum(lane).toString())
         .append(' ')
         .append(Long.toString(summary.min(lane)))
         .append(' ')
         .append(Long.toString(summary.max(lane)));
    }
    out.println();
  }

  private static void count(final Path stores, final Path work, final String name, final int warmUpSeconds,
      final int runs) throws IOException {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    long result = 0;
    try (TemporalAggregateOperation operation = TemporalAggregateOperation.open(name, stores, work);
        PerfControl perf = PerfControl.open()) {
      final long end = System.nanoTime() + warmUpSeconds * 1_000_000_000L;
      final boolean writes = operation.writes();
      for (int run = 0; writes
          ? run < runs
          : run < LEAST_WARM_UP || System.nanoTime() < end; run++) {
        operation.prepare();
        result += operation.run();
        operation.complete();
      }
      long allocated = 0;
      final long stored = operation.storedBytes();
      final long chunks = TemporalAggregateStorage.partChunksRead();
      final long heads = TemporalAggregateStorage.headsRead() + TemporalAggregateStorage.groupHeadsDecoded();
      if (!writes) {
        perf.enable();
      }
      final long before = threads.getCurrentThreadAllocatedBytes();
      for (int run = 0; run < runs; run++) {
        if (writes) {
          allocated -= counted(threads, perf, operation);
          result += operation.run();
          allocated += threads.getCurrentThreadAllocatedBytes();
          perf.disable();
          operation.complete();
        } else {
          result += operation.run();
        }
      }
      if (!writes) {
        allocated = threads.getCurrentThreadAllocatedBytes() - before;
        perf.disable();
      }
      System.out.printf(Locale.ROOT, "runs=%d allocated=%.1f chunks=%.3f heads=%.3f stored=%.0f sink=%016x%n", runs,
          (double) allocated / runs, (double) (TemporalAggregateStorage.partChunksRead() - chunks) / runs,
          (double) (TemporalAggregateStorage.headsRead() + TemporalAggregateStorage.groupHeadsDecoded() - heads) / runs,
          (double) (operation.storedBytes() - stored) / runs, result);
      if (writes) {
        return;
      }
    }
    countCold(stores, work, name);
  }

  /**
   * Read calls and bytes read of the first run after all caches of SirixDB were dropped. The caches
   * of the operating system do not matter for this count.
   */
  private static void countCold(final Path stores, final Path work, final String name) throws IOException {
    long bytes = 0;
    long calls = 0;
    for (int run = 0; run < COLD_RUNS; run++) {
      Databases.clearGlobalCaches();
      try (TemporalAggregateOperation operation = TemporalAggregateOperation.open(name, stores, work)) {
        Databases.clearGlobalCaches();
        operation.skip(run);
        final long[] before = readCounters();
        operation.run();
        final long[] after = readCounters();
        bytes += after[0] - before[0];
        calls += after[1] - before[1];
      }
    }
    System.out.printf(Locale.ROOT, "coldbytes=%.0f coldreads=%.2f%n", (double) bytes / COLD_RUNS,
        (double) calls / COLD_RUNS);
  }

  /** Bytes and calls of all reads of this process, without the ones that read the counters. */
  private static long[] readCounters() throws IOException {
    final List<String> lines = Files.readAllLines(Path.of("/proc/self/io"));
    return new long[] {Long.parseLong(lines.get(0).substring("rchar: ".length())),
        Long.parseLong(lines.get(2).substring("syscr: ".length()))};
  }

  private static long counted(final ThreadMXBean threads, final PerfControl perf,
      final TemporalAggregateOperation operation) throws IOException {
    operation.prepare();
    perf.enable();
    return threads.getCurrentThreadAllocatedBytes();
  }

  /** The two pipes of {@code perf stat --control=fifo:<control>,<acknowledge>}, or nothing. */
  private record PerfControl(FileOutputStream control, FileInputStream acknowledge) implements AutoCloseable {
    static PerfControl open() throws IOException {
      final String control = System.getProperty("sirix.aggregateBench.control");
      return control == null
          ? new PerfControl(null, null)
          : new PerfControl(new FileOutputStream(control),
              new FileInputStream(System.getProperty("sirix.aggregateBench.acknowledge")));
    }

    void enable() throws IOException {
      send("enable\n");
    }

    void disable() throws IOException {
      send("disable\n");
    }

    private void send(final String command) throws IOException {
      if (control == null) {
        return;
      }
      control.write(command.getBytes(StandardCharsets.US_ASCII));
      control.flush();
      int read;
      do {
        read = acknowledge.read();
      } while (read != '\n' && read >= 0);
    }

    @Override
    public void close() throws IOException {
      if (control != null) {
        control.close();
        acknowledge.close();
      }
    }
  }
}
