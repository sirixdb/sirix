/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import com.sun.management.ThreadMXBean;
import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.access.trx.page.RowPagesSwitch;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.RowPagesInStores;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.SirixStringSerializer;
import io.sirix.query.bench.bitemporal.BitemporalQueries;
import io.sirix.query.bench.bitemporal.BitemporalSirixLoadMain;
import io.sirix.query.bench.clickbench.ClickBenchLoadMain;
import io.sirix.query.bench.clickbench.ClickBenchQueries;
import io.sirix.query.bench.clickbench.ClickBenchSchema;
import io.sirix.query.bench.jsonbench.JsonBenchLoadMain;
import io.sirix.query.bench.jsonbench.JsonBenchQueries;
import io.sirix.query.bench.jsonbench.JsonBenchSchema;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.settings.Constants;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.management.ManagementFactory;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Counts what a query costs over a store of today's pages and over one of row pages (FMT-274, <em>Work</em>): the
 * tables of docs/ROW_FORM_BUILD.md.
 *
 * <pre>
 *   RowScanCounts load SLOTTED|ROWS SH1|CLICKBENCH|JSONBENCH STORE SOURCE
 *   RowScanCounts forms STORE DATABASE RESOURCE
 *   RowScanCounts allocation|callgrind WORKLOAD STORE QUERIES|all WARMUP [cold|warm]
 * </pre>
 *
 * {@code forms} says how many pages of the last revision of a store have which form, so that no table compares a
 * store with itself. {@code allocation} prints for each query, once with empty caches and once with what WARMUP runs left, the bytes
 * that the process allocates, the reads from the store and the pages that made their slotted form.
 * {@code callgrind} has to run under {@code valgrind --tool=callgrind --instr-atstart=no} and writes dumps
 * of runs like these. Start it with one processor ({@code -XX:ActiveProcessorCount=1}): the work must not depend on
 * how threads share it.
 */
public final class RowScanCounts {

  private static final int RUNS_IN_DUMPS = 6;

  private RowScanCounts() {}

  public static void main(final String[] arguments) throws Exception {
    if (arguments[0].equals("load")) {
      load(arguments);
    } else if (arguments[0].equals("forms")) {
      forms(arguments);
    } else {
      count(arguments);
    }
    System.exit(0);
  }

  private static void load(final String[] arguments) throws Exception {
    final Path store = Path.of(arguments[3]);
    // Two of the loaders end the process.
    Runtime.getRuntime().addShutdownHook(new Thread(() -> System.out.println(
        "row pages " + RowPagesInStores.rowPages() + ", others " + RowPagesInStores.declined())));
    if (arguments[1].equals("ROWS")) {
      try (final RowPagesSwitch _ = RowPagesSwitch.on()) {
        load(arguments[2], store, arguments[4]);
      }
    } else {
      load(arguments[2], store, arguments[4]);
    }
  }

  private static void load(final String workload, final Path store, final String source) throws Exception {
    switch (workload) {
      case "SH1" -> BitemporalSirixLoadMain.main(new String[] {"t100k", source, store.toString()});
      case "SH1SMALL" -> BitemporalSirixLoadMain.main(new String[] {"development", source, store.toString()});
      case "CLICKBENCH" -> ClickBenchLoadMain.main(new String[] {store.toString(), source});
      case "JSONBENCH" -> JsonBenchLoadMain.main(new String[] {store.toString(), source});
      default -> throw new IllegalArgumentException("unknown workload " + workload);
    }
  }

  private static void forms(final String[] arguments) {
    int rows = 0;
    int slotted = 0;
    try (final Database<JsonResourceSession> database =
        Databases.openJsonDatabase(Path.of(arguments[1]).resolve(arguments[2]));
        final JsonResourceSession session = database.beginResourceSession(arguments[3]);
        final JsonNodeReadOnlyTrx cursor = session.beginNodeReadOnlyTrx()) {
      final long pages = (cursor.getMaxNodeKey() >>> Constants.NDP_NODE_COUNT_EXPONENT) + 1;
      for (long key = 0; key < pages; key++) {
        final var found = cursor.getStorageEngineReader().getRecordPage(
            new IndexLogKey(IndexType.DOCUMENT, key, 0, cursor.getRevisionNumber()));
        if (found != null && found.page() instanceof KeyValueLeafPage page) {
          if (page.holdsRows()) {
            rows++;
          } else {
            slotted++;
          }
        }
      }
    }
    System.out.println("forms " + arguments[1] + ": " + rows + " of rows, " + slotted + " slotted");
  }

  private static Map<Integer, String> queries(final String workload) {
    final Map<Integer, String> queries = new LinkedHashMap<>();
    switch (workload) {
      case "SH1", "SH1SMALL" -> BitemporalQueries.all().forEach(query -> queries.put(query.index(), query.text()));
      case "CLICKBENCH" -> ClickBenchQueries.all()
                                            .forEach(query -> queries.put(query.index(), ClickBenchQueries.wrap(
                                                ClickBenchSchema.DATABASE, ClickBenchSchema.RESOURCE, query.jsoniq())));
      case "JSONBENCH" -> JsonBenchQueries.all()
                                          .forEach(query -> queries.put(query.index(), JsonBenchQueries.wrap(
                                              JsonBenchSchema.DATABASE, JsonBenchSchema.RESOURCE, query.jsoniq())));
      default -> throw new IllegalArgumentException("unknown workload " + workload);
    }
    return queries;
  }

  /**
   * A dump named {@code run} for each of some runs. The compiler of the JVM works beside the first ones, so the smallest of
   * them is what the query costs; what is between two runs has dumps of its own.
   */
  private static void dump(final BasicJsonDBStore store, final SirixQueryContext context, final String query,
      final boolean cold) throws IOException, InterruptedException {
    control("--instr=on");
    for (int run = 0; run < RUNS_IN_DUMPS; run++) {
      if (cold) {
        clearCaches();
      }
      System.gc();
      control("--dump=between");
      answer(store, context, query);
      control("--dump=run");
    }
    control("--instr=off");
  }

  private static void clearCaches() {
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  private static void count(final String[] arguments) throws IOException, InterruptedException {
    final boolean callgrind = arguments[0].equals("callgrind");
    final Map<Integer, String> queries = queries(arguments[1]);
    if (!arguments[3].equals("all")) {
      final List<Integer> wanted = new ArrayList<>();
      for (final String index : arguments[3].split(",")) {
        wanted.add(Integer.parseInt(index));
      }
      queries.keySet().retainAll(wanted);
    }
    final int warmup = Integer.parseInt(arguments[4]);
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    try (var store = BasicJsonDBStore.newBuilder().location(Path.of(arguments[2])).build();
        var context = SirixQueryContext.createWithJsonStore(store)) {
      for (final Map.Entry<Integer, String> query : queries.entrySet()) {
        for (final boolean cold : arguments.length == 5
            ? new boolean[] {true, false}
            : new boolean[] {arguments[5].equals("cold")}) {
          long best = Long.MAX_VALUE;
          for (int run = 0; run < warmup; run++) {
            // As the run that is measured, so that what it needs is compiled.
            if (cold) {
              clearCaches();
            }
            final long from = threads.getCurrentThreadCpuTime();
            answer(store, context, query.getValue());
            best = Math.min(best, threads.getCurrentThreadCpuTime() - from);
          }
          if (cold) {
            clearCaches();
          }
          System.gc();
          final long reads = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
          final long expanded = RowPagesInStores.expandedPages();
          final long bytes = threads.getTotalThreadAllocatedBytes();
          final long start = System.nanoTime();
          final String answer = answer(store, context, query.getValue());
          final long nanos = System.nanoTime() - start;
          final long bytesAfter = threads.getTotalThreadAllocatedBytes();
          final long readsAfter = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
          final long expandedAfter = RowPagesInStores.expandedPages();
          if (callgrind) {
            dump(store, context, query.getValue(), cold);
          }
          System.out.printf("count %s %d %s bytes %d reads %d expanded %d micros %d best %d answer %08x %d%n", arguments[1],
              query.getKey(), cold
                  ? "cold"
                  : "warm",
              bytesAfter - bytes, readsAfter - reads,
              expandedAfter - expanded, nanos / 1_000, best / 1_000,
              answer.hashCode(), answer.length());
        }
      }
    }
  }

  /** With a chain of its own, because the executor of a chain keeps the results of the queries it has answered. */
  private static String answer(final BasicJsonDBStore store, final SirixQueryContext context, final String query)
      throws IOException {
    final StringWriter text = new StringWriter();
    try (var chain = SirixCompileChain.createWithJsonStore(store); final PrintWriter out = new PrintWriter(text)) {
      new SirixStringSerializer(out).serialize(new Query(chain, query).execute(context));
    }
    return text.toString();
  }

  private static void control(final String command) throws IOException, InterruptedException {
    final Process process =
        new ProcessBuilder("callgrind_control", command, Long.toString(ProcessHandle.current().pid())).inheritIO()
                                                                                                      .start();
    if (!process.waitFor(2, TimeUnit.MINUTES) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new IllegalStateException("callgrind_control " + command + " failed");
    }
  }
}
