/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.Query;
import io.sirix.access.Databases;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.index.projection.ProjectionIndexCatalog;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.bench.bitemporal.BitemporalQueries;
import io.sirix.query.bench.clickbench.ClickBenchQueries;
import io.sirix.query.bench.clickbench.ClickBenchSchema;
import io.sirix.query.bench.jsonbench.JsonBenchQueries;
import io.sirix.query.bench.jsonbench.JsonBenchSchema;
import io.sirix.query.json.BasicJsonDBStore;
import io.brackit.query.util.serialize.StringSerializer;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

/**
 * Counts what a query reads from its store with empty caches: pages, read calls of the process and
 * bytes that these calls returned. It uses nothing that a format adds, so its source compiles with
 * any commit, and a store is read by the commit that wrote it.
 *
 * <pre>
 *   QueryReadCounts SH1|CLICKBENCH|JSONBENCH STORE QUERY|all RUNS
 * </pre>
 *
 * <p>
 * Calls and bytes come from {@code /proc/self/io} (Linux). The first run of a query also loads
 * classes, so the smallest of the runs is what the query needs. Start it with one processor
 * ({@code -XX:ActiveProcessorCount=1}).
 */
public final class QueryReadCounts {

  private static final Path IO = Path.of("/proc/self/io");

  private QueryReadCounts() {}

  public static void main(final String[] arguments) throws IOException {
    if (arguments.length != 4) {
      throw new IllegalArgumentException("SH1|CLICKBENCH|JSONBENCH STORE QUERY|all RUNS");
    }
    final String workload = arguments[0];
    final int runs = Integer.parseInt(arguments[3]);
    try (var store = BasicJsonDBStore.newBuilder().location(Path.of(arguments[1])).build();
        var context = SirixQueryContext.createWithJsonStore(store)) {
      // Two snapshots in a row: what taking one costs itself.
      final long ownCalls = -ioCounter("syscr: ") + ioCounter("syscr: ");
      final long ownBytes = -ioCounter("rchar: ") + ioCounter("rchar: ");
      for (final Map.Entry<Integer, String> query : queries(workload).entrySet()) {
        if (!arguments[2].equals("all") && Integer.parseInt(arguments[2]) != query.getKey()) {
          continue;
        }
        long pages = Long.MAX_VALUE;
        long calls = Long.MAX_VALUE;
        long bytes = Long.MAX_VALUE;
        String answer = null;
        for (int run = 0; run < runs; run++) {
          ProjectionIndexCatalog.clearCache();
          Databases.clearGlobalCaches();
          final long pagesBefore = EngineWorkCounters.SCRATCH_READ_BORROWS.read();
          final long bytesBefore = ioCounter("rchar: ");
          final long callsBefore = ioCounter("syscr: ");
          answer = answer(store, context, query.getValue());
          calls = Math.min(calls, ioCounter("syscr: ") - callsBefore - ownCalls);
          // The snapshot of the calls lies between the two of the bytes, and that at the end before the second.
          bytes = Math.min(bytes, ioCounter("rchar: ") - bytesBefore - 3 * ownBytes);
          pages = Math.min(pages, EngineWorkCounters.SCRATCH_READ_BORROWS.read() - pagesBefore);
        }
        System.out.printf("reads %s %d pages %d calls %d bytes %d answer %08x %d%n", workload, query.getKey(), pages,
            calls, Math.max(0, bytes), answer == null
                ? 0
                : answer.hashCode(),
            answer == null
                ? 0
                : answer.length());
      }
    }
    System.out.flush();
    Runtime.getRuntime().halt(0);
  }

  private static long ioCounter(final String name) throws IOException {
    for (final String line : Files.readAllLines(IO)) {
      if (line.startsWith(name)) {
        return Long.parseLong(line.substring(name.length()));
      }
    }
    throw new IOException("no counter " + name + "in " + IO);
  }

  private static Map<Integer, String> queries(final String workload) {
    final Map<Integer, String> queries = new TreeMap<>();
    switch (workload) {
      case "SH1" -> BitemporalQueries.all().forEach(query -> queries.put(query.index(), query.text()));
      case "CLICKBENCH" ->
        ClickBenchQueries.all()
                         .forEach(query -> queries.put(query.index(), ClickBenchQueries.wrap(ClickBenchSchema.DATABASE,
                             ClickBenchSchema.RESOURCE, query.jsoniq())));
      case "JSONBENCH" ->
        JsonBenchQueries.all()
                        .forEach(query -> queries.put(query.index(),
                            JsonBenchQueries.wrap(JsonBenchSchema.DATABASE, JsonBenchSchema.RESOURCE, query.jsoniq())));
      default -> throw new IllegalArgumentException("unknown workload " + workload);
    }
    return queries;
  }

  /** With a chain of its own, because the executor of a chain keeps the results of its queries. */
  private static String answer(final BasicJsonDBStore store, final SirixQueryContext context, final String query)
      throws IOException {
    final StringWriter text = new StringWriter();
    try (var chain = SirixCompileChain.createWithJsonStore(store); final PrintWriter out = new PrintWriter(text)) {
      new StringSerializer(out).serialize(new Query(chain, query).execute(context));
    }
    return text.toString();
  }
}
