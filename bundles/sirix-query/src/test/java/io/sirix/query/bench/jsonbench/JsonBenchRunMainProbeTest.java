package io.sirix.query.bench.jsonbench;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code --probe} of the JSONBench runner, which the nightly query legs read (CONV-305 Query legs):
 * one line per try that ran, none for a try that failed.
 */
final class JsonBenchRunMainProbeTest {

  /**
   * Create commits of the three collections Q3 counts, by two actors, and one event of another kind.
   */
  private static final String EVENTS =
      """
          [{"did":"a","time_us":1732206349000167,"kind":"commit","commit":{"collection":"app.bsky.feed.post","operation":"create"}},
           {"did":"b","time_us":1732206349000200,"kind":"commit","commit":{"collection":"app.bsky.feed.like","operation":"create"}},
           {"did":"a","time_us":1732206350000300,"kind":"commit","commit":{"collection":"app.bsky.feed.repost","operation":"create"}},
           {"did":"b","time_us":1732206351000400,"kind":"identity"}]""";

  @Test
  void everyTryOfEverySelectedQueryWritesOneLineOfItsCounters(@TempDir final Path directory) throws Exception {
    final Path db = load(directory.resolve("db"));
    final Path probe = directory.resolve("legs").resolve("probe.jsonl");
    final JsonBenchRunMain.Options options = JsonBenchRunMain.parseOptions(new String[] {db.toString(), "--tries", "2",
        "--queries", "1,2", "--allow-missing-projection", "--probe", probe.toString()});
    assertEquals(probe, options.probeFile());

    runSuite(db, db, options);

    final List<JsonObject> lines = read(probe);
    assertEquals(List.of("q1 try 1", "q1 try 2", "q2 try 1", "q2 try 2"), names(lines));
    for (final JsonObject line : lines) {
      assertTrue(line.get("wall_ns").getAsLong() > 0, line.toString());
      assertTrue(line.get("cpu_ns").getAsLong() >= 0, line.toString());
      assertTrue(line.get("alloc_bytes").getAsLong() > 0, "a query allocates its result: " + line);
    }
  }

  @Test
  void aTryThatFailsWritesNoLineAndTheRunGoesOn(@TempDir final Path directory) throws Exception {
    final Path db = load(directory.resolve("db"));
    // The queries are compiled against a store without the jsonbench database, so every first try
    // fails.
    final Path empty = directory.resolve("empty");
    BasicJsonDBStore.newBuilder().location(empty).build().close();
    final Path probe = directory.resolve("probe.jsonl");
    final JsonBenchRunMain.Options options = JsonBenchRunMain.parseOptions(new String[] {db.toString(), "--tries", "2",
        "--queries", "1,2", "--allow-missing-projection", "--probe", probe.toString()});

    runSuite(db, empty, options);

    assertTrue(Files.isRegularFile(probe));
    assertEquals(List.of(), read(probe));
  }

  @Test
  void withoutTheOptionTheRunWritesNoProbe(@TempDir final Path directory) throws Exception {
    final Path db = load(directory.resolve("db"));
    final JsonBenchRunMain.Options options = JsonBenchRunMain.parseOptions(
        new String[] {db.toString(), "--tries", "2", "--queries", "1", "--allow-missing-projection"});
    assertNull(options.probeFile());

    runSuite(db, db, options);

    try (var entries = Files.list(directory)) {
      assertEquals(List.of(db), entries.toList());
    }
  }

  @Test
  void theOptionNeedsAFile(@TempDir final Path directory) {
    final IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
        () -> JsonBenchRunMain.parseOptions(new String[] {directory.toString(), "--probe"}));
    assertTrue(refused.getMessage().contains("--probe"), refused.getMessage());
  }

  private static Path load(final Path db) {
    try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(db).build()) {
      store.create(JsonBenchSchema.DATABASE, JsonBenchSchema.RESOURCE, EVENTS);
    }
    return db;
  }

  /**
   * Runs the suite as {@code main} does, the session on {@code db} and the queries on
   * {@code queried}.
   */
  private static void runSuite(final Path db, final Path queried, final JsonBenchRunMain.Options options)
      throws IOException {
    final Map<Integer, double[]> timings = new LinkedHashMap<>();
    for (final JsonBenchQueries.Query query : JsonBenchQueries.all()) {
      final double[] row = new double[options.tries()];
      Arrays.fill(row, Double.NaN);
      timings.put(query.index(), row);
    }
    try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(db).build();
        BasicJsonDBStore queryStore = queried.equals(db)
            ? null
            : BasicJsonDBStore.newBuilder().location(queried).build();
        SirixQueryContext ctx = SirixQueryContext.createWithJsonStore(queryStore == null
            ? store
            : queryStore);
        SirixCompileChain chain = SirixCompileChain.createWithJsonStore(queryStore == null
            ? store
            : queryStore)) {
      final JsonDBCollection collection = (JsonDBCollection) store.lookup(JsonBenchSchema.DATABASE);
      try (JsonResourceSession session = collection.getDatabase().beginResourceSession(JsonBenchSchema.RESOURCE)) {
        JsonBenchRunMain.runSuite(options, chain, ctx, session, session.getMostRecentRevisionNumber(), false, timings);
      }
    }
  }

  private static List<JsonObject> read(final Path probe) throws IOException {
    final List<JsonObject> lines = new ArrayList<>();
    for (final String line : Files.readAllLines(probe)) {
      assertFalse(line.isBlank());
      lines.add(JsonParser.parseString(line).getAsJsonObject());
    }
    return lines;
  }

  private static List<String> names(final List<JsonObject> lines) {
    final List<String> names = new ArrayList<>(lines.size());
    for (final JsonObject line : lines) {
      names.add("q" + line.get("query").getAsInt() + " try " + line.get("try").getAsInt());
    }
    return names;
  }
}
