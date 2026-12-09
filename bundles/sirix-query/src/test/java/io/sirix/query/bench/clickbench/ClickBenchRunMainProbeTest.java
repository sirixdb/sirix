package io.sirix.query.bench.clickbench;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.stream.JsonReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBCollection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code --probe} of the ClickBench runner, which the nightly query legs read (CONV-305 Query
 * legs): one line per try that ran, none for a try that failed.
 */
final class ClickBenchRunMainProbeTest {

  private static final int ROWS = 500;

  @Test
  void everyTryOfEverySelectedQueryWritesOneLineOfItsCounters(@TempDir final Path directory) throws Exception {
    final Path db = load(directory.resolve("db"));
    final Path probe = directory.resolve("legs").resolve("probe.jsonl");
    final ClickBenchRunMain.Options options = ClickBenchRunMain.parseOptions(
        new String[] {db.toString(), "--tries", "2", "--queries", "0,2", "--probe", probe.toString()});
    assertEquals(probe, options.probeFile());

    runSuite(db, db, options);

    final List<JsonObject> lines = read(probe);
    assertEquals(List.of("q0 try 1", "q0 try 2", "q2 try 1", "q2 try 2"), names(lines));
    for (final JsonObject line : lines) {
      assertTrue(line.get("wall_ns").getAsLong() > 0, line.toString());
      assertTrue(line.get("cpu_ns").getAsLong() >= 0, line.toString());
      assertTrue(line.get("alloc_bytes").getAsLong() > 0, "a query allocates its result: " + line);
    }
  }

  @Test
  void aTryThatFailsWritesNoLineAndTheRunGoesOn(@TempDir final Path directory) throws Exception {
    final Path db = load(directory.resolve("db"));
    // The queries are compiled against a store without the hits database, so every first try fails.
    final Path empty = directory.resolve("empty");
    BasicJsonDBStore.newBuilder().location(empty).build().close();
    final Path probe = directory.resolve("probe.jsonl");
    final ClickBenchRunMain.Options options = ClickBenchRunMain.parseOptions(
        new String[] {db.toString(), "--tries", "2", "--queries", "0,2", "--probe", probe.toString()});

    runSuite(db, empty, options);

    assertTrue(Files.isRegularFile(probe));
    assertEquals(List.of(), read(probe));
  }

  @Test
  void aFailedTryLeavesTheNextQueryItsTries(@TempDir final Path directory) throws Exception {
    final Path db = load(directory.resolve("db"));
    // Q2 sums AdvEngineID and fails on an object; Q4 counts the distinct UserIDs all the same.
    final Path mistyped = directory.resolve("mistyped");
    try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(mistyped).build()) {
      store.create(ClickBenchSchema.DATABASE, ClickBenchSchema.RESOURCE,
          "[{\"AdvEngineID\":{\"id\":1},\"UserID\":7},{\"AdvEngineID\":{\"id\":2},\"UserID\":8}]");
    }
    final Path probe = directory.resolve("probe.jsonl");
    final ClickBenchRunMain.Options options = ClickBenchRunMain.parseOptions(
        new String[] {db.toString(), "--tries", "2", "--queries", "2,4", "--probe", probe.toString()});

    runSuite(db, mistyped, options);

    assertEquals(List.of("q4 try 1", "q4 try 2"), names(read(probe)));
  }

  @Test
  void withoutTheOptionTheRunWritesNoProbe(@TempDir final Path directory) throws Exception {
    final Path db = load(directory.resolve("db"));
    final ClickBenchRunMain.Options options =
        ClickBenchRunMain.parseOptions(new String[] {db.toString(), "--tries", "2", "--queries", "0"});
    assertNull(options.probeFile());

    runSuite(db, db, options);

    try (var entries = Files.list(directory)) {
      assertEquals(List.of(db), entries.toList());
    }
  }

  @Test
  void theOptionNeedsAFile(@TempDir final Path directory) {
    final IllegalArgumentException refused = assertThrows(IllegalArgumentException.class,
        () -> ClickBenchRunMain.parseOptions(new String[] {directory.toString(), "--probe"}));
    assertTrue(refused.getMessage().contains("--probe"), refused.getMessage());
  }

  private static Path load(final Path db) throws IOException {
    try (BasicJsonDBStore store = BasicJsonDBStore.newBuilder().location(db).buildPathSummary(false).build();
        Reader source = ClickBenchSource.open("generate:" + ROWS);
        JsonReader reader = new JsonReader(source)) {
      store.create(ClickBenchSchema.DATABASE, ClickBenchSchema.RESOURCE, reader);
    }
    return db;
  }

  /**
   * Runs the suite as {@code main} does, the session on {@code db} and the queries on
   * {@code queried}.
   */
  private static void runSuite(final Path db, final Path queried, final ClickBenchRunMain.Options options)
      throws IOException {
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
      final JsonDBCollection collection = (JsonDBCollection) store.lookup(ClickBenchSchema.DATABASE);
      try (JsonResourceSession session = collection.getDatabase().beginResourceSession(ClickBenchSchema.RESOURCE)) {
        ClickBenchRunMain.runSuite(options, chain, ctx, session, session.getMostRecentRevisionNumber(), false,
            ClickBenchRunMain.initializeTimings(options.tries()));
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
