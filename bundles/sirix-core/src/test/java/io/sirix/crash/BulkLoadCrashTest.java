package io.sirix.crash;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * A process that dies in the middle of a bulk load, whose pages are already on the disk, leaves the
 * last committed revision and nothing of the load (TXN-309), whatever automatic commits its
 * transaction makes. The next writer uses the space of the pages without a revision again.
 */
final class BulkLoadCrashTest {

  private static final String RESOURCE = "resource";

  /** The load has written many times this when its process is killed. */
  private static final long ON_DISK_BYTES = 4L << 20;

  /** What a commit of three numbers may add to the files: less than any part of the lost load. */
  private static final long SMALL_COMMIT_BYTES = 1L << 20;

  private static final int NODES_PER_COMMIT = 50_000;

  static List<Arguments> loads() {
    final List<Arguments> loads = new ArrayList<>();
    for (final boolean parallel : new boolean[] {false, true}) {
      for (final StorageType storage : new StorageType[] {StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED}) {
        for (final String trigger : new String[] {"none", "nodes", "time"}) {
          loads.add(Arguments.of(parallel, storage, AfterCommitState.KEEP_OPEN, trigger));
        }
        loads.add(Arguments.of(parallel, storage, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH, "nodes"));
      }
      loads.add(Arguments.of(parallel, StorageType.FILE_CHANNEL, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT, "nodes"));
    }
    return loads;
  }

  @ParameterizedTest
  @MethodSource("loads")
  @Verifies("TXN-309")
  void aKilledLoadLeavesTheRevisionBeforeIt(final boolean parallel, final StorageType storage,
      final AfterCommitState state, final String trigger, @TempDir final Path root) throws Exception {
    assumeTrue("true".equals(System.getProperty("sirix.crash.run")), "opt-in via -Dsirix.crash.run=true (forks a JVM)");
    final Path store = root.toRealPath().resolve("db");
    final Path log = root.resolve("loader.log");
    final Process loader = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
        "-Xmx512m", "--enable-native-access=ALL-UNNAMED", "--add-modules", "jdk.incubator.vector",
        "-Dsirix.allocator.maxSize=256M", "-Djava.io.tmpdir="
            + root,
        "-cp", System.getProperty("java.class.path"), Loader.class.getName(), store.toString(),
        Boolean.toString(parallel), storage.name(), state.name(), trigger).redirectError(log.toFile()).start();
    int newest = -1;
    boolean killed = false;
    try (final var out = new BufferedReader(new InputStreamReader(loader.getInputStream(), StandardCharsets.UTF_8))) {
      String line;
      while (!killed && (line = out.readLine()) != null) {
        if (line.startsWith("COMMITTED ")) {
          newest = Integer.parseInt(line.substring("COMMITTED ".length()));
        } else if (line.equals("ON DISK")) {
          assertTrue(loader.isAlive(), "the loader lives when it is killed");
          killed = true;
        }
      }
    } finally {
      loader.destroyForcibly();
    }
    assertTrue(loader.waitFor(60, TimeUnit.SECONDS), "the loader died");
    assertTrue(killed, () -> "the load was in progress: " + read(log));

    final long bytesLeft = bytesOf(store);
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      final int last = session.getMostRecentRevisionNumber();
      if (trigger.equals("time")) {
        // The timer runs from the start of the transaction, and may commit before the load begins.
        assertTrue(last >= newest, "the committed revision is kept");
      } else {
        assertEquals(newest, last, "no part of the load is a revision");
      }
      for (int revision = newest; revision <= last; revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          assertFalse(reader.hasFirstChild(), "nothing of the load is visible in revision " + revision);
          assertEquals(0L, reader.getMaxNodeKey(), "no node of the load is counted in revision " + revision);
        }
      }
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        load(parallel, writer, new StringReader("[1,2,3]"));
        writer.commit();
      }
      assertTrue(bytesOf(store) <= bytesLeft + SMALL_COMMIT_BYTES, "the space of the lost load is used again");
      final StringWriter json = new StringWriter();
      JsonSerializer.newBuilder(session, json).build().call();
      assertEquals("[1,2,3]", json.toString(), "the load can be repeated");
    }
  }

  private static String read(final Path log) {
    try {
      return Files.readString(log);
    } catch (final IOException e) {
      return e.toString();
    }
  }

  private static void load(final boolean parallel, final JsonNodeTrx writer, final Reader input) {
    if (parallel) {
      ParallelBulkJsonImporter.assemble(writer, input, 1 << 16, 2);
    } else {
      BulkJsonTreeAssembler.assemble(writer, input);
    }
  }

  private static long bytesOf(final Path store) throws IOException {
    long bytes = 0L;
    try (final Stream<Path> paths = Files.walk(store)) {
      for (final Path path : (Iterable<Path>) paths.filter(Files::isRegularFile)::iterator) {
        bytes += Files.size(path);
      }
    }
    return bytes;
  }

  /** The process that is killed: commits an empty revision and then loads an array without an end. */
  static final class Loader {

    private Loader() {}

    public static void main(final String[] arguments) throws IOException {
      final Path store = Path.of(arguments[0]);
      final AfterCommitState state = AfterCommitState.valueOf(arguments[3]);
      Databases.createJsonDatabase(new DatabaseConfiguration(store));
      try (final var database = Databases.openJsonDatabase(store)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                     .storageType(StorageType.valueOf(arguments[2]))
                                                     .hashType(HashType.NONE)
                                                     .storeDiffs(false)
                                                     .storeNodeHistory(false)
                                                     .build());
        try (final var session = database.beginResourceSession(RESOURCE)) {
          try (final JsonNodeTrx writer = session.beginNodeTrx()) {
            writer.commit();
          }
          System.out.println("COMMITTED " + session.getMostRecentRevisionNumber());
          try (final JsonNodeTrx writer = begin(session, state, arguments[4])) {
            load(Boolean.parseBoolean(arguments[1]), writer, new Endless(store));
          }
        }
      }
    }

    private static JsonNodeTrx begin(final JsonResourceSession session, final AfterCommitState state,
        final String trigger) {
      return switch (trigger) {
        case "nodes" -> session.beginNodeTrx(NODES_PER_COMMIT, state);
        case "time" -> session.beginNodeTrx(20, TimeUnit.MILLISECONDS, state);
        default -> session.beginNodeTrx(state);
      };
    }
  }

  /** Numbers without an end, which tell when enough of them is on the disk. */
  private static final class Endless extends Reader {

    private final Path store;

    private long next;

    /** The part of a number that the last caller had no room for. */
    private String rest = "";

    private int reads;

    private boolean told;

    private Endless(final Path store) {
      this.store = store;
    }

    @Override
    public int read(final char[] buffer, final int offset, final int length) throws IOException {
      int end = offset;
      while (end < offset + length) {
        if (rest.isEmpty()) {
          rest = (next == 0
              ? "["
              : ",") + next * 7_919L;
          next++;
        }
        final int taken = Math.min(rest.length(), offset + length - end);
        rest.getChars(0, taken, buffer, end);
        rest = rest.substring(taken);
        end += taken;
      }
      if (!told && ++reads % 16 == 0 && bytesOf(store) > ON_DISK_BYTES) {
        told = true;
        System.out.println("ON DISK");
      }
      return end - offset;
    }

    @Override
    public void close() {
      // nothing to close
    }
  }
}
