package io.sirix.access.trx.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.TransactionIntentLog;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.settings.Constants;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A bulk load is one revision, but it does not stay in memory until that revision: in every
 * {@link AfterCommitState} and with every kind of automatic commit its pages go to the disk in
 * steps that nobody sees (TXN-309). The unit is the live entry of the intent log, one per page in
 * memory.
 */
final class BulkLoadMemoryBoundTest {

  private static final String RESOURCE = "resource";

  private static final int BOUND = NodeStorageEngineWriter.MAX_ASYNC_FLUSH_LOG_ENTRY_COUNT;

  /** What one accounted step, a record or a chunk of the parallel loader, may add to the bound. */
  private static final int STEP = 2 * BOUND;

  /** A load of so many records is held to the same number of entries as one of a quarter. */
  private static final int RECORDS = 160_000;

  private static final int CHUNK_CHARS = 16_384;

  private enum Trigger {
    NONE {
      @Override
      JsonNodeTrx begin(final JsonResourceSession session, final AfterCommitState state) {
        return session.beginNodeTrx(state);
      }
    },
    NODES {
      @Override
      JsonNodeTrx begin(final JsonResourceSession session, final AfterCommitState state) {
        return session.beginNodeTrx(RECORDS / 8, state);
      }
    },
    TIME {
      @Override
      JsonNodeTrx begin(final JsonResourceSession session, final AfterCommitState state) {
        return session.beginNodeTrx(5, TimeUnit.MILLISECONDS, state);
      }
    };

    abstract JsonNodeTrx begin(JsonResourceSession session, AfterCommitState state);
  }

  @BeforeEach
  void lowerTheBound() {
    NodeStorageEngineWriter.setStorageEpochLogEntryCountForTesting(BOUND);
  }

  @AfterEach
  void restoreTheBound() {
    NodeStorageEngineWriter.setStorageEpochLogEntryCountForTesting(0);
  }

  static List<Arguments> loads() {
    final List<Arguments> loads = new ArrayList<>();
    for (final boolean parallel : new boolean[] {false, true}) {
      for (final AfterCommitState state : new AfterCommitState[] {AfterCommitState.KEEP_OPEN,
          AfterCommitState.KEEP_OPEN_ASYNC_FLUSH, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT}) {
        for (final Trigger trigger : Trigger.values()) {
          if (trigger != Trigger.TIME || state == AfterCommitState.KEEP_OPEN) {
            loads.add(Arguments.of(parallel, state, trigger, VersioningType.SLIDING_SNAPSHOT));
          }
        }
      }
      for (final VersioningType versioning : VersioningType.values()) {
        loads.add(Arguments.of(parallel, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT, Trigger.NODES, versioning));
      }
    }
    return loads;
  }

  @ParameterizedTest
  @MethodSource("loads")
  @Verifies("TXN-309")
  void theLogOfALoadStaysBounded(final boolean parallel, final AfterCommitState state, final Trigger trigger,
      final VersioningType versioning, @TempDir final Path root) throws IOException {
    final Path store = root.toRealPath().resolve("db");
    final String json = json(RECORDS);
    Databases.createJsonDatabase(new DatabaseConfiguration(store));
    try (final var database = Databases.openJsonDatabase(store)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                   .storageType(StorageType.FILE_CHANNEL)
                                                   .versioningApproach(versioning)
                                                   .hashType(HashType.NONE)
                                                   .storeDiffs(false)
                                                   .storeNodeHistory(false)
                                                   .build());
      try (final var session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = trigger.begin(session, state)) {
        final int before = session.getMostRecentRevisionNumber();
        final TransactionIntentLog log = ((NodeStorageEngineWriter) writer.getStorageEngineWriter()).getLog();
        final Path data = store.resolve("resources").resolve(RESOURCE).resolve("data");
        final long dataBytes = bytesOf(data.resolve("sirix.data"));
        final WatchedReader input = new WatchedReader(json, log, data);
        if (parallel) {
          ParallelBulkJsonImporter.assemble(writer, input, CHUNK_CHARS, 2);
        } else {
          BulkJsonTreeAssembler.assemble(writer, input);
        }
        assertTrue(input.most <= BOUND + STEP, "live entries during the load: " + input.most);
        assertTrue(trigger == Trigger.TIME || session.getMostRecentRevisionNumber() == before,
            "a step of the load is no revision");
        final boolean spills = state == AfterCommitState.KEEP_OPEN;
        assertEquals(spills, input.spilledBytes > 0, "pages go to the spill file: " + input.spilledBytes);
        if (trigger != Trigger.TIME) {
          assertEquals(!spills, input.dataBytes > dataBytes, "pages go to the data file: " + input.dataBytes);
        }
        final int steps = StorageEpochTestSupport.rotatedEpochs(writer);
        assertTrue(steps * BOUND <= RECORDS / Constants.NDP_NODE_COUNT + 2 * BOUND,
            "a step waits until the log is full, and there were " + steps);
        writer.commit();
      }
    }
    Databases.clearGlobalCaches();
    try (final var database = Databases.openJsonDatabase(store);
        final var session = database.beginResourceSession(RESOURCE)) {
      final StringWriter out = new StringWriter(json.length());
      JsonSerializer.newBuilder(session, out).build().call();
      assertEquals(json, out.toString());
    }
  }

  private static long bytesOf(final Path file) throws IOException {
    return Files.exists(file)
        ? Files.size(file)
        : 0L;
  }

  private static String json(final int records) {
    final StringBuilder json = new StringBuilder("[");
    for (int record = 0; record < records; record++) {
      json.append(record == 0
          ? ""
          : ",").append(record * 0x9E37_79B9_7F4A_7C15L); // a page of rows takes next to nothing for numbers in a row
    }
    return json.append(']').toString();
  }

  /** Looks at the log whenever the loader asks for input. */
  private static final class WatchedReader extends Reader {

    private final StringReader input;

    private final TransactionIntentLog log;

    private final Path data;

    private volatile int most;

    private volatile long dataBytes;

    private volatile long spilledBytes;

    private WatchedReader(final String json, final TransactionIntentLog log, final Path data) {
      this.input = new StringReader(json);
      this.log = log;
      this.data = data;
    }

    @Override
    public int read(final char[] buffer, final int offset, final int length) throws IOException {
      most = Math.max(most, log.liveEntryCount());
      dataBytes = Math.max(dataBytes, bytesOf(data.resolve("sirix.data")));
      spilledBytes = Math.max(spilledBytes, bytesOf(data.resolve("sirix.spill")));
      return input.read(buffer, offset, Math.min(length, 1_024));
    }

    @Override
    public void close() {
      input.close();
    }
  }
}
