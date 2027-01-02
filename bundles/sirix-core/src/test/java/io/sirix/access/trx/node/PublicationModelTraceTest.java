package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.crash.WriteObserver;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageChannels;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.InterceptingProvider;
import io.sirix.io.fault.ModelTrace;
import io.sirix.io.fault.OwnJvm;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writes the traces against which {@code docs/model-checking/publication/Publication.tla} is
 * checked: readers that begin at every step of a commit, a session that closes under them, and a
 * second process.
 */
@Isolated
@EnabledIfEnvironmentVariable(named = "SIRIX_MODEL_TRACES", matches = ".+",
    disabledReason = "writes traces for docs/model-checking")
final class PublicationModelTraceTest {

  /** The store is created with this revision; the model calls it 0. */
  private static final int FIRST = 1;

  /** A closed session does not tell its newest revision. */
  private static final int CLOSED = -9;

  @TempDir
  private Path directory;

  private final List<Map<String, Object>> events = new ArrayList<>();

  private final Map<String, ExecutorService> threads = new HashMap<>();

  private final Map<String, JsonNodeReadOnlyTrx> readers = new HashMap<>();

  private final CountDownLatch created = new CountDownLatch(1);

  private final CountDownLatch goOn = new CountDownLatch(1);

  private volatile boolean pauseInCreate;

  /** What the readers do at a step of the commit. */
  private Consumer<String> atStep = _ -> {
  };

  private boolean staged;

  private Path store;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  private ResourceConfiguration configuration;

  private boolean committing;

  @BeforeEach
  void setUp() throws Exception {
    store = directory.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    StorageChannels.decorateWriterChannels(null);
    InterceptingProvider.install(StorageType.FILE_CHANNEL, (_, _, result) -> {
      if (pauseInCreate && Thread.currentThread().getName().equals("r1")) {
        pauseInCreate = false;
        emit("Created", "r1", 0);
        created.countDown();
        goOn.await();
      }
      return result;
    }, (method, _, result) -> {
      if (committing && method.getName().equals("writeUberPageReference")) {
        step("Forced");
      }
      return result;
    });
    StorageChannels.decorateWriterChannels(
        (file, channel, _) -> file.startsWith(store) && !file.endsWith(IOStorage.REVISIONS_FILENAME)
            ? WriteObserver.observe(channel, offset -> {
              if (committing && offset == IOStorage.SECONDARY_BEACON_OFFSET) {
                step("Beacon");
              } else if (committing && !staged && offset > IOStorage.PRIMARY_BEACON_OFFSET
                  && offset < IOStorage.SECONDARY_BEACON_OFFSET) {
                // The ring goes into the slot after the record and before the beacons.
                staged = true;
                step("Staged");
              }
            })
            : channel);
    AbstractNodeTrxImpl.asyncCommitTestHook = stage -> {
      if (stage.equals("after-publication")) {
        committing = false;
        step("Published");
      }
    };
    Databases.clearGlobalCaches();
  }

  @AfterEach
  void tearDown() throws Exception {
    goOn.countDown();
    threads.values().forEach(ExecutorService::shutdown);
    AbstractNodeTrxImpl.asyncCommitTestHook = null;
    StorageChannels.decorateWriterChannels(null);
    InterceptingProvider.uninstall(StorageType.FILE_CHANNEL);
    Databases.clearGlobalCaches();
  }

  @Test
  void readersBeginAtEveryStepOfACommit() throws Exception {
    open();
    commit();
    atStep = _ -> {
      for (final String kind : List.of("newest", "older", "above", "time")) {
        begin("r1", kind);
        end("r1");
      }
    };
    commit();
    atStep = _ -> {
    };
    close();
    ModelTrace.write("publication", "commit", events);
  }

  @Test
  void theSessionClosesUnderItsReaders() throws Exception {
    open();
    commit();
    begin("r2", "newest");
    pauseInCreate = true;
    final CompletableFuture<Void> late = CompletableFuture.runAsync(() -> beginNow("r1", "newest"), thread("r1"));
    assertTrue(created.await(20, TimeUnit.SECONDS), "the reader stops");
    emit("CloseStart", "p1", 0);
    session.close();
    emit("SessionClosed", "p1", 0);
    emit(readers.get("r2").isClosed()
        ? "ClosedUnder"
        : "StillOpen", "r2", 0);
    goOn.countDown();
    late.get(20, TimeUnit.SECONDS);
    end("r1");
    end("r2");
    database.close();
    emit("Unlocked", "p1", 0);
    ModelTrace.write("publication", "close", events);
  }

  @Test
  void aSecondProcess() throws Exception {
    open();
    commit();
    final Process process = OwnJvm.command(SecondProcess.class, List.of(), store.toString()).start();
    try (final BufferedReader answers =
        new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
      remote(process, answers, "open");
      commit();
      close();
      remote(process, answers, "open");
      remote(process, answers, "commit");
      final String refused = tryOpen();
      emit(refused, "p1", 0, 2);
      remote(process, answers, "close");
      open();
      begin("r1", "newest");
      end("r1");
      close();
    } finally {
      process.destroyForcibly();
      process.waitFor(10, TimeUnit.SECONDS);
    }
    ModelTrace.write("publication", "two-processes", events);
  }

  // ---- the program
  // ----------------------------------------------------------------------------------

  private String tryOpen() {
    try (final var second = Databases.openJsonDatabase(store)) {
      return "Opened";
    } catch (final RuntimeException refused) {
      return "OpenRefused";
    }
  }

  private void remote(final Process process, final BufferedReader answers, final String command) throws IOException {
    process.getOutputStream().write((command + "\n").getBytes(StandardCharsets.UTF_8));
    process.getOutputStream().flush();
    String line = answers.readLine();
    while (line != null && !line.startsWith("answer ")) {
      line = answers.readLine();
    }
    if (line == null) {
      throw new IOException("the second process ended");
    }
    final String[] words = line.split(" ");
    emit(words[1], "p2", 0, Integer.parseInt(words[2]) - FIRST);
  }

  private void open() {
    database = Databases.openJsonDatabase(store);
    session = database.beginResourceSession(FaultedStore.RESOURCE);
    configuration = session.getResourceConfig();
    emit("Opened", "p1", 0);
  }

  private void close() {
    emit("CloseStart", "p1", 0);
    session.close();
    emit("SessionClosed", "p1", 0);
    database.close();
    emit("Unlocked", "p1", 0);
  }

  private void commit() {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      FaultedStore.insert(writer, session.getMostRecentRevisionNumber());
      staged = false;
      committing = true;
      writer.commit();
    }
  }

  private void step(final String name) {
    emit(name, "p1", 0);
    atStep.accept(name);
  }

  private ExecutorService thread(final String name) {
    return threads.computeIfAbsent(name,
        key -> Executors.newSingleThreadExecutor(task -> Thread.ofPlatform().name(key).daemon().unstarted(task)));
  }

  private void begin(final String name, final String kind) {
    CompletableFuture.runAsync(() -> beginNow(name, kind), thread(name)).orTimeout(20, TimeUnit.SECONDS).join();
  }

  private void end(final String name) {
    CompletableFuture.runAsync(() -> {
      final JsonNodeReadOnlyTrx reader = readers.remove(name);
      if (reader != null) {
        reader.close();
      }
      emit("End", name, 0);
    }, thread(name)).orTimeout(20, TimeUnit.SECONDS).join();
  }

  private void beginNow(final String name, final String kind) {
    final int newest = session.getMostRecentRevisionNumber();
    final int asked = switch (kind) {
      case "newest" -> newest;
      case "older" -> FIRST;
      case "above" -> newest + 1;
      default -> -1;
    };
    emit(kind.equals("time")
        ? "AskTime"
        : kind.equals("newest")
            ? "AskNewest"
            : "AskOlder",
        name, asked - FIRST);
    try {
      final JsonNodeReadOnlyTrx reader = switch (kind) {
        case "newest" -> session.beginNodeReadOnlyTrx();
        case "time" -> session.beginNodeReadOnlyTrx(Instant.now().plusSeconds(1));
        default -> session.beginNodeReadOnlyTrx(asked);
      };
      readers.put(name, reader);
      emit("Reads", name, reader.getRevisionNumber() - FIRST);
    } catch (final RuntimeException | Error refused) {
      System.out.println(name + " " + kind + ": " + refused);
      emit("Refused", name, 0);
    }
  }

  private void emit(final String name, final String who, final int value) {
    emit(name, who, value, session.isClosed()
        ? CLOSED
        : session.getMostRecentRevisionNumber() - FIRST);
  }

  private synchronized void emit(final String name, final String who, final int value, final int head) {
    final Map<String, Object> state = new LinkedHashMap<>();
    state.put("who", who);
    state.put("value", value);
    state.put("head", head);
    state.put("beacon", ModelTrace.newestBeacon(configuration) - FIRST);
    events.add(ModelTrace.event(name, state));
  }

  /** Opens, commits to and closes the database as its input says. */
  public static final class SecondProcess {

    private SecondProcess() {}

    public static void main(final String[] arguments) throws IOException {
      final Path store = Path.of(arguments[0]);
      Database<JsonResourceSession> database = null;
      JsonResourceSession session = null;
      final BufferedReader commands = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
      for (String command = commands.readLine(); command != null; command = commands.readLine()) {
        String answer = "OpenRefused";
        int newest = 0;
        try {
          if (command.equals("open")) {
            database = Databases.openJsonDatabase(store);
            session = database.beginResourceSession(FaultedStore.RESOURCE);
            answer = "Opened";
          } else if (command.equals("commit")) {
            try (final JsonNodeTrx writer = session.beginNodeTrx()) {
              FaultedStore.insert(writer, 77);
              writer.commit();
            }
            answer = "Published";
          }
          newest = session.getMostRecentRevisionNumber();
          if (command.equals("close")) {
            session.close();
            database.close();
            answer = "Unlocked";
          }
        } catch (final RuntimeException refused) {
          System.out.println("refused: " + refused);
        }
        System.out.println("answer " + answer + " " + newest);
      }
    }
  }
}
