package io.sirix.access.trx.node;

import com.github.benmanes.caffeine.cache.Caffeine;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.cache.RevisionRootPageCacheKey;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.RevisionFileData;
import io.sirix.io.StorageProviders;
import io.sirix.io.StorageType;
import io.sirix.io.Writer;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultedStore.Flavor;
import io.sirix.io.fault.InterceptingProvider;
import io.sirix.io.fault.ModelTrace;
import io.sirix.io.filechannel.FileChannelReader;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PagePersister;
import io.sirix.page.RevisionRootPage;
import io.sirix.page.SerializationType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Writes the traces against which {@code docs/model-checking/truncate/Truncate.tla} is checked:
 * readers that open and read revisions while a writer commits, reverts and truncates.
 */
@Isolated
@EnabledIfEnvironmentVariable(named = "SIRIX_MODEL_TRACES", matches = ".+",
    disabledReason = "writes traces for docs/model-checking")
final class TruncateModelTraceTest {

  /** The store is created with this revision; the model calls it 0. */
  private static final int FIRST = 1;

  private static final int REVISIONS = 5;

  private static final int NOTHING = -1;

  private static final int FAILED = -2;

  @TempDir
  private Path directory;

  private final List<Map<String, Object>> events = new ArrayList<>();

  private final Map<Long, Integer> attemptOfTimestamp = new HashMap<>();

  private final Map<List<Integer>, Integer> attemptOfContent = new HashMap<>();

  private final Map<Integer, List<Integer>> contentOfRevision = new HashMap<>();

  /** One thread per reader, so that a paused one keeps its place. */
  private final Map<String, ExecutorService> threads = new HashMap<>();

  private final Map<String, JsonNodeReadOnlyTrx> readers = new HashMap<>();

  private final CountDownLatch paused = new CountDownLatch(1);

  private final CountDownLatch goOn = new CountDownLatch(1);

  /** Where the first reader stops: "root" or "page". */
  private volatile String pauseAt = "";

  /** A truncation waits for a root that is being loaded, so the reader has to go on inside of it. */
  private volatile boolean goOnAtTheBeacons;

  private Database<JsonResourceSession> database;

  private JsonResourceSession session;

  private FileChannel data;

  private FileChannel revisions;

  private int attempt;

  private boolean truncating;

  @BeforeEach
  void setUp() throws Exception {
    final Path store = directory.toRealPath().resolve("db");
    FaultedStore.create(store, Flavor.JSON, StorageType.FILE_CHANNEL);
    InterceptingProvider.install(StorageType.FILE_CHANNEL, this::reader, this::writer);
    Databases.clearGlobalCaches();
    database = Databases.openJsonDatabase(store);
    session = database.beginResourceSession(FaultedStore.RESOURCE);
    final Path file = ModelTrace.dataFile(session.getResourceConfig());
    data = FileChannel.open(file, StandardOpenOption.READ);
    revisions = FileChannel.open(file.resolveSibling(IOStorage.REVISIONS_FILENAME), StandardOpenOption.READ);
    attemptOfContent.put(List.of(), 0);
    contentOfRevision.put(FIRST, List.of());
    attemptOfTimestamp.put(timestamp(FIRST), 0);
    evict();
    events.clear();
  }

  @AfterEach
  void tearDown() throws Exception {
    goOn.countDown();
    threads.values().forEach(ExecutorService::shutdown);
    session.close();
    database.close();
    data.close();
    revisions.close();
    InterceptingProvider.uninstall(StorageType.FILE_CHANNEL);
    Databases.clearGlobalCaches();
  }

  @Test
  void commitsAndAReversion() throws Exception {
    commits(2);
    open("r1", 1);
    answer("r1");
    commits(1);
    open("r2", 3);
    answer("r2");
    close("r2");
    revert(1);
    open("r2", 4);
    answer("r2");
    close("r2");
    close("r1");
    ModelTrace.write("truncate", "revert", events);
  }

  @Test
  void aTruncationWithoutReaders() throws Exception {
    commits(3);
    open("r1", 2);
    answer("r1");
    close("r1");
    truncate(1);
    commits(2);
    open("r1", 2);
    answer("r1");
    close("r1");
    open("r1", 0);
    answer("r1");
    close("r1");
    ModelTrace.write("truncate", "truncate", events);
  }

  @Test
  void aTruncationUnderAnOpenReader() throws Exception {
    commits(2);
    open("r1", 2);
    open("r2", 1);
    truncate(1);
    answer("r1");
    close("r1");
    truncate(1);
    answer("r2");
    close("r2");
    ModelTrace.write("truncate", "open-reader", events);
  }

  @Test
  void aReaderPausedAtTheRoot() throws Exception {
    pausedReader("root");
  }

  @Test
  void aReaderPausedAtThePage() throws Exception {
    pausedReader("page");
  }

  private void pausedReader(final String at) throws Exception {
    commits(2);
    evict();
    pauseAt = at;
    final CountDownLatch removed = new CountDownLatch(1);
    goOnAtTheBeacons = at.equals("root");
    final CompletableFuture<Void> late = CompletableFuture.runAsync(() -> {
      openNow("r1", 2);
      if (at.equals("root")) {
        // Its answer must not fall between the cut of the files and the event that reports the cut.
        await(removed);
      }
      answerNow("r1");
      closeNow("r1");
    }, thread("r1"));
    assertTrue(paused.await(20, TimeUnit.SECONDS), "the reader stops");
    final boolean done = truncate(1);
    removed.countDown();
    goOn.countDown();
    late.get(20, TimeUnit.SECONDS);
    if (!done) {
      truncate(1);
    }
    commits(1);
    open("r2", 2);
    answer("r2");
    close("r2");
    ModelTrace.write("truncate", "paused-" + at, events);
  }

  private static void await(final CountDownLatch latch) {
    try {
      assertTrue(latch.await(20, TimeUnit.SECONDS), "the truncation ends");
    } catch (final InterruptedException interrupted) {
      throw new IllegalStateException(interrupted);
    }
  }

  // ---- the program
  // ----------------------------------------------------------------------------------

  private void commits(final int count) {
    for (int i = 0; i < count; i++) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        FaultedStore.insert(writer, 1_000 + attempt + 1);
        final List<Integer> content = new ArrayList<>(contentOfRevision.get(session.getMostRecentRevisionNumber()));
        content.addFirst(1_000 + attempt + 1);
        writer.commit();
        committed("Commit", content);
      }
    }
  }

  private void committed(final String name, final List<Integer> content) {
    attempt++;
    final int newest = session.getMostRecentRevisionNumber();
    contentOfRevision.put(newest, content);
    attemptOfContent.putIfAbsent(content, attempt);
    attemptOfTimestamp.put(timestamp(newest), attempt);
    emit(name, "writer", 0);
  }

  private void revert(final int revision) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.revertTo(FIRST + revision);
      FaultedStore.insert(writer, 1_000 + attempt + 1);
      final List<Integer> content = new ArrayList<>(contentOfRevision.get(FIRST + revision));
      content.addFirst(1_000 + attempt + 1);
      writer.commit();
      committed("Revert", content);
    }
  }

  /** Returns whether the truncation happened; an open reader of what it removes makes it refuse. */
  private boolean truncate(final int revision) {
    try (final StorageEngineWriter writer = session.beginStorageEngineWriter()) {
      truncating = true;
      writer.truncateTo(FIRST + revision);
      truncating = false;
      emit("TruncClear", "writer", revision);
      return true;
    } catch (final SirixRevisionInUseException refused) {
      truncating = false;
      emit("Refused", "writer", revision);
      return false;
    }
  }

  /** As after pressure of other resources on the caches. */
  private void evict() {
    final ResourceConfiguration configuration = session.getResourceConfig();
    Databases.clearCachesForResource(configuration.getDatabaseId(), configuration.getCacheIdentity());
    emit("Evict", "writer", 0);
  }

  private ExecutorService thread(final String name) {
    return threads.computeIfAbsent(name,
        key -> Executors.newSingleThreadExecutor(task -> Thread.ofPlatform().name(key).daemon().unstarted(task)));
  }

  private void open(final String name, final int revision) throws Exception {
    thread(name).submit(() -> openNow(name, revision)).get(20, TimeUnit.SECONDS);
  }

  private void answer(final String name) throws Exception {
    thread(name).submit(() -> answerNow(name)).get(20, TimeUnit.SECONDS);
  }

  private void close(final String name) throws Exception {
    thread(name).submit(() -> closeNow(name)).get(20, TimeUnit.SECONDS);
  }

  private void openNow(final String name, final int revision) {
    emit("Admit", name, revision);
    try {
      readers.put(name, session.beginNodeReadOnlyTrx(FIRST + revision));
      emit("Opened", name, revision);
    } catch (final RuntimeException | Error refused) {
      System.out.println(name + " open: " + refused);
    }
  }

  private void answerNow(final String name) {
    final JsonNodeReadOnlyTrx reader = readers.get(name);
    int answer = FAILED;
    if (reader != null) {
      try {
        final List<Integer> values = new ArrayList<>();
        reader.moveToDocumentRoot();
        reader.moveToFirstChild();
        for (boolean more = reader.moveToFirstChild(); more; more = reader.moveToRightSibling()) {
          values.add(reader.getNumberValue().intValue());
        }
        answer = attemptOfContent.getOrDefault(values, -3);
      } catch (final RuntimeException | Error failed) {
        System.out.println(name + " read: " + failed);
      }
    }
    emit("Answer", name, answer);
  }

  private void closeNow(final String name) {
    final JsonNodeReadOnlyTrx reader = readers.remove(name);
    if (reader != null) {
      reader.close();
    }
    emit("Close", name, 0);
  }

  // ---- the events
  // -----------------------------------------------------------------------------------

  private Object reader(final Method method, final Object[] arguments, final Object result) throws Throwable {
    final String name = Thread.currentThread().getName();
    if (!threads.containsKey(name)) {
      return result;
    }
    final String at = method.getName().equals("readRevisionRootPage")
        ? "root"
        : result instanceof KeyValueLeafPage
            ? "page"
            : "";
    if (at.equals("root")) {
      emit("RootRead", name, (int) arguments[0] - FIRST);
    }
    if (!at.isEmpty() && at.equals(pauseAt)) {
      pauseAt = "";
      if (at.equals("page")) {
        emit("PageRead", name, 0);
      }
      paused.countDown();
      goOn.await();
    }
    return result;
  }

  private Object writer(final Method method, final Object[] arguments, final Object result) {
    if (truncating && method.getName().equals("writeUberPageReference")) {
      emit("TruncBeacons", "writer", 0);
      if (goOnAtTheBeacons) {
        goOn.countDown();
      }
    } else if (truncating && method.getName().equals("truncateTo")) {
      emit("TruncCut", "writer", 0);
    }
    return result;
  }

  private synchronized void emit(final String name, final String who, final int value) {
    final Map<String, Object> state = new LinkedHashMap<>();
    state.put("who", who);
    state.put("value", value);
    state.put("head", session.getMostRecentRevisionNumber() - FIRST);
    final List<Integer> file = new ArrayList<>();
    final List<Integer> cached = new ArrayList<>();
    final ResourceConfiguration configuration = session.getResourceConfig();
    final var roots = Databases.getGlobalBufferManager().getRevisionRootPageCache().asMap();
    for (int revision = FIRST; revision < FIRST + REVISIONS; revision++) {
      file.add(attemptOfTimestamp.getOrDefault(timestamp(revision), NOTHING));
      final RevisionRootPage root = roots.get(
          new RevisionRootPageCacheKey(configuration.getDatabaseId(), configuration.getCacheIdentity(), revision));
      cached.add(root == null
          ? NOTHING
          : attemptOfTimestamp.getOrDefault(root.getRevisionTimestampMicros(), NOTHING));
    }
    state.put("file", file);
    state.put("roots", cached);
    events.add(ModelTrace.event(name, state));
  }

  /** The time stamp in the root of a revision as the file holds it now, past every cache. */
  private long timestamp(final int revision) {
    final var reader =
        new FileChannelReader(data, revisions, new ByteHandlerPipeline(session.getResourceConfig().byteHandlePipeline),
            SerializationType.DATA, new PagePersister(), Caffeine.newBuilder().<Integer, RevisionFileData>build());
    try {
      return reader.readRevisionRootPage(revision, session.getResourceConfig()).getRevisionTimestampMicros();
    } catch (final RuntimeException absent) {
      return Long.MIN_VALUE;
    }
  }
}
