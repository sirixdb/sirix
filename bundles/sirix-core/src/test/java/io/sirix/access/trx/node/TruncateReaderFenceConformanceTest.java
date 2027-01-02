package io.sirix.access.trx.node;

import com.google.gson.JsonParser;
import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.User;
import io.sirix.access.trx.TransactionManagerImpl;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.access.trx.node.xml.XmlIndexController;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.Transaction;
import io.sirix.api.WritePrecondition;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.exception.SirixPreconditionFailedException;
import io.sirix.exception.SirixPreconditionFailedException.Failure;
import io.sirix.exception.SirixRevisionInUseException;
import io.sirix.exception.SirixRevisionInUseException.OpenReader;
import io.sirix.exception.SirixRevisionInUseException.ReaderKind;
import io.sirix.exception.TransactionCommitException;
import io.sirix.exception.TransactionCommitException.Outcome;
import io.sirix.index.ChangeListener;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.io.StorageType;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Conformance tests of the reader fence of TXN-404, derived from the entry: an explicit truncation
 * refuses at once, by name and without any change, while an open reader of the process holds a
 * revision it would remove, and a reader that races it never ends up on a removed revision.
 *
 * <p>
 * Every fixture holds revisions 1 to 4. The first child of the root of revision {@code n} is
 * labelled {@code r<n>}, so a reader shows which history it reads. Races are driven by the stages
 * that {@link TruncationFence#testHook} reports; no test sleeps.
 */
@Isolated
@Verifies("TXN-404")
@Timeout(60)
final class TruncateReaderFenceConformanceTest {

  private static final String RESOURCE = "resource";

  private static final int HEAD = 4;

  private static final int TARGET = 2;

  @TempDir
  Path directory;

  enum Model {
    JSON, XML;

    void create(final Path path) {
      assertTrue(this == JSON
          ? Databases.createJsonDatabase(new DatabaseConfiguration(path))
          : Databases.createXmlDatabase(new DatabaseConfiguration(path)));
    }

    Database<? extends ResourceSession<?, ?>> open(final Path path) {
      final User user = new User("user", UUID.randomUUID());
      return this == JSON
          ? Databases.openJsonDatabase(path, user)
          : Databases.openXmlDatabase(path, user);
    }
  }

  /**
   * Every backend this platform can truncate; MappedTruncateRefusalConformanceTest has the refusal.
   */
  static Stream<Arguments> stores() {
    return Stream.of(Model.values())
                 .flatMap(model -> Stream.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED)
                                         .filter(storage -> storage != StorageType.MEMORY_MAPPED || !OS.isWindows())
                                         .map(storage -> Arguments.of(model, storage)));
  }

  @AfterEach
  void removeHook() {
    TruncationFence.testHook = null;
  }

  @ParameterizedTest
  @MethodSource("stores")
  void refusesReadersAboveTheTargetByNameAndChangesNothing(final Model model, final StorageType storage)
      throws Exception {
    try (Fixture fixture = new Fixture(model, storage)) {
      final NodeReadOnlyTrx below = fixture.session.beginNodeReadOnlyTrx(1);
      final NodeReadOnlyTrx at = fixture.session.beginNodeReadOnlyTrx(TARGET);
      final NodeReadOnlyTrx head = fixture.session.beginNodeReadOnlyTrx(HEAD);
      final NodeReadOnlyTrx above = fixture.session.beginNodeReadOnlyTrx(3);
      try (NodeTrx writer = fixture.session.beginNodeTrx()) {
        write(writer, "pending");
        final Map<String, String> files = fixture.files();
        final String incarnation = fixture.incarnationId();
        final List<?> history = fixture.session.getHistory();

        final SirixRevisionInUseException refusal =
            assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));

        assertEquals(TARGET, refusal.getTargetRevision());
        assertEquals(List.of(new OpenReader(ReaderKind.NODE_READ_TRANSACTION, above.getId(), 3),
            new OpenReader(ReaderKind.NODE_READ_TRANSACTION, head.getId(), HEAD)), refusal.getReaders());
        assertEquals(files, fixture.files());
        assertEquals(incarnation, fixture.incarnationId());
        assertEquals(HEAD, fixture.session.getMostRecentRevisionNumber());
        assertEquals(history, fixture.session.getHistory());
        assertEquals(HEAD + 1, writer.getRevisionNumber());
        assertEquals("pending", label(writer));
        assertEquals("r4", label(head));
        assertEquals("r3", label(above));

        // Each named reader blocks on its own.
        head.close();
        assertEquals(List.of(new OpenReader(ReaderKind.NODE_READ_TRANSACTION, above.getId(), 3)),
            assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET)).getReaders());
        above.close();
        writer.truncateTo(TARGET);
        writer.rollback();
      }
      assertEquals(TARGET, fixture.session.getMostRecentRevisionNumber());
      assertEquals("r1", label(below));
      assertEquals("r2", label(at));
      below.close();
      at.close();

      fixture.commit("new3");
      fixture.reopenCold();
      assertEquals(3, fixture.session.getMostRecentRevisionNumber());
      assertEquals("r2", fixture.labelAt(2));
      assertEquals("new3", fixture.labelAt(3));
    }
  }

  @ParameterizedTest
  @MethodSource("stores")
  void aRefusedTruncationLeavesTheWriterAbleToCommit(final Model model, final StorageType storage) {
    try (Fixture fixture = new Fixture(model, storage)) {
      try (NodeTrx writer = fixture.session.beginNodeTrx();
          NodeReadOnlyTrx reader = fixture.session.beginNodeReadOnlyTrx(HEAD)) {
        write(writer, "r5");
        assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
        writer.commit();
        assertEquals("r4", label(reader));
      }
      fixture.reopenCold();
      for (int revision = 1; revision <= 5; revision++) {
        assertEquals("r" + revision, fixture.labelAt(revision));
      }
    }
  }

  /** A write token of TXN-311 names a history: a refusal keeps that history, a truncation ends it. */
  @ParameterizedTest
  @MethodSource("stores")
  void aWriteTokenOutlivesARefusalAndEndsWithTheTruncation(final Model model, final StorageType storage) {
    try (Fixture fixture = new Fixture(model, storage)) {
      final WritePrecondition token =
          WritePrecondition.resourceUnchanged(fixture.session.getResourceConfig().getIncarnationId(), HEAD);
      try (NodeTrx writer = fixture.session.beginNodeTrx()) {
        try (NodeReadOnlyTrx reader = fixture.session.beginNodeReadOnlyTrx(HEAD)) {
          assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
          assertEquals("r4", label(reader));
        }
        assertDoesNotThrow(() -> writer.checkPrecondition(token));
        writer.truncateTo(TARGET);
        writer.rollback();
      }
      fixture.commit("new3");
      fixture.commit("new4");
      try (NodeTrx writer = fixture.session.beginNodeTrx()) {
        assertEquals(Failure.INCARNATION_MISMATCH,
            assertThrows(SirixPreconditionFailedException.class, () -> writer.checkPrecondition(token)).getFailure());
      }
    }
  }

  @ParameterizedTest
  @MethodSource("stores")
  void aStorageEngineWriterIsRefusedAlike(final Model model, final StorageType storage) throws Exception {
    try (Fixture fixture = new Fixture(model, storage);
        StorageEngineWriter writer = fixture.session.beginStorageEngineWriter()) {
      final Map<String, String> files = fixture.files();
      try (StorageEngineReader reader = fixture.session.beginStorageEngineReader(3)) {
        final SirixRevisionInUseException refusal =
            assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
        assertEquals(List.of(new OpenReader(ReaderKind.STORAGE_ENGINE_READER, reader.getTrxId(), 3)),
            refusal.getReaders());
        assertEquals(files, fixture.files());
        writer.truncateTo(3);
      }
      assertSame(writer, writer.truncateTo(TARGET));
      assertEquals(TARGET, fixture.session.getMostRecentRevisionNumber());
    }
  }

  /** What can hold a revision: opened by the user at {@code revision}, released by closing it. */
  enum Holder {
    NODE_READER(ReaderKind.NODE_READ_TRANSACTION) {
      @Override
      AutoCloseable hold(final Fixture fixture, final int revision) {
        return fixture.session.beginNodeReadOnlyTrx(revision);
      }
    },
    STORAGE_READER(ReaderKind.STORAGE_ENGINE_READER) {
      @Override
      AutoCloseable hold(final Fixture fixture, final int revision) {
        return fixture.session.beginStorageEngineReader(revision);
      }
    },
    PATH_SUMMARY(ReaderKind.STORAGE_ENGINE_READER) {
      @Override
      AutoCloseable hold(final Fixture fixture, final int revision) {
        return fixture.session.openPathSummary(revision);
      }
    },
    THREAD_SHARED_READER(ReaderKind.NODE_READ_TRANSACTION) {
      @Override
      AutoCloseable hold(final Fixture fixture, final int revision) {
        fixture.session.getOrCreateSharedReadOnlyTrx(revision);
        return () -> fixture.session.closeSharedReadOnlyTrxs(revision);
      }
    },
    SECOND_SESSION(ReaderKind.NODE_READ_TRANSACTION) {
      @Override
      AutoCloseable hold(final Fixture fixture, final int revision) {
        // One handle has one session of a resource, so a second session needs a handle of its own.
        final Database<? extends ResourceSession<?, ?>> handle = fixture.model.open(fixture.path);
        final ResourceSession<?, ?> session = handle.beginResourceSession(RESOURCE);
        assertNotSame(fixture.session, session);
        session.beginNodeReadOnlyTrx(revision);
        return () -> {
          session.close();
          handle.close();
        };
      }
    },
    SECOND_HANDLE(ReaderKind.STORAGE_ENGINE_READER) {
      @Override
      AutoCloseable hold(final Fixture fixture, final int revision) {
        final Database<? extends ResourceSession<?, ?>> handle = fixture.model.open(fixture.path);
        handle.beginResourceSession(RESOURCE).openPathSummary(revision);
        return handle;
      }
    };

    private final ReaderKind kind;

    Holder(final ReaderKind kind) {
      this.kind = kind;
    }

    abstract AutoCloseable hold(Fixture fixture, int revision);
  }

  @ParameterizedTest
  @EnumSource(Holder.class)
  void everyHolderOfARemovedRevisionBlocksUntilItIsClosed(final Holder holder) throws Exception {
    for (final Model model : Model.values()) {
      try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
          AutoCloseable kept = holder.hold(fixture, TARGET);
          NodeTrx writer = fixture.session.beginNodeTrx()) {
        final AutoCloseable removed = holder.hold(fixture, TARGET + 1);
        final SirixRevisionInUseException refusal =
            assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
        assertEquals(1, refusal.getReaders().size());
        assertEquals(holder.kind, refusal.getReaders().getFirst().kind());
        assertEquals(TARGET + 1, refusal.getReaders().getFirst().revision());
        removed.close();
        writer.truncateTo(TARGET);
        assertEquals(TARGET, fixture.session.getMostRecentRevisionNumber());
        writer.rollback();
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void theViewOfARunningPostCommitHookBlocksWithoutAWait(final Model model) {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL)) {
      final CountDownLatch entered = new CountDownLatch(1);
      final CountDownLatch finish = new CountDownLatch(1);
      final AtomicReference<String> seen = new AtomicReference<>();
      try (NodeTrx writer = fixture.session.beginNodeTrx()) {
        writer.addPostCommitHook(view -> {
          entered.countDown();
          await(finish);
          seen.set(label(view));
        });
        write(writer, "r5");
        writer.commit();
        await(entered);
        // The hook runs until the refusal has been observed, so a truncation that waited for it
        // could end in nothing but a timeout.
        final SirixRevisionInUseException refusal =
            assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
        assertEquals(List.of(HEAD + 1), refusal.getReaders().stream().map(OpenReader::revision).toList());
        finish.countDown();
        fixture.awaitIdle();
        assertEquals("r5", seen.get());
        writer.truncateTo(TARGET);
        assertEquals(TARGET, fixture.session.getMostRecentRevisionNumber());
      } finally {
        finish.countDown();
      }
    }
  }

  /**
   * Derived maintenance is told of a revision this way. A truncation lets a running callback finish,
   * but finds no reader to refuse for.
   */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aRunningRevisionSignalIsNoReader(final Model model) {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL)) {
      final InternalResourceSession<?, ?> session = (InternalResourceSession<?, ?>) fixture.session;
      final Thread truncating = Thread.currentThread();
      final CountDownLatch entered = new CountDownLatch(1);
      final AtomicBoolean started = new AtomicBoolean();
      final AtomicBoolean decided = new AtomicBoolean();
      final List<Integer> signalled = new CopyOnWriteArrayList<>();
      final IntConsumer signal = revision -> {
        signalled.add(revision);
        entered.countDown();
        // Until the truncation waits for this callback, or has been decided without doing so.
        while (!decided.get() && !(started.get() && isWaiting(truncating))) {
          Thread.onSpinWait();
        }
      };
      session.addRevisionSignal(signal);
      try (NodeTrx writer = fixture.session.beginNodeTrx()) {
        write(writer, "r5");
        writer.commit();
        await(entered);
        started.set(true);
        writer.truncateTo(TARGET);
      } finally {
        decided.set(true);
      }
      fixture.awaitIdle();
      assertEquals(TARGET, fixture.session.getMostRecentRevisionNumber());
      session.removeRevisionSignal(signal);
      assertEquals(HEAD + 1, signalled.getFirst());
      signalled.clear();
      fixture.commit("again");
      assertEquals(List.of(), signalled, "a removed signal is not told");
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void anUnsupportedBackendIsRefusedBeforeItsReadersAreAsked(final Model model) {
    try (Fixture fixture = new Fixture(model, StorageType.IN_MEMORY);
        NodeReadOnlyTrx reader = fixture.session.beginNodeReadOnlyTrx(HEAD);
        NodeTrx writer = fixture.session.beginNodeTrx()) {
      write(writer, "r5");
      assertThrows(UnsupportedOperationException.class, () -> writer.truncateTo(TARGET));
      assertEquals(HEAD, fixture.session.getMostRecentRevisionNumber());
      assertEquals("r5", label(writer), "pending changes must survive");
      writer.commit();
      assertEquals("r5", fixture.labelAt(5));
      assertEquals("r4", label(reader));
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void anInvalidTargetIsRefusedBeforeItsReadersAreAsked(final Model model) throws Exception {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
        NodeReadOnlyTrx reader = fixture.session.beginNodeReadOnlyTrx(HEAD);
        NodeTrx writer = fixture.session.beginNodeTrx()) {
      final Map<String, String> files = fixture.files();
      assertThrows(IllegalArgumentException.class, () -> writer.truncateTo(-1));
      assertThrows(IllegalArgumentException.class, () -> writer.truncateTo(HEAD + 1));
      assertThrows(IllegalArgumentException.class, () -> writer.getStorageEngineWriter().truncateTo(-1));
      assertThrows(IllegalArgumentException.class, () -> writer.getStorageEngineWriter().truncateTo(HEAD + 1));
      assertEquals(files, fixture.files());
      assertEquals("r4", label(reader));
    }
  }

  /** A reader that arrives while the check walks the open readers waits for its result only. */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aReaderThatArrivesDuringTheCheckMeetsItsDecision(final Model model) {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
        NodeTrx writer = fixture.session.beginNodeTrx()) {
      final FutureTask<String> removed = new FutureTask<>(() -> fixture.labelAt(HEAD));
      final FutureTask<String> retained = new FutureTask<>(() -> fixture.labelAt(TARGET));
      onStage("truncation.checking", () -> {
        awaitBlocked(Thread.ofPlatform().start(removed), removed);
        // A reader of a revision that stays is not held up, not even by the check.
        Thread.ofPlatform().start(retained);
        assertEquals("r2", get(retained));
      });
      writer.truncateTo(TARGET);
      final ExecutionException failure =
          assertThrows(ExecutionException.class, () -> removed.get(30, TimeUnit.SECONDS));
      assertInstanceOf(IllegalArgumentException.class, failure.getCause());
      assertEquals(0, fixture.openReaders());
      writer.rollback();
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void aReaderThatArrivesDuringARefusedCheckOpensAfterwards(final Model model) throws Exception {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
        NodeTrx writer = fixture.session.beginNodeTrx()) {
      final Map<String, String> files = fixture.files();
      final FutureTask<NodeReadOnlyTrx> blocking = new FutureTask<>(() -> fixture.session.beginNodeReadOnlyTrx(3));
      final Thread blocker = new Thread(blocking, "blocking-reader");
      final CountDownLatch constructed = new CountDownLatch(1);
      final CountDownLatch register = new CountDownLatch(1);
      final CountDownLatch registered = new CountDownLatch(1);
      final CountDownLatch refused = new CountDownLatch(1);
      final FutureTask<String> arrival = new FutureTask<>(() -> fixture.labelAt(HEAD));
      TruncationFence.testHook = stage -> {
        if (Thread.currentThread() == blocker) {
          if (stage.equals("reader.constructed")) {
            constructed.countDown();
            await(register);
          } else {
            registered.countDown();
            await(refused);
          }
        } else if (stage.equals("truncation.checking") && registered.getCount() != 0) {
          // The first check of the call has passed, so only the deciding one can find this reader.
          register.countDown();
          await(registered);
          awaitBlocked(Thread.ofPlatform().start(arrival), arrival);
        }
      };
      blocker.start();
      await(constructed);
      final SirixRevisionInUseException refusal =
          assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
      assertEquals(List.of(3), refusal.getReaders().stream().map(OpenReader::revision).toList());
      assertEquals(files, fixture.files());
      assertEquals("r4", get(arrival));
      refused.countDown();
      try (NodeReadOnlyTrx opened = get(blocking)) {
        assertEquals("r3", label(opened));
      }
      writer.truncateTo(TARGET);
      assertEquals(TARGET, fixture.session.getMostRecentRevisionNumber());
      writer.rollback();
    }
  }

  @ParameterizedTest
  @MethodSource("stores")
  void aReaderDuringTheRemovalFailsWithoutWaitingUnlessItsRevisionStays(final Model model, final StorageType storage) {
    try (Fixture fixture = new Fixture(model, storage); NodeTrx writer = fixture.session.beginNodeTrx()) {
      final AtomicReference<NodeReadOnlyTrx> kept = new AtomicReference<>();
      onStage("truncation.removing", () -> {
        final FutureTask<Void> arrivals = new FutureTask<>(() -> {
          assertThrows(IllegalArgumentException.class, () -> fixture.session.beginNodeReadOnlyTrx(TARGET + 1));
          assertThrows(IllegalArgumentException.class, () -> fixture.session.openPathSummary(HEAD));
          kept.set(fixture.session.beginNodeReadOnlyTrx(TARGET));
          return null;
        });
        Thread.ofPlatform().start(arrivals);
        // The removal waits for these arrivals here, so one that waited for the removal would hang.
        get(arrivals);
      });
      writer.truncateTo(TARGET);
      assertEquals("r2", label(kept.get()));
      kept.get().close();
      writer.rollback();
      assertEquals(0, fixture.openReaders());
    }
  }

  /** The reader is registered, but has not looked at the fence again when the truncation starts. */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aRegisteredReaderWinsAgainstALaterTruncation(final Model model) throws Exception {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
        NodeTrx writer = fixture.session.beginNodeTrx();
        Suspended reader = new Suspended(fixture, HEAD, "reader.registered")) {
      final SirixRevisionInUseException refusal =
          assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
      assertEquals(List.of(HEAD), refusal.getReaders().stream().map(OpenReader::revision).toList());
      final NodeReadOnlyTrx opened = reader.resume();
      assertEquals("r4", label(opened));
      assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
      opened.close();
      writer.truncateTo(TARGET);
      assertEquals(TARGET, fixture.session.getMostRecentRevisionNumber());
      assertEquals(0, fixture.openReaders());
      writer.rollback();
    }
  }

  /** The reader has read its revision root, but nobody can see it when the truncation runs. */
  @ParameterizedTest
  @MethodSource("stores")
  void aReaderOvertakenByATruncationDoesNotOpenTheRemovedRevision(final Model model, final StorageType storage) {
    try (Fixture fixture = new Fixture(model, storage);
        Suspended reader = new Suspended(fixture, HEAD, "reader.constructed")) {
      fixture.truncate(TARGET);
      final ExecutionException failure = assertThrows(ExecutionException.class, reader::resume);
      assertInstanceOf(IllegalArgumentException.class, failure.getCause());
      assertEquals(0, fixture.openReaders());
    }
  }

  /**
   * The definitions of a revision, once read, are kept; the thread that read them holds up nobody.
   */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aThreadThatReadTheIndexDefinitionsHoldsUpNoTruncation(final Model model) throws Exception {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL)) {
      final FutureTask<Object> reading = new FutureTask<>(() -> fixture.session.getRtxIndexController(TARGET));
      Thread.ofPlatform().daemon().start(reading);
      assertSame(reading.get(20, TimeUnit.SECONDS), fixture.session.getRtxIndexController(TARGET));

      final FutureTask<Void> truncation = new FutureTask<>(() -> {
        try (NodeTrx writer = fixture.session.beginNodeTrx()) {
          writer.truncateTo(TARGET);
        }
        return null;
      });
      Thread.ofPlatform().daemon().start(truncation);
      truncation.get(20, TimeUnit.SECONDS);

      assertEquals(TARGET, fixture.session.getMostRecentRevisionNumber());
    }
  }

  @ParameterizedTest
  @MethodSource("stores")
  void aReaderOvertakenByATruncationOpensTheRevisionThatReusesItsNumber(final Model model, final StorageType storage)
      throws Exception {
    try (Fixture fixture = new Fixture(model, storage);
        Suspended reader = new Suspended(fixture, HEAD, "reader.constructed")) {
      fixture.truncate(TARGET);
      fixture.commit("new3");
      fixture.commit("new4");
      try (NodeReadOnlyTrx opened = reader.resume()) {
        assertEquals(HEAD, opened.getRevisionNumber());
        assertEquals("new4", label(opened));
        assertEquals(1, fixture.openReaders());
      }
      assertEquals(0, fixture.openReaders());
    }
  }

  /**
   * A session that starts on existing history once kept idle readers for path summaries. They held
   * revisions nobody could release, and served them again after the numbers had been reissued.
   */
  @ParameterizedTest
  @MethodSource("stores")
  void aPathSummaryNeverComesFromADestroyedHistory(final Model model, final StorageType storage) {
    try (Fixture fixture = new Fixture(model, storage)) {
      // Without a stored diff, the commit that reuses the number opens no path summary before we do.
      fixture.withoutStoredDiffs();
      fixture.reopenCold();
      fixture.session.openPathSummary(1).close();
      assertEquals(0, fixture.openReaders(), "the session keeps a reader open that no caller holds");
      fixture.truncate(TARGET);
      fixture.commit("new3");
      fixture.commit("new4");
      try (StorageEngineReader head = fixture.session.beginStorageEngineReader(HEAD);
          PathSummaryReader summary = fixture.session.openPathSummary(HEAD)) {
        assertEquals(committedAt(head), committedAt(summary.getStorageEngineReader()),
            "the path summary belongs to the revision that was truncated away");
      }
    }
  }

  /** Names and paths of a revision stay cached beyond its readers, and that by its number. */
  @ParameterizedTest
  @MethodSource("stores")
  void namesAndPathsNeverComeFromADestroyedHistory(final Model model, final StorageType storage) {
    try (Fixture fixture = new Fixture(model, storage)) {
      fixture.commitField("old5");
      assertEquals(Set.of("old5"), fixture.fieldNames(HEAD + 1));
      assertEquals(Set.of("old5"), fixture.pathNames(HEAD + 1));

      fixture.truncate(HEAD);
      fixture.commitField("new5");

      assertEquals(Set.of("new5"), fixture.fieldNames(HEAD + 1));
      assertEquals(Set.of("new5"), fixture.pathNames(HEAD + 1));
    }
  }

  /**
   * The index definitions of a revision are kept for its number. Definitions read from a removed
   * revision while it was being truncated away must not describe the one that reuses the number.
   */
  @ParameterizedTest
  @MethodSource("stores")
  void indexDefinitionsReadDuringATruncationAreThoseOfTheRevisionThatReusesTheNumber(final Model model,
      final StorageType storage) {
    try (Fixture fixture = new Fixture(model, storage)) {
      fixture.truncate(TARGET);
      fixture.commitWithNameIndex("indexed3");
      assertEquals(1, fixture.indexDefinitions(TARGET + 1));
      fixture.reopenCold();
      onStage("controller.created", () -> {
        fixture.truncate(TARGET);
        fixture.commit("plain3");
      });
      assertEquals(0, fixture.indexDefinitions(TARGET + 1), "asked while the revision was replaced");
      assertEquals(0, fixture.indexDefinitions(TARGET + 1), "asked again afterwards");
    }
  }

  /**
   * The number of a revision that does not exist yet can be asked about; the answer is not kept for
   * it.
   */
  @ParameterizedTest
  @MethodSource("stores")
  void indexDefinitionsAskedForTooEarlyAreNotKept(final Model model, final StorageType storage) {
    try (Fixture fixture = new Fixture(model, storage)) {
      assertEquals(0, fixture.indexDefinitions(HEAD + 1));
      fixture.commitWithNameIndex("indexed5");
      assertEquals(1, fixture.indexDefinitions(HEAD + 1));
      fixture.truncate(HEAD);
      assertEquals(0, fixture.indexDefinitions(HEAD + 1));
      fixture.commit("plain5");
      assertEquals(0, fixture.indexDefinitions(HEAD + 1));
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void indexDefinitionsOfARevisionBeingRemovedAreRefusedLikeItsReaders(final Model model) {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL)) {
      final AtomicBoolean asked = new AtomicBoolean();
      onStage("truncation.removing", () -> {
        assertThrows(IllegalArgumentException.class, () -> fixture.session.getRtxIndexController(HEAD));
        assertEquals(0, fixture.indexDefinitions(TARGET));
        asked.set(true);
      });
      fixture.truncate(TARGET);
      assertTrue(asked.get());
    }
  }

  /** The caller closes the reader the refusal names; whoever kept that reader opens a new one. */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aSharedReaderClosedToAllowATruncationIsReplaced(final Model model) {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
        NodeTrx writer = fixture.session.beginNodeTrx()) {
      assertEquals("r4", label(fixture.session.getOrCreateSharedReadOnlyTrx(HEAD)));
      final SirixRevisionInUseException refusal =
          assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(HEAD - 1));
      fixture.session.getNodeReadTrxByTrxId(refusal.getReaders().getFirst().id()).orElseThrow().close();

      final NodeReadOnlyTrx replaced = fixture.session.getOrCreateSharedReadOnlyTrx(HEAD);
      assertFalse(replaced.isClosed());
      assertEquals("r4", label(replaced));
      assertSame(replaced, fixture.session.getOrCreateSharedReadOnlyTrx(HEAD));
      replaced.close();

      writer.truncateTo(HEAD - 1);
      writer.rollback();
      write(writer, "new4");
      writer.commit();
      assertEquals("new4", label(fixture.session.getOrCreateSharedReadOnlyTrx(HEAD)));
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void compensationOutlastsTheViewsOfItsOwnCommits(final Model model) {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
        TransactionManagerImpl manager = new TransactionManagerImpl()) {
      final NodeTrx first = fixture.session.beginNodeTrx();
      final NodeTrx second = fixture.secondResource().beginNodeTrx();
      final Thread committer = Thread.currentThread();
      final CountDownLatch entered = new CountDownLatch(1);
      final AtomicBoolean committed = new AtomicBoolean();
      first.addPostCommitHook(view -> {
        entered.countDown();
        // Hold the view until the coordinator waits for it, or has finished without doing so.
        while (!committed.get() && !isWaiting(committer)) {
          Thread.onSpinWait();
        }
      });
      write(first, "r5");
      write(second, "never");
      final IllegalStateException veto = new IllegalStateException("veto");
      second.addPreCommitHook(writer -> {
        final boolean interrupted = Thread.interrupted();
        while (entered.getCount() != 0) {
          Thread.onSpinWait();
        }
        assertFalse(interrupted);
        throw veto;
      });
      final Transaction transaction = manager.beginTransaction().add(first).add(second);
      final TransactionCommitException failure;
      try {
        failure = assertThrows(TransactionCommitException.class, transaction::commit);
      } finally {
        committed.set(true);
      }
      assertSame(veto, failure.getCause());
      assertArrayEquals(new Throwable[0], failure.getSuppressed());
      assertEquals(Outcome.COMPENSATED, failure.getOutcome());
      assertEquals(HEAD, fixture.session.getMostRecentRevisionNumber());
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void compensationReportsAnotherReaderOfItsCommit(final Model model) {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
        TransactionManagerImpl manager = new TransactionManagerImpl()) {
      final NodeTrx first = fixture.session.beginNodeTrx();
      final NodeTrx second = fixture.secondResource().beginNodeTrx();
      write(first, "r5");
      write(second, "never");
      final AtomicReference<NodeReadOnlyTrx> reader = new AtomicReference<>();
      second.addPreCommitHook(writer -> {
        reader.set(fixture.session.beginNodeReadOnlyTrx(HEAD + 1));
        throw new IllegalStateException("veto");
      });
      final Transaction transaction = manager.beginTransaction().add(first).add(second);
      final TransactionCommitException failure = assertThrows(TransactionCommitException.class, transaction::commit);
      assertEquals(Outcome.INCOMPLETE, failure.getOutcome());
      assertEquals(1, failure.getSuppressed().length);
      final SirixRevisionInUseException refusal =
          assertInstanceOf(SirixRevisionInUseException.class, failure.getSuppressed()[0].getCause());
      assertEquals(reader.get().getId(), refusal.getReaders().getFirst().id());
      assertEquals("r5", label(reader.get()));
      reader.get().close();
      first.truncateTo(HEAD);
      assertEquals(HEAD, fixture.session.getMostRecentRevisionNumber());
    }
  }

  @ParameterizedTest
  @EnumSource(Model.class)
  void indexMaintenanceOfPendingChangesEndsWithTheTruncationAndNotWithItsRefusal(final Model model) throws Exception {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL);
        NodeTrx writer = fixture.session.beginNodeTrx()) {
      final AtomicInteger aborts = new AtomicInteger();
      observeIndexMaintenance(fixture, writer, new ChangeListener() {
        @Override
        public void listen(final IndexController.ChangeType type, final ImmutableNode node, final long pathNodeKey) {
          // Only the end of the maintenance matters here.
        }

        @Override
        public void transactionAborted() {
          aborts.incrementAndGet();
        }
      });
      try (NodeReadOnlyTrx reader = fixture.session.beginNodeReadOnlyTrx(HEAD)) {
        assertThrows(SirixRevisionInUseException.class, () -> writer.truncateTo(TARGET));
        assertEquals(HEAD, reader.getRevisionNumber());
      }
      assertEquals(0, aborts.get());
      writer.truncateTo(TARGET);
      assertEquals(1, aborts.get());
      writer.rollback();
    }
  }

  /**
   * Listeners come from index definitions only, so the observer takes the place of the writer's own.
   */
  private static void observeIndexMaintenance(final Fixture fixture, final NodeTrx writer,
      final ChangeListener listener) throws ReflectiveOperationException {
    final IndexController<?, ?> controller = fixture.session.getWtxIndexController(writer.getRevisionNumber());
    final Field listeners = AbstractIndexController.class.getDeclaredField("listenerSnapshot");
    listeners.setAccessible(true);
    listeners.set(controller, new ChangeListener[] {listener});
  }

  /**
   * The fence knows every open session, but must not keep a closed one, or its database handle,
   * alive.
   */
  @ParameterizedTest
  @EnumSource(Model.class)
  void aClosedSessionIsNotRetained(final Model model) throws Exception {
    try (Fixture fixture = new Fixture(model, StorageType.FILE_CHANNEL)) {
      final ReferenceQueue<Object> collected = new ReferenceQueue<>();
      final WeakReference<Object> closed = openAndCloseASession(fixture, collected);
      // GC is an ownership oracle here; the bounded retry is only a collector/hang guard.
      for (int round = 0; round < 30 && closed.get() != null; round++) {
        System.gc();
        collected.remove(100);
      }
      assertNull(closed.get(), "a closed session must not be retained");
      assertEquals(HEAD, fixture.session.getMostRecentRevisionNumber());
    }
  }

  private static WeakReference<Object> openAndCloseASession(final Fixture fixture,
      final ReferenceQueue<Object> collected) {
    try (Database<? extends ResourceSession<?, ?>> handle = fixture.model.open(fixture.path);
        ResourceSession<?, ?> session = handle.beginResourceSession(RESOURCE)) {
      return new WeakReference<>(session, collected);
    }
  }

  private static long committedAt(final StorageEngineReader reader) {
    return reader.getActualRevisionRootPage().getRevisionTimestampMicros();
  }

  private static void write(final NodeTrx writer, final String label) {
    writer.moveTo(0);
    if (writer instanceof JsonNodeTrx json) {
      if (!json.moveToFirstChild()) {
        json.insertArrayAsFirstChild();
      }
      json.insertStringValueAsFirstChild(label);
    } else {
      final XmlNodeTrx xml = (XmlNodeTrx) writer;
      if (!xml.moveToFirstChild()) {
        xml.insertElementAsFirstChild(new QNm("root"));
      }
      xml.insertElementAsFirstChild(new QNm(label));
    }
  }

  private static String label(final NodeReadOnlyTrx reader) {
    reader.moveTo(0);
    if (reader instanceof JsonNodeReadOnlyTrx json) {
      assertTrue(json.moveToFirstChild());
      assertTrue(json.moveToFirstChild());
      return json.getValue();
    }
    final XmlNodeReadOnlyTrx xml = (XmlNodeReadOnlyTrx) reader;
    assertTrue(xml.moveToFirstChild());
    assertTrue(xml.moveToFirstChild());
    return xml.getName().getLocalName();
  }

  /** Run {@code action} once, at the next occurrence of {@code stage}. */
  private static void onStage(final String stage, final Runnable action) {
    final AtomicBoolean pending = new AtomicBoolean(true);
    TruncationFence.testHook = reached -> {
      if (reached.equals(stage) && pending.getAndSet(false)) {
        action.run();
      }
    };
  }

  private static void awaitBlocked(final Thread thread, final FutureTask<?> task) {
    while (!task.isDone() && !isWaiting(thread)) {
      Thread.onSpinWait();
    }
    assertFalse(task.isDone(), "the reader did not wait for the check");
  }

  private static boolean isWaiting(final Thread thread) {
    final Thread.State state = thread.getState();
    return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING;
  }

  private static void await(final CountDownLatch latch) {
    try {
      assertTrue(latch.await(30, TimeUnit.SECONDS));
    } catch (final InterruptedException interrupted) {
      throw new AssertionError(interrupted);
    }
  }

  private static <T> T get(final FutureTask<T> task) {
    try {
      return task.get(30, TimeUnit.SECONDS);
    } catch (final Exception failure) {
      throw new AssertionError(failure);
    }
  }

  /** A node reader whose opening stops at one stage of the fence until {@link #resume()}. */
  private static final class Suspended implements AutoCloseable {
    private final CountDownLatch proceed = new CountDownLatch(1);
    private final FutureTask<NodeReadOnlyTrx> opening;

    Suspended(final Fixture fixture, final int revision, final String stage) {
      opening = new FutureTask<>(() -> fixture.session.beginNodeReadOnlyTrx(revision));
      final Thread thread = new Thread(opening, "suspended-reader");
      final CountDownLatch reached = new CountDownLatch(1);
      final AtomicBoolean pending = new AtomicBoolean(true);
      TruncationFence.testHook = current -> {
        if (Thread.currentThread() == thread && current.equals(stage) && pending.getAndSet(false)) {
          reached.countDown();
          await(proceed);
        }
      };
      thread.start();
      await(reached);
    }

    NodeReadOnlyTrx resume() throws Exception {
      proceed.countDown();
      return opening.get(30, TimeUnit.SECONDS);
    }

    @Override
    public void close() {
      proceed.countDown();
      TruncationFence.testHook = null;
    }
  }

  private final class Fixture implements AutoCloseable {
    private final Model model;
    private final Path path;
    private final StorageType storage;
    private Database<? extends ResourceSession<?, ?>> database;
    private AbstractResourceSession<?, ?> session;

    Fixture(final Model model, final StorageType storage) {
      this.model = model;
      this.storage = storage;
      path = directory.resolve("database-" + model + '-' + storage);
      model.create(path);
      database = model.open(path);
      session = createResource(RESOURCE);
      for (int revision = 1; revision <= HEAD; revision++) {
        commit("r" + revision);
      }
    }

    private AbstractResourceSession<?, ?> createResource(final String name) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(name).storageType(storage).buildPathSummary(true).build()));
      return (AbstractResourceSession<?, ?>) database.beginResourceSession(name);
    }

    AbstractResourceSession<?, ?> secondResource() {
      return createResource("second");
    }

    void commit(final String label) {
      try (NodeTrx writer = session.beginNodeTrx()) {
        write(writer, label);
        writer.commit();
      }
      awaitIdle();
    }

    /** Commit a node with a name of its own below the root: a field, or an element. */
    void commitField(final String name) {
      try (NodeTrx writer = session.beginNodeTrx()) {
        final NodeCursor cursor = (NodeCursor) writer;
        cursor.moveToDocumentRoot();
        assertTrue(cursor.moveToFirstChild());
        if (writer instanceof JsonNodeTrx json) {
          json.insertObjectAsFirstChild();
          json.insertObjectRecordAsFirstChild(name, new NumberValue(1));
        } else {
          ((XmlNodeTrx) writer).insertElementAsFirstChild(new QNm(name));
        }
        writer.commit();
      }
      awaitIdle();
    }

    /** The names of the revision's nodes that {@link #commitField} wrote. */
    Set<String> fieldNames(final int revision) {
      final Set<String> names = new TreeSet<>();
      try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        reader.moveTo(0);
        for (final var axis = new DescendantAxis((NodeCursor) reader); axis.hasNext();) {
          axis.nextLong();
          addField(names, reader.getName());
        }
      }
      return names;
    }

    /** The same names, as the revision's path summary has them. */
    Set<String> pathNames(final int revision) {
      final Set<String> names = new TreeSet<>();
      try (PathSummaryReader summary = session.openPathSummary(revision)) {
        for (final var axis = new DescendantAxis(summary); axis.hasNext();) {
          axis.nextLong();
          addField(names, summary.getName());
        }
      }
      return names;
    }

    /**
     * Leaves out what the fixture's own revisions are made of: the root and {@code r1} to {@code r4}.
     */
    private static void addField(final Set<String> names, final QNm name) {
      if (name != null && name.getLocalName().endsWith("5")) {
        names.add(name.getLocalName());
      } else if (name != null && name.getLocalName().isEmpty()) {
        names.add("<empty>");
      }
    }

    void commitWithNameIndex(final String label) {
      try (NodeTrx writer = session.beginNodeTrx()) {
        write(writer, label);
        createNameIndex(writer);
        writer.commit();
      }
      awaitIdle();
    }

    private void createNameIndex(final NodeTrx writer) {
      final IndexDef.DbType type = model == Model.JSON
          ? IndexDef.DbType.JSON
          : IndexDef.DbType.XML;
      if (writer instanceof JsonNodeTrx json) {
        final JsonIndexController controller =
            json.getResourceSession().getWtxIndexController(json.getRevisionNumber());
        controller.createIndexes(Set.of(IndexDefs.createNameIdxDef(0, type)), json);
      } else {
        final XmlNodeTrx xml = (XmlNodeTrx) writer;
        final XmlIndexController controller = xml.getResourceSession().getWtxIndexController(xml.getRevisionNumber());
        controller.createIndexes(Set.of(IndexDefs.createNameIdxDef(0, type)), xml);
      }
    }

    int indexDefinitions(final int revision) {
      return session.getRtxIndexController(revision).getIndexes().getNrOfIndexDefsWithType(IndexType.NAME);
    }

    void truncate(final int revision) {
      try (NodeTrx writer = session.beginNodeTrx()) {
        writer.truncateTo(revision);
        writer.rollback();
      }
    }

    String labelAt(final int revision) {
      try (NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
        return label(reader);
      }
    }

    int openReaders() {
      return session.activeStorageEngineReaderCount();
    }

    void awaitIdle() {
      session.getNotifications().awaitIdle(Duration.ofSeconds(30));
    }

    /** Replace the resource by one with the same history whose commits store no diff. */
    void withoutStoredDiffs() {
      session.close();
      database.removeResource(RESOURCE);
      assertTrue(database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                              .storageType(storage)
                                                              .buildPathSummary(true)
                                                              .storeDiffs(false)
                                                              .build()));
      session = (AbstractResourceSession<?, ?>) database.beginResourceSession(RESOURCE);
      for (int revision = 1; revision <= HEAD; revision++) {
        commit("r" + revision);
      }
    }

    void reopenCold() {
      close();
      Databases.clearGlobalCaches();
      database = model.open(path);
      session = (AbstractResourceSession<?, ?>) database.beginResourceSession(RESOURCE);
    }

    String incarnationId() throws IOException {
      return JsonParser.parseString(Files.readString(session.getResourcePath().resolve("ressetting.obj")))
                       .getAsJsonObject()
                       .get("incarnationId")
                       .getAsString();
    }

    /** A digest of every file of the resource, by its path. */
    Map<String, String> files() throws Exception {
      final List<Path> paths = new ArrayList<>();
      try (Stream<Path> walk = Files.walk(session.getResourcePath())) {
        walk.filter(Files::isRegularFile).forEach(paths::add);
      }
      final Map<String, String> digests = new TreeMap<>();
      for (final Path file : paths) {
        digests.put(session.getResourcePath().relativize(file).toString(),
            HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file))));
      }
      assertNotEquals(Map.of(), digests);
      return digests;
    }

    @Override
    public void close() {
      session.close();
      database.close();
    }
  }
}
