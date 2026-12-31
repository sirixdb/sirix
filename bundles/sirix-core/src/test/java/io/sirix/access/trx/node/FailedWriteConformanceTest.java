/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.api.Database;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.fault.FaultedShape;
import io.sirix.io.fault.FaultedStore;
import io.sirix.io.fault.FaultyFileSystem;
import io.sirix.io.fault.FaultyFileSystem.Fault;
import io.sirix.io.fault.FaultyFileSystem.InjectedFailure;
import io.sirix.spec.Verifies;
import io.sirix.utils.OS;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A disk that fails in the middle of a commit costs no revision ({@code spec: TXN-706}).
 *
 * <p>
 * {@link FaultyFileSystem} numbers every operation with which the engine changes a file. A run
 * without a fault gives the number of operations and what each revision answers. Then each
 * operation fails in turn, in each way of {@link Fault}, short writes included, and the case checks
 * the clauses of the requirement in order: every revision whose commit returned stays readable
 * while the disk is full; the next commit works once space is free, through the same writer,
 * through a new one and in a new process; and the reopened resource holds exactly the revisions
 * whose commit returned, and after an unknown outcome at most that one candidate in addition. What
 * a revision answers is its document, what its indexes and its projection find, its derived
 * aggregate and its diff.
 */
@Isolated
@Timeout(900)
@Verifies("TXN-706")
final class FailedWriteConformanceTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(FailedWriteConformanceTest.class);

  private static final int NODE_LIMIT = 16;

  private static final int BULK_NODES = 40;

  /** The cap of what a storage takes in reserve when it extends the data file. */
  private static final String RESERVE = "sirix.commit.preallocChunkBytes";

  private static final int GROWN_RESERVE = 32 << 10;

  /** More than the grown store has in reserve. */
  private static final String LARGE = FaultedShape.incompressible(384 << 10);

  /**
   * The newest revisions of a grown store, and those around its middle, whose diffs a case may read.
   */
  private static final int READ_DIFFS = 8;

  private static final List<StorageType> PERSISTENT = List.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED);

  /** What the writer does whose operations fail. */
  enum Program {
    /** Two commits, each of one appended record. */
    COMMITS,
    /** Two commits, the first of which defines an index and so writes a catalogue. */
    INDEX,
    /** Two commits, the first of a record that is longer than what the data file has in reserve. */
    LARGE_COMMITS,
    /** A bulk insertion under a node limit, which commits in between. */
    AUTO_COMMIT,
    /** The same with hardening in the background. */
    ASYNC_COMMIT,
    /** The same with page writes in the background and one commit. */
    ASYNC_FLUSH;

    boolean appends() {
      return this == COMMITS || this == INDEX || this == LARGE_COMMITS;
    }
  }

  /** Outcomes of a failing step, the second column of the table of clause 2. */
  private enum Outcome {
    ORDINARY, UNKNOWN, RETURNS
  }

  /**
   * What the table of clause 2 says of one operation.
   *
   * @param commit which commit of the program it belongs to, counted from 0
   * @param outcome how that commit ends when it fails
   * @param reopened whether the next open finds the revision of an unknown outcome
   */
  private record Step(int commit, Outcome outcome, boolean reopened) {

    /** Reads the step off the trace of a run without a fault. */
    static Step of(final List<String> trace, final int operation, final Fault fault, final StorageType storage) {
      int commit = -1;
      int start = 0;
      for (int line = 0; line < operation; line++) {
        if (trace.get(line).endsWith("CREATE .commit")) {
          commit++;
          start = line;
        }
      }
      int end = start;
      while (!trace.get(end).endsWith("DELETE .commit")) {
        end++;
      }
      final String failing = trace.get(operation - 1);
      if (operation - 1 >= end) {
        // Steps 10 to 12: the marker, the diff file, the force of a closing page writer.
        return new Step(commit, Outcome.RETURNS, true);
      }
      final List<String> dataWrites =
          trace.subList(start, end).stream().filter(line -> line.endsWith("WRITE sirix.data")).toList();
      // Steps 5, 7 and 8. MEMORY_MAPPED keeps no tail log.
      final int hardening = storage == StorageType.FILE_CHANNEL
          ? 4
          : 2;
      final boolean ordinary = failing.endsWith("CREATE .commit")
          || (failing.endsWith("WRITE sirix.revisions") && storage == StorageType.FILE_CHANNEL)
          || (failing.endsWith("WRITE sirix.data") && dataWrites.indexOf(failing) < dataWrites.size() - hardening);
      if (ordinary) {
        return new Step(commit, Outcome.ORDINARY, false);
      }
      // Step 8 leaves N when it tears PRIMARY, and N - 1 when it does not touch it; step 9 leaves N.
      final boolean primaryTorn = failing.equals(dataWrites.getLast()) && fault != Fault.REFUSED;
      final boolean lastForce = operation == end && failing.endsWith("FORCE sirix.data");
      return new Step(commit, Outcome.UNKNOWN, primaryTorn || lastForce);
    }
  }

  /** A run without a fault. */
  private record Reference(int operations, List<String> trace, Map<Integer, Object> answers, int newest) {
  }

  /** One store of each kind; a case gets a copy, because creating one costs more than most cases. */
  private static final Map<String, Path> STORES = new HashMap<>();

  private static @Nullable Path stores;

  private Path workRoot;

  private int databases;

  @BeforeAll
  static void createStores() throws IOException {
    stores = Files.createTempDirectory("sirix-failed-write-stores");
  }

  @AfterAll
  static void deleteStores() throws IOException {
    STORES.clear();
    FaultedStore.deleteRecursive(requireNonNull(stores));
  }

  @BeforeEach
  void setUp() throws IOException {
    workRoot = Files.createTempDirectory("sirix-failed-write");
  }

  @AfterEach
  void tearDown() throws IOException {
    Databases.clearGlobalCaches();
    FaultedStore.deleteRecursive(workRoot);
  }

  @TestFactory
  Stream<DynamicTest> everyFailingWriteOfACommitKeepsTheCommittedRevisions() {
    return Stream.of(StorageType.FILE_CHANNEL, StorageType.MEMORY_MAPPED, StorageType.IN_MEMORY)
                 .filter(FailedWriteConformanceTest::recoverable)
                 .flatMap(
                     storage -> Stream.of(FaultedShape.values())
                                      .filter(shape -> storage != StorageType.IN_MEMORY || writesFilesInMemory(shape))
                                      .map(shape -> DynamicTest.dynamicTest(storage + " " + shape,
                                          () -> sweep(shape, storage, Program.COMMITS, null))));
  }

  /**
   * Clause 4: the store of issue 1695, whose intact beacons name a revision whose root is beyond the
   * end of the file. Its commit returned, so the open must not present an older revision instead.
   */
  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void anOpenRefusesAStoreWhoseIntactBeaconsNameARevisionThatIsMissing(final StorageType storage) throws IOException {
    final Path database = workRoot.resolve("db");
    FaultedShape.JSON.create(database, storage);
    final Path data;
    final long root;
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      append(FaultedShape.JSON, session, 2);
      append(FaultedShape.JSON, session, 3);
      data = session.getResourceConfig()
                    .getResource()
                    .resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                    .resolve("sirix.data");
      try (final StorageEngineReader reader = session.beginStorageEngineReader(3)) {
        root = ((NodeStorageEngineReader) reader).getReader().getRevisionFileData(3).offset();
      }
    }
    Databases.clearGlobalCaches();
    try (final FileChannel file = FileChannel.open(data, StandardOpenOption.WRITE)) {
      file.truncate(root);
    }
    final byte[] before = Files.readAllBytes(data);

    for (int attempt = 0; attempt < 2; attempt++) {
      try (final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON.open(database)) {
        assertThrows(RuntimeException.class, () -> db.beginResourceSession(FaultedStore.RESOURCE));
      }
      Databases.clearGlobalCaches();
    }
    assertArrayEquals(before, Files.readAllBytes(data), "the refused open must not change the store");
  }

  /** Clause 7: maintenance that ends gives the only writer of the derived resource back. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void maintenanceThatEndsReleasesTheWriterOfTheDerivedResource(final boolean byAFailure)
      throws IOException, ReflectiveOperationException {
    final FaultyFileSystem files = new FaultyFileSystem();
    final Path database = newDatabase(files, FaultedShape.JSON_DERIVED, StorageType.FILE_CHANNEL, null);
    try (final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON_DERIVED.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      final DerivedIndexMaintainer.Resource maintenance =
          requireNonNull(FaultedShape.JSON_DERIVED.pausedDerived(session));
      // No user can open the derived resource; its only session is the one of the maintenance.
      final Field field = DerivedIndexMaintainer.Resource.class.getDeclaredField("derived");
      field.setAccessible(true);
      final ResourceSession<?, ?> derived = (ResourceSession<?, ?>) field.get(maintenance);
      append(FaultedShape.JSON_DERIVED, session, 2);
      maintenance.drain();
      assertTrue(derived.hasRunningNodeWriteTrx(), "maintenance keeps its writer between two batches");
      if (byAFailure) {
        append(FaultedShape.JSON_DERIVED, session, 3);
        files.arm(1, Fault.REFUSED);
        maintenance.maintainNextBatch();
        files.free();
        assertEquals(3, maintenance.poisonedRevision());
      } else {
        maintenance.close();
      }
      assertFalse(derived.hasRunningNodeWriteTrx());
      derived.beginNodeTrx().close();
    }
  }

  @TestFactory
  Stream<DynamicTest> everyFailingWriteOfACommitThatDefinesAnIndexKeepsTheCommittedRevisions() {
    return PERSISTENT.stream()
                     .filter(FailedWriteConformanceTest::recoverable)
                     .map(storage -> DynamicTest.dynamicTest(storage.name(), () -> {
                       final Reference reference =
                           reference(FaultedShape.JSON, storage, Program.INDEX, new FaultyFileSystem(), null);
                       assertTrue(reference.trace().stream().anyMatch(line -> line.endsWith("WRITE 2.xml")),
                           "the commit must write a catalogue");
                       sweep(FaultedShape.JSON, storage, Program.INDEX, null, reference);
                     }));
  }

  @TestFactory
  Stream<DynamicTest> everyFailingWriteOfABulkInsertionKeepsTheCommittedRevisions() {
    return Stream.of(Program.AUTO_COMMIT, Program.ASYNC_COMMIT, Program.ASYNC_FLUSH)
                 .flatMap(program -> Stream.of(FaultedShape.JSON, FaultedShape.XML)
                                           .map(shape -> DynamicTest.dynamicTest(program + " " + shape,
                                               () -> sweep(shape, StorageType.FILE_CHANNEL, program, null))));
  }

  @TestFactory
  Stream<DynamicTest> everyFailingWriteOfACommitThatExtendsItsFilesKeepsTheCommittedRevisions() {
    return PERSISTENT.stream()
                     .filter(FailedWriteConformanceTest::recoverable)
                     .map(storage -> DynamicTest.dynamicTest(storage.name(), () -> {
                       final Path grown = grownStore(storage);
                       final long data = Files.size(file(grown, "sirix.data"));
                       final long revisions = Files.size(file(grown, "sirix.revisions"));
                       final Path extended = copyOf(grown);
                       final Reference reference = reference(FaultedShape.JSON, storage, Program.LARGE_COMMITS,
                           new FaultyFileSystem(), extended);
                       assertTrue(Files.size(file(extended, "sirix.data")) > data, "the data file must be extended");
                       assertTrue(Files.size(file(extended, "sirix.revisions")) > revisions,
                           "the revisions file must be extended");
                       sweep(FaultedShape.JSON, storage, Program.LARGE_COMMITS, grown, reference);
                     }));
  }

  @TestFactory
  Stream<DynamicTest> everyFailingWriteOfACreationLeavesNoResourceOrAUsableOne() {
    return PERSISTENT.stream()
                     .filter(FailedWriteConformanceTest::recoverable)
                     .flatMap(storage -> Stream.of(FaultedShape.JSON_INDEXES, FaultedShape.XML)
                                               .map(shape -> DynamicTest.dynamicTest(storage + " " + shape,
                                                   () -> creations(shape, storage))));
  }

  @TestFactory
  Stream<DynamicTest> everyFailingWriteOfTheCommitThatRecoversKeepsTheCommittedRevisions() {
    return PERSISTENT.stream()
                     .filter(FailedWriteConformanceTest::recoverable)
                     .flatMap(storage -> Stream.of(FaultedShape.JSON, FaultedShape.XML)
                                               .flatMap(shape -> Stream.of(true, false)
                                                                       .map(known -> DynamicTest.dynamicTest(
                                                                           storage + " " + shape + (known
                                                                               ? " known failure"
                                                                               : " unknown outcome"),
                                                                           () -> recoveries(shape, storage, known)))));
  }

  /** The diff files of a JSON resource are the only files an IN_MEMORY commit writes. */
  private static boolean writesFilesInMemory(final FaultedShape shape) {
    return shape.flavor() == FaultedStore.Flavor.JSON && shape != FaultedShape.JSON_DERIVED;
  }

  /** Recovery cannot truncate a file on Windows while a mapping of it may be live (TXN-705, note). */
  private static boolean recoverable(final StorageType storage) {
    return storage != StorageType.MEMORY_MAPPED || !OS.isWindows();
  }

  private void sweep(final FaultedShape shape, final StorageType storage, final Program program,
      final @Nullable Path template) throws IOException {
    sweep(shape, storage, program, template, reference(shape, storage, program, new FaultyFileSystem(), null));
  }

  private void sweep(final FaultedShape shape, final StorageType storage, final Program program,
      final @Nullable Path template, final Reference reference) throws IOException {
    assertTrue(reference.operations() > 0, "a program that changes no file proves nothing");
    final List<String> problems = new ArrayList<>();
    for (int operation = 1; operation <= reference.operations(); operation++) {
      for (final Fault fault : Fault.values()) {
        if (reference.trace().get(operation - 1).contains(" WRITE ") || fault == Fault.REFUSED
            || fault == Fault.DISK_FULL) {
          new Case(shape, storage, program, template, reference, problems).run(operation, fault);
        }
      }
    }
    assertEquals(List.of(), problems, () -> String.join("\n", problems) + "\noperations: " + reference.trace());
  }

  /** The store of one case: each case has a file system and a database of its own. */
  private Path newDatabase(final FaultyFileSystem files, final FaultedShape shape, final StorageType storage,
      final @Nullable Path template) throws IOException {
    return files.path(copyOf(template == null
        ? store(shape, storage)
        : template));
  }

  /**
   * The store every case of a kind starts from: revision 1, and only the database for a volatile one.
   */
  private static Path store(final FaultedShape shape, final StorageType storage) {
    final String name = storage + "-" + shape;
    Path store = STORES.get(name);
    if (store == null) {
      store = requireNonNull(stores).resolve(name);
      final Path database = new FaultyFileSystem().path(store);
      if (storage == StorageType.IN_MEMORY) {
        shape.createDatabase(database);
      } else {
        shape.create(database, storage);
        completeDerived(shape, database);
      }
      STORES.put(name, store);
    }
    return store;
  }

  /**
   * Lets the maintenance finish the derived resource of a new store. Otherwise its worker starts on
   * revision 1 in each open of a copy, and a case has a commit more or less, as the worker or the pause
   * comes first.
   */
  private static void completeDerived(final FaultedShape shape, final Path database) {
    if (shape != FaultedShape.JSON_DERIVED) {
      return;
    }
    try (final Database<? extends ResourceSession<?, ?>> db = shape.open(database);
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      requireNonNull(shape.pausedDerived(session)).drain();
    }
  }

  private Path copyOf(final Path template) throws IOException {
    final Path copy = workRoot.resolve("db" + databases++);
    try (final Stream<Path> tree = Files.walk(template)) {
      for (final Path source : (Iterable<Path>) tree::iterator) {
        Files.copy(source, copy.resolve(template.relativize(source).toString()));
      }
    }
    return copy;
  }

  /** A store whose next commit has to extend the revisions file, and which has little in reserve. */
  private Path grownStore(final StorageType storage) throws IOException {
    final Path grown = copyOf(store(FaultedShape.JSON, storage));
    final String reserve = System.getProperty(RESERVE);
    System.setProperty(RESERVE, Integer.toString(GROWN_RESERVE));
    final int newest;
    try (
        final Database<? extends ResourceSession<?, ?>> db = FaultedShape.JSON.open(new FaultyFileSystem().path(grown));
        final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
        final NodeTrx wtx = session.beginNodeTrx();
        final FileChannel revisions = FileChannel.open(file(grown, "sirix.revisions"))) {
      do {
        wtx.commit();
      } while (!holdsARecordInItsLastSlot(revisions));
      newest = session.getMostRecentRevisionNumber();
    } finally {
      if (reserve == null) {
        System.clearProperty(RESERVE);
      } else {
        System.setProperty(RESERVE, reserve);
      }
    }
    // A diff file is a cache (clause 6). A copy of thousands that no case reads would cost most of it.
    try (final DirectoryStream<Path> diffs =
        Files.newDirectoryStream(grown.resolve("resources")
                                      .resolve(FaultedStore.RESOURCE)
                                      .resolve(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath()))) {
      for (final Path diff : diffs) {
        final int revision = diffRevision(diff);
        if (Math.abs(revision - newest / 2) > READ_DIFFS && newest - revision > READ_DIFFS) {
          Files.delete(diff);
        }
      }
    }
    return grown;
  }

  private static boolean holdsARecordInItsLastSlot(final FileChannel revisions) throws IOException {
    final ByteBuffer slot = ByteBuffer.allocate(IOStorage.REVISIONS_FILE_RECORD_SIZE);
    revisions.read(slot, revisions.size() - slot.capacity());
    return !slot.flip().equals(ByteBuffer.allocate(slot.capacity()));
  }

  /** The newer revision in the name of a diff file, as 7 in {@code diffFromRev6toRev7.json}. */
  private static int diffRevision(final Path diff) {
    final String name = diff.getFileName().toString();
    return Integer.parseInt(name, name.lastIndexOf("toRev") + "toRev".length(), name.lastIndexOf('.'), 10);
  }

  private static Path file(final Path database, final String name) {
    return database.resolve("resources").resolve(FaultedStore.RESOURCE).resolve("data").resolve(name);
  }

  private Reference reference(final FaultedShape shape, final StorageType storage, final Program program,
      final FaultyFileSystem files, final @Nullable Path existing) throws IOException {
    final Map<Integer, Object> answers = new HashMap<>();
    final Path database = existing == null
        ? newDatabase(files, shape, storage, null)
        : files.path(existing);
    try (final Database<? extends ResourceSession<?, ?>> db = shape.open(database)) {
      if (storage == StorageType.IN_MEMORY) {
        shape.createResource(db, storage);
      }
      try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        final DerivedIndexMaintainer.Resource derived = shape.pausedDerived(session);
        files.arm(0, Fault.REFUSED);
        final NodeTrx wtx = begin(session, program);
        work(shape, session, wtx, program, session.getMostRecentRevisionNumber());
        wtx.close();
        if (derived != null) {
          derived.drain();
        }
        final List<String> trace = files.trace();
        final int newest = session.getMostRecentRevisionNumber();
        if (program.appends()) {
          // What the commits after the failure write, so that they have an answer to compare with too.
          for (int revision = newest + 1; revision <= newest + 4; revision++) {
            append(shape, session, revision);
          }
        }
        final int last = session.getMostRecentRevisionNumber();
        for (final int revision : checked(last)) {
          answers.put(revision, answers(shape, session, program, revision));
        }
        return new Reference(trace.size(), trace, answers, newest);
      }
    }
  }

  /**
   * Every revision of a small store; of a grown one the first, one of the middle and the last ones.
   */
  private static Set<Integer> checked(final int last) {
    final Set<Integer> revisions = new TreeSet<>();
    for (int revision = last > 10
        ? last - 3
        : 1; revision <= last; revision++) {
      revisions.add(revision);
    }
    revisions.addAll(List.of(1, (last + 1) / 2));
    return revisions;
  }

  private static NodeTrx begin(final ResourceSession<?, ?> session, final Program program) {
    return switch (program) {
      case COMMITS, INDEX, LARGE_COMMITS -> session.beginNodeTrx();
      case AUTO_COMMIT -> session.beginNodeTrx(NODE_LIMIT);
      case ASYNC_COMMIT -> session.beginNodeTrx(NODE_LIMIT, AfterCommitState.KEEP_OPEN_ASYNC_COMMIT);
      case ASYNC_FLUSH -> session.beginNodeTrx(NODE_LIMIT, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
    };
  }

  private static void work(final FaultedShape shape, final ResourceSession<?, ?> session, final NodeTrx wtx,
      final Program program, final int newest) {
    switch (program) {
      case INDEX -> {
        FaultedShape.defineIndex((JsonResourceSession) session, (JsonNodeTrx) wtx);
        wtx.commit();
        shape.append(wtx, newest + 2);
        wtx.commit();
      }
      case COMMITS -> {
        shape.append(wtx, newest + 1);
        wtx.commit();
        shape.append(wtx, newest + 2);
        wtx.commit();
      }
      case LARGE_COMMITS -> {
        FaultedShape.appendString((JsonNodeTrx) wtx, LARGE);
        wtx.commit();
        shape.append(wtx, newest + 2);
        wtx.commit();
      }
      default -> {
        FaultedStore.bulkInsert(wtx, BULK_NODES);
        wtx.commit();
      }
    }
  }

  private static void append(final FaultedShape shape, final ResourceSession<?, ?> session, final int revision) {
    final NodeTrx wtx = session.beginNodeTrx();
    shape.append(wtx, revision);
    wtx.commit();
    wtx.close();
  }

  /** Everything one revision answers, in a form that compares with {@code equals}. */
  private static Object answers(final FaultedShape shape, final ResourceSession<?, ?> session, final Program program,
      final int revision) {
    return program == Program.LARGE_COMMITS
        ? FaultedShape.nodesAndDiff((JsonResourceSession) session, revision)
        : shape.answers(session, revision, revision);
  }

  /** One failing operation and everything after it. */
  private final class Case {
    private final FaultedShape shape;
    private final StorageType storage;
    private final Program program;
    private final @Nullable Path template;
    private final List<String> problems;
    private final Map<Integer, Object> expected;
    private final List<String> trace;
    private final FaultyFileSystem files = new FaultyFileSystem();
    private String name = "";

    /** The newest revision the resource has to hold. */
    private int newest;
    /** Whether the resource may hold one revision more, whose commit reported an unknown outcome. */
    private boolean candidate;
    /** What the table says of the failing operation, where the program is one of single commits. */
    private @Nullable Step step;

    Case(final FaultedShape shape, final StorageType storage, final Program program, final @Nullable Path template,
        final Reference reference, final List<String> problems) {
      this.shape = shape;
      this.storage = storage;
      this.program = program;
      this.template = template;
      this.problems = problems;
      expected = new HashMap<>(reference.answers());
      trace = reference.trace();
    }

    void run(final int operation, final Fault fault) throws IOException {
      if (program.appends() && shape != FaultedShape.JSON_DERIVED && storage != StorageType.IN_MEMORY
          && fault != Fault.SPLIT && template == null) {
        step = Step.of(trace, operation, fault, storage);
      }
      final Path database = newDatabase(files, shape, storage, template);
      try (final Database<? extends ResourceSession<?, ?>> db = shape.open(database)) {
        if (storage == StorageType.IN_MEMORY) {
          shape.createResource(db, storage);
        }
        try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
          final DerivedIndexMaintainer.Resource derived = shape.pausedDerived(session);
          failOnce(session, derived, operation, fault);
          reads(session, "with the fault");
          files.free();
          if (!candidate && !((InternalResourceSession<?, ?>) session).durabilityBarrierFailed()) {
            commitNext(session, "the next writer");
          }
          reads(session, "after the next commit");
        }
      } catch (final RuntimeException | AssertionError failure) {
        problem("the first process", failure);
      }
      if (storage != StorageType.IN_MEMORY) {
        reopen(database, "the first reopen");
        reopen(database, "the second reopen");
        leftovers(database);
      }
      FaultedStore.deleteRecursive(workRoot.resolve(database.getFileName().toString()));
    }

    /** Runs the program with the fault armed and answers a failure as a caller has to. */
    private void failOnce(final ResourceSession<?, ?> session, final DerivedIndexMaintainer.@Nullable Resource derived,
        final int operation, final Fault fault) {
      final int before = session.getMostRecentRevisionNumber();
      files.arm(operation, fault);
      Throwable failure = null;
      NodeTrx wtx = null;
      try {
        wtx = begin(session, program);
        work(shape, session, wtx, program, before);
      } catch (final RuntimeException | AssertionError failed) {
        failure = failed;
      }
      final int reached = session.getMostRecentRevisionNumber() - before;
      if (wtx != null) {
        failure = end(session, wtx, failure, fault);
      }
      if (derived != null && derived.poisonedRevision() < 0) {
        while (derived.maintainNextBatch()) {
          // The derived resource commits, too; its failures poison it and never the source.
        }
      }
      name = files.fired() + ", " + fault + ", " + (failure == null
          ? "no failure"
          : failure.toString());
      if (files.fired() == null && program != Program.ASYNC_COMMIT) {
        problems.add("operation " + operation + " was not reached");
      }
      newest = session.getMostRecentRevisionNumber();
      candidate = CommitOutcomeUnknownException.findIn(failure) != null;
      if (step != null) {
        final Outcome outcome = candidate
            ? Outcome.UNKNOWN
            : reached > step.commit()
                ? Outcome.RETURNS
                : Outcome.ORDINARY;
        if (outcome != step.outcome() || (outcome != Outcome.RETURNS && reached != step.commit())) {
          problems.add(name + ": the outcome is " + outcome + " after " + reached + " commits, not " + step);
        }
      }
      if (fault == Fault.SPLIT && failure != null) {
        problem("a write that went on after a short write", failure);
      }
    }

    private @Nullable Throwable end(final ResourceSession<?, ?> session, final NodeTrx wtx,
        final @Nullable Throwable failure, final Fault fault) {
      Throwable first = failure;
      final boolean terminal = ((AbstractNodeTrxImpl<?, ?, ?, ?, ?>) wtx).hasTerminalDurableCommit();
      if (failure != null && !terminal && CommitOutcomeUnknownException.findIn(failure) == null) {
        try {
          if (fault == Fault.DISK_FULL) {
            rollbackOnTheFullDisk(wtx);
          }
          files.free();
          wtx.rollback();
          if (fault != Fault.CUT_SHORT) {
            // The caller goes on with the writer whose commit failed.
            commitNext(session, wtx, "the same writer");
          }
        } catch (final CommitOutcomeUnknownException unknown) {
          // A pipelined commit reports to the first operation that waits for it (TXN-705 clause 2).
          first = unknown;
        } catch (final RuntimeException | AssertionError unexpected) {
          problem("rollback and retry", unexpected);
        }
      }
      try {
        wtx.close();
      } catch (final RuntimeException closing) {
        if (first == null) {
          first = closing;
        } else if (!terminal || !(closing instanceof SirixUsageException) || !wtx.isClosed()) {
          // Clause 3: only the close of a finished writer may report, once more, that its work is lost.
          problem("the close after " + first, closing);
        }
      }
      return first;
    }

    /** Clause 3: it works, or it fails as an ordinary failure and can be repeated. */
    private void rollbackOnTheFullDisk(final NodeTrx wtx) {
      try {
        wtx.rollback();
      } catch (final SirixIOException full) {
        LOGGER.debug("The rollback has to write, too", full);
      }
    }

    private void commitNext(final ResourceSession<?, ?> session, final String who) {
      try {
        final NodeTrx wtx = session.beginNodeTrx();
        commitNext(session, wtx, who);
        wtx.close();
      } catch (final RuntimeException | AssertionError failure) {
        problem(who, failure);
      }
    }

    private void commitNext(final ResourceSession<?, ?> session, final NodeTrx wtx, final String who) {
      final int next = session.getMostRecentRevisionNumber() + 1;
      if (program != Program.COMMITS) {
        // What the retry writes is not what the failed commit would have written.
        expected.keySet().removeIf(revision -> revision >= next);
      }
      shape.append(wtx, next);
      wtx.commit();
      newest = next;
      if (session.getMostRecentRevisionNumber() != next) {
        problems.add(
            name + ": " + who + " committed revision " + session.getMostRecentRevisionNumber() + ", not " + next);
      }
    }

    /** What a new process finds: the caches are empty and the files are what the case left. */
    private void reopen(final Path database, final String when) {
      Databases.clearGlobalCaches();
      try (final Database<? extends ResourceSession<?, ?>> db = shape.open(database);
          final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
        final DerivedIndexMaintainer.Resource derived = shape.pausedDerived(session);
        final boolean present = session.getMostRecentRevisionNumber() == newest + 1;
        if (candidate && step != null && present != step.reopened()) {
          problems.add(name + ": the reopened store " + (present
              ? "has"
              : "lacks") + " the candidate, against " + step);
        }
        if (candidate && present) {
          newest++;
        }
        candidate = false;
        reads(session, when);
        commitNext(session, when);
        reads(session, "the commit after " + when);
        if (derived != null) {
          derived.drain();
          for (int revision = 1; revision <= newest; revision++) {
            final String sum = FaultedShape.derivedSum((JsonResourceSession) session, derived, revision);
            final String records = revision * (revision + 1) / 2 + ";";
            if (!records.equals(sum)) {
              problems.add(name + ": " + when + " derived " + sum + " for revision " + revision);
            }
          }
        }
      } catch (final RuntimeException | AssertionError failure) {
        problem(when, failure);
      }
    }

    private void reads(final ResourceSession<?, ?> session, final String when) {
      final int head = session.getMostRecentRevisionNumber();
      if (head != newest) {
        problems.add(name + ": " + when + " the newest revision is " + head + ", not " + newest);
      }
      for (final int revision : checked(head)) {
        try {
          final Object answers = answers(shape, session, program, revision);
          final Object before = expected.putIfAbsent(revision, answers);
          if (before != null && !before.equals(answers)) {
            problems.add(name + ": " + when + " revision " + revision + " answers " + shortened(answers.toString())
                + ", not " + shortened(before.toString()));
          }
        } catch (final RuntimeException | AssertionError failure) {
          problem(when + " revision " + revision, failure);
        }
      }
    }

    private void leftovers(final Path database) throws IOException {
      try (final Stream<Path> tree = Files.walk(workRoot.resolve(database.getFileName().toString()))) {
        tree.map(path -> path.getFileName().toString())
            .filter(file -> file.equals(".commit") || file.contains(".tmp"))
            .forEach(file -> problems.add(name + ": left over " + file));
      }
    }

    private void problem(final String when, final Throwable failure) {
      final StringBuilder chain = new StringBuilder();
      for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
        chain.append(" <- ").append(shortened(cause.toString()));
      }
      problems.add(name + ": " + when + chain);
    }
  }

  private static String shortened(final String text) {
    return text.length() <= 400
        ? text
        : text.substring(0, 400) + "...";
  }

  private void creations(final FaultedShape shape, final StorageType storage) throws IOException {
    final List<String> problems = new ArrayList<>();
    String expected = null;
    int refusals = 0;
    boolean fired = true;
    for (int operation = 0; fired; operation++) {
      for (final Fault fault : operation == 0
          ? List.of(Fault.REFUSED)
          : List.of(Fault.values())) {
        final FaultyFileSystem files = new FaultyFileSystem();
        final Path database = newDatabase(files, shape, StorageType.IN_MEMORY, null);
        String name = "creation";
        try {
          boolean unknown = false;
          try (final Database<? extends ResourceSession<?, ?>> db = shape.open(database)) {
            files.arm(operation, fault);
            try {
              shape.createResource(db, storage);
            } catch (final RuntimeException failure) {
              unknown = CommitOutcomeUnknownException.findIn(failure) != null;
            }
            name = files.fired() + ", " + fault;
            files.free();
            if (!unknown && fault == Fault.REFUSED) {
              try {
                complete(shape, storage, db);
              } catch (final SirixIOException refusal) {
                // spec: TXN-705 clause 5 -- a force failed that belongs to no commit, so the writer is refused
                // until the reopen below, after which the same call has to work.
                if (!name.contains(" FORCE ") || !(refusal.getCause() instanceof InjectedFailure)) {
                  throw refusal;
                }
                refusals++;
              }
            }
          }
          Databases.clearGlobalCaches();
          try (final Database<? extends ResourceSession<?, ?>> db = shape.open(database)) {
            complete(shape, storage, db);
            try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
              final String answers = shape.answers(session, 1, 1);
              if (expected == null) {
                expected = answers;
              } else if (!expected.equals(answers)) {
                problems.add(name + ": answers " + shortened(answers) + ", not " + shortened(expected));
              }
              append(shape, session, 2);
            }
          }
        } catch (final RuntimeException | AssertionError failure) {
          problems.add(name + ": " + failure + " <- " + failure.getCause());
        }
        fired = operation == 0 || files.fired() != null;
        FaultedStore.deleteRecursive(workRoot.resolve(database.getFileName().toString()));
      }
    }
    assertEquals(List.of(), problems, () -> String.join("\n", problems));
    // Only this storage pools channels that its close forces once more.
    assertEquals(storage == StorageType.FILE_CHANNEL, refusals > 0, "writers refused until the reopen: " + refusals);
  }

  /** What a caller does about a creation that failed: it creates what is missing. */
  private static void complete(final FaultedShape shape, final StorageType storage,
      final Database<? extends ResourceSession<?, ?>> db) {
    if (!db.existsResource(FaultedStore.RESOURCE)) {
      shape.createResource(db, storage);
      return;
    }
    final int newest;
    try (final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE)) {
      newest = session.getMostRecentRevisionNumber();
    }
    if (newest == 0) {
      shape.fill(db);
    }
  }

  /**
   * A first process fails in a commit and ends; the second process, whose first commit recovers,
   * fails at each of its operations in turn; the third one has to find everything.
   */
  private void recoveries(final FaultedShape shape, final StorageType storage, final boolean known) throws IOException {
    final Reference reference = reference(shape, storage, Program.COMMITS, new FaultyFileSystem(), null);
    final List<String> dataWrites =
        reference.trace().stream().filter(line -> line.endsWith("WRITE sirix.data")).toList();
    final String interrupted = known
        ? dataWrites.getFirst()
        : dataWrites.getLast();
    final int first = Integer.parseInt(interrupted.substring(0, interrupted.indexOf(':')));
    final List<String> problems = new ArrayList<>();
    boolean fired = true;
    for (int operation = 1; fired; operation++) {
      for (final Fault fault : List.of(Fault.REFUSED, Fault.CUT_SHORT, Fault.DISK_FULL)) {
        fired = recovery(new Case(shape, storage, Program.COMMITS, null, reference, problems), first, operation, fault);
      }
    }
    assertEquals(List.of(), problems, () -> String.join("\n", problems) + "\noperations: " + reference.trace());
  }

  private boolean recovery(final Case failed, final int interrupted, final int operation, final Fault fault)
      throws IOException {
    final Path database = newDatabase(failed.files, failed.shape, failed.storage, null);
    try (final Database<? extends ResourceSession<?, ?>> first = failed.shape.open(database)) {
      final ResourceSession<?, ?> session = first.beginResourceSession(FaultedStore.RESOURCE);
      failed.files.arm(interrupted, Fault.REFUSED);
      final NodeTrx wtx = session.beginNodeTrx();
      try {
        work(failed.shape, session, wtx, Program.COMMITS, 1);
        failed.problems.add("the first process did not fail");
      } catch (final RuntimeException failure) {
        failed.newest = session.getMostRecentRevisionNumber();
        failed.candidate = CommitOutcomeUnknownException.findIn(failure) != null;
      }
      // The process ends: the writer is neither rolled back nor closed by its owner.
    }
    Databases.clearGlobalCaches();
    boolean candidate = false;
    final Database<? extends ResourceSession<?, ?>> db = failed.shape.open(database);
    try {
      final ResourceSession<?, ?> session = db.beginResourceSession(FaultedStore.RESOURCE);
      if (failed.candidate && session.getMostRecentRevisionNumber() == failed.newest + 1) {
        failed.newest++;
      }
      failed.candidate = false;
      failed.files.arm(operation, fault);
      NodeTrx wtx = null;
      try {
        wtx = session.beginNodeTrx();
        failed.shape.append(wtx, failed.newest + 1);
        wtx.commit();
        failed.newest++;
      } catch (final RuntimeException failure) {
        candidate = wtx != null && CommitOutcomeUnknownException.findIn(failure) != null;
      }
      failed.name = "recovery " + failed.files.fired() + ", " + fault;
      failed.reads(session, "with the fault");
    } catch (final RuntimeException | AssertionError failure) {
      failed.problem("the second process", failure);
    }
    try {
      db.close();
    } catch (final SirixIOException _) {
      // The close has to write or to force, too. The instance stays open and a second close ends it.
      failed.files.free();
      db.close();
    }
    final boolean fired = failed.files.fired() != null;
    failed.files.free();
    failed.candidate = candidate;
    failed.reopen(database, "the third process");
    failed.reopen(database, "the fourth process");
    failed.leftovers(database);
    FaultedStore.deleteRecursive(workRoot.resolve(requireNonNull(database.getFileName()).toString()));
    return fired;
  }
}
