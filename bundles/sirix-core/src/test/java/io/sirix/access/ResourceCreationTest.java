/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.access.InMemoryLifetimeFixture.Model;
import io.sirix.access.trx.node.AbstractResourceSession;
import io.sirix.api.Database;
import io.sirix.api.ResourceCreation;
import io.sirix.api.ResourceSession;
import io.sirix.crash.DirectoryCrashModel;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.io.DurabilityFence;
import io.sirix.io.DurableFiles;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.Encryptor;
import io.sirix.io.fault.ForceFaults;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.page.UberPage;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.stubbing.Answer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Stream;

import static io.sirix.access.InMemoryLifetimeFixture.commitFirstValue;
import static io.sirix.access.InMemoryLifetimeFixture.createDatabase;
import static io.sirix.access.InMemoryLifetimeFixture.open;
import static io.sirix.access.InMemoryLifetimeFixture.resourceNames;
import static io.sirix.access.InMemoryLifetimeFixture.valueAt;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;

/** TXN-407: the resources of a store appear together and complete, or not at all. */
@Verifies("TXN-407")
@Timeout(120)
final class ResourceCreationTest {

  private static final String KEPT = "kept";

  @TempDir
  private Path directory;

  private Path databasePath;

  @BeforeEach
  void createDatabaseWithOneResource() throws IOException {
    directory = directory.toRealPath();
    databasePath = directory.resolve("root").resolve("db");
    Files.createDirectories(databasePath.getParent());
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      InMemoryLifetimeFixture.createResource(database, KEPT, StorageType.FILE_CHANNEL);
      fill(database, KEPT, KEPT);
    }
  }

  private static ResourceConfiguration persistent(final String name) {
    return ResourceConfiguration.newBuilder(name).storageType(StorageType.FILE_CHANNEL).build();
  }

  private static ResourceConfiguration inMemory(final String name) {
    return ResourceConfiguration.newBuilder(name).storageType(StorageType.IN_MEMORY).build();
  }

  private static void fill(final Database<? extends ResourceSession<?, ?>> database, final String resource,
      final String value) {
    try (ResourceSession<?, ?> session = database.beginResourceSession(resource)) {
      commitFirstValue(session, Model.JSON, value);
    }
  }

  /**
   * Stages a resource that holds its own name, perhaps with the derived resource that is paired with
   * it.
   */
  private static String stage(final Database<? extends ResourceSession<?, ?>> database, final ResourceCreation creation,
      final String name, final boolean derived) {
    final String internal = creation.stage(name, derived
        ? resource -> ResourceConfiguration.newBuilder(resource).validTimePaths("lo", "hi").build()
        : ResourceCreationTest::persistent);
    assertNotNull(internal);
    fill(database, internal, name);
    if (derived) {
      try (ResourceSession<?, ?> session = database.beginResourceSession(internal)) {
        final AbstractResourceSession<?, ?> shared = (AbstractResourceSession<?, ?>) session;
        shared.enableDerivedIndexes();
        final DerivedIndexMaintainer.Resource maintained = shared.getDerivedResource();
        assertNotNull(maintained);
        maintained.pause();
        maintained.drain();
        assertNull(maintained.failure());
      }
    }
    return internal;
  }

  /** The names in the resource directory, internal ones included. */
  private static Set<String> directories(final Path database) {
    try (Stream<Path> entries = Files.list(resourceDirectory(database))) {
      return new TreeSet<>(entries.map(path -> path.getFileName().toString()).toList());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Path resourceDirectory(final Path database) {
    return database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile());
  }

  private Path recordOf(final String resource) {
    return resourceDirectory(databasePath).resolve(resource).resolve(ReplacementNames.CREATION_RECORD_FILE);
  }

  /** Every listed resource is complete: one revision that holds the name of the resource. */
  private static Set<String> completeResources(final Database<? extends ResourceSession<?, ?>> database) {
    final Set<String> names = resourceNames(database);
    for (final String name : names) {
      try (ResourceSession<?, ?> session = database.beginResourceSession(name)) {
        assertEquals(1, session.getMostRecentRevisionNumber(), name);
        assertEquals(name, valueAt(session, Model.JSON, 1, 2));
        assertEquals(name, session.getResourceConfig().getName());
      }
    }
    return names;
  }

  private static Set<String> reopened(final Path database) {
    Databases.clearGlobalCaches();
    try (Database<? extends ResourceSession<?, ?>> opened = open(Model.JSON, database)) {
      return completeResources(opened);
    }
  }

  @Test
  void theResourcesAppearTogetherInTheOrderTheyWereStaged() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      final ResourceSession<?, ?> left;
      try (ResourceCreation creation = database.beginResourceCreation()) {
        final String b = stage(database, creation, "b", false);
        stage(database, creation, "a", true);
        stage(database, creation, "c", false);
        assertTrue(ReplacementNames.isCreationName(b));
        assertEquals(Set.of(KEPT), resourceNames(database));
        assertFalse(database.existsResource("b"));
        final long id = database.getResourceID(b);
        left = database.beginResourceSession(b);

        assertEquals(List.of("b", "a", "c"), creation.publish());

        assertTrue(left.isClosed());
        assertFalse(Files.exists(recordOf("b")), "the record of a finished store is removed");
        assertEquals(id, database.getResourceID("b"));
        assertEquals("b", database.getResourceName(id));
        assertThrows(SirixUsageException.class, creation::publish);
        assertThrows(SirixUsageException.class, () -> creation.stage("d", ResourceCreationTest::persistent));
      }
      assertEquals(Set.of(KEPT, "a", "b", "c"), completeResources(database));
    }
    assertEquals(Set.of(KEPT, "a", "a" + DerivedIndexMaintainer.SUFFIX, "b", "c"), directories(databasePath));
    assertEquals(Set.of(KEPT, "a", "b", "c"), reopened(databasePath));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void whatIsNotPublishedIsGoneAndItsNameIsFree(final boolean inMemory) {
    final Function<String, ResourceConfiguration> settings = inMemory
        ? ResourceCreationTest::inMemory
        : ResourceCreationTest::persistent;
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      final ResourceCreation creation = database.beginResourceCreation();
      for (final String name : List.of("a", "b")) {
        final String written = creation.stage(name, settings);
        assertNotNull(written);
        assertEquals(inMemory, name.equals(written));
        fill(database, written, "lost");
      }
      creation.close();
      creation.close();
      assertThrows(SirixUsageException.class, creation::publish);
      assertEquals(Set.of(KEPT), completeResources(database));
      assertEquals(Set.of(KEPT), directories(databasePath));

      try (ResourceCreation again = database.beginResourceCreation()) {
        final String written = again.stage("a", settings);
        assertNotNull(written);
        fill(database, written, "a");
        assertEquals(List.of("a"), again.publish());
      }
      assertEquals(Set.of(KEPT, "a"), completeResources(database));
    }
  }

  @Test
  void aTakenOrReservedNameIsNotGiven() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceCreation creation = database.beginResourceCreation()) {
      assertNull(creation.stage(KEPT, ResourceCreationTest::persistent));
      assertNull(creation.stageIfFree(KEPT, ResourceCreationTest::persistent));
      assertNotNull(creation.stage("a", ResourceCreationTest::persistent));
      assertNull(creation.stage("a", ResourceCreationTest::persistent));
      for (final String reserved : List.of("a" + DerivedIndexMaintainer.SUFFIX, ReplacementNames.creationName("x"),
          ReplacementNames.stagedName("x"), InMemoryResources.RETIRED_MARKER + "x")) {
        assertThrows(SirixUsageException.class, () -> creation.stage(reserved, ResourceCreationTest::persistent));
      }
      final String foreign = ReplacementNames.creationName("x");
      assertThrows(SirixUsageException.class, () -> database.createResource(persistent(foreign)));
      assertThrows(SirixUsageException.class, () -> database.beginResourceSession(foreign));
      // What failed to start holds nothing: the names are free for another thread.
      assertEquals(Boolean.TRUE, CompletableFuture.supplyAsync(() -> {
        try (MutationGate.Handle gate = MutationGate.tryAcquireResource(databasePath, KEPT)) {
          return gate != null;
        }
      }).join());
    }
    assertEquals(Set.of(KEPT), directories(databasePath));
  }

  /** A failure to create one resource reports it, and nothing of the store stays. */
  @Test
  void aResourceThatCannotBeCreatedIsReported() throws IOException {
    Files.createFile(resourceDirectory(databasePath).resolve("blocked"));
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceCreation creation = database.beginResourceCreation()) {
      stage(database, creation, "a", false);
      final String blocked = creation.stage("blocked", ResourceCreationTest::persistent);
      assertNotNull(blocked);
      fill(database, blocked, "blocked");
      assertThrows(SirixUsageException.class, creation::publish);
      creation.close();
      assertEquals(Set.of(KEPT, "blocked"), directories(databasePath));
      try (ResourceCreation memory = database.beginResourceCreation()) {
        assertThrows(SirixIOException.class, () -> memory.stage("blocked", ResourceCreationTest::inMemory));
      }
      assertTrue(Files.isRegularFile(resourceDirectory(databasePath).resolve("blocked")));
    }
  }

  /** Who can use another name passes over one that is held; who cannot waits for it. */
  @Test
  void aHeldNameIsPassedOverOrWaitedFor() throws Exception {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      final Thread waiting;
      final Thread whole;
      final List<String> given = new ArrayList<>();
      try (ResourceCreation creation = database.beginResourceCreation()) {
        stage(database, creation, "a", false);
        CompletableFuture.runAsync(() -> {
          try (ResourceCreation other = database.beginResourceCreation()) {
            assertNull(other.stageIfFree("a", ResourceCreationTest::persistent));
            assertNotNull(other.stageIfFree("b", ResourceCreationTest::persistent));
          }
          assertNull(MutationGate.tryAcquireResource(databasePath, "a"));
        }).join();
        waiting = new Thread(() -> {
          try (ResourceCreation other = database.beginResourceCreation()) {
            given.add(other.stage("a", ResourceCreationTest::persistent));
          }
        });
        whole = new Thread(() -> MutationGate.acquireDatabase(databasePath).close());
        whole.setDaemon(true);
        for (final Thread next : List.of(waiting, whole)) {
          next.start();
          while (next.getState() != Thread.State.WAITING) {
            assertTrue(next.isAlive());
            Thread.onSpinWait();
          }
        }
        creation.publish();
      }
      waiting.join();
      assertEquals(1, given.size());
      assertNull(given.getFirst());
      assertEquals(Set.of(KEPT, "a"), completeResources(database));
      // Who has passed over a name holds nothing any more: who waits for the whole database gets it.
      assertTrue(whole.join(Duration.ofMinutes(1)));
      for (final String registry : List.of("DATABASES", "RESOURCES")) {
        final Field field = MutationGate.class.getDeclaredField(registry);
        field.setAccessible(true);
        final Path real = databasePath.toRealPath();
        assertTrue(((Map<?, ?>) field.get(null)).keySet().stream().noneMatch(path -> ((Path) path).startsWith(real)),
            registry);
      }
    }
  }

  /**
   * The power fails after every durability barrier of a store in turn. What the database then finds
   * is the database before the store, or after it, and never a part.
   */
  @ParameterizedTest
  @CsvSource({"1, false", "1, true", "3, false", "3, true"})
  void aCrashAtAnyBarrierLeavesAllOrNothing(final int resources, final boolean derived) throws IOException {
    final Path root = databasePath.getParent();
    assumeTrue(DirectoryCrashModel.supported(root), "the crash model needs file keys");
    final Set<String> all = new TreeSet<>(Set.of(KEPT));
    final List<Path> crashes = new ArrayList<>();
    final AtomicInteger beforePublication = new AtomicInteger();
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        DirectoryCrashModel model = DirectoryCrashModel.start(root, directory.resolve("links"))) {
      model.governContents(path -> {
        final String name = path.getFileName().toString();
        return name.startsWith(".sirix") || name.startsWith("dbsetting") || name.equals("ressetting.obj");
      });
      model.afterEachBarrier(barrier -> {
        final Path crashed = directory.resolve("crash-" + crashes.size());
        try {
          model.materialize(crashed);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
        crashes.add(crashed.resolve("db"));
      });
      try (ResourceCreation creation = database.beginResourceCreation()) {
        for (int i = 0; i < resources; i++) {
          all.add("r" + i);
          stage(database, creation, "r" + i, derived && i != 1);
        }
        beforePublication.set(crashes.size());
        creation.publish();
      }
      final Path finished = directory.resolve("finished");
      model.materialize(finished);
      assertEquals(all, reopened(finished.resolve("db")), "a store that returned is durable");
    }
    boolean published = false;
    for (int i = 0; i < crashes.size(); i++) {
      final Path crashed = crashes.get(i);
      final boolean interrupted = directories(
          crashed).stream()
                  .anyMatch(name -> ReplacementNames.isCreationName(name) && Files.exists(
                      resourceDirectory(crashed).resolve(name).resolve(ReplacementNames.CREATION_RECORD_FILE)));
      final Set<String> found = reopened(crashed);
      assertFalse(
          interrupted
              && Files.exists(resourceDirectory(crashed).resolve("r0").resolve(ReplacementNames.CREATION_RECORD_FILE)),
          "barrier " + i);
      published |= found.equals(all);
      assertEquals(published
          ? all
          : Set.of(KEPT), found, "barrier " + i);
      assertFalse(published && i < beforePublication.get(), "barrier " + i);
      for (final String name : directories(crashed)) {
        assertTrue(found.contains(name) || name.endsWith(DerivedIndexMaintainer.SUFFIX)
            && found.contains(name.substring(0, name.length() - DerivedIndexMaintainer.SUFFIX.length())), name);
      }
      // Whatever record the crash left behind, it decides nothing any more.
      if (published) {
        try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, crashed)) {
          database.removeResource("r0");
        }
        final Set<String> without = new TreeSet<>(all);
        without.remove("r0");
        assertEquals(without, reopened(crashed), "barrier " + i);
      }
    }
    assertTrue(published);
  }

  /**
   * What an open can find of a store whose process ended, one constant for each row of the table in
   * TXN-407.
   */
  private enum Found {
    /** Nothing of it, or only a resource on its way to deletion. */
    NOTHING(false), TOMBSTONE(false),
    /** Internal names without a record, or with one that is not finished. */
    UNRECORDED(false), RECORD_BEGUN(false),
    /** A record, and every resource, some or only a companion where they were or where they belong. */
    RECORDED(true), COMPANION_MOVED(true), PARTLY_MOVED(true),
    /** Every resource where it belongs, the record still in the first one or gone. */
    RECORD_LEFT(true), FINISHED(true);

    private final boolean published;

    Found(final boolean published) {
      this.published = published;
    }

    private static Found of(final Path database, final Set<String> targets) {
      final Set<String> names = directories(database);
      final Path resources = resourceDirectory(database);
      final List<String> internal = names.stream().filter(ReplacementNames::isCreationName).toList();
      if (internal.isEmpty()) {
        if (names.containsAll(targets)) {
          return targets.stream()
                        .anyMatch(name -> Files.exists(
                            resources.resolve(name).resolve(ReplacementNames.CREATION_RECORD_FILE)))
                                ? RECORD_LEFT
                                : FINISHED;
        }
        assertTrue(names.stream().noneMatch(targets::contains), names.toString());
        return names.stream().anyMatch(InMemoryResources::isRetiredResourceName)
            ? TOMBSTONE
            : NOTHING;
      }
      if (internal.stream()
                  .anyMatch(
                      name -> Files.exists(resources.resolve(name).resolve(ReplacementNames.CREATION_RECORD_FILE)))) {
        return names.stream().anyMatch(targets::contains)
            ? PARTLY_MOVED
            : names.stream().anyMatch(name -> targets.stream().anyMatch(name::startsWith))
                ? COMPANION_MOVED
                : RECORDED;
      }
      assertTrue(names.stream().noneMatch(name -> targets.stream().anyMatch(name::startsWith)), names.toString());
      return internal.stream()
                     .anyMatch(name -> Files.exists(
                         resources.resolve(name).resolve(ReplacementNames.CREATION_RECORD_FILE + ".tmp")))
                             ? RECORD_BEGUN
                             : UNRECORDED;
    }
  }

  private static void copy(final Path from, final Path to) throws IOException {
    try (Stream<Path> tree = Files.walk(from)) {
      for (final Path path : tree.toList()) {
        Files.copy(path, to.resolve(from.relativize(path).toString()));
      }
    }
  }

  /**
   * The files before and after every durable step of {@code action}, as a process that ends leaves
   * them.
   *
   * @param refused the first rename to this name happens and is then reported as failed
   */
  private List<Path> images(final Path database, final @Nullable Path refused, final Runnable action) {
    final List<Path> images = new ArrayList<>();
    final Runnable image = () -> {
      try {
        final Path target = Files.createTempDirectory(directory, "image").resolve("db");
        copy(database, target);
        images.add(target);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    };
    final Answer<Object> imaged = call -> {
      image.run();
      final Object result = call.callRealMethod();
      image.run();
      return result;
    };
    final AtomicBoolean refuse = new AtomicBoolean(refused != null);
    try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
      files.when(() -> DurableFiles.rename(any(Path.class), any(Path.class))).thenAnswer(call -> {
        imaged.answer(call);
        if (call.getArgument(1).equals(refused) && refuse.compareAndSet(true, false)) {
          throw new IOException("injected rename failure");
        }
        return null;
      });
      files.when(() -> DurableFiles.replace(any(Path.class), any(Path.class))).thenAnswer(imaged);
      files.when(() -> DurableFiles.forceFile(any(Path.class))).thenAnswer(imaged);
      files.when(() -> DurableFiles.syncDirectory(any(Path.class))).thenAnswer(imaged);
      action.run();
    }
    assertFalse(refuse.get(), "the injected failure never ran");
    image.run();
    return images;
  }

  /**
   * The next open finds {@code state} and decides; what it leaves has nothing internal, whoever
   * interrupts it.
   */
  private void decides(final Path database, final Found state, final Set<String> targets) {
    final Set<String> expected = new TreeSet<>(Set.of(KEPT));
    if (state.published) {
      expected.addAll(targets);
    }
    assertEquals(expected, reopened(database), state.name());
    for (final String name : directories(database)) {
      assertTrue(expected.contains(name.replace(DerivedIndexMaintainer.SUFFIX, "")), state + " left " + name);
    }
  }

  /**
   * The process ends before any durable step of a store, of its withdrawal when it fails, or of the
   * open that has to decide. Each state is a row of the table in TXN-407, and every row is met.
   */
  @ParameterizedTest
  @CsvSource({"1, false", "1, true", "3, false", "3, true"})
  void aProcessThatEndsAtAnyStepLeavesAStateTheNextOpenDecides(final int resources, final boolean derived)
      throws IOException {
    final Set<String> targets = new TreeSet<>();
    for (int i = 0; i < resources; i++) {
      targets.add("r" + i);
    }
    final List<Path> images = new ArrayList<>();
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      for (final boolean fails : new boolean[] {true, false}) {
        // The first resource gets its name last: when that fails, everything has to go back.
        final Path refused = fails
            ? resourceDirectory(databasePath).resolve("r0")
            : null;
        images.addAll(images(databasePath, refused, () -> {
          try (ResourceCreation creation = database.beginResourceCreation()) {
            for (final String name : targets) {
              stage(database, creation, name, derived && !"r1".equals(name));
            }
            if (fails) {
              assertThrows(SirixIOException.class, creation::publish);
            } else {
              creation.publish();
            }
          }
        }));
        assertEquals(fails
            ? Found.NOTHING
            : Found.FINISHED, Found.of(databasePath, targets));
      }
    }
    final Map<Found, Integer> met = new EnumMap<>(Found.class);
    for (final Path image : images) {
      final Found state = Found.of(image, targets);
      if (met.merge(state, 1, Integer::sum) == 1) {
        // The open may end at any step as well: whatever it finds the next time, the decision is the same.
        final Path again = directory.resolve("again-" + state).resolve("db");
        Files.createDirectories(again.getParent());
        copy(image, again);
        for (final Path interrupted : images(again, null, () -> reopened(again))) {
          final Found next = Found.of(interrupted, targets);
          assertEquals(state.published, next.published, state + " became " + next);
          decides(interrupted, next, targets);
        }
      }
      if (state == Found.TOMBSTONE) {
        halfRemoved(image);
      }
      decides(image, state, targets);
    }
    final Set<Found> rows = EnumSet.of(Found.NOTHING, Found.TOMBSTONE, Found.UNRECORDED, Found.FINISHED);
    if (resources > 1 || derived) {
      rows.addAll(EnumSet.of(Found.RECORD_BEGUN, Found.RECORDED, Found.RECORD_LEFT));
    }
    if (derived) {
      rows.add(Found.COMPANION_MOVED);
    }
    if (resources > 1) {
      rows.add(Found.PARTLY_MOVED);
    }
    assertEquals(rows, met.keySet());
  }

  /** A deletion that was interrupted has no order: the settings may be gone before the content. */
  private static void halfRemoved(final Path database) throws IOException {
    for (final String name : directories(database)) {
      if (InMemoryResources.isRetiredResourceName(name)) {
        Files.deleteIfExists(resourceDirectory(database).resolve(name).resolve("ressetting.obj"));
      }
    }
  }

  /** Renames and barriers that fail while the database is open: everything is withdrawn at once. */
  @ParameterizedTest
  @CsvSource({"1, false", "2, false", "3, false", "1, true", "2, true", "3, true"})
  void aFailedRenameWithdrawsTheStore(final int failing, final boolean afterTheRename) {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceCreation creation = database.beginResourceCreation()) {
        for (final String name : List.of("a", "b", "c")) {
          stage(database, creation, name, false);
        }
        failTheRename(failing, 1, afterTheRename, () -> assertThrows(SirixIOException.class, creation::publish));
        for (final String name : directories(databasePath)) {
          // A process that ends now leaves no decision to publish.
          assertTrue(KEPT.equals(name) || ReplacementNames.isCreationName(name), name);
          assertFalse(Files.exists(recordOf(name)), name);
        }
        assertEquals(Set.of(KEPT), completeResources(database));
      }
      assertEquals(Set.of(KEPT), directories(databasePath));
      try (ResourceCreation creation = database.beginResourceCreation()) {
        stage(database, creation, "a", false);
        creation.publish();
      }
      assertEquals(Set.of(KEPT, "a"), completeResources(database));
    }
    assertEquals(Set.of(KEPT, "a"), reopened(databasePath));
  }

  /**
   * Lets {@code times} renames fail, the first being number {@code failing} of those the action does.
   */
  private static void failTheRename(final int failing, final int times, final boolean afterTheRename,
      final Runnable action) {
    final AtomicInteger renames = new AtomicInteger();
    try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
      files.when(() -> DurableFiles.rename(any(Path.class), any(Path.class))).thenAnswer(call -> {
        final int number = renames.incrementAndGet();
        if (number < failing || number >= failing + times) {
          return call.callRealMethod();
        }
        if (afterTheRename) {
          call.callRealMethod();
        }
        throw new IOException("injected rename failure");
      });
      action.run();
    }
    assertTrue(renames.get() >= failing + times - 1, "the injected failure never ran");
  }

  /** One rename decides for one resource: there is no record to write, and no barrier to wait for. */
  @Test
  void aSingleResourceNeedsNoRecord() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceCreation creation = database.beginResourceCreation()) {
      stage(database, creation, "a", false);
      try (MockedStatic<ReplacementNames> names = mockStatic(ReplacementNames.class, CALLS_REAL_METHODS)) {
        creation.publish();
        names.verify(() -> ReplacementNames.writeCreationRecord(any(), any()), never());
      }
    }
  }

  /** The caller asks for the name its resource will have, and needs the right for that one. */
  @Test
  void whoMayNotHaveTheNameStagesNothing() {
    final List<String> asked = new ArrayList<>();
    final ResourceAccessScope.Policy policy = new ResourceAccessScope.Policy() {
      @Override
      public void checkDatabase(final Path database, final boolean write) {}

      @Override
      public void checkResource(final Path database, final String resource, final boolean write) {
        if (write) {
          asked.add(resource);
          throw new SecurityException("refused");
        }
      }

      @Override
      public void checkWrite() {}
    };
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
        ResourceCreation creation = database.beginResourceCreation()) {
      ResourceAccessScope.where(policy).run(() -> {
        assertThrows(SecurityException.class, () -> creation.stage("a", ResourceCreationTest::persistent));
        assertThrows(SecurityException.class, () -> creation.stageIfFree("b", ResourceCreationTest::persistent));
      });
      assertEquals(List.of("a", "b"), asked);
      assertEquals(Set.of(KEPT), directories(databasePath));
    }
  }

  /**
   * A store cannot be published through a database whose lifetime has ended; the next open removes
   * it.
   */
  @Test
  void aClosedDatabaseRefusesPublication() {
    final Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath);
    final ResourceCreation creation = database.beginResourceCreation();
    stage(database, creation, "a", false);
    database.close();
    assertThrows(IllegalStateException.class, creation::publish);
    assertFalse(directories(databasePath).contains("a"));
    creation.close();
    assertEquals(Set.of(KEPT), reopened(databasePath));
    assertEquals(Set.of(KEPT), directories(databasePath));
  }

  /** What a store cannot remove is reported, all of it, and does not keep the names taken. */
  @Test
  void everyFailureToRemoveAnUnfinishedStoreIsReported() {
    final ResourceAccessScope.Policy policy = new ResourceAccessScope.Policy() {
      @Override
      public void checkDatabase(final Path database, final boolean write) {}

      @Override
      public void checkResource(final Path database, final String resource, final boolean write) {}

      @Override
      public void checkWrite() {}

      @Override
      public void removed(final Path database, final String resource) {
        throw new IllegalStateException("cannot remove " + resource);
      }
    };
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      final ResourceCreation creation = database.beginResourceCreation();
      final String a = stage(database, creation, "a", false);
      final String b = stage(database, creation, "b", false);
      final String c = stage(database, creation, "c", false);
      ResourceAccessScope.where(policy).run(() -> {
        final IllegalStateException failure = assertThrows(IllegalStateException.class, creation::close);
        assertEquals("cannot remove " + c, failure.getMessage());
        assertEquals(List.of("cannot remove " + b, "cannot remove " + a),
            Stream.of(failure.getSuppressed()).map(Throwable::getMessage).toList());
      });
      assertEquals(Set.of(KEPT), completeResources(database));
      assertEquals(Boolean.TRUE, CompletableFuture.supplyAsync(() -> {
        try (ResourceCreation again = database.beginResourceCreation()) {
          stage(database, again, "a", false);
          again.publish();
          return true;
        }
      }).join());
    }
    assertEquals(Set.of(KEPT, "a"), reopened(databasePath));
    assertEquals(Set.of(KEPT, "a"), directories(databasePath));
  }

  /**
   * A derived resource whose last commit may not be durable is no more publishable than its source.
   */
  @Test
  void anUncertainDerivedResourceIsNotPublished() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceCreation creation = database.beginResourceCreation()) {
        final Path derived = resourceDirectory(databasePath).resolve(
            stage(database, creation, "a", true) + DerivedIndexMaintainer.SUFFIX);
        assertTrue(Files.isDirectory(derived));
        DurabilityFence.of(derived.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()))
                       .commitOutcomeUnknown("db", derived.getFileName().toString(), 2, 1L, new UberPage(2),
                           new IOException("injected force failure"));
        assertThrows(CommitOutcomeUnknownException.class, creation::publish);
      }
      assertEquals(Set.of(KEPT), completeResources(database));
    }
    assertEquals(Set.of(KEPT), reopened(databasePath));
  }

  /** The database behind the handles of the callers keeps the same rule. */
  @Test
  void theSharedDatabaseCreatesAlike() throws ReflectiveOperationException {
    try (Database<? extends ResourceSession<?, ?>> handle = open(Model.JSON, databasePath)) {
      final Field owner = DatabaseHandle.class.getDeclaredField("owner");
      owner.setAccessible(true);
      final LocalDatabase<?, ?> shared = ((Databases.OpenDatabase<?>) owner.get(handle)).localDatabase;
      try (ResourceCreation creation = shared.beginResourceCreation()) {
        stage(handle, creation, "a", false);
        assertEquals(Set.of(KEPT), resourceNames(handle));
        creation.publish();
      }
      assertEquals(Set.of(KEPT, "a"), completeResources(handle));
    }
  }

  /**
   * If the store cannot be withdrawn either, the recorded decision stands: the next open carries it
   * out.
   */
  @Test
  void aStoreThatCannotBeWithdrawnIsDecidedByTheNextOpen() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceCreation creation = database.beginResourceCreation()) {
        stage(database, creation, "a", false);
        stage(database, creation, "b", false);
        failTheRename(2, 2, false, () -> {
          final SirixIOException failure = assertThrows(SirixIOException.class, creation::publish);
          assertEquals(1, failure.getSuppressed().length);
        });
      }
      assertThrows(IllegalStateException.class, database::listResources);
      assertThrows(IllegalStateException.class, database::beginResourceCreation);
    }
    assertEquals(Set.of(KEPT, "a", "b"), reopened(databasePath));
    assertEquals(Set.of(KEPT, "a", "b"), directories(databasePath));
  }

  /**
   * The store is done when its resources have their names: a record that cannot be removed changes
   * nothing.
   */
  @Test
  void aRecordThatStaysDoesNotUndoTheStore() {
    final Path first = resourceDirectory(databasePath).resolve("a");
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceCreation creation = database.beginResourceCreation()) {
        stage(database, creation, "a", false);
        stage(database, creation, "b", false);
        try (MockedStatic<Files> files = mockStatic(Files.class, CALLS_REAL_METHODS)) {
          files.when(() -> Files.deleteIfExists(first.resolve(ReplacementNames.CREATION_RECORD_FILE)))
               .thenThrow(new IOException("injected removal failure"));
          assertEquals(List.of("a", "b"), creation.publish());
        }
      }
      assertTrue(Files.exists(first.resolve(ReplacementNames.CREATION_RECORD_FILE)));
      assertEquals(Set.of(KEPT, "a", "b"), completeResources(database));
      database.removeResource("b");
      assertEquals(Set.of(KEPT, "a"), completeResources(database));
    }
    assertEquals(Set.of(KEPT, "a"), reopened(databasePath));
  }

  /** A record that names anything but the resources of a store is not followed. */
  @ParameterizedTest
  @ValueSource(strings = {"{", "[]", "[{}]", "[{'internal':'$create-x','target':'b'}]",
      "[{'internal':'INTERNAL','target':'other'}]", "[{'internal':'INTERNAL','target':'../b'}]",
      "[{'internal':'ANOTHER','target':'b'}]"})
  void aRecordOfSomethingElseRefusesTheDatabase(final String record) throws IOException {
    final String internal = ReplacementNames.creationName("a");
    final Path leftover = Files.createDirectory(resourceDirectory(databasePath).resolve(internal));
    Files.writeString(leftover.resolve(ReplacementNames.CREATION_RECORD_FILE),
        record.replace('\'', '"').replace("INTERNAL", internal).replace("ANOTHER", ReplacementNames.creationName("b")));
    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> open(Model.JSON, databasePath).close());
    assertTrue(refusal.getMessage().contains(internal), refusal.getMessage());
    assertEquals(Set.of(KEPT, internal), directories(databasePath));
    SirixFiles.recursiveRemove(leftover);
    assertEquals(Set.of(KEPT), reopened(databasePath));
  }

  /**
   * What a link in the directory of the resources points to is no resource, whatever is found there.
   */
  @Test
  void aLinkIsNeitherFollowedNorInTheWay() throws IOException {
    final Path resources = resourceDirectory(databasePath);
    final Path outside = Files.createDirectory(directory.resolve("outside"));
    final Path record = Files.writeString(outside.resolve(ReplacementNames.CREATION_RECORD_FILE), "{");
    Files.createSymbolicLink(resources.resolve("loop"), Path.of("loop"));
    Files.createSymbolicLink(resources.resolve("dangling"), Path.of("missing"));
    Files.createSymbolicLink(resources.resolve("outside"), outside);
    Files.createFile(resources.resolve("file"));
    Databases.clearGlobalCaches();
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertTrue(database.existsResource(KEPT));
    }
    assertEquals("{", Files.readString(record));
    assertEquals(Set.of(KEPT, "loop", "dangling", "outside", "file"), directories(databasePath));
  }

  /** Only the exact form is internal: a resource somebody gave a similar name is listed and stays. */
  @Test
  void aNameThatOnlyBeginsLikeAnInternalOneIsNotInternal() {
    final String similar = ReplacementNames.creationName("x") + "0";
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      for (final String name : List.of("$create-mine", similar)) {
        assertTrue(database.createResource(persistent(name)));
        fill(database, name, name);
      }
    }
    assertEquals(Set.of(KEPT, "$create-mine", similar), reopened(databasePath));
  }

  /** The key of an encrypted resource moves with it. */
  @Test
  void anEncryptedResourceIsReadableUnderItsName() {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceCreation creation = database.beginResourceCreation()) {
        final String internal = creation.stage("a",
            name -> ResourceConfiguration.newBuilder(name)
                                         .storageType(StorageType.FILE_CHANNEL)
                                         .byteHandlerPipeline(new ByteHandlerPipeline(
                                             new Encryptor(resourceDirectory(databasePath).resolve(name))))
                                         .build());
        assertNotNull(internal);
        fill(database, internal, "a");
        creation.publish();
      }
      assertEquals(Set.of(KEPT, "a"), completeResources(database));
    }
    assertEquals(Set.of(KEPT, "a"), reopened(databasePath));
  }

  /**
   * A commit whose durability is unknown is not published: after a power loss the content could be
   * missing.
   */
  @ParameterizedTest
  @EnumSource(ForceFaults.Loss.class)
  void contentThatMayNotBeDurableIsNotPublished(final ForceFaults.Loss loss) {
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      try (ResourceCreation creation = database.beginResourceCreation()) {
        final String internal = creation.stage("a", ResourceCreationTest::persistent);
        assertNotNull(internal);
        try (ResourceSession<?, ?> session = database.beginResourceSession(internal)) {
          faults.arm(1, loss);
          assertThrows(RuntimeException.class, () -> commitFirstValue(session, Model.JSON, "a"));
          assertTrue(faults.fired());
          faults.arm(0, ForceFaults.Loss.KEPT);
        }
        assertThrows(CommitOutcomeUnknownException.class, creation::publish);
      }
      assertEquals(Set.of(KEPT), completeResources(database));
      assertEquals(Set.of(KEPT), directories(databasePath));
    }
  }

  /**
   * Whoever watches a request hears of the resources a store leaves and of no other: what it
   * announced and removed again is taken back, wherever it failed.
   */
  @Test
  void thePolicyKnowsWhatStays() {
    final Set<String> there = new TreeSet<>();
    final List<String> unexpected = new ArrayList<>();
    final ResourceAccessScope.Policy policy = new ResourceAccessScope.Policy() {
      @Override
      public void checkDatabase(final Path database, final boolean write) {}

      @Override
      public void checkResource(final Path database, final String resource, final boolean write) {}

      @Override
      public void checkWrite() {}

      @Override
      public void resourceCreated(final ResourceConfiguration resource) {
        there.add(resource.getName());
      }

      @Override
      public void removed(final Path database, final String resource) {
        if (!there.remove(resource)) {
          unexpected.add(resource);
        }
      }
    };
    try (ForceFaults faults = ForceFaults.install(databasePath);
        Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      ResourceAccessScope.where(policy).run(() -> {
        int barrier = 0;
        int refused = 0;
        boolean lost;
        do {
          boolean failed = false;
          faults.arm(++barrier, ForceFaults.Loss.LOST);
          try (ResourceCreation creation = database.beginResourceCreation()) {
            for (final String name : List.of("a", "b")) {
              final String internal = creation.stage(name, ResourceCreationTest::persistent);
              assertNotNull(internal);
              fill(database, internal, name);
            }
            creation.publish();
          } catch (final RuntimeException expected) {
            if (!faults.fired()) {
              throw expected;
            }
            failed = true;
            refused++;
            if (!(expected instanceof CommitOutcomeUnknownException)) {
              // That one is the caller's own commit. Every other report names the resource as it was asked for.
              assertFalse(String.valueOf(expected.getMessage()).contains(ReplacementNames.CREATION_MARKER),
                  expected.toString());
            }
          }
          lost = faults.fired();
          // The close of a writer forces once more what its commit has made durable already.
          assertTrue(failed || !lost || faults.closeBarriers().contains(barrier), barrier + " of " + faults.trace());
          faults.arm(0, ForceFaults.Loss.KEPT);
          assertEquals(failed
              ? Set.of()
              : Set.of("a", "b"), there, "barrier " + barrier);
          final Set<String> expected = new TreeSet<>(there);
          expected.add(KEPT);
          assertEquals(expected, completeResources(database), "barrier " + barrier);
          if (!failed) {
            database.removeResource("a");
            database.removeResource("b");
          }
        } while (lost);
        assertTrue(refused > 2);
      });
    }
    assertEquals(List.of(), unexpected);
  }

  /** A resource is called by its place, and one that is not published by the place it will have. */
  @Test
  void aReportSaysWhereTheResourceIs() {
    final Path resources = databasePath.resolve("resources");
    assertTrue(ReplacementNames.reported(resources.resolve("a")).contains(resources.resolve("a").toString()));
    final String unpublished = ReplacementNames.reported(resources.resolve(ReplacementNames.creationName("a")));
    assertTrue(unpublished.contains(resources.toString()), unpublished);
    assertFalse(unpublished.contains(ReplacementNames.CREATION_MARKER), unpublished);
  }
}
