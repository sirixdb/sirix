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
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.io.DurableFiles;
import io.sirix.io.StorageType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.sirix.access.InMemoryLifetimeFixture.commitFirstValue;
import static io.sirix.access.InMemoryLifetimeFixture.createDatabase;
import static io.sirix.access.InMemoryLifetimeFixture.open;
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

/** TXN-616: a resource and its companion are removed so that a crash leaves no companion alone. */
@Verifies("TXN-616")
final class ResourceRemovalCrashTest {

  private static final String REMOVED = "removed";
  private static final String COMPANION = REMOVED + DerivedIndexMaintainer.SUFFIX;

  @TempDir
  private Path directory;

  private Path root;

  @BeforeEach
  void createResourceWithCompanion() throws IOException {
    directory = directory.toRealPath();
    root = directory.resolve("root");
    Files.createDirectories(root);
    assumeTrue(DirectoryCrashModel.supported(root), "the crash model needs file keys");
    createDatabase(Model.JSON, root.resolve("db"));
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, root.resolve("db"))) {
      assertTrue(database.createResource(withPeriod(REMOVED)));
      fillWithCompanion(database, REMOVED, "old");
    }
    assertEquals(Set.of(REMOVED, COMPANION), directories(root.resolve("db")));
  }

  @Test
  void aCrashAtAnyBarrierLeavesTheResourceOrNothing() throws IOException {
    final List<Path> crashes = crashesOfTheRemoval();
    boolean removed = false;
    for (int i = 0; i < crashes.size(); i++) {
      final Path crashed = crashes.get(i);
      try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, crashed)) {
        assertFalse(removed && database.existsResource(REMOVED), "barrier " + i);
        removed = !database.existsResource(REMOVED);
        if (!removed) {
          try (ResourceSession<?, ?> session = database.beginResourceSession(REMOVED)) {
            assertEquals("old", valueAt(session, Model.JSON, 1, 2), "barrier " + i);
            companion(session);
          }
        }
      }
      assertEquals(removed
          ? Set.of()
          : Set.of(REMOVED, COMPANION), directories(crashed), "barrier " + i);
    }
    assertTrue(removed, "a removal that returned is durable");
  }

  /** TXN-407: the name is free, for a resource with a companion too, and a second crash decides as the first. */
  @Test
  void theNameIsFreeAfterACrashAndASecondCrash() throws IOException {
    for (final Path crashed : crashesOfTheRemoval()) {
      final Path home = crashed.getParent();
      final List<Path> second = new ArrayList<>();
      try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, crashed)) {
        if (database.existsResource(REMOVED)) {
          continue;
        }
        try (DirectoryCrashModel model = model(home, second); ResourceCreation creation = database.beginResourceCreation()) {
          final String internal = creation.stage(REMOVED, ResourceRemovalCrashTest::withPeriod);
          fillWithCompanion(database, internal, "new");
          creation.publish();
        }
        try (ResourceSession<?, ?> session = database.beginResourceSession(REMOVED)) {
          assertEquals("new", valueAt(session, Model.JSON, 1, 2));
        }
      }
      for (final Path again : second) {
        open(Model.JSON, again).close();
        final Set<String> found = directories(again);
        assertTrue(found.isEmpty() || found.equals(Set.of(REMOVED, COMPANION)), found::toString);
      }
    }
  }

  /** Whichever of the two renames fails, the resource is complete, and the same call removes it then. */
  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void aRemovalThatFailsLeavesTheResourceAndCanBeRepeated(final int failing) throws IOException {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, root.resolve("db"))) {
      final AtomicInteger renames = new AtomicInteger();
      try (MockedStatic<DurableFiles> files = mockStatic(DurableFiles.class, CALLS_REAL_METHODS)) {
        files.when(() -> DurableFiles.rename(any(Path.class), any(Path.class))).thenAnswer(call -> {
          if (renames.incrementAndGet() == failing) {
            throw new IOException("injected rename failure");
          }
          return call.callRealMethod();
        });
        assertThrows(SirixIOException.class, () -> database.removeResource(REMOVED));
      }
      assertEquals(failing, renames.get());
      try (ResourceSession<?, ?> session = database.beginResourceSession(REMOVED)) {
        assertEquals("old", valueAt(session, Model.JSON, 1, 2));
        companion(session);
      }
      database.removeResource(REMOVED);
      assertFalse(database.existsResource(REMOVED));
    }
    assertEquals(Set.of(), directories(root.resolve("db")));
  }

  private List<Path> crashesOfTheRemoval() throws IOException {
    final List<Path> crashes = new ArrayList<>();
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, root.resolve("db"));
        DirectoryCrashModel model = model(root, crashes)) {
      database.removeResource(REMOVED);
    }
    assertFalse(crashes.isEmpty());
    return crashes;
  }

  /** Writes what a crash leaves after every barrier below {@code home}. */
  private DirectoryCrashModel model(final Path home, final List<Path> crashes) throws IOException {
    final DirectoryCrashModel model = DirectoryCrashModel.start(home, directory.resolve("links-" + home.getFileName()));
    model.governContents(path -> path.getFileName().toString().startsWith(".sirix"));
    model.afterEachBarrier(barrier -> {
      final Path crashed = directory.resolve(home.getFileName() + "-" + crashes.size());
      try {
        model.materialize(crashed);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
      crashes.add(crashed.resolve("db"));
    });
    return model;
  }

  private static void fillWithCompanion(final Database<? extends ResourceSession<?, ?>> database, final String resource,
      final String value) {
    try (ResourceSession<?, ?> session = database.beginResourceSession(resource)) {
      commitFirstValue(session, Model.JSON, value);
      companion(session);
    }
  }

  /** The companion exists and says what the resource says. */
  private static void companion(final ResourceSession<?, ?> session) {
    final AbstractResourceSession<?, ?> shared = (AbstractResourceSession<?, ?>) session;
    shared.enableDerivedIndexes();
    final DerivedIndexMaintainer.Resource maintained = shared.getDerivedResource();
    assertNotNull(maintained);
    maintained.pause();
    maintained.drain();
    assertNull(maintained.failure());
  }

  private static ResourceConfiguration withPeriod(final String name) {
    return ResourceConfiguration.newBuilder(name)
                                .storageType(StorageType.FILE_CHANNEL)
                                .validTimePaths("lo", "hi")
                                .build();
  }

  private static Set<String> directories(final Path database) throws IOException {
    try (Stream<Path> entries =
        Files.list(database.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile()))) {
      return entries.map(path -> path.getFileName().toString()).collect(Collectors.toCollection(TreeSet::new));
    }
  }
}
