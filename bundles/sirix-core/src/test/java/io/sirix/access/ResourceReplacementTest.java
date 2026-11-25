/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access;

import io.sirix.access.InMemoryLifetimeFixture.Model;
import io.sirix.api.Database;
import io.sirix.api.ResourceReplacement;
import io.sirix.api.ResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.io.IOStorage;
import io.sirix.io.StorageType;
import io.sirix.io.SuperblockValidator;
import io.sirix.utils.SirixFiles;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.sirix.access.InMemoryLifetimeFixture.commitFirstValue;
import static io.sirix.access.InMemoryLifetimeFixture.createDatabase;
import static io.sirix.access.InMemoryLifetimeFixture.createResource;
import static io.sirix.access.InMemoryLifetimeFixture.open;
import static io.sirix.access.InMemoryLifetimeFixture.resourceNames;
import static io.sirix.access.InMemoryLifetimeFixture.valueAt;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-405 (spec/TXN-transactions-durability.md#txn-405--atomic-resource-replacement): a replacement
 * publishes a complete new history or changes nothing observable, is refused while a session holds
 * the target, hides its internal names, and leaves no leftover after an interrupted publish.
 *
 * <p>
 * The interrupted publishes are built on disk between two database instances, which is exactly the
 * state a crash leaves: the on-disk entries plus the publish marker are what the recovery decision
 * is taken from.
 * </p>
 */
final class ResourceReplacementTest {

  private static final String TARGET = "orders";

  private static final String OLD = "old";

  private static final String NEW = "new";

  @TempDir
  private Path databasePath;

  /** Clause 1: the target holds the staged content with a history of its own after the publish. */
  @Test
  void publishedReplacementPublishesTheStagedContentUnderTheTargetName() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      final long oldKey;
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        oldKey = commitFirstValue(session, Model.JSON, OLD);
        // A second revision, so the replaced resource provably had a history.
        InMemoryLifetimeFixture.commitNextValue(session, Model.JSON, oldKey, "later");
      }

      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        assertEquals(TARGET, replacement.targetResourceName());
        stage(database, replacement.stagedResourceName(), NEW);
        replacement.publish();
      }

      assertEquals(Set.of(TARGET), resourceNames(database), "only the target must remain");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(1, session.getMostRecentRevisionNumber(), "the published history starts over");
        assertEquals(NEW, firstValue(session), "the target must hold the staged content");
      }
    }
  }

  /** Clause 1: an abandoned replacement leaves the replaced resource and no staged leftover. */
  @Test
  void abandonedReplacementLeavesTheReplacedResourceIntact() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }

      final String stagedName;
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        stagedName = replacement.stagedResourceName();
        stage(database, stagedName, NEW);
        // No publish: the handle discards the staging resource when it closes.
      }

      assertEquals(Set.of(TARGET), resourceNames(database));
      assertFalse(Files.exists(resourceDirectory(stagedName)), "the staging resource must be gone");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(1, session.getMostRecentRevisionNumber());
        assertEquals(OLD, firstValue(session), "the replaced resource must be untouched");
      }
    }
  }

  /** Clause: refused before anything is written while another session holds the target. */
  @Test
  void replacementIsRefusedWhileASessionHoldsTheTarget() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> holder = database.beginResourceSession(TARGET)) {
        commitFirstValue(holder, Model.JSON, OLD);
        final SirixUsageException refusal =
            assertThrows(SirixUsageException.class, () -> database.beginResourceReplacement(TARGET));
        assertTrue(refusal.getMessage().contains(TARGET), "the refusal must name the held resource");
        assertEquals(Set.of(TARGET), resourceNames(database), "nothing may be staged");
        assertEquals(OLD, firstValue(holder), "the target must be unchanged");
      }
    }
  }

  /** Clause: a replacement of an absent resource is refused, and so is a publish with no content. */
  @Test
  void absentTargetAndEmptyStagingAreRefused() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertThrows(SirixUsageException.class, () -> database.beginResourceReplacement("missing"));

      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }
      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        assertThrows(SirixUsageException.class, replacement::publish);
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session), "a refused publish leaves the target alone");
      }
    }
  }

  /**
   * Clause: a staged resource is not listed, and a replacement name no open replacement reserves
   * can be neither created nor opened — which is what a leftover of another process's crash is.
   */
  @Test
  void replacementNamesAreInternal() {
    createDatabase(Model.JSON, databasePath);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }

      final String unreserved = ReplacementNames.stagedName("other");
      assertThrows(SirixUsageException.class,
          () -> database.createResource(ResourceConfiguration.newBuilder(unreserved)
                                                             .storageType(StorageType.FILE_CHANNEL)
                                                             .build()),
          "an unreserved replacement name must not be creatable");

      try (ResourceReplacement replacement = database.beginResourceReplacement(TARGET)) {
        final String staged = replacement.stagedResourceName();
        stage(database, staged, NEW);
        assertEquals(Set.of(TARGET), resourceNames(database), "a staged resource is not listed");
        replacement.publish();
        assertThrows(SirixUsageException.class, () -> database.beginResourceSession(staged),
            "the staged name must not be openable once the replacement is published");
      }
    }
  }

  /**
   * Clause: a publish interrupted after its decision record is completed when the database is
   * reopened — before the replaced resource was moved aside, and after it was.
   */
  @Test
  void aRecordedPublishIsCompletedOnReopen() {
    final String staged = prepareInterruptedPublish(true, false);
    assertRecovered(NEW, staged);

    cleanDatabasePath();
    final String movedAside = prepareInterruptedPublish(true, true);
    assertRecovered(NEW, movedAside);
  }

  /** Clause: a staged resource without a decision record is discarded, leaving the target alone. */
  @Test
  void anUnrecordedStagingResourceIsDiscardedOnReopen() {
    final String staged = prepareInterruptedPublish(false, false);
    assertRecovered(OLD, staged);
  }

  /** Clause: leftovers of a completed publish are removed; a target-less one is restored. */
  @Test
  void supersededLeftoversAreResolvedOnReopen() {
    // The publish moved the replaced resource aside and renamed the staged one into place, then
    // crashed before the leftovers went: the new content stays and the leftover is removed.
    final String staged = prepareInterruptedPublish(true, true);
    renameResource(staged, TARGET);
    forgetProcessCachesFor(TARGET);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertEquals(Set.of(TARGET), resourceNames(database));
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(NEW, firstValue(session));
      }
    }
    assertNoLeftovers();

    // The replaced resource was moved aside and nothing else survived: it comes back.
    cleanDatabasePath();
    prepareInterruptedPublish(false, true);
    deleteStagingResources();
    forgetProcessCachesFor(TARGET);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertEquals(Set.of(TARGET), resourceNames(database));
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(OLD, firstValue(session), "the replaced resource must come back");
      }
    }
    assertNoLeftovers();
  }

  /**
   * Build a database whose target holds {@link #OLD} and whose staging resource holds {@link #NEW},
   * then leave the on-disk state a crash would leave.
   *
   * @param recorded whether the publish marker was written before the crash
   * @param targetMovedAside whether the replaced resource was already moved aside
   * @return the staging resource's name
   */
  private String prepareInterruptedPublish(final boolean recorded, final boolean targetMovedAside) {
    createDatabase(Model.JSON, databasePath);
    final String staged = ReplacementNames.stagedName(TARGET);
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      createResource(database, TARGET, StorageType.FILE_CHANNEL);
      createResource(database, "pending", StorageType.FILE_CHANNEL);
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        commitFirstValue(session, Model.JSON, OLD);
      }
      try (ResourceSession<?, ?> session = database.beginResourceSession("pending")) {
        commitFirstValue(session, Model.JSON, NEW);
      }
    }
    // The staging resource is the content a replacement wrote; renaming it into the internal name
    // is what `publish` does, so the recovered state is the one a crash leaves behind.
    renameResource("pending", staged);
    if (recorded) {
      ReplacementNames.writePublishMarker(resourceDirectory(staged), TARGET);
    }
    if (targetMovedAside) {
      renameResource(TARGET, ReplacementNames.supersededName(TARGET));
    }
    return staged;
  }

  private void assertRecovered(final String expectedValue, final String stagedName) {
    try (Database<? extends ResourceSession<?, ?>> database = open(Model.JSON, databasePath)) {
      assertEquals(Set.of(TARGET), resourceNames(database), "only the target must remain");
      try (ResourceSession<?, ?> session = database.beginResourceSession(TARGET)) {
        assertEquals(expectedValue, firstValue(session));
      }
    }
    assertFalse(Files.exists(resourceDirectory(stagedName)), "no staging resource may remain");
    assertNoLeftovers();
  }

  private void assertNoLeftovers() {
    for (final Path resource : resourceDirectories()) {
      final String name = resource.getFileName().toString();
      assertFalse(ReplacementNames.isReplacementName(name), "leftover resource " + name);
      assertFalse(Files.exists(resource.resolve(ReplacementNames.PUBLISH_MARKER_FILE)),
          "leftover publish record in " + name);
    }
  }

  /** Write {@code value} as the only content of a new resource named {@code resourceName}. */
  private void stage(final Database<? extends ResourceSession<?, ?>> database, final String resourceName,
      final String value) {
    assertTrue(database.createResource(ResourceConfiguration.newBuilder(resourceName)
                                                            .storageType(StorageType.FILE_CHANNEL)
                                                            .buildPathSummary(false)
                                                            .build()),
        "the staging resource must be creatable");
    try (ResourceSession<?, ?> session = database.beginResourceSession(resourceName)) {
      commitFirstValue(session, Model.JSON, value);
    }
  }

  /** The fixture's first value node: document root 0, its array 1, the value itself 2. */
  private String firstValue(final ResourceSession<?, ?> session) {
    final String value = valueAt(session, Model.JSON, session.getMostRecentRevisionNumber(), 2);
    assertNotNull(value, "the resource must hold a value node");
    return value;
  }

  private Path dataDirectory() {
    return databasePath.resolve(DatabaseConfiguration.DatabasePaths.DATA.getFile());
  }

  private Path resourceDirectory(final String resourceName) {
    return dataDirectory().resolve(resourceName);
  }

  private List<Path> resourceDirectories() {
    try (var entries = Files.list(dataDirectory())) {
      return entries.toList();
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  /**
   * Drop what this process still caches for one resource <em>path</em>. The interrupted publishes
   * above are built by renaming directories behind the engine's back, which a crash would do by
   * dying: a dead process keeps no page cache, no revision index and no superblock verdict for the
   * path whose bytes changed, while this live one would serve the replaced resource's pages for the
   * published resource's file. The engine's own publish drops exactly these in
   * {@code LocalDatabase.forgetResourcePath}, so clearing them here reproduces the state recovery
   * actually runs against instead of testing a cache artefact.
   */
  private void forgetProcessCachesFor(final String resourceName) {
    final Path resource = resourceDirectory(resourceName);
    final Path dataFile = resource.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath())
                                  .resolve(IOStorage.FILENAME);
    final var cache = StorageType.CACHE_REPOSITORY.remove(dataFile);
    if (cache != null) {
      cache.synchronous().invalidateAll();
    }
    StorageType.REVISION_INDEX_REPOSITORY.remove(dataFile);
    SuperblockValidator.invalidateUnder(resource);
  }

  private void renameResource(final String from, final String to) {
    try {
      Files.move(resourceDirectory(from), resourceDirectory(to), StandardCopyOption.ATOMIC_MOVE);
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  private void deleteStagingResources() {
    for (final Path resource : resourceDirectories()) {
      if (ReplacementNames.isStagedName(resource.getFileName().toString())) {
        SirixFiles.recursiveRemove(resource);
      }
    }
  }

  private void cleanDatabasePath() {
    SirixFiles.recursiveRemove(databasePath);
    try {
      Files.createDirectories(databasePath);
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }

  /** Readable evidence in a failure message: the marker's recorded target. */
  @SuppressWarnings("unused")
  private String recordedTarget(final String resourceName) {
    final Path marker = resourceDirectory(resourceName).resolve(ReplacementNames.PUBLISH_MARKER_FILE);
    try {
      return Files.exists(marker)
          ? Files.readString(marker, StandardCharsets.UTF_8)
          : "<none>";
    } catch (final IOException e) {
      throw new AssertionError(e);
    }
  }
}
