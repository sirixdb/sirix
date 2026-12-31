package io.sirix.backup;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.DatabaseType;
import io.sirix.access.InMemoryResources;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.page.NodeStorageEngineReader;
import io.sirix.io.Reader;
import io.sirix.io.filechannel.PinnedRevisionFiles;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.StorageEngineReader;
import io.sirix.cache.BufferManagerImpl;
import io.sirix.diff.JsonDiffSidecar;
import io.sirix.exception.SirixIOException;
import io.sirix.exception.SirixThreadedException;
import io.sirix.exception.SirixUsageException;
import io.sirix.index.aggregate.DerivedIndexMaintainer;
import io.sirix.index.projection.ProjectionSortedRunSpill;
import io.sirix.io.DurableFiles;
import io.sirix.io.InterruptedFirstCommitRecovery;
import io.sirix.utils.SirixFiles;

import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import static java.util.Objects.requireNonNull;

/**
 * Online backup and restore for SirixDB databases.
 *
 * <h2>Consistency mechanism</h2>
 *
 * A backup copies the resources and the revision of each that were current when it started
 * (TXN-614). {@link BackupSnapshot} takes that snapshot: it lists and pins the resources, holds the
 * JVM-global writer lock of every one of them at one instant, and reads their heads there. Opening
 * those writers also runs leftover-commit recovery.
 *
 * <p>
 * The copy itself holds no writer lock. A resource is append-only: the bytes of a committed
 * revision never change and later commits write behind them, so copying the page store and the
 * revision index up to the pinned revision ({@link PinnedRevisionFiles}) yields exactly that
 * history while writers go on. What a writer replaces in place was read at the start. The pins make
 * dropping a resource of the snapshot fail at once until the backup has finished, and its open
 * reader at each pinned revision makes a truncate below it fail (TXN-404).
 *
 * <p>
 * Operational prerequisites and caveats are documented in {@code docs/BACKUP.md}.
 *
 * <h2>What is copied</h2>
 *
 * The whole database directory ({@code dbsetting.obj}, {@code keyselector/}, and per resource:
 * {@code data/}, {@code ressetting.obj}, {@code indexes/}, {@code update-operations/}), preserving
 * the directory structure. Runtime files are skipped: the database {@code .lock} file, everything
 * inside a resource's transaction-intent-log directory ({@code log/}, which only ever holds the
 * in-flight {@code .commit} marker), atomic-write temporaries ({@code *.tmp*} — both
 * {@code dbsetting*.tmp} and diff-file {@code *.json.tmp*} spill files) and the spill files of open
 * writers and index builds.
 *
 * <p>
 * Each backed-up resource's hidden {@code <name>$derived} sibling is copied with it (TXN-613). It
 * is a resource of its own that holds the temporal-aggregate data the public resource listing
 * hides, so omitting it would silently drop that data from the backup. A derived store is written
 * by the database's own {@code DerivedIndexMaintainer} rather than by a caller's transaction, so
 * its head is pinned under its history lock — the lock every derived publication, fold and rewind
 * takes — instead of its writer semaphore. A backup names the copied derived resources in
 * {@link BackupSummary#derivedResources()}; one whose maintenance does not become quiescent within
 * {@value #DERIVED_QUIESCENCE_SECONDS} seconds is refused rather than copied mid-build.
 *
 * <p>
 * IN_MEMORY resources are never copied (TXN-615): their committed state lives only in the open
 * database. A backup names them in {@link BackupSummary#notBackedUp()}, and a restore skips any of
 * their leftovers — including a derived sibling — in a cold copy.
 */
public final class BackupManager {

  /** Per-resource result: name, the revision the copy represents, and bytes copied. */
  public record ResourceSummary(String resourceName, int mostRecentRevision, long bytesCopied) {
  }

  /**
   * Result of a backup or restore run.
   *
   * @param resources the visible resources, in the order they were copied
   * @param derivedResources the hidden {@code $derived} resources copied with their source (TXN-613).
   *        They hold temporal-aggregate data, are not part of {@code resources} and are never listed
   *        by {@code Database#listResources()}
   * @param notBackedUp names of the IN_MEMORY resources a backup skipped (TXN-615): their state lives
   *        only in the open database, so a backup never holds them; empty for a restore
   */
  public record BackupSummary(Path sourceDir, Path targetDir, List<ResourceSummary> resources,
      List<ResourceSummary> derivedResources, long totalBytesCopied, List<String> notBackedUp) {

    public BackupSummary {
      resources = List.copyOf(resources);
      derivedResources = List.copyOf(derivedResources);
      notBackedUp = List.copyOf(notBackedUp);
    }

    /** A summary with no hidden derived resource that skipped nothing. */
    public BackupSummary(final Path sourceDir, final Path targetDir, final List<ResourceSummary> resources,
        final long totalBytesCopied) {
      this(sourceDir, targetDir, resources, List.of(), totalBytesCopied, List.of());
    }

    /** Number of visible resources copied; the hidden derived resources are counted separately. */
    public int resourcesCopied() {
      return resources.size();
    }

    /** Number of hidden {@code $derived} resources copied. */
    public int derivedResourcesCopied() {
      return derivedResources.size();
    }
  }

  /** Name of the directory below the database directory that contains the resources. */
  private static final Path RESOURCES_DIR = DatabaseConfiguration.DatabasePaths.DATA.getFile();

  /** The database settings below the database directory, without which it is not a database. */
  private static final Path SETTINGS_FILE = DatabaseConfiguration.DatabasePaths.CONFIG_BINARY.getFile();

  /** Name of the database lock file ({@code .lock}). */
  private static final String LOCK_FILE_NAME =
      DatabaseConfiguration.DatabasePaths.LOCK.getFile().getFileName().toString();

  /**
   * Name of a resource's transaction-intent-log directory ({@code log}) — holds only the transient
   * {@code .commit} marker of an in-flight commit, never backup-worthy data.
   */
  private static final String INTENT_LOG_DIR_NAME =
      ResourceConfiguration.ResourcePaths.TRANSACTION_INTENT_LOG.getPath().getFileName().toString();

  /**
   * Seconds a backup waits for a hidden derived resource's maintenance to become quiescent before it
   * refuses the backup. Matches the writer-lock acquisition timeout a visible resource fails fast on,
   * so both halves of a resource have the same "another writer is busy, retry later" behaviour.
   */
  static final int DERIVED_QUIESCENCE_SECONDS = 5;

  private static final String INDEX_CATALOGUE_SUFFIX = ".xml";

  /** Name of the index catalogue of one revision. */
  private static final Pattern INDEX_CATALOGUE = Pattern.compile("\\d{1,9}\\.xml");

  private BackupManager() {
    throw new AssertionError("May not be instantiated!");
  }

  /**
   * Creates a consistent online backup of the SirixDB database at {@code databaseDir} in
   * {@code targetDir}: exactly the resources that exist when it starts, each with its history up to
   * the revision current at that moment. Commits and creates continue while it copies; dropping one
   * of those resources, replacing it or removing the database fails with a "backup in progress" error
   * until this call ends.
   *
   * <p>
   * The target must either not exist or be an empty directory. Failure cleanup follows the
   * best-effort policy in {@code docs/BACKUP.md}.
   *
   * @param databaseDir the database directory to back up
   * @param targetDir the directory to copy the database into
   * @return a summary (resources copied, bytes, most recent revision per resource)
   * @throws SirixUsageException if {@code databaseDir} is not a SirixDB database, or the target
   *         exists and is not an empty directory, or the target lies inside the source
   * @throws SirixIOException if copying fails
   */
  public static BackupSummary backupDatabase(final Path databaseDir, final Path targetDir) {
    return backupDatabase(databaseDir, targetDir, BackupProgress.NONE);
  }

  /** {@link #backupDatabase(Path, Path)}, reporting its steps to {@code progress}. */
  static BackupSummary backupDatabase(final Path databaseDir, final Path targetDir, final BackupProgress progress) {
    requireNonNull(databaseDir);
    requireNonNull(targetDir);
    requireNonNull(progress);

    final Path source = databaseDir.toAbsolutePath().normalize();
    final Path target = targetDir.toAbsolutePath().normalize();

    requireSirixDatabase(source);
    requireEmptyOrAbsentTarget(target);
    if (target.startsWith(source)) {
      throw new SirixUsageException(
          "Backup target " + target + " must not lie inside the database directory " + source + ".");
    }

    // Resolve the type BEFORE creating the target, so a non-deserializable config fails cleanly.
    final DatabaseType databaseType = Databases.getDatabaseType(source);

    InterruptedFirstCommitRecovery.requireDatabaseToolCompatible(source);

    final boolean targetExisted = Files.exists(target);
    final List<ResourceSummary> resourceSummaries = new ArrayList<>();
    final List<ResourceSummary> derivedSummaries = new ArrayList<>();
    final List<String> notBackedUp = new ArrayList<>();
    long totalBytes = 0;
    boolean success = false;
    final boolean[] interrupted = {false};
    try {
      try {
        DurableFiles.createDirectories(target);
      } catch (final IOException e) {
        throw new SirixIOException("Could not create backup target directory " + target + ".", e);
      }

      // Open the database FIRST: opening may mint or re-key the persisted database id (and
      // rewrite dbsetting.obj), so reading the settings afterwards captures the final state.
      try (final BackupSnapshot snapshot =
          BackupSnapshot.start(openDatabase(source, databaseType), progress, interrupted)) {
        try {
          // Read after the start, whose resources all have their ids by now.
          final DatabaseConfiguration settings = settingsOfCopy(source, target);
          // Database-level files except the settings, which complete the target at the end.
          totalBytes += copyTree(source, target, rel -> rel.getName(0).toString().equals(RESOURCES_DIR.toString()),
              rel -> rel.equals(SETTINGS_FILE) || isTransientDatabaseFile(rel));

          final Path targetResources = target.resolve(RESOURCES_DIR);
          try {
            DurableFiles.createDirectories(targetResources);
          } catch (final IOException e) {
            throw new SirixIOException("Could not create " + targetResources + ".", e);
          }

          for (final BackupSnapshot.PinnedResource resource : snapshot.resources()) {
            final BackupSnapshot.Pinned pinned = resource.source();
            progress.copying(pinned.name());
            final long bytes = copyPinned(pinned, targetResources);
            resourceSummaries.add(new ResourceSummary(pinned.name(), pinned.revision(), bytes));
            totalBytes += bytes;
            final BackupSnapshot.Pinned derived = resource.derived();
            if (derived != null) {
              copyPinned(derived, targetResources);
              final ResourceSummary derivedSummary =
                  verifyDerivedResource(targetResources.resolve(derived.name()), settings, pinned.revision());
              derivedSummaries.add(derivedSummary);
              totalBytes += derivedSummary.bytesCopied();
            }
          }
          notBackedUp.addAll(snapshot.notBackedUp());
          // Each resource copy synced its own entries; their names in resources/ need this barrier.
          DurableFiles.syncDirectory(targetResources);
          progress.completing();
          totalBytes += publishSettings(settings, target);
        } finally {
          interrupted[0] |= Thread.interrupted();
        }
      }

      success = true;
      return new BackupSummary(source, target, resourceSummaries, derivedSummaries, totalBytes, notBackedUp);
    } finally {
      finishBackup(target, targetExisted, success, interrupted[0]);
    }
  }

  private static void finishBackup(final Path target, final boolean targetExisted, final boolean success,
      final boolean deferredInterruption) {
    final boolean interrupted = Thread.interrupted() || deferredInterruption;
    try {
      if (!success) {
        cleanupTarget(target, targetExisted);
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** The settings of the backed-up database for its copy in {@code target}. */
  private static DatabaseConfiguration settingsOfCopy(final Path source, final Path target) {
    final DatabaseConfiguration settings = DatabaseConfiguration.deserialize(source);
    return new DatabaseConfiguration(target).setMaximumResourceID(settings.getMaxResourceID())
                                            .setDatabaseId(settings.getDatabaseId())
                                            .setDatabaseType(settings.getDatabaseType())
                                            .setMaxSegmentAllocationSize(settings.getMaxSegmentAllocationSize());
  }

  /**
   * Writes {@code settings}, with an id counter above every copied resource, into {@code target}.
   * They are the last file of a backup (TXN-614): until they appear, in one step, the target is not a
   * database.
   */
  private static long publishSettings(final DatabaseConfiguration settings, final Path target) {
    long nextId = settings.getMaxResourceID();
    try (final DirectoryStream<Path> resources = Files.newDirectoryStream(target.resolve(RESOURCES_DIR))) {
      for (final Path resource : resources) {
        if (Files.isDirectory(resource)) {
          final long id = ResourceConfiguration.deserializeForTool(resource, settings).getID();
          nextId = Math.max(nextId, Math.addExact(id, 1L));
        }
      }
      DatabaseConfiguration.serialize(settings.setMaximumResourceID(nextId));
      return Files.size(target.resolve(SETTINGS_FILE));
    } catch (final IOException failure) {
      throw new SirixIOException("Could not reserve copied resource IDs in " + target + ".", failure);
    }
  }

  /**
   * Copies one pinned resource directory at its pinned revision. Writers of the resource may be
   * active; what they add is left out.
   *
   * @return the number of bytes copied
   */
  private static long copyPinned(final BackupSnapshot.Pinned pinned, final Path targetResources) {
    final Path target = targetResources.resolve(pinned.name());
    try {
      final long pinnedBytes = pinned.files().copyTo(target);
      final long bytes = pinnedBytes + copyTree(pinned.path(), target,
          rel -> rel.startsWith(ProjectionSortedRunSpill.RESOURCE_SPILL_DIRECTORY), rel -> isTransientResourceFile(rel)
              || PinnedRevisionFiles.covers(rel) || isOfLaterRevision(rel, pinned.revision()));
      pinned.files().requireStillPresent();
      return bytes;
    } catch (final IOException e) {
      throw new SirixIOException("Copy of resource " + pinned.name() + " at revision " + pinned.revision() + " failed.",
          e);
    }
  }

  /**
   * Whether {@code relativePath}, relative to a resource directory, is an index catalogue or an
   * update-diff sidecar of a revision after {@code head}.
   */
  private static boolean isOfLaterRevision(final Path relativePath, final int head) {
    final Path directory = relativePath.getName(0);
    final String fileName = relativePath.getFileName().toString();
    if (directory.equals(ResourceConfiguration.ResourcePaths.UPDATE_OPERATIONS.getPath())) {
      return JsonDiffSidecar.isAbove(fileName, head);
    }
    if (!directory.equals(ResourceConfiguration.ResourcePaths.INDEXES.getPath())
        || !INDEX_CATALOGUE.matcher(fileName).matches()) {
      return false;
    }
    return Integer.parseInt(fileName, 0, fileName.length() - INDEX_CATALOGUE_SUFFIX.length(), 10) > head;
  }

  /**
   * Restores the backup at {@code backupDir} to {@code targetDir} and verifies the result by opening
   * every restored resource read-only.
   *
   * <p>
   * Before verification, each restored resource receives a fresh incarnation id under FMT-209,
   * including copied hidden derived resources; copied history and last-revert metadata are retained.
   *
   * <p>
   * The target must either not exist or be an empty directory. Failure cleanup follows the
   * best-effort policy in {@code docs/BACKUP.md}.
   *
   * <p>
   * Note: the verification pass opens the restored database; if the database it was copied from is
   * open in the same JVM, the restored copy is transparently re-keyed to a fresh database id (its
   * {@code dbsetting.obj} is rewritten) so both can run side by side.
   *
   * @param backupDir the backup directory (as produced by {@link #backupDatabase(Path, Path)}, or any
   *        cold copy of a database directory)
   * @param targetDir the directory to restore the database into
   * @return a summary (resources restored, bytes, most recent revision per resource)
   * @throws SirixUsageException if {@code backupDir} is not a valid database/backup directory, or the
   *         target exists and is not an empty directory, or the target lies inside the backup
   * @throws SirixIOException if copying, incarnation-id publication or verification fails
   */
  public static BackupSummary restoreDatabase(final Path backupDir, final Path targetDir) {
    return restoreDatabase(backupDir, targetDir, BackupProgress.NONE);
  }

  /** {@link #restoreDatabase(Path, Path)}, reporting its steps to {@code progress}. */
  static BackupSummary restoreDatabase(final Path backupDir, final Path targetDir, final BackupProgress progress) {
    requireNonNull(backupDir);
    requireNonNull(targetDir);
    requireNonNull(progress);

    final Path source = backupDir.toAbsolutePath().normalize();
    final Path target = targetDir.toAbsolutePath().normalize();

    // A backup IS a database directory — validate the same structure.
    requireSirixDatabase(source);
    requireEmptyOrAbsentTarget(target);
    if (target.startsWith(source)) {
      throw new SirixUsageException(
          "Restore target " + target + " must not lie inside the backup directory " + source + ".");
    }

    final DatabaseType databaseType = Databases.getDatabaseType(source);

    try {
      InterruptedFirstCommitRecovery.requireDatabaseToolCompatible(source);
    } catch (final RuntimeException failure) {
      throw new SirixIOException("Verification of backup resource features failed: " + failure.getMessage(), failure);
    }

    final boolean targetExisted = Files.exists(target);
    boolean success = false;
    try {
      try {
        DurableFiles.createDirectories(target);
      } catch (final IOException e) {
        throw new SirixIOException("Could not create restore target directory " + target + ".", e);
      }

      // A backup is cold — no locking needed; copy everything (minus transients, defensively). A cold
      // copy of a database may hold the leftovers of IN_MEMORY resources: a restore never creates
      // those (TXN-615 clause 10).
      long totalBytes =
          copyTree(source, target, rel -> isInMemoryResourceDirectory(source, rel), rel -> rel.equals(SETTINGS_FILE)
              || isTransientDatabaseFile(rel) || isTransientResourceFile(relativeToResource(rel)));

      // FMT-209 / TXN-613/614: every restored resource is a new incarnation. Draw its id before the
      // verification pass below first exposes it; copied history and derived state stay as copied.
      drawRestoredIncarnationIds(target);

      // TXN-614: the settings make the target a database, so they enter it last.
      progress.completing();
      totalBytes += copyTree(source, target, rel -> !rel.equals(SETTINGS_FILE), rel -> false);

      // Verify derived stores without installing their owners first: opening a source session
      // could rebuild a damaged sibling and hide the corruption this pass must report.
      final VerifiedResources verified = verifyRestoredDatabase(target, databaseType);

      success = true;
      return new BackupSummary(source, target, verified.resources(), verified.derived(), totalBytes, List.of());
    } finally {
      if (!success) {
        cleanupTarget(target, targetExisted);
      }
    }
  }

  /**
   * Publishes a fresh incarnation id (FMT-209) for every restored resource directory, hidden
   * {@code $derived} resources included. Publication guarantees belong to
   * {@link ResourceConfiguration#publishFreshIncarnationId(Path)}.
   */
  private static void drawRestoredIncarnationIds(final Path target) {
    final Path resources = target.resolve(RESOURCES_DIR);
    if (!Files.isDirectory(resources)) {
      return;
    }
    try (final DirectoryStream<Path> entries = Files.newDirectoryStream(resources)) {
      for (final Path resource : entries) {
        // A settings file already proves this entry is a resource directory; avoid a second stat.
        if (Files.exists(resource.resolve(ResourceConfiguration.ResourcePaths.CONFIG_BINARY.getPath()))) {
          ResourceConfiguration.publishFreshIncarnationId(resource);
          // FMT-218: the copied update-diff sidecars name the incarnation this restore just ended,
          // so every read would refuse them for the life of the restored resource. Drop the cache
          // with the id instead of leaving files behind that can never be served.
          JsonDiffSidecar.removeAbove(resource, 0);
        }
      }
    } catch (final IOException e) {
      throw new SirixIOException("Could not list the restored resources of " + target + ".", e);
    }
  }

  /**
   * Verifies hidden derived stores through isolated tool readers, then opens read-only transactions
   * on the visible resources.
   *
   * <p>
   * The hidden derived resources are verified <em>first</em> and reported separately (TXN-613).
   * Opening a source resource installs its derived maintainer, which deletes and rebuilds a derived
   * store it cannot read — so verifying the sources first would repair the very damage this pass
   * exists to report.
   */
  private static VerifiedResources verifyRestoredDatabase(final Path target, final DatabaseType databaseType) {
    final List<ResourceSummary> resourceSummaries = new ArrayList<>();
    final List<ResourceSummary> derivedSummaries = new ArrayList<>();
    try {
      InterruptedFirstCommitRecovery.requireDatabaseToolCompatible(target);
    } catch (final RuntimeException failure) {
      throw new SirixIOException("Verification of restored resource features failed — "
          + "the restore has been rolled back: " + failure.getMessage(), failure);
    }
    try (final Database<?> database = openDatabase(target, databaseType)) {
      final DatabaseConfiguration settings = DatabaseConfiguration.deserializeForTool(target);
      final List<Path> resourcePaths = database.listResources();
      for (final Path resourcePath : resourcePaths) {
        if (!Files.isDirectory(resourcePath)) {
          continue; // stray non-directory entry below resources/ — not a resource
        }
        final Path derivedPath =
            resourcePath.resolveSibling(resourcePath.getFileName() + DerivedIndexMaintainer.SUFFIX);
        if (Files.isDirectory(derivedPath)) {
          final int sourceHead =
              InterruptedFirstCommitRecovery.probeUberPage(ResourceConfiguration.deserialize(resourcePath))
                                            .getRevisionNumber();
          derivedSummaries.add(verifyDerivedResource(derivedPath, settings, sourceHead));
        }
      }
      for (final Path resourcePath : resourcePaths) {
        if (!Files.isDirectory(resourcePath)) {
          continue;
        }
        resourceSummaries.add(verifyRestoredResource(database, resourcePath));
      }
    }
    return new VerifiedResources(resourceSummaries, derivedSummaries);
  }

  /** What a restore's verification pass found: the visible resources and the hidden derived ones. */
  private record VerifiedResources(List<ResourceSummary> resources, List<ResourceSummary> derived) {
  }

  /**
   * Verifies one restored hidden derived resource and reports what it holds.
   *
   * <p>
   * No source session may be opened here: it could rebuild the sibling before its directory,
   * committed root and durable frontier/mappings have been checked. The isolated tool reader also
   * prevents a previous copy at this path from supplying cached revision metadata.
   */
  private static ResourceSummary verifyDerivedResource(final Path derivedPath, final DatabaseConfiguration settings,
      final int sourceHead) {
    final String derivedName = derivedPath.getFileName().toString();
    try {
      if (ResourceConfiguration.ResourcePaths.compareStructure(derivedPath) != 0) {
        throw new SirixIOException("Incomplete derived resource: " + derivedName);
      }
      // A verification open observes only this path's on-disk bytes and leaves no process-wide state
      // behind.
      final ResourceConfiguration config = ResourceConfiguration.deserializeForTool(derivedPath, settings);
      final InterruptedFirstCommitRecovery.ReaderAndUberPage opened =
          InterruptedFirstCommitRecovery.openReaderForTool(config);
      try (final Reader disk = opened.reader();
          final BufferManagerImpl buffers = BufferManagerImpl.forVerification();
          final StorageEngineReader reader =
              NodeStorageEngineReader.forTool(config, opened.uberPage(), disk, buffers)) {
        final int mostRecentRevision = opened.uberPage().getRevisionNumber();
        if (reader.getActualRevisionRootPage().getRevision() != mostRecentRevision) {
          throw new SirixIOException("Derived resource " + derivedName + " holds an unexpected revision.");
        }
        DerivedIndexMaintainer.validateBackupSnapshot(reader, sourceHead);
        return new ResourceSummary(derivedName, mostRecentRevision, directorySize(derivedPath));
      }
    } catch (final RuntimeException e) {
      throw new SirixIOException("Verification of derived resource '" + derivedName + "' failed: " + e.getMessage(), e);
    }
  }

  /** Opens one restored resource read-only and reports what it holds. */
  private static ResourceSummary verifyRestoredResource(final Database<?> database, final Path resourcePath) {
    final String resourceName = resourcePath.getFileName().toString();
    try (final ResourceSession<?, ?> session = database.beginResourceSession(resourceName)) {
      final int mostRecentRevision = session.getMostRecentRevisionNumber();
      try (final NodeReadOnlyTrx rtx = session.beginNodeReadOnlyTrx()) {
        if (rtx.getRevisionNumber() != mostRecentRevision) {
          throw new SirixIOException("Restored resource " + resourceName + " opened at revision "
              + rtx.getRevisionNumber() + " instead of the most recent revision " + mostRecentRevision + ".");
        }
      }
      return new ResourceSummary(resourceName, mostRecentRevision, directorySize(resourcePath));
    } catch (final RuntimeException e) {
      throw new SirixIOException("Verification of restored resource '" + resourceName + "' failed — "
          + "the restore has been rolled back: " + e.getMessage(), e);
    }
  }

  private static Database<?> openDatabase(final Path databaseDir, final DatabaseType databaseType) {
    return switch (databaseType) {
      case JSON -> Databases.openJsonDatabase(databaseDir);
      case XML -> Databases.openXmlDatabase(databaseDir);
    };
  }

  private static void requireSirixDatabase(final Path databaseDir) {
    if (!Files.isDirectory(databaseDir) || DatabaseConfiguration.DatabasePaths.compareStructure(databaseDir) != 0) {
      throw new SirixUsageException(databaseDir + " is not a SirixDB database directory.");
    }
  }

  private static void requireEmptyOrAbsentTarget(final Path target) {
    if (Files.exists(target) && !SirixFiles.isDirectoryEmpty(target)) {
      throw new SirixUsageException("Target " + target + " already exists and is not an empty directory.");
    }
  }

  /**
   * Attempts to remove a partially written target and recreate the bare directory if it pre-existed.
   */
  private static void cleanupTarget(final Path target, final boolean targetExisted) {
    try {
      SirixFiles.recursiveRemove(target);
      if (targetExisted) {
        Files.createDirectories(target);
      }
    } catch (final RuntimeException | IOException ignored) {
      // Best effort — the original failure is what propagates.
    }
  }

  /** Whether {@code relativePath} is a resource directory that belongs to an IN_MEMORY resource. */
  private static boolean isInMemoryResourceDirectory(final Path databaseDir, final Path relativePath) {
    return relativePath.getNameCount() == 2 && relativePath.getName(0).toString().equals(RESOURCES_DIR.toString())
        && InMemoryResources.isInMemoryOwned(databaseDir.resolve(relativePath));
  }

  /** Database-level runtime files excluded from the backup. */
  private static boolean isTransientDatabaseFile(final Path relativePath) {
    final String fileName = relativePath.getFileName().toString();
    return (relativePath.getNameCount() == 1 && fileName.equals(LOCK_FILE_NAME)) || fileName.contains(".tmp");
  }

  /**
   * Transient resource-level entries ({@code relativePath} relative to the resource directory):
   * everything inside the transaction-intent-log directory (the {@code .commit} marker), the spill
   * file of an open writer, and atomic-write temporaries (diff-file {@code *.tmp*} spills).
   */
  private static boolean isTransientResourceFile(final @Nullable Path relativePath) {
    if (relativePath == null) {
      return false;
    }
    final String fileName = relativePath.getFileName().toString();
    return relativePath.getName(0).toString().equals(INTENT_LOG_DIR_NAME)
        || fileName.equals(PinnedRevisionFiles.SPILL_FILENAME) || fileName.contains(".tmp");
  }

  /**
   * Maps a path relative to the DATABASE directory to one relative to its resource directory
   * ({@code resources/<name>/rest…} → {@code rest…}), or {@code null} if it is not inside a resource.
   */
  private static @Nullable Path relativeToResource(final Path databaseRelativePath) {
    if (databaseRelativePath.getNameCount() <= 2
        || !databaseRelativePath.getName(0).toString().equals(RESOURCES_DIR.toString())) {
      return null;
    }
    return databaseRelativePath.subpath(2, databaseRelativePath.getNameCount());
  }

  /**
   * Recursively copies {@code sourceRoot} into {@code targetRoot}, preserving the directory structure
   * (including empty directories). {@code skipSubtree} prunes whole subtrees, {@code skipFile} skips
   * individual regular files; both receive paths relative to {@code sourceRoot}. Copies never replace
   * existing files ({@code REPLACE_EXISTING} is deliberately off — the target is validated empty).
   *
   * @return total bytes copied
   */
  private static long copyTree(final Path sourceRoot, final Path targetRoot, final Predicate<Path> skipSubtree,
      final Predicate<Path> skipFile) {
    try {
      return copyDirectory(sourceRoot, targetRoot, sourceRoot, skipSubtree, skipFile);
    } catch (final IOException | DirectoryIteratorException e) {
      throw new SirixIOException("Copy from " + sourceRoot + " to " + targetRoot + " failed.", e);
    }
  }

  /**
   * One directory of {@link #copyTree}. An entry is judged by its name before it is read, so a
   * running writer may remove a file that is not copied at any time.
   */
  private static long copyDirectory(final Path sourceRoot, final Path targetRoot, final Path directory,
      final Predicate<Path> skipSubtree, final Predicate<Path> skipFile) throws IOException {
    final Path targetDirectory = targetRoot.resolve(sourceRoot.relativize(directory));
    Files.createDirectories(targetDirectory); // the root's name is made durable by the caller
    long bytesCopied = 0L;
    try (final DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
      for (final Path entry : entries) {
        final Path relativePath = sourceRoot.relativize(entry);
        if (skipSubtree.test(relativePath)) {
          continue;
        }
        if (Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
          bytesCopied += copyDirectory(sourceRoot, targetRoot, entry, skipSubtree, skipFile);
        } else if (!skipFile.test(relativePath)) {
          final Path copy = targetRoot.resolve(relativePath);
          Files.copy(entry, copy, StandardCopyOption.COPY_ATTRIBUTES);
          // A backup or restore is durable when it returns (TXN-616): contents here, names below.
          DurableFiles.forceFile(copy);
          bytesCopied += Files.size(copy);
        }
      }
    }
    // Every entry of this directory's copy exists now, including its subdirectories.
    DurableFiles.syncDirectory(targetDirectory);
    return bytesCopied;
  }

  /** Size in bytes of all regular files below {@code dir}. */
  private static long directorySize(final Path dir) {
    final long[] size = {0L};
    try {
      Files.walkFileTree(dir, new SimpleFileVisitor<>() {
        @Override
        public FileVisitResult visitFile(final Path file, final BasicFileAttributes attrs) {
          size[0] += attrs.size();
          return FileVisitResult.CONTINUE;
        }
      });
    } catch (final IOException e) {
      throw new SirixIOException("Could not determine size of " + dir + ".", e);
    }
    return size[0];
  }
}
