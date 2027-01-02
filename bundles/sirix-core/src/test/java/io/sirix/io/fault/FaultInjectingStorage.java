/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import io.sirix.access.ResourceConfiguration;
import io.sirix.io.IOStorage;
import io.sirix.io.Reader;
import io.sirix.io.RevisionIndexHolder;
import io.sirix.io.StorageProvider;
import io.sirix.io.StorageProviders;
import io.sirix.io.StorageType;
import io.sirix.io.Writer;
import io.sirix.io.bytepipe.ByteHandler;

import org.jspecify.annotations.Nullable;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicBoolean;
import io.sirix.io.fault.FaultInjectingWriter.SimulatedCrashException;

/**
 * Test-only {@link IOStorage} that wraps the REAL built-in {@code FILE_CHANNEL} storage and hands
 * out {@link FaultInjectingWriter}s, so a live commit of a real resource session can be made to
 * fail at a chosen {@link FaultInjectingWriter.Point}.
 *
 * <p>
 * Installation mirrors {@code PowerLossRecordingStorage}: {@link #install(Path)} registers a
 * {@link StorageProvider} named {@code FILE_CHANNEL} in the {@link StorageProviders} registry,
 * which {@code StorageType.getStorage} consults BEFORE the built-in types. Resources under the
 * registered root get an injecting storage; every other path gets the untouched built-in storage,
 * so unrelated opens in the same JVM are unaffected. {@link #uninstall()} removes the provider
 * again.
 *
 * <p>
 * Readers are never wrapped — the durability contracts under test turn on write ordering only. Each
 * {@link IOStorage#createWriter()} hands back a freshly wrapped writer and publishes it as
 * {@link #lastWriter()}, which is how a test arms an injection point for the writer a transaction
 * has already taken: arm after {@code beginNodeTrx()} and the very next commit runs into it.
 *
 * <p>
 * Not thread-safe across concurrently opened write transactions: {@link #lastWriter()} is a single
 * slot, so a test that arms it must own the only writer being created.
 */
public final class FaultInjectingStorage implements IOStorage {

  /**
   * Runs the calls that sync a resource's files: the publication of a commit and a truncation. An
   * observer can record their order, hold one back, or throw in place of it.
   */
  @FunctionalInterface
  public interface SyncObserver {
    /**
     * @param resource the directory of the resource whose files are synced
     * @param sync the call that syncs them; the observer runs it on the calling thread
     */
    void aroundSync(Path resource, Runnable sync);
  }

  private final IOStorage delegate;
  private final Path resource;
  private final String resourceName;

  private FaultInjectingStorage(final IOStorage delegate, final Path resource) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
    this.resource = Objects.requireNonNull(resource, "resource");
    this.resourceName = resource.getFileName().toString();
  }

  @Override
  public Reader createReader() {
    return delegate.createReader();
  }

  @Override
  public Writer createWriter() {
    if (FAIL_NEXT_WRITER.compareAndSet(true, false)) {
      throw new SimulatedCrashException("successor writer creation");
    }
    final FaultInjectingWriter writer = new FaultInjectingWriter(delegate.createWriter(), this::sync);
    final PlannedFault planned = PLANNED.get();
    if (planned != null && planned.resourceName.equals(resourceName) && PLANNED.compareAndSet(planned, null)) {
      writer.injectAt(planned.point, planned.afterNCalls);
      FAIL_NEXT_WRITER.set(planned.successorFails);
    }
    LAST_WRITER.set(writer);
    final Fault fault = FAULT_OF_NEXT_WRITER.get();
    if (fault != null && fault.resourceName.equals(resourceName)
        && FAULT_OF_NEXT_WRITER.compareAndSet(fault, fault.afterOneWriter()) && fault.writersBefore == 0) {
      writer.injectAt(fault.point, fault.afterNCalls);
      if (fault.followUp != null) {
        writer.thenAt(fault.followUp);
      }
      FAULTY_WRITER.set(writer);
    }
    return writer;
  }

  private void sync(final Runnable sync) {
    final SyncObserver observer = SYNC_OBSERVER.get();
    if (observer == null) {
      sync.run();
    } else {
      observer.aroundSync(resource, sync);
    }
  }

  @Override
  public void close() {
    delegate.close();
    final String armed = FAIL_STORAGE_CLOSE_OF.get();
    if (resourceName.equals(armed) && FAIL_STORAGE_CLOSE_OF.compareAndSet(armed, null)) {
      throw new SimulatedCrashException("close of the storage of " + resourceName);
    }
  }

  @Override
  public boolean exists() {
    return delegate.exists();
  }

  @Override
  public ByteHandler getByteHandler() {
    return delegate.getByteHandler();
  }

  @Override
  public boolean mayRefuseToShortenFiles() {
    return delegate.mayRefuseToShortenFiles();
  }

  @Override
  public RevisionIndexHolder getRevisionIndexHolder() {
    return delegate.getRevisionIndexHolder();
  }

  // ---- provider installation ----

  private static final String PROVIDER_NAME = "FILE_CHANNEL";

  private static final AtomicBoolean FAIL_NEXT_WRITER = new AtomicBoolean();

  /** The fault for one of the next writers of one resource. */
  private record Fault(String resourceName, FaultInjectingWriter.Point point, int afterNCalls,
      FaultInjectingWriter.@Nullable Point followUp, int writersBefore) {

    /** What is left to arm once the resource got one more writer. */
    private @Nullable Fault afterOneWriter() {
      return writersBefore == 0
          ? null
          : new Fault(resourceName, point, afterNCalls, followUp, writersBefore - 1);
    }
  }

  private static final AtomicReference<Fault> FAULT_OF_NEXT_WRITER = new AtomicReference<>();

  private static final AtomicReference<FaultInjectingWriter> FAULTY_WRITER = new AtomicReference<>();

  /**
   * Arms the next writer of a resource that somebody else begins, such as a query function. Writers
   * of other resources are left alone.
   *
   * @param resourceName the resource
   * @param point the operation that fails
   * @param afterNCalls which call of it fails, from 1
   */
  public static void failInNextWriterOf(final String resourceName, final FaultInjectingWriter.Point point,
      final int afterNCalls) {
    FAULTY_WRITER.set(null);
    FAULT_OF_NEXT_WRITER.set(new Fault(resourceName, point, afterNCalls, null, 0));
  }

  /**
   * The same for the first call of {@code point}, and then the first call of {@code followUp} fails.
   */
  public static void failInNextWriterOf(final String resourceName, final FaultInjectingWriter.Point point,
      final FaultInjectingWriter.Point followUp) {
    FAULTY_WRITER.set(null);
    FAULT_OF_NEXT_WRITER.set(new Fault(resourceName, point, 1, followUp, 0));
  }

  /**
   * Arms the close of the next write transaction of a resource, after its only commit. A commit
   * closes the writer it used and goes on with a new one, so the close of the transaction meets the
   * second writer.
   *
   * @param resourceName the resource
   * @param point {@code BEFORE_CLOSE} or {@code AFTER_CLOSE}
   */
  public static void failInCloseAfterCommitOf(final String resourceName, final FaultInjectingWriter.Point point) {
    failInCloseAfterCommitOf(resourceName, point, 1);
  }

  /**
   * The same when more writers come before the one that the close meets.
   *
   * @param writersBefore one for a commit, one more for a revert before it, and two for each earlier
   *        write transaction, for example that of a staged document in a resource of the same name
   */
  public static void failInCloseAfterCommitOf(final String resourceName, final FaultInjectingWriter.Point point,
      final int writersBefore) {
    FAULTY_WRITER.set(null);
    FAULT_OF_NEXT_WRITER.set(new Fault(resourceName, point, 1, null, writersBefore));
  }

  /**
   * @return whether the fault of {@link #failInNextWriterOf} or {@link #failInCloseAfterCommitOf}
   *         happened
   * @throws IllegalStateException if the resource had no new writer since
   */
  public static boolean hasFailedInWriter() {
    final FaultInjectingWriter writer = FAULTY_WRITER.get();
    if (writer == null) {
      throw new IllegalStateException("The resource had no new writer");
    }
    return !writer.isArmed();
  }

  private static final AtomicReference<String> FAIL_STORAGE_CLOSE_OF = new AtomicReference<>();

  /** The next close of the storage of a resource, which its last session does, fails once. */
  public static void failNextStorageCloseOf(final String resourceName) {
    FAIL_STORAGE_CLOSE_OF.set(resourceName);
  }

  public static boolean isStorageCloseFailureArmed() {
    return FAIL_STORAGE_CLOSE_OF.get() != null;
  }

  public static void failNextWriterCreation() {
    FAIL_NEXT_WRITER.set(true);
  }

  public static boolean isWriterCreationFailureArmed() {
    return FAIL_NEXT_WRITER.get();
  }

  private record PlannedFault(String resourceName, FaultInjectingWriter.Point point, int afterNCalls,
      boolean successorFails) {
  }

  private static final AtomicReference<PlannedFault> PLANNED = new AtomicReference<>();

  /**
   * Arms the next writer that the resource gets, for code that opens and closes its own write
   * transaction, so that {@link #lastWriter()} comes too late.
   *
   * @param resourceName the resource; other resources under the root are left alone
   * @param point where the writer fails
   * @param afterNCalls see {@link FaultInjectingWriter#injectAt}
   */
  public static void injectAtNextWriterOf(final String resourceName, final FaultInjectingWriter.Point point,
      final int afterNCalls) {
    PLANNED.set(new PlannedFault(resourceName, point, afterNCalls, false));
  }

  /**
   * As {@link #injectAtNextWriterOf}, and the writer after that one cannot be created: a rollback of
   * the failed transaction fails as well.
   */
  public static void injectAtNextWriterAndItsSuccessorOf(final String resourceName,
      final FaultInjectingWriter.Point point, final int afterNCalls) {
    PLANNED.set(new PlannedFault(resourceName, point, afterNCalls, true));
  }

  private static final AtomicReference<SyncObserver> SYNC_OBSERVER = new AtomicReference<>();

  /**
   * Hands every later sync of an injecting storage to {@code observer} until {@link #uninstall()}.
   */
  public static void observeSyncs(final SyncObserver observer) {
    SYNC_OBSERVER.set(Objects.requireNonNull(observer, "observer"));
  }

  private static final AtomicReference<Path> INJECTING_ROOT = new AtomicReference<>();

  /** The provider instance currently registered, for exact removal on uninstall. */
  private static final AtomicReference<StorageProvider> INSTALLED = new AtomicReference<>();

  private static final AtomicReference<FaultInjectingWriter> LAST_WRITER = new AtomicReference<>();

  /**
   * Registers the injecting provider; resources whose {@code resourcePath} lives under
   * {@code injectingRoot} get injecting storages, everything else gets the untouched built-in
   * FILE_CHANNEL storage.
   *
   * @param injectingRoot the directory whose resources get injecting storages
   * @throws IllegalStateException if a FILE_CHANNEL provider is already registered
   */
  public static void install(final Path injectingRoot) {
    INJECTING_ROOT.set(resolveReal(injectingRoot));
    LAST_WRITER.set(null);

    final StorageProvider provider = new StorageProvider() {
      @Override
      public String getName() {
        return PROVIDER_NAME;
      }

      @Override
      public boolean isAvailable() {
        return true;
      }

      @Override
      public IOStorage createStorage(final ResourceConfiguration resourceConfig) {
        final Path root = INJECTING_ROOT.get();
        final IOStorage builtIn = StorageType.FILE_CHANNEL.getInstance(resourceConfig);
        if (root != null && resolveReal(resourceConfig.resourcePath).startsWith(root)) {
          return new FaultInjectingStorage(builtIn, resourceConfig.resourcePath);
        }
        return builtIn;
      }
    };

    final Map<String, StorageProvider> providers = providersMap();
    final StorageProvider previous = providers.putIfAbsent(PROVIDER_NAME, provider);
    if (previous != null) {
      throw new IllegalStateException(
          "A FILE_CHANNEL storage provider is already registered: " + previous + " — refusing to shadow it");
    }
    INSTALLED.set(provider);
  }

  /** Removes the provider again; idempotent. */
  public static void uninstall() {
    final StorageProvider installed = INSTALLED.getAndSet(null);
    if (installed != null) {
      providersMap().remove(PROVIDER_NAME, installed);
    }
    FAIL_NEXT_WRITER.set(false);
    FAIL_STORAGE_CLOSE_OF.set(null);
    FAULT_OF_NEXT_WRITER.set(null);
    FAULTY_WRITER.set(null);
    PLANNED.set(null);
    SYNC_OBSERVER.set(null);
    INJECTING_ROOT.set(null);
    LAST_WRITER.set(null);
  }

  /**
   * The most recently created injecting writer.
   *
   * @return that writer
   * @throws IllegalStateException if no writer has been created since {@link #install(Path)}
   */
  public static FaultInjectingWriter lastWriter() {
    final FaultInjectingWriter writer = LAST_WRITER.get();
    if (writer == null) {
      throw new IllegalStateException("No injecting writer has been created yet");
    }
    return writer;
  }

  /**
   * The path with every symbolic link in it resolved, so that a root and a resource path can be
   * compared as prefixes. {@link Path#normalize()} alone cannot do this: it is purely lexical, and
   * macOS hands out temporary directories under {@code /var}, which is a symlink to
   * {@code /private/var}. {@link io.sirix.access.Databases} stores the resolved form, so a root left
   * unresolved never prefixes it and every resource would silently get a non-injecting storage.
   *
   * <p>
   * The path need not exist yet: this resolves the nearest existing ancestor and re-appends the
   * remainder, the same way {@code MutationGate} keys a database path.
   *
   * @param path the path to resolve
   * @return the resolved absolute path, or its lexically normalized form if resolution fails
   */
  private static Path resolveReal(final Path path) {
    Path ancestor = Objects.requireNonNull(path, "path").toAbsolutePath();
    Path remaining = ancestor.getFileSystem().getPath("");
    try {
      while (true) {
        try {
          return ancestor.toRealPath().resolve(remaining).normalize();
        } catch (final NoSuchFileException missing) {
          final Path parent = ancestor.getParent();
          if (parent == null) {
            throw missing;
          }
          remaining = ancestor.getFileName().resolve(remaining);
          ancestor = parent;
        }
      }
    } catch (final IOException failure) {
      return path.toAbsolutePath().normalize();
    }
  }

  @SuppressWarnings("unchecked")
  private static Map<String, StorageProvider> providersMap() {
    try {
      final Field field = StorageProviders.class.getDeclaredField("PROVIDERS");
      field.setAccessible(true);
      return (Map<String, StorageProvider>) field.get(null);
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException("Cannot access StorageProviders.PROVIDERS registry", e);
    }
  }
}
