/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.access.ResourceConfiguration;
import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.exception.SirixIOException;
import io.sirix.page.StoreFeatures;
import io.sirix.page.UberPage;
import io.sirix.utils.CommitTimestamps;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.Serial;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;

/**
 * The fence of one persistent resource after a durability barrier failed ({@code spec: TXN-705}).
 *
 * <p>
 * A failed {@code fsync} must not be issued again as if it had not failed: the kernel may have
 * dropped the dirty pages it could not write and marked them clean, so a second force can succeed
 * without the bytes being on the device. A storage therefore hands its writers only channels that
 * this class {@linkplain #guard guards}: a guarded channel remembers the first failed barrier in
 * the fence and refuses every later one, by the failed writer, by its close, by the next writer and
 * by the shutdown of a shared channel pool alike. A call site cannot forget the fence, because the
 * channel it forces is the guard.
 *
 * <p>
 * It also carries the engine's side of the same fence: the candidate revision whose commit outcome
 * became unknown, which makes the resource refuse every write until the fence ends.
 *
 * <p>
 * A fence is process-local, as the unknown outcome is: it is keyed by the directory that holds the
 * resource's data and revisions files and shared by every writer, session and database handle of
 * that resource. It ends with {@link #discardUnder}, which the database calls when its open
 * instance ends or the resource is removed, or with the process. The fence is consulted once per
 * force, per write through a write-through channel, per commit and per writer admission; a buffered
 * write or a read through a guarded channel pays one predictable branch and allocates nothing.
 */
public final class DurabilityFence {

  /** The refusal of a durability barrier after an earlier one failed; its cause is that failure. */
  public static final class BarrierRefusedException extends IOException {
    @Serial
    private static final long serialVersionUID = 1L;

    private BarrierRefusedException(final Throwable firstFailure) {
      super("A durability barrier of this resource failed before; it is not issued again. "
          + "Close the database and reopen it to write again.", firstFailure);
    }
  }

  private static final ConcurrentHashMap<Path, DurabilityFence> REGISTRY = new ConcurrentHashMap<>();

  /**
   * How many fences keep a published root; an opening skips the look-up while it is zero. It is never
   * zero while a registered fence keeps one: it is raised before the root can be read and lowered
   * after the fence has left the registry, and {@link #moveUnder} and {@link #discardUnder} exclude
   * each other, so that a fence which was counted out is not registered again. The size of the map
   * would not do: it adds up several counters without a snapshot, so a fence that comes or goes
   * elsewhere could hide this one, and every healthy writer registers a fence.
   */
  private static final AtomicInteger KEPT_ROOTS = new AtomicInteger();

  /** The commit whose outcome is unknown; immutable so one read gives a consistent view. */
  private record UnknownOutcome(String databaseName, String resourceName, int revision, long commitTimestampMicros,
      Throwable cause) {
  }

  /**
   * What was published when the resource became fenced. Only values, no page: a reader or writer that
   * changes the root it was given cannot change this one.
   *
   * @param revisionCount the number of published revisions
   * @param features what the store requires
   * @param bootstrap whether nothing was ever committed
   */
  private record PublishedRoot(int revisionCount, StoreFeatures features, boolean bootstrap) {

    static PublishedRoot of(final UberPage root) {
      return new PublishedRoot(root.getRevisionCount(), root.getFeatures(), root.isBootstrap());
    }

    UberPage toUberPage() {
      return bootstrap
          ? new UberPage()
          : new UberPage(revisionCount, features);
    }
  }

  private final AtomicReference<@Nullable Throwable> failedBarrier = new AtomicReference<>();

  private final AtomicReference<@Nullable UnknownOutcome> unknownOutcome = new AtomicReference<>();

  /** See {@link #openingRoot(Path, UberPage)}. */
  private final AtomicReference<@Nullable PublishedRoot> publishedRoot = new AtomicReference<>();

  /** See {@link #isFrontierSettled()}. */
  private volatile boolean frontierSettled;

  /** See {@link #isHistoryInDoubt()}. */
  private final AtomicReference<@Nullable Throwable> historyInDoubt = new AtomicReference<>();

  /** Whether the fence has left the registry; guarded by this fence. */
  private boolean retired;

  private DurabilityFence() {}

  /**
   * The fence of the resource whose data and revisions files lie in {@code storageDirectory}.
   *
   * @param storageDirectory the directory holding the resource's data and revisions files
   * @return the fence shared by every user of that resource in this process
   */
  public static DurabilityFence of(final Path storageDirectory) {
    // The callers on the commit path pass the normalized key: found at once, nothing is allocated.
    final DurabilityFence known = REGISTRY.get(requireNonNull(storageDirectory, "storageDirectory"));
    return known != null
        ? known
        : REGISTRY.computeIfAbsent(key(storageDirectory), path -> new DurabilityFence());
  }

  /**
   * Ends every fence at or below {@code directory}. Called when the open database instance ends and
   * when a resource is removed: from then on the files alone say what was committed.
   *
   * @param directory a resource's storage directory, or a directory above it
   */
  public static synchronized void discardUnder(final Path directory) {
    final Path root = key(directory);
    for (final var entry : REGISTRY.entrySet()) {
      if (entry.getKey().startsWith(root) && REGISTRY.remove(entry.getKey(), entry.getValue())) {
        entry.getValue().retire();
      }
    }
  }

  /**
   * Lets every fence at or below {@code from} follow its resource to {@code to}.
   *
   * @param from the old directory of a resource, or a directory above it
   * @param to the new directory
   */
  public static synchronized void moveUnder(final Path from, final Path to) {
    final Path source = key(from);
    final Path target = key(to);
    final var entries = new ArrayList<>(REGISTRY.entrySet());
    for (final var entry : entries) {
      if (entry.getKey().startsWith(source)) {
        final Path destination = target.resolve(source.relativize(entry.getKey()));
        final DurabilityFence replaced = REGISTRY.put(destination, entry.getValue());
        REGISTRY.remove(entry.getKey(), entry.getValue());
        if (replaced != null) {
          replaced.retire();
        }
      }
    }
  }

  /** Runs after the fence has left the registry. */
  private synchronized void retire() {
    retired = true;
    if (publishedRoot.get() != null) {
      KEPT_ROOTS.decrementAndGet();
    }
  }

  /** The number of registered fences that keep a published root. */
  static int keptRoots() {
    return KEPT_ROOTS.get();
  }

  private static Path key(final Path directory) {
    return requireNonNull(directory, "directory").toAbsolutePath().normalize();
  }

  /**
   * The first durability barrier that failed on this resource.
   *
   * @return the failure, or {@code null} while every barrier succeeded
   */
  public @Nullable Throwable failedBarrier() {
    return failedBarrier.get();
  }

  /**
   * Records a failed durability barrier. The first failure stays; a later one does not replace it.
   */
  private void barrierFailed(final Throwable failure) {
    failedBarrier.compareAndSet(null, failure);
  }

  /**
   * The channel a storage writer uses in place of {@code channel}: every force through it, and every
   * write if the channel is write-through, is a durability barrier of this resource. Such a barrier
   * is refused once one failed, and its own failure is recorded as the first.
   *
   * <p>
   * The guard offers what a storage writer does with its channels: positional reads and writes, the
   * size, truncation, force and close. Every other operation is unsupported, so that no write can
   * reach the file past the fence unnoticed.
   *
   * @param channel a channel of the resource's data or revisions file
   * @param writeThrough whether each write through {@code channel} is durable when it returns
   * @return the guarded channel; closing it closes {@code channel}
   */
  public FileChannel guard(final FileChannel channel, final boolean writeThrough) {
    return new GuardedChannel(this, requireNonNull(channel, "channel"), writeThrough);
  }

  /**
   * The fence of the resource whose directory holds {@code file}.
   *
   * @param file a file of the resource
   * @return the fence shared by every user of that resource in this process
   */
  public static DurabilityFence ofFile(final Path file) {
    return of(requireNonNull(file, "file").toAbsolutePath().normalize().getParent());
  }

  /**
   * The fence a writer channel is guarded by. A writer is opened for every commit, so it takes the
   * fence from its channel instead of building the path to look it up.
   *
   * @param channel a channel of the writer
   * @param file a file of the resource, for a channel that no storage has guarded
   * @return the fence of the resource
   */
  public static DurabilityFence guarding(final FileChannel channel, final Path file) {
    return channel instanceof final GuardedChannel guard
        ? guard.fence
        : ofFile(file);
  }

  /**
   * The channel behind a guard, for a caller that needs the operating system's descriptor to give
   * read-ahead advice. Advice changes no byte and is no durability barrier, so it needs no fence;
   * nothing else may be done with the returned channel.
   *
   * @param channel a channel a storage reads through
   * @return the channel {@code channel} guards, or {@code channel} itself if it is no guard
   */
  public static FileChannel readAdviceTarget(final FileChannel channel) {
    return channel instanceof final GuardedChannel guard
        ? guard.channel
        : channel;
  }

  /**
   * Whether both beacons of the committed frontier are known to be on the device. Recovery asks this:
   * a frontier it takes over from an earlier instance may be readable only from the operating
   * system's cache. {@code spec: TXN-705} clause 5
   *
   * @return {@code true} once {@link #settleFrontier()} was called in this open database instance
   */
  public boolean isFrontierSettled() {
    return frontierSettled;
  }

  /**
   * Records that recovery has written the beacons of the committed frontier again. It stays true for
   * this open database instance: a later commit of it either succeeds or fences the resource.
   */
  public void settleFrontier() {
    frontierSettled = true;
  }

  /**
   * Whether an explicit truncation failed while it wrote the beacons: they may name either history,
   * or the target only in the operating system's cache, so nothing may be written or published on top
   * of either history before the reopen. {@code spec: TXN-705} clauses 1 and 3
   *
   * @return {@code true} from {@link #leaveHistoryInDoubt(UberPage, Throwable)} until the fence is
   *         discarded
   */
  public boolean isHistoryInDoubt() {
    return historyInDoubt.get() != null;
  }

  /**
   * Records that an explicit truncation failed while it wrote the beacons. The first record stays.
   *
   * @param published the root that is published
   * @param cause the failure of the truncation
   */
  public void leaveHistoryInDoubt(final UberPage published, final Throwable cause) {
    requireNonNull(cause, "cause");
    keepPublished(published);
    historyInDoubt.compareAndSet(null, cause);
  }

  /**
   * The root a storage of this resource opens with. While the fence stands the beacons may name an
   * uncertain revision or a truncated history, so a session that opens after the last one closed
   * starts from the root that was published when the resource was fenced. {@code spec: TXN-705}
   * clause 3
   *
   * @param resourceDirectory the directory of the resource
   * @param beaconRoot the root the beacons name
   * @return a root of its own with the published values, or {@code beaconRoot} without a fence
   */
  public static UberPage openingRoot(final Path resourceDirectory, final UberPage beaconRoot) {
    final PublishedRoot published = KEPT_ROOTS.get() == 0
        ? null
        : publishedRoot(resourceDirectory.resolve(ResourceConfiguration.ResourcePaths.DATA.getPath()));
    return published == null
        ? beaconRoot
        : published.toUberPage();
  }

  /**
   * Whether a fence says what the resource publishes, so that its files must not decide or change it.
   *
   * @param storageDirectory the directory holding the resource's data and revisions files
   * @return {@code true} from an unknown commit outcome or a failed truncation until the fence ends
   */
  public static boolean keepsPublishedRoot(final Path storageDirectory) {
    return publishedRoot(storageDirectory) != null;
  }

  private static @Nullable PublishedRoot publishedRoot(final Path storageDirectory) {
    // A look only: opening a resource that nobody writes registers no fence.
    final DurabilityFence known = REGISTRY.get(key(storageDirectory));
    return known == null
        ? null
        : known.publishedRoot.get();
  }

  /**
   * Runs before the fence becomes visible. The first root stays: a fenced resource publishes nothing.
   */
  private synchronized void keepPublished(final UberPage published) {
    final PublishedRoot root = PublishedRoot.of(requireNonNull(published, "published"));
    if (publishedRoot.get() != null) {
      return;
    }
    if (!retired) {
      KEPT_ROOTS.incrementAndGet();
    }
    publishedRoot.set(root);
  }

  /**
   * Refuses a write while a failed truncation leaves the history in doubt.
   *
   * @throws SirixIOException if it does, with the first failed barrier as cause, or with the failure
   *         of the truncation if no barrier failed
   */
  public void requireSettledHistory() {
    final Throwable failure = historyInDoubt.get();
    if (failure != null) {
      final Throwable barrier = failedBarrier.get();
      throw new SirixIOException(
          "A truncation of this resource could not be made durable. The operation was refused"
              + " and wrote nothing; close and reopen the database to continue",
          barrier == null
              ? failure
              : barrier);
    }
  }

  /**
   * Refuses a durability barrier once one has failed.
   *
   * @throws BarrierRefusedException if a barrier of this resource failed before, with that failure as
   *         cause
   */
  public void requireIntact() throws BarrierRefusedException {
    final Throwable failure = failedBarrier.get();
    if (failure != null) {
      throw new BarrierRefusedException(failure);
    }
  }

  /**
   * Latches the commit whose outcome is unknown and returns its report. The first latch wins: a later
   * failure on the fenced resource is reported as the first one.
   *
   * @param databaseName the name of the database that holds the resource
   * @param resourceName the name of the resource
   * @param revision the candidate revision
   * @param commitTimestampMicros its commit timestamp in epoch microseconds
   * @param published the root that is published
   * @param cause the failure that made the outcome unknown
   * @return the report of the latched unknown outcome
   */
  public synchronized CommitOutcomeUnknownException commitOutcomeUnknown(final String databaseName,
      final String resourceName, final int revision, final long commitTimestampMicros, final UberPage published,
      final Throwable cause) {
    requireNonNull(cause, "cause");
    keepPublished(published);
    UnknownOutcome latched = unknownOutcome.get();
    if (latched == null) {
      latched = new UnknownOutcome(databaseName, resourceName, revision, commitTimestampMicros, cause);
      unknownOutcome.set(latched);
      // Whatever failed in hardening, the files are as uncertain as after a failed force.
      failedBarrier.compareAndSet(null, cause);
    }
    return exception(latched, false);
  }

  /**
   * The exception for the unknown outcome that fences this resource, a new one each time so that its
   * stack trace is the calling operation's.
   *
   * @param refusal whether it refuses an operation of a transaction other than the one whose commit
   *        has the unknown outcome
   * @return the exception, or {@code null} if the resource is not fenced
   */
  public @Nullable CommitOutcomeUnknownException unknownOutcome(final boolean refusal) {
    final UnknownOutcome latched = unknownOutcome.get();
    return latched == null
        ? null
        : exception(latched, refusal);
  }

  /**
   * Whether an unknown commit outcome fences this resource.
   *
   * @return {@code true} from the first unknown outcome until the fence is discarded
   */
  public boolean isFenced() {
    return unknownOutcome.get() != null;
  }

  /**
   * Whether the commit outcome of the given revision cannot be told while this fence stands.
   *
   * @param revision a revision number
   * @return {@code true} if the resource is fenced by a candidate at or below {@code revision}
   */
  public boolean isUnknown(final int revision) {
    final UnknownOutcome latched = unknownOutcome.get();
    return latched != null && revision >= latched.revision();
  }

  private static CommitOutcomeUnknownException exception(final UnknownOutcome latched, final boolean refusal) {
    return new CommitOutcomeUnknownException(latched.databaseName(), latched.resourceName(), latched.revision(),
        CommitTimestamps.toInstant(latched.commitTimestampMicros()), refusal, latched.cause());
  }

  /**
   * A writer channel whose durability barriers pass the fence of its resource. It is open exactly as
   * long as the channel it guards: an interrupt closes that one from inside an operation, and the
   * guard then closes itself, so that a pool sees the dead channel and a barrier on it is not taken
   * for a failed one.
   */
  private static final class GuardedChannel extends FileChannel {

    private final DurabilityFence fence;

    private final FileChannel channel;

    private final boolean writeThrough;

    GuardedChannel(final DurabilityFence fence, final FileChannel channel, final boolean writeThrough) {
      this.fence = fence;
      this.channel = channel;
      this.writeThrough = writeThrough;
    }

    @Override
    // An Error in a barrier leaves the bytes exactly as uncertain as an I/O failure does.
    @SuppressWarnings("java:S1181")
    public void force(final boolean metaData) throws IOException {
      fence.requireIntact();
      try {
        channel.force(metaData);
      } catch (final IOException | RuntimeException | Error failure) {
        barrierNotCompleted(failure);
        throw failure;
      }
    }

    /**
     * A channel that was closed before the barrier refuses it with a plain
     * {@link ClosedChannelException}: nothing was issued, so nothing failed. A close or an interrupt
     * while the barrier runs throws one of its subclasses, and whether the barrier was carried out is
     * open.
     */
    private void barrierNotCompleted(final Throwable failure) throws IOException {
      if (failure.getClass() != ClosedChannelException.class) {
        fence.barrierFailed(failure);
      }
      if (failure instanceof ClosedChannelException) {
        // Closes the guard; the channel behind it is closed already, so nothing can fail.
        close();
      }
    }

    @Override
    // An Error in a barrier leaves the bytes exactly as uncertain as an I/O failure does.
    @SuppressWarnings("java:S1181")
    public int write(final ByteBuffer src, final long position) throws IOException {
      if (!writeThrough) {
        try {
          return channel.write(src, position);
        } catch (final ClosedChannelException closed) {
          close();
          throw closed;
        }
      }
      fence.requireIntact();
      try {
        return channel.write(src, position);
      } catch (final IOException | RuntimeException | Error failure) {
        barrierNotCompleted(failure);
        throw failure;
      }
    }

    @Override
    public int read(final ByteBuffer dst, final long position) throws IOException {
      try {
        return channel.read(dst, position);
      } catch (final ClosedChannelException closed) {
        close();
        throw closed;
      }
    }

    @Override
    public long size() throws IOException {
      try {
        return channel.size();
      } catch (final ClosedChannelException closed) {
        close();
        throw closed;
      }
    }

    @Override
    public FileChannel truncate(final long size) throws IOException {
      try {
        channel.truncate(size);
        return this;
      } catch (final ClosedChannelException closed) {
        close();
        throw closed;
      }
    }

    @Override
    protected void implCloseChannel() throws IOException {
      channel.close();
    }

    @Override
    public int read(final ByteBuffer dst) {
      throw unsupported();
    }

    @Override
    public long read(final ByteBuffer[] dsts, final int offset, final int length) {
      throw unsupported();
    }

    @Override
    public int write(final ByteBuffer src) {
      throw unsupported();
    }

    @Override
    public long write(final ByteBuffer[] srcs, final int offset, final int length) {
      throw unsupported();
    }

    @Override
    public long position() {
      throw unsupported();
    }

    @Override
    public FileChannel position(final long newPosition) {
      throw unsupported();
    }

    @Override
    public long transferTo(final long position, final long count, final WritableByteChannel target) {
      throw unsupported();
    }

    @Override
    public long transferFrom(final ReadableByteChannel src, final long position, final long count) {
      throw unsupported();
    }

    @Override
    public MappedByteBuffer map(final MapMode mode, final long position, final long size) {
      throw unsupported();
    }

    @Override
    public FileLock lock(final long position, final long size, final boolean shared) {
      throw unsupported();
    }

    @Override
    public FileLock tryLock(final long position, final long size, final boolean shared) {
      throw unsupported();
    }

    private static UnsupportedOperationException unsupported() {
      return new UnsupportedOperationException(
          "A storage writer channel offers positional I/O, size, truncate, " + "force and close only");
    }
  }
}
