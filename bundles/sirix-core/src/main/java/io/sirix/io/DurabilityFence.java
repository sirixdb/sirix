/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.utils.CommitTimestamps;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.io.Serial;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentHashMap;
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
      super("A durability barrier of this resource failed before; it is not issued again", firstFailure);
    }
  }

  private static final ConcurrentHashMap<Path, DurabilityFence> REGISTRY = new ConcurrentHashMap<>();

  /** The commit whose outcome is unknown; immutable so one read gives a consistent view. */
  private record UnknownOutcome(int revision, long commitTimestampMicros, Throwable cause) {
  }

  private final AtomicReference<@Nullable Throwable> failedBarrier = new AtomicReference<>();

  private final AtomicReference<@Nullable UnknownOutcome> unknownOutcome = new AtomicReference<>();

  private DurabilityFence() {}

  /**
   * The fence of the resource whose data and revisions files lie in {@code storageDirectory}.
   *
   * @param storageDirectory the directory holding the resource's data and revisions files
   * @return the fence shared by every user of that resource in this process
   */
  public static DurabilityFence of(final Path storageDirectory) {
    return REGISTRY.computeIfAbsent(key(storageDirectory), path -> new DurabilityFence());
  }

  /**
   * Ends every fence at or below {@code directory}. Called when the open database instance ends and
   * when a resource is removed: from then on the files alone say what was committed.
   *
   * @param directory a resource's storage directory, or a directory above it
   */
  public static void discardUnder(final Path directory) {
    final Path root = key(directory);
    REGISTRY.keySet().removeIf(path -> path.startsWith(root));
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
   * @param revision the candidate revision
   * @param commitTimestampMicros its commit timestamp in epoch microseconds
   * @param cause the failure that made the outcome unknown
   * @return the report of the latched unknown outcome
   */
  public synchronized CommitOutcomeUnknownException commitOutcomeUnknown(final int revision,
      final long commitTimestampMicros, final Throwable cause) {
    requireNonNull(cause, "cause");
    UnknownOutcome latched = unknownOutcome.get();
    if (latched == null) {
      latched = new UnknownOutcome(revision, commitTimestampMicros, cause);
      unknownOutcome.set(latched);
      // Whatever failed in hardening, the files are as uncertain as after a failed force.
      failedBarrier.compareAndSet(null, cause);
    }
    return report(latched);
  }

  /**
   * The report of the unknown outcome that fences this resource, as a new exception so that its stack
   * trace is the refused operation's.
   *
   * @return the report, or {@code null} if the resource is not fenced
   */
  public @Nullable CommitOutcomeUnknownException unknownOutcome() {
    final UnknownOutcome latched = unknownOutcome.get();
    return latched == null
        ? null
        : report(latched);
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

  private static CommitOutcomeUnknownException report(final UnknownOutcome latched) {
    return new CommitOutcomeUnknownException(latched.revision(),
        CommitTimestamps.toInstant(latched.commitTimestampMicros()), latched.cause());
  }

  /** A writer channel whose durability barriers pass the fence of its resource. */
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
        fence.barrierFailed(failure);
        throw failure;
      }
    }

    @Override
    // An Error in a barrier leaves the bytes exactly as uncertain as an I/O failure does.
    @SuppressWarnings("java:S1181")
    public int write(final ByteBuffer src, final long position) throws IOException {
      if (!writeThrough) {
        return channel.write(src, position);
      }
      fence.requireIntact();
      try {
        return channel.write(src, position);
      } catch (final IOException | RuntimeException | Error failure) {
        fence.barrierFailed(failure);
        throw failure;
      }
    }

    @Override
    public int read(final ByteBuffer dst, final long position) throws IOException {
      return channel.read(dst, position);
    }

    @Override
    public long size() throws IOException {
      return channel.size();
    }

    @Override
    public FileChannel truncate(final long size) throws IOException {
      channel.truncate(size);
      return this;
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
