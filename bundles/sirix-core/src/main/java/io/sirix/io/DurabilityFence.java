/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.utils.CommitTimestamps;
import org.jspecify.annotations.Nullable;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.concurrent.ConcurrentHashMap;

import static java.util.Objects.requireNonNull;

/**
 * The fence of one persistent resource after a durability barrier failed ({@code spec: TXN-705}).
 *
 * <p>
 * A failed {@code fsync} must not be issued again as if it had not failed: the kernel may have
 * dropped the dirty pages it could not write and marked them clean, so a second force can succeed
 * without the bytes being on the device. This class is therefore the one place through which a
 * storage writer forces the resource's data and revisions files. It remembers the first failed
 * barrier and refuses every later force, by the failed writer, by its close, by the next writer and
 * by the shutdown of a shared channel pool alike.
 *
 * <p>
 * It also carries the engine's side of the same fence: the candidate revision whose commit outcome
 * became unknown, which makes the resource refuse every write until the fence ends.
 *
 * <p>
 * A fence is process-local, as the unknown outcome is: it is keyed by the directory that holds the
 * resource's data and revisions files and shared by every writer, session and database handle of
 * that resource. It ends with {@link #discardUnder}, which the database calls when its open
 * instance ends or the resource is removed, or with the process. Nothing here is on a read or write
 * path: the fence is consulted once per force, per commit and per writer admission.
 */
public final class DurabilityFence {

  private static final ConcurrentHashMap<Path, DurabilityFence> REGISTRY = new ConcurrentHashMap<>();

  /** The commit whose outcome is unknown; immutable so one volatile read gives a consistent view. */
  private record UnknownOutcome(int revision, long commitTimestampMicros, Throwable cause) {
  }

  private volatile @Nullable Throwable failedBarrier;

  private volatile @Nullable UnknownOutcome unknownOutcome;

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
    return failedBarrier;
  }

  /**
   * Records a failed durability barrier that was not a force through {@link #force}: a write through
   * a write-through channel. The first failure stays; a later one does not replace it.
   *
   * @param failure the failure of the barrier
   */
  public synchronized void barrierFailed(final Throwable failure) {
    requireNonNull(failure, "failure");
    if (failedBarrier == null) {
      failedBarrier = failure;
    }
  }

  /**
   * Forces {@code channel}, unless a barrier of this resource has failed before.
   *
   * @param channel a channel of the resource's data or revisions file
   * @param metadata whether the file's metadata is forced as well
   * @throws IOException if the force fails, or is refused because an earlier barrier failed; the
   *         refusal carries that first failure as its cause
   */
  // An Error in a force leaves the bytes exactly as uncertain as an I/O failure does.
  @SuppressWarnings("java:S1181")
  public void force(final FileChannel channel, final boolean metadata) throws IOException {
    requireIntact();
    try {
      channel.force(metadata);
    } catch (final IOException | RuntimeException | Error failure) {
      barrierFailed(failure);
      throw failure;
    }
  }

  /**
   * Refuses a durability barrier once one has failed.
   *
   * @throws IOException if a barrier of this resource failed before, with that failure as cause
   */
  public void requireIntact() throws IOException {
    final Throwable failure = failedBarrier;
    if (failure != null) {
      throw new IOException("A durability barrier of this resource failed before; it is not issued again", failure);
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
    UnknownOutcome latched = unknownOutcome;
    if (latched == null) {
      latched = new UnknownOutcome(revision, commitTimestampMicros, cause);
      unknownOutcome = latched;
      if (failedBarrier == null) {
        // Whatever failed in hardening, the files are as uncertain as after a failed force.
        failedBarrier = cause;
      }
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
    final UnknownOutcome latched = unknownOutcome;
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
    return unknownOutcome != null;
  }

  /**
   * Whether the commit outcome of the given revision cannot be told while this fence stands.
   *
   * @param revision a revision number
   * @return {@code true} if the resource is fenced by a candidate at or below {@code revision}
   */
  public boolean isUnknown(final int revision) {
    final UnknownOutcome latched = unknownOutcome;
    return latched != null && revision >= latched.revision();
  }

  private static CommitOutcomeUnknownException report(final UnknownOutcome latched) {
    return new CommitOutcomeUnknownException(latched.revision(),
        CommitTimestamps.toInstant(latched.commitTimestampMicros()), latched.cause());
  }
}
