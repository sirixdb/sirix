/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io.fault;

import io.sirix.io.StorageChannels;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * A storage whose durability barriers fail on demand ({@code spec: TXN-705}).
 *
 * <p>
 * It puts a channel in front of every channel a writer of the real {@code FILE_CHANNEL} and
 * {@code MEMORY_MAPPED} backends opens below a root directory, through
 * {@link StorageChannels#decorateWriterChannels}. A <em>barrier</em> is a {@code force} on such a
 * channel, or a write through one of the write-through channels. Barriers are numbered in the order
 * in which they are issued, starting at 1 after {@link #arm}; the armed one throws an
 * {@link InjectedBarrierFailure}.
 *
 * <p>
 * What the failed barrier leaves behind is the caller's choice, because both happen on real
 * systems: {@link Loss#KEPT} leaves every written byte readable, {@link Loss#LOST} takes back each
 * byte written to that file since its last successful barrier, as a kernel does that drops the
 * dirty pages it could not write. Every barrier issued after the failure on a file of the same
 * resource is counted, and still performed, so a test sees a second force on a file whose first
 * force failed.
 *
 * <p>
 * Bytes that a failed barrier left readable are clean in the page cache and perhaps not on the
 * device: no later force writes them, unless the page is written again first. {@link #powerLoss()}
 * takes back exactly those pages, so a test can ask what a caller was told about them. A device may
 * also have stored some of them, or part of one: {@link #powerLoss(PageFate)} lets a test choose.
 */
public final class ForceFaults implements StorageChannels.Decorator, AutoCloseable {

  /** What a failed barrier leaves of the bytes written since the last successful one. */
  public enum Loss {
    KEPT, LOST
  }

  /** The injected failure of a durability barrier. */
  public static final class InjectedBarrierFailure extends IOException {
    private static final long serialVersionUID = 1L;

    InjectedBarrierFailure(final String message) {
      super(message);
    }
  }

  /** The injected failure of a buffered write, which is no durability barrier. */
  public static final class InjectedWriteFailure extends IOException {
    private static final long serialVersionUID = 1L;

    InjectedWriteFailure(final String message) {
      super(message);
    }
  }

  /** A fatal error injected in place of a durability barrier. */
  public static final class InjectedFatalError extends Error {
    private static final long serialVersionUID = 1L;

    InjectedFatalError(final String message) {
      super(message);
    }
  }

  /** What a power loss leaves of a page that a failed barrier left clean in the page cache. */
  @FunctionalInterface
  public interface PageFate {

    /**
     * Chooses the bytes of one page.
     *
     * @param file the file
     * @param page the number of the page in the file
     * @param device what the device held before the failed barrier
     * @param cached what was readable until the power was lost
     * @return what is readable afterwards, as many bytes as {@code device} has
     */
    byte[] choose(Path file, long page, byte[] device, byte[] cached);
  }

  /** The unit in which the page cache is written back. */
  public static final int PAGE_BYTES = 4096;

  @SuppressWarnings("ArrayRecordComponent") // These records are never compared.
  private record Undo(long position, byte[] previous, long previousSize, int length) {
  }

  private final Path root;

  private final Map<Path, Deque<Undo>> unforced = new HashMap<>();

  /**
   * What the device holds of each page that a failed barrier left clean in the page cache, by file
   * and page number.
   */
  private final Map<Path, Map<Long, byte[]>> onDevice = new HashMap<>();

  /** The pages of {@link #onDevice} written again since, which the next successful barrier covers. */
  private final Map<Path, Set<Long>> writtenAgain = new HashMap<>();

  private final List<String> trace = new ArrayList<>();

  private final List<Integer> closeBarriers = new ArrayList<>();

  private int barriers;

  private int failAt;

  private Loss loss = Loss.KEPT;

  private boolean fatal;

  private Path failedDirectory;

  private String failedBarrier;

  private int barriersAfterFailure;

  private int bufferedWrites;

  private int failWriteAt;

  private int modifications;

  private int truncations;

  private int failTruncationAt;

  private ForceFaults(final Path root) {
    this.root = root;
  }

  /**
   * Starts decorating the writer channels of every resource below {@code root}.
   *
   * @param root the directory below which writer channels are decorated
   * @return the installed faults; closing them removes the decoration
   */
  public static ForceFaults install(final Path root) {
    final ForceFaults faults = new ForceFaults(requireNonNull(root).toAbsolutePath().normalize());
    StorageChannels.decorateWriterChannels(faults);
    return faults;
  }

  @Override
  public void close() {
    StorageChannels.decorateWriterChannels(null);
  }

  @Override
  public FileChannel decorate(final Path file, final FileChannel channel, final boolean writeThrough) {
    final Path normalized = file.toAbsolutePath().normalize();
    return normalized.startsWith(root)
        ? new FaultChannel(normalized, channel, writeThrough)
        : channel;
  }

  /**
   * Restarts the barrier numbering and arms one barrier.
   *
   * @param ordinal the barrier to fail, counted from 1; {@code 0} fails none
   * @param whatIsLeft what the failed barrier leaves of the unforced bytes
   */
  public synchronized void arm(final int ordinal, final Loss whatIsLeft) {
    barriers = 0;
    failAt = ordinal;
    loss = requireNonNull(whatIsLeft);
    fatal = false;
    failedDirectory = null;
    failedBarrier = null;
    barriersAfterFailure = 0;
    bufferedWrites = 0;
    failWriteAt = 0;
    truncations = 0;
    failTruncationAt = 0;
    trace.clear();
    closeBarriers.clear();
  }

  /**
   * Restarts the numbering and arms one buffered write, which is a write through a channel that is
   * not write-through, to fail. Such a write is no durability barrier: no barrier is armed.
   *
   * @param ordinal the buffered write to fail, counted from 1
   */
  public synchronized void armWrite(final int ordinal) {
    arm(0, Loss.KEPT);
    failWriteAt = ordinal;
  }

  /**
   * Restarts the numbering and arms one truncation of a file to fail and to change nothing. It is no
   * durability barrier: no barrier is armed.
   *
   * @param ordinal the truncation to fail, counted from 1
   */
  public synchronized void armTruncation(final int ordinal) {
    arm(0, Loss.KEPT);
    failTruncationAt = ordinal;
  }

  /**
   * Whether the device may lack a page that is readable, because a barrier failed on it and none
   * covered it since.
   *
   * @param file a file below the root
   * @param page the number of a page in it
   * @return {@code true} if a power loss can change that page
   */
  public synchronized boolean isInDoubt(final Path file, final long page) {
    final Map<Long, byte[]> pages = onDevice.get(file.toAbsolutePath().normalize());
    return pages != null && pages.containsKey(page);
  }

  /**
   * The writes and truncations that went through the decorated channels so far. Two equal readings
   * mean that the files were not changed in between.
   *
   * @return the number of writes and truncations since the decoration was installed
   */
  public synchronized int modifications() {
    return modifications;
  }

  /**
   * Restarts the barrier numbering and arms one barrier to raise an {@link InjectedFatalError}
   * instead of an I/O failure; the written bytes stay.
   *
   * @param ordinal the barrier to fail, counted from 1
   */
  public synchronized void armFatal(final int ordinal) {
    arm(ordinal, Loss.KEPT);
    fatal = true;
  }

  /**
   * The barriers issued since {@link #arm}.
   *
   * @return the number of barriers issued since the numbering restarted
   */
  public synchronized int barriers() {
    return barriers;
  }

  /**
   * Whether the armed barrier or truncation was reached and failed.
   *
   * @return {@code true} once it has thrown
   */
  public synchronized boolean fired() {
    return failedBarrier != null;
  }

  /**
   * The barrier or truncation that failed.
   *
   * @return its description, or {@code null} if none failed
   */
  public synchronized String failedBarrier() {
    return failedBarrier;
  }

  /**
   * The barriers issued on a file of the failed resource after the failure.
   *
   * @return how many forces and write-through writes followed the failed barrier on that resource
   */
  public synchronized int barriersAfterFailure() {
    return barriersAfterFailure;
  }

  /**
   * The barriers since {@link #arm} that a writer's close or the shutdown of a channel pool issued.
   * Such a barrier belongs to no commit: the commit before it has crossed its commit point.
   *
   * @return the ordinals of the close-time barriers
   */
  public synchronized List<Integer> closeBarriers() {
    return List.copyOf(closeBarriers);
  }

  /**
   * The barriers since {@link #arm}, in order.
   *
   * @return one line per barrier
   */
  public synchronized List<String> trace() {
    return List.copyOf(trace);
  }

  /** Returns whether the barrier may proceed; throws when it is the armed one. */
  private synchronized void barrier(final Path file, final String kind, final FileChannel delegate) throws IOException {
    final String description = kind + " " + file.getFileName();
    if (failedDirectory != null) {
      if (file.getParent().equals(failedDirectory)) {
        barriersAfterFailure++;
        trace.add(description + " AFTER THE FAILURE");
      }
      return;
    }
    barriers++;
    final boolean atClose = issuedByClose();
    if (atClose) {
      closeBarriers.add(barriers);
    }
    trace.add(barriers + ": " + description + (atClose
        ? " (close)"
        : ""));
    if (barriers != failAt) {
      return;
    }
    failedDirectory = file.getParent();
    failedBarrier = description;
    if (fatal) {
      throw new InjectedFatalError("injected fatal error at durability barrier " + barriers + " (" + description + ")");
    }
    if (loss == Loss.LOST) {
      takeBackUnforcedWrites(file, delegate);
    } else {
      rememberWhatTheDeviceHolds(file, delegate);
    }
    throw new InjectedBarrierFailure("injected failure of durability barrier " + barriers + " (" + description + ")");
  }

  private static boolean issuedByClose() {
    return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> {
      final String type = frame.getClassName();
      final String method = frame.getMethodName();
      return (type.equals("io.sirix.io.filechannel.FileChannelWriter") && method.equals("close"))
          || (type.equals("io.sirix.io.filechannel.FileChannelStorage") && method.equals("closeSharedWriterChannels"));
    }));
  }

  private void takeBackUnforcedWrites(final Path file, final FileChannel delegate) throws IOException {
    // The pages are clean again, so a later barrier does not cover them.
    writtenAgain.remove(file);
    final Deque<Undo> undoLog = unforced.remove(file);
    if (undoLog == null) {
      return;
    }
    while (!undoLog.isEmpty()) {
      final Undo undo = undoLog.pop();
      if (undo.previous().length > 0) {
        final ByteBuffer previous = ByteBuffer.wrap(undo.previous());
        long position = undo.position();
        while (previous.hasRemaining()) {
          position += delegate.write(previous, position);
        }
      }
      if (delegate.size() > undo.previousSize()) {
        delegate.truncate(undo.previousSize());
      }
    }
  }

  /**
   * Power is lost and comes back: every page a failed barrier left readable, and that no later
   * barrier covered after it was written again, holds what the device holds. Call it with the
   * database closed.
   *
   * @return the number of pages that changed
   * @throws IOException if a file cannot be written
   */
  public int powerLoss() throws IOException {
    return powerLoss((_, _, device, _) -> device);
  }

  /**
   * The same, for a device that may have stored some of those pages, or a part of one, before the
   * barrier failed.
   *
   * @param fate chooses what is left of each page
   * @return the number of pages that changed
   * @throws IOException if a file cannot be written
   */
  public synchronized int powerLoss(final PageFate fate) throws IOException {
    int changed = 0;
    for (final Map.Entry<Path, Map<Long, byte[]>> entry : onDevice.entrySet()) {
      if (!Files.exists(entry.getKey())) {
        continue;
      }
      try (final FileChannel channel =
          FileChannel.open(entry.getKey(), StandardOpenOption.READ, StandardOpenOption.WRITE)) {
        final long size = channel.size();
        for (final Map.Entry<Long, byte[]> page : entry.getValue().entrySet()) {
          final long position = page.getKey() * PAGE_BYTES;
          // A page that a truncation removed stays removed.
          final int length = (int) Math.max(0L, Math.min(PAGE_BYTES, size - position));
          final byte[] cached = readBytes(channel, position, length);
          final byte[] held =
              fate.choose(entry.getKey(), page.getKey(), Arrays.copyOf(page.getValue(), length), cached.clone());
          if (!Arrays.equals(held, cached)) {
            writeBytes(channel, position, held);
            changed++;
          }
        }
      }
    }
    onDevice.clear();
    writtenAgain.clear();
    return changed;
  }

  /** The pages of the unforced writes, with those writes undone; the readable bytes stay. */
  private void rememberWhatTheDeviceHolds(final Path file, final FileChannel delegate) throws IOException {
    // The pages are clean again, so a later barrier does not cover them.
    writtenAgain.remove(file);
    final Deque<Undo> undoLog = unforced.remove(file);
    if (undoLog == null) {
      return;
    }
    final Map<Long, byte[]> pages = new HashMap<>();
    while (!undoLog.isEmpty()) {
      final Undo undo = undoLog.pop();
      for (int index = 0; index < undo.length(); index++) {
        final long position = undo.position() + index;
        final long page = position / PAGE_BYTES;
        byte[] held = pages.get(page);
        if (held == null) {
          held = Arrays.copyOf(readBytes(delegate, page * PAGE_BYTES, PAGE_BYTES), PAGE_BYTES);
          pages.put(page, held);
        }
        held[(int) (position % PAGE_BYTES)] = index < undo.previous().length
            ? undo.previous()[index]
            : 0;
      }
    }
    // Undoing the writes gives what was readable before them. For a page that an earlier barrier failed
    // on that is not what the device holds, so the older entry stays.
    final Map<Long, byte[]> held = onDevice.computeIfAbsent(file, key -> new HashMap<>());
    pages.forEach(held::putIfAbsent);
  }

  private static byte[] readBytes(final FileChannel channel, final long position, final int length) throws IOException {
    final ByteBuffer buffer = ByteBuffer.allocate(length);
    long readPosition = position;
    while (buffer.hasRemaining()) {
      final int read = channel.read(buffer, readPosition);
      if (read < 0) {
        break;
      }
      readPosition += read;
    }
    return buffer.array();
  }

  private static void writeBytes(final FileChannel channel, final long position, final byte[] bytes)
      throws IOException {
    final ByteBuffer buffer = ByteBuffer.wrap(bytes);
    long writePosition = position;
    while (buffer.hasRemaining()) {
      writePosition += channel.write(buffer, writePosition);
    }
  }

  private synchronized void rememberBeforeWrite(final Path file, final FileChannel delegate, final long position,
      final int length) throws IOException {
    final long size = delegate.size();
    final int overwritten = (int) Math.max(0L, Math.min(length, size - position));
    final byte[] previous = new byte[overwritten];
    final ByteBuffer buffer = ByteBuffer.wrap(previous);
    long readPosition = position;
    while (buffer.hasRemaining()) {
      final int read = delegate.read(buffer, readPosition);
      if (read < 0) {
        break;
      }
      readPosition += read;
    }
    writeAgain(file, position, length);
    unforced.computeIfAbsent(file, key -> new ArrayDeque<>()).push(new Undo(position, previous, size, length));
  }

  private synchronized void writeAgain(final Path file, final long position, final int length) {
    final Map<Long, byte[]> pages = onDevice.get(file);
    if (pages != null) {
      for (long page = position / PAGE_BYTES; page <= (position + length - 1) / PAGE_BYTES; page++) {
        if (pages.containsKey(page)) {
          writtenAgain.computeIfAbsent(file, key -> new HashSet<>()).add(page);
        }
      }
    }
  }

  private synchronized void forced(final Path file) {
    unforced.remove(file);
    final Set<Long> covered = writtenAgain.remove(file);
    if (covered != null) {
      onDevice.get(file).keySet().removeAll(covered);
    }
  }

  /** A write-through write is a barrier of its own bytes and of no others. */
  private synchronized void writeThroughDone(final Path file, final long position, final int length) {
    final Map<Long, byte[]> pages = onDevice.get(file);
    if (pages != null && length > 0) {
      for (long page = position / PAGE_BYTES; page <= (position + length - 1) / PAGE_BYTES; page++) {
        pages.remove(page);
      }
    }
  }

  private synchronized void modified() {
    modifications++;
  }

  private synchronized void bufferedWrite(final Path file) throws InjectedWriteFailure {
    bufferedWrites++;
    if (bufferedWrites == failWriteAt) {
      trace.add("buffered write " + bufferedWrites + " to " + file.getFileName() + " FAILED");
      throw new InjectedWriteFailure(
          "injected failure of buffered write " + bufferedWrites + " to " + file.getFileName());
    }
  }

  private synchronized void truncation(final Path file) throws InjectedWriteFailure {
    truncations++;
    if (truncations == failTruncationAt) {
      failedBarrier = "truncation " + truncations + " of " + file.getFileName();
      trace.add(failedBarrier + " FAILED");
      throw new InjectedWriteFailure("injected failure of " + failedBarrier);
    }
  }

  private final class FaultChannel extends FileChannel {
    private final Path file;

    private final FileChannel delegate;

    private final boolean writeThrough;

    FaultChannel(final Path file, final FileChannel delegate, final boolean writeThrough) {
      this.file = file;
      this.delegate = delegate;
      this.writeThrough = writeThrough;
    }

    @Override
    public void force(final boolean metaData) throws IOException {
      barrier(file, "force", delegate);
      delegate.force(metaData);
      forced(file);
    }

    @Override
    public int write(final ByteBuffer src, final long position) throws IOException {
      modified();
      if (writeThrough) {
        try {
          barrier(file, "write-through", delegate);
        } catch (final InjectedBarrierFailure failure) {
          if (loss == Loss.KEPT) {
            // The write-through channel of the beacons cannot be read.
            try (final FileChannel readable = FileChannel.open(file, StandardOpenOption.READ)) {
              rememberBeforeWrite(file, readable, position, src.remaining());
              delegate.write(src.duplicate(), position);
              rememberWhatTheDeviceHolds(file, readable);
            }
          }
          throw failure;
        }
        writeAgain(file, position, src.remaining());
        final int written = delegate.write(src, position);
        writeThroughDone(file, position, written);
        return written;
      }
      bufferedWrite(file);
      rememberBeforeWrite(file, delegate, position, src.remaining());
      return delegate.write(src, position);
    }

    @Override
    public int write(final ByteBuffer src) throws IOException {
      final long position = delegate.position();
      final int written = write(src, position);
      delegate.position(position + written);
      return written;
    }

    @Override
    public long write(final ByteBuffer[] srcs, final int offset, final int length) throws IOException {
      long written = 0L;
      for (int index = offset; index < offset + length; index++) {
        written += write(srcs[index]);
      }
      return written;
    }

    @Override
    public FileChannel truncate(final long size) throws IOException {
      truncation(file);
      modified();
      delegate.truncate(size);
      return this;
    }

    @Override
    public int read(final ByteBuffer dst) throws IOException {
      return delegate.read(dst);
    }

    @Override
    public long read(final ByteBuffer[] dsts, final int offset, final int length) throws IOException {
      return delegate.read(dsts, offset, length);
    }

    @Override
    public int read(final ByteBuffer dst, final long position) throws IOException {
      return delegate.read(dst, position);
    }

    @Override
    public long position() throws IOException {
      return delegate.position();
    }

    @Override
    public FileChannel position(final long newPosition) throws IOException {
      delegate.position(newPosition);
      return this;
    }

    @Override
    public long size() throws IOException {
      return delegate.size();
    }

    @Override
    public long transferTo(final long position, final long count, final WritableByteChannel target) throws IOException {
      return delegate.transferTo(position, count, target);
    }

    @Override
    public long transferFrom(final ReadableByteChannel src, final long position, final long count) throws IOException {
      throw new UnsupportedOperationException("a writer does not transfer into its channels");
    }

    @Override
    public MappedByteBuffer map(final MapMode mode, final long position, final long size) throws IOException {
      return delegate.map(mode, position, size);
    }

    @Override
    public FileLock lock(final long position, final long size, final boolean shared) throws IOException {
      return delegate.lock(position, size, shared);
    }

    @Override
    public FileLock tryLock(final long position, final long size, final boolean shared) throws IOException {
      return delegate.tryLock(position, size, shared);
    }

    @Override
    protected void implCloseChannel() throws IOException {
      delegate.close();
    }
  }
}
