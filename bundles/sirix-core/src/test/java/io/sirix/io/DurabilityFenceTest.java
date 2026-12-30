/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.io;

import io.sirix.exception.CommitOutcomeUnknownException;
import io.sirix.io.DurabilityFence.BarrierRefusedException;
import io.sirix.page.StoreFeatures;
import io.sirix.page.UberPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The storage side of {@code spec: TXN-705} clauses 1, 3 and 5: a durability barrier that failed is
 * never issued again on the same resource, through whichever channel of that resource it is asked
 * for, until the fence of the resource is discarded.
 */
@Isolated
@Verifies("TXN-705")
final class DurabilityFenceTest {

  @TempDir
  Path directory;

  @AfterEach
  void endTheFences() {
    DurabilityFence.discardUnder(directory);
  }

  @Test
  void aFailedForceIsRefusedFromThenOnThroughEveryChannelOfTheResource() throws IOException {
    final Path resource = directory.resolve("resource");
    final FileChannel data = mock(FileChannel.class);
    final FileChannel revisions = mock(FileChannel.class);
    final IOException firstFailure = new IOException("EIO");
    doThrow(firstFailure).when(data).force(true);
    final FileChannel guardedData = DurabilityFence.of(resource).guard(data, false);
    final FileChannel guardedRevisions = DurabilityFence.of(resource).guard(revisions, true);

    guardedData.force(false);
    assertNull(DurabilityFence.of(resource).failedBarrier(), "a force that succeeded fences nothing");
    assertSame(firstFailure, assertThrows(IOException.class, () -> guardedData.force(true)));

    assertSame(firstFailure, DurabilityFence.of(resource).failedBarrier());
    assertSame(firstFailure, assertThrows(BarrierRefusedException.class, () -> guardedData.force(true)).getCause());
    assertSame(firstFailure, assertThrows(BarrierRefusedException.class, () -> guardedData.force(false)).getCause());
    assertSame(firstFailure,
        assertThrows(BarrierRefusedException.class, () -> guardedRevisions.force(false)).getCause());
    assertSame(firstFailure, assertThrows(BarrierRefusedException.class,
        () -> guardedRevisions.write(ByteBuffer.allocate(8), 0L)).getCause());
    assertSame(firstFailure,
        assertThrows(BarrierRefusedException.class, () -> DurabilityFence.of(resource).requireIntact()).getCause());

    // The device saw the force that succeeded and the one that failed, and nothing after it.
    verify(data, times(1)).force(false);
    verify(data, times(1)).force(true);
    verify(revisions, times(0)).force(anyBoolean());
    verify(revisions, times(0)).write(any(ByteBuffer.class), anyLong());
  }

  @Test
  void aFailedWriteThroughWriteIsABarrierAndABufferedWriteIsNot() throws IOException {
    final Path resource = directory.resolve("resource");
    final FileChannel buffered = mock(FileChannel.class);
    final FileChannel writeThrough = mock(FileChannel.class);
    final IOException bufferedFailure = new IOException("ENOSPC");
    final IOException barrierFailure = new IOException("EIO");
    when(buffered.write(any(ByteBuffer.class), anyLong())).thenThrow(bufferedFailure).thenReturn(8);
    when(writeThrough.write(any(ByteBuffer.class), anyLong())).thenReturn(8).thenThrow(barrierFailure);
    final DurabilityFence fence = DurabilityFence.of(resource);
    final FileChannel guardedBuffered = fence.guard(buffered, false);
    final FileChannel guardedWriteThrough = fence.guard(writeThrough, true);

    // A buffered write that fails is an ordinary failure: the next force is still issued.
    assertSame(bufferedFailure,
        assertThrows(IOException.class, () -> guardedBuffered.write(ByteBuffer.allocate(8), 0L)));
    assertNull(fence.failedBarrier());
    guardedBuffered.force(true);
    verify(buffered, times(1)).force(true);

    assertEquals(8, guardedWriteThrough.write(ByteBuffer.allocate(8), 0L));
    assertNull(fence.failedBarrier());
    assertSame(barrierFailure,
        assertThrows(IOException.class, () -> guardedWriteThrough.write(ByteBuffer.allocate(8), 8L)));
    assertSame(barrierFailure, fence.failedBarrier());

    assertThrows(BarrierRefusedException.class, () -> guardedWriteThrough.write(ByteBuffer.allocate(8), 8L));
    assertThrows(BarrierRefusedException.class, () -> guardedBuffered.force(true));
    verify(writeThrough, times(2)).write(any(ByteBuffer.class), anyLong());
    verify(buffered, times(1)).force(true);
    // A buffered write is no barrier and is not refused by the channel; the engine refuses the commit.
    assertEquals(8, guardedBuffered.write(ByteBuffer.allocate(8), 0L));
  }

  @Test
  void aFatalErrorInABarrierFencesLikeAnIoFailureAndTheFirstFailureStays() throws IOException {
    final Path resource = directory.resolve("resource");
    final FileChannel channel = mock(FileChannel.class);
    final OutOfMemoryError fatal = new OutOfMemoryError("injected");
    doThrow(fatal).when(channel).force(true);
    final DurabilityFence fence = DurabilityFence.of(resource);
    final FileChannel guarded = fence.guard(channel, false);

    assertSame(fatal, assertThrows(OutOfMemoryError.class, () -> guarded.force(true)));
    assertSame(fatal, fence.failedBarrier());

    // An unknown outcome reported afterwards for another reason does not replace the first failure.
    final IllegalStateException later = new IllegalStateException("later");
    final CommitOutcomeUnknownException unknown =
        fence.commitOutcomeUnknown("shop", "orders", 3, 1_700_000_000_000_000L, new UberPage(3), later);
    assertSame(fatal, fence.failedBarrier());
    assertSame(later, unknown.getCause());
    assertSame(fatal, assertThrows(BarrierRefusedException.class, () -> guarded.force(true)).getCause());
  }

  @Test
  void anUnknownOutcomeStopsEveryBarrierAndIsReportedAsTheFirstOne() throws IOException {
    final Path resource = directory.resolve("resource");
    final FileChannel channel = mock(FileChannel.class);
    final DurabilityFence fence = DurabilityFence.of(resource);
    final FileChannel guarded = fence.guard(channel, false);
    assertFalse(fence.isFenced());
    assertNull(fence.unknownOutcome(true));
    assertFalse(fence.isUnknown(0));

    final IllegalStateException cause = new IllegalStateException("hardening failed without a failed barrier");
    final Instant timestamp = Instant.parse("2026-12-24T08:00:00.123456Z");
    final long micros = timestamp.getEpochSecond() * 1_000_000L + timestamp.getNano() / 1_000L;
    final CommitOutcomeUnknownException first =
        fence.commitOutcomeUnknown("shop", "orders", 4, micros, new UberPage(4), cause);
    final CommitOutcomeUnknownException second = fence.commitOutcomeUnknown("shop", "orders", 5, micros + 1L,
        new UberPage(5), new IllegalStateException("later"));

    assertEquals(4, first.getRevision());
    assertEquals(timestamp, first.getCommitTimestamp());
    assertSame(cause, first.getCause());
    assertEquals(4, second.getRevision(), "the first unknown outcome is the one reported");
    assertEquals(timestamp, second.getCommitTimestamp());
    assertSame(cause, second.getCause());
    final CommitOutcomeUnknownException report = fence.unknownOutcome(true);
    assertNotSame(first, report, "each refusal is its own exception");
    assertEquals(4, report.getRevision());
    assertSame(cause, report.getCause());
    assertEquals("shop", report.getDatabaseName());
    assertEquals("orders", report.getResourceName());
    assertTrue(report.isRefusal());
    assertFalse(fence.unknownOutcome(false).isRefusal());
    assertFalse(first.isRefusal(), "the failed commit itself is no refusal");
    assertFalse(second.isRefusal());
    assertTrue(fence.isFenced());
    assertFalse(fence.isUnknown(3), "a revision below the candidate was published before the failure");
    assertTrue(fence.isUnknown(4));
    assertTrue(fence.isUnknown(5));

    // The files are as uncertain as after a failed force: no barrier is issued any more.
    assertSame(cause, assertThrows(BarrierRefusedException.class, () -> guarded.force(true)).getCause());
    verify(channel, times(0)).force(anyBoolean());
  }

  @Test
  void aFenceBelongsToOneResourceAndEndsWhenItIsDiscarded() throws IOException {
    final Path database = directory.resolve("database");
    final Path resource = database.resolve("resources").resolve("a").resolve("data");
    final Path neighbour = database.resolve("resources").resolve("b").resolve("data");
    final FileChannel channel = mock(FileChannel.class);
    final FileChannel neighbourChannel = mock(FileChannel.class);
    doThrow(new IOException("EIO")).when(channel).force(true);
    assertSame(DurabilityFence.of(resource), DurabilityFence.of(resource.resolve("..").resolve("data")));
    assertThrows(IOException.class, () -> DurabilityFence.of(resource).guard(channel, false).force(true));
    DurabilityFence.of(resource).commitOutcomeUnknown("shop", "orders", 1, 0L, new UberPage(1), new IOException("EIO"));

    DurabilityFence.of(neighbour).guard(neighbourChannel, false).force(true);
    verify(neighbourChannel, times(1)).force(true);
    assertFalse(DurabilityFence.of(neighbour).isFenced());
    assertTrue(DurabilityFence.of(resource).isFenced());

    // Removing the neighbour, or a directory beside the database, ends nothing for this resource.
    DurabilityFence.discardUnder(neighbour);
    DurabilityFence.discardUnder(directory.resolve("data"));
    assertTrue(DurabilityFence.of(resource).isFenced());

    // The open database instance ends: the next one starts from the files.
    DurabilityFence.discardUnder(database);
    assertFalse(DurabilityFence.of(resource).isFenced());
    assertNull(DurabilityFence.of(resource).failedBarrier());
    DurabilityFence.of(resource).guard(channel, false).force(false);
    verify(channel, times(1)).force(false);
  }

  /**
   * Clause 3: the published root is there when the fence becomes visible, the first one stays, no
   * holder of a root can change it, it follows a rename, and it is gone with the fence.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theFenceKeepsThePublishedRootUntilItEnds(final boolean truncation) {
    final Path resource = directory.resolve("a").resolve("data");
    final UberPage beacon = new UberPage(9);
    assertSame(beacon, DurabilityFence.openingRoot(resource.getParent(), beacon));
    final DurabilityFence fence = DurabilityFence.of(resource);
    assertSame(beacon, DurabilityFence.openingRoot(resource.getParent(), beacon), "a resource without a failure");
    assertFalse(DurabilityFence.keepsPublishedRoot(resource));

    final UberPage published = new UberPage(4, StoreFeatures.NONE);
    if (truncation) {
      fence.leaveHistoryInDoubt(published, new IOException("injected"));
      fence.leaveHistoryInDoubt(new UberPage(5), new IOException("injected"));
    } else {
      fence.commitOutcomeUnknown("shop", "orders", 4, 0L, published, new IOException("EIO"));
      fence.commitOutcomeUnknown("shop", "orders", 5, 1L, new UberPage(5), new IOException("later"));
    }
    published.addFeatures(StoreFeatures.CONDITIONAL_WRITE_METADATA_FEATURES);
    final UberPage first = DurabilityFence.openingRoot(resource.getParent(), beacon);
    first.addFeatures(StoreFeatures.CONDITIONAL_WRITE_METADATA_FEATURES);
    first.setBootstrap(true);

    final Path moved = directory.resolve("b").resolve("data");
    DurabilityFence.moveUnder(resource.getParent(), moved.getParent());
    assertSame(beacon, DurabilityFence.openingRoot(resource.getParent(), beacon), "the name is free again");
    final UberPage second = DurabilityFence.openingRoot(moved.getParent(), beacon);
    assertNotSame(first, second);
    assertEquals(3, second.getRevisionNumber());
    assertEquals(StoreFeatures.NONE, second.getFeatures());
    assertFalse(second.isBootstrap());
    assertTrue(DurabilityFence.keepsPublishedRoot(moved));

    DurabilityFence.discardUnder(moved.getParent());
    assertSame(beacon, DurabilityFence.openingRoot(moved.getParent(), beacon));
    assertFalse(DurabilityFence.keepsPublishedRoot(moved));
  }

  /**
   * The published root of a fenced resource is found although fences of other resources come and go
   * at the same time: a session that opens in such a moment must not believe the beacons.
   */
  @Test
  void aFenceThatStaysIsNeverMissedWhileOthersComeAndGo() throws InterruptedException {
    final Path staying = directory.resolve("staying");
    final UberPage published = new UberPage(4);
    final UberPage beacon = new UberPage(9);
    DurabilityFence.of(staying.resolve("data")).leaveHistoryInDoubt(published, new IOException("injected"));
    final AtomicBoolean finished = new AtomicBoolean();
    final Thread others = new Thread(() -> {
      try {
        for (int i = 0; i < 20_000; i++) {
          final Path passing = directory.resolve("passing-" + (i & 7));
          DurabilityFence.of(passing.resolve("data")).leaveHistoryInDoubt(published, new IOException("injected"));
          if ((i & 1) == 0) {
            DurabilityFence.moveUnder(passing, directory.resolve("moved"));
          }
          DurabilityFence.discardUnder(passing);
          DurabilityFence.discardUnder(directory.resolve("moved"));
        }
      } finally {
        finished.set(true);
      }
    });
    others.start();
    long opened = 0;
    long missed = 0;
    while (!finished.get() || opened == 0) {
      if (DurabilityFence.openingRoot(staying, beacon).getRevisionNumber() != 3) {
        missed++;
      }
      opened++;
    }
    others.join();
    assertEquals(0, missed, "openings that took the beacons of a fenced resource");
    assertEquals(3, DurabilityFence.openingRoot(staying, beacon).getRevisionNumber());
  }

  /** The number that lets an opening skip the look-up counts each fence with a root exactly once. */
  @Test
  void eachFenceThatKeepsARootIsCountedOnceUntilItHasLeft() {
    final int before = DurabilityFence.keptRoots();
    final Path first = directory.resolve("first").resolve("data");
    final Path second = directory.resolve("second").resolve("data");
    final DurabilityFence healthy = DurabilityFence.of(first);
    assertEquals(before, DurabilityFence.keptRoots(), "a healthy writer keeps no root");
    healthy.leaveHistoryInDoubt(new UberPage(4), new IOException("injected"));
    healthy.leaveHistoryInDoubt(new UberPage(5), new IOException("injected"));
    DurabilityFence.of(second).commitOutcomeUnknown("shop", "orders", 4, 0L, new UberPage(4), new IOException("EIO"));
    assertEquals(before + 2, DurabilityFence.keptRoots());

    DurabilityFence.moveUnder(first, second);
    assertEquals(before + 1, DurabilityFence.keptRoots(), "the fence that was at the target has left");
    DurabilityFence.discardUnder(first);
    assertEquals(before + 1, DurabilityFence.keptRoots(), "nothing is at the old name");
    assertSame(healthy, DurabilityFence.of(second));

    DurabilityFence.discardUnder(second);
    assertEquals(before, DurabilityFence.keptRoots());
    healthy.leaveHistoryInDoubt(new UberPage(4), new IOException("injected"));
    final DurabilityFence ended = DurabilityFence.of(first);
    DurabilityFence.discardUnder(first);
    ended.leaveHistoryInDoubt(new UberPage(4), new IOException("injected"));
    assertEquals(before, DurabilityFence.keptRoots(), "a fence that has left is not counted any more");
  }

  /** A resource whose very first commit is uncertain has published nothing. */
  @Test
  void theFenceOfAFirstCommitKeepsAnEmptyRoot() {
    final Path resource = directory.resolve("a").resolve("data");
    DurabilityFence.of(resource).commitOutcomeUnknown("shop", "orders", 0, 0L, new UberPage(), new IOException("EIO"));
    assertTrue(DurabilityFence.openingRoot(resource.getParent(), new UberPage(1)).isBootstrap());
  }

  @Test
  void aGuardedChannelIsTheWriterChannelItWrapsAndOffersNoWayAroundTheFence() throws IOException {
    final Path resource = Files.createDirectories(directory.resolve("resource"));
    final Path file = resource.resolve("sirix.data");
    final FileChannel channel =
        FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
    final FileChannel guarded = StorageChannels.writerChannel(file, channel, false);
    final byte[] bytes = "committed".getBytes(StandardCharsets.UTF_8);

    assertEquals(bytes.length, guarded.write(ByteBuffer.wrap(bytes), 0L));
    guarded.force(true);
    assertEquals(bytes.length, guarded.size());
    final ByteBuffer read = ByteBuffer.allocate(bytes.length);
    assertEquals(bytes.length, guarded.read(read, 0L));
    assertEquals("committed", new String(read.array(), StandardCharsets.UTF_8));
    assertSame(guarded, guarded.truncate(6L));
    assertEquals(6L, channel.size());

    // Relative I/O, transfers, mappings and locks would reach the file without the fence seeing it.
    final ByteBuffer buffer = ByteBuffer.wrap(bytes);
    final ByteBuffer[] buffers = {buffer};
    assertThrows(UnsupportedOperationException.class, () -> guarded.write(buffer));
    assertThrows(UnsupportedOperationException.class, () -> guarded.write(buffers));
    assertThrows(UnsupportedOperationException.class, () -> guarded.read(buffer));
    assertThrows(UnsupportedOperationException.class, () -> guarded.read(buffers));
    assertThrows(UnsupportedOperationException.class, guarded::position);
    assertThrows(UnsupportedOperationException.class, () -> guarded.position(0L));
    assertThrows(UnsupportedOperationException.class, () -> guarded.transferTo(0L, 1L, channel));
    assertThrows(UnsupportedOperationException.class, () -> guarded.transferFrom(channel, 0L, 1L));
    assertThrows(UnsupportedOperationException.class, () -> guarded.map(FileChannel.MapMode.READ_WRITE, 0L, 1L));
    assertThrows(UnsupportedOperationException.class, () -> guarded.lock(0L, 1L, false));
    assertThrows(UnsupportedOperationException.class, () -> guarded.tryLock(0L, 1L, false));
    assertEquals(6L, Files.size(file), "a refused operation changed the file");

    guarded.close();
    assertFalse(guarded.isOpen());
    assertFalse(channel.isOpen(), "closing the guard closes the channel it wraps");
  }

  /**
   * A writer is bound to the fence of its resource whether or not a storage guarded its channel, and
   * read-ahead advice reaches the channel that has the operating system's descriptor.
   */
  @Test
  void aWriterFindsItsFenceAndAnAdviceItsDescriptorWithAndWithoutAGuard() {
    final Path file = directory.resolve("resource").resolve("sirix.data");
    final FileChannel channel = mock(FileChannel.class);
    final DurabilityFence fence = DurabilityFence.of(directory.resolve("resource"));
    final FileChannel guarded = fence.guard(channel, false);

    assertSame(fence, DurabilityFence.guarding(channel, file));
    assertSame(fence, DurabilityFence.guarding(guarded, file));
    assertSame(channel, DurabilityFence.readAdviceTarget(channel));
    assertSame(channel, DurabilityFence.readAdviceTarget(guarded));
  }

  /**
   * Clause 1: a barrier on a channel that is already closed is never issued, so nothing failed and
   * the next channel of the resource works. An interrupt closes the channel inside a read or a write.
   */
  @Test
  void aClosedChannelIsNoFailedBarrier() throws IOException {
    final Path resource = directory.resolve("resource");
    final DurabilityFence fence = DurabilityFence.of(resource);
    for (final boolean writeThrough : new boolean[] {false, true}) {
      final Path file = Files.createFile(directory.resolve("file-" + writeThrough));
      final FileChannel interrupted = FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE);
      final FileChannel guarded = fence.guard(interrupted, writeThrough);
      Thread.currentThread().interrupt();
      try {
        assertThrows(ClosedByInterruptException.class, () -> guarded.read(ByteBuffer.allocate(8), 0L));
      } finally {
        assertTrue(Thread.interrupted());
      }

      assertFalse(guarded.isOpen(), "a guard is open as long as its channel is");
      assertThrows(ClosedChannelException.class, () -> guarded.force(false));
      assertThrows(ClosedChannelException.class, () -> guarded.write(ByteBuffer.allocate(8), 0L));
      assertNull(fence.failedBarrier(), "no barrier was issued");
    }

    // The channel died before anybody touched the guard: the barrier itself finds out.
    final FileChannel dead = FileChannel.open(directory.resolve("file-true"), StandardOpenOption.WRITE);
    final FileChannel guardedDead = fence.guard(dead, true);
    dead.close();
    assertThrows(ClosedChannelException.class, () -> guardedDead.force(false));
    assertFalse(guardedDead.isOpen());
    assertNull(fence.failedBarrier());

    final FileChannel next = mock(FileChannel.class);
    fence.guard(next, false).force(true);
    verify(next, times(1)).force(true);
  }

  /** TXN-705 clause 1. The next writer must be able to detect and replace either dead channel. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anInterruptedSizeOrTruncationRetiresTheChannelWithoutFailingABarrier(final boolean truncate) throws IOException {
    final DurabilityFence fence = DurabilityFence.of(directory);
    final Path file = Files.writeString(directory.resolve("file"), "data");
    try (final FileChannel guarded = fence.guard(FileChannel.open(file, StandardOpenOption.WRITE), false)) {
      Thread.currentThread().interrupt();
      try {
        if (truncate) {
          assertThrows(ClosedByInterruptException.class, () -> guarded.truncate(0));
        } else {
          assertThrows(ClosedByInterruptException.class, guarded::size);
        }
      } finally {
        assertTrue(Thread.interrupted());
      }
      assertFalse(guarded.isOpen());
      assertNull(fence.failedBarrier());
    }
  }

  /** An interrupt during a buffered write closes the guard; it fails no barrier. */
  @Test
  void anInterruptedBufferedWriteClosesTheGuard() throws IOException {
    final DurabilityFence fence = DurabilityFence.of(directory.resolve("resource"));
    final Path file = Files.createFile(directory.resolve("file"));
    final FileChannel guarded = fence.guard(FileChannel.open(file, StandardOpenOption.WRITE), false);
    Thread.currentThread().interrupt();
    try {
      assertThrows(ClosedByInterruptException.class, () -> guarded.write(ByteBuffer.allocate(8), 0L));
    } finally {
      assertTrue(Thread.interrupted());
    }
    assertFalse(guarded.isOpen());
    assertNull(fence.failedBarrier());
  }

  /**
   * An interrupt while the force runs leaves open whether it was carried out: that barrier failed.
   */
  @Test
  void anInterruptDuringABarrierIsAFailedBarrier() throws IOException {
    final Path file = Files.createFile(directory.resolve("file"));
    final Path[] resources = {directory.resolve("forced"), directory.resolve("written")};
    for (int index = 0; index < resources.length; index++) {
      final boolean force = index == 0;
      final DurabilityFence fence = DurabilityFence.of(resources[index]);
      final FileChannel guarded = fence.guard(FileChannel.open(file, StandardOpenOption.WRITE), true);
      Thread.currentThread().interrupt();
      try {
        assertThrows(ClosedByInterruptException.class, () -> {
          if (force) {
            guarded.force(true);
          } else {
            guarded.write(ByteBuffer.allocate(8), 0L);
          }
        });
      } finally {
        assertTrue(Thread.interrupted());
      }
      assertFalse(guarded.isOpen());
      assertInstanceOf(ClosedByInterruptException.class, fence.failedBarrier());
    }
  }
}
