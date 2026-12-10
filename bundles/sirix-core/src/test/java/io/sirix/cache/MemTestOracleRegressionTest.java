/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.RecordingVirtualMemory.Failure;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class MemTestOracleRegressionTest {

  /** One reusable small scratch capacity: a returned buffer of this size stays mapped and charged. */
  private static final long SMALL_SCRATCH_BYTES = 128L * 1024L;

  @ParameterizedTest
  @ValueSource(longs = {0x5A5A_C3C3_1234_5678L, 0x5A5A_C3C3_1234_5679L, 0x5A5A_C3C3_1234_567AL})
  @DisplayName("MEM-106 oracle accepts the last pattern and zeros, and rejects foreign bytes")
  void releasedContentsAreComparedToTheLastWrittenPattern(final long lastWritten) {
    try (Arena arena = Arena.ofConfined()) {
      final MemorySegment words = arena.allocate(4L * Long.BYTES);
      words.set(ValueLayout.JAVA_LONG, 0L, 0L);
      words.set(ValueLayout.JAVA_LONG, Long.BYTES, lastWritten);
      words.set(ValueLayout.JAVA_LONG, 2L * Long.BYTES, lastWritten);
      words.set(ValueLayout.JAVA_LONG, 3L * Long.BYTES, -1L);
      assertArrayEquals(new long[] {1L, 2L, 1L}, PlatformReleaseSemanticsTest.classify(words, lastWritten));
    }
  }

  @Test
  @DisplayName("MEM-107 oracle rejects calls to a released region while another region stays live")
  void releasedTargetsAreRejectedBeforeAllRegionsAreReleased() {
    final RecordingVirtualMemory recording = RecordingVirtualMemory.withOsPageBytes(4096L);
    recording.withoutMapping();
    final VirtualMemory vm = recording.virtualMemory();
    final MemorySegment first = vm.reserve(65536L);
    final MemorySegment second = vm.reserve(65536L);
    vm.release(first);
    final MemorySegment stale = first.asSlice(0L, 4096L);
    assertThrows(AssertionError.class, () -> vm.commitFresh(stale));
    assertThrows(AssertionError.class, () -> vm.populate(stale));
    assertThrows(AssertionError.class, () -> vm.release(first));
    assertEquals(3, recording.callsAfterRegionsReleased());
    assertDoesNotThrow(() -> vm.commitFresh(second.asSlice(0L, 4096L)));
    assertDoesNotThrow(() -> vm.populate(second.asSlice(0L, 4096L)));
    vm.release(second);
    assertEquals(3, recording.callsAfterRegionsReleased());
  }

  @ParameterizedTest
  @ValueSource(longs = {16384L, 65536L})
  @DisplayName("MEM-104 recording boundary simulates release and recharge for its reported page geometry")
  void simulatedPrimitivesPreserveBytesAndHonorInjectedFailures(final long pageBytes) throws Throwable {
    final RecordingVirtualMemory recording = RecordingVirtualMemory.withOsPageBytes(pageBytes);
    final VirtualMemory vm = recording.virtualMemory();
    final MemorySegment region = vm.reserve(3L * pageBytes);
    final MemorySegment run = region.asSlice(pageBytes, pageBytes);
    final byte[] expected = new byte[(int) pageBytes];
    Arrays.fill(expected, (byte) 0x5A);
    try {
      vm.commitFresh(region);
      run.copyFrom(MemorySegment.ofArray(expected));
      assertTrue(invokePrimitive(recording, MemPlatformSeam.RELEASE_RUN, run));
      assertTrue(invokePrimitive(recording, MemPlatformSeam.RECHARGE, run));
      assertArrayEquals(expected, run.toArray(ValueLayout.JAVA_BYTE), "simulated OS calls touch no bytes");
      for (final Failure mode : Failure.values()) {
        recording.failNextReleaseRuns(1, mode);
        recording.failNextRecharges(1, mode);
        if (mode == Failure.RETURN_FAILURE) {
          assertFalse(invokePrimitive(recording, MemPlatformSeam.RELEASE_RUN, run));
          assertFalse(invokePrimitive(recording, MemPlatformSeam.RECHARGE, run));
        } else {
          assertThrows(IllegalStateException.class, () -> invokePrimitive(recording, MemPlatformSeam.RELEASE_RUN, run));
          assertThrows(IllegalStateException.class, () -> invokePrimitive(recording, MemPlatformSeam.RECHARGE, run));
        }
        assertArrayEquals(expected, run.toArray(ValueLayout.JAVA_BYTE), "injected failures touch no bytes");
      }
    } finally {
      vm.release(region);
    }
    assertThrows(AssertionError.class, () -> invokePrimitive(recording, MemPlatformSeam.RELEASE_RUN, run));
    assertThrows(AssertionError.class, () -> invokePrimitive(recording, MemPlatformSeam.RECHARGE, run));
    assertEquals(2, recording.callsAfterRegionsReleased());
  }

  @Test
  @DisplayName("MEM-301 oracle cannot pay a pool account with another owner's charge")
  void unrelatedChargesCannotCoverThePoolAccount() {
    assertThrows(AssertionError.class,
        () -> CompactImageAccountTest.assertPoolChargeCoverage(65536L, 65536L, 4096L, "owned frames"));
    assertThrows(AssertionError.class,
        () -> CompactImageAccountTest.assertPoolChargeCoverage(73728L, 73728L, 4096L, "frames and scratch"));
    assertDoesNotThrow(
        () -> CompactImageAccountTest.assertPoolChargeCoverage(73728L, 65536L, 4096L, "separate pool reservation"));
    assertDoesNotThrow(
        () -> CompactImageAccountTest.assertPoolChargeCoverage(73728L, 65536L, 8192L, "fully used pool reservation"));
  }

  @Test
  @DisplayName("MEM-301 oracle keeps its pool account exact across a small scratch lease's borrow and return")
  void poolAccountIsNotMovedByAReturnedScratchBuffer() {
    final FrameSlotAllocator allocator = new FrameSlotAllocator(32L * 1024L * 1024L);
    try {
      final long poolBefore = CompactImageAccountTest.poolCommittedBytes(allocator);
      final long idleSmallBefore = allocator.scratch().unchargedIdleSmallBytes();
      try (ScratchLease lease = new ScratchLease(allocator).acquire(SMALL_SCRATCH_BYTES, ScratchUse.READ)) {
        assertTrue(lease.segment().byteSize() >= SMALL_SCRATCH_BYTES, "the borrow holds the bytes it asked for");
        assertEquals(poolBefore, CompactImageAccountTest.poolCommittedBytes(allocator),
            "a lent scratch buffer is charged to the allocator and subtracted from the pool's own charge");
      }
      // The allocator keeps the returned buffer mapped and charged for its next borrower, and counts
      // it as an idle small buffer: a subtraction of that gauge would move the pool's charge by the
      // buffer's size, with no pool allocation behind the change.
      assertEquals(idleSmallBefore + SMALL_SCRATCH_BYTES, allocator.scratch().unchargedIdleSmallBytes(),
          "the returned buffer stays resident in the idle gauge");
      assertEquals(poolBefore, CompactImageAccountTest.poolCommittedBytes(allocator),
          "returning the lease leaves the pool's own charge where it was");
      allocator.scratch().reclaimAllIdle();
      assertEquals(poolBefore, CompactImageAccountTest.poolCommittedBytes(allocator),
          "unmapping the returned buffer refunds exactly its charge");
    } finally {
      allocator.shutdown();
    }
  }

  @Test
  @DisplayName("MEM-302 oracle rejects mapped slabs that shrink before shutdown")
  void idleSlabsMayNotShrinkBeforeShutdown() {
    assertDoesNotThrow(() -> CompactImageAccountTest.assertSlabsNeverShrink(8192L, 8192L, "a release"));
    assertDoesNotThrow(() -> CompactImageAccountTest.assertSlabsNeverShrink(8192L, 16384L, "a lease"));
    assertThrows(AssertionError.class,
        () -> CompactImageAccountTest.assertSlabsNeverShrink(16384L, 4096L, "a later decode"));
  }

  @Test
  @DisplayName("MEM-301 reservation headroom may fund metadata while mapped slabs stay charged")
  void reservationHeadroomMayPayForMetadata() {
    final long unit = 1024L * 1024L;
    final long nonPool = 3L * unit;
    final long committed = nonPool + 2L * unit;
    assertDoesNotThrow(
        () -> CompactImageAccountTest.assertPoolChargeCoverage(committed, nonPool, unit + 4096L, "initial metadata"));
    assertDoesNotThrow(() -> CompactImageAccountTest.assertSlabsNeverShrink(unit, unit, "metadata growth"));
    assertDoesNotThrow(() -> CompactImageAccountTest.assertPoolChargeCoverage(committed, nonPool, unit + 8192L,
        "metadata growth within the reservation"));
    assertThrows(AssertionError.class, () -> CompactImageAccountTest.assertPoolChargeCoverage(committed - unit, nonPool,
        unit + 8192L, "slab commitment incorrectly refunded"));
  }

  @Test
  @DisplayName("MEM-106 (5) oracle rejects a no-op re-charge of resident backing and always requires the first touch")
  void rechargeOracleSeparatesAdviceAccountingFromFirstTouch() {
    final long run = 4L * 1024L * 1024L;
    final long released = 100L * run;
    assertDoesNotThrow(
        () -> PlatformReleaseSemanticsTest.assertRechargeFootprint(released, released + run, released + run, run, true),
        "advice restores the resident pages' footprint, the touch keeps it");
    assertThrows(AssertionError.class,
        () -> PlatformReleaseSemanticsTest.assertRechargeFootprint(released, released, released + run, run, true),
        "a no-op re-charge of resident backing is rejected");
    assertDoesNotThrow(
        () -> PlatformReleaseSemanticsTest.assertRechargeFootprint(released, released, released + run, run, false),
        "with reclaimed backing only the first touch can raise the footprint");
    assertDoesNotThrow(
        () -> PlatformReleaseSemanticsTest.assertRechargeFootprint(released, released - run / 4L,
            released + run * 3L / 4L, run, false),
        "unrelated memory may be released before reclaimed backing is touched");
    assertDoesNotThrow(() -> PlatformReleaseSemanticsTest.assertRechargeFootprint(released, released + run,
        released + run * 3L / 4L, run, true),
        "unrelated memory may be released after advice while both required deltas still hold");
    assertThrows(AssertionError.class,
        () -> PlatformReleaseSemanticsTest.assertRechargeFootprint(released, released, released, run, false),
        "a footprint that never rises fails MEM-106's first-touch contract");
    assertThrows(AssertionError.class, () -> PlatformReleaseSemanticsTest.assertRechargeFootprint(released,
        released + run, released + run / 4L, run, true), "an insufficient first-touch delta is rejected");
  }

  @Test
  @DisplayName("MEM-106 (5) release oracle tolerates unrelated process memory and rejects a partial or no-op release")
  void releaseOracleBoundsUnrelatedFootprintGrowth() {
    final long run = 4L * 1024L * 1024L;
    final long page = 16L * 1024L;
    final long populated = 100L * run;
    final long allowance = 512L * 1024L;
    assertDoesNotThrow(() -> PlatformReleaseSemanticsTest.assertReleaseFootprint(populated, populated - run, run),
        "a release that returns exactly the run passes");
    // Measured on macOS CI (run 47573652236): another thread grew the process by two pages while the
    // release ran, so a complete release lowered the footprint by 4161536 bytes.
    assertDoesNotThrow(
        () -> PlatformReleaseSemanticsTest.assertReleaseFootprint(populated, populated - run + 2L * page, run),
        "two pages of unrelated growth during a complete release pass");
    assertDoesNotThrow(
        () -> PlatformReleaseSemanticsTest.assertReleaseFootprint(populated, populated - run + allowance, run),
        "growth up to MEM-106 (5)'s documented eighth of the 4 MiB run, 524288 bytes, passes");
    assertThrows(AssertionError.class,
        () -> PlatformReleaseSemanticsTest.assertReleaseFootprint(populated, populated - run + allowance + page, run),
        "one page beyond the documented 524288-byte allowance is rejected");
    assertThrows(AssertionError.class,
        () -> PlatformReleaseSemanticsTest.assertReleaseFootprint(populated, populated - run / 2L, run),
        "a release that returns half of the run is rejected");
    assertThrows(AssertionError.class,
        () -> PlatformReleaseSemanticsTest.assertReleaseFootprint(populated, populated, run),
        "a no-op release is rejected");
  }

  private static boolean invokePrimitive(final RecordingVirtualMemory recording, final String operation,
      final MemorySegment run) throws Throwable {
    final Method method = ReleasePrimitives.class.getMethod(operation, MemorySegment.class);
    return (boolean) Proxy.getInvocationHandler(recording.virtualMemory())
                          .invoke(recording.virtualMemory(), method, new Object[] {run});
  }

  private interface ReleasePrimitives {
    boolean releaseRun(MemorySegment run);

    boolean recharge(MemorySegment run);
  }
}
