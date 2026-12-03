/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.MemPoolSeam.PressureProbe;
import io.sirix.cache.MemPoolSeam.PressureRequest;
import io.sirix.cache.RecordingVirtualMemory.Call;
import io.sirix.cache.RecordingVirtualMemory.Failure;
import io.sirix.cache.RecordingVirtualMemory.Kind;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.page.PageReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.mockito.MockedStatic;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

/**
 * MEM step 1 behaviour of the frame transfer that the chapter's planned tests leave open, derived
 * from the same requirements: a transfer stops once the shortfall is covered (MEM-103 "up to the
 * shortfall"), a tie in recycled bytes goes to the smaller class, every transfer starts afresh
 * (MEM-108), the MEM-402 counters and error codes mean what they say, the re-charge advice and the
 * first commit address the slot's own memory (MEM-105, MEM-106), the pressure listener receives the
 * byte shortfall of a non-frame request (MEM-103), and granules up to one bit-set word of slots are
 * returned whole while larger ones stay charged (MEM-104).
 */
@ResourceLock("FrameSlotAllocator.pressureListener")
final class FrameSlotAllocatorFrameTransferTest {

  @Test
  void mem103HotSlotReliefIncludesClassZeroSlotZero() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L);
        MockedStatic<Allocators> allocators = mockStatic(Allocators.class)) {
      allocators.when(Allocators::getInstance).thenReturn(fixture.allocator);
      final MemorySegment backing = fixture.allocator.allocate(4096L);
      // slotCoordinates documents (class << 32) | slot: zero is a valid owned frame.
      assertEquals(0L, fixture.allocator.slotCoordinates(backing));
      final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.PATH, backing, () -> fixture.allocator.release(backing),
          new char[HOTLeafPage.MAX_ENTRIES], 0, 0);
      final ShardedPageCache<HOTLeafPage> cache = new ShardedPageCache<>(16L << 20);
      try {
        cache.put(new PageReference().setKey(1L).revisionCacheKey(1), leaf);
        assertTrue(cache.evictOneFrameOfClass(0));
        assertTrue(leaf.isClosed());
        assertEquals(1L, fixture.allocator.releaseCount(0));
      } finally {
        cache.close();
        leaf.close();
      }
    }
  }

  private static final long KIB = MemPoolFixture.KIB;
  private static final long MIB = MemPoolFixture.MIB;
  private static final int SIXTY_FOUR = 4;

  private static List<Call> releaseRuns(final MemPoolFixture fixture, final int mark) {
    final List<Call> runs = new ArrayList<>();
    for (final Call call : fixture.vm.callsSince(mark)) {
      if (call.kind() == Kind.RELEASE_RUN) {
        runs.add(call);
      }
    }
    return runs;
  }

  @Test
  @DisplayName("MEM-103: a transfer stops once the refund covers the shortfall: a 2 MiB shortfall returns one batch")
  void aTransferStopsAtTheShortfall() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      fixture.releaseAll(fixture.fill(SIXTY_FOUR));
      assertTrue(fixture.reserveNonFrame(2 * MIB));
      assertEquals(2 * MIB, MemPoolSeam.bytesRefunded(fixture.allocator, SIXTY_FOUR));
      assertEquals(32L, MemPoolSeam.returned(fixture.allocator, SIXTY_FOUR));
      assertEquals(32L, MemPoolSeam.slotsReturned(fixture.allocator, SIXTY_FOUR));
      assertEquals(1L, MemPoolSeam.transfers(fixture.allocator, SIXTY_FOUR));
      fixture.assertAccounting("one batch");
    }
  }

  @Test
  @DisplayName("MEM-103: of two classes holding the same recycled bytes, the smaller class is drained first")
  void aTieGoesToTheSmallerClass() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      final List<FrameSlotAllocator.FrameSlot> sixteen = fixture.allocate(2, 128);
      final List<FrameSlotAllocator.FrameSlot> sixtyFour = fixture.allocate(SIXTY_FOUR, 416);
      assertEquals(fixture.frameLimit(), FrameBudgetOracle.chargedFrameBytes(fixture.allocator));
      fixture.releaseAll(sixteen);
      fixture.releaseAll(sixtyFour.subList(0, 32).stream().toList());
      final int mark = fixture.vm.mark();

      assertTrue(fixture.reserveNonFrame(1L));

      final List<Call> runs = releaseRuns(fixture, mark);
      assertEquals(2, runs.get(0).classIdx(), "2 MiB recycled in each: the 16 KiB class goes first");
      assertEquals(0L, MemPoolSeam.transfers(fixture.allocator, SIXTY_FOUR), "one batch covered the byte");
    }
  }

  @Test
  @DisplayName("MEM-402: a transfer counts only for a class that returned slots")
  void aClassWhoseSlotsCannotBeReturnedCountsNoTransfer() {
    try (MemPoolFixture fixture = MemPoolFixture.create(16 * KIB)) {
      // 3 MiB recycled in the 4 KiB class, but every 16 KiB page keeps one owned slot; 1 MiB recycled
      // in the 64 KiB class. The 4 KiB class ranks first and returns nothing.
      final List<FrameSlotAllocator.FrameSlot> small = fixture.allocate(0, 1024);
      final List<FrameSlotAllocator.FrameSlot> large = fixture.allocate(SIXTY_FOUR, 384);
      assertEquals(fixture.frameLimit(), FrameBudgetOracle.chargedFrameBytes(fixture.allocator));
      final List<FrameSlotAllocator.FrameSlot> freeSmall = new ArrayList<>();
      for (final FrameSlotAllocator.FrameSlot slot : small) {
        if (slot.slotIndex() % 4 != 0) {
          freeSmall.add(slot);
        }
      }
      fixture.releaseAll(freeSmall);
      fixture.releaseAll(large.subList(0, 16).stream().toList());

      assertTrue(fixture.reserveNonFrame(1 * MIB));

      assertEquals(0L, MemPoolSeam.returned(fixture.allocator, 0));
      assertEquals(0L, MemPoolSeam.transfers(fixture.allocator, 0), "nothing of the 4 KiB class was returned");
      assertEquals(1L, MemPoolSeam.transfers(fixture.allocator, SIXTY_FOUR));
      assertEquals(16L, MemPoolSeam.returned(fixture.allocator, SIXTY_FOUR));
      fixture.assertAccounting("the mixed transfer");
    }
  }

  @Test
  @DisplayName("MEM-108: a transfer after one that drained a class still returns that class's newly recycled slots")
  void everyTransferStartsAfresh() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      final List<FrameSlotAllocator.FrameSlot> all = fixture.fill(SIXTY_FOUR);
      fixture.releaseAll(all.subList(0, 16).stream().toList());
      assertTrue(fixture.reserveNonFrame(1 * MIB), "the first transfer drains every recycled slot");
      assertEquals(0, fixture.allocator.recycledSlotCount(SIXTY_FOUR));

      fixture.releaseAll(all.subList(100, 116).stream().toList());
      assertTrue(fixture.reserveNonFrame(1 * MIB), "the second transfer finds the slots recycled since");

      assertEquals(32L, MemPoolSeam.returned(fixture.allocator, SIXTY_FOUR));
      assertEquals(2L, MemPoolSeam.transfers(fixture.allocator, SIXTY_FOUR));
      fixture.assertAccounting("two transfers");
    }
  }

  @Test
  @DisplayName("MEM-101: inside a release call the claimed slots are in transfer, and none are afterwards")
  void claimedSlotsAreInTransferDuringTheirReleaseCall() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      fixture.releaseAll(fixture.fill(SIXTY_FOUR).subList(0, 32).stream().toList());
      final List<Long> seen = new ArrayList<>();
      fixture.vm.observeRuns(run -> seen.add(MemPoolSeam.inTransfer(fixture.allocator, SIXTY_FOUR)));

      assertTrue(fixture.reserveNonFrame(2 * MIB));

      assertEquals(List.of(32L), seen, "one contiguous run of 32 claimed slots");
      assertEquals(0L, MemPoolSeam.inTransfer(fixture.allocator, SIXTY_FOUR));
      fixture.assertAccounting("the transfer");
    }
  }

  @Test
  @DisplayName("MEM-105: re-charging every returned slot hands out each returned index once and never an owned one")
  void reChargeHandsOutExactlyTheReturnedSlots() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      final List<FrameSlotAllocator.FrameSlot> all = fixture.fill(SIXTY_FOUR);
      final Set<Integer> owned = new HashSet<>();
      final List<FrameSlotAllocator.FrameSlot> free = new ArrayList<>();
      for (final FrameSlotAllocator.FrameSlot slot : all) {
        if (slot.slotIndex() % 5 == 0) {
          owned.add(slot.slotIndex());
        } else {
          free.add(slot);
        }
      }
      fixture.releaseAll(free);
      final Set<Integer> returned = new HashSet<>();
      fixture.vm.observeRuns(run -> {
        for (long slot = run.firstSlot(); slot < run.firstSlot() + run.slotCount(); slot++) {
          returned.add((int) slot);
        }
      });
      assertTrue(fixture.reserveNonFrame(5 * MIB));
      fixture.refundNonFrame(5 * MIB);
      final long minted = MemPoolSeam.minted(fixture.allocator, SIXTY_FOUR);
      final int recycled = fixture.allocator.recycledSlotCount(SIXTY_FOUR);
      for (int i = 0; i < recycled; i++) {
        assertNotNull(fixture.allocate(SIXTY_FOUR), "the recycled slots come first");
      }

      final Set<Integer> recharged = new HashSet<>();
      for (int i = 0; i < returned.size(); i++) {
        final FrameSlotAllocator.FrameSlot slot = fixture.allocate(SIXTY_FOUR);
        assertNotNull(slot, "re-charge " + i);
        assertTrue(returned.contains(slot.slotIndex()), "a returned slot: " + slot.slotIndex());
        assertFalse(owned.contains(slot.slotIndex()), "never an owned slot");
        assertTrue(recharged.add(slot.slotIndex()), "each returned slot once: " + slot.slotIndex());
      }

      assertEquals(minted, MemPoolSeam.minted(fixture.allocator, SIXTY_FOUR), "nothing was minted");
      assertEquals(0L, MemPoolSeam.returned(fixture.allocator, SIXTY_FOUR));
      assertEquals((long) returned.size(), MemPoolSeam.slotsReturned(fixture.allocator, SIXTY_FOUR),
          "the monotonic count keeps every returned slot");
      fixture.assertAccounting("every slot re-charged");
    }
  }

  @Test
  @DisplayName("MEM-105/106: the re-charge advice and the first commit address exactly the slot's own memory")
  void reChargeAndFirstCommitAddressTheSlot() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      final List<FrameSlotAllocator.FrameSlot> all = fixture.fill(SIXTY_FOUR);
      final long slotBytes = MemPoolFixture.slotSize(SIXTY_FOUR);
      final FrameSlotAllocator.FrameSlot last = all.get(all.size() - 1);
      final List<Call> commits = fixture.vm.callsOf(Kind.COMMIT_FRESH);
      assertEquals(last.segment().address(), commits.get(commits.size() - 1).address(), "the minted slot is committed");
      assertEquals(slotBytes, commits.get(commits.size() - 1).bytes());

      fixture.releaseAll(all.subList(32, 64).stream().toList());
      assertTrue(fixture.reserveNonFrame(2 * MIB));
      fixture.refundNonFrame(2 * MIB);
      final int mark = fixture.vm.mark();
      final long failedBefore = MemPoolSeam.failedReleaseCalls(fixture.allocator, SIXTY_FOUR);

      final FrameSlotAllocator.FrameSlot slot = fixture.allocate(SIXTY_FOUR);

      assertNotNull(slot);
      final List<Call> advice = new ArrayList<>();
      for (final Call call : fixture.vm.callsSince(mark)) {
        if (call.kind() == Kind.RECHARGE) {
          advice.add(call);
        }
      }
      assertEquals(1, advice.size(), "one re-charge advice for the re-charged slot");
      assertEquals(slot.segment().address(), advice.get(0).address());
      assertEquals(slotBytes, advice.get(0).bytes());
      assertEquals(failedBefore, MemPoolSeam.failedReleaseCalls(fixture.allocator, SIXTY_FOUR),
          "successful advice is not a failure");
    }
  }

  @Test
  @DisplayName("MEM-402: a failed release call and failed re-charge advice record the OS error code")
  void failuresRecordTheErrorCode() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      assertEquals(0L, MemPoolSeam.lastReleaseError(fixture.allocator, SIXTY_FOUR), "no failure yet");
      fixture.releaseAll(fixture.fill(SIXTY_FOUR).subList(0, 64).stream().toList());
      fixture.vm.failNextReleaseRuns(1, Failure.RETURN_FAILURE);
      assertTrue(fixture.reserveNonFrame(2 * MIB));
      assertEquals(1L, MemPoolSeam.lastReleaseError(fixture.allocator, SIXTY_FOUR),
          "the fake reports -1: an error without a code is recorded as 1");
      fixture.refundNonFrame(2 * MIB);
      for (int i = 0; i < 32; i++) {
        assertNotNull(fixture.allocate(SIXTY_FOUR), "the recycled slots");
      }
      final long failedBefore = MemPoolSeam.failedReleaseCalls(fixture.allocator, SIXTY_FOUR);
      fixture.vm.failNextRecharges(1, Failure.THROW);

      assertNotNull(fixture.allocate(SIXTY_FOUR), "a throwing re-charge advice does not fail the allocation");

      assertEquals(failedBefore + 1L, MemPoolSeam.failedReleaseCalls(fixture.allocator, SIXTY_FOUR));
      assertEquals(1L, MemPoolSeam.lastReleaseError(fixture.allocator, SIXTY_FOUR));
      fixture.assertAccounting("the failures");
    }
  }

  @Test
  @DisplayName("MEM-107 (a): the out-of-memory message gives the returned and failed counts")
  void theOutOfMemoryMessageCountsReturnedAndFailedSlots() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      fixture.releaseAll(fixture.fill(SIXTY_FOUR).subList(0, 96).stream().toList());
      assertTrue(fixture.reserveNonFrame(2 * MIB), "32 slots are returned");
      fixture.vm.failNextReleaseRuns(Integer.MAX_VALUE, Failure.RETURN_FAILURE);

      final OutOfMemoryError failure =
          assertThrows(OutOfMemoryError.class, () -> fixture.reserveNonFrameMandatory(4 * MIB + 64 * KIB));

      long failed = 0L;
      for (int classIdx = 0; classIdx < FrameSlotAllocator.SIZE_CLASSES.length; classIdx++) {
        failed += MemPoolSeam.failedReleaseCalls(fixture.allocator, classIdx);
      }
      assertTrue(failed > 0L);
      assertTrue(failure.getMessage().contains("returned slots=32"), failure.getMessage());
      assertTrue(failure.getMessage().contains("failed release calls=" + failed), failure.getMessage());
    }
  }

  /**
   * Relief for a request that needs pressure: the listener gives it when the allocator asks, and a
   * fallback thread gives it 300 ms later otherwise. A request that never asks therefore still ends
   * soon, and the test sees who relieved it instead of waiting out the allocator's 10 s bound.
   */
  private static final class Relief implements AutoCloseable {
    private final AtomicBoolean given = new AtomicBoolean();
    private final AtomicBoolean byListener = new AtomicBoolean();
    private final Runnable action;
    private final Thread fallback;

    Relief(final Runnable action) {
      this.action = action;
      this.fallback = new Thread(() -> {
        try {
          Thread.sleep(300L);
        } catch (final InterruptedException interrupted) {
          return;
        }
        if (given.compareAndSet(false, true)) {
          action.run();
        }
      }, "mem-pressure-fallback");
      fallback.setDaemon(true);
      fallback.start();
    }

    /** Called from the pressure listener. */
    void fromListener() {
      if (given.compareAndSet(false, true)) {
        byListener.set(true);
        action.run();
      }
    }

    boolean givenByListener() {
      return byListener.get();
    }

    @Override
    public void close() throws InterruptedException {
      fallback.interrupt();
      fallback.join();
    }
  }

  @Test
  @DisplayName("MEM-103: a refused scratch reservation asks the listener for its byte shortfall before parking")
  void aScratchShortfallReachesTheListenerAsBytes() throws InterruptedException {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L);
        PressureProbe pressure = MemPoolSeam.installPressureProbe()) {
      final List<FrameSlotAllocator.FrameSlot> owned = fixture.fill(SIXTY_FOUR);
      try (Relief relief = new Relief(() -> owned.get(owned.size() - 1).close())) {
        pressure.onPressure(relief::fromListener);

        assertTrue(fixture.reserveNonFrameMandatoryOrFail(64 * KIB));

        assertTrue(relief.givenByListener(), "the reservation asked for pressure");
      }
      final PressureRequest request = PressureRequest.decode(pressure.invocations().get(0));
      assertFalse(request.slotShortfall());
      assertEquals(64 * KIB, request.amount(), "charged - (L - s) with the frames at L");
      assertEquals(-1, request.requestingClass(), "not a frame request");
    }
  }

  @Test
  @DisplayName("MEM-103: a refused oversized allocation asks the listener for its byte shortfall")
  void anOversizedShortfallReachesTheListenerAsBytes() throws InterruptedException {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L);
        PressureProbe pressure = MemPoolSeam.installPressureProbe()) {
      final List<FrameSlotAllocator.FrameSlot> owned = fixture.fill(SIXTY_FOUR);
      final MemorySegment large;
      try (Relief relief = new Relief(() -> {
        for (int i = 1; i <= 8; i++) {
          owned.get(owned.size() - i).close();
        }
      })) {
        pressure.onPressure(relief::fromListener);

        large = fixture.allocator.allocate(512 * KIB);

        assertTrue(relief.givenByListener(), "the allocation asked for pressure");
      }
      assertNotNull(large);
      assertEquals(512 * KIB, PressureRequest.decode(pressure.invocations().get(0)).amount());
      fixture.allocator.release(large);
    }
  }

  @Test
  @DisplayName("MEM-103: a frame refused for bytes asks the listener for a byte shortfall of its class before parking")
  void aFrameByteShortfallReachesTheListener() throws InterruptedException {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L);
        PressureProbe pressure = MemPoolSeam.installPressureProbe()) {
      final List<FrameSlotAllocator.FrameSlot> owned = fixture.fill(6);
      final MemorySegment frame;
      try (Relief relief = new Relief(() -> owned.get(owned.size() - 1).close())) {
        pressure.onPressure(() -> {
          if (!PressureRequest.decode(pressure.invocations().get(pressure.invocations().size() - 1)).slotShortfall()) {
            relief.fromListener();
          }
        });

        frame = fixture.allocator.allocate(64 * KIB);

        assertTrue(relief.givenByListener(), "a byte shortfall was reported");
      }
      final PressureRequest request = PressureRequest.decode(pressure.invocations().get(0));
      assertEquals(SIXTY_FOUR, request.requestingClass());
      assertEquals(64 * KIB, request.amount());
      fixture.allocator.release(frame);
    }
  }

  @Test
  @DisplayName("MEM-103: a frame whose class has no slot left asks the listener for one slot of its class")
  void aFrameSlotShortfallReachesTheListener() throws InterruptedException {
    final RecordingVirtualMemory vm = RecordingVirtualMemory.withOsPageBytes(4096L);
    vm.capClassSlots(SIXTY_FOUR, 8);
    try (MemPoolFixture fixture = MemPoolFixture.create(32 * MIB, vm);
        PressureProbe pressure = MemPoolSeam.installPressureProbe()) {
      final List<FrameSlotAllocator.FrameSlot> owned = fixture.allocate(SIXTY_FOUR, 8);
      final MemorySegment frame;
      try (Relief relief = new Relief(() -> owned.get(owned.size() - 1).close())) {
        pressure.onPressure(() -> {
          if (PressureRequest.decode(pressure.invocations().get(pressure.invocations().size() - 1)).slotShortfall()) {
            relief.fromListener();
          }
        });

        frame = fixture.allocator.allocate(64 * KIB);

        assertTrue(relief.givenByListener(), "a slot shortfall was reported");
      }
      final PressureRequest request = PressureRequest.decode(pressure.invocations().get(0));
      assertEquals(SIXTY_FOUR, request.requestingClass());
      assertEquals(1L, request.amount());
      fixture.allocator.release(frame);
    }
  }

  @Test
  @DisplayName("MEM-104: with 256 KiB pages a 4 KiB class returns whole 64-slot granules")
  void aGranuleOfOneWordOfSlotsIsReturnedWhole() {
    final long page = 256 * KIB;
    try (MemPoolFixture fixture = MemPoolFixture.create(page)) {
      fixture.releaseAll(fixture.fill(0));
      final int mark = fixture.vm.mark();

      assertTrue(fixture.reserveNonFrame(1L));

      final List<Call> runs = releaseRuns(fixture, mark);
      assertFalse(runs.isEmpty());
      for (final Call run : runs) {
        assertEquals(0L, run.address() % page, "page-aligned: " + run);
        assertEquals(0L, run.bytes() % page, "whole pages: " + run);
      }
      assertEquals(512L, MemPoolSeam.returned(fixture.allocator, 0), "one 2 MiB batch");
    }
  }

  @Test
  @DisplayName("MEM-104: a page larger than one word of a class's slots keeps that class charged; others still transfer")
  void aClassWhosePagesSpanMoreThanAWordStaysCharged() {
    try (MemPoolFixture fixture = MemPoolFixture.create(512 * KIB)) {
      final List<FrameSlotAllocator.FrameSlot> small = fixture.allocate(0, 1024);
      final List<FrameSlotAllocator.FrameSlot> large = fixture.allocate(SIXTY_FOUR, 384);
      fixture.releaseAll(small);
      fixture.releaseAll(large.subList(0, 32).stream().toList());

      assertTrue(fixture.reserveNonFrame(1 * MIB));

      assertEquals(0L, MemPoolSeam.returned(fixture.allocator, 0), "128-slot granules are never claimed");
      assertEquals(1024, fixture.allocator.recycledSlotCount(0));
      assertTrue(MemPoolSeam.returned(fixture.allocator, SIXTY_FOUR) > 0L);
      fixture.assertAccounting("the large-page transfer");
    }
  }

  @Test
  @DisplayName("MEM-104 worst case: with the test switch on, a released slot is returned to the OS at once and re-charged")
  void theWorstCaseSwitchReturnsEveryReleasedSlot() {
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L)) {
      final FrameSlotAllocator.FrameSlot slot = fixture.allocate(SIXTY_FOUR);
      MemPoolSeam.releaseEverythingOnRelease(true);
      try {
        fixture.release(slot);
        assertEquals(1L, MemPoolSeam.returned(fixture.allocator, SIXTY_FOUR), "returned at its release");
        assertEquals(0, fixture.allocator.recycledSlotCount(SIXTY_FOUR));
      } finally {
        MemPoolSeam.releaseEverythingOnRelease(false);
      }
      final FrameSlotAllocator.FrameSlot again = fixture.allocate(SIXTY_FOUR);
      assertEquals(slot.slotIndex(), again.slotIndex(), "the returned slot is re-charged, nothing minted");
      fixture.assertAccounting("the worst case");
    }
  }

  @Test
  @DisplayName("MEM-107 (a)/MEM-402: an exhausted frame request waits, dumps the transfer counters and names them in its error")
  void anExhaustedFrameRequestReportsTheTransferState() {
    final PrintStream originalErr = System.err;
    final ByteArrayOutputStream dump = new ByteArrayOutputStream();
    try (MemPoolFixture fixture = MemPoolFixture.create(4096L);
        PressureProbe pressure = MemPoolSeam.installPressureProbe()) {
      fixture.fill(SIXTY_FOUR);
      System.setErr(new PrintStream(dump, true, StandardCharsets.UTF_8));
      final OutOfMemoryError failure;
      try {
        failure = assertThrows(OutOfMemoryError.class, () -> fixture.allocator.allocate(4096L));
      } finally {
        System.setErr(originalErr);
      }

      final Matcher waited = Pattern.compile("after (\\d+) ms of retry").matcher(failure.getMessage());
      assertTrue(waited.find(), failure.getMessage());
      final long millis = Long.parseLong(waited.group(1));
      assertTrue(millis >= 10_000L && millis < 10_100L, "the 10 s wait bound: " + millis + " ms");
      assertTrue(failure.getMessage().startsWith("FrameSlotAllocator: size class 0 exhausted for 4096 bytes"),
          failure.getMessage());
      assertTrue(failure.getMessage().endsWith("(returned slots=0, failed release calls=0)"), failure.getMessage());
      assertTrue(pressure.fired() > 1, "pressure was asked for on every round");
      final String state = dump.toString(StandardCharsets.UTF_8);
      assertTrue(state.contains("=== FrameSlotAllocator state at OOM ==="), state);
      assertTrue(state.contains("returned=0  transfers=0  slotsReturned=0"), state);
    }
  }
}
