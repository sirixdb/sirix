/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.cache;

import io.sirix.cache.FrameSlotAllocator.ChunkedAtomicLongArray;
import io.sirix.cache.RecordingVirtualMemory.Kind;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;

final class FrameSlotAllocatorFailureRollbackTest {
  private static final long BUDGET = 32L * 1024 * 1024;

  @Test
  void mem101And109FailedVersionMaterializationRefundsAdmissionWithoutMinting() {
    final RecordingVirtualMemory vm = RecordingVirtualMemory.withOsPageBytes(4096L);
    final OutOfMemoryError failure = new OutOfMemoryError("version metadata allocation failed");
    try (MockedConstruction<ChunkedAtomicLongArray> ignored = mockConstruction(ChunkedAtomicLongArray.class,
        (versions, context) -> doThrow(failure).when(versions).ensureChunk(anyInt()))) {
      final FrameSlotAllocator allocator = new FrameSlotAllocator(BUDGET, vm.virtualMemory());
      try {
        assertSame(failure, assertThrows(OutOfMemoryError.class, () -> allocator.allocateSlot(4096L)));
        assertEquals(0L, allocator.mintedSlotCount(0));
        assertEquals(0L, allocator.getActiveMemoryBytes());
        assertEquals(0L, allocator.getPhysicalMemoryBytes());
        assertEquals(0L, allocator.nonExecutionCommittedBytes());
        assertEquals(0, vm.callsOf(Kind.COMMIT_FRESH).size());
      } finally {
        allocator.shutdown();
      }
      assertEquals(0L, allocator.getPhysicalMemoryBytes());
      assertEquals(7, vm.callsOf(Kind.RELEASE_REGION).size());
    }
  }

  @Test
  void mem109TransferPreparationFailureReleasesEveryReservedRegion() {
    final RecordingVirtualMemory vm = RecordingVirtualMemory.withOsPageBytes(4096L);
    final VirtualMemory failing = mock(VirtualMemory.class, delegatesTo(vm.virtualMemory()));
    final OutOfMemoryError failure = new OutOfMemoryError("transfer metadata allocation failed");
    doThrow(failure).when(failing).osPageBytes();

    assertSame(failure, assertThrows(OutOfMemoryError.class, () -> new FrameSlotAllocator(BUDGET, failing)));

    assertEquals(7, vm.callsOf(Kind.RESERVE).size());
    assertEquals(7, vm.callsOf(Kind.RELEASE_REGION).size());
    assertEquals(0, vm.callsAfterRegionsReleased());
  }
}
