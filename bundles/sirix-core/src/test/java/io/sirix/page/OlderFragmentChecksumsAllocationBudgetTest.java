/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.io.PageHasher;
import io.sirix.node.ByteArrayBytesIn;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.MemorySegmentBytesOut;
import io.sirix.page.OlderFragmentChecksumsWireTest.Kind;
import io.sirix.page.interfaces.Page;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * What the checksums of older fragments allocate: nothing to write, to step over and to compare
 * their number; one array for each page that is read and for each new version of a page. Also checks
 * the borrowed-buffer overflow checksum.
 */
@Isolated
@Verifies("FMT-249")
final class OlderFragmentChecksumsAllocationBudgetTest {

  private static final int OPERATIONS = 512;

  @Test
  void writingAndCheckingAListAllocatesNothing() throws Exception {
    final PageReference reference = reference(7);
    final long[] checksums = checksums(7);
    try (Page page = Kind.HOT_LEAF.page(); MemorySegmentBytesOut sink = new MemorySegmentBytesOut(1 << 10)) {
      ((HOTLeafPage) page).setOlderFragmentChecksums(checksums);
      final int bytes = 1 + 7 * Long.BYTES;
      ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "write and check of a checksum list", OPERATIONS, 3,
          new ZeroAllocationBudget.Workload() {
            @Override
            public long run(final int operations, final int plantedObjects) {
              long written = 0;
              for (int i = 0; i < operations; i++) {
                sink.clear();
                OlderFragmentChecksums.requireStorable(reference, page);
                OlderFragmentChecksums.write(sink, checksums);
                written += sink.writePosition();
                OlderFragmentChecksums.requireOfHead(reference, checksums);
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return written;
            }

            @Override
            public void verify(final int operations, final long result) {
              assertEquals((long) bytes * operations, result);
            }
          });
    }
  }

  @Test
  void verifyingOverflowChecksumOfBorrowedDirectBufferAllocatesNothing() throws Exception {
    final byte[] payload = "123456789".getBytes(StandardCharsets.US_ASCII);
    final ByteBuffer buffer = ByteBuffer.allocateDirect(64);
    buffer.position(16).put(payload).position(16).limit(16 + payload.length);
    assertEquals(0xe3069283L, PageHasher.computeOverflowChecksum(buffer));
    ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "borrowed overflow checksum", OPERATIONS, 3,
        new ZeroAllocationBudget.Workload() {
          @Override
          public long run(final int operations, final int plantedObjects) {
            long sum = 0;
            for (int i = 0; i < operations; i++) {
              sum += PageHasher.computeOverflowChecksum(buffer);
              if (i < plantedObjects) {
                ZeroAllocationBudget.plant();
              }
            }
            return sum;
          }

          @Override
          public void verify(final int operations, final long result) {
            assertEquals(0xe3069283L * operations, result);
            assertEquals(16, buffer.position());
            assertEquals(16 + payload.length, buffer.limit());
          }
        });
  }

  @Test
  void aNewVersionOfAPageAllocatesOneArray() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    for (final int older : new int[] {1, 2, 7, 255}) {
      final PageReference reference = reference(older);
      reference.setKey(reference.getPageFragments().getFirst().key());
      reference.setHash(99);
      final long[] ofHead = older == 1
          ? null
          : checksums(older - 1);
      assertEquals(arrayBytes(older), bytesOf(() -> OlderFragmentChecksums.ofSuccessor(reference, ofHead)),
          older + " older fragments");
      assertEquals(older, OlderFragmentChecksums.ofSuccessor(reference, ofHead).length);
    }
  }

  @ParameterizedTest
  @EnumSource(Kind.class)
  void aPageThatIsReadAllocatesOneArrayForItsList(final Kind kind) throws IOException {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final long plain = bytesOf(new Decode(image(kind, null)));
    for (final int older : new int[] {1, 2, 7, 255}) {
      assertEquals(arrayBytes(older), bytesOf(new Decode(image(kind, checksums(older)))) - plain,
          kind + " with " + older + " older fragments");
    }
  }

  /**
   * A commit copies each index leaf that it changes. The map of the side pages is made once, in its
   * final size, and a leaf with up to two side pages has room for them without another map.
   */
  @Test
  void aCopyOfAnIndexLeafMakesItsSideMapOnce() {
    ZeroAllocationBudget.checkLane(Lane.NO_TOP_TIER);
    final long without = copyBytes(0);
    final long perSidePage = copyBytes(1) - without;
    assertEquals(2 * perSidePage, copyBytes(2) - without);
    for (final int sidePages : new int[] {3, 17, 100}) {
      assertEquals(sidePages * perSidePage + bytesOf(() -> new Long2ObjectOpenHashMap<PageReference>(sidePages)),
          copyBytes(sidePages) - without, sidePages + " side pages");
    }
  }

  private static long copyBytes(final int sidePages) {
    try (HOTLeafPage leaf = new HOTLeafPage(42, 4, IndexType.PROJECTION)) {
      for (int i = 0; i < sidePages; i++) {
        leaf.setPageReference(1L << 16 | i, new PageReference().setKey(4_096L + 8L * i));
      }
      return bytesOf(() -> {
        try (HOTLeafPage copy = leaf.copyForRevision(5)) {
          return copy;
        }
      });
    }
  }

  private static long arrayBytes(final int checksums) {
    return 16 + (long) checksums * Long.BYTES;
  }

  @FunctionalInterface
  private interface Operation {
    Object run();
  }

  private record Decode(byte[] image) implements Operation {
    @Override
    public Object run() {
      try (Page page =
          new PagePersister().deserializePage(UNSALTED, new ByteArrayBytesIn(image), SerializationType.DATA)) {
        return page;
      } catch (final IOException e) {
        throw new AssertionError(e);
      }
    }
  }

  /**
   * What an operation allocates: a longer window against a shorter one, without what the counter
   * needs itself.
   */
  private static long bytesOf(final Operation operation) {
    final long bytes = leastOfWindows(operation, 2 * OPERATIONS) - leastOfWindows(operation, OPERATIONS);
    assertEquals(0, bytes % OPERATIONS, "every operation allocates the same");
    return bytes / OPERATIONS;
  }

  private static long leastOfWindows(final Operation operation, final int operations) {
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int window = 0; window < 6; window++) {
      final long before = ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread);
      for (int i = 0; i < operations; i++) {
        operation.run();
      }
      least = Math.min(least, ZeroAllocationBudget.counter().getThreadAllocatedBytes(thread) - before);
    }
    return least;
  }

  private static byte[] image(final Kind kind, final long[] checksums) throws IOException {
    try (Page page = kind.page()) {
      if (page instanceof HOTLeafPage leaf) {
        leaf.setOlderFragmentChecksums(checksums);
      } else {
        ((KeyValueLeafPage) page).setOlderFragmentChecksums(checksums);
      }
      final BytesOut<?> sink = Bytes.elasticHeapByteBuffer();
      new PagePersister().serializePage(UNSALTED, sink, page, SerializationType.DATA);
      final byte[] image = sink.toByteArray();
      try (Page read =
          new PagePersister().deserializePage(UNSALTED, new ByteArrayBytesIn(image), SerializationType.DATA)) {
        assertArrayEquals(checksums, read.getOlderFragmentChecksums());
      }
      return image;
    }
  }

  private static PageReference reference(final int older) {
    final PageReference reference = new PageReference().setKey(8L * 1_000);
    for (int i = 1; i <= older; i++) {
      reference.addPageFragment(new PageFragmentKeyImpl(1_000 - i, 8L * (1_000 - i)));
    }
    assertEquals(older, List.copyOf(reference.getPageFragments()).size());
    return reference;
  }

  private static long[] checksums(final int count) {
    final long[] checksums = new long[count];
    for (int i = 0; i < count; i++) {
      checksums[i] = 0x9E3779B97F4A7C15L * (i + 1);
    }
    return checksums;
  }
}
