package io.sirix.index.hot.page;

import io.sirix.page.PageReference;
import jdk.incubator.vector.ByteVector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.SplittableRandom;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Phaser;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class HOTGatherPublicationTest {
  /**
   * The vector gather reads one window of 32 key bytes (HOT specification section 2.6.1): a page gets
   * a shuffle if its discriminative bits lie in such a window, wherever that begins in the key, and
   * the processor has a vector of that size (CONV-310).
   */
  @ParameterizedTest
  @CsvSource({"0, 9, 1", "0, 32, 1", "0, 33, 0", "100, 32, 1", "100, 33, 0", "224, 32, 1"})
  void aPageGetsAShuffleWhereOneVectorCoversItsWindow(final int firstByte, final int span, final int shuffles) {
    final boolean isNative = ByteVector.SPECIES_PREFERRED.vectorBitSize() >= 256;
    final HOTNodeRoutingModel node =
        HOTNodeRoutingModel.random(new SplittableRandom(firstByte + span), 4, 4, firstByte, span, 3);
    final long before = HOTIndirectPage.gatherConstructionCount();
    node.page();
    assertEquals(isNative
        ? shuffles
        : 0, HOTIndirectPage.gatherConstructionCount() - before);
  }

  @Test
  void concurrentFirstReadersSeeCompleteGatherState() throws Exception {
    final int readers = 4;
    final long constructionsBefore = HOTIndirectPage.gatherConstructionCount();
    final HOTIndirectPage[] pages = new HOTIndirectPage[512];
    for (int round = 0; round < pages.length; round++) {
      final PageReference[] children = new PageReference[4];
      for (int child = 0; child < children.length; child++) {
        children[child] = new PageReference();
        children[child].setKey(child + 1);
      }
      pages[round] = HOTIndirectPage.createSpanNodeMultiMask(round + 1, 1, new byte[] {0, 10},
          new long[] {(0x10L << 56) | (0x04L << 48)}, 2, new int[] {0, 1, 2, 3}, children, 1, (short) 3);
    }

    // Eager construction: every multi-mask page built its shuffle before it existed anywhere else,
    // copies of an unchanged layout share it, and no lookup builds anything. A processor with
    // narrower vectors gathers without one, so it builds none (CONV-310).
    final long built = HOTIndirectPage.gatherConstructionCount() - constructionsBefore;
    assertEquals(ByteVector.SPECIES_PREFERRED.vectorBitSize() >= 256
        ? pages.length
        : 0, built, "one shuffle per created multi-mask page, and none without 256-bit vectors");
    final HOTIndirectPage[] copies = new HOTIndirectPage[pages.length];
    for (int round = 0; round < pages.length; round++) {
      copies[round] = round % 2 == 0
          ? new HOTIndirectPage(pages[round])
          : pages[round].copyWithNewPageKey(100_000L + round, 2);
    }
    assertEquals(built, HOTIndirectPage.gatherConstructionCount() - constructionsBefore,
        "copy-on-write copies share the immutable gather state");
    final Phaser firstRead = new Phaser(readers);
    try (var executor = Executors.newFixedThreadPool(readers)) {
      final Future<?>[] results = new Future<?>[readers];
      for (int reader = 0; reader < readers; reader++) {
        final int expected = reader;
        results[reader] = executor.submit(() -> {
          final byte[] key = new byte[11];
          key[0] = (byte) ((expected & 2) == 0
              ? 0
              : 0x10);
          key[10] = (byte) ((expected & 1) == 0
              ? 0
              : 0x04);
          try {
            for (int round = 0; round < pages.length; round++) {
              // Every round races the first read of a fresh, shared immutable page and its copy.
              if (firstRead.arriveAndAwaitAdvance() < 0) {
                return;
              }
              assertEquals(expected, pages[round].computeDensePartialKey(key));
              assertEquals(expected, copies[round].computeDensePartialKey(key));
            }
          } catch (final RuntimeException | Error failure) {
            firstRead.forceTermination();
            throw failure;
          }
        });
      }
      for (final Future<?> result : results) {
        result.get();
      }
    }
    assertEquals(built, HOTIndirectPage.gatherConstructionCount() - constructionsBefore,
        "lookups never construct gather state");
  }
}
