package io.sirix.index.hot.page;

import io.sirix.spec.Verifies;
import java.util.SplittableRandom;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The kernels of an indirect HOT page against a plain reference (CONV-310): the search over the
 * partial keys for every number of entries and every key width, and the gather of the
 * discriminative bits for every shape of the byte window. The suite runs at the machine's vector
 * width and again in a JVM with 16-byte vectors, so each form a processor can get is held to the
 * same answers.
 */
@Verifies("CONV-310")
final class HOTNodeRoutingPropertyTest {

  @Property(tries = 2000, seed = "14820002")
  void everyFormOfTheGatherReadsTheDiscriminativeBits(@ForAll @IntRange(min = 9, max = 40) final int span,
      @ForAll @IntRange(min = 0, max = 215) final int firstByte, @ForAll final long seed) {
    assertGatherReadsTheDiscriminativeBits(firstByte, span, new SplittableRandom(seed));
  }

  /** Windows on both sides of 16 and 32 bytes, and the last one that a stored position can name. */
  @ParameterizedTest
  @ValueSource(ints = {9, 15, 16, 17, 31, 32, 33, 40})
  void theGatherReadsTheDiscriminativeBitsOfEveryWindow(final int span) {
    for (int seed = 0; seed < 32; seed++) {
      assertGatherReadsTheDiscriminativeBits(seed % 2 == 0
          ? seed
          : 256 - span, span, new SplittableRandom(seed));
    }
  }

  private static void assertGatherReadsTheDiscriminativeBits(final int firstByte, final int span,
      final SplittableRandom random) {
    final int bitCount = random.nextInt(5, 33);
    final int byteCount = random.nextInt(Math.max(2, (bitCount + 7) / 8), Math.min(span, bitCount) + 1);
    final HOTNodeRoutingModel node =
        HOTNodeRoutingModel.random(random, bitCount, random.nextInt(2, 33), firstByte, span, byteCount);
    final HOTIndirectPage page = node.page();
    final HOTIndirectPage copy = new HOTIndirectPage(page);
    // Keys that end before, inside and after the window.
    for (final int length : new int[] {0, firstByte, firstByte + 1, firstByte + span - 1, firstByte + span,
        firstByte + 32, firstByte + span + 32}) {
      final byte[] key = node.randomKey(random, length);
      assertEquals(node.densePartialKey(key), page.computeDensePartialKey(key),
          "bits of a key of " + length + " bytes");
      assertEquals(node.childIndex(key), page.findChildIndex(key), "child of a key of " + length + " bytes");
      assertEquals(node.childIndex(key), copy.findChildIndex(key), "child of the same key in a copy");
    }
  }
}
