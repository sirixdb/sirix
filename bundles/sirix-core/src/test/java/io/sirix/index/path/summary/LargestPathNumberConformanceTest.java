package io.sirix.index.path.summary;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.sirix.spec.Verifies;
import java.math.BigInteger;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import org.junit.jupiter.api.DisplayName;

/**
 * An array has one element for each path number, so the largest one is compared with the numbers its
 * tree has room for before the array is made.
 */
@Verifies("FMT-246")
@DisplayName("Conformance: FMT-246 the largest path number has room in its tree")
class LargestPathNumberConformanceTest {

  private static final BigInteger FANOUT = BigInteger.valueOf(1_024);

  /** The largest array a virtual machine makes has a few elements less than the largest int. */
  private static final BigInteger LARGEST_ARRAY = BigInteger.valueOf(Integer.MAX_VALUE - 8);

  @Property
  @Label("it is accepted exactly when the tree has a place for it and an array has room for it")
  void againstPlainArithmetic(@ForAll final long any, @ForAll @IntRange(max = 7) final int levels,
      @ForAll final byte nearby) {
    final BigInteger room = FANOUT.pow(levels + 1);
    final long edge = room.min(LARGEST_ARRAY).longValueExact();
    for (final long largest : new long[] {any, edge + nearby, edge - 1, edge, nearby}) {
      final BigInteger number = BigInteger.valueOf(largest);
      if (number.signum() >= 0 && number.compareTo(room) < 0 && number.compareTo(LARGEST_ARRAY) < 0) {
        assertEquals(largest, PathSummaryReader.largestPathNumber(largest, levels));
      } else {
        final IllegalStateException refusal =
            assertThrows(IllegalStateException.class, () -> PathSummaryReader.largestPathNumber(largest, levels));
        assertTrue(refusal.getMessage().contains("largest path number " + largest), refusal.getMessage());
      }
    }
  }
}
