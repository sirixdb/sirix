package io.sirix.index.path.summary;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.RoaringBitmap;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-246 for the four parts of the statistics of a path that have a length in front of them. */
@Verifies("FMT-246")
final class PathStatsLengthsConformanceTest {

  private static final byte[] SMALLEST = {'a', 'a', 'a', 'b'};
  private static final byte[] LARGEST = {'z', 'z', 'z', 'y', 'x'};

  @Test
  @DisplayName("the four lengths of the statistics of a path are compared with the bytes behind them")
  void lengths() {
    final PathStats stats = new PathStats();
    stats.count = 2;
    stats.minBytes = SMALLEST;
    stats.maxBytes = LARGEST;
    stats.hll = new HyperLogLogSketch();
    stats.setPageKeys(RoaringBitmap.bitmapOf(4, 9));
    final byte[] image;
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      stats.writeTo(sink);
      image = sink.toByteArray();
    }

    int text = 0;
    while (image[text] != 'a') {
      text++;
    }
    final int smallest = text - Integer.BYTES;
    final int largest = text + SMALLEST.length;
    final int sketch = largest + Integer.BYTES + LARGEST.length;
    // Two flags, the fraction of the sum and three more flags stand between the sketch and the bitmap.
    final int bitmap = sketch + Integer.BYTES + number(image, sketch) + 2 + Double.BYTES + 3;
    assertEquals(image.length, bitmap + Integer.BYTES + number(image, bitmap));
    final PathStats read = PathStats.readFrom(Bytes.wrapForRead(image));
    assertArrayEquals(SMALLEST, read.minBytes);
    assertArrayEquals(LARGEST, read.maxBytes);

    refuseEach(image, smallest, "smallest or largest text");
    refuseEach(image, largest, "smallest or largest text");
    refuseEach(image, sketch, "distinct-value sketch");
    refuseEach(image, bitmap, "page-key bitmap");
  }

  /** The number -1 says that the part is not there; every other negative one is damage. */
  private static void refuseEach(final byte[] image, final int position, final String field) {
    final int remaining = image.length - position - Integer.BYTES;
    for (final int wrong : new int[] {remaining + 1, Integer.MAX_VALUE, -2, Integer.MIN_VALUE}) {
      final byte[] changed = image.clone();
      ByteBuffer.wrap(changed).order(ByteOrder.LITTLE_ENDIAN).putInt(position, wrong);
      final IllegalStateException refusal =
          assertThrows(IllegalStateException.class, () -> PathStats.readFrom(Bytes.wrapForRead(changed)));
      assertTrue(refusal.getMessage().contains("size of its " + field), refusal.getMessage());
    }
  }

  private static int number(final byte[] image, final int position) {
    return ByteBuffer.wrap(image).order(ByteOrder.LITTLE_ENDIAN).getInt(position);
  }
}
