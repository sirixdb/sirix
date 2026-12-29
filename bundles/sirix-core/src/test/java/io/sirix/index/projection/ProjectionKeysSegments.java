package io.sirix.index.projection;

/**
 * Looks into the KEYS segment of a row group for tests that see the segment without its descriptor.
 */
public final class ProjectionKeysSegments {

  /** The magic number, version and kind every segment starts with. */
  private static final int HEADER_BYTES = Integer.BYTES + 2;

  private ProjectionKeysSegments() {}

  /**
   * How the segment stores the order labels of its rows: a negative {@code ORDER_LABEL_MARKER}, or 0
   * for offsets and plain bytes.
   *
   * <p>
   * The segment does not say how many rows it has; the right number is the one that consumes it
   * exactly.
   */
  public static int orderLabelMarker(final byte[] segment) {
    for (int rows = 1; rows <= ProjectionIndexRowGroupPage.MAX_ROWS; rows++) {
      final ProjectionIndexRowGroupCodec.Cursor in = new ProjectionIndexRowGroupCodec.Cursor(segment, HEADER_BYTES);
      try {
        in.skip(2 * Long.BYTES);
        ProjectionIndexRowGroupCodec.decodeRecordKeys(in, rows);
        if (in.readByte() == ProjectionIndexRowGroupPage.ORDER_EXCEPTIONS_DENSE) {
          in.skip((rows + 63 >>> 6) * Long.BYTES);
        }
        final int marker = new ProjectionIndexRowGroupCodec.Cursor(segment, in.position()).readInt();
        ProjectionIndexRowGroupCodec.decodeOrderLabelLane(in, rows);
        if (in.position() == segment.length) {
          return Math.min(marker, 0);
        }
      } catch (final IllegalStateException | IndexOutOfBoundsException wrongNumber) {
        // The next number of rows.
      }
    }
    throw new IllegalStateException("Not a KEYS segment");
  }
}
