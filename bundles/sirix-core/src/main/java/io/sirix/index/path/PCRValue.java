package io.sirix.index.path;

import it.unimi.dsi.fastutil.longs.LongSet;

public class PCRValue {
  private final long maxPCR;

  private final LongSet pcrs;

  private final boolean nameRepeated;

  private PCRValue(final long maxPCR, final LongSet pcrs, final boolean nameRepeated) {
    this.maxPCR = maxPCR;
    this.pcrs = pcrs;
    this.nameRepeated = nameRepeated;
  }

  public static PCRValue getInstance(final long maxPCR, final LongSet pcrs) {
    return new PCRValue(maxPCR, pcrs, false);
  }

  /**
   * @param maxPCR the highest key of a path class
   * @param pcrs the path classes
   * @param nameRepeated whether an object may have a name on the way to one of them twice
   */
  public static PCRValue getInstance(final long maxPCR, final LongSet pcrs, final boolean nameRepeated) {
    return new PCRValue(maxPCR, pcrs, nameRepeated);
  }

  public static PCRValue getEmptyInstance() {
    return new PCRValue(0, LongSet.of(), false);
  }

  public long getMaxPCR() {
    return maxPCR;
  }

  public LongSet getPCRs() {
    return pcrs;
  }

  /**
   * Whether an object may have a name on the way to one of the path classes twice, so that a node of
   * these classes need not be one that a query sees (QRY-940).
   */
  public boolean isNameRepeated() {
    return nameRepeated;
  }
}
