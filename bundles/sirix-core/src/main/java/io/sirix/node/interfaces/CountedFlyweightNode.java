package io.sirix.node.interfaces;

import java.lang.foreign.MemorySegment;

/**
 * A flyweight record with a descendant-count field: the containers of both data models and the two
 * document roots. Its image depends on the resource's {@code descendantCounts} setting (FMT-501),
 * because the field is present exactly when the resource stores descendant counts. Such a record
 * therefore has one serialized form, the one that carries the setting, and refuses the form without
 * it. Both rules are stated here once for every counted kind.
 */
public interface CountedFlyweightNode extends FlyweightNode {

  /**
   * Refused: a counted record's image depends on the resource's {@code descendantCounts} setting
   * (FMT-501), which this form does not carry. A page serializes through
   * {@link #serializeToHeap(MemorySegment, long, boolean)} with its resource's setting.
   *
   * @throws UnsupportedOperationException always
   */
  @Override
  default int serializeToHeap(final MemorySegment target, final long offset) {
    throw new UnsupportedOperationException(
        "A counted record's image needs the resource's descendantCounts setting: use the three-argument form");
  }

  /**
   * Serialize this record into a page of a resource with the given {@code descendantCounts} setting.
   * A counted kind has no image to fall back on, so it must write this form itself.
   *
   * @param target the target MemorySegment to write to
   * @param offset the absolute byte offset to start writing at
   * @param storeDescendantCount the resource's {@code descendantCounts} setting
   * @return the total number of bytes written
   */
  @Override
  int serializeToHeap(MemorySegment target, long offset, boolean storeDescendantCount);
}
