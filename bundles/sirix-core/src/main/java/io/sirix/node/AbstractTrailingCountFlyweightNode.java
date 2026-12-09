/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import java.lang.foreign.MemorySegment;

/**
 * Base class of the flyweight records whose descendant-count field is the last field, so that the
 * field ends where the record ends (FMT-501). Bound to a slotted page, the slot directory states
 * the record's length. Bound to a record that lies outside a page, nothing does, and the record
 * keeps the length it was bound with.
 */
public abstract class AbstractTrailingCountFlyweightNode extends AbstractFlyweightNode {

  /**
   * Length of the record while it is bound outside a slotted page, where no slot directory states it;
   * zero while bound to a page. Every {@code bind} of a subclass resets it.
   */
  protected int detachedRecordLength;

  @Override
  public final void bindDetached(final MemorySegment record, final int recordLength, final long nodeKey,
      final int slotIndex) {
    bind(record, 0L, nodeKey, slotIndex);
    this.detachedRecordLength = recordLength;
  }
}
