/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.utils;

import jdk.incubator.vector.ByteVector;

/**
 * The vector width of this processor, for kernels that pin a species (CONV-310). A pinned species
 * reports the same lane count on every machine, so its {@code length()} cannot choose the form of a
 * kernel: where the processor's vectors are narrower, the pinned one runs in the Vector API's Java
 * code, which allocates several objects per operation. The preferred species follows the processor.
 *
 * <p>
 * A native image is compiled for the processor its {@code -march} names, and there the preferred
 * species follows that target. Keep this class out of {@code --initialize-at-build-time}: at build
 * time the preferred species is the one of the machine that builds the image.
 */
public final class NativeVectors {

  /** Whether vectors of 256 bits are native; a constant for the JIT, so the other form is no code. */
  public static final boolean WIDTH_256 = covers(ByteVector.SPECIES_PREFERRED.vectorBitSize(), 256);

  private NativeVectors() {}

  /**
   * Whether a processor with vectors of {@code nativeBits} runs a species of {@code pinnedBits}
   * natively.
   */
  static boolean covers(final int nativeBits, final int pinnedBits) {
    return nativeBits >= pinnedBits;
  }
}
