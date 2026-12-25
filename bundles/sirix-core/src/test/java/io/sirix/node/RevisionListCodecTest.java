/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.node;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

/** The scratch buffer of the encoder of packed histories. */
@Verifies("FMT-241")
final class RevisionListCodecTest {

  /** A commit writes many lists, so an encode allocates only when no list before was as long. */
  @Test
  void theBufferGrowsForALongerListOnly() {
    final RevisionListCodec codec = RevisionListCodec.ofThread();
    final int[] list = new int[5_000];
    for (int i = 0; i < list.length; i++) {
      list[i] = i * 400_000;
    }
    final byte[] small = codec.bytes();
    codec.encode(new int[] {1, 2, 3});
    assertSame(small, codec.bytes());
    final int length = codec.encode(list);
    final byte[] grown = codec.bytes();
    assertNotSame(small, grown);
    assertArrayEquals(list,
        RevisionListCodec.decode(MemorySegment.ofArray(Arrays.copyOf(grown, length + RevisionListCodec.SLACK)), 0,
            length));
    codec.encode(list);
    assertSame(grown, codec.bytes());
  }
}
