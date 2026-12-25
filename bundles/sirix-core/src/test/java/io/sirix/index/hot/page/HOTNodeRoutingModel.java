package io.sirix.index.hot.page;

import io.sirix.page.PageReference;
import java.util.Arrays;
import java.util.BitSet;
import java.util.SplittableRandom;

/**
 * One HOT node as its definition states it, and the plain reference for the routing of a key: read
 * the node's discriminative bits from the key one at a time, then take the child whose partial key
 * is equal, or else the last child whose partial key is a subset. It uses no vector, no machine
 * word and no code of the engine, so it can judge every form of the engine's kernels.
 *
 * @param bits the discriminative bits as absolute key-bit positions, most significant first
 * @param partials one partial key per child, distinct, in unsigned order, the first one zero
 */
record HOTNodeRoutingModel(int[] bits, int[] partials) {
  /**
   * A node of {@code entries} children over {@code bitCount} discriminative bits. They lie in
   * {@code byteCount} of the {@code span} key bytes from {@code firstByte} on, at least one in each,
   * the first and the last of the span included.
   */
  static HOTNodeRoutingModel random(final SplittableRandom random, final int bitCount, final int entries,
      final int firstByte, final int span, final int byteCount) {
    if (byteCount < Math.min(span, 2) || byteCount > Math.min(span, bitCount) || bitCount > 8 * byteCount
        || entries > 1L << bitCount) {
      throw new IllegalArgumentException("no such node");
    }
    final BitSet keyBytes = new BitSet();
    keyBytes.set(firstByte);
    keyBytes.set(firstByte + span - 1);
    while (keyBytes.cardinality() < byteCount) {
      keyBytes.set(firstByte + random.nextInt(span));
    }
    final int[] positions = keyBytes.stream().toArray();
    final BitSet chosen = new BitSet();
    for (final int position : positions) {
      chosen.set(position * 8 + random.nextInt(8));
    }
    while (chosen.cardinality() < bitCount) {
      chosen.set(positions[random.nextInt(byteCount)] * 8 + random.nextInt(8));
    }
    // Drawn as unsigned values below 2^bitCount; zero is the first child of every HOT node.
    final long[] drawn = new long[entries];
    for (int size = 1; size < entries;) {
      final long candidate = random.nextLong(1L << bitCount);
      if (Arrays.stream(drawn, 0, size).noneMatch(partial -> partial == candidate)) {
        drawn[size++] = candidate;
      }
    }
    Arrays.sort(drawn);
    return new HOTNodeRoutingModel(chosen.stream().toArray(),
        Arrays.stream(drawn).mapToInt(partial -> (int) partial).toArray());
  }

  /** The engine's page for this node; its layout and key width follow from the bits. */
  HOTIndirectPage page() {
    final PageReference[] children = new PageReference[partials.length];
    for (int child = 0; child < children.length; child++) {
      children[child] = new PageReference();
      children[child].setKey(child + 1);
    }
    return HOTIndirectPage.createFoldedNode(1, 1, 1, bits, bits.length, partials, children, children.length,
        new int[32]);
  }

  /** The discriminative bits of {@code key}, most significant first; a missing byte reads as zero. */
  int densePartialKey(final byte[] key) {
    int dense = 0;
    for (final int bit : bits) {
      final int keyByte = bit / 8 < key.length
          ? key[bit / 8]
          : 0;
      dense = dense << 1 | keyByte >> 7 - bit % 8 & 1;
    }
    return dense;
  }

  /** The child {@code key} belongs to. */
  int childIndex(final byte[] key) {
    final int dense = densePartialKey(key);
    int last = HOTIndirectPage.NOT_FOUND;
    for (int child = 0; child < partials.length; child++) {
      if (partials[child] == dense) {
        return child;
      }
      if ((partials[child] & ~dense) == 0) {
        last = child;
      }
    }
    return last;
  }

  /**
   * A key of {@code length} random bytes, half of them made to hit one of the node's partial keys.
   */
  byte[] randomKey(final SplittableRandom random, final int length) {
    final byte[] key = new byte[length];
    random.nextBytes(key);
    if (random.nextBoolean()) {
      final int partial = partials[random.nextInt(partials.length)];
      for (int i = 0; i < bits.length; i++) {
        final int at = bits[i] / 8;
        if (at < length) {
          final int flag = 0x80 >>> bits[i] % 8;
          key[at] = (byte) ((partial >>> bits.length - 1 - i & 1) == 0
              ? key[at] & ~flag
              : key[at] | flag);
        }
      }
    }
    return key;
  }
}
