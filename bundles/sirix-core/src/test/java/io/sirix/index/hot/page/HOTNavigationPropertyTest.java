package io.sirix.index.hot.page;

import io.sirix.index.IndexType;
import io.sirix.page.PageReference;
import io.sirix.spec.Verifies;
import java.lang.foreign.Arena;
import java.util.Arrays;
import java.util.SplittableRandom;
import java.util.TreeSet;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** HOT specification §§2.6 and 3.2.2. The reference examines individual bits and whole keys. */
@Verifies("CONV-310")
final class HOTNavigationPropertyTest {
  @Test
  void firstEqualityOtherwiseHighestSubsetIncludingNoMatch() {
    for (int size = 2; size <= 4; size++) {
      final int[] partials = new int[size];
      final PageReference[] children = new PageReference[size];
      Arrays.setAll(children, ignored -> new PageReference());
      for (int pattern = 0; pattern < 1 << (size * 2); pattern++) {
        for (int i = 0; i < size; i++) {
          partials[i] = (pattern >>> (2 * i)) & 3;
        }
        final HOTIndirectPage page = HOTIndirectPage.createSpanNode(1, 1, 0, 3L << 56, partials, children, 0);
        for (int dense = 0; dense < 4; dense++) {
          int expected = -1;
          for (int i = 0; i < size; i++) {
            if ((partials[i] & dense) == partials[i]) {
              expected = i;
            }
            if (partials[i] == dense) {
              break;
            }
          }
          assertEquals(expected, page.findChildIndex(new byte[] {(byte) dense}));
        }
      }
    }
  }

  @Test
  void fixedHighBitKeepsItsSignificance() {
    for (int bit = 1; bit <= 32; bit++) {
      final HOTIndirectPage page = node(Long.MIN_VALUE | (1L << bit));
      assertEquals(2, page.computeDensePartialKey(new byte[] {(byte) 0x80}));
    }
  }

  @Test
  void everyByteUnderEveryNonemptyByteMask() {
    for (int mask = 1; mask <= 255; mask++) {
      final HOTIndirectPage page = node((long) mask << 56);
      for (int value = 0; value <= 255; value++) {
        checkNode(page, new byte[] {(byte) value}, (long) mask << 56);
      }
    }
  }

  @Property(tries = 1000, seed = "20261227")
  void separatedBitsAndZeroPaddedWords(@ForAll final long seed) {
    final SplittableRandom random = new SplittableRandom(seed);
    final byte[] key = new byte[random.nextInt(10)];
    random.nextBytes(key);
    for (final long mask : new long[] {random.nextLong() | 1, 0xAAAAAAAAAAAAAAAAL, -1L, Long.MIN_VALUE}) {
      checkNode(node(mask), key, mask);
    }
  }

  private static HOTIndirectPage node(final long mask) {
    return HOTIndirectPage.createSpanNode(1, 1, 0, mask, new int[] {0, 1},
        new PageReference[] {new PageReference(), new PageReference()}, 0);
  }

  private static void checkNode(final HOTIndirectPage page, final byte[] key, final long mask) {
    int dense = 0;
    for (int bit = 0; bit < Long.SIZE; bit++) {
      if ((mask & (Long.MIN_VALUE >>> bit)) != 0) {
        final int value = bit / 8 < key.length
            ? key[bit / 8]
            : 0;
        dense = (dense << 1) | ((value >>> (7 - bit % 8)) & 1);
      }
    }
    assertEquals(dense, page.computeDensePartialKey(key));
    assertEquals(dense & 1, page.findChildIndex(key));
  }

  @Test
  void everySubsetOfEightKeys() {
    for (int subset = 0; subset < 256; subset++) {
      final TreeSet<byte[]> keys = new TreeSet<>(Arrays::compareUnsigned);
      for (int i = 0; i < 8; i++) {
        if ((subset & (1 << i)) != 0) {
          keys.add(new byte[] {(byte) (i * 32)});
        }
      }
      checkLeaf(keys, new byte[0]);
    }
  }

  @Test
  void equalLeadingWordsLeaveLengthAndTailToDecideTheSlot() {
    final byte[] prefix = {1, 2, 3};
    final TreeSet<byte[]> keys = new TreeSet<>(Arrays::compareUnsigned);
    keys.add(new byte[] {1, 2, 3, 0});
    for (int length = 7; length <= 18; length++) {
      final byte[] key = Arrays.copyOf(prefix, prefix.length + length);
      Arrays.fill(key, prefix.length, key.length, (byte) 0x80);
      keys.add(key);
    }
    checkLeaf(keys, prefix);
  }

  @Property(tries = 200, seed = "27122026")
  void sharedPrefixAndVariableLengthSuffixes(@ForAll final long seed) {
    final SplittableRandom random = new SplittableRandom(seed);
    final byte[] prefix = new byte[random.nextInt(80)];
    random.nextBytes(prefix);
    final TreeSet<byte[]> keys = new TreeSet<>(Arrays::compareUnsigned);
    final int count = random.nextInt(2, 65);
    while (keys.size() < count) {
      final byte[] key = new byte[prefix.length + random.nextInt(1, 23)];
      random.nextBytes(key);
      System.arraycopy(prefix, 0, key, 0, prefix.length);
      keys.add(key);
    }
    checkLeaf(keys, prefix);
  }

  private static void checkLeaf(final TreeSet<byte[]> keys, final byte[] prefix) {
    try (Arena arena = Arena.ofConfined();
        HOTLeafPage page = new HOTLeafPage(1, 1, IndexType.PROJECTION, arena.allocate(HOTLeafPage.DEFAULT_SIZE), null,
            new char[HOTLeafPage.MAX_ENTRIES], 0, 0)) {
      final byte[][] sorted = keys.toArray(byte[][]::new);
      for (int i = 0; i < sorted.length; i++) {
        assertTrue(page.put(sorted[i], new byte[] {1}));
        assertEquals(i, page.findEntry(sorted[i]));
      }
      final char[] offsets = new char[HOTLeafPage.MAX_ENTRIES];
      for (int i = 0; i < sorted.length; i++) {
        offsets[i] = (char) page.getSlotOffset(i);
      }
      try (HOTLeafPage decoded = new HOTLeafPage(1, 1, IndexType.PROJECTION, page.slots(), null, offsets, sorted.length,
          page.getUsedSlotsSize(), page.getCommonPrefix(), page.getCommonPrefixLen())) {
        verifyLeaf(decoded, sorted, prefix);
      }
      verifyLeaf(page, sorted, prefix);
    }
  }

  private static void verifyLeaf(final HOTLeafPage page, final byte[][] sorted, final byte[] prefix) {
    for (final byte[] key : sorted) {
      assertEquals(Arrays.binarySearch(sorted, key, Arrays::compareUnsigned), page.findEntry(key));
      if (key.length > prefix.length) {
        final byte[] tail = Arrays.copyOf(key, key.length + Long.BYTES);
        tail[key.length - 1] ^= 1;
        Arrays.fill(tail, key.length, tail.length, (byte) 0xFF);
        final byte[] logical = Arrays.copyOf(tail, key.length);
        assertEquals(Arrays.binarySearch(sorted, logical, Arrays::compareUnsigned), page.findEntry(tail, key.length));
      }
    }
    final byte[] probe = Arrays.copyOf(prefix, prefix.length + 3);
    Arrays.fill(probe, prefix.length, probe.length, (byte) 0xFF);
    for (int value = 0; value < 256; value++) {
      probe[prefix.length] = (byte) value;
      final byte[] key = Arrays.copyOf(probe, prefix.length + 1);
      assertEquals(Arrays.binarySearch(sorted, key, Arrays::compareUnsigned), page.findEntry(probe, key.length));
    }
    for (int length = 0; length <= prefix.length; length++) {
      assertEquals(-1, page.findEntry(probe, length));
    }
  }
}
