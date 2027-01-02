package io.sirix.index.hot;

import io.sirix.index.IndexType;
import io.sirix.index.hot.page.HOTLeafPage;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-290: the bytes of a long posting list, its limits and its refusals. */
@Verifies("FMT-290")
final class PackedGapsConformanceTest {

  private static final HexFormat HEX = HexFormat.of();

  /** Three blocks: 0, 2, 4, 7 with gaps of 2 and 3; 1,000 alone; 2,000 and 65,535 with a gap of 63,535. */
  private static final String PINNED = "01" + "0600" + "ffff" // tag, 7 ordinals, last
      + "00000c00" + "e8031000" + "d0071300" // first ordinals and distances
      + "03010204" // 3 gaps, width 1, least 2, bits 0 0 1
      + "000000" // one ordinal
      + "0100aff003"; // 1 gap, width 0, least 63,535

  private static final char[] PINNED_KEYS = {0, 2, 4, 7, 1_000, 2_000, 65_535};

  private static byte[] stored(final char... keys) {
    final byte[] target = new byte[PackedGaps.bufferLength(keys.length)];
    return Arrays.copyOf(target, PackedGaps.write(keys, 0, keys.length, target, 0));
  }

  private static char[] every(final int gap, final int count) {
    final char[] keys = new char[count];
    for (int i = 0; i < count; i++) {
      keys[i] = (char) (i * gap);
    }
    return keys;
  }

  private static char[] read(final byte[] list) {
    final char[] keys = new char[PackedGaps.count(list, 0)];
    assertEquals(keys.length, PackedGaps.read(list, 0, list.length, keys, 0));
    return keys;
  }

  @Test
  @DisplayName("FMT-290: the pinned bytes of packed gaps, with blocks that this writer would not cut")
  void readsThePinnedBytes() {
    final byte[] list = HEX.parseHex(PINNED);
    assertArrayEquals(PINNED_KEYS, read(list));
    assertEquals(65_535, PackedGaps.last(list, 0, list.length));
    int next = 0;
    for (int key = 0; key < 1 << 16; key++) {
      final boolean there = next < PINNED_KEYS.length && PINNED_KEYS[next] == key;
      assertEquals(there, PackedGaps.contains(list, 0, list.length, key), "ordinal " + key);
      if (there) {
        next++;
      }
    }
    PackedGaps.requireWhole(list, 0, list.length, new char[PackedGaps.MAX_BLOCK]);
    PackedGaps.requireDirectory(list, 0, list.length);
  }

  @Test
  @DisplayName("FMT-290: the writer stores 65 ordinals with one gap in 12 bytes")
  void writesThePinnedBytes() {
    assertEquals("01" + "4000" + "c000" + "00000400" + "400003", HEX.formatHex(stored(every(3, 65))));
  }

  @Test
  @DisplayName("FMT-290: a second block begins after 128 ordinals")
  void writerFillsBlocksOf128() {
    assertEquals("01" + "8000" + "8000" + "00000800" + "80000b00" + "7f0001" + "000000",
        HEX.formatHex(stored(every(1, 129))));
  }

  @Test
  @DisplayName("FMT-290: the bitmap where packed gaps are longer")
  void writesABitmap() {
    // Gaps of 1 and 200 in turn cost a byte each; only all 65,536 gaps together pass the bitmap, so they are mixed.
    final char[] keys = new char[40_000];
    int key = 1;
    for (int i = 0; i < keys.length; i++) {
      keys[i] = (char) key;
      key += i % 3 == 0
          ? 2
          : i % 128 == 64
              ? 9
              : 1;
    }
    final byte[] list = stored(keys);
    assertEquals(3 + keys[keys.length - 1] / 8 + 1, list.length);
    assertEquals(PackedGaps.BITMAP_FORMAT, list[0]);
    assertEquals("3f9c", HEX.formatHex(list, 1, 3));
    for (final char present : keys) {
      assertEquals(1, list[3 + present / 8] >>> present % 8 & 1);
    }
    assertArrayEquals(keys, read(list));
    assertEquals(keys[keys.length - 1], PackedGaps.last(list, 0, list.length));
  }

  @ParameterizedTest(name = "FMT-290: {1} ordinals with a gap of {0}")
  @CsvSource({"1, 1", "1, 65", "1, 1000", "1, 65536", "2, 32768", "15, 4369", "65535, 2", "1009, 65", "127, 300", "128, 300",
      "16383, 4", "16384, 4"})
  void limitsAreStoredAndRead(final int gap, final int count) {
    final char[] keys = every(gap, count);
    final byte[] list = stored(keys);
    assertTrue(list.length <= PackedGaps.MAX_LENGTH);
    assertArrayEquals(keys, read(list));
    assertArrayEquals(keys, readInParts(list));
    assertEquals(count, PackedGaps.size(list, list.length));
    PackedGaps.requireWhole(list, 0, list.length, new char[PackedGaps.MAX_BLOCK]);
  }

  @ParameterizedTest(name = "FMT-290: the buffer for {0} ordinals has room for the widest gaps, and no more than that")
  @ValueSource(ints = {1, 65, 127, 128, 129, 1_000, 65_536})
  void theBufferHasTheSizeOfTheWidestGaps(final int count) {
    final int blocks = (count + 127) / 128;
    final int buffer = PackedGaps.bufferLength(count);
    assertTrue(buffer <= 5 + blocks * (4 + 2 + 3) + 2 * count + 8, "no more than 16 bits for each gap");
    assertTrue(buffer <= 8_195 + 4 + 2 + 3 + 256 + 8, "no more than a bitmap and one block");
    final char[] keys = every(1, count);
    if (count < 65_536) {
      keys[count - 1] = 65_535;
    }
    final byte[] list = new byte[buffer];
    final int length = PackedGaps.write(keys, 0, count, list, 0);
    assertArrayEquals(keys, read(Arrays.copyOf(list, length)));
  }

  @Test
  @DisplayName("FMT-290: a long list counts two bytes for each ordinal and 59 more, but not more than 8,195")
  void countsTwoBytesForEachOrdinal() {
    for (final int count : new int[] {65, 99, 128, 255, 256, 257, 400, 1_000, 4_067, 4_068, 4_069, 65_536}) {
      final byte[] list = stored(every(1, count));
      assertWeight(Math.min(59 + 2 * count, 8_195), list);
    }
    assertWeight(59 + 32, HEX.parseHex("020f00ffff"));
    assertWeight(10, HEX.parseHex("00010000000000000001"));
    assertWeight(1, HEX.parseHex("fe"));
  }

  private static void assertWeight(final int expected, final byte[] value) {
    assertEquals(expected, PackedGaps.weight(value, value.length));
    final HOTLeafPage leaf = new HOTLeafPage(1L, 1, IndexType.CAS);
    try {
      assertTrue(leaf.put(new byte[] {1}, value));
      assertEquals(expected, PackedGaps.weight(leaf, leaf.valueRef(0)));
    } finally {
      leaf.close();
    }
  }

  /** Where a part of {@link #PINNED} is damaged, and the byte that is put there. */
  @ParameterizedTest(name = "FMT-290: refuse byte {0} = {1}: {2}")
  @CsvSource({"0, 3, an unknown tag", "0, 0, the tag of a plain posting", "1, 5, a count below the ordinals",
      "1, 7, a count above the ordinals", "2, 1, a count far above the ordinals", "3, 254, another last ordinal",
      "7, 0, no block", "7, 13, a distance that is no multiple of an entry", "7, 8, a directory that is too short",
      "7, 16, a directory that is too long", "14, 3, a first ordinal below the block before", "11, 17, a distance behind the end of the block before",
      "11, 15, a distance in front of the end of the block before", "17, 4, more gaps than the block has",
      "18, 17, a width above 16", "18, -1, a negative width", "18, 16, a block behind the value",
      "19, 0, a least gap of 0", "19, -128, a least gap that goes on into the bits", "23, 1, a least gap without a gap",
      "21, 1, a gap that the block has no bytes for", "26, -80, an ordinal above 65,535",
      "28, 4, a least gap above 65,535", "28, 0, a least gap that is not in its shortest form",
      "28, -125, a least gap behind the value"})
  void damagedFieldsAreRefused(final int at, final int value, final String what) {
    final byte[] list = HEX.parseHex(PINNED);
    list[at] = (byte) value;
    assertRefused(list, what);
  }

  @ParameterizedTest(name = "FMT-290: a count refuses byte {0} = {1}")
  @CsvSource({"0, 3", "7, 0", "7, 13", "7, 16", "7, 32", "15, 8", "15, 24", "15, 25", "1, 7"})
  void aCountRefusesADamagedHead(final int at, final int value) {
    final byte[] list = HEX.parseHex(PINNED);
    list[at] = (byte) value;
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.size(list, list.length));
  }

  @ParameterizedTest(name = "FMT-290: a least gap of {0} bytes with a zero behind them is refused")
  @CsvSource({"1, 01030005010000080000010c000100af00010005", "2, 01020000400000080000400c000100aff0000000"})
  void aLeastGapHasItsShortestForm(final int bytes, final String list) {
    // All other fields agree with the gap that the bytes without the zero would say.
    assertRefused(HEX.parseHex(list), "a gap of " + bytes + " bytes");
  }

  /** What a message has to name. The bytes are those of {@link #PINNED}. */
  @ParameterizedTest(name = "FMT-290: the refusal of byte {0} = {1} says: {2}")
  @CsvSource({"11, 17, 'the directory contradicts block 1'", "15, 24, 'the directory contradicts block 2'",
      "18, 17, 'a block of 3 gaps with width 17'", "4, 1, 'its blocks hold 7 keys up to 65535 in 29 bytes'",
      "0, 9, 'a head of 29 bytes'", "7, 13, 'a directory of 13 bytes in 29'"})
  void aRefusalNamesThePart(final int at, final int value, final String message) {
    final byte[] list = HEX.parseHex(PINNED);
    assertEquals(29, list.length);
    list[at] = (byte) value;
    final var refused = assertThrows(IllegalArgumentException.class,
        () -> PackedGaps.read(list, 0, list.length, new char[1 << 16], 0));
    assertEquals("Malformed list of packed gaps: " + message, refused.getMessage());
  }

  private static String refusalOf(final Executable executable) {
    return assertThrows(IllegalArgumentException.class, executable).getMessage();
  }

  private static byte[] pinnedWith(final int at, final int value) {
    final byte[] list = HEX.parseHex(PINNED);
    list[at] = (byte) value;
    return list;
  }

  private static int change(final byte[] list, final int shortest, final int key, final boolean removal) {
    return PackedGaps.change(list, 0, list.length, new char[] {(char) key}, new boolean[] {removal}, 1,
        new byte[PackedGaps.BUFFER_LENGTH], new char[PackedGaps.SCRATCH_LENGTH], shortest);
  }

  /** The blocks of {@link #PINNED} begin 12, 16 and 19 bytes behind the start of the directory; it ends at 24. */
  @ParameterizedTest(name = "FMT-290: a change of {2} refuses byte {0} = {1}: {3}")
  @CsvSource({"11, 17, 1001, a block of 0 gaps of at least 1 with width 0 ends behind it", "11, 12, 1001, blocks from 12 to 12",
      "15, 25, 65534, blocks from 12 to 25", "15, 24, 65534, a block begins 0 bytes before the end",
      "18, 17, 1, a block of 3 gaps with width 17", "11, 17, 1, the directory contradicts block 1"})
  void aChangeRefusesADamagedList(final int at, final int value, final int key, final String message) {
    final byte[] list = pinnedWith(at, value);
    assertEquals("Malformed list of packed gaps: " + message, refusalOf(() -> change(list, 0, key, false)));
  }

  @Test
  @DisplayName("FMT-290: refusals name places from the start of a list, wherever it lies")
  void placesAreThoseOfTheList() {
    final byte[] behind = Arrays.copyOf(HEX.parseHex(PINNED), 30);
    assertEquals("Malformed list of packed gaps: 1 bytes behind its last block",
        refusalOf(() -> change(behind, 0, 65_534, false)));
    final byte[] shifted = new byte[7 + 29];
    System.arraycopy(pinnedWith(1, 7), 0, shifted, 7, 29);
    assertEquals("Malformed list of packed gaps: its blocks hold 7 keys up to 65535 in 29 bytes",
        refusalOf(() -> PackedGaps.read(shifted, 7, 29, new char[256], 0)));
    final byte[] last = pinnedWith(15, 22);
    assertEquals("Malformed list of packed gaps: a block begins 2 bytes before the end",
        refusalOf(() -> PackedGaps.contains(last, 0, last.length, 2_001)));
    final byte[] first = pinnedWith(11, 8);
    assertEquals("Malformed list of packed gaps: block 1 begins in the directory",
        refusalOf(() -> PackedGaps.contains(first, 0, first.length, 1_001)));
  }

  @Test
  @DisplayName("FMT-290: a zero byte behind a least gap is refused although the next block goes on as if it were packed bits")
  void aZeroBehindALeastGapIsRefusedWhateverFollows() {
    // 0, 47 and 1,000, 1,005: the block of the first two would end with the zero byte.
    assertRefused(HEX.parseHex("01" + "0300" + "ed03" + "00000800" + "e8030c00" + "0101af00" + "010005"), "47 in two bytes");
  }

  @Test
  @DisplayName("FMT-290: a block that is packed again after its first change gets the others as well")
  void aBlockIsPackedAgainInTheMiddleOfItsChanges() {
    // Gaps of 2 and 3 have width 1. Without 2, the first gap is 4, and 3 is the only key that could still fit in front.
    final char[] keys = new char[70];
    for (int key = 1; key < keys.length; key++) {
      keys[key] = (char) (keys[key - 1] + 2 + (key % 3 == 0
          ? 1
          : 0));
    }
    final byte[] list = stored(keys);
    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    final int length = PackedGaps.change(list, 0, list.length, new char[] {2, 3}, new boolean[] {true, false}, 2, target,
        new char[PackedGaps.SCRATCH_LENGTH], 64);
    keys[1] = 3;
    assertArrayEquals(keys, read(Arrays.copyOf(target, length)));
  }

  /** Of ordinals with these gaps, the block that stays when one is removed: its width and its least gap. */
  @ParameterizedTest(name = "FMT-290: a block has width {2} and least gap {3} without ordinal {1}, one bit more than needed at most")
  @CsvSource({"'2,3', -1, 0, 2, 2", "'2,3,3', -1, 1, 2, 2", "'1,7,2,8,3', 1, 3, 2, 6", "'1,5,1,8,3', 1, 3, 1, 6", "'3,5,2,8,3', 1, 3, 2, 6",
      "'1,9,2,3,3', 2, 4, 1, 9", "'1,9,20', -1, 5, 1, 9", "'1,9,32', -1, 5, 1, 9", "'1,9,40', -1, 4, 1, 9"})
  void aBlockHasTheWidthThatItsGapsNeed(final String gaps, final int removed, final int width, final int least,
      final int others) {
    // The first gaps are those given, or for -1 the last ones.
    final int[] given = Arrays.stream(gaps.split(",")).mapToInt(Integer::parseInt).toArray();
    final char[] keys = new char[100];
    for (int key = 1; key < keys.length; key++) {
      final int place = removed == -1
          ? key - (keys.length - given.length)
          : key - 1;
      keys[key] = (char) (keys[key - 1] + (place >= 0 && place < given.length
          ? given[place]
          : others));
    }
    final int at = removed == -1
        ? keys.length - 1
        : removed;
    final byte[] list = stored(keys);
    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    final int length = PackedGaps.change(list, 0, list.length, new char[] {keys[at]}, new boolean[] {true}, 1, target,
        new char[PackedGaps.SCRATCH_LENGTH], 64);
    final char[] left = new char[keys.length - 1];
    System.arraycopy(keys, 0, left, 0, at);
    System.arraycopy(keys, at + 1, left, at, left.length - at);
    assertArrayEquals(left, read(Arrays.copyOf(target, length)));
    assertEquals(width, target[10]);
    assertEquals(least, target[11]);
  }

  /**
   * Changes of one block in one call. In the first row they join two gaps to the widest one that fits and then cut it, so that
   * the block needs one bit less; in the second one the joined gap does not fit, and the changes behind it must not be lost.
   */
  @ParameterizedTest(name = "FMT-290: a block with the gaps {0} and {1} after {2} has width {3} and least gap {4}")
  @CsvSource({"'7,9,1', 8, '-7,+8', 4, 1", "'12,12,1', 9, '-12,+13,+14', 4, 1"})
  void severalChangesOfABlock(final String gaps, final int others, final String changes, final int width, final int least) {
    final int[] given = Arrays.stream(gaps.split(",")).mapToInt(Integer::parseInt).toArray();
    final char[] keys = new char[100];
    final BitSet left = new BitSet();
    left.set(0);
    for (int key = 1; key < keys.length; key++) {
      keys[key] = (char) (keys[key - 1] + (key <= given.length
          ? given[key - 1]
          : others));
      left.set(keys[key]);
    }
    final String[] each = changes.split(",");
    final char[] changed = new char[each.length];
    final boolean[] removals = new boolean[each.length];
    for (int change = 0; change < each.length; change++) {
      changed[change] = (char) Integer.parseInt(each[change].substring(1));
      removals[change] = each[change].charAt(0) == '-';
      left.set(changed[change], !removals[change]);
    }
    final byte[] list = stored(keys);
    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    final int length = PackedGaps.change(list, 0, list.length, changed, removals, changed.length, target,
        new char[PackedGaps.SCRATCH_LENGTH], 64);
    final char[] expected = new char[left.cardinality()];
    int next = 0;
    for (int key = left.nextSetBit(0); key >= 0; key = left.nextSetBit(key + 1)) {
      expected[next++] = (char) key;
    }
    assertArrayEquals(expected, read(Arrays.copyOf(target, length)));
    assertEquals(width, target[10]);
    assertEquals(least, target[11]);
  }

  @ParameterizedTest(name = "FMT-290: a list of {0} ordinals is long until one is removed")
  @ValueSource(ints = {1, 2})
  void aListOfTheShortestLengthIsNoLongerOne(final int form) {
    final char[] keys = new char[65];
    for (int key = 0; key < keys.length; key++) {
      keys[key] = (char) (key * (form == 1
          ? 9
          : 1) + (form == 1
              ? 0
              : key / 5 + key / 7));
    }
    final byte[] list = stored(keys);
    assertEquals(form, list[0]);
    assertEquals(-1, change(list, 64, keys[30], true));
    assertTrue(change(list, 63, keys[30], true) > 0);
  }

  @Test
  @DisplayName("FMT-290: a bitmap with more ordinals than it says is refused before they leave their place")
  void aBitmapWithMoreOrdinalsThanItSays() {
    final byte[] list = new byte[3 + 200];
    list[0] = PackedGaps.BITMAP_FORMAT;
    Arrays.fill(list, 100, 116, (byte) 0xFF);
    list[202] = 1;
    list[1] = 99;
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.read(list, 0, list.length, new char[100], 0));
    assertRefused(list, "129 ordinals");
  }

  @Test
  @DisplayName("FMT-290: a first ordinal is above the last one of the block before")
  void blocksAscend() {
    final byte[] list = HEX.parseHex(PINNED);
    list[10] = 0;
    list[9] = 8;
    assertEquals(8, read(list)[4]);
    list[9] = 7;
    assertRefused(list, "the last ordinal of the block before");
    list[9] = 6;
    assertRefused(list, "an ordinal below it");
  }

  @Test
  @DisplayName("FMT-290: a list longer than a bitmap is refused before a block is read")
  void aListHasALargestLength() {
    // 129 blocks of 32 gaps of two bytes each: every part of it agrees with the others.
    final int blocks = 129;
    final int blockBytes = 2 + 1 + 64;
    final byte[] list = new byte[5 + blocks * (4 + blockBytes)];
    final ByteBuffer fields = ByteBuffer.wrap(list).order(ByteOrder.LITTLE_ENDIAN);
    fields.put(PackedGaps.GAPS_FORMAT).putShort((short) (blocks * 33 - 1)).putShort((short) (blocks * 33 - 1));
    for (int block = 0; block < blocks; block++) {
      fields.putShort((short) (block * 33)).putShort((short) (blocks * 4 + block * blockBytes));
    }
    for (int block = 0; block < blocks; block++) {
      fields.put((byte) 32).put((byte) 16).put((byte) 1).position(fields.position() + 64);
    }
    assertEquals(0, fields.remaining());
    assertRefused(list, "a list of " + list.length + " bytes");
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.contains(list, 0, list.length, 0));
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(list, 0, list.length));
  }

  private static void assertRefused(final byte[] list, final String what) {
    final var read = assertThrows(IllegalArgumentException.class,
        () -> PackedGaps.read(list, 0, list.length, new char[1 << 16], 0), what);
    assertTrue(read.getMessage().startsWith("Malformed list of packed gaps: "), read::getMessage);
    assertThrows(IllegalArgumentException.class,
        () -> PackedGaps.requireWhole(list, 0, list.length, new char[PackedGaps.MAX_BLOCK]), what);
    assertThrows(IllegalArgumentException.class, () -> readInParts(list), what);
  }

  /** What a reader does that takes one part after the other. */
  private static char[] readInParts(final byte[] list) {
    final int parts = PackedGaps.parts(list, list.length);
    final char[] keys = new char[PackedGaps.count(list, 0) + PackedGaps.MAX_BLOCK * (parts + 1)];
    int read = 0;
    int before = -1;
    for (int part = 0; part <= parts; part++) {
      PackedGaps.requireNext(list, list.length, part, read, before);
      if (part < parts) {
        final int more = PackedGaps.readPart(list, list.length, part, keys, read);
        read += more;
        before = more > 0
            ? keys[read - 1]
            : before;
      }
    }
    return Arrays.copyOf(keys, read);
  }

  @Test
  @DisplayName("FMT-290: a list that ends early and one with bytes behind it are refused")
  void everyOtherLengthIsRefused() {
    final byte[] list = HEX.parseHex(PINNED);
    for (int length = 0; length < list.length; length++) {
      final int cut = length;
      assertThrows(IllegalArgumentException.class, () -> PackedGaps.read(list, 0, cut, new char[256], 0),
          "length " + length);
      assertRefused(Arrays.copyOf(list, cut), "length " + length);
    }
    // The last block alone, cut inside its least gap of three bytes.
    for (int length = 9; length < 14; length++) {
      assertRefused(Arrays.copyOf(HEX.parseHex("01" + "0100" + "aff0" + "00000400" + "0100aff003"), length),
          "length " + length);
    }
    assertRefused(Arrays.copyOf(list, list.length + 1), "a byte behind the last block");
  }

  @ParameterizedTest(name = "FMT-290: a bitmap of {0} bytes with {1} in the last one is refused")
  @CsvSource({"0, 2", "8192, 0", "8193, 1", "100, 0", "1, 0"})
  void aBitmapEndsWithItsLastOrdinal(final int bytes, final int last) {
    final byte[] list = new byte[3 + bytes];
    if (bytes > 9) {
      Arrays.fill(list, 3, 12, (byte) 0xFF);
      list[1] = 71;
    }
    list[list.length - 1] = (byte) last;
    list[0] = PackedGaps.BITMAP_FORMAT;
    assertRefused(list, "a bitmap of another length");
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.size(list, list.length));
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.change(list, 0, list.length, new char[] {1},
        new boolean[] {false}, 1, new byte[PackedGaps.BUFFER_LENGTH], new char[PackedGaps.SCRATCH_LENGTH], 64));
    if (last == 0) {
      assertThrows(IllegalArgumentException.class, () -> PackedGaps.last(list, 0, list.length));
    } else {
      assertThrows(IllegalArgumentException.class, () -> PackedGaps.contains(list, 0, list.length, 0));
      assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(list, 0, list.length));
    }
  }

  /** Five ordinals in seven. Their gaps need two bits each, and so a bitmap is the shorter form. */
  private static char[] fiveInSeven(final int count) {
    final char[] keys = new char[count];
    for (int i = 0; i < count; i++) {
      keys[i] = (char) (i / 5 * 7 + i % 5);
    }
    return keys;
  }

  @ParameterizedTest(name = "FMT-290: a bitmap of {0} ordinals has no byte behind its last one")
  @ValueSource(ints = {128, 129, 1_000, 1_001, 1_002, 1_003, 1_004, 1_005, 1_006, 1_007, 20_000, 46_811, 46_812})
  void aBitmapOfEveryLength(final int count) {
    final char[] keys = fiveInSeven(count);
    final int greatest = keys[count - 1];
    final byte[] list = stored(keys);
    assertEquals(PackedGaps.BITMAP_FORMAT, list[0]);
    assertEquals(3 + greatest / 8 + 1, list.length);
    assertArrayEquals(keys, read(list));
    assertEquals(greatest, PackedGaps.last(list, 0, list.length));
    assertEquals(count, PackedGaps.size(list, list.length));
    PackedGaps.requireWhole(list, 0, list.length, new char[PackedGaps.MAX_BLOCK]);
    for (int key = 0; key < 1 << 16; key++) {
      assertEquals(key <= greatest && key % 7 < 5, PackedGaps.contains(list, 0, list.length, key), "ordinal " + key);
    }
    final char[] inParts = new char[count + PackedGaps.MAX_BLOCK];
    int read = 0;
    final int parts = PackedGaps.parts(list, list.length);
    assertEquals(greatest / 256 + 1, parts);
    for (int part = 0; part < parts; part++) {
      assertEquals(part * 256, PackedGaps.firstOf(list, part));
      PackedGaps.requireNext(list, list.length, part, read, read == 0 ? -1 : inParts[read - 1]);
      read += PackedGaps.readPart(list, list.length, part, inParts, read);
    }
    PackedGaps.requireNext(list, list.length, parts, read, greatest);
    assertArrayEquals(keys, Arrays.copyOf(inParts, read));
  }

  @Test
  @DisplayName("FMT-290: a bitmap grows to a new last ordinal, shrinks to the one before, and passes over removals behind its end")
  void aBitmapFollowsItsLastOrdinal() {
    final char[] keys = fiveInSeven(2_000);
    final byte[] list = stored(keys);
    assertEquals(3 + 2_797 / 8 + 1, list.length);
    final char[] behind = {2_797, 2_815, 2_816, 65_535};
    final byte[] grown = changed(list, behind, false, true, false, true);
    assertEquals(3 + 2_816 / 8 + 1, grown.length);
    assertEquals(2_816, PackedGaps.last(grown, 0, grown.length));
    assertEquals(2_001, PackedGaps.size(grown, grown.length));
    final byte[] same = changed(grown, behind, false, true, true, true);
    assertArrayEquals(list, same);
    final byte[] shrunk = changed(list, new char[] {2_793, 2_794, 2_795, 2_796, 2_797}, true, true, true, true, true);
    assertEquals(2_790, PackedGaps.last(shrunk, 0, shrunk.length));
    assertEquals(3 + 2_790 / 8 + 1, shrunk.length);
    assertArrayEquals(Arrays.copyOf(keys, 1_995), read(shrunk));
  }

  @Test
  @DisplayName("FMT-290: a bitmap with fewer ordinals than bytes becomes packed gaps, one with as many stays")
  void aThinBitmapBecomesPackedGaps() {
    final byte[] list = new byte[3 + 100];
    list[0] = PackedGaps.BITMAP_FORMAT;
    list[1] = 100;
    Arrays.fill(list, 3, 103, (byte) 2);
    list[3] = 3;
    assertEquals(PackedGaps.BITMAP_FORMAT, changed(list, new char[] {0}, true)[0]);
    final byte[] thin = changed(list, new char[] {0, 1}, true, true);
    assertEquals(PackedGaps.GAPS_FORMAT, thin[0]);
    assertEquals(99, PackedGaps.size(thin, thin.length));
  }

  private static byte[] changed(final byte[] list, final char[] keys, final boolean... removals) {
    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    Arrays.fill(target, (byte) 0xA5);
    return Arrays.copyOf(target, PackedGaps.change(list, 0, list.length, keys, removals, keys.length, target,
        new char[PackedGaps.SCRATCH_LENGTH], 64));
  }

  @ParameterizedTest(name = "FMT-290: a bitmap of 65 bits that says {0}")
  @ValueSource(ints = {64, 66, 1, 65_536})
  void aBitmapHasAsManyBitsAsItSays(final int count) {
    final byte[] list = new byte[PackedGaps.MAX_LENGTH];
    list[0] = PackedGaps.BITMAP_FORMAT;
    Arrays.fill(list, 100, 108, (byte) 0xFF);
    list[8_194] = (byte) 0x80;
    list[1] = 64;
    assertEquals(65, PackedGaps.read(list, 0, list.length, new char[65], 0));
    assertEquals(65_535, PackedGaps.last(list, 0, list.length));
    list[1] = (byte) (count - 1);
    list[2] = (byte) (count - 1 >>> 8);
    assertRefused(list, "another number of bits");
  }

  @Test
  @DisplayName("FMT-290: a test of one ordinal refuses a block that does not end in the value")
  void aTestRefusesABlockBehindTheEnd() {
    final byte[] width = HEX.parseHex(PINNED);
    width[18] = 16;
    width[17] = 100;
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.contains(width, 0, width.length, 5));
    assertTrue(PackedGaps.contains(width, 0, width.length, 1_000), "another block is not read");
    final byte[] distance = HEX.parseHex(PINNED);
    distance[16] = 1;
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.contains(distance, 0, distance.length, 2_001));
    final byte[] inDirectory = HEX.parseHex(PINNED);
    inDirectory[15] = 4;
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.contains(inDirectory, 0, inDirectory.length, 2_001));
    final byte[] shortList = HEX.parseHex(PINNED);
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.contains(shortList, 0, 16, 5));
  }

  @Test
  @DisplayName("FMT-290: a directory that does not ascend is refused without reading a block")
  void aDirectoryAscends() {
    final byte[] first = HEX.parseHex(PINNED);
    first[14] = 3; // 976, below the 1,000 of the block before
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(first, 0, first.length));
    final byte[] distance = HEX.parseHex(PINNED);
    distance[15] = 16;
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(distance, 0, distance.length));
    final byte[] behind = HEX.parseHex(PINNED);
    behind[15] = (byte) (behind.length - 5);
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(behind, 0, behind.length));
    final byte[] same = HEX.parseHex(PINNED);
    same[13] = same[9];
    same[14] = same[10];
    assertEquals("Malformed list of packed gaps: directory entry 2 is not behind the one before",
        assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(same, 0, same.length)).getMessage());
    final byte[] sameDistance = HEX.parseHex(PINNED);
    sameDistance[15] = sameDistance[11];
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(sameDistance, 0, sameDistance.length));
    final byte[] last = HEX.parseHex(PINNED);
    last[4] = 1;
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(last, 0, last.length));
    final byte[] bitmap = new byte[PackedGaps.MAX_LENGTH];
    bitmap[0] = PackedGaps.BITMAP_FORMAT;
    PackedGaps.requireDirectory(bitmap, 0, bitmap.length);
    assertThrows(IllegalArgumentException.class, () -> PackedGaps.requireDirectory(bitmap, 0, 3));
  }

  @Test
  @DisplayName("FMT-290: a change copies the bytes of the blocks that it does not fall into")
  void aChangeLeavesOtherBlocks() {
    final char[] keys = every(7, 1_000);
    final byte[] before = stored(keys);
    final byte[] after = new byte[PackedGaps.BUFFER_LENGTH];
    final int length = PackedGaps.change(before, 0, before.length, new char[] {3_000}, new boolean[] {false}, 1, after,
        new char[PackedGaps.SCRATCH_LENGTH], 64);
    final char[] expected = Arrays.copyOf(keys, 1_001);
    expected[1_000] = 3_000;
    Arrays.sort(expected);
    assertArrayEquals(expected, read(Arrays.copyOf(after, length)));
    final int changedBlock = 3_000 / 7 / 128;
    assertEquals(before[7], after[7], "the same number of blocks");
    for (int block = 0; block < 8; block++) {
      final byte[] old = block(before, before.length, block);
      final byte[] now = block(after, length, block);
      assertEquals(block != changedBlock, Arrays.equals(old, now), "block " + block);
    }
  }

  private static byte[] block(final byte[] list, final int length, final int block) {
    final int blocks = (list[7] & 0xFF) / 4;
    final int from = distance(list, block);
    return Arrays.copyOfRange(list, 5 + from, block + 1 == blocks
        ? length
        : 5 + distance(list, block + 1));
  }

  private static int distance(final byte[] list, final int block) {
    return list[7 + 4 * block] & 0xFF | (list[8 + 4 * block] & 0xFF) << 8;
  }

  @Test
  @DisplayName("FMT-290: a change whose rest is short enough for a plain posting writes nothing")
  void aShortRestIsLeftToTheCaller() {
    final byte[] list = stored(every(3, 66));
    final char[] scratch = new char[PackedGaps.SCRATCH_LENGTH];
    final byte[] target = new byte[PackedGaps.BUFFER_LENGTH];
    final boolean[] removals = {true, true};
    assertTrue(PackedGaps.change(list, 0, list.length, new char[] {0, 3}, removals, 1, target, scratch, 64) > 0);
    assertEquals(-1, PackedGaps.change(list, 0, list.length, new char[] {0, 3}, removals, 2, target, scratch, 64));
  }

  private static PackedGaps.Walk walk(final byte[] list, final int from) {
    final PackedGaps.Walk walk = new PackedGaps.Walk();
    walk.start(list, list.length);
    assertTrue(walk.nextBlock(from));
    return walk;
  }

  @Test
  @DisplayName("FMT-290: a comparison stops at each common ordinal, where the others end, and where a block ends")
  void comparesAsTheBlockIsRead() {
    final PackedGaps.Walk walk = walk(HEX.parseHex(PINNED), 0);
    final char[] others = {1, 2, 3, 7, 999, 1_000, 0};
    assertTrue(walk.meets(others, 6));
    assertEquals(1, walk.at);
    assertEquals(2, walk.key());
    walk.at++;
    assertTrue(walk.meets(others, 6));
    assertEquals(7, walk.key());
    walk.at++;
    assertFalse(walk.meets(others, 6));
    assertEquals(4, walk.at, "the block is used up before 999");
    assertTrue(walk.nextBlock(999));
    assertTrue(walk.meets(others, 6));
    assertEquals(1_000, walk.key());
    walk.at++;
    assertFalse(walk.meets(others, 6));
    assertEquals(6, walk.at, "the others are used up");
    walk.at = 0;
    others[0] = 65_535;
    assertFalse(walk.meets(others, 1));
    assertEquals(0, walk.at);
    assertTrue(walk.nextBlock(65_535));
    assertTrue(walk.meets(others, 1), "the greatest ordinal");
    assertFalse(walk.nextBlock(65_535));
  }

  @Test
  @DisplayName("FMT-290: ordinals that were passed when the others ended are compared with those that follow")
  void comparesWithOthersThatFollow() {
    final PackedGaps.Walk walk = walk(stored(every(3, 100)), 0);
    final char[] others = {1, 0, 0};
    assertFalse(walk.meets(others, 1));
    assertEquals(1, walk.at);
    walk.at = 0;
    others[0] = 4;
    others[1] = 6;
    assertTrue(walk.meets(others, 2));
    assertEquals(6, walk.key());
    final PackedGaps.Walk last = walk(stored(every(5, 13_108)), 65_533);
    others[0] = 65_533;
    assertFalse(last.meets(others, 1));
    assertEquals(1, last.at, "the free place behind the others is none of them");
    last.at = 0;
    others[0] = 65_535;
    assertTrue(last.meets(others, 1));
  }

  @ParameterizedTest(name = "FMT-290: a gap that leads to {0} is refused by a comparison with {1}")
  @CsvSource({"65538, 2", "65538, 1", "65536, 9", "65538, 65535"})
  void aComparisonRefusesAnOrdinalAboveTheLimit(final int key, final int other) {
    final byte[] list = HEX.parseHex("01" + "4000" + "ffff" + "00000400" + "0110030000");
    ByteBuffer.wrap(list).order(ByteOrder.LITTLE_ENDIAN).putShort(12, (short) (key - 3));
    final PackedGaps.Walk walk = walk(list, 0);
    assertThrows(IllegalArgumentException.class, () -> walk.meets(new char[] {(char) other, 0}, 1));
  }

  @Test
  @DisplayName("FMT-290: a comparison refuses a list and a block that do not end in the value")
  void aComparisonRefusesABlockBehindTheEnd() {
    final byte[] width = HEX.parseHex(PINNED);
    width[18] = 16;
    width[17] = 100;
    final PackedGaps.Walk walk = new PackedGaps.Walk();
    walk.start(width, width.length);
    assertThrows(IllegalArgumentException.class, () -> walk.nextBlock(0));
    assertThrows(IllegalArgumentException.class, () -> walk.start(width, 8));
    final byte[] inDirectory = HEX.parseHex(PINNED);
    inDirectory[15] = 4;
    walk.start(inDirectory, inDirectory.length);
    assertThrows(IllegalArgumentException.class, () -> walk.nextBlock(2_001));
  }

  @Test
  @DisplayName("FMT-290: only 01 and 02 are long lists")
  void tags() {
    for (int tag = 0; tag < 256; tag++) {
      assertEquals(tag == 1 || tag == 2, PackedGaps.isLong((byte) tag));
    }
    assertFalse(PackedGaps.isLong((byte) 0xFF));
  }
}
