package io.sirix.index.name;

import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.From;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.HexFormat;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-291: the bytes of a list of live names, its limits and its refusals. */
@Verifies("FMT-291")
final class LiveNameKeysConformanceTest {

  private static final HexFormat HEX = HexFormat.of();

  /** 1, 3, 5 and 9: gaps of 2, 2 and 4, so a least gap of 2 and the numbers 0, 0 and 2 in two bits. */
  private static final String PINNED = "04" + "01" + "0202" + "20";

  private static long[] keys(final LiveNameKeys list) {
    final long[] keys = new long[(int) list.count()];
    final LiveNameKeys.Cursor cursor = list.cursor();
    for (int i = 0; i < keys.length; i++) {
      assertTrue(cursor.next());
      keys[i] = cursor.key();
    }
    assertEquals(false, cursor.next());
    return keys;
  }

  private static void assertRoundTrip(final long... keys) {
    final LiveNameKeys list = LiveNameKeys.of(keys.clone());
    assertArrayEquals(keys, keys(list));
    final LiveNameKeys read = LiveNameKeys.read(list.stored().clone());
    assertArrayEquals(keys, keys(read));
    assertEquals(list, read);
    assertEquals(list.hashCode(), read.hashCode());
  }

  @Test
  @DisplayName("FMT-291: the pinned bytes")
  void pinnedBytes() {
    assertEquals(PINNED, HEX.formatHex(LiveNameKeys.of(new long[] {9, 1, 5, 3}).stored()));
    assertArrayEquals(new long[] {1, 3, 5, 9}, keys(LiveNameKeys.read(HEX.parseHex(PINNED))));
    assertEquals("00", HEX.formatHex(LiveNameKeys.NONE.stored()));
    assertSame(LiveNameKeys.NONE, LiveNameKeys.of(new long[0]));
    assertEquals("02" + "00" + "00" + "ffffffffffffffff7f",
        HEX.formatHex(LiveNameKeys.of(new long[] {0, Long.MAX_VALUE}).stored()));
  }

  @Test
  @DisplayName("FMT-291: limits")
  void limits() {
    assertRoundTrip();
    assertRoundTrip(0);
    assertRoundTrip(Long.MAX_VALUE);
    assertRoundTrip(0, Long.MAX_VALUE);
    // Width 63, which no load of eight bytes holds behind a shift.
    assertRoundTrip(0, 1, 2, 3, 4, 5, Long.MAX_VALUE);
    assertRoundTrip(0, 1L << 33, (1L << 48) - 1);
    final long[] many = new long[129 + 128];
    Arrays.setAll(many, i -> i * 2L + 1);
    assertRoundTrip(Arrays.copyOf(many, 128));
    assertRoundTrip(Arrays.copyOf(many, 129));
    assertRoundTrip(Arrays.copyOf(many, 130));
    assertRoundTrip(many);
    assertEquals(2 + 1 + 2 + 2, LiveNameKeys.of(many).stored().length, "two bytes for 128 equal gaps");
  }

  @Test
  @DisplayName("lists are equal if their bytes are")
  void equality() {
    final LiveNameKeys list = LiveNameKeys.of(new long[] {1, 3, 5, 9});
    assertEquals(list, LiveNameKeys.of(new long[] {9, 5, 3, 1}));
    assertNotEquals(list, LiveNameKeys.of(new long[] {1, 3, 5, 10}));
    assertNotEquals(list, "04" + "01" + "0202" + "20");
    assertEquals(Arrays.hashCode(list.stored()), list.hashCode());
  }

  private static String messageOf(final String bytes) {
    return assertThrows(IllegalArgumentException.class, () -> LiveNameKeys.read(HEX.parseHex(bytes))).getMessage();
  }

  @Property(tries = 300)
  @Label("the union of two lists has the keys of both")
  void union(@ForAll @Size(max = 300) final Set<@From("someKeys") Long> one,
      @ForAll @Size(max = 300) final Set<@From("someKeys") Long> other) {
    final TreeSet<Long> both = new TreeSet<>(one);
    both.addAll(other);
    assertArrayEquals(array(both), keys(LiveNameKeys.of(array(one)).union(LiveNameKeys.of(array(other)))));
  }

  private static long[] array(final Set<Long> keys) {
    return keys.stream().mapToLong(Long::longValue).toArray();
  }

  @Provide
  Arbitrary<Long> someKeys() {
    return Arbitraries.oneOf(Arbitraries.longs().between(0, 300), Arbitraries.longs().between(0, 1L << 40),
        Arbitraries.longs().between(0, Long.MAX_VALUE));
  }

  @Property(tries = 500)
  @Label("FMT-291: a set of keys is read as it was stored")
  void roundTrip(@ForAll @Size(max = 1_000) final Set<@From("someKeys") Long> set) {
    assertRoundTrip(new TreeSet<>(set).stream().mapToLong(Long::longValue).toArray());
  }

  @Property(tries = 300)
  @Label("FMT-291: a changed byte is refused or read as ascending keys")
  void damage(@ForAll @Size(min = 1, max = 300) final Set<@From("someKeys") Long> set,
      @ForAll final int at, @ForAll final byte value) {
    final byte[] damaged = LiveNameKeys.of(set.stream().mapToLong(Long::longValue).toArray()).stored().clone();
    damaged[Math.floorMod(at, damaged.length)] = value;
    final long[] keys;
    try {
      keys = keys(LiveNameKeys.read(damaged));
    } catch (final IllegalArgumentException refused) {
      assertTrue(refused.getMessage().startsWith("Malformed list of live names: "), refused::getMessage);
      return;
    }
    for (int i = 0; i < keys.length; i++) {
      assertTrue(keys[i] > (i == 0
          ? -1
          : keys[i - 1]));
    }
  }

  @ParameterizedTest(name = "FMT-291: refuse {1}")
  @CsvSource({"'', no count", "0401020220ff, a byte behind the last key", "0001, a byte behind an empty list",
      "04010202, packed gaps that are missing", "0401, blocks that are missing", "04, a first key that is missing",
      "040102, a least gap that is missing", "8400 01020220, a count that is not in its shortest form",
      "84, a count without an end", "0200010001, a least gap of 0 though the gap is 1", "0401020020, a gap of 0", "0201ff01, a negative width",
      "020140010000000000000000, a width of 64", "02ffffffffffffffff7f0001, a key above the limit",
      "ffffffffffffffffff01, a count of ten bytes", "ffffffffffffffff7f000001, a count far above the blocks"})
  void damagedFieldsAreRefused(final String bytes, final String what) {
    final var refused = assertThrows(IllegalArgumentException.class,
        () -> LiveNameKeys.read(HEX.parseHex(bytes.replace(" ", ""))), what);
    assertTrue(refused.getMessage().startsWith("Malformed list of live names: "), refused::getMessage);
  }

  @ParameterizedTest(name = "FMT-291: {0} is refused: {1}")
  @CsvSource({"0000ff, 2 bytes behind the last key", "0401, 3 keys are missing", "8201010001, 1 keys are missing",
      "04010202, 3 gaps of width 2 in 0 bytes", "040b3f01ff, 3 gaps of width 63 in 1 bytes",
      "82010100010701, 1 gaps of width 7 in 0 bytes", "0401020020, a least gap of 0", "040102, it ends in a number",
      "8400, a number that is not in its shortest form", "ffffffffffffffffff01, a number of more than 9 bytes",
      "02ffffffffffffffff7f0001, a gap of 1 in front of key -9223372036854775808",
      "02ffffffffffffffff7f01ffffffffffffffff7f01, a gap of -9223372036854775808 in front of key -1"})
  void aRefusalSaysWhatIsWrong(final String bytes, final String what) {
    assertEquals("Malformed list of live names: " + what, messageOf(bytes));
  }

  /** To read each key would cost as much as to walk over them, which the reader of the names does anyway. */
  @Test
  @DisplayName("a list is checked by the heads of its blocks as long as their greatest gaps stay in the domain")
  void theHeadsOfTheBlocksAreEnough() {
    final long limit = Long.MAX_VALUE;
    assertTrue(LiveNameKeys.NONE.cursor().passesAllBlocks());
    assertTrue(LiveNameKeys.of(new long[] {limit}).cursor().passesAllBlocks());
    assertTrue(LiveNameKeys.of(new long[] {0, limit}).cursor().passesAllBlocks());
    // Gaps of 2 and 3, so that both could be 3: that is enough for the limit, but one more needs a look at the keys.
    assertTrue(LiveNameKeys.of(new long[] {limit - 6, limit - 4, limit - 1}).cursor().passesAllBlocks());
    assertFalse(LiveNameKeys.of(new long[] {limit - 5, limit - 3, limit}).cursor().passesAllBlocks());
    assertRoundTrip(limit - 5, limit - 3, limit);
    // Width 63 has gaps above the domain.
    assertFalse(LiveNameKeys.of(new long[] {0, 1, limit}).cursor().passesAllBlocks());

    final long[] twoBlocks = new long[130];
    Arrays.setAll(twoBlocks, key -> 5 + 3L * key);
    twoBlocks[129] = limit;
    final byte[] list = LiveNameKeys.of(twoBlocks).stored();
    assertTrue(LiveNameKeys.read(list).cursor().passesAllBlocks());
    assertEquals(5, list[2], "the first key");
    list[2]++;
    assertThrows(IllegalArgumentException.class, () -> LiveNameKeys.read(list), "the last key is above the limit");
  }

  @Test
  @DisplayName("FMT-291: a negative key and a key that is there twice are not stored")
  void badKeysAreNotStored() {
    assertThrows(IllegalArgumentException.class, () -> LiveNameKeys.of(new long[] {3, -1}));
    assertThrows(IllegalArgumentException.class, () -> LiveNameKeys.of(new long[] {3, 1, 3}));
  }
}
