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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-270: the bytes of a list of live names, its limits and its refusals. */
@Verifies("FMT-270")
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
  @DisplayName("FMT-270: the pinned bytes")
  void pinnedBytes() {
    assertEquals(PINNED, HEX.formatHex(LiveNameKeys.of(new long[] {9, 1, 5, 3}).stored()));
    assertArrayEquals(new long[] {1, 3, 5, 9}, keys(LiveNameKeys.read(HEX.parseHex(PINNED))));
    assertEquals("00", HEX.formatHex(LiveNameKeys.NONE.stored()));
    assertSame(LiveNameKeys.NONE, LiveNameKeys.of(new long[0]));
    assertEquals("02" + "00" + "00" + "ffffffffffffffff7f",
        HEX.formatHex(LiveNameKeys.of(new long[] {0, Long.MAX_VALUE}).stored()));
  }

  @Test
  @DisplayName("FMT-270: limits")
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

  @Provide
  Arbitrary<Long> someKeys() {
    return Arbitraries.oneOf(Arbitraries.longs().between(0, 300), Arbitraries.longs().between(0, 1L << 40),
        Arbitraries.longs().between(0, Long.MAX_VALUE));
  }

  @Property(tries = 500)
  @Label("FMT-270: a set of keys is read as it was stored")
  void roundTrip(@ForAll @Size(max = 1_000) final Set<@From("someKeys") Long> set) {
    assertRoundTrip(new TreeSet<>(set).stream().mapToLong(Long::longValue).toArray());
  }

  @Property(tries = 300)
  @Label("FMT-270: a changed byte is refused or read as ascending keys")
  void damage(@ForAll @Size(min = 1, max = 300) final Set<@From("someKeys") Long> set,
      @ForAll final int at, @ForAll final byte value) {
    final byte[] damaged = LiveNameKeys.of(set.stream().mapToLong(Long::longValue).toArray()).stored().clone();
    damaged[Math.floorMod(at, damaged.length)] = value;
    final LiveNameKeys read;
    try {
      read = LiveNameKeys.read(damaged);
    } catch (final IllegalArgumentException refused) {
      assertTrue(refused.getMessage().startsWith("Malformed list of live names: "), refused::getMessage);
      return;
    }
    final long[] keys = keys(read);
    for (int i = 0; i < keys.length; i++) {
      assertTrue(keys[i] > (i == 0
          ? -1
          : keys[i - 1]));
    }
  }

  @ParameterizedTest(name = "FMT-270: refuse {1}")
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

  @Test
  @DisplayName("FMT-270: a negative key and a key that is there twice are not stored")
  void badKeysAreNotStored() {
    assertThrows(IllegalArgumentException.class, () -> LiveNameKeys.of(new long[] {3, -1}));
    assertThrows(IllegalArgumentException.class, () -> LiveNameKeys.of(new long[] {3, 1, 3}));
  }
}
