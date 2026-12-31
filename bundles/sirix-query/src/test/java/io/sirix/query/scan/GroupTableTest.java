/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.sirix.query.scan.ScanResult.GroupByResult;
import io.sirix.spec.Verifies;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The table of a grouping by text against a plain map, at sizes around each of its enlargements.
 */
@Verifies("QRY-206")
final class GroupTableTest {

  /**
   * Families of keys as fields hold them; a table that sees only a part of a key piles one of them
   * up.
   */
  enum Keys {
    NUMBERS(Integer::toString), FIXED_WIDTH_NUMBERS("%07d"::formatted), ADDRESSES(
        i -> "https://www.example.org/products/catalogue/item/" + i), DIFFERENT_BEGINNING(
            i -> i + "/the/same/long/end/of/every/value"), DIFFERENT_MIDDLE(
                i -> "the same beginning " + i * 7 + " and the same end"), LAST_BYTE_OF_A_WORD(
                    i -> new String(new char[] {'a', 'b', 'c', 'd', 'e', 'f', (char) ('0' + (i >>> 6)),
                        (char) ('0' + (i & 63)), 't', 'a', 'i', 'l', 'e', 'n', 'd', 's'})), OF_ANY_LENGTH(
                            i -> "x".repeat(i % 40) + i), LAST_BYTES_OF_TWO_WORDS(
                                i -> "abcdefg" + (char) ('0' + (i >>> 6)) + "hijklmn" + (char) ('0' + (i & 63))
                                    + "the same end"), OTHER_SCRIPTS(i -> "\u00fc\u4e2d" + (char) (0x4e00 + i));

    private final IntFunction<String> key;

    Keys(final IntFunction<String> key) {
      this.key = key;
    }

    byte[] of(final int i) {
      return key.apply(i).getBytes(StandardCharsets.UTF_8);
    }
  }

  @Property(tries = 60)
  void theTableCountsAsAMapDoes(@ForAll @IntRange(max = 13_000) final int groups, @ForAll final Keys keys,
      @ForAll @Size(max = 5) final List<@IntRange(min = 1, max = 9) Integer> repeats, @ForAll final long seed) {
    final Random random = new Random(seed);
    final GroupByResult left = new GroupByResult();
    final GroupByResult right = new GroupByResult();
    final Map<String, Long> leftModel = new HashMap<>();
    final Map<String, Long> model = new HashMap<>();
    for (int i = 0; i < groups; i++) {
      final byte[] key = keys.of(i);
      final String text = new String(key, StandardCharsets.UTF_8);
      left.add(key);
      leftModel.merge(text, 1L, Long::sum);
      for (final int repeat : repeats) {
        // The key lies inside a larger buffer, as in a page.
        final int before = random.nextInt(9);
        final byte[] buffer = new byte[before + key.length + 3];
        random.nextBytes(buffer);
        System.arraycopy(key, 0, buffer, before, key.length);
        final boolean toTheRight = random.nextBoolean();
        (toTheRight
            ? right
            : left).addN(buffer, before, key.length, repeat);
        (toTheRight
            ? model
            : leftModel).merge(text, (long) repeat, Long::sum);
      }
    }
    assertTable(leftModel, left);
    assertTable(model, right);
    left.merge(right);
    model.forEach((text, count) -> leftModel.merge(text, count, Long::sum));
    assertTable(leftModel, left);
  }

  private static void assertTable(final Map<String, Long> model, final GroupByResult table) {
    assertEquals(model.size(), table.size());
    assertEquals(model, table.toMap());
    final Map<String, Long> visited = new HashMap<>();
    table.forEach((key, count) -> assertEquals(null, visited.put(new String(key, StandardCharsets.UTF_8), count),
        "a group is given once"));
    assertEquals(model, visited);
    final Map<String, Long> raw = new HashMap<>();
    for (int slot = 0; slot < table.capacity(); slot++) {
      final byte[] key = table.rawKeys()[slot];
      if (key != null) {
        raw.put(new String(key, StandardCharsets.UTF_8), table.rawCounts()[slot]);
      }
    }
    assertEquals(model, raw);
    assertTrue(table.size() < table.capacity(), "a probe for a new key needs a free slot to end at");
  }

  /**
   * Keys that share a slot are probed one after another, so a grouping whose keys pile up needs a
   * step per pair of groups. Random slots leave 1 - (1 - 1/n)^k of n slots used.
   */
  @ParameterizedTest
  @EnumSource(Keys.class)
  @DisplayName("the keys of a field spread over the table as random slots do")
  void keysSpread(final Keys keys) {
    final int groups = 4_096;
    for (final int slots : new int[] {4_096, 8_192, 16_384}) {
      final BitSet used = new BitSet(slots);
      for (int i = 0; i < groups; i++) {
        final byte[] key = keys.of(i);
        used.set(GroupByResult.longHash(key, 0, key.length) & (slots - 1));
      }
      final double random = slots * (1 - Math.pow(1 - 1.0 / slots, groups));
      assertTrue(used.cardinality() > 0.93 * random,
          keys + " use " + used.cardinality() + " of " + slots + " slots, random ones " + (int) random);
    }
  }
}
