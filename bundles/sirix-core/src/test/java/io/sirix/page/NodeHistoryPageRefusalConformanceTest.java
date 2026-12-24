/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.exception.SirixIOException;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
import me.lemire.integercompression.differential.IntegratedIntCompressor;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Consumer;

import static io.sirix.page.NodeHistoryImage.REMOVED;
import static io.sirix.page.NodeHistoryPageFixture.SLOTS;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.assertSays;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-242: every rule a node-history page can break, one image per breach. */
@Verifies("FMT-242")
final class NodeHistoryPageRefusalConformanceTest {

  private static final long PAGE_KEY = 77;

  /** Kind, version and flags: read by the envelope every page kind shares. */
  private static final int ENVELOPE_BYTES = 3;

  private static int[] ascending(final int first, final int count) {
    final int[] list = new int[count];
    for (int i = 0; i < count; i++) {
      list[i] = first + i;
    }
    return list;
  }

  /** Every section and every kind of entry; lists 1 to 3 are short, 4 and 5 long. */
  private static Object[] entries() {
    final Object[] entries = new Object[SLOTS];
    Arrays.fill(entries, 4, 9, new int[] {3});
    entries[9] = new int[] {5, 7, 8};
    entries[20] = REMOVED;
    entries[300] = new int[] {3, 4};
    entries[301] = ascending(1, 11);
    entries[302] = ascending(2, 40);
    entries[1023] = new int[] {3};
    return entries;
  }

  private static NodeHistoryImage image() {
    return NodeHistoryImage.of(PAGE_KEY, 50, 0, entries(), new TreeMap<>(Map.of(600, 111L, 601, 222L)));
  }

  private record Breach(String rule, Consumer<NodeHistoryImage> change) {
  }

  private static List<Breach> breaches() {
    final List<Breach> breaches = new ArrayList<>();
    // Rule 1: limits of the envelope, the counts and the widths.
    breaches.add(new Breach("1: a page key above 2^53 - 1", image -> image.pageKey = 1L << 53));
    breaches.add(new Breach("1: a negative page key", image -> image.pageKey = -1));
    breaches.add(new Breach("1: a revision above 2^31 - 1", image -> image.revision = 1L << 31));
    breaches.add(new Breach("1: more than 256 runs in a quarter", image -> image.runCounts[2] = 257));
    breaches.add(new Breach("1: a run count beyond the image", image -> image.runCounts[2] = 256));
    breaches.add(new Breach("1: more short lists than runs", image -> image.shortCount = image.codes.length + 1));
    breaches.add(new Breach("1: a base above 2^31 - 1", image -> image.base = 1L << 31));
    breaches.add(new Breach("1: a first width of 32", image -> image.firstWidth = 32));
    breaches.add(new Breach("1: a delta width of 32", image -> image.deltaWidth = 32));
    breaches.add(
        new Breach("1: more than nine deltas per short list", image -> image.deltaCount = 9 * image.shortCount + 1));
    breaches.add(new Breach("1: a flag for long lists without one", image -> image.longCount = 0));
    breaches.add(new Breach("1: more long lists than runs", image -> image.longCount = image.codes.length + 1));
    breaches.add(new Breach("1: a flag for overflow pages without one", image -> image.overflowCount = 0));
    breaches.add(new Breach("1: more overflow pages than slots", image -> image.overflowCount = SLOTS + 1));
    breaches.add(new Breach("1: more overflow pages than bytes", image -> image.overflowCount = SLOTS));
    breaches.add(new Breach("1: fewer overflow pages than bytes", image -> image.overflowCount = 1));
    for (int varint = 1; varint <= 11; varint++) {
      final int padded = varint;
      breaches.add(new Breach("1: varint " + varint + " is longer than needed", image -> image.paddedVarint = padded));
    }
    // Rule 2.
    breaches.add(new Breach("2: a start repeats", image -> image.starts[1] = image.starts[0]));
    breaches.add(new Breach("2: starts descend", image -> image.starts[1] = image.starts[0] - 1));
    // Rule 3.
    breaches.add(new Breach("3: a code above removed", image -> image.codes[3] = 7));
    breaches.add(new Breach("3: neighbours say the same", image -> image.codes[1] = image.codes[0]));
    breaches.add(new Breach("3: the first run has no entry", image -> {
      image.codes[0] = 0;
      image.codes[2] = 1;
    }));
    // Rule 4.
    breaches.add(new Breach("4: lists are numbered out of order", image -> {
      image.codes[0] = 2;
      image.codes[1] = 1;
    }));
    breaches.add(new Breach("4: long lists are numbered out of order", image -> {
      final int first = codeAt(image, 4);
      image.codes[first] = 5;
      image.codes[first + 1] = 4;
    }));
    breaches.add(new Breach("4: a short list is not used", image -> image.codes[codeAt(image, 3)] = 1));
    breaches.add(new Breach("4: a long list is not used", image -> image.codes[codeAt(image, 5)] = 0));
    breaches.add(new Breach("4: a flag for removed runs without one", image -> image.codes[codeAt(image, 6)] = 1));
    // Rule 5.
    breaches.add(new Breach("5: a base below the smallest first revision", image -> {
      image.base--;
      Arrays.setAll(image.firsts, i -> image.firsts[i] + 1);
    }));
    breaches.add(new Breach("5: firsts are wider than needed", image -> image.firstWidth++));
    breaches.add(new Breach("5: deltas are wider than needed", image -> image.deltaWidth++));
    // Rule 6.
    breaches.add(new Breach("6: ends do not start at 0", image -> image.ends[0] = 1));
    breaches.add(new Breach("6: ends descend", image -> {
      image.ends[1] = 2;
      image.ends[2] = 1;
    }));
    breaches.add(new Breach("6: ends stop before the last delta", image -> image.ends[3]--));
    breaches.add(new Breach("6: a revision above 2^31 - 1", image -> image.base = Integer.MAX_VALUE - 4));
    breaches.add(new Breach("6: a first revision above 2^31 - 1", image -> image.base = Integer.MAX_VALUE - 1));
    // Rule 7.
    breaches.add(new Breach("7: long ends repeat", image -> image.longEnds[0] = image.longEnds[1]));
    breaches.add(new Breach("7: long ends start at 0", image -> image.longEnds[0] = 0));
    breaches.add(new Breach("7: a long list ends beyond the image", image -> image.longEnds[1] = 1 << 28));
    breaches.add(new Breach("7: long ends are negative", image -> image.longEnds[1] = -1));
    breaches.add(new Breach("7: a long list of ten revisions", image -> image.longWords[0] = 10));
    breaches.add(new Breach("7: a long list of a negative number of revisions", image -> image.longWords[0] = -1));
    breaches.add(new Breach("7: more revisions than its words can hold",
        image -> image.longWords[0] = 128 * image.longEnds[0] + 1));
    breaches.add(new Breach("7: a long list of 255 words", image -> {
      final int[] words = Arrays.copyOf(new IntegratedIntCompressor().compress(ascending(1, 11)), 255);
      image.setLongLists(List.of(words, new IntegratedIntCompressor().compress(ascending(2, 40))));
    }));
    // Rule 8.
    breaches.add(new Breach("8: an overflow slot repeats", image -> image.overflowSlots[1] = 600));
    breaches.add(new Breach("8: an overflow slot of 1,024", image -> image.overflowSlots[1] = SLOTS));
    breaches.add(new Breach("8: an overflow slot with an entry", image -> image.overflowSlots[1] = 1023));
    return breaches;
  }

  /** The first run with this code. */
  private static int codeAt(final NodeHistoryImage image, final long code) {
    for (int run = 0; run < image.codes.length; run++) {
      if (image.codes[run] == code) {
        return run;
      }
    }
    throw new AssertionError("fixture: no run has code " + code);
  }

  private static void assertRefused(final byte[] image, final String what) {
    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> read(UNSALTED, image).close(), what);
    assertTrue(refusal.getMessage().contains("node-history page"), what + ": " + refusal.getMessage());
  }

  @Test
  void theImageEveryBreachStartsFromIsSound() {
    final KeyValueLeafPage page = read(UNSALTED, image().bytes());
    try {
      assertSays(entries(), page);
    } finally {
      page.close();
    }
    assertEquals(3, image().shortCount);
    assertEquals(2, image().longCount);
  }

  @TestFactory
  List<DynamicTest> everyBreachIsRefused() {
    return breaches().stream().map(breach -> DynamicTest.dynamicTest(breach.rule(), () -> {
      final NodeHistoryImage image = image();
      breach.change().accept(image);
      assertRefused(image.bytes(), breach.rule());
    })).toList();
  }

  /** Runs of two slots, so that the page has a map of starts. */
  private static NodeHistoryImage imageWithStartMap() {
    final Object[] entries = new Object[SLOTS];
    for (int slot = 0; slot < SLOTS; slot++) {
      entries[slot] = (slot & 2) == 0
          ? new int[] {1}
          : new int[] {2};
    }
    return NodeHistoryImage.of(PAGE_KEY, 2, 0, entries, new TreeMap<>());
  }

  @Test
  void aStartMapThatDisagreesWithTheRunCountsIsRefused() {
    read(UNSALTED, imageWithStartMap().bytes()).close();
    for (final int quarter : new int[] {0, 1, 2, 3}) {
      final NodeHistoryImage more = imageWithStartMap();
      more.startMap[32 * quarter + 31] |= (byte) 0x80;
      assertRefused(more.bytes(), "2: one start more in quarter " + quarter);
      final NodeHistoryImage fewer = imageWithStartMap();
      fewer.startMap[32 * quarter] &= (byte) ~0x04;
      assertRefused(fewer.bytes(), "2: one start fewer in quarter " + quarter);
    }
    final NodeHistoryImage moved = imageWithStartMap();
    moved.startMap[0] &= (byte) ~0x04;
    moved.startMap[127] |= (byte) 0x80;
    assertRefused(moved.bytes(), "2: a start in another quarter, the same number in the page");
  }

  @Test
  void theRefusalNamesThePageKey() {
    final NodeHistoryImage image = image();
    image.firstWidth = 32;
    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> read(UNSALTED, image.bytes()));
    assertTrue(refusal.getMessage().contains("page " + PAGE_KEY), refusal.getMessage());
  }

  @Test
  void moreThanNineDeltasInOneListAreRefused() {
    // Two lists with 8 and 3 revisions carry nine deltas; moving an end gives the first list ten or
    // more.
    final Object[] entries = new Object[SLOTS];
    entries[0] = ascending(1, 10);
    entries[1] = ascending(2, 4);
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 1, 0, entries, new TreeMap<>());
    assertEquals(9, image.ends[1]);
    image.ends[1] = 10;
    assertRefused(image.bytes(), "6: ten deltas in one list");
  }

  @Test
  void unusedBitsMustBeZero() {
    final Object[] entries = new Object[SLOTS];
    entries[0] = new int[] {1};
    entries[1] = new int[] {4, 6};
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 1, 0, entries, new TreeMap<>());
    final byte[] sound = image.bytes();
    // One byte each of codes (6 bits), firsts (4), ends (3) and deltas (1), then three starts end the
    // image.
    final int[] used = {6, 4, 3, 1};
    for (int lane = 0; lane < used.length; lane++) {
      for (int bit = used[lane]; bit < 8; bit++) {
        final byte[] damaged = sound.clone();
        damaged[sound.length - image.starts.length - used.length + lane] |= (byte) (1 << bit);
        assertRefused(damaged, "5: lane " + lane + ", unused bit " + bit);
      }
    }
  }

  @Test
  void unknownFlagsAndVersionsAreRefused() {
    for (final int flag : new int[] {0x08, 0x10, 0x20, 0x40}) {
      final NodeHistoryImage image = image();
      image.flags |= flag;
      assertThrows(RuntimeException.class, () -> read(UNSALTED, image.bytes()), "flag " + flag);
    }
    final NodeHistoryImage image = image();
    image.version = 1;
    assertThrows(RuntimeException.class, () -> read(UNSALTED, image.bytes()));
  }

  @Test
  void truncatedAndExtendedImagesAreRefused() {
    final byte[] sound = image().bytes();
    for (int length = ENVELOPE_BYTES; length < sound.length; length++) {
      assertRefused(Arrays.copyOf(sound, length), "the first " + length + " bytes of " + sound.length);
    }
    assertRefused(Arrays.copyOf(sound, sound.length + 1), "one byte more");
  }

  @Test
  void aLongListThatDoesNotDecodeToAHistoryIsRefusedByItsLookup() {
    final int[] repeated = ascending(1, 11);
    repeated[10] = repeated[9];
    final int[] negative = ascending(-1, 11);
    for (final int[] damaged : new int[][] {repeated, negative}) {
      final NodeHistoryImage image = image();
      final IntegratedIntCompressor codec = new IntegratedIntCompressor();
      image.setLongLists(List.of(codec.compress(damaged), codec.compress(ascending(2, 40))));
      final KeyValueLeafPage page = read(UNSALTED, image.bytes());
      try {
        assertThrows(SirixIOException.class, () -> page.readNodeHistory(PAGE_KEY * SLOTS + 301));
        assertDoesNotThrow(() -> page.readNodeHistory(PAGE_KEY * SLOTS + 302));
      } finally {
        page.close();
      }
    }
  }

  @Test
  void changedBytesAreRefusedOrLeaveAPageThatAnswers() {
    final byte[] sound = image().bytes();
    final Random random = new Random(20261224);
    int refused = 0;
    for (int round = 0; round < 20_000; round++) {
      final byte[] damaged = sound.clone();
      final int at = ENVELOPE_BYTES + random.nextInt(sound.length - ENVELOPE_BYTES);
      damaged[at] ^= (byte) (1 + random.nextInt(255));
      final KeyValueLeafPage page;
      try {
        page = read(UNSALTED, damaged);
      } catch (final SirixIOException refusal) {
        refused++;
        continue;
      }
      try {
        for (int slot = 0; slot < SLOTS; slot++) {
          try {
            final DataRecord said = page.readNodeHistory(page.getPageKey() * SLOTS + slot);
            assertEquals(said != null, page.hasSlot(slot));
          } catch (final SirixIOException refusal) {
            assertTrue(refusal.getMessage().contains("node-history page"), refusal.getMessage());
          }
        }
      } finally {
        page.close();
      }
    }
    assertTrue(refused > 1_000, "the changes reach the rules: " + refused);
  }
}
