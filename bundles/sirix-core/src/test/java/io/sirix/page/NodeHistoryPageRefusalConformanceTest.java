/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.cache.Allocators;
import io.sirix.cache.FrameSlotAllocator;
import io.sirix.exception.SirixIOException;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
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
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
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
    return NodeHistoryImage.of(PAGE_KEY, 50, 0, entries(), new TreeMap<>(Map.of(600, 112L, 601, 224L)));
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
    breaches.add(new Breach("1: checksums of overflow pages without their bytes", image -> image.overflowForm = 4));
    breaches.add(new Breach("8: retired overflow hash form", image -> image.overflowForm = 1));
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
    breaches.add(new Breach("4: a long list is not used", image -> image.codes[codeAt(image, 5)] = 1));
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
    breaches.add(new Breach("7: long ends start behind 0", image -> image.longEnds[0] = 1));
    breaches.add(new Breach("7: long ends repeat", image -> image.longEnds[1] = 0));
    breaches.add(new Breach("7: the last long list is empty", image -> image.longEnds[1] = image.longEnds[2]));
    breaches.add(new Breach("7: long ends stop before the last byte", image -> image.longEnds[2]--));
    breaches.add(new Breach("7: a long list of ten revisions", image -> image.longBytes[0] = 10));
    breaches.add(new Breach("7: a long list whose number is no varint", image -> image.longBytes[0] = -1));
    breaches.add(new Breach("7: a number of revisions with a needless byte", image -> {
      final byte[] list = {(byte) 0x8B, 0, 1, 0, 0};
      image.setLongLists(List.of(list, NodeHistoryImage.packed(ascending(2, 40))));
    }));
    breaches.add(new Breach("7: more revisions than its bytes can hold", image -> {
      // Two bytes for the number, one for the first revision and one that holds 683 revisions at most.
      final byte[] list = {(byte) (685 % 128 + 128), 685 / 128, 1, 0};
      image.setLongLists(List.of(list, NodeHistoryImage.packed(ascending(2, 40))));
    }));
    breaches.add(new Breach("7: a long list of 1,018 bytes",
        image -> image.setLongLists(List.of(oversized(1018), NodeHistoryImage.packed(ascending(2, 40))))));
    // Rule 8.
    breaches.add(new Breach("8: the reserved hash form of overflow pages", image -> image.overflowForm = 2));
    breaches.add(new Breach("8: zero width for an overflow page", image -> image.overflowWidth = 0));
    breaches.add(new Breach("8: width nine for an overflow page", image -> image.overflowWidth = 9));
    breaches.add(new Breach("8: nonminimal width for an overflow page", image -> image.overflowWidth = 2));
    breaches.add(new Breach("8: zero key for an overflow page", image -> image.overflowKeys[0] = 0));
    breaches.add(new Breach("8: an overflowing frame number for an overflow page", image -> {
      image.overflowWidth = 8;
      image.overflowKeys[0] = Long.MIN_VALUE;
    }));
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

  /** Words of which a refusal has one, by the rule that the image breaks. */
  private static final Map<Character, List<String>> REASONS =
      Map.of('1', List.of("limit", "varint", "width", "announce", "remain", "bytes follow", "without a page key"), '2',
          List.of("starts", "start map"), '3', List.of("neighbouring runs", "has code"), '4',
          List.of("order of their use", "no run uses"), '5', List.of("smallest", "a bit behind"), '6',
          List.of("a short list has", "short lists", "reaches revision"), '7', List.of("long list"), '8',
          List.of("overflow page"));

  /**
   * @param what the number of the broken rule and a description
   */
  private static void assertRefused(final byte[] image, final String what) {
    final String message = assertThrows(SirixIOException.class, () -> read(UNSALTED, image), what).getMessage();
    assertTrue(message.contains("node-history page"), what + ": " + message);
    final List<String> reasons = REASONS.get(what.charAt(0));
    if (reasons != null) {
      assertTrue(reasons.stream().anyMatch(message::contains), what + " is refused with: " + message);
    }
  }

  @Test
  void refusalsNameTheValueThatIsWrong() {
    assertSaysOfDamage("a lane has width 32", image -> image.firstWidth = 32);
    assertSaysOfDamage("a lane has width 32", image -> image.deltaWidth = 32);
    assertSaysOfDamage("long lists do not ascend", image -> image.longEnds[1] = 0);
    // The first long list has 3 bytes, the second 4.
    assertSaysOfDamage("long list of 4 bytes", image -> image.longBytes[3] = 10);
    assertSaysOfDamage("a long list has 1018 bytes",
        image -> image.setLongLists(List.of(NodeHistoryImage.packed(ascending(2, 40)), oversized(1018))));

    final Object[] entries = new Object[SLOTS];
    entries[0] = ascending(1, 4);
    entries[1] = ascending(2, 10);
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 1, 0, entries, new TreeMap<>());
    assertEquals(3, image.ends[1]);
    image.ends[1] = 2;
    assertSaysOfDamage("a short list has 11 revisions", image);
  }

  private static void assertSaysOfDamage(final String reason, final Consumer<NodeHistoryImage> damage) {
    final NodeHistoryImage image = image();
    damage.accept(image);
    assertSaysOfDamage(reason, image);
  }

  private static void assertSaysOfDamage(final String reason, final NodeHistoryImage image) {
    final var bytesValue = image.bytes();
    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> read(UNSALTED, bytesValue));
    assertTrue(refusal.getMessage().contains(reason), refusal.getMessage());
  }

  @Test
  void aRepeatedLastStartIsRefused() {
    // Without its last run the page would be sound.
    final Object[] entries = new Object[SLOTS];
    Arrays.fill(entries, new int[] {1});
    entries[1] = new int[] {2};
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 2, 0, entries, new TreeMap<>());
    assertArrayEquals(new int[] {0, 1, 2}, image.starts);
    image.starts[2] = 1;
    assertRefused(image.bytes(), "2: the last start repeats");
  }

  @Test
  void theReservedHashFormOfOverflowPagesIsNamed() {
    assertSaysOfDamage("reserved for a 32-byte digest", image -> image.overflowForm = 2);
  }

  /** A list of eleven revisions by its number, and so many bytes in all. */
  private static byte[] oversized(final int bytes) {
    final byte[] list = new byte[bytes];
    list[0] = 11;
    return list;
  }

  /** Lanes with {@code bytes} bytes in 259 lists: 292 bytes of codes, a start map and the ends. */
  private static NodeHistoryImage imageOfLongLists(final int bytes) {
    final int lists = 259;
    final Object[] entries = new Object[SLOTS];
    for (int slot = 0; slot < lists; slot++) {
      entries[slot] = ascending(slot, 11);
    }
    Arrays.fill(entries, lists, SLOTS, entries[lists - 1]);
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 300, 0, entries, new TreeMap<>());
    final List<byte[]> content = new ArrayList<>();
    for (int list = 0, left = bytes; list < lists; list++) {
      final int size = Math.min(1017, left - 5 * (lists - 1 - list));
      final byte[] revisions = oversized(size);
      revisions[1] = (byte) (list & 0x7F);
      revisions[2] = (byte) (list >>> 7);
      content.add(revisions);
      left -= size;
    }
    image.setLongLists(content);
    return image;
  }

  @Test
  void lanesUpToTheLargestFrameAreReadAndNoMore() {
    final int lanes = 256 * 1024 - NodeHistoryFrame.LANES - Long.BYTES;
    // 260 ends of 18 bits.
    final int bytes = lanes - 292 - 128 - 585;
    assertEquals(585, 260 * 18 / 8, "fixture: the ends fill their bytes");
    final KeyValueLeafPage page = read(UNSALTED, imageOfLongLists(bytes).bytes());
    try {
      assertEquals(SLOTS, page.populatedSlotCount());
      final KeyValueLeafPage empty =
          read(UNSALTED, NodeHistoryImage.of(PAGE_KEY, 299, 0, new Object[SLOTS], new TreeMap<>()).bytes());
      final KeyValueLeafPage merged = KeyValueLeafPage.mergeNodeHistory(List.of(page, empty), 300);
      empty.close();
      assertTrue(merged.holdsNodeHistoryRuns(), "a merge stays encoded up to the same limit");
      merged.close();
    } finally {
      page.close();
    }
    assertRefused(imageOfLongLists(bytes + 1).bytes(), "lanes beyond the largest frame");
  }

  @Test
  void aRefusedPageKeepsNoFrame() {
    read(UNSALTED, image().bytes()).close();
    final FrameSlotAllocator allocator = assertInstanceOf(FrameSlotAllocator.class, Allocators.getInstance());
    final int frameClass = FrameSlotAllocator.indexForSize(NodeHistoryFrame.LANES);
    final int live = allocator.liveSlotCount(frameClass);
    for (final Breach breach : breaches()) {
      final NodeHistoryImage image = image();
      breach.change().accept(image);
      assertRefused(image.bytes(), breach.rule());
      assertEquals(live, allocator.liveSlotCount(frameClass), breach.rule());
    }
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
    final var bytesValue = image.bytes();
    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> read(UNSALTED, bytesValue));
    assertTrue(refusal.getMessage().contains("page " + PAGE_KEY), refusal.getMessage());

    final NodeHistoryImage first = NodeHistoryImage.of(0, 1, 0, new Object[SLOTS], new TreeMap<>());
    first.runCounts[0] = 257;
    final var bytesValue2 = first.bytes();
    final SirixIOException ofFirst = assertThrows(SirixIOException.class, () -> read(UNSALTED, bytesValue2));
    assertTrue(ofFirst.getMessage().contains("page 0"), ofFirst.getMessage());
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
    final var bytesValue = image.bytes();
    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> read(UNSALTED, bytesValue));
    assertTrue(refusal.getMessage().contains("11 revisions"), refusal.getMessage());
  }

  @Test
  void unusedBitsBehindTheLongEndsMustBeZero() {
    final Object[] entries = new Object[SLOTS];
    entries[0] = ascending(1, 11);
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 11, 0, entries, new TreeMap<>());
    final byte[] sound = image.bytes();
    // Two ends of 2 bits in one byte, then the list of 3 bytes.
    final int ends = sound.length - 4;
    assertEquals(0b1100, sound[ends], "fixture: the ends 0 and 3");
    for (int bit = 4; bit < Byte.SIZE; bit++) {
      final byte[] damaged = sound.clone();
      damaged[ends] |= (byte) (1 << bit);
      assertRefused(damaged, "5: long ends, unused bit " + bit);
    }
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
      final var bytesValue = image.bytes();
      assertThrows(RuntimeException.class, () -> read(UNSALTED, bytesValue), "flag " + flag);
    }
    final NodeHistoryImage image = image();
    image.version = 1;
    final var bytesValue2 = image.bytes();
    assertThrows(RuntimeException.class, () -> read(UNSALTED, bytesValue2));
  }

  @Test
  void truncatedAndExtendedImagesAreRefused() {
    final byte[] sound = image().bytes();
    for (int length = ENVELOPE_BYTES; length < sound.length; length++) {
      assertRefused(Arrays.copyOf(sound, length), "the first " + length + " bytes of " + sound.length);
    }
    assertRefused(Arrays.copyOf(sound, sound.length + 1), "one byte more");
  }

  /** Whatever field the image ends in, the refusal names the damaged page and what it lacks. */
  @Test
  void theRefusalOfACutOffImageSaysHowManyBytesAreMissing() {
    final NodeHistoryImage image =
        NodeHistoryImage.of(PAGE_KEY, 50, 0, new Object[SLOTS], new TreeMap<>(Map.of(600, 112L, 601, 224L)));
    final byte[] sound = image.bytes();
    // The image ends with form, width, two slots and two frame numbers of one byte.
    for (int missing = 1; missing <= 8; missing++) {
      final byte[] cut = Arrays.copyOf(sound, sound.length - missing);
      final String message = assertThrows(SirixIOException.class, () -> read(UNSALTED, cut)).getMessage();
      final int needed = missing <= 6
          ? 6
          : 1;
      final int left = missing <= 6
          ? 6 - missing
          : 0;
      assertTrue(message.contains("page " + PAGE_KEY + ": it needs " + needed + " more bytes, " + left + " remain"),
          message);
    }
  }

  /** Lists that rule 7 lets pass and that are no packed histories. */
  @Test
  void aLongListThatDoesNotDecodeToAHistoryIsRefusedByItsLookup() {
    for (final byte[] damaged : new byte[][] {{11, 1, 0, 0}, // a byte behind the last block
        {11, 1, 1, 0}, // a lane that is cut short
        {11, (byte) 0x81, 0, 0}, // a first revision with a needless byte
        {11, 1, (byte) 0x80}, // an unassigned bit of the head
        {11, 1, 0x40, 1, 2}}) { // a repetition over an empty group
      final NodeHistoryImage image = image();
      image.setLongLists(List.of(damaged, NodeHistoryImage.packed(ascending(2, 40))));
      final KeyValueLeafPage page = read(UNSALTED, image.bytes());
      try {
        final SirixIOException refusal =
            assertThrows(SirixIOException.class, () -> page.readNodeHistory(PAGE_KEY * SLOTS + 301));
        assertTrue(refusal.getMessage().contains("page " + PAGE_KEY + ":"), refusal.getMessage());
        assertDoesNotThrow(() -> page.readNodeHistory(PAGE_KEY * SLOTS + 302));
      } finally {
        page.close();
      }
    }
  }

  /** Rule 7 bounds a long list by its bytes; what they decode to is for the lookup to judge. */
  @Test
  void aLongListAtTheBoundsOfRuleSevenIsLeftToItsLookup() {
    final byte[] sound = NodeHistoryImage.packed(ascending(2, 40));
    for (final byte[] list : new byte[][] {{11, 1, 0x20}, {33, 1, 0x20}, {65, 1, 0, 0x20},
        {(byte) (684 % 128 + 128), 684 / 128, 1, 0x20}, oversized(1017)}) {
      final NodeHistoryImage image = image();
      image.setLongLists(List.of(sound, list));
      final KeyValueLeafPage page = read(UNSALTED, image.bytes());
      try {
        assertArrayEquals(ascending(2, 40),
            ((RevisionReferencesNode) page.readNodeHistory(PAGE_KEY * SLOTS + 301)).getRevisions());
        assertThrows(SirixIOException.class, () -> page.readNodeHistory(PAGE_KEY * SLOTS + 302));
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
      } catch (final SirixIOException _) {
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
