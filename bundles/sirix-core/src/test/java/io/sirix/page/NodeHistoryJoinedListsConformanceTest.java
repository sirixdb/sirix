/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixIOException;
import io.sirix.node.BytesOut;
import io.sirix.node.Bytes;
import io.sirix.node.MemorySegmentBytesIn;
import io.sirix.node.NodeKind;
import io.sirix.node.RevisionReferencesNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.foreign.MemorySegment;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import static io.sirix.page.NodeHistoryImage.REMOVED;
import static io.sirix.page.NodeHistoryPageFixture.SLOTS;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.assertSays;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static io.sirix.page.NodeHistoryPageFixture.record;
import static io.sirix.page.NodeHistoryPageFixture.workingPage;
import static io.sirix.page.NodeHistoryPageFixture.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-244: the bytes, the meaning and the damage of joined lists, and when a writer joins. */
@Verifies("FMT-244")
final class NodeHistoryJoinedListsConformanceTest {

  private static final long PAGE_KEY = 77;

  private static final int[] SHARED = {10, 13, 14, 20, 27, 28, 33, 41, 47, 48, 55, 60, 68, 69};
  private static final int[] LATE = {100, 102, 107, 109, 110, 111, 120, 131, 137, 142, 144, 150};
  private static final int[] PLAIN = ascending(1, 11);

  private static int[] ascending(final int first, final int count) {
    return IntStream.range(first, first + count).toArray();
  }

  /** What an own part and a common list say together, by the words of the requirement. */
  private static int[] joined(final int[] own, final int[] common) {
    return IntStream.rangeClosed(own[0], 200)
                    .filter(revision -> revision == own[0] || contains(own, revision) != contains(common, revision))
                    .toArray();
  }

  private static boolean contains(final int[] list, final int revision) {
    return Arrays.stream(list).anyMatch(each -> each == revision);
  }

  /** One slot per list, in the order plain, joined; and "removed" behind them. */
  private static NodeHistoryImage image(final List<int[]> owns, final List<int[]> commons, final int... numbers) {
    final Object[] entries = entries(owns, commons, numbers);
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 200, 0, entries, new TreeMap<>());
    image.setJoinedLists(List.of(PLAIN), owns, commons, numbers);
    return image;
  }

  private static Object[] entries(final List<int[]> owns, final List<int[]> commons, final int... numbers) {
    final Object[] entries = new Object[SLOTS];
    entries[5] = PLAIN;
    for (int i = 0; i < owns.size(); i++) {
      // Of more than ten revisions each, so that the image model numbers them behind the plain list.
      entries[6 + i] = joined(owns.get(i), commons.get(numbers[i]));
      assertTrue(((int[]) entries[6 + i]).length > 10, "fixture: list " + i);
    }
    entries[6 + owns.size()] = REMOVED;
    return entries;
  }

  private static final List<int[]> OWNS = List.of(new int[] {10}, new int[] {9, 14, 50}, new int[] {90});

  private static NodeHistoryImage image() {
    return image(OWNS, List.of(SHARED, LATE), 0, 0, 1);
  }

  @Test
  void bytesOfAPageWithJoinedListsArePinned() {
    final byte[] bytes = image().bytes();
    assertEquals("15000b" // page kind, version, flags: removed, long and joined lists
        + "4dc801" // page key 77, revision 200
        + "0000000000000000" // no salt
        + "06000000" // runs per quarter
        + "00" // no short list
        + "011d" // one long list, 29 bytes of all packed histories
        + "0302" // three joined lists, two common lists
        + "d15800" // codes 1 to 5 and 0, 3 bits each
        + "05060708090a" // their first slots
        + "6014c56807" // ends 0, 3, 5, 9 ... of 5 bits
        + "04" // common numbers 0, 0 and 1, 1 bit each
        + "0b0100" // the long list: 11 revisions from 1 on, all gaps 0
        + "010a" // the own part 10
        + "030906c408" // the own part 9, 14, 50
        + "015a" // the own part 90
        + "0e0a03420dbe300f" // the first common list
        + "0c64044101805a1405", // the second common list
        HexFormat.of().formatHex(bytes));

    final KeyValueLeafPage working = working(image());
    try {
      assertArrayEquals(bytes, write(UNSALTED, working), "the writer keeps the joins that it reads");
    } finally {
      working.close();
    }
  }

  /** A page under modification that took every entry of an image. */
  private static KeyValueLeafPage working(final NodeHistoryImage image) {
    final KeyValueLeafPage page = read(UNSALTED, image.bytes());
    final KeyValueLeafPage working = workingPage(UNSALTED, page.getPageKey(), page.getRevision());
    working.copyNodeHistoryRuns(page, page.getSlotBitmap());
    page.close();
    return working;
  }

  /** The entries of a run come in the place of whatever the slots had, also in overflow pages. Other slots keep theirs. */
  @Test
  void anEntryThatIsTakenHasNoOverflowPage() {
    final Object[] entries = new Object[SLOTS];
    for (int slot = 200; slot < 210; slot++) {
      entries[slot] = new int[] {1, 5};
    }
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, page.getRevision());
    try {
      final long first = PAGE_KEY * SLOTS;
      for (final int slot : new int[] {8, 199, 200, 209, 210}) {
        working.setPageReference(first + slot, new PageReference().setKey(4_096L + slot));
      }
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      for (final int slot : new int[] {200, 209}) {
        assertNull(working.getPageReference(first + slot), "slot " + slot);
        assertArrayEquals(new int[] {1, 5}, inSlot(working, slot));
      }
      for (final int slot : new int[] {8, 199, 210}) {
        assertEquals(4_096L + slot, working.getPageReference(first + slot).getKey());
      }
    } finally {
      page.close();
      working.close();
    }
  }

  private record Case(String what, int[] own) {
  }

  @TestFactory
  List<DynamicTest> aJoinedListIsItsOwnPartAndTheCommonRevisionsBehindItsFirst() {
    return List.of(new Case("one revision in front of the common ones", new int[] {3}),
        new Case("one equal to the first common one", new int[] {10}),
        new Case("one between common ones", new int[] {15}),
        new Case("one equal to a common one in the middle", new int[] {14}),
        new Case("changes of its own", new int[] {11, 12, 15, 16, 56, 70, 199}),
        new Case("changes that it missed", new int[] {9, 10, 28, 69}),
        new Case("both", new int[] {9, 11, 13, 14, 15, 69, 70}),
        new Case("nothing left but its own", concat(new int[] {9}, SHARED, ascending(100, 12))),
        new Case("all behind the common ones", ascending(80, 11)))
               .stream()
               .map(each -> DynamicTest.dynamicTest(each.what(), () -> {
                 final List<int[]> owns = List.of(each.own());
                 final Object[] entries = entries(owns, List.of(SHARED), 0);
                 final NodeHistoryImage image = image(owns, List.of(SHARED), 0);
                 assertPageAndSlotsSay(entries, image);
               }))
               .toList();
  }

  private static int[] concat(final int[]... lists) {
    return Arrays.stream(lists).flatMapToInt(Arrays::stream).toArray();
  }

  @Test
  void aPageHasSeveralCommonLists() {
    assertPageAndSlotsSay(entries(OWNS, List.of(SHARED, LATE), 0, 0, 1), image());
    final List<int[]> owns = new ArrayList<>();
    final List<int[]> commons = new ArrayList<>();
    final int[] numbers = new int[40];
    for (int i = 0; i < 20; i++) {
      commons.add(IntStream.range(0, 14).map(k -> 30 + 7 * k).toArray());
      commons.getLast()[13] += i;
    }
    for (int i = 0; i < 40; i++) {
      owns.add(new int[] {i % 29 + 1});
      numbers[i] = i % 20;
    }
    assertPageAndSlotsSay(entries(owns, commons, numbers), image(owns, commons, numbers));
  }

  /** Regular changes take few bytes, however many there are, so a list may have many thousands. */
  @Test
  void anOwnPartAndACommonListMayHaveManyThousandRevisions() {
    final int[] common = ascending(1_000, 9_000);
    final List<int[]> owns = List.of(new int[] {5}, concat(new int[] {7}, ascending(20_000, 8_500)));
    final Object[] entries = new Object[SLOTS];
    entries[5] = PLAIN;
    entries[6] = concat(owns.get(0), common);
    entries[7] = concat(new int[] {7}, common, ascending(20_000, 8_500));
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 30_000, 0, entries, new TreeMap<>());
    image.setJoinedLists(List.of(PLAIN), owns, List.of(common), 0, 0);
    assertPageAndSlotsSay(entries, image);
  }

  private static void assertPageAndSlotsSay(final Object[] entries, final NodeHistoryImage image) {
    final KeyValueLeafPage page = read(UNSALTED, image.bytes());
    final KeyValueLeafPage working = working(image);
    try {
      assertSays(entries, page);
      for (int slot = 0; slot < SLOTS; slot++) {
        if (entries[slot] instanceof final int[] list) {
          assertArrayEquals(list, inSlot(working, slot), "slot " + slot);
        }
      }
      final byte[] again = write(UNSALTED, working);
      final KeyValueLeafPage reread = read(UNSALTED, again);
      assertSays(entries, reread);
      reread.close();
    } finally {
      working.close();
      page.close();
    }
  }

  private static int[] inSlot(final KeyValueLeafPage working, final int slot) {
    final long key = working.getPageKey() * SLOTS + slot;
    return assertInstanceOf(RevisionReferencesNode.class, UNSALTED.recordPersister.deserialize(
        new MemorySegmentBytesIn(working.getSlot(slot)), key, null, UNSALTED)).getRevisions();
  }

  // -------------------------------------------------------------------------------------------
  // Damage
  // -------------------------------------------------------------------------------------------

  private record Breach(String rule, String reason, Consumer<NodeHistoryImage> change) {
  }

  private static List<Breach> breaches() {
    return List.of(new Breach("no joined list", "limit is 0", image -> image.joinedCount = 0),
        new Breach("more joined lists than runs", "joined lists", image -> image.joinedCount = image.codes.length + 1),
        new Breach("no common list", "it has none", image -> image.commonCount = 0),
        new Breach("more common lists than joined ones", "common lists", image -> image.commonCount = 4),
        new Breach("joined lists without the flag for long lists", "without long lists",
            image -> image.flags &= ~NodeHistoryImage.FLAG_LONG_LISTS),
        new Breach("a common list beyond the last", "common list", image -> {
          image.setJoinedLists(List.of(PLAIN), OWNS, List.of(SHARED, LATE, LATE), 0, 1, 3);
          image.commonCount = 3;
        }),
        new Breach("a common list that no joined list uses", "no joined list uses",
            image -> image.commonNumbers[2] = 0),
        new Breach("common lists out of order", "order of their use",
            image -> image.commonNumbers = new long[] {1, 0, 1}),
        new Breach("a bit behind the common numbers", "a bit behind",
            image -> image.commonNumbers = new long[] {0, 0, 1, 1}),
        new Breach("joined lists out of order", "order of their use", image -> {
          image.codes[1] = 3;
          image.codes[2] = 2;
        }), new Breach("a joined list that no run uses", "no run uses", image -> image.codes[3] = 2),
        new Breach("a code above removed", "has code", image -> image.codes[4] = 6),
        new Breach("an empty own part", "do not ascend", image -> image.longEnds[2] = image.longEnds[1]),
        new Breach("an own part of no revision", "number of revisions", image -> image.longBytes[3] = 0),
        new Breach("a common list of more revisions than its bytes can hold", "number of revisions", image -> {
          image.longBytes[(int) image.longEnds[5]] = (byte) 0xFF;
          image.longBytes[(int) image.longEnds[5] + 1] = (byte) 0x7F;
        }), new Breach("a long list of ten revisions", "number of revisions", image -> image.longBytes[0] = 10));
  }

  @TestFactory
  List<DynamicTest> everyBreachIsRefused() {
    return breaches().stream().map(breach -> DynamicTest.dynamicTest(breach.rule(), () -> {
      final NodeHistoryImage image = image();
      breach.change().accept(image);
      final var bytesValue = image.bytes();
      final SirixIOException refusal = assertThrows(SirixIOException.class, () -> read(UNSALTED, bytesValue));
      assertTrue(refusal.getMessage().contains("node-history page 77"), refusal.getMessage());
      assertTrue(refusal.getMessage().contains(breach.reason()), refusal.getMessage());
    })).toList();
  }

  /** Three common lists have numbers of two bits, so the number behind the last one can be stored. */
  @Test
  void theNumberBehindTheLastCommonListIsRefused() {
    final NodeHistoryImage image = image(List.of(new int[] {10}, new int[] {9}, new int[] {12}, new int[] {8}),
        List.of(SHARED, LATE, irregular(40, 20)), 0, 1, 2, 2);
    read(UNSALTED, image.bytes()).close();
    image.commonNumbers[3] = 3;
    final var bytesValue = image.bytes();
    final SirixIOException refusal = assertThrows(SirixIOException.class, () -> read(UNSALTED, bytesValue));
    assertTrue(refusal.getMessage().contains("order of their use"), refusal.getMessage());
  }

  /** The own part and the common list have to fit one slot of a page under modification. */
  @ParameterizedTest
  @ValueSource(ints = {1015, 1016})
  void anOwnPartAndItsCommonListFitASlotTogether(final int bytes) {
    final NodeHistoryImage image = image(List.of(new int[] {10}), List.of(SHARED), 0);
    final byte[] own = new byte[500];
    own[0] = 11;
    final byte[] common = new byte[bytes - own.length];
    common[0] = 11;
    image.setLongLists(List.of(NodeHistoryImage.packed(PLAIN), own, common));
    if (bytes == 1015) {
      read(UNSALTED, image.bytes()).close();
    } else {
      final var bytesValue = image.bytes();
      final SirixIOException refusal = assertThrows(SirixIOException.class, () -> read(UNSALTED, bytesValue));
      assertTrue(refusal.getMessage().contains("have 1016 bytes"), refusal.getMessage());
    }
  }

  /** An entry that does not fit is refused with its length, and then nothing of it is written. */
  @Test
  void aJoinedListTakesItsSlotToTheLastByte() {
    final KeyValueLeafPage page = read(UNSALTED, image().bytes());
    try {
      final MemorySegment frame = page.getSlottedPage();
      final long shape = NodeHistoryFrame.shape(frame);
      final int secondJoined = NodeHistoryFrame.shortLists(shape) + NodeHistoryFrame.longLists(frame) + 2;
      final int at = 3;
      final int length =
          NodeHistoryFrame.writeRecordImage(frame, shape, secondJoined, MemorySegment.ofArray(new byte[1_000]), at);
      final byte[] exact = new byte[at + length];
      assertEquals(length,
          NodeHistoryFrame.writeRecordImage(frame, shape, secondJoined, MemorySegment.ofArray(exact), at));
      final RevisionReferencesNode said =
          assertInstanceOf(RevisionReferencesNode.class, UNSALTED.recordPersister.deserialize(
              new MemorySegmentBytesIn(MemorySegment.ofArray(exact).asSlice(at)), 1, null, UNSALTED));
      assertArrayEquals(joined(OWNS.get(1), SHARED), said.getRevisions());

      final byte[] tooShort = new byte[at + length - 1];
      assertEquals(-length,
          NodeHistoryFrame.writeRecordImage(frame, shape, secondJoined, MemorySegment.ofArray(tooShort), at));
      assertArrayEquals(new byte[at + length - 1], tooShort);
    } finally {
      page.close();
    }
  }

  /**
   * The decoder reads eight bytes behind a list; nearer to the end of a page the general way reads
   * it.
   */
  @Test
  void aLongListIsReadInItsSlotUpToEightBytesInFrontOfTheEndOfThePage() {
    final byte[] list = NodeHistoryImage.packed(PLAIN);
    final int end = NodeHistoryFrame.REVISIONS_IMAGE_HEADER + list.length;
    final byte[] slots = new byte[end + 8];
    slots[0] = NodeKind.REVISION_REFERENCES_NODE.getId();
    slots[1] = 1;
    System.arraycopy(list, 0, slots, NodeHistoryFrame.REVISIONS_IMAGE_HEADER, list.length);
    final KeyValueLeafPage page = workingPage(UNSALTED, PAGE_KEY, 200);
    try {
      final RevisionReferencesNode said = assertInstanceOf(RevisionReferencesNode.class,
          NodeHistoryFrame.longListInSlot(page, MemorySegment.ofArray(slots), 0, end, 9));
      assertArrayEquals(PLAIN, said.getRevisions());
      assertEquals(9, said.getNodeKey());
      final MemorySegment nearer = MemorySegment.ofArray(Arrays.copyOf(slots, end + 7));
      assertNull(NodeHistoryFrame.longListInSlot(page, nearer, 0, end, 9));
    } finally {
      page.close();
    }
  }

  @Test
  void aLookupRefusesAnOwnPartOrACommonListThatIsNoHistory() {
    for (final int list : new int[] {3, 5}) {
      final NodeHistoryImage image = image();
      // The head of the first block: bit 7 is always zero.
      image.longBytes[(int) image.longEnds[list - 1] + 2] |= (byte) 0x80;
      final KeyValueLeafPage page = read(UNSALTED, image.bytes());
      try {
        final long key = PAGE_KEY * SLOTS + 7; // the second joined list
        final SirixIOException refusal = assertThrows(SirixIOException.class, () -> page.readNodeHistory(key));
        assertTrue(refusal.getMessage().contains("node " + key), refusal.getMessage());
        assertInstanceOf(RevisionReferencesNode.class, page.readNodeHistory(PAGE_KEY * SLOTS + 5));
      } finally {
        page.close();
      }
    }
  }

  @Test
  void everyPrefixOfAnImageIsRefused() {
    final byte[] bytes = image().bytes();
    for (int length = 3; length < bytes.length; length++) {
      final byte[] prefix = Arrays.copyOf(bytes, length);
      assertThrows(SirixIOException.class, () -> read(UNSALTED, prefix), "prefix of " + length);
    }
    final var arrays = Arrays.copyOf(bytes, bytes.length + 1);
    assertThrows(SirixIOException.class, () -> read(UNSALTED, arrays));
  }

  // -------------------------------------------------------------------------------------------
  // The writer
  // -------------------------------------------------------------------------------------------

  /** Irregular distances, the same for every call. */
  static int[] irregular(final int first, final int count) {
    final int[] list = new int[count];
    int revision = first;
    for (int i = 0; i < count; i++) {
      list[i] = revision;
      revision += 1 + i * i % 13 * (i * i * i % 11) % 9;
    }
    return list;
  }

  private static int[] behind(final int first, final int[] common) {
    return concat(new int[] {first}, Arrays.stream(common).filter(revision -> revision > first).toArray());
  }

  private static byte[] written(final Object[] entries) {
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 900, entries, false);
    try {
      return write(UNSALTED, working);
    } finally {
      working.close();
    }
  }

  private static boolean hasJoinedLists(final byte[] image) {
    return (image[2] & NodeHistoryImage.FLAG_JOINED_LISTS) != 0;
  }

  /** Nodes that came at different times and change together: the case the form exists for. */
  @Test
  void nodesThatChangeTogetherShareTheirRevisions() {
    final int[] common = irregular(40, 150);
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 60; i++) {
      entries[3 + 5 * i] = behind(1 + 2 * i, common);
    }
    final byte[] image = written(entries);
    assertTrue(hasJoinedLists(image));
    final int alone = NodeHistoryImage.of(PAGE_KEY, 900, 0, entries, new TreeMap<>()).bytes().length;
    assertTrue(image.length < alone / 5, image.length + " bytes instead of " + alone);
    final KeyValueLeafPage page = read(UNSALTED, image);
    try {
      assertSays(entries, page);
    } finally {
      page.close();
    }
  }

  @Test
  void aCommonListIsAtMostTwiceAsLongAsAListThatJoinsIt() {
    final int[] common = irregular(40, 150);
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 20; i++) {
      entries[2 * i] = behind(1 + i, common);
    }
    // Lists of 75 and of 74 revisions.
    entries[100] = behind(common[75], common);
    entries[102] = behind(common[76], common);
    assertEquals(75, ((int[]) entries[100]).length, "fixture");
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    try {
      final MemorySegment frame = page.getSlottedPage();
      assertEquals(21, NodeHistoryFrame.joinedLists(frame));
      assertEquals(1, NodeHistoryFrame.commonLists(frame));
      assertEquals(1, NodeHistoryFrame.longLists(frame));
      assertSays(entries, page);
    } finally {
      page.close();
    }
  }

  /** A page under modification grows for joined lists as it does for others. */
  @Test
  void manyJoinedListsFindRoomInAPageUnderModification() {
    final int[] common = Arrays.stream(irregular(500, 200)).map(revision -> 20 * revision).toArray();
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 700; i++) {
      entries[i] = behind(1 + i, common);
    }
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 901);
    try {
      assertEquals(700, NodeHistoryFrame.joinedLists(page.getSlottedPage()));
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      for (int slot = 0; slot < 700; slot++) {
        assertArrayEquals((int[]) entries[slot], inSlot(working, slot), "slot " + slot);
      }
    } finally {
      working.close();
      page.close();
    }
  }

  /**
   * A list joins as long as at most two of its revisions and a quarter of them are its own. A lookup
   * then decodes little more than the common list.
   */
  @Test
  void aListWithManyChangesOfItsOwnStaysAlone() {
    final int[] common = Arrays.stream(irregular(40, 120)).map(revision -> 2 * revision).toArray();
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 20; i++) {
      entries[2 * i] = behind(1 + i, common);
    }
    // 160 revisions of which 40 are not in the common list, and 163 with 43 of them.
    entries[100] = withOwn(common, 40);
    entries[102] = withOwn(common, 43);
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    try {
      assertSays(entries, page);
      final MemorySegment frame = page.getSlottedPage();
      assertEquals(21, NodeHistoryFrame.joinedLists(frame));
      assertEquals(1, NodeHistoryFrame.commonLists(frame));
      assertEquals(1, NodeHistoryFrame.longLists(frame));
    } finally {
      page.close();
    }
  }

  /** The common changes, the first revision before them and then changes between them. */
  private static int[] withOwn(final int[] common, final int count) {
    final IntStream own = IntStream.range(1, count).map(k -> common[2 * k] + 1);
    return IntStream.concat(IntStream.of(30), IntStream.concat(own, Arrays.stream(common))).sorted().toArray();
  }

  /** Few lists, short ones, unlike ones and ones that are equal anyway have the image of FMT-241. */
  @Test
  void aPageWithoutSuchNodesHasTheImageItHad() {
    final int[] common = irregular(40, 150);
    final Object[] few = new Object[SLOTS];
    for (int i = 0; i < 3; i++) {
      few[i] = behind(1 + i, common);
    }
    assertPlain(few);
    final Object[] regular = new Object[SLOTS];
    for (int i = 0; i < 100; i++) {
      final int start = i;
      regular[i] = IntStream.range(0, 100).map(k -> 1 + start + 5 * k).toArray();
    }
    assertPlain(regular);
    final Object[] unlike = new Object[SLOTS];
    for (int i = 0; i < 100; i++) {
      final int seed = i;
      final int[] gaps = IntStream.range(0, 60).map(k -> 1 + (k * k + seed * 31 + k * seed) % 97).toArray();
      Arrays.parallelPrefix(gaps, Integer::sum);
      unlike[i] = gaps;
    }
    assertPlain(unlike);
    final Object[] equal = new Object[SLOTS];
    Arrays.fill(equal, common);
    assertPlain(equal);
  }

  private static void assertPlain(final Object[] entries) {
    assertArrayEquals(NodeHistoryImage.of(PAGE_KEY, 900, 0, entries, new TreeMap<>()).bytes(), written(entries));
  }

  /** Entries that nobody changed keep their join, and a changed one takes the common list again. */
  @Test
  void aChangeOfOneNodeLeavesTheOthersJoined() {
    final int[] common = irregular(40, 150);
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 60; i++) {
      entries[3 + 5 * i] = behind(1 + 2 * i, common);
    }
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 901);
    working.copyNodeHistoryRuns(page, page.getSlotBitmap());
    page.close();
    entries[8] = concat((int[]) entries[8], new int[] {901});
    working.setRecord(record(PAGE_KEY * SLOTS + 8, entries[8]));
    final byte[] image = write(UNSALTED, working);
    working.close();
    final KeyValueLeafPage changed = read(UNSALTED, image);
    try {
      assertSays(entries, changed);
      assertEquals(60, NodeHistoryFrame.joinedLists(changed.getSlottedPage()));
      assertEquals(1, NodeHistoryFrame.commonLists(changed.getSlottedPage()));
      assertEquals(0, NodeHistoryFrame.longLists(changed.getSlottedPage()));
    } finally {
      changed.close();
    }
  }

  /**
   * Nodes of a group that also change alone go back to the common list they had. Otherwise each
   * commit would leave one more, and the next would have to look at all of them.
   */
  @Test
  void changesOfSingleNodesLeaveFewCommonLists() {
    final int[] common = irregular(40, 150);
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 60; i++) {
      entries[3 + 5 * i] = behind(1 + 2 * i, common);
    }
    final Random random = new Random(3);
    byte[] image = written(entries);
    for (int revision = 901; revision < 960; revision++) {
      final KeyValueLeafPage page = read(UNSALTED, image);
      final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, revision);
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      page.close();
      for (int i = 0; i < 60; i++) {
        if (random.nextInt(3) == 0) {
          final int slot = 3 + 5 * i;
          entries[slot] = concat((int[]) entries[slot], new int[] {revision});
          working.setRecord(record(PAGE_KEY * SLOTS + slot, entries[slot]));
        }
      }
      image = write(UNSALTED, working);
      working.close();
    }
    final KeyValueLeafPage page = read(UNSALTED, image);
    try {
      assertSays(entries, page);
      assertEquals(60, NodeHistoryFrame.joinedLists(page.getSlottedPage()));
      final int commons = NodeHistoryFrame.commonLists(page.getSlottedPage());
      assertTrue(commons <= 3, commons + " common lists after 59 commits");
    } finally {
      page.close();
    }
  }

  /** Two groups with commits of their own, and nodes between them that belong to neither. */
  private static Object[] twoGroups() {
    final int[] one = irregular(40, 150);
    final int[] another = Arrays.stream(irregular(45, 120)).map(revision -> 2 * revision + 1).toArray();
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 60; i++) {
      final int seed = i;
      entries[12 * i] = behind(1 + i % 30, one);
      entries[12 * i + 4] = behind(2 + i % 30, another);
      if (i % 6 == 0) {
        final int[] gaps = IntStream.range(0, 40).map(k -> 1 + (k * k + seed * 31 + k * seed) % 23).toArray();
        Arrays.parallelPrefix(gaps, Integer::sum);
        entries[12 * i + 8] = gaps;
      }
    }
    return entries;
  }

  @Test
  void everyGroupOfAPageHasItsCommonList() {
    final Object[] entries = twoGroups();
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    try {
      assertSays(entries, page);
      final MemorySegment frame = page.getSlottedPage();
      assertEquals(2, NodeHistoryFrame.commonLists(frame));
      assertEquals(120, NodeHistoryFrame.joinedLists(frame) + repeatedLists(entries, 12));
      assertEquals(10, NodeHistoryFrame.longLists(frame));
    } finally {
      page.close();
    }
  }

  /** The nodes of both groups whose list is that of an earlier node: a page has each list once. */
  private static int repeatedLists(final Object[] entries, final int distance) {
    int repeated = 0;
    for (int slot = 30 * distance; slot < 60 * distance; slot += distance) {
      assertArrayEquals((int[]) entries[slot - 30 * distance], (int[]) entries[slot]);
      repeated += 2;
    }
    return repeated;
  }

  /** Three changed nodes are too few to look for a group, so they can only go back to theirs. */
  @Test
  void aChangedNodeGoesBackToTheCommonListOfItsGroup() {
    final Object[] entries = twoGroups();
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 901);
    working.copyNodeHistoryRuns(page, page.getSlotBitmap());
    page.close();
    for (final int slot : new int[] {24, 28, 40}) {
      entries[slot] = concat((int[]) entries[slot], new int[] {901});
      working.setRecord(record(PAGE_KEY * SLOTS + slot, entries[slot]));
    }
    final byte[] image = write(UNSALTED, working);
    working.close();
    final KeyValueLeafPage changed = read(UNSALTED, image);
    try {
      assertSays(entries, changed);
      final MemorySegment frame = changed.getSlottedPage();
      assertEquals(2, NodeHistoryFrame.commonLists(frame));
      assertEquals(63, NodeHistoryFrame.joinedLists(frame));
      assertEquals(10, NodeHistoryFrame.longLists(frame));
    } finally {
      changed.close();
    }
  }

  /**
   * A writer compares changed lists with the two common lists that most nodes have, wherever these
   * are on the page.
   */
  @Test
  void changedNodesOfTheTwoLargestGroupsGoBackToTheirCommonLists() {
    for (int smallest = 0; smallest < 3; smallest++) {
      final Object[] entries = new Object[SLOTS];
      final int[] sizes = new int[3];
      for (int group = 0; group < 3; group++) {
        final int multiple = 2 + group;
        final int[] common = Arrays.stream(irregular(45, 50)).map(revision -> multiple * revision + 1).toArray();
        sizes[group] = group == smallest
            ? 15
            : 30 + 5 * group;
        for (int i = 0; i < sizes[group]; i++) {
          entries[300 * group + i] = behind(1 + i, common);
        }
      }
      final int nodes = sizes[0] + sizes[1] + sizes[2];
      KeyValueLeafPage page = read(UNSALTED, written(entries));
      assertEquals(3, NodeHistoryFrame.commonLists(page.getSlottedPage()), "fixture: three groups");
      assertEquals(nodes, NodeHistoryFrame.joinedLists(page.getSlottedPage()), "fixture: all joined");
      for (int group = 0; group < 3; group++) {
        final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 901 + group);
        working.copyNodeHistoryRuns(page, page.getSlotBitmap());
        page.close();
        final int slot = 300 * group + 4;
        entries[slot] = concat((int[]) entries[slot], new int[] {901 + group});
        working.setRecord(record(PAGE_KEY * SLOTS + slot, entries[slot]));
        final byte[] image = write(UNSALTED, working);
        working.close();
        page = read(UNSALTED, image);
        assertSays(entries, page);
        final int alone = group >= smallest
            ? 1
            : 0;
        assertEquals(alone, NodeHistoryFrame.longLists(page.getSlottedPage()), "group " + group + " of " + smallest);
        assertEquals(nodes - alone, NodeHistoryFrame.joinedLists(page.getSlottedPage()));
      }
      page.close();
    }
  }

  /** The last node of a page counts for its group: here it alone makes the second one the larger. */
  @Test
  void theLastNodeOfAPageCountsForItsGroup() {
    final int[] sizes = {30, 15, 16};
    final Object[] entries = new Object[SLOTS];
    for (int group = 0; group < 3; group++) {
      final int multiple = 2 + group;
      final int[] common = Arrays.stream(irregular(45, 50)).map(revision -> multiple * revision + 1).toArray();
      for (int i = 0; i < sizes[group]; i++) {
        entries[300 * group + i] = behind(1 + i, common);
      }
    }
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    assertEquals(3, NodeHistoryFrame.commonLists(page.getSlottedPage()), "fixture: three groups");
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 901);
    working.copyNodeHistoryRuns(page, page.getSlotBitmap());
    page.close();
    // The first node of the page changes and leaves its group, so 29, 15 and 16 are left.
    final int[] third = behind(17, Arrays.stream(irregular(45, 50)).map(revision -> 4 * revision + 1).toArray());
    entries[0] = concat(third, new int[] {901});
    working.setRecord(record(PAGE_KEY * SLOTS, entries[0]));
    final byte[] image = write(UNSALTED, working);
    working.close();
    final KeyValueLeafPage changed = read(UNSALTED, image);
    try {
      assertSays(entries, changed);
      assertEquals(61, NodeHistoryFrame.joinedLists(changed.getSlottedPage()));
      assertEquals(0, NodeHistoryFrame.longLists(changed.getSlottedPage()));
    } finally {
      changed.close();
    }
  }

  /** What a thread writes must not depend on the memory that its earlier pages left. */
  @Test
  void theFirstPageOfAThreadIsTheSameAsAnyOther() throws Exception {
    final int[] common = irregular(40, 400);
    final Object[] entries = twoGroups();
    for (int i = 0; i < 40; i++) {
      entries[720 + i] = behind(1 + i, common);
    }
    final byte[] expected = written(entries);
    assertTrue(hasJoinedLists(expected), "fixture");
    assertArrayEquals(expected, onAFreshThread(() -> written(entries)), "written from lists");
    final KeyValueLeafPage page = read(UNSALTED, expected);
    try {
      assertArrayEquals(expected, onAFreshThread(() -> {
        final KeyValueLeafPage working = workingPage(UNSALTED, page.getPageKey(), page.getRevision());
        try {
          working.copyNodeHistoryRuns(page, page.getSlotBitmap());
          return write(UNSALTED, working);
        } finally {
          working.close();
        }
      }), "written from joined lists");
    } finally {
      page.close();
    }
  }

  /** The packed lists of a page grow with it, to the byte: 16 KB is where a thread starts. */
  @Test
  void packedListsOfAnyLengthTogetherAreWritten() throws Exception {
    final int[][] lists = new int[18][];
    int bytes = 0;
    for (int i = 0; i < 17; i++) {
      lists[i] = random(20 + i, 730);
      bytes += NodeHistoryImage.packed(lists[i]).length;
    }
    for (int more = 1; more <= 24; more++) {
      final int total = 16 * 1024 - 8 + more;
      lists[17] = randomOf(total - bytes);
      assertEquals(total - bytes, NodeHistoryImage.packed(lists[17]).length, "fixture: " + total + " bytes");
      final Object[] entries = new Object[SLOTS];
      for (int i = 0; i < 18; i++) {
        entries[3 * i] = lists[i];
      }
      final KeyValueLeafPage page = read(UNSALTED, onAFreshThread(() -> written(entries)));
      try {
        assertSays(entries, page);
      } finally {
        page.close();
      }
    }
  }

  /** A list whose packed form has this many bytes. */
  private static int[] randomOf(final int packedBytes) {
    int[] list = {};
    for (int seed = 99; seed < 200; seed++) {
      list = random(seed, packedBytes);
      int bytes = NodeHistoryImage.packed(list).length;
      while (bytes > packedBytes) {
        list = Arrays.copyOf(list, list.length - Math.max(1, (bytes - packedBytes) / 2));
        bytes = NodeHistoryImage.packed(list).length;
      }
      if (bytes == packedBytes) {
        break;
      }
    }
    return list;
  }

  private static int[] random(final int seed, final int count) {
    final Random random = new Random(seed);
    final int[] list = new int[count];
    int revision = 0;
    for (int i = 0; i < count; i++) {
      revision += 1 + random.nextInt(700);
      list[i] = revision;
    }
    return list;
  }

  private static byte[] onAFreshThread(final Callable<byte[]> work) throws Exception {
    final FutureTask<byte[]> task = new FutureTask<>(work);
    final Thread thread = new Thread(task, "fresh-encoder");
    thread.start();
    return task.get();
  }

  /** The room that joined lists may take is what the lists of all slots leave. */
  @Test
  void theBytesOfAllSlotsAreCounted() {
    final Object[] entries = entries(OWNS, List.of(SHARED, LATE), 0, 0, 1);
    for (int slot = 100; slot < 140; slot++) {
      entries[slot] = ascending(slot, 1 + slot % 9);
    }
    entries[200] = irregular(3, 90);
    entries[201] = entries[200];
    entries[300] = ascending(300, 4);
    final KeyValueLeafPage page = working(image());
    try {
      for (int slot = 100; slot < SLOTS; slot++) {
        if (entries[slot] != null) {
          page.setRecord(record(PAGE_KEY * SLOTS + slot, entries[slot]));
        }
      }
      write(UNSALTED, page); // which puts the records into their slots
      int expected = 0;
      final Set<List<Integer>> lists = new HashSet<>();
      for (int slot = 0; slot < SLOTS; slot++) {
        if (entries[slot] instanceof int[] revisions) {
          expected += (int) page.getSlot(slot).byteSize();
          lists.add(IntStream.of(revisions).boxed().toList());
        }
      }
      final NodeHistoryEncoder encoder = NodeHistoryEncoder.begin();
      encoder.add(page);
      final int[] slotsOf = new int[SLOTS + 2];
      Arrays.fill(slotsOf, 7); // the counts of the page before
      assertEquals(expected, encoder.countSlots(slotsOf));
      assertEquals(47, Arrays.stream(slotsOf, 0, lists.size() + 1).sum());
    } finally {
      page.close();
    }
  }

  /** A reader refuses an own part and a common list of more than 1,015 bytes together. */
  @Test
  void longListsJoinOnlyWhatFitsASlotTogether() {
    final Random random = new Random(11);
    final int[] common = new int[655];
    int revision = 100;
    for (int i = 0; i < common.length; i++) {
      revision += 1 + random.nextInt(3_500);
      common[i] = revision;
    }
    final int commonBytes = NodeHistoryImage.packed(common).length;
    assertTrue(commonBytes > 995 && commonBytes < 1_012, "fixture: " + commonBytes);
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 40; i++) {
      final int omitted = i;
      entries[3 * i] = concat(new int[] {1 + i},
          IntStream.range(0, common.length)
                   .filter(k -> k % 16 != 7 || k / 16 >= omitted)
                   .map(k -> common[k])
                   .toArray());
    }
    final KeyValueLeafPage page = read(UNSALTED, written(entries));
    try {
      assertSays(entries, page);
      final MemorySegment frame = page.getSlottedPage();
      assertTrue(NodeHistoryFrame.joinedLists(frame) > 0 && NodeHistoryFrame.longLists(frame) > 0, "fixture: some fit");
    } finally {
      page.close();
    }
  }

  /**
   * A page under modification holds the common list once for each node. Lists that had room in it
   * must have room after they joined: what has none needs an overflow page.
   */
  @Test
  void joinedListsHaveRoomInAPageUnderModification() {
    // One node has all common changes. The others came when a third of them or more were made.
    final int[] common = Arrays.stream(irregular(500, 270)).map(revision -> 20 * revision).toArray();
    final Object[] entries = new Object[SLOTS];
    int bytes = 0;
    for (int i = 0; i < SLOTS; i++) {
      final int[] list = behind(common[i == 0
          ? 0
          : 80 + i / 20] - 1 - i % 20, common);
      entries[i] = list;
      bytes += NodeHistoryImage.packed(list).length;
    }
    final int joined = SLOTS * NodeHistoryImage.packed(common).length;
    final int most = KeyValueLeafPage.MAX_SLOTTED_PAGE_CAPACITY;
    assertTrue(bytes < most / 4 * 3 && joined > most, "fixture: " + bytes + " bytes alone, " + joined + " joined");
    final byte[] image = written(entries);
    assertTrue(hasJoinedLists(image));
    final KeyValueLeafPage page = read(UNSALTED, image);
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 901);
    try {
      assertSays(entries, page);
      working.copyNodeHistoryRuns(page, page.getSlotBitmap());
      for (int slot = 0; slot < SLOTS; slot++) {
        assertNotNull(working.getSlot(slot), "slot " + slot + " holds its list");
      }
    } finally {
      working.close();
      page.close();
    }
  }

  /** A damaged list is for its own lookup to refuse; a commit of other nodes passes it on. */
  @Test
  void aDamagedListIsWrittenAsItIs() {
    final int[] common = irregular(40, 150);
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 30; i++) {
      entries[2 * i] = behind(1 + i, common);
    }
    final NodeHistoryImage image = NodeHistoryImage.of(PAGE_KEY, 900, 0, entries, new TreeMap<>());
    image.longBytes[3] |= (byte) 0x80;
    final KeyValueLeafPage working = working(image);
    final KeyValueLeafPage again;
    try {
      again = read(UNSALTED, write(UNSALTED, working));
    } finally {
      working.close();
    }
    try {
      assertThrows(SirixIOException.class, () -> again.readNodeHistory(PAGE_KEY * SLOTS));
      assertArrayEquals((int[]) entries[4],
          assertInstanceOf(RevisionReferencesNode.class, again.readNodeHistory(PAGE_KEY * SLOTS + 4)).getRevisions());
      assertEquals(29, NodeHistoryFrame.joinedLists(again.getSlottedPage()));
    } finally {
      again.close();
    }
  }

  /** The form that a slot holds in memory is none of a stored record. */
  @Test
  void anOverflowPageWithTheFormOfASlotIsRefused(@TempDir final Path directory) {
    final long key = PAGE_KEY * SLOTS + 600;
    final KeyValueLeafPage page = read(UNSALTED,
        NodeHistoryImage.of(PAGE_KEY, 9, 0, new Object[SLOTS], new TreeMap<>(Map.of(600, 111L))).bytes());
    final KeyValueLeafPage slotted = workingPage(UNSALTED, PAGE_KEY, 9);
    slotted.setPageReference(key, new PageReference().setKey(111));
    // Kind, form, 5 bytes: the own part 10 of 2 bytes; the common list 10.
    final OverflowPage joined = new OverflowPage(HexFormat.of().parseHex("2302060000000200010a010a"));
    page.getPageReference(key).setPage(joined);
    slotted.getPageReference(key).setPage(joined);
    final Path path = directory.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("resource").storeNodeHistory(true).build());
      try (final JsonResourceSession session = database.beginResourceSession("resource");
          final StorageEngineReader reader = session.beginStorageEngineReader()) {
        for (final KeyValueLeafPage each : List.of(page, slotted)) {
          final IllegalStateException refusal =
              assertThrows(IllegalStateException.class, () -> reader.getValue(each, key));
          assertTrue(refusal.getMessage().contains("node " + key), refusal.getMessage());
        }
        // As a whole list the same record is one.
        final OverflowPage whole = new OverflowPage(HexFormat.of().parseHex("2300010000000a000000"));
        page.getPageReference(key).setPage(whole);
        assertArrayEquals(new int[] {10},
            assertInstanceOf(RevisionReferencesNode.class, reader.getValue(page, key)).getRevisions());
      }
    } finally {
      slotted.close();
      page.close();
    }
  }

  /** A record of kind 35 says 0, 1 or, in memory, 2 behind its kind. */
  @Test
  void aRecordOfAnUnknownFormIsRefused() {
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      sink.writeByte(NodeKind.REVISION_REFERENCES_NODE.getId());
      sink.writeByte((byte) 3);
      sink.writeInt(4);
      sink.writeInt(1);
      final MemorySegmentBytesIn recordBytes = new MemorySegmentBytesIn(MemorySegment.ofArray(sink.toByteArray()));
      final IllegalStateException refusal = assertThrows(IllegalStateException.class,
          () -> UNSALTED.recordPersister.deserialize(recordBytes, 5, null, UNSALTED));
      assertTrue(refusal.getMessage().contains("form 3"), refusal.getMessage());
    }
  }
}
