/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.page;

import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.RevisionListCodec;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.stream.IntStream;
import static io.sirix.page.NodeHistoryPageFixture.SLOTS;
import static io.sirix.page.NodeHistoryPageFixture.UNSALTED;
import static io.sirix.page.NodeHistoryPageFixture.assertSays;
import static io.sirix.page.NodeHistoryPageFixture.read;
import static io.sirix.page.NodeHistoryPageFixture.record;
import static io.sirix.page.NodeHistoryPageFixture.workingPage;
import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-244: how many lists the writer of a node-history page decodes to find those that it can join.
 * Every commit pays this for each page that it writes, so the counts are exact.
 */
@Verifies("FMT-244")
final class NodeHistoryJoinWorkBudgetTest {

  private static final long PAGE_KEY = 3;

  /** What a write looks at first: five lists that are spread over the page. */
  private static final int FIRST_SAMPLES = 5;
  private static final int SAMPLES = 9;

  /** The image of a page, and the lists that its writer decoded. */
  private record Written(byte[] image, int decoded) {
  }

  private static Written write(final KeyValueLeafPage page) {
    NodeHistoryPageFixture.write(UNSALTED, page); // which puts the records into their slots
    final NodeHistoryEncoder encoder = NodeHistoryEncoder.begin();
    encoder.add(page);
    try (final BytesOut<?> sink = Bytes.elasticOffHeapByteBuffer()) {
      encoder.write(sink, page.getPageKey(), page.getRevision(), 0, Map.of());
      return new Written(sink.toByteArray(), encoder.decodedToJoin());
    } finally {
      page.close();
    }
  }

  private static Written written(final Object[] entries) {
    return write(workingPage(UNSALTED, PAGE_KEY, 900, entries, false));
  }

  /** Read the page, give some nodes other lists, and write it again. */
  private static Written changed(final Object[] entries, final Map<Integer, int[]> changes) {
    final KeyValueLeafPage page = read(UNSALTED, written(entries).image);
    final KeyValueLeafPage working = workingPage(UNSALTED, PAGE_KEY, 901);
    working.copyNodeHistoryRuns(page, page.getSlotBitmap());
    page.close();
    changes.forEach((slot, list) -> {
      entries[slot] = list;
      working.setRecord(record(PAGE_KEY * SLOTS + slot, list));
    });
    return write(working);
  }

  private static void assertJoined(final int commons, final int alone, final Object[] entries, final Written written) {
    final KeyValueLeafPage page = read(UNSALTED, written.image);
    try {
      assertSays(entries, page);
      assertEquals(commons, NodeHistoryFrame.commonLists(page.getSlottedPage()), "common lists");
      assertEquals(alone, NodeHistoryFrame.longLists(page.getSlottedPage()), "lists that stay alone");
    } finally {
      page.close();
    }
  }

  /** A list like no other: only chance lets two of them share a revision. */
  private static int[] unlike(final int seed, final int count) {
    final Random random = new Random(seed);
    final int[] list = new int[count];
    int revision = 1_000 * seed;
    for (int i = 0; i < count; i++) {
      revision += 1 + random.nextInt(100);
      list[i] = revision;
    }
    return list;
  }

  /** Such a list whose packed form has this many bytes. */
  private static int[] unlikeOf(final int seed, final int bytes) {
    int count = 11;
    while (NodeHistoryImage.packed(unlike(seed, count)).length < bytes) {
      count++;
    }
    final int[] list = unlike(seed, count);
    assertEquals(bytes, NodeHistoryImage.packed(list).length, "fixture");
    return list;
  }

  /** Common changes of a group; the revisions of two groups never lie close to each other. */
  private static int[] common(final int group) {
    return unlike(1_000 + 50 * group, 200);
  }

  private static int[] member(final int first, final int[] common) {
    return IntStream.concat(IntStream.of(first), Arrays.stream(common)).toArray();
  }

  private static Object[] groups(final int... sizes) {
    final Object[] entries = new Object[SLOTS];
    int slot = 0;
    for (int group = 0; group < sizes.length; group++) {
      final int[] common = common(group);
      for (int i = 0; i < sizes[group]; i++) {
        entries[slot] = member(1 + slot, common);
        slot++;
      }
    }
    return entries;
  }

  @Test
  void fewListsAndShortOnesAreNotLookedAt() {
    final Object[] three = groups(3);
    final Written few = written(three);
    assertEquals(0, few.decoded);
    assertJoined(0, 3, three, few);
    for (final int shortest : new int[] {15, 16}) {
      final Object[] entries = new Object[SLOTS];
      for (int i = 0; i < 4; i++) {
        entries[i] = unlikeOf(1 + i, i == 2
            ? shortest
            : 16);
      }
      // Two of the four are compared when they have 16 bytes on average.
      assertEquals(shortest == 15
          ? 0
          : 2, written(entries).decoded, shortest + " bytes");
    }
  }

  /** The most common case: nothing on the page is alike. */
  @Test
  void onAPageOfUnlikeListsFiveAreLookedAt() {
    for (final int count : new int[] {9, 10, 100, SLOTS}) {
      final Object[] entries = new Object[SLOTS];
      for (int i = 0; i < count; i++) {
        entries[i] = unlike(1 + i, 20);
      }
      final Written written = written(entries);
      assertEquals(FIRST_SAMPLES, written.decoded, count + " lists");
      assertJoined(0, count, entries, written);
    }
  }

  /** The five are spread over the whole page, so two alike lists at its ends are found. */
  @Test
  void theFirstAndTheLastListAreLookedAt() {
    for (final int count : new int[] {9, 33, 1_024}) {
      final Object[] entries = new Object[SLOTS];
      for (int i = 0; i < count; i++) {
        entries[i] = i == 0 || i == count - 1
            ? member(1 + i, common(0))
            : unlike(1 + i % 700, 20 + i / 700);
      }
      assertJoined(1, count - 2, entries, written(entries));
    }
  }

  @Test
  void aPageOfAlikeListsDecodesEachOfThemOnceMore() {
    for (final int count : new int[] {4, 5, 9, 200}) {
      final Object[] entries = groups(count);
      final Written written = written(entries);
      assertEquals(Math.min(SAMPLES, count) + count, written.decoded, count + " lists");
      assertJoined(1, 0, entries, written);
    }
  }

  /** What a commit does to a page of joined lists: it decodes what changed and the common list. */
  @Test
  void aCommitDecodesTheChangedListsOnly() {
    assertEquals(0, changed(groups(60), Map.of()).decoded);
    final Object[] one = groups(60);
    final int[] longer = Arrays.copyOf((int[]) one[7], 202);
    longer[201] = longer[200] + 5;
    final Written near = changed(one, Map.of(7, longer));
    assertEquals(2, near.decoded, "the common list and the changed one");
    assertJoined(1, 0, one, near);
  }

  /**
   * A list that joins neither of the two largest common lists is compared with each of them twice,
   * for the near and for the far limit, however many common lists the page has.
   */
  @Test
  void aChangedListIsComparedWithTwoCommonListsAtMost() {
    for (int groups = 2; groups <= 4; groups++) {
      for (int changes = 3; changes <= 4; changes++) {
        final Object[] entries = groups(Arrays.copyOf(new int[] {60, 50, 40, 30}, groups));
        final Written written = changed(entries, unlikeChanges(changes, 16));
        // Four are enough to look for a group among them, which compares two.
        assertEquals(2 * 2 * (1 + changes) + (changes == 4
            ? 2
            : 0), written.decoded, groups + " groups, " + changes + " changes");
        assertJoined(groups, changes, entries, written);
      }
    }
    assertEquals(2 * 2 * (1 + 4), changed(groups(60, 50), unlikeChanges(4, 15)).decoded,
        "short lists are not looked at");
  }

  /** Of common lists that as many nodes have the first two are taken, the first one first. */
  @Test
  void amongEqualGroupsTheFirstOnesCount() {
    for (int group = 0; group < 3; group++) {
      final Object[] entries = groups(20, 20, 20);
      final int slot = 20 * group + 3;
      final int[] longer = Arrays.copyOf((int[]) entries[slot], 202);
      longer[201] = longer[200] + 5;
      final Written written = changed(entries, Map.of(slot, longer));
      // The change leaves 19 in its group: the other two come first, and the last one is no choice.
      assertEquals(2 * 2 * 2, written.decoded, "group " + group);
      assertJoined(3, 1, entries, written);
    }
    for (int group = 0; group < 3; group++) {
      final int[] sizes = {20, 20, 20};
      sizes[group]++;
      final Object[] entries = groups(sizes);
      final int slot = 20 * group + 3;
      final int[] longer = Arrays.copyOf((int[]) entries[slot], 202);
      longer[201] = longer[200] + 5;
      final Written written = changed(entries, Map.of(slot, longer));
      // Now all three have 20.
      assertEquals(new int[] {2, 4, 8}[group], written.decoded, "one of three equal groups: " + group);
      assertJoined(3, group == 2
          ? 1
          : 0, entries, written);
    }
  }

  @Test
  void joiningTellsWhetherAListJoined() {
    assertTrue(joins(groups(30)));
    final Object[] unlike = new Object[SLOTS];
    for (int i = 0; i < 30; i++) {
      unlike[i] = unlike(1 + i, 20);
    }
    assertFalse(joins(unlike), "without a change the page is not laid out again");
    assertFalse(joins(groups(3)), "nor when its lists are too few to look at");
  }

  private static boolean joins(final Object[] entries) {
    final KeyValueLeafPage page = workingPage(UNSALTED, PAGE_KEY, 900, entries, false);
    try {
      NodeHistoryPageFixture.write(UNSALTED, page); // which puts the records into their slots
      final NodeHistoryEncoder encoder = NodeHistoryEncoder.begin();
      encoder.add(page);
      encoder.shape();
      return new NodeHistoryJoiner().join(encoder);
    } finally {
      page.close();
    }
  }

  /** @param bytes the packed bytes of one of the lists; the others have 16 */
  private static Map<Integer, int[]> unlikeChanges(final int count, final int bytes) {
    final Map<Integer, int[]> changes = new HashMap<>();
    for (int i = 0; i < count; i++) {
      changes.put(10 * i, unlikeOf(1 + i, i == 0
          ? bytes
          : 16));
    }
    return changes;
  }

  /** Lists that end alike share a common list when it suits half of them, although the others are too far from it. */
  @Test
  void aCommonListHasToSuitHalfOfTheListsThatEndAlike() {
    final int[] common = common(0);
    final int[] end = Arrays.copyOfRange(common, 192, 200);
    final Object[] entries = new Object[SLOTS];
    entries[0] = member(1, common);
    entries[1] = member(2, common);
    for (int i = 2; i < 4; i++) {
      entries[i] = IntStream.concat(Arrays.stream(unlike(i, 60)), Arrays.stream(end)).toArray();
    }
    assertJoined(1, 2, entries, written(entries));
  }

  /**
   * Nodes that drift from their common list get one more when it halves what they have of their own.
   * Otherwise each commit would bring another one.
   */
  @Test
  void anotherCommonListHalvesTheOwnRevisions() {
    final int[] common = Arrays.stream(unlike(500, 38)).map(revision -> 2 * revision).toArray();
    for (int alone = 2; alone <= 3; alone++) {
      final Object[] entries = new Object[SLOTS];
      for (int i = 0; i < 60; i++) {
        entries[i] = member(1 + i, common);
      }
      final Map<Integer, int[]> changes = new HashMap<>();
      for (int i = 0; i < 4; i++) {
        // Three more changes that the four have in common, and two or three that each has alone.
        final IntStream own = IntStream.concat(IntStream.of(3, 5, 7), IntStream.range(10 + 5 * i, 10 + 5 * i + alone));
        changes.put(10 * i, IntStream.concat(Arrays.stream((int[]) entries[10 * i]), own.map(at -> common[at] + 1))
                                     .sorted()
                                     .toArray());
      }
      final Written written = changed(entries, changes);
      // Of their own they had 6 and 7 revisions with the first one, and would have 3 and 4.
      assertJoined(alone == 2
          ? 2
          : 1, 0, entries, written);
    }
  }

  /** The first list of a page may be like no other. */
  @Test
  void aGroupIsFoundBehindAListThatIsNotInIt() {
    final Object[] entries = groups(9);
    entries[0] = unlike(1, 60);
    assertJoined(1, 1, entries, written(entries));
  }

  /** Two lists are alike when they share four of their last eight revisions, and then only. */
  @Test
  void alikeMeansFourOfTheLastEightRevisions() {
    final int[] end = {900_000, 900_010, 900_020, 900_030, 900_040, 900_050, 900_060, 900_070};
    // The places among the last eight at which the second list has a revision of its own.
    assertAlike(true, end, apart(end, 0, 2, 4, 6));
    assertAlike(true, end, apart(end, 4, 5, 6, 7));
    assertAlike(false, end, apart(end, 0, 2, 4, 6, 7));
    // A fourth one that is the ninth from the end in one of the lists does not count.
    final int[] ninth = apart(end, 1, 3, 5, 7);
    final int[] longer = IntStream.concat(Arrays.stream(ninth), IntStream.of(900_100)).toArray();
    assertAlike(false, end, longer);
    assertAlike(false, longer, end);
  }

  private static int[] apart(final int[] end, final int... places) {
    final int[] other = end.clone();
    for (final int place : places) {
      other[place]++;
    }
    return other;
  }

  /** Two lists with these ends are the first and the last one of a page of unlike lists. */
  private static void assertAlike(final boolean alike, final int[] end, final int[] another) {
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 9; i++) {
      final IntStream start = Arrays.stream(unlike(1 + i, 20));
      entries[i] = (i == 0
          ? IntStream.concat(start, Arrays.stream(end))
          : i == 8
              ? IntStream.concat(start, Arrays.stream(another))
              : start).toArray();
    }
    assertEquals(alike
        ? SAMPLES
        : FIRST_SAMPLES, written(entries).decoded);
  }

  /** What only the oldest nodes can have, and have, is common as well. */
  @Test
  void changesFromBeforeMostNodesCameAreCommon() {
    final int[] common = common(0);
    final Object[] entries = new Object[SLOTS];
    for (int i = 0; i < 9; i++) {
      final int first = i < 2
          ? 1 + i
          : common[79] + 1 + i % 2;
      entries[4 * i] = behind(first, common);
    }
    entries[40] = behind(common[79] - 1, common);
    assertJoined(1, 0, entries, written(entries));
  }

  private static int[] behind(final int first, final int[] common) {
    return member(first, Arrays.stream(common).filter(revision -> revision > first).toArray());
  }

  /** One node changed once more than the others, and the thread has no memory of longer lists. */
  @Test
  void aListMayEndBehindTheOthers() throws Exception {
    final Object[] entries = groups(9);
    final int[] longer = Arrays.copyOf((int[]) entries[4], 202);
    longer[201] = longer[200] + 5;
    entries[4] = longer;
    final FutureTask<Written> task = new FutureTask<>(() -> written(entries));
    final Thread thread = new Thread(task, "fresh-joiner");
    thread.start();
    assertJoined(1, 0, entries, task.get());
  }

  /** Half of a group is enough, and each of its lists counts once, whichever list the others are like. */
  @Test
  void whatHalfOfAGroupHasIsCommon() {
    final int[] common = common(0);
    final int[] longer = member(common[0] - 7, common);
    for (int one = 1; one <= 4; one++) {
      for (int another = 1; another <= 4; another++) {
        final Object[] entries = groups(5);
        entries[0] = unlike(1, 60);
        entries[one] = member(1 + one, longer);
        entries[another] = member(1 + another, longer);
        final KeyValueLeafPage page = read(UNSALTED, written(entries).image);
        try {
          final MemorySegment frame = page.getSlottedPage();
          final long range = NodeHistoryFrame.commonListRange(frame, 0);
          assertArrayEquals(one == another
              ? common
              : longer, RevisionListCodec.decode(frame, range & 0xFFFF_FFFFL, range >>> Integer.SIZE));
        } finally {
          page.close();
        }
      }
    }
  }

  /** The common list says no more than what comes behind the first revision of a node. */
  @Test
  void theFirstRevisionsOfNodesAreNotInTheCommonList() {
    final Object[] entries = groups(9);
    final KeyValueLeafPage page = read(UNSALTED, written(entries).image);
    try {
      final MemorySegment frame = page.getSlottedPage();
      final long range = NodeHistoryFrame.commonListRange(frame, 0);
      assertArrayEquals(common(0), RevisionListCodec.decode(frame, range & 0xFFFF_FFFFL, range >>> Integer.SIZE));
    } finally {
      page.close();
    }
  }

  /** A lookup decodes the common list too, so it has at most twice the revisions of the list. */
  @Test
  void aCommonListHasAtMostTwiceTheRevisionsOfAList() {
    final int[] common = common(0);
    for (final int count : new int[] {99, 100}) {
      final Object[] entries = groups(20);
      final int[] late = Arrays.copyOfRange(common, common.length - count, common.length);
      late[0]--;
      entries[500] = late;
      assertJoined(1, count == 100
          ? 0
          : 1, entries, written(entries));
    }
  }

  /** The list with this packed length: gaps of random sizes, and the last ones as they fit. */
  private static int[] listOf(final int packedBytes) {
    for (int seed = 1; seed < 500; seed++) {
      int[] list = unlike(2_000 + seed, 2 * packedBytes);
      for (int bytes = NodeHistoryImage.packed(list).length; bytes > packedBytes;) {
        list = Arrays.copyOf(list, list.length - Math.max(1, (bytes - packedBytes) / 2));
        bytes = NodeHistoryImage.packed(list).length;
      }
      if (NodeHistoryImage.packed(list).length == packedBytes) {
        return list;
      }
    }
    throw new AssertionError("no list of " + packedBytes + " bytes");
  }

  /** A list whose gaps take four bits at most, so that it is as short as a long list can be. */
  private static int[] close(final int seed, final int count) {
    final Random random = new Random(seed);
    final int[] list = new int[count];
    int revision = 200;
    for (int i = 0; i < count; i++) {
      revision += 1 + random.nextInt(16);
      list[i] = revision;
    }
    return list;
  }

  /** An own part and its common list have at most 1,015 bytes together. */
  @Test
  void aJoinedListAndItsCommonListFillASlotToTheLastByte() {
    boolean toTheLastByte = false;
    boolean beyondIt = false;
    for (int commonBytes = 1_000; commonBytes < 1_012; commonBytes++) {
      final int[] common = listOf(commonBytes);
      final Object[] entries = new Object[SLOTS];
      int alone = 0;
      for (int i = 0; i < 9; i++) {
        final int missed = 40 * i + 5;
        final int misses = 2 + i % 3;
        entries[i] = member(1 + i,
            IntStream.range(0, common.length)
                     .filter(at -> at < missed || at >= missed + misses)
                     .map(at -> common[at])
                     .toArray());
        final int own =
            NodeHistoryImage.packed(member(1 + i, Arrays.copyOfRange(common, missed, missed + misses))).length;
        toTheLastByte |= own + commonBytes == 1_015;
        beyondIt |= own + commonBytes == 1_016;
        alone += own + commonBytes > 1_015
            ? 1
            : 0;
      }
      assertJoined(alone == 9
          ? 0
          : 1, alone, entries, written(entries));
    }
    assertTrue(toTheLastByte && beyondIt, "fixture: lists on both sides of the limit");
  }

  /** A common list is stored only for more bytes than it costs: its own, and six beside them. */
  @Test
  void aCommonListThatSavesNothingIsNotStored() {
    boolean atTheLimit = false;
    boolean beyondIt = false;
    for (int seed = 1; seed < 400 && !(atTheLimit && beyondIt); seed++) {
      for (int count = 10; count < 24; count++) {
        final int[] common = close(seed, count);
        final Object[] entries = {member(common[0] - 3, common), unlike(3, 60), member(common[0] - 5, common), unlike(4, 60)};
        final int commonBytes = NodeHistoryImage.packed(common).length;
        final int gain = 2 * (NodeHistoryImage.packed((int[]) entries[0]).length - 3 - 1); // own parts of 3 bytes
        if (gain != commonBytes + 6 && gain != commonBytes + 7 && gain != commonBytes + 8) {
          continue;
        }
        final Object[] slots = Arrays.copyOf(entries, SLOTS);
        final Written written = written(slots);
        if (gain == commonBytes + 6) {
          atTheLimit = true;
          assertJoined(0, 4, slots, written);
          // Four samples, and each list once to see what it would gain. That ends the search.
          assertEquals(4 + 4, written.decoded);
        } else {
          beyondIt = true;
          assertJoined(1, 2, slots, written);
        }
      }
    }
    assertTrue(atTheLimit && beyondIt, "fixture: a list that saves nothing and one that saves a byte or two");
  }

  /**
   * A page under modification holds the common list once for each node. Lists join as long as the
   * record images of all slots take three quarters of the largest page, to the byte.
   */
  @Test
  void joinedListsTakeThreeQuartersOfALargePageAtMost() {
    final int[] common = unlike(1_000, 240);
    final int commonBytes = NodeHistoryImage.packed(common).length;
    final int nodes = 940;
    final Set<Integer> firsts = new HashSet<>();
    final Object[] entries = new Object[SLOTS];
    final int[] growth = new int[nodes];
    final Random random = new Random(7);
    int room = KeyValueLeafPage.MAX_SLOTTED_PAGE_CAPACITY / 4 * 3;
    for (int i = 0; i < nodes; i++) {
      int first = 1;
      while (!firsts.add(first)) {
        first = common[10] + random.nextInt(common[115] - common[10]);
      }
      final int[] list = behind(first, common);
      entries[i] = list;
      final int bytes = NodeHistoryImage.packed(list).length;
      final int own = NodeHistoryImage.packed(new int[] {list[0]}).length;
      growth[i] = Math.max(Short.BYTES + own + commonBytes - bytes, 0);
      room -= NodeHistoryFrame.REVISIONS_IMAGE_HEADER + bytes;
    }
    boolean toTheLastByte = false;
    boolean oneByteTooMany = false;
    for (int more = 20; more < 900 && !(toTheLastByte && oneByteTooMany); more++) {
      // A list that is like no other takes the bytes that make the difference.
      int left = room - NodeHistoryFrame.REVISIONS_IMAGE_HEADER - more;
      final Set<Integer> joined = new HashSet<>();
      boolean exact = false;
      boolean beyond = false;
      for (int i = 0; i < nodes; i++) {
        exact |= growth[i] == left && left > 0;
        beyond |= growth[i] == left + 1;
        if (growth[i] <= left) {
          left -= growth[i];
          joined.add(((int[]) entries[i])[0]);
        }
      }
      if (exact || beyond) {
        toTheLastByte |= exact;
        oneByteTooMany |= beyond;
        entries[nodes] = listOf(more);
        assertEquals(joined, firstsOfTheFirstCommonList(entries), more + " bytes in the last list");
      }
    }
    assertTrue(toTheLastByte && oneByteTooMany, "fixture: lists on both sides of the limit, " + room + " bytes left for " + Arrays.stream(growth).sum());
  }

  /** The first revisions, which differ, of the lists that joined the first common list. */
  private static Set<Integer> firstsOfTheFirstCommonList(final Object[] entries) {
    final KeyValueLeafPage page = read(UNSALTED, written(entries).image);
    try {
      assertSays(entries, page);
      final MemorySegment frame = page.getSlottedPage();
      final Set<Integer> firsts = new HashSet<>();
      for (int joined = 0; joined < NodeHistoryFrame.joinedLists(frame); joined++) {
        if (NodeHistoryFrame.commonNumber(frame, joined) == 0) {
          final long own = NodeHistoryFrame.longListRange(frame, NodeHistoryFrame.longLists(frame) + joined);
          firsts.add(requireNonNull(
              RevisionListCodec.decode(frame, own & 0xFFFF_FFFFL, own >>> Integer.SIZE))[0]);
        }
      }
      return firsts;
    } finally {
      page.close();
    }
  }

  /** A joined list costs one byte more than its own part, so a part one byte shorter saves nothing. */
  @Test
  void aListThatSavesNothingStaysAlone() {
    for (final int count : new int[] {32, 33}) {
      final int[] start = unlike(1, 20);
      final int first = start[19] + 50;
      final int[] end = IntStream.rangeClosed(1, count).map(i -> first + i).toArray();
      final int[] common = IntStream.concat(Arrays.stream(start), Arrays.stream(end)).toArray();
      final Object[] entries = new Object[SLOTS];
      for (int i = 0; i < 9; i++) {
        entries[i] = member(1 + i, common);
      }
      entries[20] = member(first, end);
      final int saved =
          NodeHistoryImage.packed((int[]) entries[20]).length - NodeHistoryImage.packed(new int[] {first}).length - 1;
      assertEquals(count - 32, saved, "fixture: 32 revisions in a row take one byte");
      assertJoined(1, 1 - saved, entries, written(entries));
    }
  }

  /** One write looks for four groups and leaves the others to the next one. */
  @Test
  void oneWriteFindsFourGroupsAtMost() {
    final Object[] entries = groups(80, 40, 20, 10, 10, 10);
    final Written written = written(entries);
    assertJoined(4, 20, entries, written);
  }
}
