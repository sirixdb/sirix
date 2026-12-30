/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.index.projection;

import io.sirix.access.Databases;
import io.sirix.index.projection.ProjectionOrderHistory.Layout;
import io.sirix.index.projection.ProjectionOrderHistory.Setup;
import io.sirix.node.SirixDeweyID;
import io.sirix.node.interfaces.immutable.ImmutableNode;
import io.sirix.node.json.ObjectNode;
import io.sirix.settings.Fixed;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.openhft.hashing.LongHashFunction;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.ShrinkingMode;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.LongFunction;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * FMT-310: a projection stays in document order and its labels stay short, however many commits
 * insert, move or delete how many records at whatever place. {@link ProjectionOrderHistory#commit}
 * checks both on every revision.
 */
@Verifies("FMT-310")
final class ProjectionOrderLabelTest {

  @TempDir
  Path directory;

  @AfterEach
  void clearCaches() {
    ProjectionIndexRegistry.clear();
    ProjectionIndexCatalog.clearCache();
    Databases.clearGlobalCaches();
  }

  private ProjectionOrderHistory history(final Setup setup) {
    return ProjectionOrderHistory.create(directory.resolve("source"), setup);
  }

  @ParameterizedTest
  @CsvSource({"RECORDS, 200, 70", "RECORDS, 1000, 25", "RECORDS, 60, 200", "CONTAINERS, 100, 25", "ELEMENTS, 200, 70"})
  void batchesBeforeTheFirstSiblingRelabelNothing(final Layout layout, final int batch, final int commits) {
    try (ProjectionOrderHistory history = history(Setup.of(layout, 100))) {
      for (int commit = 0; commit < commits; commit++) {
        for (int index = 0; index < batch; index++) {
          history.insert(0, 1);
        }
        history.commit();
      }
      assertEquals(0L, history.relabelledRows());
      history.assertEveryRevisionAfterReopening();
    }
  }

  @ParameterizedTest
  @CsvSource({"RECORDS, true", "RECORDS, false", "CONTAINERS, true", "CONTAINERS, false"})
  void batchesBesideOneFixedSiblingRelabelNothing(final Layout layout, final boolean before) {
    try (ProjectionOrderHistory history = history(Setup.of(layout, 40))) {
      for (int commit = 0; commit < 60; commit++) {
        // The fixed sibling is the 20th one from the start, or from the end.
        final int place = before
            ? history.size() - 20
            : 20;
        for (int index = 0; index < 1 + commit; index++) {
          history.insert(place + index, 1);
        }
        history.commit();
      }
      assertEquals(0L, history.relabelledRows());
      history.assertEveryRevisionAfterReopening();
    }
  }

  @ParameterizedTest
  @EnumSource(Layout.class)
  void siblingsThatMoveToRandomPlacesKeepTheirOrder(final Layout layout) {
    final Random random = new Random(7);
    try (ProjectionOrderHistory history = history(Setup.of(layout, 300))) {
      for (int commit = 0; commit < 30; commit++) {
        for (int move = 0; move < 100; move++) {
          history.move(random.nextInt(history.size()), random.nextInt(history.size()));
        }
        history.commit();
      }
      history.assertEveryRevisionAfterReopening();
    }
  }

  /** A duplicate label across a row group boundary used to pass both groups' local order checks. */
  @Test
  void aMoveBesideTheFirstRowOfTheNextGroupKeepsBothRowsInOrder() {
    try (ProjectionOrderHistory history = history(Setup.of(Layout.RECORDS, 1800))) {
      final int gap = 1025;
      // Narrow the gap after row 1024, then remove the neighbour that separates the two bounds.
      for (int move = 0; move < 3; move++) {
        history.move(history.size() - 1, gap);
      }
      history.move(history.size() - 1, gap + 1);
      history.remove(gap);
      history.commit();

      history.move(history.size() - 1, gap);
      history.commit();
      history.assertEveryRevisionAfterReopening();
    }
  }

  @Test
  void siblingsThatRotateToTheFrontRelabelNothing() {
    try (ProjectionOrderHistory history = history(Setup.of(Layout.CONTAINERS, 20))) {
      for (int commit = 0; commit < 40; commit++) {
        for (int move = 0; move < 20; move++) {
          history.move(history.size() - 1, 0);
        }
        history.commit();
      }
      assertEquals(0L, history.relabelledRows());
      history.assertEveryRevisionAfterReopening();
    }
  }

  @ParameterizedTest
  @EnumSource(Layout.class)
  void aPlaceThatIsSplitAgainAndAgainKeepsShortLabels(final Layout layout) {
    try (ProjectionOrderHistory history = history(Setup.of(layout, 2))) {
      for (int insert = 0; insert < 400; insert++) {
        // Alternately after and before the previous one: every new sibling halves the place left.
        history.insert(1 + (insert + 1) / 2, 1);
        if (insert % 4 == 3) {
          history.commit();
        }
      }
      history.assertEveryRevisionAfterReopening();
    }
  }

  @ParameterizedTest
  @CsvSource({"RECORDS, 0", "RECORDS, 500", "CONTAINERS, 700", "ELEMENTS, 500"})
  void oneTransactionMayPlaceEveryRow(final Layout layout, final int epochNodes) {
    final Random random = new Random(11);
    final Setup setup = new Setup(layout, 50, VersioningType.SLIDING_SNAPSHOT, epochNodes, 1, false);
    try (ProjectionOrderHistory history = history(setup)) {
      for (int insert = 0; insert < 1500; insert++) {
        history.insert(1 + (insert + 1) / 2, 1);
      }
      for (int insert = 0; insert < 1500; insert++) {
        history.insert(0, 1);
      }
      for (int move = 0; move < 200; move++) {
        history.move(random.nextInt(history.size()), 700);
      }
      history.commit();
      history.insert(0, 1);
      history.commit();
      history.assertEveryRevisionAfterReopening();
    }
  }

  @Test
  void batchedContainerEntriesFinishBeforeLabelsAreShortened() {
    try (ProjectionOrderHistory history = history(Setup.of(Layout.CONTAINERS, 2))) {
      for (int split = 0; split < 40; split++) {
        final int place = 1 + (split + 1) / 2;
        history.insert(place, 1);
        history.insertViaUnindexedContainerMove(place, 257);
        history.commit();
        history.remove(place);
        history.commit();
      }
      history.assertEveryRevisionAfterReopening();
      history.assertImportHasTheSameRows(directory.resolve("target"));
    }
  }

  @Test
  void aContainerThatIsRelabelledTakesItsRowsAlong() {
    try (ProjectionOrderHistory history = history(Setup.of(Layout.CONTAINERS, 2))) {
      for (int insert = 0; insert < 120; insert++) {
        history.insert(1 + (insert + 1) / 2, 1 + insert % 5 * 60);
        history.commit();
      }
      history.assertEveryRevisionAfterReopening();
    }
  }

  @Test
  void everyProjectionAndItsTemporalAggregatesFollow() {
    final Setup setup = new Setup(Layout.RECORDS, 300, VersioningType.SLIDING_SNAPSHOT, 0, 3, true);
    final Random random = new Random(13);
    try (ProjectionOrderHistory history = history(setup)) {
      for (int commit = 0; commit < 60; commit++) {
        for (int insert = 0; insert < 100; insert++) {
          history.insert(0, 1);
        }
        history.update(random.nextInt(history.size()));
        history.move(random.nextInt(history.size()), random.nextInt(history.size()));
        history.remove(random.nextInt(history.size()));
        history.commit();
      }
      history.assertEveryRevisionAfterReopening();
    }
  }

  @ParameterizedTest
  @EnumSource(value = Layout.class, names = {"RECORDS", "CONTAINERS"})
  void targetStateImportsKeepOrderAndShortLabels(final Layout layout) {
    try (ProjectionOrderHistory history = history(Setup.of(layout, 4))) {
      for (int commit = 0; commit < 60; commit++) {
        for (int insert = 0; insert < 60; insert++) {
          history.insert(0, 1);
        }
        for (int insert = 0; insert < 9; insert++) {
          history.insert(history.size() / 2, 1);
          history.move(history.size() / 3, history.size() / 2);
        }
        history.commit();
      }
      history.assertImportHasTheSameRows(directory.resolve("target"));
    }
  }

  /** Clause 5 at its limit, on the labels alone. */
  @ParameterizedTest
  @CsvSource({"FIRST, 1", "FIRST, 1000", "BEFORE_FIXED, 1", "BEFORE_FIXED, 333", "AFTER_FIXED, 1", "AFTER_FIXED, 333"})
  void aHundredThousandSiblingsAtOnePlaceKeepShortLabels(final String place, final int batch) {
    final Siblings siblings = new Siblings(100_010);
    long last = Siblings.NONE;
    for (int loaded = 0; loaded < 10; loaded++) {
      last = siblings.insertAfter(last);
    }
    siblings.label(last);
    final long fixed = siblings.first(5);
    long left = switch (place) {
      case "FIRST" -> Siblings.NONE;
      case "BEFORE_FIXED" -> siblings.first(4);
      default -> fixed;
    };
    for (int placed = 0; placed < 100_000;) {
      long newest = left;
      for (int index = 0; index < batch && placed < 100_000; index++, placed++) {
        newest = siblings.insertAfter(newest);
      }
      siblings.label(newest);
      if (place.equals("BEFORE_FIXED")) {
        left = newest;
      }
    }
    siblings.assertOrderedAndShort();
  }

  /**
   * Clause 3: a gap between two loaded siblings holds a run until it leaves none of them two values.
   */
  @Test
  void aGapIsFilledBeforeLabelsGetLonger() {
    final int gap = 16;
    for (int count = 1; count <= gap; count++) {
      final Siblings siblings = new Siblings(count + 2);
      final long left = siblings.insertAfter(Siblings.NONE);
      long newest = siblings.insertAfter(left);
      siblings.label(newest);
      final int[] before = siblings.directory.localLabel(left).getDivisionValues();
      final int[] after = siblings.directory.localLabel(newest).getDivisionValues();
      assertEquals(gap, after[1] - before[1], "distance of two loaded siblings");
      newest = left;
      for (int index = 0; index < count; index++) {
        newest = siblings.insertAfter(newest);
      }
      siblings.label(newest);
      siblings.assertOrderedAndShort();
      if (gap >= 2 * (count + 1)) {
        assertEquals(before.length, siblings.directory.localLabel(newest).getDivisionValues().length,
            count + " siblings fit into the gap");
      }
    }
  }

  /**
   * Clause 4 against a plain model of it: when a label gets more than eight divisions, exactly the
   * siblings that share its longest prefix with few enough rows are relabelled, below that prefix.
   */
  @Property(tries = 120, shrinking = ShrinkingMode.OFF)
  void aTooLongLabelIsShortenedWithItsCluster(@ForAll final long seed) throws ReflectiveOperationException {
    final Random random = new Random(seed);
    // Rows below each sibling: few of them reach a bound exactly, many the widest cluster.
    final int[] mostRows = {1, 2, 5, 5, 9, 5000};
    final long[] rows = random.longs(605, 1, 1L + mostRows[random.nextInt(mostRows.length)]).toArray();
    // How often the next sibling is placed after the newest one, not before it.
    final int after = 1 + random.nextInt(7);
    final Siblings siblings = new Siblings(603);
    long left = siblings.insertAfter(Siblings.NONE);
    siblings.label(siblings.insertAfter(siblings.insertAfter(left)));
    int clusters = 0;
    for (int insert = 0; insert < 600; insert++) {
      final long placed = siblings.insertAfter(left);
      final LongArrayList crowded = new LongArrayList();
      siblings.label(placed, crowded);
      if (random.nextInt(8) < after) {
        left = placed;
      }
      final Map<Long, int[]> before = siblings.labels();
      final int[] label = before.get(placed);
      assertEquals(label.length > 8
          ? LongArrayList.of(placed)
          : LongArrayList.of(), crowded);
      if (crowded.isEmpty()) {
        continue;
      }

      clusters++;
      int shared = 8;
      Set<Long> cluster;
      do {
        final int prefix = --shared;
        cluster = before.entrySet()
                        .stream()
                        .filter(entry -> entry.getValue().length > prefix
                            && Arrays.equals(entry.getValue(), 0, prefix, label, 0, prefix))
                        .map(Map.Entry::getKey)
                        .collect(Collectors.toSet());
      } while (cluster.stream().mapToLong(key -> rows[key.intValue()]).sum() > ProjectionOrderHistory.clusterBound(
          shared));

      final Set<Long> relabelled = new HashSet<>();
      siblings.shorten(placed, relabelled, rows);
      assertEquals(cluster, relabelled);
      siblings.assertOrderedAndShort();
      for (final Map.Entry<Long, int[]> entry : siblings.labels().entrySet()) {
        if (cluster.contains(entry.getKey())) {
          assertEquals(shared + 1, entry.getValue().length);
          assertTrue(Arrays.equals(entry.getValue(), 0, shared, label, 0, shared));
        } else {
          assertArrayEquals(before.get(entry.getKey()), entry.getValue());
        }
      }
    }
    assertTrue(clusters > 0, "the place has to get crowded");
  }

  /** One run that is longer than a division has room for at the usual distance. */
  @Test
  void aRunOfMoreThanAMillionSiblingsFitsBetweenTwoLabels() {
    final int run = 1_100_000;
    final Siblings siblings = new Siblings(run + 2);
    final long first = siblings.insertAfter(Siblings.NONE);
    siblings.label(siblings.insertAfter(first));
    long newest = first;
    for (int index = 0; index < run; index++) {
      newest = siblings.insertAfter(newest);
    }
    siblings.label(newest);
    siblings.assertOrderedAndShort();
  }

  /**
   * The longest run between two labelled siblings: a division holds just under 2^30 odd values. So
   * many siblings do not fit into a test, so it asks for their labels directly.
   */
  @Test
  void aRunThatNoDivisionCanHoldIsRefused() throws ReflectiveOperationException {
    final long longest = (1L << 30) - 2L;
    final int[] fixed = {1, 8193};
    final Class<?> spreads = Class.forName(ProjectionStructuralOrderDirectory.class.getName() + "$Spread");
    final Method between = spreads.getDeclaredMethod("between", int[].class, int[].class, long.class);
    final Method at = spreads.getDeclaredMethod("at", long.class);
    between.setAccessible(true);
    at.setAccessible(true);

    final var constructor = spreads.getDeclaredConstructor();
    constructor.setAccessible(true);
    final Object spread = between.invoke(constructor.newInstance(), null, fixed, longest);
    SirixDeweyID previous = null;
    for (final long item : new long[] {0L, 1L, longest / 2L, longest / 2L + 1L, longest - 2L, longest - 1L}) {
      final SirixDeweyID label = new SirixDeweyID((int[]) at.invoke(spread, item));
      assertTrue(previous == null || previous.compareTo(label) < 0, previous + " comes before " + label);
      assertEquals(label, new SirixDeweyID(label.toBytes()), "a label can be stored");
      previous = label;
    }
    assertTrue(previous.compareTo(new SirixDeweyID(fixed)) < 0);
    final InvocationTargetException refused =
        assertThrows(InvocationTargetException.class, () -> between.invoke(spread, null, fixed, longest + 1L));
    assertInstanceOf(IllegalStateException.class, refused.getCause());
  }

  /** Local labels are unique within one parent. Moving between parents can land on either bound. */
  @ParameterizedTest
  @ValueSource(ints = {3, 35})
  void movingBesideAnEqualLabelReplacesOnlyTheMovedLabel(final int old) throws ReflectiveOperationException {
    final Siblings siblings = new Siblings(3);
    final long left = siblings.insertAfter(Siblings.NONE);
    final long moved = siblings.insertAfter(left);
    final long right = siblings.insertAfter(moved);
    siblings.seed(left, 1, 3);
    siblings.seed(moved, 1, old);
    siblings.seed(right, 1, 35);
    siblings.directory.relabelDisplaced(moved, siblings::node, ProjectionStructuralOrderDirectory.RelabelSink.SEALED);
    siblings.assertOrderedAndShort();
    assertArrayEquals(new int[] {1, 3}, siblings.directory.localLabel(left).getDivisionValues());
    assertArrayEquals(new int[] {1, 35}, siblings.directory.localLabel(right).getDivisionValues());
  }

  /** No insertion or move may publish a label in an empty or inverted interval. */
  @ParameterizedTest
  @ValueSource(ints = {35, 37})
  void invalidBoundsRefuseBothInsertAndMoveBeforeWriting(final int lower) throws ReflectiveOperationException {
    final Siblings siblings = new Siblings(3);
    final long left = siblings.insertAfter(Siblings.NONE);
    final long placed = siblings.insertAfter(left);
    final long right = siblings.insertAfter(placed);
    siblings.seed(left, 1, lower);
    siblings.seed(right, 1, 35);
    assertThrows(IllegalStateException.class, () -> siblings.label(placed));
    assertNull(siblings.directory.localLabel(placed));
    siblings.seed(placed, 1, 3);
    assertThrows(IllegalStateException.class, () -> siblings.directory.relabelDisplaced(placed, siblings::node,
        ProjectionStructuralOrderDirectory.RelabelSink.SEALED));
    assertArrayEquals(new int[] {1, 3}, siblings.directory.localLabel(placed).getDivisionValues());
  }

  /** At exactly eight divisions a move is complete, even if an earlier placement queued this key. */
  @Test
  void movingToTheEighthDivisionNeedsNoShortening() throws ReflectiveOperationException {
    final Siblings siblings = new Siblings(2);
    final long left = siblings.insertAfter(Siblings.NONE);
    final long moved = siblings.insertAfter(left);
    siblings.seed(left, 1, 2, 2, 2, 2, 2, 2, 3);
    siblings.seed(moved, 1, 2, 2, 2, 2, 2, 2, 3);
    final LongArrayList crowded = new LongArrayList();
    siblings.directory.relabelDisplaced(moved, siblings::node, Siblings.sink(crowded, new HashSet<>(), null));
    assertTrue(crowded.isEmpty(), "an eight-division move must not schedule another maintenance pass");
    final SirixDeweyID label = siblings.directory.localLabel(moved);
    assertEquals(8, label.getNumberOfDivisions());
    final Set<Long> relabelled = new HashSet<>();
    siblings.shorten(moved, relabelled, new long[] {0, 0, 1, 1});
    assertTrue(relabelled.isEmpty());
    assertEquals(label, siblings.directory.localLabel(moved));
    siblings.assertOrderedAndShort();
  }

  /** The first append still fits in eight divisions. The next one must carry into a ninth. */
  @Test
  void anAppendRunIsShortenedEvenWhenItsFirstLabelStillFits() throws ReflectiveOperationException {
    final Siblings siblings = new Siblings(3);
    final long left = siblings.insertAfter(Siblings.NONE);
    // Seed the last label directly instead of appending millions of siblings to exhaust a division.
    siblings.seed(left, 1, 2, 2, 2, 2, 2, 2, Integer.MAX_VALUE - 18);
    final long first = siblings.insertAfter(left);
    siblings.insertAfter(first);
    final LongArrayList crowded = new LongArrayList();
    siblings.label(first, crowded);
    final long[] rows = new long[5];
    Arrays.fill(rows, 1L);
    for (int index = 0; index < crowded.size(); index++) {
      siblings.shorten(crowded.getLong(index), new HashSet<>(), rows);
    }
    siblings.assertOrderedAndShort();
  }

  /** Appending goes on when a division has no value left, whatever the last value was. */
  @ParameterizedTest
  @ValueSource(ints = {Integer.MAX_VALUE - 16, Integer.MAX_VALUE - 14, Integer.MAX_VALUE - 2})
  void appendingContinuesPastTheEndOfADivision(final int lastDivision) {
    SirixDeweyID previous = new SirixDeweyID(new int[] {1, lastDivision});
    for (int append = 0; append < 5; append++) {
      final SirixDeweyID next = ProjectionStructuralOrderDirectory.Accessor.nextAppendLabel(previous);
      assertTrue(previous.compareTo(next) < 0, previous + " comes before " + next);
      previous = next;
    }
    assertEquals(3, previous.getDivisionValues().length);
  }

  /**
   * Records of one array that exist only as sibling links, and their labels in an in-memory
   * directory.
   */
  static final class Siblings {
    static final long NONE = Fixed.NULL_NODE_KEY.getStandardProperty();
    private static final long ROOT = 0L;
    private static final long ARRAY = 1L;
    static final int FIRST_RECORD = 2;

    final ProjectionStructuralOrderDirectory.Accessor directory = ProjectionStructuralOrderDirectory.inMemory();
    private final long[] left;
    private final long[] right;
    private int size;
    private long firstKey = NONE;

    Siblings(final int capacity) {
      left = new long[capacity + FIRST_RECORD];
      right = new long[capacity + FIRST_RECORD];
      Arrays.fill(left, NONE);
      Arrays.fill(right, NONE);
    }

    long insertAfter(final long previous) {
      final int key = FIRST_RECORD + size++;
      final long next = previous == NONE
          ? firstKey
          : right[(int) previous];
      left[key] = previous;
      right[key] = next;
      if (next != NONE) {
        left[(int) next] = key;
      }
      if (previous == NONE) {
        firstKey = key;
      } else {
        right[(int) previous] = key;
      }
      return key;
    }

    private long first(final int index) {
      long key = firstKey;
      for (int step = 0; step < index; step++) {
        key = right[(int) key];
      }
      return key;
    }

    private void seed(final long key, final int... divisions) throws ReflectiveOperationException {
      final Method put = directory.getClass().getDeclaredMethod("putLocalLabel", long.class, SirixDeweyID.class);
      put.setAccessible(true);
      put.invoke(directory, key, new SirixDeweyID(divisions));
    }

    private void label(final long key) {
      directory.fullLabel(key, this::node, ProjectionStructuralOrderDirectory.RelabelSink.SEALED);
    }

    /** Label a sibling and note the ones whose labels are too long. */
    private void label(final long key, final LongArrayList crowded) {
      directory.fullLabel(key, this::node, sink(crowded, new HashSet<>(), null));
    }

    private void shorten(final long key, final Set<Long> relabelled, final long[] rows)
        throws ReflectiveOperationException {
      final Method relabelCluster = directory.getClass()
                                             .getDeclaredMethod("relabelCluster", long.class, LongFunction.class,
                                                 ProjectionStructuralOrderDirectory.RelabelSink.class);
      final LongFunction<ImmutableNode> nodes = this::node;
      relabelCluster.invoke(directory, key, nodes, sink(new LongArrayList(), relabelled, rows));
    }

    /** By reflection, so that these tests also compile against a build without FMT-310 (CONV-308). */
    private static ProjectionStructuralOrderDirectory.RelabelSink sink(final LongArrayList crowded,
        final Set<Long> relabelled, final long @Nullable [] rows) {
      final Class<ProjectionStructuralOrderDirectory.RelabelSink> type =
          ProjectionStructuralOrderDirectory.RelabelSink.class;
      return type.cast(
          Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (sink, method, arguments) -> {
            final long nodeKey = (Long) arguments[0];
            if (method.getName().equals("crowded")) {
              crowded.add(nodeKey);
              return null;
            }
            assertEquals("relabelled", method.getName());
            assertTrue(relabelled.add(nodeKey), "a sibling is relabelled once");
            return rows[(int) nodeKey];
          }));
    }

    private Map<Long, int[]> labels() {
      final Map<Long, int[]> labels = new HashMap<>();
      for (long key = firstKey; key != NONE; key = right[(int) key]) {
        labels.put(key, directory.localLabel(key).getDivisionValues());
      }
      return labels;
    }

    ImmutableNode node(final long key) {
      final long parent = key == ROOT
          ? NONE
          : key == ARRAY
              ? ROOT
              : ARRAY;
      return new ObjectNode(key, parent, 0, 0, right[(int) key], left[(int) key], NONE, NONE, 0L, 0L, 0L,
          LongHashFunction.xx3(), (byte[]) null);
    }

    private void assertOrderedAndShort() {
      SirixDeweyID previous = null;
      int count = 0;
      for (long key = firstKey; key != NONE; key = right[(int) key], count++) {
        final SirixDeweyID label = directory.localLabel(key);
        assertNotNull(label);
        if (previous != null && previous.compareTo(label) >= 0) {
          fail("sibling " + key + " has " + label + " after " + previous);
        }
        if (label.getDivisionValues().length > 8) {
          fail("sibling " + key + " has a label of " + label.getDivisionValues().length + " divisions");
        }
        previous = label;
      }
      assertEquals(size, count);
    }
  }
}
