package io.sirix.node;

import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.Tuple.Tuple2;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The place of a new sibling among its neighbours, for every pair of bounds and over long histories.
 *
 * <p>
 * The label of a sibling is the label of its parent, then any number of even divisions, then one odd
 * division above 1. The oracle for a pair is the order of the plain numbers; the oracle for a history
 * is a list that is edited like the document and knows nothing of labels.
 * </p>
 */
@Verifies("JAPI-118")
class SirixDeweyIDSiblingOrderPropertyTest {

  private static final int[] PARENT = {1, 17};

  /** Both bounds and a right neighbour with one more division: the new sibling got the left label. */
  @Example
  void aSiblingBeforeALongerLabelGetsAPlaceOfItsOwn() {
    assertFits(new int[] {1, 2, 3}, new int[] {1, 2, 6, 3});
  }

  /** Every pair of labels with up to three even divisions: equal lengths and neighbours by one too. */
  @Example
  void everyPairOfShortLabelsHasRoomBetween() {
    final List<int[]> labels = new ArrayList<>();
    addLabels(PARENT, 3, labels);
    labels.sort(Arrays::compare);
    assertEquals(340, labels.size());
    for (int left = 0; left < labels.size(); left++) {
      for (int right = left + 1; right < labels.size(); right++) {
        assertFits(labels.get(left), labels.get(right));
      }
    }
  }

  @Property(tries = 5_000)
  void aPairOfAnyLabelsHasRoomBetween(@ForAll("pairs") final Tuple2<int[], int[]> pair) {
    final int order = Arrays.compare(pair.get1(), pair.get2());
    if (order < 0) {
      assertFits(pair.get1(), pair.get2());
    } else if (order > 0) {
      assertFits(pair.get2(), pair.get1());
    }
  }

  /** An odd step inserts, an even step moves; both choose the place from the size of the list. */
  @Property(tries = 200)
  void labelsStayInDocumentOrder(@ForAll @Size(min = 1, max = 300) final List<@IntRange(min = 0) Integer> steps) {
    final List<SirixDeweyID> document = new ArrayList<>();
    document.add(new SirixDeweyID(new int[] {1, 17, 17}));
    for (final int step : steps) {
      final int choice = step >>> 1;
      if ((step & 1) == 0 && document.size() > 1) {
        document.remove(choice % document.size());
      }
      final int place = choice / 7 % (document.size() + 1);
      final SirixDeweyID left = place == 0
          ? null
          : document.get(place - 1);
      final SirixDeweyID right = place == document.size()
          ? null
          : document.get(place);
      document.add(place, SirixDeweyID.newBetween(left, right));
    }
    for (int left = 0; left < document.size(); left++) {
      assertSibling(document.get(left), PARENT);
      for (int right = left + 1; right < document.size(); right++) {
        assertOrdered(document.get(left), document.get(right));
      }
    }
  }

  /** Two labels drawn apart, or the second one step beside the first in one division. */
  @Provide
  Arbitrary<Tuple2<int[], int[]>> pairs() {
    final Arbitrary<Tuple2<int[], int[]>> independent = Combinators.combine(labels(), labels()).as(Tuple::of);
    final Arbitrary<Tuple2<int[], int[]>> beside =
        Combinators.combine(labels(), Arbitraries.integers().between(0, 6), Arbitraries.of(-1, 1, 2),
            Arbitraries.integers().between(1, 40)).as((label, position, step, tail) -> {
              final int changed = PARENT.length + position % (label.length - PARENT.length);
              final int value = Math.max(2, label[changed] + step);
              final int[] other = Arrays.copyOf(label, value % 2 == 0
                  ? changed + 2
                  : changed + 1);
              other[changed] = value;
              if (value % 2 == 0) {
                other[changed + 1] = 2 * tail + 1;
              }
              return Tuple.of(label, other);
            });
    return Arbitraries.oneOf(independent, beside);
  }

  private static Arbitrary<int[]> labels() {
    final Arbitrary<Integer> half =
        Arbitraries.oneOf(Arbitraries.integers().between(1, 12), Arbitraries.integers().between(1, 100_000_000));
    return Combinators.combine(half.array(int[].class).ofMaxSize(5), half).as((evens, last) -> {
      final int[] label = Arrays.copyOf(PARENT, PARENT.length + evens.length + 1);
      for (int i = 0; i < evens.length; i++) {
        label[PARENT.length + i] = 2 * evens[i];
      }
      label[label.length - 1] = 2 * last + 1;
      return label;
    });
  }

  private static void addLabels(final int[] prefix, final int evenDivisions, final List<int[]> labels) {
    for (int division = 2; division < 10; division++) {
      final int[] label = Arrays.copyOf(prefix, prefix.length + 1);
      label[prefix.length] = division;
      if (division % 2 == 1) {
        labels.add(label);
      } else if (evenDivisions > 0) {
        addLabels(label, evenDivisions - 1, labels);
      }
    }
  }

  private static void assertFits(final int[] left, final int[] right) {
    final SirixDeweyID leftId = new SirixDeweyID(left);
    final SirixDeweyID rightId = new SirixDeweyID(right);
    final SirixDeweyID between = SirixDeweyID.newBetween(leftId, rightId);
    assertSibling(between, leftId.getParent().getDivisionValues());
    assertOrdered(leftId, between);
    assertOrdered(between, rightId);
  }

  private static void assertSibling(final SirixDeweyID id, final int[] parent) {
    assertArrayEquals(parent, id.getParent().getDivisionValues(), id::toString);
    assertEquals(new SirixDeweyID(id.getDivisionValues()).getLevel(), id.getLevel(), id::toString);
  }

  private static void assertOrdered(final SirixDeweyID left, final SirixDeweyID right) {
    assertTrue(Arrays.compare(left.getDivisionValues(), right.getDivisionValues()) < 0, () -> left + " < " + right);
    assertTrue(left.compareTo(right) < 0, () -> left + " < " + right);
  }
}
