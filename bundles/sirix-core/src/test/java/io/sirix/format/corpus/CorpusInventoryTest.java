package io.sirix.format.corpus;

import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FMT-405: every kind of contradiction between the code, the inventory and the stores is reported.
 */
@Verifies("FMT-405")
@DisplayName("Inventory of the frozen corpus")
final class CorpusInventoryTest {

  private static final Set<String> DECLARED = Set.of("Kind.PAGE", "Kind.RECORD", "Mode.FAST", "Kind.OLD");

  private static CorpusInventory inventory(final String... rows) {
    return CorpusInventory.parse(List.of(rows));
  }

  private static CorpusInventory complete() {
    return inventory("| Form | Status |", "|---|---|", "| `Kind.PAGE` | `one`, `two` |",
        "| `Kind.RECORD` | part of `Kind.PAGE`: its body |", "| `Mode.*` | not stored: a hint |",
        "| `Kind.OLD` | left out: nobody can write it |", "| `codec:1` | `two` |",
        "| `codec:2` | open: pending member |");
  }

  @Test
  void aCompleteInventoryHasNoProblem() {
    assertEquals(List.of(), complete().check(DECLARED, Set.of("one", "two")));
    assertEquals(List.of(), complete().check("one", Set.of("Kind.PAGE")));
    assertEquals(List.of(), complete().check("two", Set.of("Kind.PAGE", "codec:1")));
    assertEquals(List.of("codec:2"), complete().forms(CorpusInventory.Status.OPEN));
    assertEquals(List.of("Kind.OLD"), complete().forms(CorpusInventory.Status.LEFT_OUT));
  }

  @Test
  void aDeclaredFormWithoutARowIsReported() {
    assertEquals(List.of("The code declares Kind.NEW, the inventory does not list it"), complete().check(
        Set.of("Kind.PAGE", "Kind.RECORD", "Mode.FAST", "Kind.OLD", "Kind.NEW"), Set.of("one", "two")));
  }

  @Test
  void aRowForAConstantTheCodeDoesNotHaveIsReported() {
    assertEquals(List.of("The inventory lists Kind.OLD, the code does not declare it"),
        complete().check(Set.of("Kind.PAGE", "Kind.RECORD", "Mode.FAST"), Set.of("one", "two")));
    assertEquals(List.of("The inventory lists Mode.*, the code declares nothing there"),
        complete().check(Set.of("Kind.PAGE", "Kind.RECORD", "Kind.OLD"), Set.of("one", "two")));
  }

  @Test
  void aWholeClassCanOnlyBeCalledNotStored() {
    assertEquals(List.of("The inventory lists Mode.* as one, but each stored form needs a row"),
        inventory("| `Mode.*` | left out: too many |").check(Set.of("Mode.FAST"), Set.of()));
  }

  @Test
  void aMemberThatDoesNotExistOrThatNoRowNeedsIsReported() {
    assertEquals(List.of("The inventory names two for Kind.PAGE, there is no such member",
        "The inventory names two for codec:1, there is no such member"), complete().check(DECLARED, Set.of("one")));
    assertEquals(List.of("The corpus has three, no row needs it"),
        complete().check(DECLARED, Set.of("one", "two", "three")));
  }

  @Test
  void aPartOfAFormNoMemberHoldsIsReported() {
    final List<String> expected = List.of("The inventory calls Kind.RECORD a part of Kind.OLD, which no member holds");
    assertEquals(expected, inventory("| `Kind.RECORD` | part of `Kind.OLD` |", "| `Kind.OLD` | open: later |").check(
        Set.of("Kind.RECORD", "Kind.OLD"), Set.of()));
    assertEquals(expected, inventory("| `Kind.RECORD` | part of `Kind.OLD` |").check(Set.of("Kind.RECORD"), Set.of()));
  }

  @Test
  void aStoreThatDoesNotHoldWhatItsRowSaysIsReported() {
    assertEquals(List.of("The inventory says two holds codec:1, its store does not"),
        complete().check("two", Set.of("Kind.PAGE")));
  }

  @Test
  void aFormInAStoreThatNoRowGivesToAMemberIsReported() {
    assertEquals(List.of("one holds codec:3, the inventory does not list it"),
        complete().check("one", Set.of("Kind.PAGE", "codec:3")));
    assertEquals(List.of("one holds codec:2, the inventory says OPEN"),
        complete().check("one", Set.of("Kind.PAGE", "codec:2")));
    assertEquals(List.of("one holds Mode.FAST, the inventory says NOT_STORED"),
        complete().check("one", Set.of("Kind.PAGE", "Mode.FAST")));
  }

  @Test
  void aBooleanSettingNeedsARowForBothValues() {
    final CorpusInventory inventory = inventory("| `setting:a=true` | `one` |", "| `setting:b=false` | `one` |",
        "| `setting:b=true` | not stored: only written when false |");
    assertEquals(List.of("one holds setting:a=true, the inventory does not list setting:a=false"),
        inventory.check("one", new TreeSet<>(Set.of("setting:a=true", "setting:b=false"))));
    assertEquals(
        List.of("one holds setting:a=false, the inventory does not list it",
            "one holds setting:a=false, the inventory does not list setting:a=true"),
        inventory("| `x` | `one` |").check("one", new TreeSet<>(Set.of("setting:a=false", "x"))));
  }

  @Test
  void aRowWithoutAStatusOrWithTwoIsRefused() {
    for (final String statement : List.of("somewhere", "open:", "open", "`one` and `two`", "part of codec 1")) {
      assertThrows(IllegalArgumentException.class, () -> inventory("| `Kind.PAGE` | " + statement + " |"), statement);
    }
    assertThrows(IllegalArgumentException.class,
        () -> inventory("| `Kind.PAGE` | `one` |", "| `Kind.PAGE` | open: later |"));
  }
}
