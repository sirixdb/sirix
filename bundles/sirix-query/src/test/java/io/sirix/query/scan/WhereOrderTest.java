/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.scan;

import io.brackit.query.compiler.optimizer.PredicateNode;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Rules 4 and 6 of QRY-208: the order of the conditions, and what is evaluated on a record without
 * the scanned field.
 */
@Verifies("QRY-208")
final class WhereOrderTest {

  private static final PredicateNode A = new PredicateNode.NumCmp("a", "gt", 1);
  private static final PredicateNode B = new PredicateNode.StrEq("b", "x");
  private static final PredicateNode C = new PredicateNode.BoolRef("c");
  private static final PredicateNode CALL = new PredicateNode.StrContains("t", "x");
  private static final PredicateNode MEMBER = new PredicateNode.ArrayContains("m", "x");

  private static PredicateNode and(final PredicateNode... nodes) {
    return new PredicateNode.And(List.of(nodes));
  }

  private static PredicateNode or(final PredicateNode... nodes) {
    return new PredicateNode.Or(List.of(nodes));
  }

  private static PredicateNode not(final PredicateNode node) {
    return new PredicateNode.Not(node);
  }

  @Test
  void cheapConditionsComeFirstAndKeepTheirOrder() {
    assertEquals(and(A, B, CALL, MEMBER), WhereOrder.ofInterpreter(and(MEMBER, A, CALL, B), true));
    assertEquals(and(B, C, not(A), CALL), WhereOrder.ofInterpreter(and(not(A), B, CALL, C), true));
  }

  @Test
  void withoutTheRewriteTheOrderIsTheWrittenOne() {
    assertEquals(and(MEMBER, A, CALL, B), WhereOrder.ofInterpreter(and(MEMBER, and(A, CALL), B), false));
  }

  @Test
  void conjunctionsInParenthesesAreOne() {
    assertEquals(and(A, B, C, CALL), WhereOrder.ofInterpreter(and(and(CALL, A), and(B, C)), true));
  }

  @Test
  void theOrderInsideOtherConditionsIsTheirOwn() {
    assertEquals(or(CALL, and(A, CALL)), WhereOrder.ofInterpreter(or(CALL, and(CALL, A)), true));
    assertEquals(not(and(A, CALL)), WhereOrder.ofInterpreter(not(and(CALL, A)), true));
    assertEquals(and(C, or(A, CALL)), WhereOrder.ofInterpreter(and(or(A, CALL), C), true));
    assertEquals(and(C, or(CALL, and(A, CALL))), WhereOrder.ofInterpreter(and(or(CALL, and(CALL, A)), C), true));
    assertEquals(and(CALL, not(MEMBER)), WhereOrder.ofInterpreter(and(not(MEMBER), CALL), true));
    assertEquals(and(not(A), and(CALL, MEMBER).equals(A)
        ? A
        : CALL), WhereOrder.ofInterpreter(and(not(A), CALL), true), "both cost a call");
  }

  @Test
  void onlyWhatStandsBeforeTheMissingFieldIsEvaluated() {
    assertEquals(List.of(), WhereOrder.evaluatedWithout(and(A, B, C), "a"));
    assertEquals(List.of(A), WhereOrder.evaluatedWithout(and(A, B, C), "b"));
    assertEquals(List.of(A, B), WhereOrder.evaluatedWithout(and(A, B, C), "c"));
    assertEquals(List.of(A, B, C), WhereOrder.evaluatedWithout(and(A, B, C), null));
  }

  @Test
  void aDisjunctionGoesOnBehindAMissingField() {
    assertEquals(List.of(B), WhereOrder.evaluatedWithout(or(A, B), "a"));
    assertEquals(List.of(), WhereOrder.evaluatedWithout(or(not(A), B), "a"), "the negation is true and ends it");
    assertEquals(List.of(B), WhereOrder.evaluatedWithout(and(not(A), B), "a"), "the negation is true and goes on");
    assertEquals(List.of(B), WhereOrder.evaluatedWithout(and(or(A, B), C), "a").subList(0, 1));
    assertEquals(List.of(B, C), WhereOrder.evaluatedWithout(and(or(A, B), C), "a"));
  }

  @Test
  void constantsAreEvaluatedOnNoRecord() {
    assertEquals(List.of(), WhereOrder.evaluatedWithout(and(new PredicateNode.AlwaysFalse(), A), "b"));
    assertEquals(List.of(A), WhereOrder.evaluatedWithout(and(new PredicateNode.AlwaysTrue(), A), "b"));
    assertEquals(List.of(), WhereOrder.evaluatedWithout(or(new PredicateNode.AlwaysTrue(), A), "b"));
  }

  @Test
  void aFieldIsRequiredWhereNothingMatchesWithoutIt() {
    assertTrue(WhereOrder.requires(and(A, B), "a"));
    assertTrue(WhereOrder.requires(and(A, B), "b"));
    assertFalse(WhereOrder.requires(or(A, B), "a"));
    assertFalse(WhereOrder.requires(not(A), "a"));
    assertFalse(WhereOrder.requires(A, "other"));
    assertTrue(WhereOrder.requires(or(A, new PredicateNode.NumCmp("a", "lt", 0)), "a"));
  }

  @Test
  void theScanGoesByTheFieldThatLeavesLeastToProve() {
    assertEquals("a", WhereOrder.scannedField(and(A, B, C), "c", List.of("a", "b", "c")));
    assertEquals("a", WhereOrder.scannedField(and(A, B, C), "a", List.of("a", "b", "c")));
    assertEquals("b", WhereOrder.scannedField(and(or(A, C), B), "b", List.of("a", "b", "c")), "no match needs a or c");
    assertEquals("b", WhereOrder.scannedField(and(or(A, C), B, CALL), "t", List.of("a", "c", "t", "b")));
  }

  @Test
  void thePreferredFieldIsKeptWhereAnotherOneLeavesAsMuch() {
    final PredicateNode eitherWay = and(C, or(and(A, B), and(B, A)));
    assertEquals(List.of(C, B), WhereOrder.evaluatedWithout(eitherWay, "a"));
    assertEquals(List.of(C, A), WhereOrder.evaluatedWithout(eitherWay, "b"));
    assertEquals("b", WhereOrder.scannedField(eitherWay, "b", List.of("b", "a")));
    assertEquals("a", WhereOrder.scannedField(eitherWay, "a", List.of("a", "b")));
  }
}
