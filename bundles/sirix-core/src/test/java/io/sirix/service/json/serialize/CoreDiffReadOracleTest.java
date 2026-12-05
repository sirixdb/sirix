package io.sirix.service.json.serialize;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class CoreDiffReadOracleTest extends CoreDiffReadFixture {
  @Test
  void integralFieldsRejectFractionsWithoutRounding() {
    for (final String field : List.of("value", "oldValue", "nodeKey", "oldParentKey", "oldLeftSiblingKey", "replacedBy",
        "replaces", "size", "oldSize", "descs", "mods", "changes", "childCount", "oldChildCount", "groupFirst",
        "groupLast", "groupedChanges", "runLength", "runFirstKey", "runLastKey", "version", "old-revision",
        "new-revision", "totalChanges")) {
      for (final String wrong : List.of("9.9", "9.0000000000000000001", "18446744073709551625")) {
        final JsonObject object = JsonParser.parseString("{\"" + field + "\":" + wrong + "}").getAsJsonObject();
        assertThrows(AssertionError.class, () -> assertFields(object, field, 9), field + "=" + wrong);
      }
      assertFields(JsonParser.parseString("{\"" + field + "\":9e0}").getAsJsonObject(), field, 9);
    }
  }

  @Test
  void fractionalAndLargeNumbersCompareExactly() {
    final BigDecimal fraction = new BigDecimal("9.1234567890123456789");
    final JsonObject object =
        JsonParser.parseString("{\"value\":9.1234567890123456789,\"nodeKey\":9007199254740993}").getAsJsonObject();
    assertFields(object, "value", fraction, "nodeKey", 9007199254740993L);
    assertThrows(AssertionError.class, () -> assertFields(object, "value", new BigDecimal("9.1234567890123456788")));
    assertThrows(AssertionError.class, () -> assertFields(object, "nodeKey", 9007199254740992L));
    final JsonObject record = new JsonObject();
    record.add("metadata", object);
    assertEquals(9007199254740993L, key(record));
    for (final String wrong : List.of("9.9", "9.0000000000000000001", "9223372036854775808", "\"9\"")) {
      final JsonObject invalid = JsonParser.parseString("{\"metadata\":{\"nodeKey\":" + wrong + "}}").getAsJsonObject();
      assertThrows(AssertionError.class, () -> key(invalid));
    }
  }

  @Test
  void nestedNumericContractsRejectFractionalCountsAndBounds() {
    final JsonObject object = JsonParser
                                        .parseString("{\"totalChangeCounts\":{\"inserted\":1.0000000000000000001,"
                                            + "\"updated\":0,\"deleted\":0,\"replaced\":0}}")
                                        .getAsJsonObject();
    assertThrows(AssertionError.class, () -> assertFields(object, "totalChangeCounts", counts(1, 0, 0, 0)));
    final JsonObject range = childRange(9, "old", 10, "new");
    range.addProperty("firstChildKey", new BigDecimal("9.0000000000000000001"));
    final JsonObject ranged = new JsonObject();
    ranged.add("childRange", range);
    assertThrows(AssertionError.class, () -> assertFields(ranged, "childRange", childRange(9, "old", 10, "new")));
  }

  @Test
  void accountingChecksTheIndependentCallBracket() {
    final Map<CoreDiffRead.Position, Long> calls =
        Map.of(new CoreDiffRead.Position(true, 7), 1L, new CoreDiffRead.Position(false, 7), 1L);
    for (final long reported : new long[] {1, 9}) {
      final Map<Long, Long> positions = Map.of(7L, reported);
      final CoreDiffRead.Observed work = new CoreDiffRead.Observed(
          Map.of(CoreDiffRead.Purpose.CLASSIFICATION, positions), positions, 0, List.of(), 0, calls, 1, 1);
      assertThrows(AssertionError.class, () -> assertAccounting(work, 2));
    }
    for (final long reported : new long[] {2, 3, 8}) {
      final Map<Long, Long> positions = Map.of(7L, reported);
      assertAccounting(new CoreDiffRead.Observed(Map.of(CoreDiffRead.Purpose.CLASSIFICATION, positions), positions, 0,
          List.of(), 0, calls, 1, 1), 2);
    }
  }

  @Test
  void recoveryBoundsPermitRepeatedClassificationButRejectExtraRecovery() {
    final List<Long> old = List.of(7L, 8L);
    final List<Long> latest = List.of(7L, 8L, 9L);
    final Map<CoreDiffRead.Purpose, Map<Long, Long>> classified =
        Map.of(CoreDiffRead.Purpose.CLASSIFICATION, Map.of(7L, 3L, 8L, 3L, 9L, 3L));
    assertRecoveryList(classified, old, "old");
    assertRecoveryList(classified, latest, "new");
    final Map<CoreDiffRead.Purpose, Map<Long, Long>> repeated = Map.of(CoreDiffRead.Purpose.CLASSIFICATION,
        classified.get(CoreDiffRead.Purpose.CLASSIFICATION), CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY, Map.of(7L, 1L));
    assertThrows(AssertionError.class, () -> assertRecoveryList(repeated, old, "old"));
    assertThrows(AssertionError.class, () -> assertRecoveryList(repeated, latest, "new"));
    final Map<CoreDiffRead.Purpose, Map<Long, Long>> partial = Map.of(CoreDiffRead.Purpose.CLASSIFICATION,
        Map.of(7L, 1L, 8L, 1L), CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY, Map.of(9L, 3L));
    assertRecoveryList(partial, old, "old");
    assertRecoveryList(partial, latest, "new");
    final Map<CoreDiffRead.Purpose, Map<Long, Long>> excessive =
        Map.of(CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY, Map.of(7L, 3L));
    assertThrows(AssertionError.class, () -> assertRecoveryList(excessive, old, "old"));
    assertRecoveryList(excessive, latest, "new");
  }

  @Test
  void depthOracleMeasuresBothEndpointShapesBelowTheDocument() {
    history("depth", HashType.NONE, true, "[0]", writer -> {
      at(writer);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[1]]"), JsonNodeTrx.Commit.NO);
      writer.commit();
    });
    assertEquals(2, maxDepth("depth", 1, 1));
    assertEquals(4, maxDepth("depth", 1, 2));
    assertEquals(4, maxDepth("depth", 2, 2));
  }

  @Test
  void cursorCounterDelegatesEveryMovementAndCountsAttemptsOnEachSide() {
    history("moves", HashType.NONE, true, "[0,[1]]", writer -> writer.commit());
    final long zero = childList("moves", 1, childList("moves", 1, 0).getFirst()).getFirst();
    final long inner = childList("moves", 1, childList("moves", 1, 0).getFirst()).get(1);
    final CoreDiffRead.CursorCalls calls = new CoreDiffRead.CursorCalls();
    long attempted = 0;
    final List<Predicate<JsonNodeReadOnlyTrx>> movements = List.of(JsonNodeReadOnlyTrx::moveToDocumentRoot,
        JsonNodeReadOnlyTrx::moveToFirstChild, JsonNodeReadOnlyTrx::moveToFirstChild,
        JsonNodeReadOnlyTrx::moveToRightSibling, JsonNodeReadOnlyTrx::moveToFirstChild,
        JsonNodeReadOnlyTrx::moveToParent, JsonNodeReadOnlyTrx::moveToLastChild, JsonNodeReadOnlyTrx::moveToPrevious,
        reader -> reader.moveTo(zero), JsonNodeReadOnlyTrx::moveToNext, JsonNodeReadOnlyTrx::moveToNextFollowing,
        reader -> reader.moveTo(zero), JsonNodeReadOnlyTrx::moveToNextFollowing, JsonNodeReadOnlyTrx::moveToLeftSibling,
        JsonNodeReadOnlyTrx::moveToParent, JsonNodeReadOnlyTrx::moveToDocumentRoot,
        reader -> reader.moveTo(Long.MAX_VALUE), JsonNodeReadOnlyTrx::moveToParent);
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("moves")) {
      for (final int revision : new int[] {1, 2}) {
        try (var reader = session.beginNodeReadOnlyTrx(revision);
            var reference = session.beginNodeReadOnlyTrx(revision)) {
          final boolean oldSide = revision == 1;
          final var counted = calls.wrap(reader, oldSide);
          for (final Predicate<JsonNodeReadOnlyTrx> movement : movements) {
            final boolean moved = movement.test(reference);
            assertEquals(moved, movement.test(counted));
            assertEquals(reference.getNodeKey(), counted.getNodeKey());
            assertEquals(reference.getKind(), counted.getKind());
            assertEquals(++attempted, calls.total());
          }
          assertTrue(counted.moveTo(inner));
          assertEquals(++attempted, calls.total());
          assertFalse(counted.moveToNextFollowing());
          assertEquals(++attempted, calls.total());
          assertEquals(movements.size() + 2L, calls.calls(oldSide));
          assertEquals(1L, calls.positions().get(new CoreDiffRead.Position(oldSide, Long.MAX_VALUE)));
          long sideCalls = 0;
          for (final Map.Entry<CoreDiffRead.Position, Long> position : calls.positions().entrySet()) {
            if (position.getKey().oldSide() == oldSide) {
              sideCalls += position.getValue();
            }
          }
          assertEquals(movements.size() + 2L, sideCalls);
        }
      }
    }
  }
}
