package io.sirix.service.json.serialize;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.budget.EngineWorkCounters;
import io.sirix.budget.WorkCapture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Isolated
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
  void accountingRequiresExactlyTheIndependentlyMeasuredPositionings() {
    for (final long reported : new long[] {0, 1, 3, 9, 10_000}) {
      final Map<Long, Long> positions = Map.of(7L, reported);
      final CoreDiffRead.Observed work =
          new CoreDiffRead.Observed(Map.of(CoreDiffRead.Purpose.CLASSIFICATION, positions),
              Map.of(1, Map.of(CoreDiffRead.Purpose.CLASSIFICATION, positions)), positions, 0, List.of(), 0);
      assertThrows(AssertionError.class, () -> assertAccounting(work, 2));
    }
    final Map<Long, Long> positions = Map.of(7L, 2L);
    assertAccounting(new CoreDiffRead.Observed(Map.of(CoreDiffRead.Purpose.CLASSIFICATION, positions),
        Map.of(1, Map.of(CoreDiffRead.Purpose.CLASSIFICATION, positions)), positions, 0, List.of(), 0), 2);
    assertAccounting(new CoreDiffRead.Observed(Map.of(), Map.of(), Map.of(), 0, List.of(), 0), 0);
  }

  @Test
  void aggregateRecoveryCountsBothListsWithoutCountingSharedKeysTwice() {
    final List<Long> old = List.of(7L, 8L, 9L);
    assertRecovery(Map.of(7L, 2L, 8L, 2L, 9L, 2L), old, old);
    assertRecovery(Map.of(), old, old);
    assertThrows(AssertionError.class, () -> assertRecovery(Map.of(7L, 3L, 8L, 3L, 9L, 3L), old, old));
    final List<Long> latest = List.of(7L, 8L, 9L, 10L);
    assertRecovery(Map.of(7L, 2L, 8L, 2L, 9L, 2L, 10L, 1L), old, latest);
    assertThrows(AssertionError.class, () -> assertRecovery(Map.of(7L, 3L, 8L, 2L, 9L, 2L, 10L, 1L), old, latest));
  }

  @Test
  void sideAccountingNeedsEveryAttributedPositioningToNameOneComparedRevision() {
    final Map<Long, Long> twice = Map.of(7L, 2L);
    final Map<CoreDiffRead.Purpose, Map<Long, Long>> classified = Map.of(CoreDiffRead.Purpose.CLASSIFICATION, twice);
    assertSides(observed(classified, Map.of(1, Map.of(CoreDiffRead.Purpose.CLASSIFICATION, twice))), 1, 2);
    assertSides(observed(classified, Map.of(1, Map.of(CoreDiffRead.Purpose.CLASSIFICATION, Map.of(7L, 1L)), 2,
        Map.of(CoreDiffRead.Purpose.CLASSIFICATION, Map.of(7L, 1L)))), 1, 2);
    // One of the two positionings reports no side, so the side totals fall short.
    assertThrows(AssertionError.class,
        () -> assertSides(observed(classified, Map.of(1, Map.of(CoreDiffRead.Purpose.CLASSIFICATION, Map.of(7L, 1L)))),
            1, 2));
    // A third revision is not one of the two the request compares.
    assertThrows(AssertionError.class,
        () -> assertSides(observed(classified, Map.of(3, Map.of(CoreDiffRead.Purpose.CLASSIFICATION, twice))), 1, 2));
  }

  @Test
  void perSideRecoveryBoundsEachListOnItsOwnSideAndRejectsReworkOfAKnownLength() {
    final List<Long> shared = List.of(7L, 8L, 9L);
    final Map<Long, Long> once = Map.of(7L, 1L, 8L, 1L, 9L, 1L);
    final CoreDiffRead.Purpose recovery = CoreDiffRead.Purpose.CHILD_COUNT_RECOVERY;
    // Both sides recover their own equal-width list once per child: three positions each, six in
    // all, which the aggregate bound also allows.
    assertPerSideRecovery(observed(Map.of(recovery, Map.of(7L, 2L, 8L, 2L, 9L, 2L)),
        Map.of(1, Map.of(recovery, once), 2, Map.of(recovery, once))), 1, 2, shared, shared);
    // The same six positions with four on one side break that side's own length, which only the
    // side-qualified observation can tell apart from the compliant split above.
    assertThrows(AssertionError.class,
        () -> assertPerSideRecovery(
            observed(Map.of(recovery, Map.of(7L, 2L, 8L, 2L, 9L, 2L)), Map.of(1,
                Map.of(recovery, Map.of(7L, 2L, 8L, 1L, 9L, 1L)), 2, Map.of(recovery, Map.of(7L, 1L, 8L, 1L)))),
            1, 2, shared, shared));
    // A side another purpose walked whole must reuse that length instead of recovering it.
    final Map<Integer, Map<CoreDiffRead.Purpose, Map<Long, Long>>> classifiedOldSide =
        Map.of(1, Map.of(CoreDiffRead.Purpose.CLASSIFICATION, once), 2, Map.of(recovery, once));
    assertPerSideRecovery(observed(Map.of(), classifiedOldSide), 1, 2, shared, shared);
    assertThrows(AssertionError.class,
        () -> assertPerSideRecovery(observed(Map.of(), Map.of(1,
            Map.of(CoreDiffRead.Purpose.CLASSIFICATION, once, recovery, Map.of(7L, 1L)), 2, Map.of(recovery, once))), 1,
            2, shared, shared));
    // A partly classified side is not a known length: it may still pay for its own list.
    assertPerSideRecovery(observed(Map.of(), Map.of(1,
        Map.of(CoreDiffRead.Purpose.CLASSIFICATION, Map.of(7L, 1L), recovery, once), 2, Map.of(recovery, once))), 1, 2,
        shared, shared);
    // An empty list needs no reads on either side.
    assertPerSideRecovery(observed(Map.of(), Map.of()), 1, 2, List.of(), List.of());
  }

  private static CoreDiffRead.Observed observed(final Map<CoreDiffRead.Purpose, Map<Long, Long>> byPurpose,
      final Map<Integer, Map<CoreDiffRead.Purpose, Map<Long, Long>>> bySide) {
    return new CoreDiffRead.Observed(byPurpose, bySide, Map.of(), 0, List.of(), 0);
  }

  @Test
  void cursorCounterDelegatesEveryMovementAndCountsOnlySuccesses() throws Exception {
    history("moves", HashType.NONE, true, "[0,[1]]", writer -> writer.commit());
    final long zero = childList("moves", 1, childList("moves", 1, 0).getFirst()).getFirst();
    final long inner = childList("moves", 1, childList("moves", 1, 0).getFirst()).get(1);
    final long last = childList("moves", 1, inner).getFirst();
    final CoreDiffRead.CursorCalls calls = new CoreDiffRead.CursorCalls();
    long successful = 0;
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
          final var counted = calls.wrap(reader);
          for (final Predicate<JsonNodeReadOnlyTrx> movement : movements) {
            final boolean moved = movement.test(reference);
            assertEquals(moved, movement.test(counted));
            assertEquals(reference.getNodeKey(), counted.getNodeKey());
            assertEquals(reference.getKind(), counted.getKind());
            if (moved) {
              successful++;
            }
            assertEquals(successful, calls.total());
          }
          assertTrue(counted.moveTo(last));
          assertEquals(++successful, calls.total());
          final var following =
              WorkCapture.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, EngineWorkCounters.REPLAY_RECORD_VISITS)
                         .call(counted::moveToNextFollowing);
          assertFalse(following.result());
          assertEquals(0, counted.getNodeKey());
          following.work()
                   .assertExactly(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, 3,
                       "a failed following step climbs the inner array, root array and document root")
                   .assertExactly(EngineWorkCounters.REPLAY_RECORD_VISITS, 3,
                       "all three following-axis positionings are document reads");
          assertEquals(successful, calls.total());
          final var sibling =
              WorkCapture.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, EngineWorkCounters.REPLAY_RECORD_VISITS)
                         .call(counted::moveToRightSibling);
          assertFalse(sibling.result());
          sibling.work()
                 .assertExactly(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, 0,
                     "a missing sibling returns before any positioning")
                 .assertExactly(EngineWorkCounters.REPLAY_RECORD_VISITS, 0,
                     "a missing sibling performs no storage lookup either");
          assertEquals(successful, calls.total());
          final var absent =
              WorkCapture.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, EngineWorkCounters.REPLAY_RECORD_VISITS)
                         .call(() -> counted.moveTo(Long.MAX_VALUE));
          assertFalse(absent.result());
          absent.work()
                .assertExactly(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS, 1,
                    "an unsuccessful key seek is one positioning")
                .assertExactly(EngineWorkCounters.REPLAY_RECORD_VISITS, 1,
                    "an unsuccessful document key seek is counted among all records");
          assertEquals(successful, calls.total());
        }
      }
    }
  }
}
