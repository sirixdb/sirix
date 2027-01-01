/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.budget;

import io.brackit.query.atomic.QNm;
import io.brackit.query.jdm.Item;
import io.sirix.budget.ZeroAllocationBudget;
import io.sirix.budget.ZeroAllocationBudget.Lane;
import io.sirix.query.json.BasicJsonDBStore;
import io.sirix.query.json.JsonDBObject;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;

/**
 * Comparing and hashing stored arrays and objects allocates nothing, measured on
 * {@link ZeroAllocationBudget} (CONV-306). In a JVM shared with other suites it cannot be measured:
 * those that count page reads replace the code of the readers.
 */
@Verifies("QRY-951")
final class StoredItemComparisonAllocationBudgetTest {

  private static volatile boolean answer;

  @TempDir
  Path directory;

  @Test
  @DisplayName("comparing and hashing stored arrays and objects allocate nothing")
  void comparingAllocatesNothing() throws Exception {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build()) {
      final var collection = store.create("d", "r", "{\"a\":[1,2,3],\"b\":[1,2,3]}");
      final var session = ((JsonDBObject) collection.getDocument("r")).getResourceSession();
      try (var one = session.beginNodeReadOnlyTrx(1); var other = session.beginNodeReadOnlyTrx(1)) {
        one.moveToDocumentRoot();
        one.moveToFirstChild();
        other.moveToDocumentRoot();
        other.moveToFirstChild();
        final JsonDBObject object = new JsonDBObject(one, collection);
        final JsonDBObject sameObject = new JsonDBObject(other, collection);
        final List<Item> items =
            List.of(object, sameObject, (Item) object.get(new QNm("a")), (Item) sameObject.get(new QNm("a")));
        ZeroAllocationBudget.assertAllocatesNothing(Lane.NO_TOP_TIER, "comparing and hashing stored items", 1_000, 3,
            (operations, plantedObjects) -> {
              long compared = 0;
              for (int i = 0; i < operations; i++) {
                compareAll(items);
                compared++;
                if (i < plantedObjects) {
                  ZeroAllocationBudget.plant();
                }
              }
              return compared;
            });
      }
    }
  }

  private static void compareAll(final List<Item> items) {
    for (int i = 0; i < items.size(); i++) {
      for (int j = 0; j < items.size(); j++) {
        answer ^= items.get(i).equals(items.get(j)) ^ items.get(i).hashCode() == items.get(j).hashCode();
      }
    }
  }
}
