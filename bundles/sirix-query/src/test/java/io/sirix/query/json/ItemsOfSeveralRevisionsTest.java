/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.query.json;

import io.brackit.query.jdm.Item;
import io.sirix.query.SirixCompileChain;
import io.sirix.query.SirixQueryContext;
import io.sirix.spec.Verifies;
import io.brackit.query.Query;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** What an item says about its place in time next to the same item of another revision. */
@Verifies("QRY-930")
final class ItemsOfSeveralRevisionsTest {

  private static final int REVISIONS = 4;

  @TempDir
  Path directory;

  @ParameterizedTest
  @CsvSource({"'', object", "'.a', array"})
  @DisplayName("an item is earlier or later than another one as their revisions are")
  void itemsCompareAsTheirRevisions(final String step, final String kind) {
    try (var store = BasicJsonDBStore.newBuilder().location(directory).build();
        var context = SirixQueryContext.createWithJsonStore(store);
        var chain = SirixCompileChain.createWithJsonStore(store)) {
      run(chain, context, "jn:store('d','r','{\"a\":[1],\"n\":1}')");
      for (int revision = 2; revision <= REVISIONS; revision++) {
        run(chain, context, "replace json value of jn:doc('d','r').n with " + revision);
      }
      for (int left = 1; left <= REVISIONS; left++) {
        for (int right = 1; right <= REVISIONS; right++) {
          final Item one = run(chain, context, "jn:doc('d','r'," + left + ")" + step);
          final Item other = run(chain, context, "jn:doc('d','r'," + right + ")" + step);
          if (kind.equals("object")) {
            assertPlaces(left, right, (JsonDBObject) one, (JsonDBObject) other);
          } else {
            assertPlaces(left, right, (JsonDBArray) one, (JsonDBArray) other);
          }
        }
      }
    }
  }

  private static <T extends TemporalJsonDBItem<T>> void assertPlaces(final int left, final int right, final T one,
      final T other) {
    final String places = left + " and " + right;
    assertEquals(left == right + 1, one.isNextOf(other), places);
    assertEquals(left + 1 == right, one.isPreviousOf(other), places);
    assertEquals(left > right, one.isFutureOf(other), places);
    assertEquals(left >= right, one.isFutureOrSelfOf(other), places);
    assertEquals(left < right, one.isEarlierOf(other), places);
    assertEquals(left <= right, one.isEarlierOrSelfOf(other), places);
    assertEquals(left, one.getTrxUnpositioned().getRevisionNumber());
    assertFalse(one.isNextOf(one) || one.isPreviousOf(one) || one.isFutureOf(one) || one.isEarlierOf(one));
  }

  private static Item run(final SirixCompileChain chain, final SirixQueryContext context, final String query) {
    return (Item) new Query(chain, query).evaluate(context);
  }
}
