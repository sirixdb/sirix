package io.sirix.service.json.serialize;

import com.google.gson.JsonObject;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.cache.IndexLogKey;
import io.sirix.index.IndexType;
import io.sirix.page.KeyValueLeafPage;
import io.sirix.page.PageReference;
import io.sirix.settings.Constants;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.util.Locale;
import java.util.Random;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-308 and REST-302 clauses 2 to 4 on documents that span several leaf pages of one trie height
 * or outgrow their trie, where the computed source takes its candidates from page-level change
 * evidence: value updates on a leaf other than the first, growth into new leaves, a revert that
 * removes them again, and updates of a record too large for an inline slot image. Every compared
 * pair must answer byte for byte as the full comparison does and as the composed commit diffs do
 * wherever every step has a file.
 */
@Isolated
final class CoreDiffReadPageEvidenceTest extends CoreDiffReadFixture {
  private static final int ELEMENTS = 1_100;
  private static final int UPDATED = 1_050;
  private static final int LATER = 1_060;
  private static final int APPENDED = 2_500;
  // An array element holding a decimal of 2,600 digits needs more than MAX_RECORD_SIZE bytes.
  // Strings,
  // even of 4,000 random letters, and the values of named members keep a short inline slot image.
  private static final int DIGITS = 2_600;

  /** Consecutive pairs, then wider spans across the updates, the growth and the revert. */
  private static final int[][] PAIRS = {{1, 2}, {2, 3}, {3, 4}, {4, 5}, {1, 3}, {1, 5}, {3, 5}};

  /**
   * r1 {@code {"n":[0..1099]}}; r2 updates {@code n[1050]} and r3 {@code n[1060]}, both on the second
   * leaf; r4 appends 2,500 numbers to {@code n}, filling two leaves the earlier revisions lack; r5
   * reverts to r3, so those two leaves exist on the old side only. The trie height is the same in all
   * five.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-308"})
  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void multiLeafComparisonsAgreeWithTheFullComparisonAndTheComposedSteps(final HashType hash) throws Exception {
    final String resource = hash.name().toLowerCase(Locale.ROOT);
    final long[] keys = new long[3];
    history(resource, hash, true, "{\"n\":" + numbers(ELEMENTS) + "}", writer -> {
      keys[0] = at(writer);
      keys[1] = at(writer, 0, UPDATED);
      writer.setNumberValue(-1);
      writer.commit();
      keys[2] = at(writer, 0, LATER);
      writer.setNumberValue(-2);
      writer.commit();
      at(writer, 0, ELEMENTS - 1);
      for (int value = ELEMENTS; value < ELEMENTS + APPENDED; value++) {
        writer.insertNumberValueAsRightSibling(value);
      }
      writer.commit();
      writer.revertTo(3);
      writer.commit();
    });
    // Fixture preconditions, so that each pair reaches the page geometry it names.
    assertOneHeight(resource, 5);
    assertTrue(keys[1] >= Constants.NDP_NODE_COUNT && keys[2] >= Constants.NDP_NODE_COUNT,
        "the updated elements must lie on a leaf other than the first");
    if (hash == HashType.NONE) {
      // Without hashes nothing above an element changes, so the update lies on the second leaf only.
      assertTrue(sameLeaf(resource, 1, 2, 0), "the first leaf must be shared by revisions 1 and 2");
    }
    final long firstNewLeaf = 2L * Constants.NDP_NODE_COUNT;
    assertTrue(inspect(resource, 3, JsonNodeReadOnlyTrx::getMaxNodeKey) < firstNewLeaf,
        "revision 3 must end before the third leaf");
    assertTrue(inspect(resource, 4, JsonNodeReadOnlyTrx::getMaxNodeKey) >= firstNewLeaf + Constants.NDP_NODE_COUNT,
        "the appended elements must fill the third and fourth leaves");
    for (final long page : new long[] {2, 3}) {
      assertNull(inspect(resource, 3, reader -> leaf(reader, page)), "revision 3 lacks leaf " + page);
      assertNotNull(inspect(resource, 4, reader -> leaf(reader, page)), "revision 4 holds leaf " + page);
      assertNull(inspect(resource, 5, reader -> leaf(reader, page)), "the revert must drop leaf " + page);
    }

    // REST-302: one update per value commit, the appended elements inserted and then deleted by the
    // revert, and the revert's net effect over a span is that of r3.
    final JsonObject[] expected = {counts(0, 1, 0, 0), counts(0, 1, 0, 0), counts(APPENDED, 0, 0, 0),
        counts(0, 0, APPENDED, 0), counts(0, 2, 0, 0), counts(0, 2, 0, 0), counts(0, 0, 0, 0)};
    for (int index = 0; index < PAIRS.length; index++) {
      final int oldRevision = PAIRS[index][0];
      final int newRevision = PAIRS[index][1];
      final String pair = oldRevision + ".." + newRevision;
      final CoreDiffRead.Response computed =
          read(resource, oldRevision, newRevision, new CoreDiffRead.Request()).result();
      // The full comparison: a read scoped to the root value declines page evidence (REST-308).
      final CoreDiffRead.Response oracle =
          read(resource, oldRevision, newRevision, new CoreDiffRead.Request().scope(keys[0], false)).result();
      assertEquals(oracle.body(), computed.body(), "computed and full comparison differ for revisions " + pair);
      final int total = total(expected[index]);
      assertFields(diff(computed.json()), "totalChanges", total, "totalChangeCounts", expected[index]);
      if (total > 0) {
        assertTrue(oracle.work().reads() > ELEMENTS,
            "positive control: the full comparison of " + pair + " must visit the wide array");
      }
      if (everyStepHasAFile(resource, oldRevision, newRevision)) {
        final String composed = read(resource, oldRevision, newRevision,
            new CoreDiffRead.Request().steps(steps(resource, oldRevision, newRevision))).result().body();
        assertEquals(computed.body(), composed, "computed and composed steps differ for revisions " + pair);
      }
    }
  }

  /**
   * r1 {@code {"n":[0..1099]}}; r2 and r3 each set {@code n[1060]}, on the second leaf, to a
   * different decimal of 2,600 digits, a record over {@link Constants#MAX_RECORD_SIZE} bytes without
   * an inline slot image. Its updates must be found from the page evidence as from the full
   * comparison.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-308"})
  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void updatesOfARecordWithoutAnInlineImageAgreeWithTheFullComparison(final HashType hash) throws Exception {
    final String resource = hash.name().toLowerCase(Locale.ROOT);
    final long[] keys = new long[2];
    history(resource, hash, true, "{\"n\":" + numbers(ELEMENTS) + "}", writer -> {
      keys[0] = at(writer);
      keys[1] = at(writer, 0, LATER);
      writer.setNumberValue(decimal(DIGITS, 1));
      writer.commit();
      at(writer, 0, LATER);
      writer.setNumberValue(decimal(DIGITS, 2));
      writer.commit();
    });
    // Fixture preconditions: one trie height, and no inline image at either end of the update.
    assertOneHeight(resource, 3);
    assertTrue(keys[1] >= Constants.NDP_NODE_COUNT, "the large element must lie on a leaf other than the first");
    for (int revision = 2; revision <= 3; revision++) {
      final boolean inline = inspect(resource, revision, reader -> hasInlineImage(reader, keys[1]));
      assertFalse(inline, "the large decimal of revision " + revision + " must lack an inline slot image");
    }

    for (final int[] pair : new int[][] {{1, 2}, {2, 3}, {1, 3}}) {
      final String name = pair[0] + ".." + pair[1];
      final CoreDiffRead.Response computed = respond(resource, pair[0], pair[1], new CoreDiffRead.Request());
      final CoreDiffRead.Response oracle =
          respond(resource, pair[0], pair[1], new CoreDiffRead.Request().scope(keys[0], false));
      assertEquals(oracle.body(), computed.body(), "computed and full comparison differ for revisions " + name);
      assertFields(diff(computed.json()), "totalChanges", 1, "totalChangeCounts", counts(0, 1, 0, 0));
      assertTrue(oracle.work().reads() > ELEMENTS,
          "positive control: the full comparison of " + name + " must visit the wide array");
      if (everyStepHasAFile(resource, pair[0], pair[1])) {
        final CoreDiffRead.Request recorded = new CoreDiffRead.Request().steps(steps(resource, pair[0], pair[1]));
        final String composed = respond(resource, pair[0], pair[1], recorded).body();
        assertEquals(computed.body(), composed, "computed and composed steps differ for revisions " + name);
      }
    }
  }

  /**
   * Array elements whose values lie around the largest inline record. They are stored in a slot of
   * their kind, in a slot that names no kind, as a removed record is, or outside the page with their
   * DeweyID alone in the slot. Each is updated and none may be taken for a removed one.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-308"})
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void updatesOfRecordsAroundTheInlineLimitAreFound(final boolean deweyIds) throws Exception {
    final int shortest = Constants.MAX_RECORD_SIZE - 80;
    final int count = 120;
    final StringBuilder json = new StringBuilder("[");
    for (int index = 0; index < count; index++) {
      json.append(index == 0
          ? "\""
          : ",\"").append(text(shortest + index, 1)).append('"');
    }
    final Consumer<JsonNodeTrx> updates = writer -> {
      at(writer, 0);
      int index = 0;
      do {
        writer.setStringValue(text(shortest + index++, 2));
      } while (writer.moveToRightSibling());
      writer.commit();
    };
    final String resource = "limit";
    if (deweyIds) {
      historyWithDeweyIds(resource, HashType.ROLLING, json.append(']').toString(), updates);
    } else {
      history(resource, HashType.ROLLING, true, json.append(']').toString(), updates);
    }
    final CoreDiffRead.Response computed = respond(resource, 1, 2, new CoreDiffRead.Request());
    assertFields(diff(computed.json()), "totalChangeCounts", counts(0, count, 0, 0));
    final CoreDiffRead.Request recorded = new CoreDiffRead.Request().steps(steps(resource, 1, 2));
    assertEquals(computed.body(), respond(resource, 1, 2, recorded).body(), "computed and recorded differ");
  }

  /** Letters no other seed has at the same place, in an order that does not compress. */
  private static String text(final int length, final int seed) {
    final Random random = new Random(length);
    final StringBuilder text = new StringBuilder(length);
    for (int index = 0; index < length; index++) {
      text.append((char) ('a' + (random.nextInt(26) + seed) % 26));
    }
    return text.toString();
  }

  /**
   * One read without the fixture's reconciliation of observed positionings with the engine's document
   * visits: the engine counts a positioning on a record without an inline image twice, the cursor
   * move and the record lookup it delegates to, so that one-to-one reconciliation does not hold here.
   */
  private CoreDiffRead.Response respond(final String resource, final int oldRevision, final int newRevision,
      final CoreDiffRead.Request request) {
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession(resource);
        var oldReader = session.beginNodeReadOnlyTrx(oldRevision);
        var newReader = session.beginNodeReadOnlyTrx(newRevision)) {
      return CoreDiffRead.serialize(oldReader, newReader, "db", resource, request);
    }
  }

  private static int total(final JsonObject counts) {
    return counts.get("inserted").getAsInt() + counts.get("updated").getAsInt() + counts.get("deleted").getAsInt()
        + counts.get("replaced").getAsInt();
  }

  /**
   * r1 holds fewer records than one leaf; r2 updates one, renames another and appends enough for a
   * taller trie; r3 updates a record of each leaf; r4 reverts to r1, back to the smaller trie. Pairs
   * of different heights answer as the full comparison does, in both directions of the change.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-308", "REST-309"})
  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void comparisonsAcrossAGrowthOfTheTrieAgreeWithTheFullComparisonAndTheComposedSteps(final HashType hash)
      throws Exception {
    final String resource = "growth-" + hash.name().toLowerCase(Locale.ROOT);
    final int initial = Constants.NDP_NODE_COUNT - 100;
    final long[] keys = new long[3];
    history(resource, hash, true, "{\"m\":true,\"n\":" + numbers(initial) + "}", writer -> {
      keys[0] = at(writer);
      keys[1] = at(writer, 1, 700);
      writer.setNumberValue(-1);
      at(writer, 0);
      writer.setObjectKeyName("renamed");
      at(writer, 1, initial - 1);
      for (int value = 0; value < 300; value++) {
        writer.insertNumberValueAsRightSibling(value);
      }
      keys[2] = writer.getNodeKey();
      writer.commit();
      at(writer, 1, 3);
      writer.setNumberValue(-3);
      assertTrue(writer.moveTo(keys[2]));
      writer.setNumberValue(-4);
      writer.commit();
      writer.revertTo(1);
      writer.commit();
    });
    final int low = inspect(resource, 1, CoreDiffReadPageEvidenceTest::height);
    assertTrue(low < inspect(resource, 2, CoreDiffReadPageEvidenceTest::height), "revision 2 must need a taller trie");
    assertEquals(low, (int) inspect(resource, 4, CoreDiffReadPageEvidenceTest::height),
        "revision 4 must need it no more");

    final int[][] pairs = {{1, 2}, {1, 3}, {2, 4}, {3, 4}, {1, 4}};
    final JsonObject[] expected =
        {counts(300, 2, 0, 0), counts(300, 3, 0, 0), counts(0, 2, 300, 0), counts(0, 3, 300, 0), counts(0, 0, 0, 0)};
    for (int index = 0; index < pairs.length; index++) {
      final int[] pair = pairs[index];
      final String name = pair[0] + ".." + pair[1];
      final CoreDiffRead.Response computed = respond(resource, pair[0], pair[1], new CoreDiffRead.Request());
      final CoreDiffRead.Response oracle =
          respond(resource, pair[0], pair[1], new CoreDiffRead.Request().scope(keys[0], false));
      assertEquals(oracle.body(), computed.body(), "computed and full comparison differ for revisions " + name);
      assertFields(diff(computed.json()), "totalChangeCounts", expected[index]);
      if (everyStepHasAFile(resource, pair[0], pair[1])) {
        final CoreDiffRead.Request recorded = new CoreDiffRead.Request().steps(steps(resource, pair[0], pair[1]));
        assertEquals(computed.body(), respond(resource, pair[0], pair[1], recorded).body(),
            "computed and composed steps differ for revisions " + name);
      }
    }
  }

  /**
   * A document of more than 1,024 leaves needs a third trie level, and its leaves behind the first
   * 1,024 lie below another child of the root. A change there is found, in the growth and after it.
   */
  @PlannedCoreDiffRead({"REST-302", "REST-308", "REST-309"})
  @Test
  void changesBehindTheFirstMillionRecordsAreFound() throws Exception {
    final String resource = "million";
    final int leaves = Constants.INP_REFERENCE_COUNT;
    final int initial = leaves * Constants.NDP_NODE_COUNT - 100;
    final long[] last = new long[1];
    history(resource, HashType.NONE, true, "{\"n\":" + numbers(initial) + "}", writer -> {
      assertTrue(writer.moveToDocumentRoot());
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToLastChild());
      for (int value = 0; value < 300; value++) {
        writer.insertNumberValueAsRightSibling(value);
      }
      last[0] = writer.getNodeKey();
      writer.commit();
      writer.setNumberValue(-1);
      writer.commit();
    });
    assertTrue(last[0] >> Constants.NDP_NODE_COUNT_EXPONENT >= leaves, "the last record must lie behind those leaves");
    assertTrue(inspect(resource, 1, CoreDiffReadPageEvidenceTest::height) < inspect(resource, 2,
        CoreDiffReadPageEvidenceTest::height), "revision 2 must need a taller trie");
    final int[][] pairs = {{1, 2}, {2, 3}, {1, 3}};
    final JsonObject[] expected = {counts(300, 0, 0, 0), counts(0, 1, 0, 0), counts(300, 0, 0, 0)};
    for (int index = 0; index < pairs.length; index++) {
      final int[] pair = pairs[index];
      final CoreDiffRead.Response computed = respond(resource, pair[0], pair[1], new CoreDiffRead.Request());
      assertFields(diff(computed.json()), "totalChangeCounts", expected[index]);
      final CoreDiffRead.Request recorded = new CoreDiffRead.Request().steps(steps(resource, pair[0], pair[1]));
      assertEquals(respond(resource, pair[0], pair[1], recorded).body(), computed.body(),
          "computed and composed steps differ for revisions " + pair[0] + ".." + pair[1]);
    }
  }

  private void assertOneHeight(final String resource, final int revisions) {
    final int height = inspect(resource, 1, CoreDiffReadPageEvidenceTest::height);
    assertTrue(height >= 1, "the document must span several leaves");
    for (int revision = 2; revision <= revisions; revision++) {
      assertEquals(height, (int) inspect(resource, revision, CoreDiffReadPageEvidenceTest::height),
          "page evidence compares tries of one height; revision " + revision + " changed it");
    }
  }

  private boolean everyStepHasAFile(final String resource, final int oldRevision, final int newRevision) {
    for (int revision = oldRevision; revision < newRevision; revision++) {
      if (!Files.exists(operations(resource).resolve("diffFromRev" + revision + "toRev" + (revision + 1) + ".json"))) {
        return false;
      }
    }
    return true;
  }

  private <T> T inspect(final String resource, final int revision, final Function<JsonNodeReadOnlyTrx, T> query) {
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession(resource);
        var reader = session.beginNodeReadOnlyTrx(revision)) {
      return query.apply(reader);
    }
  }

  private boolean sameLeaf(final String resource, final int oldRevision, final int newRevision, final long page) {
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession(resource);
        var before = session.beginNodeReadOnlyTrx(oldRevision);
        var after = session.beginNodeReadOnlyTrx(newRevision)) {
      final PageReference left = leaf(before, page);
      final PageReference right = leaf(after, page);
      return left != null && right != null && left.getKey() >= 0 && left.getKey() == right.getKey()
          && left.getPageFragments().equals(right.getPageFragments());
    }
  }

  private static int height(final JsonNodeReadOnlyTrx reader) {
    return reader.getStorageEngineReader().getActualRevisionRootPage().getCurrentMaxLevelOfDocumentIndexIndirectPages();
  }

  private static PageReference leaf(final JsonNodeReadOnlyTrx reader, final long page) {
    return reader.getStorageEngineReader().getLeafPageReference(page, 0, IndexType.DOCUMENT);
  }

  /** Whether a stored record has an inline image in its leaf, rather than an overflow reference. */
  private static boolean hasInlineImage(final JsonNodeReadOnlyTrx reader, final long key) {
    final StorageEngineReader storage = reader.getStorageEngineReader();
    final IndexLogKey page =
        new IndexLogKey(IndexType.DOCUMENT, storage.pageKey(key, IndexType.DOCUMENT), 0, reader.getRevisionNumber());
    try (var guard = storage.preserveRecordPageGuard()) {
      final KeyValueLeafPage leaf = (KeyValueLeafPage) storage.getRecordPage(page).page();
      final int slot = (int) (key & (Constants.NDP_NODE_COUNT - 1));
      assertTrue((leaf.logicalSlotBitmapWord(slot / Long.SIZE) & (1L << (slot % Long.SIZE))) != 0,
          "record " + key + " must be stored on its leaf");
      return leaf.isSlotSet(slot);
    }
  }

  private static String numbers(final int count) {
    final StringBuilder json = new StringBuilder(count * 5).append('[');
    for (int value = 0; value < count; value++) {
      if (value != 0) {
        json.append(',');
      }
      json.append(value);
    }
    return json.append(']').toString();
  }

  /** A decimal with {@code digits} integral digits that differ by seed, and a fractional half. */
  private static BigDecimal decimal(final int digits, final int seed) {
    final StringBuilder text = new StringBuilder(digits + 2).append((char) ('0' + seed));
    for (int index = 1; index < digits; index++) {
      text.append((char) ('0' + (index * 7 + seed) % 10));
    }
    return new BigDecimal(text.append(".5").toString());
  }
}
