package io.sirix.diff;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.JsonTestHelper;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * The ordinals the sidecar writes. How much traversal producing them costs is budgeted separately,
 * by {@code io.sirix.budget.JsonDiffArrayPositionWorkBudgetTest}.
 */
final class JsonDiffSerializerArrayPositionTest {

  @BeforeEach
  void setUp() {
    JsonTestHelper.deleteEverything();
  }

  @AfterEach
  void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  @Test
  void pathSummaryReadersAreReusedOnlyWithinTheirRevisionAndSerialization() {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE).storeDiffs(false).build();
    try (
        final var database = JsonTestHelper.getDatabaseWithResourceConfig(JsonTestHelper.PATHS.PATH1.getFile(), config);
        final JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[10,20,30]"), JsonNodeTrx.Commit.NO);
      writer.commit();
      assertTrue(writer.moveToDocumentRoot() && writer.moveToFirstChild() && writer.moveToFirstChild());
      final long firstKey = writer.getNodeKey();
      writer.setNumberValue(11);
      assertTrue(writer.moveToRightSibling());
      final long secondKey = writer.getNodeKey();
      writer.setNumberValue(21);
      assertTrue(writer.moveToRightSibling());
      final long deletedKey = writer.getNodeKey();
      writer.remove();
      writer.commit();

      final JsonResourceSession observed = spy(session);
      final JsonDiffSerializer serializer = new JsonDiffSerializer(database.getName(), observed, 1, 2,
          List.of(deleted(deletedKey), updated(firstKey), updated(secondKey)));
      final String serialized = serializer.serializeSidecar();
      final JsonObject document = JsonParser.parseString(serialized).getAsJsonObject();
      final var operations = document.getAsJsonArray("diffs");
      assertEquals("/[2]", operations.get(0).getAsJsonObject().getAsJsonObject("delete").get("path").getAsString());
      assertEquals("/[0]", operations.get(1).getAsJsonObject().getAsJsonObject("update").get("path").getAsString());
      assertEquals(11, operations.get(1).getAsJsonObject().getAsJsonObject("update").get("value").getAsInt());
      assertEquals("/[1]", operations.get(2).getAsJsonObject().getAsJsonObject("update").get("path").getAsString());
      assertEquals(21, operations.get(2).getAsJsonObject().getAsJsonObject("update").get("value").getAsInt());
      verify(observed, times(1)).openPathSummary(1);
      verify(observed, times(1)).openPathSummary(2);

      assertEquals(serialized, serializer.serializeSidecar(), "a later serialization owns fresh readers");
      verify(observed, times(2)).openPathSummary(1);
      verify(observed, times(2)).openPathSummary(2);
    }
  }

  @Test
  void nestedArraySidecarRemainsByteForByteCompatible() {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE).storeDiffs(false).build();
    try (
        final var database = JsonTestHelper.getDatabaseWithResourceConfig(JsonTestHelper.PATHS.PATH1.getFile(), config);
        final JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0,[10,11],{\"items\":[20,21]}]"),
          JsonNodeTrx.Commit.NO);
      wtx.commit();

      assertTrue(wtx.moveToDocumentRoot());
      assertTrue(wtx.moveToFirstChild());
      assertTrue(wtx.moveToFirstChild());
      final long outerNumberKey = wtx.getNodeKey();

      assertTrue(wtx.moveToRightSibling());
      assertTrue(wtx.moveToFirstChild());
      assertTrue(wtx.moveToRightSibling());
      final long nestedNumberKey = wtx.getNodeKey();

      assertTrue(wtx.moveToParent());
      assertTrue(wtx.moveToRightSibling());
      assertTrue(wtx.moveToFirstChild());
      assertTrue(wtx.moveToFirstChild());
      assertTrue(wtx.moveToRightSibling());
      final long namedArrayNumberKey = wtx.getNodeKey();

      final List<DiffTuple> diffs =
          List.of(inserted(outerNumberKey), inserted(nestedNumberKey), inserted(namedArrayNumberKey));
      final String actual = new JsonDiffSerializer(database.getName(), session, 1, 1, diffs).serializeSidecar();

      final String expected = "{\"database\":\"json-path1\",\"resource\":\"shredded\",\"old-revision\":1,"
          + "\"new-revision\":1,\"diffs\":[{\"insert\":{\"nodeKey\":2,\"insertPositionNodeKey\":1,"
          + "\"insertPosition\":\"asFirstChild\",\"path\":\"/[0]\",\"type\":\"number\",\"data\":0}},"
          + "{\"insert\":{\"nodeKey\":5,\"insertPositionNodeKey\":4,\"insertPosition\":\"asRightSibling\","
          + "\"path\":\"/[1]/[1]\",\"type\":\"number\",\"data\":11}},{\"insert\":{\"nodeKey\":9,"
          + "\"insertPositionNodeKey\":8,\"insertPosition\":\"asRightSibling\","
          + "\"path\":\"/[2]/items/[1]\",\"type\":\"number\",\"data\":21}}],"
          // FMT-218: the writer stamps the incarnation id between the operations and the integrity
          // metadata. It is a fresh random draw per resource, so it is read from the live resource
          // rather than frozen here; its position is part of what this byte-for-byte check pins.
          + "\"incarnation-id\":\""
          + ResourceConfiguration.formatIncarnationId(session.getResourceConfig().getIncarnationId())
          + "\",\"sirix-diff-format\":1," + "\"operation-count\":3,\"operations-sha256\":"
          + "\"67c86d9b0a761e2183a7318f10e871a68bc0c6e771b0e7ed623e02082c001e78\"}";
      assertEquals(expected, actual);

      final List<DiffTuple> reordered =
          List.of(inserted(namedArrayNumberKey), inserted(outerNumberKey), inserted(nestedNumberKey));
      final JsonObject document = JsonParser.parseString(
          new JsonDiffSerializer(database.getName(), session, 1, 1, reordered).serializeSidecar()).getAsJsonObject();
      assertEquals("/[2]/items/[1]", pathOf(document, 0));
      assertEquals("/[0]", pathOf(document, 1));
      assertEquals("/[1]/[1]", pathOf(document, 2));
    }
  }

  /**
   * VER-301: a resource written before records were kept can lack an element that its right sibling
   * still names. A commit goes through, and counts only the positions it can count.
   */
  @Test
  @Verifies("VER-301")
  void aMissingElementLeavesThePositionsBehindItOpen() throws IOException {
    final ResourceConfiguration config = ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE).build();
    try (
        final var database = JsonTestHelper.getDatabaseWithResourceConfig(JsonTestHelper.PATHS.PATH1.getFile(), config);
        final JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0,[10,11,12],2,[30,31]]"));
      assertTrue(writer.moveToDocumentRoot() && writer.moveToFirstChild() && writer.moveToFirstChild());
      final long outer = writer.getNodeKey();
      assertTrue(writer.moveToRightSibling() && writer.moveToFirstChild());
      final long inner = writer.getNodeKey();
      assertTrue(writer.moveToParent() && writer.moveToRightSibling());
      final long missing = writer.getNodeKey();
      assertTrue(writer.moveToRightSibling() && writer.moveToFirstChild() && writer.moveToRightSibling());
      final long behindTheMissing = writer.getNodeKey();
      writer.getStorageEngineWriter().removeRecord(missing, IndexType.DOCUMENT, -1);
      writer.commit();
      assertFalse(writer.moveTo(missing), "the element is missing");

      assertTrue(writer.moveTo(outer));
      writer.setNumberValue(1);
      assertTrue(writer.moveTo(inner) && writer.moveToRightSibling());
      writer.setNumberValue(110);
      assertTrue(writer.moveTo(behindTheMissing));
      writer.setNumberValue(310);
      assertTrue(writer.moveToLeftSibling());
      writer.setNumberValue(300);
      writer.commit();
      assertEquals(3, session.getMostRecentRevisionNumber());

      final JsonObject log = JsonParser.parseString(
          Files.readString(config.getResource().resolve("update-operations").resolve("diffFromRev2toRev3.json")))
                                       .getAsJsonObject();
      final Map<Long, String> paths = new HashMap<>();
      for (final var operation : log.getAsJsonArray("diffs")) {
        final JsonObject update = operation.getAsJsonObject().getAsJsonObject("update");
        paths.put(update.get("nodeKey").getAsLong(), update.get("path").getAsString());
      }
      assertEquals(
          Map.of(outer, "/[0]", inner + 1, "/[1]/[1]", behindTheMissing, "/[]/[1]", behindTheMissing - 1, "/[]/[0]"),
          paths);

      assertTrue(writer.moveTo(outer));
      writer.setNumberValue(2);
      writer.commit();
      assertEquals(4, session.getMostRecentRevisionNumber(), "the transaction goes on");
    }
  }

  /**
   * VER-301: the record a resource lost can also be the element an inner array sits in. That array
   * and its elements stay readable, so a walk that ignores the failed move up still finds a sibling
   * index - the one of the level it never left. The position of the lost level stays open instead.
   */
  @Test
  @Verifies("VER-301")
  void aMissingElementBetweenTwoArraysLeavesThePositionsAboveItOpen() {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE).storeDiffs(false).build();
    try (
        final var database = JsonTestHelper.getDatabaseWithResourceConfig(JsonTestHelper.PATHS.PATH1.getFile(), config);
        final JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0,[10,11],{\"items\":[20,21]},3]"),
          JsonNodeTrx.Commit.NO);
      writer.commit();

      assertTrue(writer.moveToDocumentRoot() && writer.moveToFirstChild() && writer.moveToFirstChild());
      assertTrue(writer.moveToRightSibling());
      assertTrue(writer.moveToRightSibling());
      final long betweenTheArrays = writer.getNodeKey();
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToRightSibling());
      final long nestedNumber = writer.getNodeKey();

      final List<DiffTuple> diffs = List.of(inserted(nestedNumber));
      assertEquals("/[2]/items/[1]", pathOf(
          JsonParser.parseString(new JsonDiffSerializer(database.getName(), session, 1, 1, diffs).serializeSidecar())
                    .getAsJsonObject(),
          0), "while the resource is whole, the outer element is the third one");

      writer.getStorageEngineWriter().removeRecord(betweenTheArrays, IndexType.DOCUMENT, -1);
      writer.commit();
      assertFalse(writer.moveTo(betweenTheArrays), "the element between the two arrays is missing");
      assertTrue(writer.moveTo(nestedNumber), "the elements of the inner array stay readable");

      final JsonObject document =
          JsonParser.parseString(new JsonDiffSerializer(database.getName(), session, 2, 2, diffs).serializeSidecar())
                    .getAsJsonObject();
      assertEquals("/[]/items/[1]", pathOf(document, 0),
          "the outer position is open; 0 would be the index of the inner array within its own object");
    }
  }

  /**
   * VER-301: every array level above the missing element stays open, not only the nearest one, and
   * the index counted below it stays on its own level.
   */
  @Test
  @Verifies("VER-301")
  void everyArrayLevelAboveAMissingElementStaysOpen() {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE).storeDiffs(false).build();
    try (
        final var database = JsonTestHelper.getDatabaseWithResourceConfig(JsonTestHelper.PATHS.PATH1.getFile(), config);
        final JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[0,[10,[20,21]]]"), JsonNodeTrx.Commit.NO);
      writer.commit();

      assertTrue(writer.moveToDocumentRoot() && writer.moveToFirstChild() && writer.moveToFirstChild());
      assertTrue(writer.moveToRightSibling());
      final long middleArray = writer.getNodeKey();
      assertTrue(writer.moveToFirstChild() && writer.moveToRightSibling() && writer.moveToFirstChild());
      assertTrue(writer.moveToRightSibling());
      final long innerNumber = writer.getNodeKey();
      final List<DiffTuple> diffs = List.of(inserted(innerNumber));

      final JsonObject whole =
          JsonParser.parseString(new JsonDiffSerializer(database.getName(), session, 1, 1, diffs).serializeSidecar())
                    .getAsJsonObject();
      assertEquals("/[1]/[1]/[1]", pathOf(whole, 0));

      writer.getStorageEngineWriter().removeRecord(middleArray, IndexType.DOCUMENT, -1);
      writer.commit();
      assertFalse(writer.moveTo(middleArray), "the middle array is missing");

      final JsonObject damaged =
          JsonParser.parseString(new JsonDiffSerializer(database.getName(), session, 2, 2, diffs).serializeSidecar())
                    .getAsJsonObject();
      assertEquals("/[]/[]/[1]", pathOf(damaged, 0));
    }
  }

  @Test
  void positionsAreIsolatedBetweenRevisions() {
    final ResourceConfiguration config =
        ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE).storeDiffs(false).build();
    try (
        final var database = JsonTestHelper.getDatabaseWithResourceConfig(JsonTestHelper.PATHS.PATH1.getFile(), config);
        final JsonResourceSession session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final JsonNodeTrx wtx = session.beginNodeTrx()) {
      wtx.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[10,20,30]"), JsonNodeTrx.Commit.NO);
      wtx.commit();

      assertTrue(wtx.moveToDocumentRoot());
      assertTrue(wtx.moveToFirstChild());
      final long arrayKey = wtx.getNodeKey();
      assertTrue(wtx.moveToFirstChild());
      assertTrue(wtx.moveToRightSibling());
      assertTrue(wtx.moveToRightSibling());
      final long shiftedNodeKey = wtx.getNodeKey();

      assertTrue(wtx.moveTo(arrayKey));
      wtx.insertNumberValueAsFirstChild(5);
      final long insertedNodeKey = wtx.getNodeKey();
      assertTrue(wtx.moveTo(shiftedNodeKey));
      wtx.setNumberValue(31);
      wtx.commit();

      final List<DiffTuple> diffs =
          List.of(deleted(shiftedNodeKey), inserted(insertedNodeKey), updated(shiftedNodeKey));
      final String serialized = new JsonDiffSerializer(database.getName(), session, 1, 2, diffs).serializeSidecar();
      final var hints = new Long2IntOpenHashMap();
      hints.put(shiftedNodeKey, 3);
      hints.put(insertedNodeKey, 0);
      assertEquals(serialized, new JsonDiffSerializer(database.getName(), session, 1, 2, diffs).serializeSidecar(hints),
          "new-revision hints must never supply the old revision's deletion position");
      final JsonObject document = JsonParser.parseString(serialized).getAsJsonObject();

      assertEquals("/[2]",
          document.getAsJsonArray("diffs")
                  .get(0)
                  .getAsJsonObject()
                  .getAsJsonObject("delete")
                  .get("path")
                  .getAsString());
      assertEquals("/[0]",
          document.getAsJsonArray("diffs")
                  .get(1)
                  .getAsJsonObject()
                  .getAsJsonObject("insert")
                  .get("path")
                  .getAsString());
      assertEquals("/[3]",
          document.getAsJsonArray("diffs")
                  .get(2)
                  .getAsJsonObject()
                  .getAsJsonObject("update")
                  .get("path")
                  .getAsString());
    }
  }

  private static String pathOf(final JsonObject document, final int diffIndex) {
    return document.getAsJsonArray("diffs")
                   .get(diffIndex)
                   .getAsJsonObject()
                   .getAsJsonObject("insert")
                   .get("path")
                   .getAsString();
  }

  private static DiffTuple inserted(final long nodeKey) {
    return new DiffTuple(DiffFactory.DiffType.INSERTED, nodeKey, 0, null);
  }

  private static DiffTuple deleted(final long nodeKey) {
    return new DiffTuple(DiffFactory.DiffType.DELETED, 0, nodeKey, null);
  }

  private static DiffTuple updated(final long nodeKey) {
    return new DiffTuple(DiffFactory.DiffType.UPDATED, nodeKey, nodeKey, null);
  }
}
