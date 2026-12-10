/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */

package io.sirix.service.json.serialize;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.api.Database;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.NodeTrx;
import io.sirix.api.ResourceSession;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.counts.CountModel;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.StringWriter;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-215 at the three JSON serializers a resource read goes through: with metadata, every
 * container carries {@code descendantCount} exactly when its resource stores counts, whatever the
 * hash kind, and a leaf never carries one.
 *
 * <p>
 * The document holds each of the four container kinds, a plain object and a plain array besides the
 * two named ones, an empty container, and leaves of four kinds. The output is parsed, every
 * {@code metadata} object is collected with its node key, and each count is compared with
 * {@link io.sirix.counts.CountOracle}, which walks child and sibling links and reads no stored
 * count. A record page also describes the node it was started at, which may be a leaf, so a page is
 * started at every node of the document in turn, and a page started after a top-level node
 * describes the document root in its parent wrapper.
 */
final class JsonSerializerDescendantCountTest {

  private static final String DOCUMENT = "{\"p\":{\"q\":[1,[2],{}],\"k\":true},\"t\":{\"u\":[],\"v\":\"w\"}}";

  private static final Set<String> CONTAINERS = Set.of("OBJECT", "ARRAY", "OBJECT_NAMED_OBJECT", "OBJECT_NAMED_ARRAY");

  /**
   * The records of {@link #DOCUMENT} below the document root, counted by hand from the document: the
   * outer object; its six members p, q, k, t, u and v, each one record carrying its name and its
   * value; the three elements of q, the number 1, the array [2] and the empty object; and the number
   * 2 inside [2]. Eleven.
   */
  private static final long RECORDS_BELOW_THE_DOCUMENT_ROOT = 11L;

  @TempDir
  Path temporary;

  @ParameterizedTest(name = "{0} {1}")
  @CsvSource({"FULL,NO_COUNTS", "FULL,COUNTS_NONE", "FULL,COUNTS_ROLLING", "LIMITED,NO_COUNTS", "LIMITED,COUNTS_NONE",
      "LIMITED,COUNTS_ROLLING", "RECORDS,NO_COUNTS", "RECORDS,COUNTS_NONE", "RECORDS,COUNTS_ROLLING"})
  @DisplayName("REST-215: a container's metadata carries descendantCount exactly when the resource stores counts; a leaf's never")
  void containersCarryTheCountExactlyWithCounts(final String serializer, final CountModel.Settings settings)
      throws Exception {
    final Path database = CountModel.JSON.create(temporary, settings);
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountModel.JSON.importAsFirstChild(writer, DOCUMENT);
        writer.commit();
      }
      final Long2LongOpenHashMap expected;
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        expected = CountModel.JSON.expectedCounts(reader);
      }

      final StringWriter out = new StringWriter();
      final JsonResourceSession json = (JsonResourceSession) session;
      switch (serializer) {
        case "FULL" -> new JsonSerializer.Builder(json, out).withMetaData(true).build().call();
        case "LIMITED" -> new JsonLimitedSerializer.Builder(json, out).withMetaData(true).maxLevel(9).build().call();
        default -> new JsonRecordSerializer.Builder(json, 9, out).withMetaData(true).maxLevel(9).build().call();
      }

      final Set<String> containerKinds = new HashSet<>();
      final int[] leaves = new int[1];
      visit(JsonParser.parseString(out.toString()), metadata -> {
        final String type = metadata.get("type").getAsString();
        final String where = serializer + " " + settings + ": " + type + " " + metadata;
        if (CONTAINERS.contains(type)) {
          containerKinds.add(type);
          assertEquals(settings.counts, metadata.has("descendantCount"), where);
          if (settings.counts) {
            assertEquals(expected.get(metadata.get("nodeKey").getAsLong()), metadata.get("descendantCount").getAsLong(),
                where);
          }
        } else {
          leaves[0]++;
          assertFalse(metadata.has("descendantCount"), where);
        }
      });
      assertEquals(CONTAINERS, containerKinds, serializer + ": every container kind was serialized: " + out);
      assertTrue(leaves[0] >= 4, serializer + ": the leaves were serialized: " + out);
    }
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"NO_COUNTS", "COUNTS_NONE", "COUNTS_ROLLING"})
  @DisplayName("REST-215: a record page started at any node carries descendantCount on that node exactly when it is a container of a resource with counts")
  void aRecordPageCarriesTheCountOfItsStartNode(final CountModel.Settings settings) throws Exception {
    final Path database = CountModel.JSON.create(temporary, settings);
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountModel.JSON.importAsFirstChild(writer, DOCUMENT);
        writer.commit();
      }
      final Long2LongOpenHashMap expected;
      final long records;
      try (final NodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
        expected = CountModel.JSON.expectedCounts(reader);
        records = CountModel.JSON.recordsInRevision(reader);
      }

      final Set<String> containerKinds = new HashSet<>();
      int leaves = 0;
      for (long nodeKey = 1; nodeKey <= records; nodeKey++) {
        final StringWriter out = new StringWriter();
        new JsonRecordSerializer.Builder((JsonResourceSession) session, 9, out).rootNodeKey(nodeKey)
                                                                               .withMetaData(true)
                                                                               .build()
                                                                               .call();
        final JsonObject metadata =
            JsonParser.parseString(out.toString()).getAsJsonObject().getAsJsonObject("metadata");
        final String type = metadata.get("type").getAsString();
        final String where = settings + ": node " + nodeKey + " " + out;
        assertEquals(nodeKey, metadata.get("nodeKey").getAsLong(), where);
        if (CONTAINERS.contains(type)) {
          containerKinds.add(type);
          assertEquals(settings.counts, metadata.has("descendantCount"), where);
          if (settings.counts) {
            assertEquals(expected.get(nodeKey), metadata.get("descendantCount").getAsLong(), where);
          }
        } else {
          leaves++;
          assertFalse(metadata.has("descendantCount"), where);
        }
      }
      assertEquals(CONTAINERS, containerKinds, "a page was started at every container kind");
      assertEquals(4, leaves, "a page was started at every leaf");
    }
  }

  @ParameterizedTest(name = "{0}")
  @CsvSource({"NO_COUNTS", "COUNTS_NONE", "COUNTS_ROLLING"})
  @DisplayName("REST-215: a record page's parent wrapper carries the document root's descendantCount exactly when the resource stores counts")
  void theParentWrapperCarriesTheDocumentRootCount(final CountModel.Settings settings) throws Exception {
    final Path database = CountModel.JSON.create(temporary, settings);
    try (final Database<?> db = CountModel.JSON.open(database);
        final ResourceSession<?, ?> session = CountModel.JSON.session(db)) {
      try (final NodeTrx writer = session.beginNodeTrx()) {
        CountModel.JSON.importAsFirstChild(writer, DOCUMENT);
        writer.commit();
      }

      final long topLevelNodeKey;
      try (final JsonNodeReadOnlyTrx reader = ((JsonResourceSession) session).beginNodeReadOnlyTrx()) {
        assertTrue(reader.moveToDocumentRoot());
        assertTrue(reader.moveToFirstChild(), "the document has a top-level node to page after");
        topLevelNodeKey = reader.getNodeKey();
      }

      final StringWriter out = new StringWriter();
      new JsonRecordSerializer.Builder((JsonResourceSession) session, 9, out).startNodeKey(topLevelNodeKey)
                                                                             .withMetaData(true)
                                                                             .build()
                                                                             .call();

      final JsonObject metadata = JsonParser.parseString(out.toString()).getAsJsonObject().getAsJsonObject("metadata");
      final String where = settings + ": " + out;
      assertEquals("JSON_DOCUMENT", metadata.get("type").getAsString(), where);
      assertEquals(settings.counts, metadata.has("descendantCount"), where);
      if (settings.counts) {
        assertEquals(RECORDS_BELOW_THE_DOCUMENT_ROOT, metadata.get("descendantCount").getAsLong(), where);
      }
    }
  }

  private interface MetadataCheck {
    void check(JsonObject metadata);
  }

  /** Calls {@code check} for every {@code metadata} object anywhere in the parsed output. */
  private static void visit(final JsonElement value, final MetadataCheck check) {
    if (value.isJsonObject()) {
      for (final Map.Entry<String, JsonElement> member : value.getAsJsonObject().entrySet()) {
        final JsonElement element = member.getValue();
        if (member.getKey().equals("metadata") && element.isJsonObject() && element.getAsJsonObject().has("type")) {
          check.check(element.getAsJsonObject());
        } else {
          visit(element, check);
        }
      }
    } else if (value.isJsonArray()) {
      for (final JsonElement element : value.getAsJsonArray()) {
        visit(element, check);
      }
    }
  }
}
