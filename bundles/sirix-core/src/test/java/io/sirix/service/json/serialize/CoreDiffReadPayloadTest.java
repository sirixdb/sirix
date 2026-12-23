package io.sirix.service.json.serialize;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.gson.JsonPrimitive;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * REST-303/305/307: inherited insertions and ghosts preserve every JSON kind at either scoped
 * endpoint.
 */
@Isolated
final class CoreDiffReadPayloadTest extends CoreDiffReadFixture {
  private static final String PAYLOAD =
      "{\"text\":\"é中😀\\n\\\"\\\\/\",\"number\":2147483648,\"decimal\":1.25,\"bool\":false,"
          + "\"nil\":null,\"object\":{},\"array\":[\"nested\",-9223372036854775808]}";

  /** REST-302: a retained member's name participates in equality for every JSON kind. */
  @Test
  void retainedMemberRenamesAreUpdatesEvenWhenTheirValuesStayEqual() throws Exception {
    final List<String> payloads = List.of("\"same\"", "42", "1.25", "false", "null", "{\"nested\":1}", "[1]");
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      for (int index = 0; index < payloads.size(); index++) {
        final String resource = "rename" + hash.name() + index;
        history(resource, hash, true, "{\"old\":" + payloads.get(index) + "}", writer -> {
          at(writer, 0);
          writer.setObjectKeyName("new");
          writer.commit();
        });
        // Both candidate sources must compare names even when the value itself is unchanged.
        for (final boolean recorded : new boolean[] {false, true}) {
          final var request = new CoreDiffRead.Request();
          if (recorded) {
            request.steps(steps(resource, 1, 2));
          }
          final JsonObject response = read(resource, 1, 2, request).result().json();
          assertFields(diff(response), "totalChanges", 1, "totalChangeCounts", counts(0, 1, 0, 0));
          final List<JsonObject> records = children(response);
          assertEquals(1, records.size());
          assertFields(records.getFirst(), "key", "new");
          assertFields(meta(records.getFirst()), "change", "updated", "oldName", "old", "changes", 0,
              "lastModifiedRevision", 2, "previousRevision", 1);
        }
      }
    }
  }

  /** REST-302/307: unrelated edits cannot turn an equal scoped primitive into an update. */
  @Test
  void equalScopedPrimitivesStayUnchangedOnBothSidesAndSources() throws Exception {
    final var expected = JsonParser.parseString("[\"same\",42,4294967296,1.25,false,null]").getAsJsonArray();
    for (final boolean named : new boolean[] {false, true}) {
      final String resource = "equal" + named;
      final String initial = named
          ? "{\"s\":\"same\",\"i\":42,\"l\":4294967296,\"d\":1.25,\"b\":false,\"n\":null,\"edit\":0}"
          : "[\"same\",42,4294967296,1.25,false,null,0]";
      final long[] keys = new long[expected.size()];
      history(resource, HashType.NONE, true, initial, writer -> {
        for (int index = 0; index < keys.length; index++) {
          keys[index] = at(writer, index);
        }
        at(writer, keys.length);
        writer.setNumberValue(1);
        writer.commit();
      });
      for (int index = 0; index < keys.length; index++) {
        for (final boolean old : new boolean[] {false, true}) {
          for (final boolean recorded : new boolean[] {false, true}) {
            final var request = new CoreDiffRead.Request().scope(keys[index], old);
            if (recorded) {
              request.steps(steps(resource, 1, 2));
            }
            final JsonObject response = read(resource, 1, 2, request).result().json();
            assertFields(diff(response), "totalChanges", 0, "totalChangeCounts", counts(0, 0, 0, 0));
            assertFields(meta(response), "change", "unchanged", "changes", 0);
            assertAbsent(meta(response), "oldName", "oldValue", "oldType");
            assertEquals(expected.get(index), response.get("value"));
          }
        }
      }
    }
  }

  @Test
  void retainedPrimitiveUpdatesKeepTheirOldValuesForNamedAndArrayRecords() throws Exception {
    for (final boolean named : new boolean[] {false, true}) {
      for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
        final String resource = "updates" + named + hash.name();
        final String initial = named
            ? "{\"oldName\":\"old\",\"number\":1,\"decimal\":2.5,\"boolean\":false,\"nil\":null}"
            : "[\"old\",1,2.5,false,null]";
        history(resource, hash, true, initial, writer -> {
          at(writer, 0);
          if (named) {
            writer.setObjectKeyName("newName");
          }
          writer.setStringValue("new");
          at(writer, 1);
          writer.setNumberValue(Long.MAX_VALUE);
          at(writer, 2);
          writer.setNumberValue(new BigDecimal("3.75"));
          at(writer, 3);
          writer.setBooleanValue(true);
          writer.commit();
        });
        final JsonObject response = read(resource, 1, 2, new CoreDiffRead.Request()).result().json();
        assertFields(diff(response), "totalChanges", 4, "totalChangeCounts", counts(0, 4, 0, 0));
        final List<JsonObject> records = children(response);
        assertEquals(5, records.size());
        final var oldValues = JsonParser.parseString("[\"old\",1,2.5,false,null]").getAsJsonArray();
        final var newValues = JsonParser.parseString("[\"new\",9223372036854775807,3.75,true,null]").getAsJsonArray();
        for (int i = 0; i < records.size(); i++) {
          assertEquals(newValues.get(i), records.get(i).get("value"));
          assertFields(meta(records.get(i)), "change", i < 4
              ? "updated"
              : "unchanged", "changes", 0);
          if (i < 4) {
            assertEquals(oldValues.get(i), meta(records.get(i)).get("oldValue"));
          }
        }
        if (named) {
          assertEquals("newName", records.get(0).get("key").getAsString());
          assertFields(meta(records.get(0)), "oldName", "oldName");
        }
      }
    }
  }

  /**
   * REST-302 clause 4 and JAPI-301 rest on one node key never carrying two kinds, which is why every
   * old-side read may use the old revision's kind. A revert rewinds the document, so this pins that a
   * value of another kind still receives a fresh key, and that the replacement the two endpoints then
   * show reports its old side from the old revision.
   */
  @Test
  void aRevertIssuesAFreshKeyForAnotherKindAndTheReplacementKeepsItsOldSide() throws Exception {
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      final String resource = "revertKind" + hash.name();
      final long[] member = new long[2];
      history(resource, hash, true, "{}", writer -> {
        at(writer);
        writer.insertObjectRecordAsFirstChild("a", new NumberValue(1));
        writer.commit();
        member[0] = at(writer, 0);
        writer.revertTo(1);
        writer.commit();
        at(writer);
        writer.insertObjectRecordAsFirstChild("a", new StringValue("x"));
        writer.commit();
        member[1] = at(writer, 0);
      });
      assertNotEquals(member[0], member[1], resource + ": a kind change must not reuse the old key (JAPI-301)");
      final JsonObject response = read(resource, 2, 4, new CoreDiffRead.Request()).result().json();
      assertFields(diff(response), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 0, 1));
      final List<JsonObject> records = children(response);
      assertEquals(List.of(member[0], member[1]), keys(records), resource);
      assertEquals(List.of("replaced-old", "replaced-new"), changes(records), resource);
      final JsonObject ghost = records.get(0);
      assertFields(ghost, "key", "a");
      assertEquals(new JsonPrimitive(1), ghost.get("value"), resource);
      assertFields(meta(ghost), "type", "OBJECT_NAMED_NUMBER", "oldValue", new JsonPrimitive(1), "replacedBy",
          member[1], "oldSize", subtreeSize(resource, 2, member[0]));
      final JsonObject replacement = records.get(1);
      assertFields(replacement, "key", "a");
      assertEquals(new JsonPrimitive("x"), replacement.get("value"), resource);
      assertFields(meta(replacement), "type", "OBJECT_NAMED_STRING", "oldType", "OBJECT_NAMED_NUMBER", "oldValue",
          new JsonPrimitive(1), "replaces", member[0]);
    }
  }

  @Test
  void scopedInsertionsAndDeletionsRetainTheirCompleteEndpointPayload() throws Exception {
    final JsonElement expected = JsonParser.parseString(PAYLOAD);
    for (final HashType hash : new HashType[] {HashType.NONE, HashType.ROLLING}) {
      for (final boolean childCounts : new boolean[] {false, true}) {
        final String resource = hash.name() + childCounts;
        final long[] inserted = new long[1];
        history(resource, hash, childCounts, "[]", writer -> {
          at(writer);
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(PAYLOAD), JsonNodeTrx.Commit.NO);
          inserted[0] = at(writer, 0);
          writer.commit();
          at(writer, 0);
          writer.remove();
          writer.commit();
        });
        final JsonObject added =
            read(resource, 1, 2, new CoreDiffRead.Request().scope(inserted[0], false)).result().json();
        assertFields(diff(added), "totalChanges", 1, "totalChangeCounts", counts(1, 0, 0, 0));
        assertPayload(added, expected, "inserted", resource, 1, 2, true);
        final JsonObject removed =
            read(resource, 2, 3, new CoreDiffRead.Request().scope(inserted[0], true)).result().json();
        assertFields(diff(removed), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 1, 0));
        assertPayload(removed, expected, "deleted", resource, 2, 3, true);
      }
    }
  }

  private void assertPayload(final JsonObject record, final JsonElement expected, final String change,
      final String resource, final int oldRevision, final int newRevision, final boolean root) throws Exception {
    assertFields(meta(record), "change", change, "changes", 0, "changeCounts", counts(0, 0, 0, 0));
    final boolean nonemptyContainer = expected.isJsonArray() && !expected.getAsJsonArray().isEmpty()
        || expected.isJsonObject() && !expected.getAsJsonObject().isEmpty();
    if (!root && nonemptyContainer) {
      // REST-303 collapses non-root inherited containers; REST-307 expands each when drilled.
      assertFields(meta(record), "collapsed", true);
      assertEquals(List.of(), children(record));
      final JsonObject expanded = read(resource, oldRevision, newRevision,
          new CoreDiffRead.Request().scope(key(record), change.equals("deleted"))).result().json();
      assertPayload(expanded, expected, change, resource, oldRevision, newRevision, true);
      return;
    }
    if (expected.isJsonObject()) {
      final List<Map.Entry<String, JsonElement>> fields = new ArrayList<>(expected.getAsJsonObject().entrySet());
      final List<JsonObject> records = children(record);
      assertEquals(fields.size(), records.size());
      for (int i = 0; i < fields.size(); i++) {
        assertEquals(fields.get(i).getKey(), records.get(i).get("key").getAsString());
        assertPayload(records.get(i), fields.get(i).getValue(), change, resource, oldRevision, newRevision, false);
      }
    } else if (expected.isJsonArray()) {
      final List<JsonObject> records = children(record);
      assertEquals(expected.getAsJsonArray().size(), records.size());
      for (int i = 0; i < records.size(); i++) {
        assertPayload(records.get(i), expected.getAsJsonArray().get(i), change, resource, oldRevision, newRevision,
            false);
      }
    } else {
      assertEquals(expected, record.get("value"));
      if (change.equals("deleted")) {
        assertEquals(expected, meta(record).get("oldValue"));
      }
    }
  }
}
