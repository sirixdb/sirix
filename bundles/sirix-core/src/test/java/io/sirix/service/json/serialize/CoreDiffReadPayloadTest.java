package io.sirix.service.json.serialize;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** REST-303/305/307: inherited insertions and ghosts preserve every JSON kind at either scoped endpoint. */
@Isolated
final class CoreDiffReadPayloadTest extends CoreDiffReadFixture {
  private static final String PAYLOAD =
      "{\"text\":\"é中😀\\n\\\"\\\\/\",\"number\":2147483648,\"decimal\":1.25,\"bool\":false,"
          + "\"nil\":null,\"object\":{},\"array\":[\"nested\",-9223372036854775808]}";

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
        assertPayload(added, expected, "inserted");
        final JsonObject removed =
            read(resource, 2, 3, new CoreDiffRead.Request().scope(inserted[0], true)).result().json();
        assertFields(diff(removed), "totalChanges", 1, "totalChangeCounts", counts(0, 0, 1, 0));
        assertPayload(removed, expected, "deleted");
      }
    }
  }

  private static void assertPayload(final JsonObject record, final JsonElement expected, final String change) {
    assertFields(meta(record), "change", change, "changes", 0, "changeCounts", counts(0, 0, 0, 0));
    if (expected.isJsonObject()) {
      final List<Map.Entry<String, JsonElement>> fields = new ArrayList<>(expected.getAsJsonObject().entrySet());
      final List<JsonObject> records = children(record);
      assertEquals(fields.size(), records.size());
      for (int i = 0; i < fields.size(); i++) {
        assertEquals(fields.get(i).getKey(), records.get(i).get("key").getAsString());
        assertPayload(records.get(i), fields.get(i).getValue(), change);
      }
    } else if (expected.isJsonArray()) {
      final List<JsonObject> records = children(record);
      assertEquals(expected.getAsJsonArray().size(), records.size());
      for (int i = 0; i < records.size(); i++) {
        assertPayload(records.get(i), expected.getAsJsonArray().get(i), change);
      }
    } else {
      assertEquals(expected, record.get("value"));
      if (change.equals("deleted")) {
        assertEquals(expected, meta(record).get("oldValue"));
      }
    }
  }
}
