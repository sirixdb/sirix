package io.sirix.service.json.serialize;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-208/310: observing and cancelling the flat diff preserves its data and releases its readers.
 */
@Isolated
final class CoreDiffReadFlatWorkTest extends CoreDiffReadFixture {
  @Test
  void trackedCursorPreservesEveryDirectionAndAttributesTheSelectedPurpose() {
    history("res", HashType.NONE, true, "[11,22]", writer -> writer.commit());
    final long root = childList("res", 1, 0).get(0);
    final List<Long> children = childList("res", 1, root);
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("res")) {
      for (final DiffReadWork.Purpose purpose : DiffReadWork.Purpose.values()) {
        final Counts counts = new Counts();
        final var work = new DiffReadWork(() -> false, counts);
        final var tracked = work.track(session.beginNodeReadOnlyTrx(1), purpose);
        try (tracked) {
          assertTrue(tracked.moveToDocumentRoot());
          assertTrue(tracked.moveToFirstChild());
          assertEquals(root, tracked.getNodeKey());
          assertTrue(tracked.moveToFirstChild());
          assertEquals(11, tracked.getNumberValue());
          assertTrue(tracked.moveToRightSibling());
          assertEquals(22, tracked.getNumberValue());
          assertTrue(tracked.moveToLeftSibling());
          assertEquals(11, tracked.getNumberValue());
          assertTrue(tracked.moveToParent());
          assertEquals(root, tracked.getNodeKey());
          assertTrue(tracked.moveTo(children.get(1)));
          assertEquals(22, tracked.getNumberValue());
        }
        tracked.close();
        assertEquals(List.of(0L, root, children.get(0), children.get(1), children.get(0), root, children.get(1)),
            counts.keys);
        assertEquals(List.of(purpose, purpose, purpose, purpose, purpose, purpose, purpose), counts.purposes);
        assertEquals(1, counts.opened);
        assertEquals(1, counts.closed);
        assertTrue(tracked.isClosed());
      }
    }
  }

  @Test
  void observedFlatDiffIncludesTheInsertedPayloadAndClosesItsReaders() {
    final String payload = "{\"a\":[1,2],\"b\":true}";
    history("res", HashType.NONE, true, "[]", writer -> {
      at(writer);
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(payload), JsonNodeTrx.Commit.NO);
      writer.commit();
    });
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("res")) {
      final Counts counts = new Counts();
      final var work = new DiffReadWork(() -> false, counts);
      final String body = new BasicJsonDiff("db", work).generateDiff(session, 1, 2, 0, Long.MAX_VALUE, true);
      final var operations = JsonParser.parseString(body).getAsJsonObject().getAsJsonArray("diffs");
      assertEquals(1, operations.size());
      final var insert = operations.get(0).getAsJsonObject().getAsJsonObject("insert");
      assertEquals("jsonFragment", insert.get("type").getAsString());
      assertEquals(JsonParser.parseString(payload), JsonParser.parseString(insert.get("data").getAsString()));
      assertTrue(counts.reads > 0);
      assertTrue(counts.opened > 0);
      assertEquals(counts.opened, counts.closed);
      final Counts cancelled = new Counts();
      assertThrows(DiffReadCancelledException.class,
          () -> new BasicJsonDiff("db", new DiffReadWork(() -> true, cancelled)).generateDiff(session, 1, 2, 0,
              Long.MAX_VALUE, true));
      assertEquals(cancelled.opened, cancelled.closed);
      assertEquals(body, new BasicJsonDiff("db").generateDiff(session, 1, 2, 0, Long.MAX_VALUE, true));
    }
  }

  @Test
  void observedFlatDiffSerializesEveryFragmentAndTheTrailingPrimitive() {
    final String firstFragment = "{\"a\":[1,2]}";
    final String secondFragment = "[3,{\"b\":4}]";
    history("many", HashType.NONE, true, "[0]", writer -> {
      at(writer);
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(firstFragment), JsonNodeTrx.Commit.NO);
      at(writer);
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(secondFragment), JsonNodeTrx.Commit.NO);
      at(writer);
      writer.insertNumberValueAsLastChild(7);
      writer.commit();
    });
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("many")) {
      final Counts counts = new Counts();
      final String body = new BasicJsonDiff("db", new DiffReadWork(() -> false, counts)).generateDiff(session, 1, 2, 0,
          Long.MAX_VALUE, true);
      final var operations = JsonParser.parseString(body).getAsJsonObject().getAsJsonArray("diffs");
      final List<JsonElement> fragments = new ArrayList<>();
      final List<String> primitives = new ArrayList<>();
      for (final JsonElement operation : operations) {
        final JsonObject insert = operation.getAsJsonObject().getAsJsonObject("insert");
        assertNotNull(insert, "only inserts belong in this history");
        if ("jsonFragment".equals(insert.get("type").getAsString())) {
          fragments.add(JsonParser.parseString(insert.get("data").getAsString()));
        } else {
          primitives.add(insert.get("type").getAsString() + "=" + insert.get("data").getAsString());
        }
      }
      assertEquals(List.of(JsonParser.parseString(firstFragment), JsonParser.parseString(secondFragment)), fragments);
      assertEquals(List.of("number=7"), primitives);
      assertEquals(counts.opened, counts.closed);
      assertEquals(body, new BasicJsonDiff("db").generateDiff(session, 1, 2, 0, Long.MAX_VALUE, true));
    }
  }

  private static final class Counts implements DiffReadWork.Observer {
    private long reads;
    private int opened;
    private int closed;
    private final List<Long> keys = new ArrayList<>();
    private final List<DiffReadWork.Purpose> purposes = new ArrayList<>();

    @Override
    public void recordRead(final long key, final DiffReadWork.Purpose purpose, final int revision) {
      assertTrue(revision == 1 || revision == 2);
      reads++;
      keys.add(key);
      purposes.add(purpose);
    }

    @Override
    public void readerOpened() {
      opened++;
    }

    @Override
    public void readerClosed() {
      closed++;
    }
  }
}
