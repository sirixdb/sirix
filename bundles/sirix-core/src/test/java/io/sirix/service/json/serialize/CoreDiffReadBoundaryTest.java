package io.sirix.service.json.serialize;

import com.google.gson.JsonParser;
import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** REST-301/306/307: public input limits and the borrowed UTF-8 fragment boundary. */
@Isolated
final class CoreDiffReadBoundaryTest extends CoreDiffReadFixture {
  @Test
  void invalidScopeAndBudgetInputsAreRefusedBeforeWritingAnyBytes() throws Exception {
    history("limits", HashType.NONE, true, "[0]", writer -> writer.commit());
    final List<CoreDiffRead.Request> invalid = List.of(new CoreDiffRead.Request().scope(-1, false),
        new CoreDiffRead.Request().maxLevel(0), new CoreDiffRead.Request().budget(3),
        new CoreDiffRead.Request().runMin(-1), new CoreDiffRead.Request().range(1, false, -1, false),
        new CoreDiffRead.Request().range(-1, false, 1, false));
    for (final CoreDiffRead.Request request : invalid) {
      final var rejected = attempt("limits", 1, 2, request).result();
      assertInstanceOf(IllegalArgumentException.class, rejected.thrown());
      assertEquals("", rejected.response().body());
    }
    for (final int[] revisions : new int[][] {{1, 1}, {2, 1}}) {
      final var rejected = attempt("limits", revisions[0], revisions[1], new CoreDiffRead.Request()).result();
      assertInstanceOf(IllegalArgumentException.class, rejected.thrown());
      assertEquals("", rejected.response().body());
    }
    final var accepted = read("limits", 1, 2, new CoreDiffRead.Request().maxLevel(1).budget(4).runMin(0));
    assertFields(diff(accepted.result().json()), "totalChanges", 0, "grouped", false);
  }

  @Test
  void borrowedByteSerializationPreservesPayloadPositionAndReaderOwnership() {
    final String document = "{\"a\":[1,2],\"b\":\"é中😀\"}";
    history("borrowed", HashType.NONE, true, document, writer -> writer.commit());
    try (var database = Databases.openJsonDatabase(databasePath());
        var session = database.beginResourceSession("borrowed");
        var reader = session.beginNodeReadOnlyTrx(1)) {
      final long root = childList("borrowed", 1, 0).getFirst();
      final long member = childList("borrowed", 1, root).getFirst();
      final long element = childList("borrowed", 1, member).getFirst();
      for (final long parked : new long[] {0, root, member, element}) {
        for (final boolean pretty : new boolean[] {false, true}) {
          assertTrue(reader.moveTo(parked));
          final var output = new ByteArrayOutputStream();
          final var builder = JsonSerializer.newBuilder(reader, output);
          if (pretty) {
            builder.prettyPrint();
          }
          builder.build().call();
          assertEquals(JsonParser.parseString(document),
              JsonParser.parseString(output.toString(StandardCharsets.UTF_8)));
          assertFalse(reader.isClosed(), "the serializer borrows the caller's reader");
          assertEquals(parked, reader.getNodeKey(), "serialization restores the borrowed cursor");
        }
      }
    }
  }
}
