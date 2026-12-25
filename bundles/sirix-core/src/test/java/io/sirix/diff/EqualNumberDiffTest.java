package io.sirix.diff;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.BasicJsonDiff;
import io.sirix.service.json.serialize.DiffReadSerializer;
import io.sirix.service.json.serialize.DiffReadWork;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-307 and JAPI-301 on committed histories: {@code setNumberValue} can store the number a node
 * already holds in another Java class, scale or notation. No comparison reports that as a change.
 */
@Verifies("JAPI-307")
@Verifies("JAPI-301")
class EqualNumberDiffTest {
  private static final String DATABASE = "db";

  /** One number per line, in spellings the public API stores differently. */
  private static final List<List<Number>> EQUAL =
      List.of(List.of(1, 1L, 1.0d, 1.0f, BigInteger.ONE, new BigDecimal("1.0"), new BigDecimal("1.00")),
          List.of(100, new BigDecimal("1E+2"), 1e2d), List.of(0, -0.0d, new BigDecimal("0.0")),
          List.of(0.1d, new BigDecimal("0.1"), new BigDecimal("0.10")));

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void anEqualNumberInAnotherSpellingIsNoChange(final HashType hash) throws IOException {
    final Path path = directory.resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      int resources = 0;
      for (final List<Number> spellings : EQUAL) {
        for (final String document : new String[] {"{\"a\":7,\"b\":\"x\"}", "[7,\"x\"]"}) {
          final String resource = "r" + resources++;
          database.createResource(ResourceConfiguration.newBuilder(resource)
                                                       .hashType(hash)
                                                       .descendantCounts(hash != HashType.NONE)
                                                       .storeDiffs(true)
                                                       .build());
          try (final var session = database.beginResourceSession(resource)) {
            final long key = commit(session, document, spellings);
            final int newest = session.getMostRecentRevisionNumber();
            for (int from = 2; from <= newest; from++) {
              for (int to = 2; to <= newest; to++) {
                if (from != to) {
                  assertChanges(session, from, to, 0);
                }
              }
              assertRecorded(session, resource, from - 1, from == 2
                  ? 1
                  : 0);
            }
            assertChanges(session, 1, newest, 1);
            try (final var reader = session.beginNodeReadOnlyTrx(newest)) {
              assertTrue(reader.moveTo(key));
              assertEquals(spellings.getLast().toString(), reader.getValue(), "the number is served as it was written");
            }
          }
        }
      }
    }
  }

  private static long commit(final JsonResourceSession session, final String document, final List<Number> spellings) {
    try (final var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
      writer.commit();
      writer.moveToDocumentRoot();
      assertTrue(writer.moveToFirstChild());
      assertTrue(writer.moveToFirstChild());
      final long key = writer.getNodeKey();
      for (final Number number : spellings) {
        assertTrue(writer.moveTo(key));
        writer.setNumberValue(number);
        writer.commit();
      }
      return key;
    }
  }

  private static void assertChanges(final JsonResourceSession session, final int from, final int to,
      final int expected) {
    final String pair = from + " -> " + to;
    assertEquals(expected,
        JsonDiffReplay.operations(new BasicJsonDiff(DATABASE).generateDiff(session, from, to)).size(),
        "flat diff " + pair);
    if (from < to) {
      final var output = new ByteArrayOutputStream();
      try (final var before = session.beginNodeReadOnlyTrx(from); final var after = session.beginNodeReadOnlyTrx(to)) {
        new DiffReadSerializer(before, after, DATABASE, session.getResourceConfig().getName(), 0, false, -1, false, -1,
            false, Long.MAX_VALUE, 5000, 8, false, output, new DiffReadWork(() -> false, null)).serialize();
      }
      final JsonObject read = JsonParser.parseString(output.toString(StandardCharsets.UTF_8)).getAsJsonObject();
      assertEquals(expected, read.getAsJsonObject("diff").get("totalChanges").getAsInt(), "diff read " + pair);
    }
  }

  private void assertRecorded(final JsonResourceSession session, final String resource, final int from,
      final int expected) throws IOException {
    final Path file = directory.resolve(DATABASE)
                               .resolve("resources")
                               .resolve(resource)
                               .resolve("update-operations")
                               .resolve("diffFromRev" + from + "toRev" + (from + 1) + ".json");
    if (Files.exists(file)) {
      final var serializer = new JsonDiffSerializer(DATABASE, session, from, from + 1, List.of());
      assertEquals(expected, serializer.netOperations(JsonDiffReplay.operations(Files.readString(file))).size(),
          "recorded " + from + " -> " + (from + 1));
    }
  }
}
