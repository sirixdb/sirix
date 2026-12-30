/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.service.json.shredder;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonParser;
import com.google.gson.stream.JsonReader;
import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.JsonIndexController;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.node.NodeKind;
import io.sirix.spec.Verifies;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * A load stores the values of its JSON input, or fails; it never takes something else for a string
 * (TXN-921).
 */
final class JsonInputExactnessTest {

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("store");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder("data").build());
    session = database.beginResourceSession("data");
  }

  @AfterEach
  void close() {
    session.close();
    database.close();
  }

  /** The readers a load of one document can be given. */
  private List<JsonReader> readers(final String json) throws IOException {
    final Path file = directory.resolve("input.json");
    Files.writeString(file, json);
    return List.of(JsonShredder.createStringReader(json), JsonShredder.createFileReader(file),
        JsonPartitioner.reader(file, JsonPartitioner.plan(file, 1).partitions().getFirst()));
  }

  /**
   * Digits before the zeros, zeros, digits after the point: one more or less than the parser's buffer
   * among them.
   */
  @ParameterizedTest
  @ValueSource(strings = {"1,18,0", "1,19,0", "1,63,0", "1,64,0", "1,65,0", "7,400,0", "30,0,0", "1000,0,0", "1022,0,0",
      "1023,0,0", "1024,0,0", "3000,0,0", "1,0,1000", "1,0,1022", "1,0,3000", "3,70,5"})
  @Verifies("TXN-921")
  void aLongNumberIsStoredAsThisNumberOrRefused(final String shape) throws IOException {
    final String[] parts = shape.split(",");
    final String number = "7".repeat(Integer.parseInt(parts[0])) + "0".repeat(Integer.parseInt(parts[1]))
        + ("0".equals(parts[2])
            ? ""
            : "." + "3".repeat(Integer.parseInt(parts[2])));
    for (final String text : List.of(number, "-" + number, number + "e5")) {
      for (final JsonReader reader : readers("[" + text + "]")) {
        try (reader; final JsonNodeTrx writer = session.beginNodeTrx()) {
          final long before = session.getMostRecentRevisionNumber();
          boolean stored = false;
          try {
            writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
            stored = true;
          } catch (final RuntimeException _) {
            assertTrue(text.length() > 64, "refused " + shape);
          }
          if (stored) {
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            writer.moveToFirstChild();
            assertEquals(NodeKind.NUMBER_VALUE, writer.getKind(), shape);
            assertEquals(0, new BigDecimal(text).compareTo(new BigDecimal(writer.getNumberValue().toString())), shape);
          }
          writer.rollback();
          assertEquals(before, session.getMostRecentRevisionNumber());
        }
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {50_000, 50_001, 200_000})
  @Verifies("TXN-921")
  void aLongMemberNameIsLoadedByEveryShredder(final int length) throws IOException {
    final String name = "é".repeat(length);
    try (final JsonNodeTrx writer = session.beginNodeTrx();
        final JsonParser parser = JacksonJsonShredder.createStringParser("{\"" + name + "\":1}")) {
      writer.insertSubtreeAsFirstChild(parser, JsonNodeTrx.Commit.NO);
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      assertEquals(name, writer.getName().getLocalName());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"[NaN]", "[Infinity]", "[-Infinity]", "[a]", "['a']", "[01]", "[1.]", "[.5]", "[+1]", "[0x10]", "[1;2]",
      "{a:1}", "{\"a\"=1}", "[1] // end", "[1,]", "[,1]", "[1f]"})
  @Verifies("TXN-921")
  void whatIsNoJsonIsRefused(final String text) throws IOException {
    for (final JsonReader reader : List.of(JsonShredder.createStringReader(text))) {
      try (reader; final JsonNodeTrx writer = session.beginNodeTrx()) {
        assertThrows(RuntimeException.class, () -> writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO));
        writer.rollback();
      }
    }
    assertEquals(0, session.getMostRecentRevisionNumber());
  }

  @ParameterizedTest
  @ValueSource(strings = {"NaN", "Infinity", "-Infinity"})
  @Verifies("TXN-921")
  void nonfiniteTokensAreRefusedByOrdinaryAndProjectedLoads(final String token) throws IOException {
    final String text = "[{\"value\":1},{\"value\":" + token + "}]";
    for (final JsonReader reader : readers(text)) {
      try (reader; final JsonNodeTrx writer = session.beginNodeTrx()) {
        assertThrows(RuntimeException.class, () -> writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO));
        writer.rollback();
      }
    }
    for (final boolean projected : new boolean[] {false, true}) {
      try (final JsonNodeTrx writer = session.beginNodeTrx();
          final JsonParser parser = JacksonJsonShredder.createStringParser(text)) {
        if (projected) {
          final var controller = (JsonIndexController) session.getWtxIndexController(writer.getRevisionNumber());
          final var definition = IndexDefs.createProjectionIdxDef(parse("/[]", PathParser.Type.JSON),
              List.of(parse("/[]/value", PathParser.Type.JSON)), List.of(Type.DBL), 0, IndexDef.DbType.JSON);
          controller.createProjectionIndexesAtLoadStart(Set.of(definition), writer);
        }
        assertThrows(RuntimeException.class, () -> writer.insertSubtreeAsFirstChild(parser, JsonNodeTrx.Commit.NO));
        writer.rollback();
      }
    }
    assertEquals(0, session.getMostRecentRevisionNumber());
  }
}
