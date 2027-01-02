/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.exception.SirixUsageException;
import io.sirix.service.json.JsonNewVersion;
import io.sirix.service.json.JsonNumber;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** TXN-922, clauses 1 and 8: a document that is one string, number, boolean or null. */
@Verifies("TXN-922")
final class SingleValueDocumentTest {

  private static final List<String> VALUES = List.of("\"text\"", "\"\"", "1", "-2.50", "true", "false", "null");

  @TempDir
  Path directory;

  private Database<JsonResourceSession> database;

  @BeforeEach
  void open() {
    final Path path = directory.resolve("single");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    database = Databases.openJsonDatabase(path);
  }

  @AfterEach
  void close() {
    database.close();
  }

  private JsonResourceSession create(final ResourceConfiguration.Builder resource) {
    database.createResource(resource.build());
    return database.beginResourceSession("r");
  }

  private static String read(final JsonResourceSession session) {
    final StringWriter out = new StringWriter();
    new JsonSerializer.Builder(session, out).build().call();
    return out.toString();
  }

  private static void insertByCursor(final JsonNodeTrx writer, final String value) {
    switch (value.charAt(0)) {
      case '"' -> writer.insertStringValueAsFirstChild(value.substring(1, value.length() - 1));
      case 't', 'f' -> writer.insertBooleanValueAsFirstChild("true".equals(value));
      case 'n' -> writer.insertNullValueAsFirstChild();
      default -> writer.insertNumberValueAsFirstChild(JsonNumber.stringToNumber(value));
    }
  }

  private static JsonNodeTrx at(final JsonNodeTrx writer, final long nodeKey) {
    assertTrue(writer.moveTo(nodeKey));
    return writer;
  }

  /** What a reader sees of the two nodes, the hash and the counts of both included. */
  private static String nodes(final JsonResourceSession session) {
    try (JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
      reader.moveToDocumentRoot();
      final String root = reader.getHash() + " " + reader.getChildCount() + " " + reader.getDescendantCount() + " "
          + reader.getFirstChildKey() + " " + reader.getLastChildKey();
      assertTrue(reader.moveToFirstChild());
      return root + " | " + reader.getKind() + " " + reader.getHash() + " " + reader.getParentKey() + " "
          + reader.hasLeftSibling() + reader.hasRightSibling() + " " + reader.getDeweyID() + " "
          + reader.getPathNodeKey();
    }
  }

  @ParameterizedTest
  @EnumSource(HashType.class)
  void anImportStoresWhatTheCursorStores(final HashType hashes) throws IOException {
    for (final String value : VALUES) {
      for (final boolean full : new boolean[] {false, true}) {
        String expected = null;
        for (final Consumer<JsonNodeTrx> load : List.<Consumer<JsonNodeTrx>>of(writer -> insertByCursor(writer, value),
            writer -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(value), JsonNodeTrx.Commit.NO),
            writer -> writer.insertSubtreeAsLastChild(JsonShredder.createStringReader(value), JsonNodeTrx.Commit.NO),
            writer -> writer.insertSubtreeAsFirstChild(JacksonJsonShredder.createStringParser(value),
                JsonNodeTrx.Commit.NO))) {
          try (JsonResourceSession session = create(ResourceConfiguration.newBuilder("r")
                                                                         .hashType(hashes)
                                                                         .useDeweyIDs(full)
                                                                         .buildPathStatistics(full)
                                                                         .storeNodeHistory(full))) {
            try (JsonNodeTrx writer = session.beginNodeTrx()) {
              load.accept(writer);
              writer.commit();
            }
            final String nodes = nodes(session);
            if (expected == null) {
              expected = nodes;
            }
            assertEquals(expected, nodes, value);
            assertEquals(value, read(session));
          }
          database.removeResource("r");
        }
      }
    }
  }

  @Test
  void theBulkImportsStoreThemWithStatisticsToo() throws IOException {
    for (final String value : VALUES) {
      for (final boolean isParallel : new boolean[] {false, true}) {
        try (JsonResourceSession session = create(ResourceConfiguration.newBuilder("r")
                                                                       .hashType(HashType.NONE)
                                                                       .buildPathStatistics(true)
                                                                       .storeNodeHistory(false))) {
          try (JsonNodeTrx writer = session.beginNodeTrx()) {
            if (isParallel) {
              ParallelBulkJsonImporter.assemble(writer,
                  new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8)));
            } else {
              BulkJsonTreeAssembler.assemble(writer, new StringReader(value));
            }
            writer.commit();
          }
          assertEquals(value, read(session));
        }
        database.removeResource("r");
      }
    }
  }

  /**
   * Inside a document a single value is no fragment, and the refusal leaves the document as it was.
   */
  @ParameterizedTest
  @ValueSource(strings = {"1", "\"a\"", "true", "null"})
  void insideADocumentItIsRefused(final String value) {
    try (JsonResourceSession session = create(ResourceConfiguration.newBuilder("r"));
        JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[{\"a\":[]},2]"));
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      final long array = writer.getNodeKey();
      writer.moveToFirstChild();
      final long object = writer.getNodeKey();
      for (final Runnable insert : List.<Runnable>of(
          () -> at(writer, array).insertSubtreeAsFirstChild(JsonShredder.createStringReader(value)),
          () -> at(writer, array).insertSubtreeAsLastChild(JacksonJsonShredder.createStringParser(value)),
          () -> at(writer, object).insertSubtreeAsFirstChild(JsonShredder.createStringReader(value)),
          () -> at(writer, object).insertSubtreeAsLeftSibling(JsonShredder.createStringReader(value)),
          () -> at(writer, object).insertSubtreeAsRightSibling(JacksonJsonShredder.createStringParser(value)),
          () -> at(writer, 0).insertSubtreeAsFirstChild(JsonShredder.createStringReader(value), JsonNodeTrx.Commit.NO,
              JsonNodeTrx.CheckParentNode.NO, JsonNodeTrx.SkipRootToken.YES))) {
        assertThrows(SirixUsageException.class, insert::run);
      }
      writer.commit();
      assertEquals("[{\"a\":[]},2]", read(session));
    }
  }

  /** A caller that has read into a larger text gets the one value at which the reader stands. */
  @Test
  void aReaderInsideOfATextGivesOneValue() throws IOException {
    try (JsonResourceSession session = create(ResourceConfiguration.newBuilder("r"))) {
      try (JsonNodeTrx writer = session.beginNodeTrx(); var reader = JsonShredder.createStringReader("[7,8]")) {
        reader.beginArray();
        writer.insertSubtreeAsFirstChild(reader);
        assertEquals(8, reader.nextInt());
      }
      assertEquals("7", read(session));
    }
    database.removeResource("r");
    try (JsonResourceSession session = create(ResourceConfiguration.newBuilder("r"))) {
      try (JsonNodeTrx writer = session.beginNodeTrx(); var parser = JacksonJsonShredder.createStringParser("[7,8]")) {
        parser.nextToken();
        writer.insertSubtreeAsFirstChild(parser);
      }
      assertEquals("7", read(session));
    }
  }

  @Test
  void aNewVersionMayBeOrReplaceOne() {
    final List<String> versions = List.of("1", "2", "\"a\"", "null", "true", "[1]", "false", "{\"a\":1}", "-2.50",
        "-2.50", "\"b\"", "[]", "null");
    try (JsonResourceSession session = create(ResourceConfiguration.newBuilder("r"))) {
      try (JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(versions.getFirst()));
      }
      for (final String version : versions) {
        JsonNewVersion.store(session, version);
        assertEquals(version, read(session));
      }
    }
  }
}
