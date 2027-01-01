/*
 * Copyright (c) 2027, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.BulkJsonTreeAssembler;
import io.sirix.access.trx.node.json.ParallelBulkJsonImporter;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonNodeTrx.Commit;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.function.BiConsumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * TXN-709: an import that fails returns every page it built, on every route, wherever its input
 * ends or is refused. Nobody can return them later: a page that never reached the transaction is
 * known to nobody else.
 */
@Verifies("TXN-709")
final class FailedImportMemoryTest {

  private static final String RESOURCE = "r";

  /** Some 30 record pages. */
  private static final int RECORDS = 6_000;

  /** Two or more chunks for each record page, and chunks of several pages. */
  private static final int[] CHUNK_BYTES = {8 << 10, 128 << 10};

  @TempDir
  Path directory;

  private static String records(final int wrong, final String record) {
    final StringBuilder json = new StringBuilder("[");
    for (int i = 0; i < RECORDS; i++) {
      json.append(i == 0
          ? ""
          : ",")
          .append(i == wrong
              ? record
              : "{\"id\":" + i + ",\"name\":\"n" + i + "\",\"list\":[1,2]}");
    }
    return json.append(']').toString();
  }

  static Stream<Arguments> loads() {
    final Stream.Builder<Arguments> loads = Stream.builder();
    loads.add(load("Gson",
        (writer, json) -> writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), Commit.NO)));
    loads.add(load("bulk", (writer, json) -> BulkJsonTreeAssembler.assemble(writer, new StringReader(json))));
    for (final int chunk : CHUNK_BYTES) {
      for (final int builders : new int[] {1, 3}) {
        loads.add(load("parallel, " + builders + " builders, chunks of " + chunk,
            (writer, json) -> ParallelBulkJsonImporter.assembleBytes(writer,
                new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)), chunk, builders)));
      }
    }
    return loads.build();
  }

  private static Arguments load(final String name, final BiConsumer<JsonNodeTrx, String> load) {
    return Arguments.of(name, load);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("loads")
  void aFailedJsonImportReturnsItsPages(final String name, final BiConsumer<JsonNodeTrx, String> load) {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    Databases.clearGlobalCaches();
    final long before = HeldFrames.bytes();
    int number = 0;
    for (final int wrong : new int[] {1, RECORDS / 2, RECORDS - 1}) {
      for (final String json : new String[] {records(wrong, "{\"id\":1,\"name\":\"half a pair \\uD800\"}"),
          records(wrong, "{\"id\" 1}"), records(-1, "").substring(0, 25 * wrong + 7)}) {
        final String resource = RESOURCE + number++;
        try (Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
          database.createResource(ResourceConfiguration.newBuilder(resource).build());
          try (JsonResourceSession session = database.beginResourceSession(resource);
              JsonNodeTrx writer = session.beginNodeTrx()) {
            assertThrows(RuntimeException.class, () -> load.accept(writer, json));
            writer.rollback();
          }
        }
        Databases.clearGlobalCaches();
        assertEquals(before, HeldFrames.bytes(), name + ", record " + wrong + ", document " + number);
      }
    }
  }

  @Test
  void aFailedXmlImportReturnsItsPages() {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    Databases.clearGlobalCaches();
    final long before = HeldFrames.bytes();
    final String xml = "<r>" + "<e a='1'>text</e>".repeat(RECORDS) + "</r>";
    try (Database<XmlResourceSession> database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
      try (XmlResourceSession session = database.beginResourceSession(RESOURCE);
          XmlNodeTrx writer = session.beginNodeTrx()) {
        assertThrows(RuntimeException.class,
            () -> writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(xml.substring(0, xml.length() / 2)),
                XmlNodeTrx.Commit.No));
        writer.rollback();
      }
    }
    Databases.clearGlobalCaches();
    assertEquals(before, HeldFrames.bytes());
  }
}
