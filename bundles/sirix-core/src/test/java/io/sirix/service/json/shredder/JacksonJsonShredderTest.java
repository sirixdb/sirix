/*
 * Copyright (c) 2024, Sirix Contributors
 *
 * Permission to use, copy, modify, and/or distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR DISCLAIMS ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 */
package io.sirix.service.json.shredder;

import io.sirix.JsonTestHelper;
import io.sirix.JsonTestHelper.PATHS;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.AfterCommitState;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.io.bytepipe.ByteHandlerPipeline;
import io.sirix.io.bytepipe.FFILz4Compressor;
import io.sirix.node.NodeKind;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.settings.VersioningType;
import io.sirix.utils.LogWrapper;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.skyscreamer.jsonassert.JSONAssert;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link JacksonJsonShredder}.
 * 
 * <p>
 * These tests verify that the Jackson-based shredder produces identical results to the Gson-based
 * {@link JsonShredder}. Each test case validates:
 * <ul>
 * <li>Correct parsing of JSON structures</li>
 * <li>Proper node insertion into Sirix</li>
 * <li>Accurate serialization back to equivalent JSON</li>
 * </ul>
 * 
 * @author Johannes Lichtenberger, University of Konstanz
 */
public final class JacksonJsonShredderTest {

  /** {@link LogWrapper} reference. */
  private static final LogWrapper logger = new LogWrapper(LoggerFactory.getLogger(JacksonJsonShredderTest.class));

  private static final Path JSON = Paths.get("src", "test", "resources", "json");

  @BeforeEach
  public void setUp() {
    JsonTestHelper.deleteEverything();
  }

  @AfterEach
  public void tearDown() {
    JsonTestHelper.deleteEverything();
  }

  // ==================== Basic Tests ====================

  @Test
  public void testParserCreation() throws Exception {
    try (final var parser = JacksonJsonShredder.createStringParser("\"test\"")) {
      parser.nextToken();
      assertEquals("test", parser.getText());
    }
  }

  @Test
  public void testEmptyObject() throws Exception {
    testRoundTrip("{}");
  }

  @Test
  public void testEmptyArray() throws Exception {
    testRoundTrip("[]");
  }

  @Test
  public void testSimpleString() throws Exception {
    testStringComparison("string.json");
  }

  @Test
  public void testSimpleBoolean() throws Exception {
    testStringComparison("boolean.json");
  }

  @Test
  public void testSimpleNumber() throws Exception {
    testStringComparison("number.json");
  }

  @Test
  public void testSimpleNull() throws Exception {
    testStringComparison("null.json");
  }

  // ==================== Array Tests ====================

  @Test
  public void testArray() throws Exception {
    test("array.json");
  }

  @Test
  public void freshlyInsertedSelfMoveKeepsCursorAndNavigationSemantics() {
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx()) {
      final long objectKey = trx.insertObjectAsFirstChild().getNodeKey();

      // The exact redundant move emitted by the streaming shredder: the insert contract already
      // left the cursor on objectKey, and the optimized path must retain that public contract.
      assertTrue(trx.moveTo(objectKey));
      assertEquals(NodeKind.OBJECT, trx.getKind());

      final long firstFieldKey = trx.insertObjectRecordAsFirstChild("first", new NumberValue(1)).getNodeKey();
      assertTrue(trx.moveTo(firstFieldKey));
      assertEquals(NodeKind.OBJECT_NAMED_NUMBER, trx.getKind());

      // Navigation invalidates the shortcut: moving away and then back must perform a real move.
      assertTrue(trx.moveToParent());
      assertEquals(objectKey, trx.getNodeKey());
      assertTrue(trx.moveTo(firstFieldKey));
      assertEquals(NodeKind.OBJECT_NAMED_NUMBER, trx.getKind());

      assertTrue(trx.moveToParent());
      final long secondFieldKey = trx.insertObjectRecordAsLastChild("second", new NumberValue(2)).getNodeKey();

      // Fused primitives use the Option-B leaf model: the value is inline, and the insertion
      // still leaves the public cursor on the fused record for the next shredder self-move.
      assertTrue(trx.moveTo(secondFieldKey));
      assertEquals(NodeKind.OBJECT_NAMED_NUMBER, trx.getKind());
      assertEquals(2, trx.getNumberValue().intValue());
      trx.commit();
    }
  }

  @Test
  public void testArrayAsLastChild() throws Exception {
    final var jsonPath = JSON.resolve("array.json");
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = Files.readString(jsonPath, StandardCharsets.UTF_8);
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }

      trx.moveTo(1);
      try (final var insertParser = JacksonJsonShredder.createStringParser("[]")) {
        trx.insertSubtreeAsLastChild(insertParser);
      }

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = """
            ["foo",null,[],true,1.22,[]]""";
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }
    }
  }

  @Test
  public void testArrayAsLeftSibling() throws Exception {
    final var jsonPath = JSON.resolve("array.json");
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = Files.readString(jsonPath, StandardCharsets.UTF_8);
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }

      trx.moveTo(3);
      try (final var insertParser = JacksonJsonShredder.createStringParser("[]")) {
        trx.insertSubtreeAsLeftSibling(insertParser);
      }

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = "[\"foo\",[],null,[],true,1.22]";
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }
    }
  }

  @Test
  public void testArrayAsRightSibling() throws Exception {
    final var jsonPath = JSON.resolve("array.json");
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = Files.readString(jsonPath, StandardCharsets.UTF_8);
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }

      trx.moveTo(4);
      try (final var insertParser = JacksonJsonShredder.createStringParser("[]")) {
        trx.insertSubtreeAsRightSibling(insertParser);
      }

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = "[\"foo\",null,[],[],true,1.22]";
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }
    }
  }

  // ==================== Object Tests ====================

  @Test
  public void testObjectAsLastChild() throws Exception {
    final var jsonPath = JSON.resolve("array.json");
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = Files.readString(jsonPath, StandardCharsets.UTF_8);
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }

      trx.moveTo(1);
      try (final var insertParser = JacksonJsonShredder.createStringParser("{\"foo\":null}")) {
        trx.insertSubtreeAsLastChild(insertParser);
      }

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = "[\"foo\",null,[],true,1.22,{\"foo\":null}]";
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }
    }
  }

  @Test
  public void testObjectAsLeftSibling() throws Exception {
    final var jsonPath = JSON.resolve("array.json");
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = Files.readString(jsonPath, StandardCharsets.UTF_8);
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }

      trx.moveTo(4);
      try (final var insertParser = JacksonJsonShredder.createStringParser("{\"foo\":null}")) {
        trx.insertSubtreeAsLeftSibling(insertParser);
      }

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = """
            ["foo",null,{"foo":null},[],true,1.22]""";
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }
    }
  }

  @Test
  public void testObjectAsRightSibling() throws Exception {
    final var jsonPath = JSON.resolve("array.json");
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = Files.readString(jsonPath, StandardCharsets.UTF_8);
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }

      trx.moveTo(4);
      try (final var insertParser = JacksonJsonShredder.createStringParser("{\"foo\":null}")) {
        trx.insertSubtreeAsRightSibling(insertParser);
      }

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        final var expected = """
            ["foo",null,[],{"foo":null},true,1.22]""";
        final var actual = writer.toString();
        JSONAssert.assertEquals(expected, actual, true);
      }
    }
  }

  // ==================== Complex Structure Tests ====================

  @Test
  public void testComplex1() throws Exception {
    test("complex1.json");
  }

  @Test
  public void testComplex2() throws Exception {
    test("complex2.json");
  }

  @Test
  public void testBlockChain() throws Exception {
    test("blockchain.json");
  }

  @Test
  public void testBlockchainLatestBlock() throws Exception {
    test("blockchain-latestblock.json");
  }

  @Test
  public void testBusinessServiceProviders() throws Exception {
    test("business-service-providers.json");
  }

  @Test
  public void testABCLocationStations() throws Exception {
    test("abc-location-stations.json");
  }

  @Test
  public void testTradeAPIs() throws Exception {
    test("trade-apis.json");
  }

  @Test
  public void testTestDocument() throws Exception {
    test("test.json");
  }

  @Test
  public void testLarge() throws Exception {
    test("large-file.json");
  }

  @Test
  public void testCvx() throws Exception {
    test("CVX.json");
  }

  @Test
  public void testMovies() throws Exception {
    test("movies.json");
  }

  @Test
  public void testLinux() throws Exception {
    test("linux.json");
  }

  @Test
  public void testCopperFieldBook() throws Exception {
    test("copperfield-book.json");
  }

  @Test
  public void testLaureate() throws Exception {
    test("laureate.json");
  }

  @Test
  public void testRedditAll() throws Exception {
    test("reddit-all.json");
  }

  @Disabled("Duplicate keys")
  @Test
  public void testHistoricalEventsEnglish() throws Exception {
    test("historical-events-english.json");
  }

  // ==================== Edge Case Tests ====================

  @Test
  public void testNestedEmptyStructures() throws Exception {
    testRoundTrip("{\"a\":{},\"b\":[],\"c\":{\"d\":[]}}");
  }

  @Test
  public void testDeeplyNested() throws Exception {
    testRoundTrip("{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":\"deep\"}}}}}}");
  }

  @Test
  public void testMixedArray() throws Exception {
    testRoundTrip("[1,\"two\",true,null,{\"key\":\"value\"},[1,2,3]]");
  }

  @Test
  public void testSpecialCharacters() throws Exception {
    testRoundTrip("{\"special\":\"line1\\nline2\\ttab\\\"quote\\\\\"}");
  }

  @Test
  public void testUnicode() throws Exception {
    testRoundTrip("{\"unicode\":\"Hello, 世界! 🌍\"}");
  }

  @Test
  public void testLargeNumber() throws Exception {
    testRoundTrip("{\"bigInt\":9999999999999999999,\"bigDec\":123.456789012345678901234567890}");
  }

  @Test
  public void testNegativeNumbers() throws Exception {
    testRoundTrip("{\"negative\":-42,\"negFloat\":-3.14}");
  }

  @Test
  public void testScientificNotation() throws Exception {
    testRoundTrip("{\"sci1\":1.23e10,\"sci2\":1.23E-10}");
  }

  // ==================== Skip-Root Edge Case Tests ====================

  @Test
  public void testSkipRootEmptyObject() throws Exception {
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx()) {
      // First insert a root array so we can insert under it
      try (final var parser = JacksonJsonShredder.createStringParser("[1]")) {
        trx.insertSubtreeAsFirstChild(parser);
      }

      // Now insert an empty object as right sibling of the "1" value
      trx.moveTo(2);
      try (final var parser = JacksonJsonShredder.createStringParser("{}")) {
        trx.insertSubtreeAsRightSibling(parser);
      }

      trx.commit();
      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        JSONAssert.assertEquals("[1,{}]", writer.toString(), true);
      }
    }
  }

  @Test
  public void testSkipRootEmptyArray() throws Exception {
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx()) {
      // First insert a root array so we can insert under it
      try (final var parser = JacksonJsonShredder.createStringParser("[1]")) {
        trx.insertSubtreeAsFirstChild(parser);
      }

      // Now insert an empty array as right sibling of the "1" value
      trx.moveTo(2);
      try (final var parser = JacksonJsonShredder.createStringParser("[]")) {
        trx.insertSubtreeAsRightSibling(parser);
      }

      trx.commit();
      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        JSONAssert.assertEquals("[1,[]]", writer.toString(), true);
      }
    }
  }

  // ==================== UTF-8 Encoding Correctness Tests ====================

  @Test
  public void testAsciiOnlyStrings() throws Exception {
    testRoundTrip("{\"greeting\":\"Hello, World!\",\"path\":\"/usr/bin/env\"}");
  }

  @Test
  public void testMultibyteBmpCharacters() throws Exception {
    testRoundTrip("{\"french\":\"café\",\"japanese\":\"日本語\",\"german\":\"Ä Ö Ü ß\"}");
  }

  @Test
  public void testEmojiSurrogatePairs() throws Exception {
    testRoundTrip("{\"emoji\":\"Hello 😀🎉\",\"flags\":\"🇺🇸🇩🇪\"}");
  }

  @Test
  public void testEscapedUnicodeSequences() throws Exception {
    // Jackson decodes unicode escapes to char[] before we see them
    testRoundTrip("{\"accent\":\"caf\\u00e9\",\"smiley\":\"\\uD83D\\uDE00\"}");
  }

  @Test
  public void testMixedAsciiAndNonAscii() throws Exception {
    testRoundTrip("{\"mixed\":\"abc 日本 xyz 🎉 end\"}");
  }

  @Test
  public void testStringArrayValues() throws Exception {
    testRoundTrip("[\"ascii\",\"café\",\"日本語\",\"😀🎉\",\"mixed abc 日本 🌍\"]");
  }

  @Test
  public void testObjectRecordStringValues() throws Exception {
    testRoundTrip("{\"a\":{\"v\":\"café\"},\"b\":{\"v\":\"日本語\"},\"c\":{\"v\":\"😀\"}}");
  }

  @Test
  public void testEmptyString() throws Exception {
    testRoundTrip("{\"empty\":\"\"}");
  }

  // ==================== Performance Test ====================

  @Disabled("Manual performance test")
  @Test
  public void testPerformanceComparison() throws Exception {
    final var jsonPath = JSON.resolve("large-file.json");

    // Warm up
    for (int i = 0; i < 3; i++) {
      runGsonShredder(jsonPath);
      runJacksonShredder(jsonPath);
    }

    // Benchmark Gson
    long gsonTotal = 0;
    for (int i = 0; i < 5; i++) {
      JsonTestHelper.closeEverything();
      long start = System.nanoTime();
      runGsonShredder(jsonPath);
      gsonTotal += System.nanoTime() - start;
    }
    JsonTestHelper.closeEverything();

    // Benchmark Jackson
    long jacksonTotal = 0;
    for (int i = 0; i < 5; i++) {
      JsonTestHelper.closeEverything();
      long start = System.nanoTime();
      runJacksonShredder(jsonPath);
      jacksonTotal += System.nanoTime() - start;
    }

    logger.info("Gson average: " + (gsonTotal / 5_000_000) + " ms");
    logger.info("Jackson average: " + (jacksonTotal / 5_000_000) + " ms");
    logger.info("Speedup: " + String.format("%.2fx", (double) gsonTotal / jacksonTotal));
  }

  @Disabled("Large file test - run manually")
  @Test
  public void testShredderAndTraverseChicago() {
    logger.info("start");
    final var jsonPath = JSON.resolve("cityofchicago.json");
    Databases.createJsonDatabase(new DatabaseConfiguration(PATHS.PATH1.getFile()));
    try (final var database = Databases.openJsonDatabase(PATHS.PATH1.getFile())) {
      createResourceWithJackson(jsonPath, database);
    }
  }

  @Disabled("Large file test - run manually")
  @Test
  public void testShredderAndTraverseChicagoAsyncAutoCommit() {
    logger.info("start async auto-commit Chicago test");
    final var jsonPath = JSON.resolve("cityofchicago.json");
    Databases.createJsonDatabase(new DatabaseConfiguration(PATHS.PATH1.getFile()));
    try (final var database = Databases.openJsonDatabase(PATHS.PATH1.getFile())) {
      createResourceWithJacksonAsync(jsonPath, database);
    }
    logger.info("async auto-commit Chicago test done");
  }

  private void createResourceWithJacksonAsync(Path jsonPath, Database<JsonResourceSession> database) {
    var startNanos = System.nanoTime();
    database.createResource(ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE)
                                                 .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                 .buildPathSummary(true)
                                                 .storeDiffs(true)
                                                 .storeNodeHistory(false)
                                                 .storeChildCount(true)
                                                 .hashType(HashType.ROLLING)
                                                 .useTextCompression(false)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .useDeweyIDs(false)
                                                 .byteHandlerPipeline(new ByteHandlerPipeline(new FFILz4Compressor()))
                                                 .build());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx((262_144 << 4) + 262_144, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH);
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      trx.insertSubtreeAsFirstChild(parser, JsonNodeTrx.Commit.NO);
      trx.commit();
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    logger.info(" done [" + TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startNanos) + "s].");
  }

  private void createResourceWithJackson(Path jsonPath, Database<JsonResourceSession> database) {
    var startNanos = System.nanoTime();
    database.createResource(ResourceConfiguration.newBuilder(JsonTestHelper.RESOURCE)
                                                 .versioningApproach(VersioningType.SLIDING_SNAPSHOT)
                                                 .buildPathSummary(true)
                                                 .storeDiffs(true)
                                                 .storeNodeHistory(false)
                                                 .storeChildCount(true)
                                                 .hashType(HashType.ROLLING)
                                                 .useTextCompression(false)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .useDeweyIDs(false)
                                                 .byteHandlerPipeline(new ByteHandlerPipeline(new FFILz4Compressor()))
                                                 .build());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx((262_144 << 4) + 262_144);
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      trx.insertSubtreeAsFirstChild(parser);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }

    logger.info(" done [" + TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startNanos) + "s].");
  }

  // ==================== Helper Methods ====================

  private void runGsonShredder(Path jsonPath) {
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx()) {
      final var shredder = new JsonShredder.Builder(trx, JsonShredder.createFileReader(jsonPath),
          InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();
    }
  }

  private void runJacksonShredder(Path jsonPath) throws Exception {
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath)) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();
    }
  }

  private void testRoundTrip(String json) throws Exception {
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createStringParser(json)) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();

      try (final Writer writer = new StringWriter()) {
        final var serializer = new JsonSerializer.Builder(manager, writer).build();
        serializer.call();
        JSONAssert.assertEquals(json, writer.toString(), true);
      }
    }
  }

  private void testStringComparison(String jsonFile) throws Exception {
    final var jsonPath = JSON.resolve(jsonFile);
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath);
        final Writer writer = new StringWriter()) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();
      final var serializer = new JsonSerializer.Builder(manager, writer).build();
      serializer.call();
      final var expected = Files.readString(jsonPath, StandardCharsets.UTF_8);
      final var actual = writer.toString();
      assertEquals(expected, actual);
    }
  }

  /** What a load of texts allocates does not depend on whether the first one is the longest. */
  @Test
  public void aTextAsLongAsTheOneBeforeTakesNoNewBuffer() throws Exception {
    final int texts = 2_000;
    final int length = 3_000;
    loadedBytes("\u00E9".repeat(length), texts, length);
    final long afterALongerOne = loadedBytes("\u00E9".repeat(length + 1), texts, length);
    final long afterOneAsLong = loadedBytes("\u00E9".repeat(length), texts, length);
    final long buffers = 3L * length * texts;
    assertTrue(afterOneAsLong - afterALongerOne < buffers / 2,
        () -> afterOneAsLong + " bytes allocated, against " + afterALongerOne);
  }

  /** Allocation of this thread for a load of {@code first} and {@code texts} texts behind it. */
  private static long loadedBytes(final String first, final int texts, final int length) throws Exception {
    JsonTestHelper.deleteEverything();
    final String text = ",\"" + "\u00E9".repeat(length) + '"';
    final String json = "[\"" + first + '"' + text.repeat(texts) + "]";
    final ThreadMXBean counter = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var session = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var writer = session.beginNodeTrx();
        final var parser = JacksonJsonShredder.createStringParser(json)) {
      final var shredder = new JacksonJsonShredder.Builder(writer, parser, InsertPosition.AS_FIRST_CHILD).build();
      final long before = counter.getCurrentThreadAllocatedBytes();
      shredder.call();
      final long allocated = counter.getCurrentThreadAllocatedBytes() - before;
      writer.rollback();
      return allocated;
    }
  }

  private void test(String jsonFile) throws Exception {
    final var jsonPath = JSON.resolve(jsonFile);
    final var database = JsonTestHelper.getDatabase(PATHS.PATH1.getFile());
    try (final var manager = database.beginResourceSession(JsonTestHelper.RESOURCE);
        final var trx = manager.beginNodeTrx();
        final var parser = JacksonJsonShredder.createFileParser(jsonPath);
        final Writer writer = new StringWriter()) {
      final var shredder =
          new JacksonJsonShredder.Builder(trx, parser, InsertPosition.AS_FIRST_CHILD).commitAfterwards().build();
      shredder.call();
      final var serializer = new JsonSerializer.Builder(manager, writer).build();
      serializer.call();
      final var expected = Files.readString(jsonPath, StandardCharsets.UTF_8);
      final var actual = writer.toString();
      JSONAssert.assertEquals(expected, actual, true);
    }
  }
}
