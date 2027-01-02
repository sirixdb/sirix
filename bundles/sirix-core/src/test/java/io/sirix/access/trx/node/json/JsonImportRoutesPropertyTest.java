/*
 * Copyright (c) 2026, SirixDB. All rights reserved.
 */
package io.sirix.access.trx.node.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.service.json.shredder.JacksonJsonShredder;
import io.sirix.service.json.shredder.JsonPartitioner;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import io.sirix.utils.Utf8;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import net.jqwik.api.ForAll;
import net.jqwik.api.Label;
import net.jqwik.api.Property;
import net.jqwik.api.ShrinkingMode;
import net.jqwik.api.lifecycle.AfterContainer;
import net.jqwik.api.lifecycle.BeforeContainer;
import net.jqwik.api.statistics.Statistics;
import net.jqwik.api.statistics.StatisticsCollector;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/**
 * TXN-922: every import takes the same texts, and stores the same document for them. What a text is
 * says {@link Rfc8259}, a reader of its own that is written from the grammar.
 */
@Verifies("TXN-922")
public final class JsonImportRoutesPropertyTest {

  /** One way to import a text into an empty resource. */
  @FunctionalInterface
  private interface Route {
    void load(JsonNodeTrx writer, byte[] text) throws IOException;
  }

  private static Path directory;
  private static Database<JsonResourceSession> database;
  private static JsonResourceSession session;

  @BeforeAll
  @BeforeContainer
  static void open() throws IOException {
    if (database != null) {
      return;
    }
    directory = Files.createTempDirectory("sirix-import-routes-");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory.resolve("d")));
    database = Databases.openJsonDatabase(directory.resolve("d"));
    // What the bulk imports ask for.
    database.createResource(
        ResourceConfiguration.newBuilder("r").hashType(HashType.NONE).storeNodeHistory(false).build());
    session = database.beginResourceSession("r");
  }

  @AfterAll
  @AfterContainer
  static void close() throws IOException {
    if (database == null) {
      return;
    }
    session.close();
    database.close();
    Databases.removeDatabase(directory.resolve("d"));
    Files.deleteIfExists(directory.resolve("input.json"));
    Files.delete(directory);
    database = null;
  }

  private static Map<String, Route> routes() {
    final Map<String, Route> routes = new LinkedHashMap<>();
    routes.put("a file", (writer, text) -> {
      try (var reader = JsonShredder.createFileReader(file(text))) {
        writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
      }
    });
    routes.put("a reader of the caller", (writer, text) -> {
      try (var reader = new JsonReader(Utf8.reader(new ByteArrayInputStream(text)))) {
        reader.setStrictness(Strictness.LENIENT);
        writer.insertSubtreeAsFirstChild(reader, JsonNodeTrx.Commit.NO);
      }
    });
    routes.put("Jackson, a file", (writer, text) -> {
      try (var parser = JacksonJsonShredder.createFileParser(file(text))) {
        writer.insertSubtreeAsFirstChild(parser, JsonNodeTrx.Commit.NO);
      }
    });
    routes.put("Jackson, a stream", (writer, text) -> {
      try (var parser = JacksonJsonShredder.createInputStreamParser(new ByteArrayInputStream(text))) {
        writer.insertSubtreeAsLastChild(parser, JsonNodeTrx.Commit.NO);
      }
    });
    routes.put("Jackson, a reader", (writer, text) -> {
      try (var parser = JacksonJsonShredder.createReaderParser(Utf8.reader(new ByteArrayInputStream(text)))) {
        writer.insertSubtreeAsFirstChild(parser, JsonNodeTrx.Commit.NO);
      }
    });
    routes.put("the bulk assembler",
        (writer, text) -> BulkJsonTreeAssembler.assemble(writer, Utf8.reader(new ByteArrayInputStream(text))));
    routes.put("the parallel import",
        (writer, text) -> ParallelBulkJsonImporter.assemble(writer, new ByteArrayInputStream(text)));
    routes.put("the parallel import of a reader",
        (writer, text) -> ParallelBulkJsonImporter.assemble(writer, Utf8.reader(new ByteArrayInputStream(text)), 1, 1));
    return routes;
  }

  private static Path file(final byte[] text) throws IOException {
    return Files.write(directory.resolve("input.json"), text);
  }

  /** Every rule of the grammar and every limit, kept and broken. */
  public static List<String> texts() {
    final List<String> texts = new ArrayList<>(List.of("[]", "{}", " [ ] ", "[1]\n", "\t{\"a\" : [ 1 , {} ] }\r\n", "",
        " ", "1", "\"a\"", "null", " -2.50e1 ", "true\n", "false", "\"\"", "\ufeff7", "01", "1.", "-", "tru", "TRUE",
        "nullx", "'a'", "\"a", "\"\t\"", "a", "1 2", "1,", "1,2", "1]", "null{}", "\"a\"\"b\"", "true[1]", ",1", ":1",
        "// 1", "[", "]", "{", "}", "[]]", "[[]", "{}}", "{\"a\":{}", "[}", "{]", "[1}", "{\"a\":1]", "[[1]}",
        "[{\"a\":1]]", "[{\"a\":}]", "[1][2]", "[1]x", "[1] x", "[1],", "[1],[2]", "[1]:", "{}{}", "{}1", "{\"a\":1},",
        "[,]", "[,1]", "[1,]", "[1,,2]", "[1 2]", "[1:2]", "[:1]", "[1:]", "[\"a\":1]", "{\"a\"}", "{\"a\",1}",
        "{\"a\" 1}", "{\"a\"::1}", "{\"a\":,}", "{,}", "{\"a\":1,}", "{,\"a\":1}", "{\"a\":1,,\"b\":2}",
        "{\"a\":1 \"b\":2}", "{\"a\":1:\"b\":2}", "{\"a\":1;\"b\":2}", "{1:2}", "{a:1}", "{'a':1}", "['a']", "{[]:1}",
        "{\"a\":1,2}", "{\"a\":1,\"b\"}", "{\"a\":1,{}}", "{\"a\":\"b\":1}", "{null:1}", "{{}:1}", "{\"\":1}", "[\"\"]",
        "[01]", "[-01]", "[00]", "[0]", "[-0]", "[-0.0]", "[0.10]", "[1.]", "[.5]", "[-.5]", "[+1]", "[-]", "[--1]",
        "[1-1]", "[1e]", "[1e+]", "[1E-]", "[1e5]", "[1E+05]", "[1.5e-3]", "[1.e5]", "[1e1.5]", "[1e1e1]", "[1.2.3]",
        "[0e0]", "[0x10]", "[1f]", "[1_0]", "[1x]", "[NaN]", "[Infinity]", "[-Infinity]", "[1e400]", "[-1e-400]",
        "[1e2147483647]", "[1e-2147483647]", "[9223372036854775807]", "[-9223372036854775808]", "[9223372036854775808]",
        "[1\u0661]", "[\u0661]", "[true,false,null]", "[TRUE]", "[True]", "[Null]", "[tru]", "[truex]", "[true1]",
        "[true false]", "[nul]", "[nulll]", "[\"\\\"\\\\\\/\\b\\f\\n\\r\\t\\u00e9\\uD83D\\uDE00\"]", "[\"\\'\"]",
        "[\"\\x\"]", "[\"\\\n\"]", "[\"\\u12\"]", "[\"\\u12g4\"]", "[\"\\u+123\"]", "[\"\\u\u0661\u0661\u0661\u0661\"]",
        "{\"\\u0661\":1,\"\\u+123\":1}", "{\"\\x\":1}", "{\"\\'\":1}", "[\"\\uD800\"]", "{\"\\uD800\":1}", "[\"a]",
        "[\"a\\\"]", "{\"a\\\":1}", "[\"\t\"]", "[\"\n\"]", "[\"\u0000\"]", "{\"\t\":1}", "[\"\u007f\u0085\u2028\"]",
        "[1]\u0000", "[1]\u00a0", "\u00a0[1]", "[\u00a01]", "[1]\f", "[1\u000b]", "[\u2028]", "[1\u0000]",
        "[\"a\"\u0000]", "[\"a\"\u0001]", "[[1]\u001f]", "[\u0000]", "[\u00001]", "[1,\u00002]", "[1\u0000,2]",
        "{\"a\"\u0000:1}", "{\"a\":1\u0000}", "{\u0000}", "1\u0000", "\u00001", "\ufeff[1]", "\ufeff {}",
        "\ufeff\ufeff[1]", " \ufeff[1]", "[1]\ufeff", "[\ufeff1]", "\ufeff", "/**/[1]", "[1]//", "[1 /* */]", "#\n[1]",
        "[1]#", ")]}'\n[1]", "[1]\n[2]", "[1]\n\n", "[a]", "[\"a\" \"b\"]", "[\"a\"\"b\"]", "[[] []]", "[[][]]",
        "[{}{}]", "[{},{},]", "[[],,[]]", "[1;2]", "{\"a\"=1}", "{\"a\"=>1}", "{\"a\":{\"b\":}}", "{\"a\":[}",
        "{\"a\":[1}"));
    for (final int depth : new int[] {254, 255, 256, 300}) {
      texts.add("[".repeat(depth) + "]".repeat(depth));
      texts.add("{\"a\":".repeat(depth - 1) + "{}" + "}".repeat(depth - 1));
      texts.add("[1," + "[{\"a\":".repeat(depth / 2) + "1" + "}]".repeat(depth / 2) + "]");
    }
    for (final int length : new int[] {1000, 1001, 1022, 1023, 1024, 5000}) {
      texts.add("[" + "7".repeat(length) + "]");
      texts.add("{\"a\":-" + "7".repeat(length - 1) + "}");
      texts.add("[1,0." + "3".repeat(length - 2) + ",1]");
      texts.add("[0." + "3".repeat(length - 4) + "e5]");
      texts.add("-" + "7".repeat(length - 1));
    }
    texts.add("[\"" + "x".repeat(300_000) + "\"]");
    texts.add("{\"" + "x".repeat(70_000) + "\":1}");
    return texts;
  }

  @ParameterizedTest
  @MethodSource("texts")
  void everyImportDecidesTheSame(final String text) throws IOException {
    check(text.getBytes(StandardCharsets.UTF_8));
  }

  @Property(tries = 400, shrinking = ShrinkingMode.BOUNDED)
  @Label("every import takes the same texts and stores the same document, for valid and for damaged texts")
  void everyImportDecidesTheSameForRandomTexts(@ForAll final long seed) throws IOException {
    final StatisticsCollector kinds = Statistics.label("the texts");
    final Random random = new Random(seed);
    final StringBuilder text = new StringBuilder();
    appendDocument(text, random, 3);
    if (random.nextInt(3) != 0) {
      for (int i = random.nextInt(2); i >= 0; i--) {
        damage(text, random);
      }
    }
    final byte[] bytes = text.toString().getBytes(StandardCharsets.UTF_8);
    if (random.nextInt(20) == 0) {
      bytes[random.nextInt(bytes.length)] = (byte) random.nextInt(256);
    }
    kinds.collect(check(bytes)
        ? "JSON"
        : "no JSON");
    kinds.coverage(all -> {
      all.check("JSON").percentage(share -> share > 20);
      all.check("no JSON").percentage(share -> share > 20);
    });
  }

  /**
   * The parallel import cuts its input by reads, by the size of a chunk and by the number of records
   * in one.
   */
  @Property(tries = 60, shrinking = ShrinkingMode.BOUNDED)
  @Label("the cuts of an import decide nothing: reads, buffers, chunks and partitions of every size")
  void noCutDecides(@ForAll final long seed) throws IOException {
    final Random random = new Random(seed);
    final StringBuilder text = new StringBuilder();
    appendDocument(text, random, 2);
    if (random.nextInt(3) != 0) {
      damage(text, random);
    }
    checkEveryCut(text.toString());
  }

  static List<String> shortTexts() {
    return texts().stream().filter(text -> text.length() < 60).toList();
  }

  @ParameterizedTest
  @MethodSource("shortTexts")
  void noCutDecidesForOneText(final String text) throws IOException {
    checkEveryCut(text);
  }

  private static void checkEveryCut(final String damaged) throws IOException {
    final byte[] bytes = damaged.getBytes(StandardCharsets.UTF_8);
    // Half a surrogate pair became a question mark.
    final String text = new String(bytes, StandardCharsets.UTF_8);
    final String expected = Rfc8259.read(bytes);
    for (int cut = 0; cut <= bytes.length; cut++) {
      final int first = cut;
      check("the first read has " + cut + " bytes", text, expected,
          writer -> ParallelBulkJsonImporter.assembleBytes(writer, new CutStream(bytes, first), 1 << 20, 1));
      check("chunks of " + (cut + 1) + " bytes", text, expected,
          writer -> ParallelBulkJsonImporter.assembleBytes(writer, new ByteArrayInputStream(bytes), first + 1, 2));
    }
    check("reads of one byte", text, expected,
        writer -> ParallelBulkJsonImporter.assembleBytes(writer, new CutStream(bytes, -1), 1, 2));
    if (expected != null || !text.contains("\ufeff")) {
      check("a buffer of 16 chars", text, expected,
          writer -> BulkJsonTreeAssembler.assemble(writer,
              new BulkJsonScanner(new StringReader(text.startsWith("\ufeff")
                  ? text.substring(1)
                  : text), 16)));
    }
  }

  @FunctionalInterface
  private interface Load {
    void load(JsonNodeTrx writer) throws IOException;
  }

  /** Whether the text is JSON, after every route has said the same. */
  private static boolean check(final byte[] text) throws IOException {
    final String expected = Rfc8259.read(text);
    final String shown = new String(text, StandardCharsets.UTF_8);
    for (final var route : routes().entrySet()) {
      check(route.getKey(), shown, expected, writer -> route.getValue().load(writer, text));
    }
    // A new version is refused by this question, before anything is opened.
    if (Arrays.equals(shown.getBytes(StandardCharsets.UTF_8), text)) {
      // Half a surrogate pair is JSON that has no stored form, and is refused when it is stored.
      if (expected != null || !shown.contains("\\uD800")) {
        assertEquals(expected != null, JsonFMSEImport.isOneJsonValue(shown), () -> "a new version: " + show(shown));
      }
    }
    checkPartitions(text, shown, expected);
    return expected != null;
  }

  private static void check(final String route, final String text, final @Nullable String expected, final Load load) {
    final String message = route + ": " + show(text);
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      String stored = null;
      RuntimeException refusal = null;
      try {
        load.load(writer);
        stored = print(writer);
      } catch (final IOException | RuntimeException e) {
        refusal = new RuntimeException(e);
        requireNothingToCommit(writer, message);
      } finally {
        // Also if what is stored is no document at all: a transaction with changes does not close.
        writer.rollback();
      }
      if (expected == null) {
        assertNull(stored, message);
      } else if (stored == null) {
        throw new AssertionError("refused by " + message + ": " + refusal, refusal);
      } else {
        assertEquals(expected, stored, message);
      }
    }
    assertEquals(0, session.getMostRecentRevisionNumber());
  }

  /** A refused import leaves no part of its document that a commit would keep. */
  private static void requireNothingToCommit(final JsonNodeTrx writer, final String message) {
    try {
      writer.moveToDocumentRoot();
      if (!writer.hasFirstChild()) {
        return;
      }
      writer.commit();
    } catch (final RuntimeException _) {
      return;
    }
    throw new AssertionError("committed what is left of a refused document: " + message);
  }

  /**
   * An array that is split between resources: the elements of all parts, in their order, are the
   * array.
   */
  private static void checkPartitions(final byte[] bytes, final String text, final @Nullable String expected)
      throws IOException {
    if (!text.matches("(?s)\ufeff?[ \\t\\r\\n]*\\[.*")) {
      return;
    }
    final Path file = file(bytes);
    for (int parts = 1; parts <= 4; parts++) {
      final StringBuilder stored = new StringBuilder("[");
      boolean isRefused = false;
      try {
        for (final var reader : JsonPartitioner.plan(file, parts, JsonPartitioner.Format.ARRAY, 0, null).readers()) {
          try (var part = reader.call(); var writer = session.beginNodeTrx()) {
            try {
              writer.insertSubtreeAsFirstChild(part, JsonNodeTrx.Commit.NO);
              final String elements = print(writer);
              if (stored.length() > 1 && elements.length() > 2) {
                stored.append(',');
              }
              stored.append(elements, 1, elements.length() - 1);
            } finally {
              writer.rollback();
            }
          }
        }
      } catch (final Exception _) {
        isRefused = true;
      }
      assertEquals(expected, isRefused
          ? null
          : stored.append(']').toString(), parts + " parts: " + show(text));
    }
  }

  /** The text with every character that a log hides or replaces written as an escape. */
  private static String show(final String text) {
    final StringBuilder out = new StringBuilder();
    for (int i = 0; i < Math.min(text.length(), 200); i++) {
      final char character = text.charAt(i);
      out.append(character >= ' ' && character < 0x7F
          ? String.valueOf(character)
          : String.format("<%04x>", (int) character));
    }
    return text.length() > 200
        ? out.substring(0, 60) + "… (" + text.length() + " chars)"
        : out.toString();
  }

  /** The document of the transaction, read with its cursor. */
  /** The one document below the root, without blanks. */
  static String print(final JsonNodeTrx writer) {
    final StringBuilder out = new StringBuilder();
    writer.moveToDocumentRoot();
    assertTrue(writer.moveToFirstChild(), "a document");
    print(writer, out);
    assertEquals(false, writer.hasRightSibling(), "one document");
    return out.toString();
  }

  private static void print(final JsonNodeTrx writer, final StringBuilder out) {
    if (writer.getName() != null) {
      Rfc8259.appendText(out, writer.getName().getLocalName());
      out.append(':');
    }
    switch (writer.getKind()) {
      case OBJECT, OBJECT_NAMED_OBJECT, ARRAY, OBJECT_NAMED_ARRAY -> {
        final boolean isObject = writer.isObject();
        out.append(isObject
            ? '{'
            : '[');
        final long container = writer.getNodeKey();
        final long count = writer.getChildCount();
        long seen = 0;
        if (writer.moveToFirstChild()) {
          do {
            if (seen++ > 0) {
              out.append(',');
            }
            print(writer, out);
          } while (writer.moveToRightSibling());
        }
        assertEquals(count, seen, "children");
        writer.moveTo(container);
        out.append(isObject
            ? '}'
            : ']');
      }
      case STRING_VALUE, OBJECT_NAMED_STRING -> Rfc8259.appendText(out, writer.getValue());
      case NUMBER_VALUE, OBJECT_NAMED_NUMBER ->
        Rfc8259.appendNumber(out, new BigDecimal(writer.getNumberValue().toString()));
      case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> out.append(writer.getBooleanValue());
      case NULL_VALUE, OBJECT_NAMED_NULL -> out.append("null");
      default -> throw new AssertionError(writer.getKind());
    }
  }

  // ------------------------------------------------------------------------------- the texts

  private static final String[] SCALARS = {"0", "-1", "12", "1.50", "-0", "2e3", "\"\"", "\"a\"", "\"\\u00e9\\n\"",
      "\"\u00e9\ud83d\ude00\"", "\"],{\"", "\"a:\"", "\"\\\\\"", "\"\\\"\"", "true", "false", "null"};
  private static final String[] NAMES = {"\"a\"", "\"b\"", "\"\"", "\"\\u0061\"", "\"{\"", "\"\u00e9\"", "\"\\\"\""};
  private static final String[] INSERTIONS =
      {",", ":", "[", "]", "{", "}", "\"", "\\", "0", "1", "-", "+", ".", "e", "E", "/", "//", "#", "'", "t", "null",
          "\t", "\n", " ", "\u0000", "\ufeff", "\u00a0", ",,", "[]", "{}", "\u0001", "\\u12", "x"};

  private static void appendDocument(final StringBuilder out, final Random random, final int depth) {
    if (random.nextInt(8) == 0) {
      appendBlanks(out, random);
      out.append(SCALARS[random.nextInt(SCALARS.length)]);
      appendBlanks(out, random);
    } else {
      appendContainer(out, random, depth);
    }
  }

  private static void appendContainer(final StringBuilder out, final Random random, final int depth) {
    appendBlanks(out, random);
    final boolean isObject = random.nextInt(3) == 0;
    out.append(isObject
        ? '{'
        : '[');
    final int size = random.nextInt(4);
    for (int i = 0; i < size; i++) {
      if (i > 0) {
        out.append(',');
      }
      appendBlanks(out, random);
      if (isObject) {
        out.append(NAMES[random.nextInt(NAMES.length)]);
        appendBlanks(out, random);
        out.append(':');
        appendBlanks(out, random);
      }
      if (depth > 0 && random.nextInt(2) == 0) {
        appendContainer(out, random, depth - 1);
      } else {
        out.append(SCALARS[random.nextInt(SCALARS.length)]);
      }
      appendBlanks(out, random);
    }
    if (size == 0) {
      appendBlanks(out, random);
    }
    out.append(isObject
        ? '}'
        : ']');
    appendBlanks(out, random);
  }

  private static void appendBlanks(final StringBuilder out, final Random random) {
    if (random.nextInt(4) == 0) {
      out.append(" \t\r\n".charAt(random.nextInt(4)));
    }
  }

  private static void damage(final StringBuilder text, final Random random) {
    final int at = random.nextInt(text.length());
    switch (random.nextInt(4)) {
      case 0 -> text.deleteCharAt(at);
      case 1 -> text.insert(at, INSERTIONS[random.nextInt(INSERTIONS.length)]);
      case 2 -> text.append(INSERTIONS[random.nextInt(INSERTIONS.length)]);
      default -> text.replace(at, at + 1, INSERTIONS[random.nextInt(INSERTIONS.length)]);
    }
    if (text.isEmpty()) {
      text.append(' ');
    }
  }

  /** Gives a number of bytes first, then the others; or one byte for each read. */
  private static final class CutStream extends InputStream {
    private final byte[] bytes;
    private final int cut;
    private int position;

    CutStream(final byte[] bytes, final int cut) {
      this.bytes = bytes;
      this.cut = cut;
    }

    @Override
    public int read() {
      return position == bytes.length
          ? -1
          : bytes[position++] & 0xFF;
    }

    @Override
    public int read(final byte[] target, final int offset, final int length) {
      if (position == bytes.length) {
        return -1;
      }
      final int end = cut < 0
          ? position + 1
          : position < cut
              ? cut
              : bytes.length;
      final int count = Math.min(length, end - position);
      System.arraycopy(bytes, position, target, offset, count);
      position += count;
      return count;
    }
  }
}
