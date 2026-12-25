package io.sirix.transfer;

import io.sirix.access.trx.node.HashType;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.axis.DescendantAxis;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.sirix.transfer.TransferTestSupport.ADA;
import static io.sirix.transfer.TransferTestSupport.RESOURCE;
import static io.sirix.transfer.TransferTestSupport.export;
import static io.sirix.transfer.TransferTestSupport.insert;
import static io.sirix.transfer.TransferTestSupport.lines;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.message;
import static io.sirix.transfer.TransferTestSupport.settings;
import static io.sirix.transfer.TransferTestSupport.sha256;
import static io.sirix.transfer.TransferTestSupport.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The exported form read without SirixDB, and as it is written down in the specification. */
@Verifies("FMT-601")
class ExportedFormConformanceTest {

  @TempDir
  Path directory;

  @Provide
  Arbitrary<RandomHistory> histories() {
    return RandomHistory.histories();
  }

  @Property(tries = 60)
  void aReaderWithoutSirixRebuildsEveryRevision(@ForAll("histories") final RandomHistory history) throws IOException {
    final Path random = Files.createTempDirectory("sirix-form-");
    try {
      final Path source = random.resolve("source");
      final List<String> model = history.write(source);
      final List<PlainReader.Revision> read = PlainReader.revisions(export(source), RandomHistory.RESOURCE);
      assertEquals(model, read.stream().map(PlainReader.Revision::document).toList());
      try (var database = Databases.openJsonDatabase(source);
          var session = database.beginResourceSession(RandomHistory.RESOURCE)) {
        for (final var info : session.getHistory()) {
          final PlainReader.Revision revision = read.get(info.getRevision());
          assertEquals(info.getRevisionTimestamp(), revision.committed());
          assertEquals(info.getUser().getName() + " " + info.getUser().getId(), revision.author());
          assertEquals(info.getCommitMessage().orElse(""), revision.message() == null
              ? ""
              : revision.message());
        }
      }
    } finally {
      TransferTestSupport.delete(random);
    }
  }

  @Test
  void theFormOfASmallHistoryIsTheOneTheSpecificationShows() throws IOException {
    final Path source = write(directory.resolve("source"),
        settings().hashType(HashType.NONE).useDeweyIDs(true).storeNodeHistory(true).storeDiffs(false),
        insert("{\"a\":[1,true],\"b\":\"x\\u0001\\\"\\\\é\"}"), (writer, _) -> {
          writer.moveTo(3);
          writer.remove();
        });

    final List<String> lines = lines(export(source));

    assertEquals("{\"sirixExport\":1,\"databaseType\":\"JSON\"}", lines.getFirst());
    assertTrue(lines.get(2).startsWith("{\"revision\":0,\"committed\":\""));
    assertTrue(lines.get(2)
                    .endsWith("Z\",\"author\":{\"name\":\"ada\",\"id\":\"" + ADA.getId()
                        + "\"},\"maxNodeKey\":0,\"maxPathKey\":0}"));
    final List<String> content = new ArrayList<>(lines.subList(4, lines.size()));
    content.replaceAll(line -> line.replaceAll("\"sha256\":\"[0-9a-f]{64}\"", "\"sha256\":\"…\"")
                                   .replaceAll("\"committed\":\"[^\"]+Z\"", "\"committed\":\"…\""));
    assertEquals(
        """
            {"revision":1,"committed":"…","author":{"name":"ada","id":"00000000-0000-0000-0000-0000000000ad"},"message":"commit 1","maxNodeKey":5,"maxPathKey":3}
            {"path":0,"kind":"document","first":3,"children":2}
            {"path":1,"kind":"field","name":"a","nameKey":97,"parent":0,"left":3,"first":2,"children":1,"descendants":1,"level":1,"references":1,"modified":1}
            {"path":2,"kind":"array","name":"__array__","nameKey":1714299929,"parent":1,"level":2,"references":1,"modified":1}
            {"path":3,"kind":"field","name":"b","nameKey":98,"parent":0,"right":1,"level":1,"references":1,"modified":1}
            {"node":0,"kind":"document","first":1,"last":1,"children":1,"descendants":5,"path":0,"previous":0,"modified":0,"dewey":"1"}
            {"node":1,"kind":"object","parent":0,"first":2,"last":5,"children":2,"descendants":4,"modified":1,"dewey":"1.17"}
            {"node":2,"kind":"array","name":"a","nameKey":97,"parent":1,"right":5,"first":3,"last":4,"children":2,"descendants":2,"path":2,"modified":1,"dewey":"1.17.17"}
            {"node":3,"kind":"number","parent":2,"right":4,"modified":1,"dewey":"1.17.17.17","value":1,"type":"int"}
            {"node":4,"kind":"boolean","parent":2,"left":3,"modified":1,"dewey":"1.17.17.33","value":true}
            {"node":5,"kind":"string","name":"b","nameKey":98,"parent":1,"left":2,"path":3,"modified":1,"dewey":"1.17.33","value":"x\\u0001\\"\\\\é"}
            {"history":1,"keep":0,"add":[1]}
            {"history":2,"keep":0,"add":[1]}
            {"history":3,"keep":0,"add":[1]}
            {"history":4,"keep":0,"add":[1]}
            {"history":5,"keep":0,"add":[1]}
            {"check":20,"sha256":"…"}
            {"revision":2,"committed":"…","author":{"name":"ada","id":"00000000-0000-0000-0000-0000000000ad"},"message":"commit 2","maxNodeKey":5,"maxPathKey":3}
            {"node":0,"kind":"document","first":1,"last":1,"children":1,"descendants":4,"path":0,"previous":0,"modified":0,"dewey":"1"}
            {"node":1,"kind":"object","parent":0,"first":2,"last":5,"children":2,"descendants":3,"modified":1,"dewey":"1.17"}
            {"node":2,"kind":"array","name":"a","nameKey":97,"parent":1,"right":5,"first":4,"last":4,"children":1,"descendants":1,"path":2,"previous":1,"modified":2,"dewey":"1.17.17"}
            {"removed":3}
            {"node":4,"kind":"boolean","parent":2,"previous":1,"modified":2,"dewey":"1.17.17.33","value":true}
            {"history":3,"keep":1,"add":[2]}
            {"check":28,"sha256":"…"}
            {"end":29,"sha256":"…"}
            """,
        String.join("\n", content) + "\n");
  }

  @Test
  void aNumberKeepsItsTypeItsDigitsAndItsScale() throws IOException {
    final List<Number> numbers = List.of(7, -7L, 0.1f, 0.1, 1.0E300, Float.MIN_VALUE, Double.NaN,
        Double.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY, -0.0, new BigInteger("-123456789012345678901234567890"),
        new BigDecimal("1.500"), new BigDecimal("1E+3"));
    final Path source = write(directory.resolve("source"), settings(), insert("[]"), (writer, _) -> {
      for (final Number number : numbers) {
        writer.moveToDocumentRoot();
        writer.moveToFirstChild();
        writer.insertNumberValueAsLastChild(number);
      }
    });

    final List<String> lines = lines(export(source));
    final List<String> values = lines.stream()
                                     .filter(line -> line.contains("\"kind\":\"number\""))
                                     .map(line -> line.substring(line.indexOf("\"value\"")))
                                     .toList();
    assertEquals(
        List.of("\"value\":7,\"type\":\"int\"}", "\"value\":-7,\"type\":\"long\"}", "\"value\":0.1,\"type\":\"float\"}",
            "\"value\":0.1,\"type\":\"double\"}", "\"value\":1.0E300,\"type\":\"double\"}",
            "\"value\":1.4E-45,\"type\":\"float\"}", "\"value\":\"NaN\",\"type\":\"double\"}",
            "\"value\":\"-Infinity\",\"type\":\"double\"}", "\"value\":\"Infinity\",\"type\":\"float\"}",
            "\"value\":-0.0,\"type\":\"double\"}", "\"value\":-123456789012345678901234567890,\"type\":\"integer\"}",
            "\"value\":1.500,\"type\":\"decimal\"}", "\"value\":1E+3,\"type\":\"decimal\"}"),
        values);

    load(export(source), directory.resolve("copy"));
    try (var database = Databases.openJsonDatabase(directory.resolve("copy"));
        var session = database.beginResourceSession(RESOURCE);
        var rtx = session.beginNodeReadOnlyTrx()) {
      final List<Number> read = new ArrayList<>();
      final var axis = new DescendantAxis(rtx);
      while (axis.hasNext()) {
        axis.nextLong();
        if (rtx.isNumberValue()) {
          read.add(rtx.getNumberValue());
        }
      }
      assertEquals(numbers, read);
    }
  }

  @Test
  void aLargeRevisionIsCheckedInBetween() throws IOException {
    final int elements = 10_000;
    final Path source = write(directory.resolve("source"), settings(), insert("[" + "0,".repeat(elements - 1) + "0]"));

    final byte[] export = export(source);

    assertEquals(elements + 1, PlainReader.revisions(export, RESOURCE).get(1).maxNodeKey());
    final List<String> lines = lines(export);
    int checks = 0;
    int bytes = 0;
    for (int i = 0; i < lines.size(); i++) {
      final String line = lines.get(i);
      if (line.startsWith("{\"check\"")) {
        // What `head -n <n> | sha256sum` prints.
        final byte[] head = new byte[bytes];
        System.arraycopy(export, 0, head, 0, bytes);
        assertEquals("{\"check\":" + i + ",\"sha256\":\"" + sha256(head) + "\"}", line);
        checks++;
      }
      bytes += line.length() + 1;
    }
    assertTrue(checks >= 2 + elements / 4096, "checks: " + checks);
    load(export, directory.resolve("copy"));
    assertArrayEquals(export, export(directory.resolve("copy")));
  }

  @Test
  void theEmptyFieldNameAndEveryCharacterSurvive() throws IOException {
    final var text = new StringBuilder();
    for (char c = 0; c < 0x300; c++) {
      text.append(c);
    }
    // The first and the last character of every length that UTF-8 has.
    text.append("\u07FF\u0800\u2028\uD7FF\uE000\uFFFD\uFFFF\uD800\uDC00\uD83D\uDE00\uDBFF\uDFFF");
    final Path source = write(directory.resolve("source"), settings(), insert("{\"\":1}"), (writer, _) -> {
      writer.moveTo(1);
      writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"text\":\"\"}"), JsonNodeTrx.Commit.NO,
          JsonNodeTrx.CheckParentNode.YES, JsonNodeTrx.SkipRootToken.YES);
      writer.setStringValue(text.toString());
    });

    final byte[] export = export(source);
    load(export, directory.resolve("copy"));

    assertArrayEquals(export, export(directory.resolve("copy")));
    final List<PlainReader.Revision> revisions = PlainReader.revisions(export, RESOURCE);
    assertEquals("{\"\":1}", revisions.get(1).document());
    assertEquals("{\"\":1,\"text\":" + PlainDocument.quoted(text.toString()) + "}", revisions.get(2).document());
  }

  @Test
  void aDatabaseWithoutResourcesHasAnExport() throws IOException {
    final Path source = directory.resolve("source");
    Databases.createJsonDatabase(new DatabaseConfiguration(source));
    final byte[] export = export(source);
    final String header = "{\"sirixExport\":1,\"databaseType\":\"JSON\"}";
    assertEquals(List.of(header, "{\"end\":1,\"sha256\":\"" + sha256((header + "\n").getBytes()) + "\"}"),
        lines(export));
    assertEquals(List.of(), load(export, directory.resolve("copy")));
    assertTrue(Databases.existsDatabase(directory.resolve("copy")));
  }

  @Test
  void aValueLongerThanEveryBufferSurvives() throws IOException {
    for (final int length : new int[] {1_000, 70_000, 400_000}) {
      final String text = "zwölf ".repeat(length / 6) + "x".repeat(length);
      final Path source = write(directory.resolve("source-" + length), settings(), insert("[\"" + text + "\",1]"));

      final byte[] export = export(source);
      load(export, directory.resolve("copy-" + length));

      assertArrayEquals(export, export(directory.resolve("copy-" + length)));
      assertEquals("[" + PlainDocument.quoted(text) + ",1]", PlainReader.revisions(export, RESOURCE).get(1).document());
    }
  }

  @Test
  void halfOfASurrogatePairIsNotWritten() throws IOException {
    for (final String half : List.of("\uD800", "\uDBFF", "\uDC00", "\uDFFF", "\uDC00\uD800")) {
      final var lines = new ExportLines(new ByteArrayOutputStream()).member("value");
      assertThrows(IllegalArgumentException.class, () -> lines.value("a" + half + "b"));
    }
  }
}
