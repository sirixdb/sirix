package io.sirix.transfer;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.sirix.transfer.TransferTestSupport.RESOURCE;
import static io.sirix.transfer.TransferTestSupport.export;
import static io.sirix.transfer.TransferTestSupport.insert;
import static io.sirix.transfer.TransferTestSupport.lines;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.sealed;
import static io.sirix.transfer.TransferTestSupport.settings;
import static io.sirix.transfer.TransferTestSupport.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** An export that is cut off, damaged or not valid is refused with its place and leaves nothing. */
@Verifies("FMT-601")
@Verifies("FMT-603")
class DamagedExportConformanceTest {

  @TempDir
  Path directory;

  private byte[] export;
  private List<String> lines;
  private int imports;

  @BeforeEach
  void write3Revisions() throws IOException {
    final Path source = write(directory.resolve("source"),
        settings().hashType(HashType.ROLLING).useDeweyIDs(true).storeNodeHistory(true),
        insert("{\"a\":[1,\"zwölf\"],\"b\":true}"), (writer, _) -> {
          writer.moveTo(2);
          writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"c\":null}"), JsonNodeTrx.Commit.NO);
          writer.moveTo(3);
          writer.setNumberValue(2);
        }, (writer, _) -> {
          writer.moveTo(4);
          writer.remove();
        });
    export = export(source);
    lines = lines(export);
  }

  @Test
  void theExportItselfIsComplete() throws IOException {
    assertEquals(List.of(new TransferredResource(RESOURCE, 3)), load(export, directory.resolve("copy")));
    assertArrayEquals(export, export(directory.resolve("copy")));
    assertArrayEquals(export, sealed(lines));
  }

  @Test
  void aCutBehindEveryLineIsRefusedWithItsPlace() throws IOException {
    int end = 0;
    for (int line = 0; line < lines.size(); line++) {
      final ExportRefusedException refusal = refuse(Arrays.copyOf(export, end));
      assertPlace(refusal, line + 1);
      assertTrue(refusal.getMessage().contains("cut off"), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("byte " + end), refusal.getMessage());
      end += lines.get(line).getBytes(StandardCharsets.UTF_8).length + 1;
    }
    assertEquals(export.length, end);
    // The line feed of the last line is part of the export.
    assertPlace(refuse(Arrays.copyOf(export, end - 1)), lines.size());
  }

  @Test
  void aCutInEveryLineIsRefusedWithItsPlace() throws IOException {
    int start = 0;
    for (int line = 0; line < lines.size(); line++) {
      final int length = lines.get(line).getBytes(StandardCharsets.UTF_8).length;
      assertPlace(refuse(Arrays.copyOf(export, start + length / 2)), line + 1);
      start += length + 1;
    }
  }

  @Test
  void aChangedByteInEveryLineIsRefusedWithItsPlace() throws IOException {
    int start = 0;
    for (int line = 0; line < lines.size(); line++) {
      final int length = lines.get(line).getBytes(StandardCharsets.UTF_8).length;
      for (final int offset : new int[] {0, length / 3, length / 2, length - 2, length}) {
        final byte[] damaged = export.clone();
        damaged[start + offset] ^= 1;
        assertPlace(refuse(damaged), line + 1);
      }
      start += length + 1;
    }
  }

  @Test
  void aLostRepeatedOrSwappedLineIsRefused() throws IOException {
    for (int line = 0; line < lines.size(); line++) {
      final List<String> lost = new ArrayList<>(lines);
      lost.remove(line);
      refuse(bytes(lost));
      final List<String> repeated = new ArrayList<>(lines);
      repeated.add(line, lines.get(line));
      refuse(bytes(repeated));
      if (line > 0) {
        final List<String> swapped = new ArrayList<>(lines);
        swapped.set(line, lines.get(line - 1));
        swapped.set(line - 1, lines.get(line));
        refuse(bytes(swapped));
      }
    }
  }

  @Test
  void bytesBehindTheEndAreRefused() throws IOException {
    for (final String more : List.of("\n", " ", "x", lines.getFirst() + "\n")) {
      final byte[] longer = Arrays.copyOf(export, export.length + more.length());
      System.arraycopy(more.getBytes(StandardCharsets.UTF_8), 0, longer, export.length, more.length());
      final ExportRefusedException refusal = refuse(longer);
      assertEquals(lines.size(), refusal.lastLine());
    }
  }

  /**
   * Content that the form does not allow, behind a digest that matches it. {@code match} chooses the
   * first line that contains it.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '\0', textBlock = """
      form version                   | {"sirixExport":1            | {"sirixExport":2
      type of the database           | "JSON"                      | "XML"
      unknown kind of line           | {"node":3                   | {"knot":3
      unknown member                 | {"node":3,"kind"            | {"node":3,"color":"red","kind"
      missing member                 | ,"maxNodeKey":5             |
      order of members               | "last":1,"children":1       | "children":1,"last":1
      white space                    | {"node":3,"kind"            | {"node":3, "kind"
      number with a leading zero     | {"node":3,"kind"            | {"node":03,"kind"
      negative zero                  | {"node":0,"kind"            | {"node":-0,"kind"
      fraction in a key              | {"node":3,"kind"            | {"node":3.0,"kind"
      absent value written out       | "last":5,"children":2       | "last":5,"left":-1,"children":2
      zero count written out         | "right":4,"modified"        | "right":4,"children":0,"modified"
      gap in the revisions           | {"revision":2               | {"revision":3
      too many revisions             | "revisions":3               | "revisions":2
      too few revisions              | "revisions":3               | "revisions":4
      key not ascending              | {"node":4,"kind"            | {"node":3,"kind"
      key behind the highest         | "maxNodeKey":5              | "maxNodeKey":4
      class behind the highest       | "maxPathKey":3              | "maxPathKey":2
      unknown kind of node           | "kind":"number"             | "kind":"numeral"
      unknown kind of class          | "kind":"field"              | "kind":"member"
      value of another kind          | "value":1,"type":"int"      | "value":true,"type":"int"
      fraction in an integer         | "value":1,"type":"int"      | "value":1.5,"type":"int"
      unknown number type            | "value":1,"type":"int"      | "value":1,"type":"short"
      number beyond its type         | "value":1,"type":"int"      | "value":3000000000,"type":"int"
      number beyond double           | "value":1,"type":"int"      | "value":1e999,"type":"double"
      word for a number              | "value":1,"type":"int"      | "value":"one","type":"double"
      word for an integer            | "value":1,"type":"int"      | "value":"NaN","type":"int"
      number that JSON does not know | "value":1,"type":"int"      | "value":+1,"type":"int"
      boolean that JSON does not know| "value":true}               | "value":TRUE}
      string without a value         | ,"value":"zwölf"            |
      unknown escape                 | zwölf                       | zw\\xlf
      incomplete escape              | zwölf                       | zw\\u00
      half of a surrogate pair       | zwölf                       | zw\\ud800lf
      name without a key             | "name":"a","nameKey":97     | "name":"a"
      name key beyond 32 bits        | "nameKey":97                | "nameKey":9999999999
      hash that is too short         | "hash":"                    | "hash":"0","hash":"
      DeweyID that is none           | "dewey":"1.17.17"           | "dewey":"1.x.17"
      DeweyID of another parent      | "dewey":"1.17.17.17"        | "dewey":"1.33.17.17"
      DeweyID behind its sibling     | "dewey":"1.17.17.17"        | "dewey":"1.17.17.65"
      missing DeweyID                | ,"dewey":"1.17.17.17"       |
      timestamp that is none         | "committed":"2              | "committed":"x2
      author without an id           | -0000000000ad               | -0000000000a
      author with an odd id          | 00000000-0000-0000-0000     | 0-0-0-0
      child of nothing               | "left":3,"modified"         | "left":2,"modified"
      parent that is no container    | "parent":2,"right":4        | "parent":5,"right":4
      node that does not exist       | "first":2,"last":5          | "first":2,"last":9
      number of children             | "children":2,"descendants":4| "children":3,"descendants":4
      number of descendants          | "children":2,"descendants":4| "children":2,"descendants":5
      class that does not exist      | "path":2                    | "path":7
      removed node that never was    | {"removed":4                | {"removed":5
      history from the future        | "add":[1]                   | "add":[2]
      history that keeps too much    | "keep":1                    | "keep":2
      history that goes back         | "keep":1,"add":[2]          | "keep":1,"add":[0]
      unknown setting                | "compression":              | "zip":true,"compression":
      missing setting                | "pathSummary":true,         |
      unknown versioning             | "revisioningClass":"        | "revisioningClass":"X
      unknown byte handler           | "byteHandlers":[            | "byteHandlers":["zip"
      unknown hash function          | "hashFunction":"            | "hashFunction":"X
      odd distance of DeweyIDs       | "deweyIdSiblingDistance":16 | "deweyIdSiblingDistance":15
      no revision to restore         | "numbersOfRevisiontoRestore":| "numbersOfRevisiontoRestore":-
      """)
  void contentTheFormDoesNotAllowIsRefused(final String what, final String match, final String replacement)
      throws IOException {
    final List<String> changed = new ArrayList<>(lines);
    int line = 0;
    while (!changed.get(line).contains(match)) {
      line++;
    }
    changed.set(line, changed.get(line)
                             .replace(match, replacement == null
                                 ? ""
                                 : replacement));

    final ExportRefusedException refusal = refuse(sealed(changed));

    assertTrue(refusal.firstLine() >= 1 && refusal.lastLine() >= line + 1, what + ": " + refusal.getMessage());
  }

  @Test
  void aRevisionThatIsNotLaterIsRefusedByName() throws IOException {
    for (int revision = 1; revision <= 3; revision++) {
      final int before = line("{\"revision\":" + (revision - 1));
      final int line = line("{\"revision\":" + revision);
      final List<String> changed = new ArrayList<>(lines);
      changed.set(line, changed.get(line).replaceFirst("\"committed\":\"[^\"]+\"", committed(lines.get(before))));
      final ExportRefusedException refusal = refuse(sealed(changed));
      assertTrue(refusal.getMessage().contains("Revision " + revision + " "), refusal.getMessage());
      assertTrue(refusal.getMessage().contains("not later"), refusal.getMessage());
    }
  }

  @Test
  void aRevisionFromTheFutureIsRefusedByName() throws IOException {
    final int line = line("{\"revision\":3");
    final List<String> changed = new ArrayList<>(lines);
    changed.set(line,
        changed.get(line).replaceFirst("\"committed\":\"[^\"]+\"", "\"committed\":\"2999-01-01T00:00:00Z\""));
    final ExportRefusedException refusal = refuse(sealed(changed));
    assertTrue(refusal.getMessage().contains("Revision 3 "), refusal.getMessage());
  }

  @Test
  void aRevisionWithoutACheckIsRefused() throws IOException {
    for (int line = 0; line < lines.size(); line++) {
      if (lines.get(line).startsWith("{\"check\"")) {
        final List<String> changed = new ArrayList<>(lines);
        changed.remove(line);
        refuse(sealed(changed));
      }
    }
  }

  @Test
  void contentInRevisionZeroIsRefused() throws IOException {
    final int line = line("{\"revision\":0");
    final List<String> node = new ArrayList<>(lines);
    node.add(line + 1, lines.get(line("{\"node\":0")));
    refuse(sealed(node));
    final List<String> indexes = new ArrayList<>(lines);
    indexes.add(line + 1, "{\"indexes\":[]}");
    refuse(sealed(indexes));
  }

  @Test
  void moreLinesThanACheckCoversAreRefused() throws IOException {
    final Path source = write(directory.resolve("large"), settings(), insert("[" + "0,".repeat(4999) + "0]"));
    final List<String> large = new ArrayList<>(lines(export(source)));
    load(sealed(large), directory.resolve("large-copy"));
    for (int line = line(large, "{\"node\":100,"); line < large.size(); line++) {
      if (large.get(line).startsWith("{\"check\"")) {
        // One line more than allowed: the check comes one line too late.
        large.add(line + 1, large.remove(line));
        break;
      }
    }
    assertTrue(refuse(sealed(large)).getMessage().contains("4096"));
  }

  @Test
  void theDamagedRevisionsPlaceNamesResourceRevisionLinesAndBytes() throws IOException {
    final int line = line("{\"revision\":2");
    int start = 0;
    for (int i = 0; i < line; i++) {
      start += lines.get(i).getBytes(StandardCharsets.UTF_8).length + 1;
    }
    final byte[] damaged = export.clone();
    damaged[start + 30] ^= 1;

    final ExportRefusedException refusal = refuse(damaged);

    assertEquals(line + 1, refusal.firstLine());
    assertTrue(refusal.getMessage().contains("resource " + RESOURCE), refusal.getMessage());
    assertTrue(refusal.getMessage().contains("line"), refusal.getMessage());
    assertTrue(refusal.getMessage().contains("bytes " + start + " to "), refusal.getMessage());
  }

  @Test
  void aFailingStreamLeavesNothingAndIsNoRefusal() throws IOException {
    for (final int working : new int[] {0, 100, export.length / 2, export.length - 1}) {
      final InputStream broken = new InputStream() {
        private int position;

        @Override
        public int read() throws IOException {
          if (position == working) {
            throw new IOException("the disk is gone");
          }
          return export[position++];
        }

        @Override
        public int read(final byte[] target, final int offset, final int length) throws IOException {
          target[offset] = (byte) read();
          return 1;
        }
      };
      final Path copy = directory.resolve("broken");
      assertEquals("the disk is gone",
          assertThrows(IOException.class, () -> new HistoryImport(broken).into(copy)).getMessage());
      assertFalse(Files.exists(copy), "nothing is left");
    }
  }

  private int line(final String start) {
    return line(lines, start);
  }

  private static int line(final List<String> in, final String start) {
    for (int line = 0; line < in.size(); line++) {
      if (in.get(line).startsWith(start)) {
        return line;
      }
    }
    throw new AssertionError("no line starts with " + start);
  }

  private static String committed(final String line) {
    final int start = line.indexOf("\"committed\"");
    return line.substring(start, line.indexOf("Z\"", start) + 2);
  }

  private static byte[] bytes(final List<String> of) {
    return (String.join("\n", of) + "\n").getBytes(StandardCharsets.UTF_8);
  }

  private static void assertPlace(final ExportRefusedException refusal, final int line) {
    assertTrue(refusal.firstLine() <= line && line <= refusal.lastLine(),
        () -> "line " + line + ": " + refusal.getMessage());
    assertTrue(refusal.getMessage().contains("line"), refusal.getMessage());
    assertTrue(refusal.getMessage().contains("bytes "), refusal.getMessage());
  }

  /** Neither an import into a new database nor one into an existing database leaves anything. */
  private ExportRefusedException refuse(final byte[] damaged) throws IOException {
    final Path copy = directory.resolve("copy-" + imports++);
    final ExportRefusedException refusal = assertThrows(ExportRefusedException.class,
        () -> new HistoryImport(new ByteArrayInputStream(damaged)).into(copy));
    assertFalse(Files.exists(copy), "nothing is left");
    if (imports % 20 == 0) {
      final Path existing = write(copy, settings().storeDiffs(false), insert("[]"));
      final byte[] before = export(existing);
      try (var database = Databases.openJsonDatabase(existing)) {
        assertThrows(ExportRefusedException.class,
            () -> new HistoryImport(new ByteArrayInputStream(damaged)).resourceName("other").into(database));
        assertEquals(1, database.listResources().size());
      }
      assertArrayEquals(before, export(existing));
    }
    return refusal;
  }
}
