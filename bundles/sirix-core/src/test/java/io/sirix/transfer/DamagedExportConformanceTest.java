package io.sirix.transfer;

import io.sirix.access.Databases;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static io.sirix.transfer.TransferTestSupport.RESOURCE;
import static io.sirix.transfer.TransferTestSupport.export;
import static io.sirix.transfer.TransferTestSupport.insert;
import static io.sirix.transfer.TransferTestSupport.lines;
import static io.sirix.transfer.TransferTestSupport.load;
import static io.sirix.transfer.TransferTestSupport.message;
import static io.sirix.transfer.TransferTestSupport.sealed;
import static io.sirix.transfer.TransferTestSupport.settings;
import static io.sirix.transfer.TransferTestSupport.write;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** An export that is cut off, damaged or not valid is refused with its place and leaves nothing. */
@Verifies("FMT-701")
@Verifies("FMT-703")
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
      assertTrue(message(refusal).contains("cut off"), message(refusal));
      assertTrue(message(refusal).contains("byte " + end), message(refusal));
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
      repeated name of an array      | "level":2,"references":1    | "level":2,"references":1,"nameRepeated":true
      name that is not repeated      | "level":1,"references":1    | "level":1,"references":1,"nameRepeated":false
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
      member without a colon         | "nameKey":97                | "nameKey"97
      half of a surrogate pair       | zwölf                       | zw\\ud800lf
      name without a key             | "name":"a","nameKey":97     | "name":"a"
      name key beyond 32 bits        | "nameKey":97                | "nameKey":9999999999
      hash that is too short         | "hash":"                    | "hash":"0","hash":"
      DeweyID that is none           | "dewey":"1.17.17"           | "dewey":"1.x.17"
      DeweyID of another parent      | "dewey":"1.17.17.17"        | "dewey":"1.33.17.17"
      DeweyID behind its sibling     | "dewey":"1.17.17.17"        | "dewey":"1.17.17.65"
      DeweyID of its sibling         | "dewey":"1.17.17.33"        | "dewey":"1.17.17.17"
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
      revision twice in a history    | "keep":1,"add":[2]          | "keep":1,"add":[2,2]
      last kept revision once more   | "keep":1,"add":[2]          | "keep":1,"add":[1]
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

    assertTrue(refusal.firstLine() >= 1 && refusal.lastLine() >= line + 1, what + ": " + message(refusal));
  }

  @Test
  void aRevisionThatIsNotLaterIsRefusedByName() throws IOException {
    for (int revision = 1; revision <= 3; revision++) {
      final int before = line("{\"revision\":" + (revision - 1));
      final int line = line("{\"revision\":" + revision);
      final List<String> changed = new ArrayList<>(lines);
      changed.set(line, changed.get(line).replaceFirst("\"committed\":\"[^\"]+\"", committed(lines.get(before))));
      final ExportRefusedException refusal = refuse(sealed(changed));
      assertTrue(message(refusal).contains("Revision " + revision + " "), message(refusal));
      assertTrue(message(refusal).contains("not later"), message(refusal));
    }
  }

  @Test
  void aRevisionFromTheFutureIsRefusedByName() throws IOException {
    final int line = line("{\"revision\":3");
    final List<String> changed = new ArrayList<>(lines);
    changed.set(line,
        changed.get(line).replaceFirst("\"committed\":\"[^\"]+\"", "\"committed\":\"2999-01-01T00:00:00Z\""));
    final ExportRefusedException refusal = refuse(sealed(changed));
    assertTrue(message(refusal).contains("Revision 3 "), message(refusal));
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
    assertTrue(message(refuse(sealed(large))).contains("4096"));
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
    assertTrue(message(refusal).contains("resource " + RESOURCE), message(refusal));
    assertTrue(message(refusal).contains("line"), message(refusal));
    assertTrue(message(refusal).contains("bytes " + start + " to "), message(refusal));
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

  /** The numbers of the message are the ones `sed -n` and `head -c` work with. */
  @Test
  void aRefusalNamesItsExactPlace() throws IOException {
    final List<String> spaced = new ArrayList<>(lines);
    final int node = line("{\"node\":3,");
    spaced.set(node, spaced.get(node).replace(",\"kind\"", ", \"kind\""));
    assertEquals("Expected member \"kind\" at character 10 (line " + (node + 1) + ", bytes " + offset(node) + " to "
        + offset(node + 1) + ", resource " + RESOURCE + ", revision 1)", message(refuse(sealed(spaced))));

    final int resource = line("{\"resource\"");
    final List<String> setting = new ArrayList<>(lines);
    setting.set(resource, setting.get(resource).replace("\"revisions\":3", "\"revisions\":-3"));
    assertEquals("Member \"revisions\" is -3 (line " + (resource + 1) + ", bytes " + offset(resource) + " to "
        + offset(resource + 1) + ", resource " + RESOURCE + ")", message(refuse(sealed(setting))));

    final int bootstrap = line("{\"revision\":0");
    final List<String> first = new ArrayList<>(lines);
    first.set(bootstrap, first.get(bootstrap).replace(",\"committed\"", ", \"committed\""));
    assertEquals(
        "Expected member \"committed\" at character 14 (line " + (bootstrap + 1) + ", bytes " + offset(bootstrap)
            + " to " + offset(bootstrap + 1) + ", resource " + RESOURCE + ", revision 0)",
        message(refuse(sealed(first))));
  }

  /**
   * The fault is known only after the last line of the revision was read, whatever stands behind it.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aRevisionThatCannotBeImportedIsNamedFromItsFirstLineToTheLastOneRead(final boolean history) throws IOException {
    final Path source =
        write(directory.resolve("kinds"), settings().storeNodeHistory(history), insert("[null,1]"), (writer, _) -> {
          writer.moveTo(2);
          writer.insertNumberValueAsRightSibling(3);
        }, (writer, _) -> {
          writer.moveTo(2);
          writer.insertNumberValueAsRightSibling(4);
        });
    final List<String> plain = lines(export(source));
    for (final int revision : new int[] {2, 3}) {
      final int first = line(plain, "{\"revision\":" + revision);
      int last = revision == 2
          ? line(plain, "{\"revision\":3") - 1
          : plain.size() - 2;
      if (history) {
        // The histories are read after the nodes were compared.
        last = first;
        while (!plain.get(last).startsWith("{\"history\"")) {
          last++;
        }
      }
      final List<String> changed = new ArrayList<>(plain);
      for (int line = first; line < last; line++) {
        if (plain.get(line).startsWith("{\"node\":2,")) {
          changed.set(line,
              plain.get(line)
                   .replace("\"kind\":\"null\"", "\"kind\":\"boolean\"")
                   .replaceFirst("}$", ",\"value\":true}"));
        }
      }
      final byte[] damaged = sealed(changed);
      final List<String> bytes = lines(damaged);

      final ExportRefusedException refusal = refuse(damaged);

      assertEquals("Revision " + revision + " cannot be imported: Node 2 is of another kind than before (lines "
          + (first + 1) + " to " + (last + 1) + ", bytes " + offset(bytes, first) + " to "
          + (offset(bytes, last + 1) - 1) + ", resource " + RESOURCE + ", revision " + revision + ")",
          message(refusal));
      assertEquals(first + 1, refusal.firstLine());
      assertEquals(last + 1, refusal.lastLine());
    }
  }

  @Test
  void aRefusalOfARevisionNamesTheLinesAndBytesBehindTheLastCheck() throws IOException {
    final int second = line("{\"revision\":2");
    final int third = line("{\"revision\":3");
    // The checks stand directly before the revisions.
    final String place = " (lines " + (second + 1) + " to " + third + ", bytes " + offset(second) + " to "
        + (offset(third) - 1) + ", resource " + RESOURCE + ", revision 2)";
    final byte[] damaged = export.clone();
    damaged[offset(third) - 10] ^= 1;
    final ExportRefusedException refusal = refuse(damaged);
    assertEquals("The export is damaged: the check does not match" + place, message(refusal));
    assertEquals(second + 1, refusal.firstLine());
    assertEquals(third, refusal.lastLine());

    // Nothing stands behind the check: the line that is missing is the next one.
    final ExportRefusedException cut = refuse(Arrays.copyOf(export, offset(second)));
    assertEquals("The export is cut off: it stops at byte " + offset(second) + " without its end line (lines "
        + (second + 1) + " to " + (second + 1) + ", bytes " + offset(second) + " to " + offset(second) + ", resource "
        + RESOURCE + ", revision 1)", message(cut));
  }

  @Test
  void aControlCharacterInAStringIsRefused() throws IOException {
    for (final char control : new char[] {0, 1, '\t', '\r', 0x1F}) {
      final List<String> changed = new ArrayList<>(lines);
      final int line = line("{\"node\":4,");
      changed.set(line, changed.get(line).replace("zwölf", "zw" + control + "lf"));
      assertTrue(message(refuse(sealed(changed))).contains("control character"));
    }
  }

  @Test
  void aNodeOfAClassThatDoesNotExistIsRefusedInEveryRevision() throws IOException {
    int found = 0;
    for (int line = 0; line < lines.size(); line++) {
      // The document node has no class to name.
      if (lines.get(line).startsWith("{\"node\"") && !lines.get(line).startsWith("{\"node\":0,")
          && lines.get(line).contains("\"path\":")) {
        final List<String> changed = new ArrayList<>(lines);
        changed.set(line, changed.get(line).replaceFirst("\"path\":[0-9]+", "\"path\":99"));
        final String message = message(refuse(sealed(changed)));
        assertTrue(message.contains("names path 99, which does not exist"), message);
        found++;
      }
    }
    assertTrue(found > 3, "test setup: nodes of a class are changed in several revisions");
  }

  @Test
  void aKeyThatDoesNotFollowTheOneBeforeItIsRefusedInEveryGroup() throws IOException {
    int found = 0;
    for (int line = 1; line < lines.size(); line++) {
      for (final String kind : List.of("path", "node", "history")) {
        final String start = "{\"" + kind + "\":";
        if (!lines.get(line - 1).startsWith(start) || !lines.get(line).startsWith(start)) {
          continue;
        }
        final long before = key(lines.get(line - 1));
        for (final long key : new long[] {before, before - 1}) {
          if (key >= 0) {
            final List<String> changed = new ArrayList<>(lines);
            changed.set(line, start + key + lines.get(line).substring(lines.get(line).indexOf(',')));
            final String message = message(refuse(sealed(changed)));
            assertTrue(message.startsWith("Key " + key + " does not follow the key " + before + " before it"), message);
            found++;
          }
        }
      }
    }
    assertTrue(found > 10, "test setup: every group has lines that follow each other");
  }

  private static long key(final String line) {
    return Long.parseLong(line.substring(line.indexOf(':') + 1, line.indexOf(',')));
  }

  /**
   * VER-207: also across the kept and the added part. The place ends at the entry, not at the
   * revision's end.
   */
  @Test
  void aHistoryThatListsARevisionTwiceIsRefusedAtItsEntry() throws IOException {
    int entry = line("{\"revision\":2");
    while (!lines.get(entry).contains("\"keep\":1,\"add\":[2]")) {
      entry++;
    }
    for (final String again : List.of("\"add\":[1]", "\"add\":[2,2]")) {
      final List<String> changed = new ArrayList<>(lines);
      changed.set(entry, changed.get(entry).replace("\"add\":[2]", again));

      final ExportRefusedException refusal = refuse(sealed(changed));

      final String key = changed.get(entry).replaceAll("\\{\"history\":(\\d+),.*", "$1");
      assertTrue(message(refusal).startsWith(
          "Revision 2 cannot be imported: The history of node " + key + " does not ascend ("), message(refusal));
      // A reader looks one line ahead.
      assertEquals(entry + 2, refusal.lastLine(), again);
    }
  }

  @Test
  void aHistoryOfARevisionThatIsNotThereIsRefused() throws IOException {
    final int line = line("{\"history\"");
    for (final int revision : new int[] {-1, 0, 2}) {
      final List<String> changed = new ArrayList<>(lines);
      changed.set(line, changed.get(line).replace("\"add\":[1]", "\"add\":[" + revision + "]"));
      final String message = message(refuse(sealed(changed)));
      assertTrue(message.startsWith("The history names revision " + revision), message);
    }
  }

  @Test
  void aMemberBehindTheLastOneIsRefusedInALineOfEveryKind() throws IOException {
    final Path source = write(directory.resolve("indexed"), settings().storeNodeHistory(true), (writer, session) -> {
      session.getWtxIndexController(writer.getRevisionNumber())
             .createIndexes(Set.of(IndexDefs.createNameIdxDef(0, IndexDef.DbType.JSON)), writer);
      insert("{\"a\":[1],\"b\":2}").apply(writer, session);
    }, (writer, _) -> {
      writer.moveTo(2);
      writer.remove();
      writer.moveTo(1);
      writer.insertObjectRecordAsFirstChild("c", new NumberValue(3));
    }, (writer, _) -> writer.revertTo(1), (writer, _) -> {
      writer.moveTo(4);
      writer.remove();
      writer.moveTo(1);
      writer.insertObjectRecordAsFirstChild("Aa", new NumberValue(3));
      writer.moveTo(1);
      writer.insertObjectRecordAsFirstChild("BB", new NumberValue(3));
      writer.moveToRightSibling();
      writer.remove();
    }, (writer, _) -> writer.revertTo(1));
    final List<String> indexed = lines(export(source));
    final Set<String> kinds = new TreeSet<>();
    for (int line = 0; line < indexed.size(); line++) {
      final String text = indexed.get(line);
      kinds.add(text.substring(2, text.indexOf(':') - 1));
      if (!text.startsWith("{\"check\"") && !text.startsWith("{\"end\"")) {
        final List<String> changed = new ArrayList<>(indexed);
        changed.set(line, text.substring(0, text.length() - 1) + ",\"more\":1}");
        final ExportRefusedException refusal = refuse(sealed(changed));
        assertEquals(line + 1, refusal.lastLine(), text);
        assertTrue(message(refusal).startsWith("Expected '}'"), message(refusal));
      }
    }
    assertEquals(Set.of("sirixExport", "resource", "revision", "indexes", "path", "removedPath", "node", "removed",
        "history", "removedHistory", "keptName", "releasedName", "check", "end"), kinds);
  }

  /**
   * Lines about kept names that contradict FMT-503. The names "Aa" and "BB" have the hash 2112, "Aa"
   * is removed in revision 2 and "BB" in revision 3.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', quoteCharacter = '\0',
      textBlock = """
          kept name left out             | {"keptName":2112,"name":"Aa"}  |                                 | is not found at its key 2113
          another name kept              | {"keptName":2112,"name":"Aa"}  | {"keptName":2112,"name":"Ab"}   | is not found at its key 2112
          name of a used key             | {"keptName":2112,"name":"Aa"}  | {"keptName":2113,"name":"BB"}   | is in use
          nothing behind the key         | {"keptName":2112,"name":"Aa"}  | {"keptName":2112,"name":"Aa"} ; {"keptName":97,"name":"a"} | does not follow
          nothing behind a later key     | {"keptName":2112,"name":"Aa"}  | {"keptName":2112,"name":"Aa"} ; {"keptName":2114,"name":"BC"} | is free
          key beyond 32 bits             | {"keptName":2112,"name":"Aa"}  | {"keptName":4294969408,"name":"Aa"} | more than 32 bits
          no name                        | {"keptName":2112,"name":"Aa"}  | {"keptName":2112}               | name
          released before it was kept    | {"keptName":2112,"name":"Aa"}  | {"releasedName":2112}           | was not kept
          release left out               | {"releasedName":2112}          |                                 | is free
          release with a name            | {"releasedName":2112}          | {"releasedName":2112,"name":"Aa"} | Expected '}'
          """)
  void aKeptNameThatIsNoneIsRefused(final String what, final String match, final @Nullable String replacement,
      final String reason) throws IOException {
    final Path source =
        write(directory.resolve("names"), settings(), insert("[{\"Aa\":1},{\"BB\":2}]"), (writer, _) -> {
          writer.moveTo(3);
          writer.remove();
        }, (writer, _) -> {
          writer.moveTo(5);
          writer.remove();
        });
    final List<String> changed = new ArrayList<>(lines(export(source)));
    final int line = line(changed, match);
    assertEquals(match, changed.remove(line), "test setup");
    if (replacement != null) {
      changed.addAll(line, List.of(replacement.split(" ; ")));
    }

    final ExportRefusedException refusal = refuse(sealed(changed));

    assertTrue(message(refusal).contains(reason), what + ": " + message(refusal));
  }

  /** A key that no walk from the hash of the name reaches would hide the field from every query. */
  @Test
  void aNameWithAKeyThatIsNotItsOwnIsRefused() throws IOException {
    final Path source = write(directory.resolve("names"), settings(), insert("[{\"b\":1}]"));
    final List<String> changed = new ArrayList<>(lines(export(source)));
    changed.replaceAll(line -> line.replace("\"nameKey\":98", "\"nameKey\":99"));

    assertTrue(message(refuse(sealed(changed))).contains("The name 'b' is not found at its key 99"));
  }

  /**
   * Lines of classes that change nothing but their own links, so that the tree of the classes is
   * broken.
   */
  @Test
  void classesThatFormNoTreeAreRefused() throws IOException {
    final Path source =
        write(directory.resolve("classes"), settings(), insert("{\"a\":{\"b\":1,\"c\":2}}"), (writer, _) -> {
          writer.moveTo(3);
          writer.setNumberValue(5);
        });
    final List<String> plain = lines(export(source));
    final String a = plain.get(line(plain, "{\"path\":1,"));
    final String b = plain.get(line(plain, "{\"path\":2,"));
    assertTrue(a.contains("\"first\":3,\"children\":2,\"descendants\":2"), "test setup: " + a);
    assertTrue(b.contains("\"parent\":1,\"left\":3"), "test setup: " + b);
    final String c = plain.get(line(plain, "{\"path\":3,"));

    assertRefusedClass(plain, "Path 3 is not part of the tree any more",
        a.replace("\"first\":3,\"children\":2,\"descendants\":2,", ""));
    assertRefusedClass(plain, "Path 2 is not part of the tree any more", c.replace("\"right\":2,", ""));
    assertRefusedClass(plain, "Path 4 is not part of the tree",
        b.replace("\"path\":2", "\"path\":4").replace("\"left\":3", "\"left\":2"));
    assertRefusedClass(plain, "Path 2 is no child of path 1 behind path 3", "{\"removedPath\":2}");
  }

  /** Put a line of a class into the second revision, which has none. */
  private void assertRefusedClass(final List<String> plain, final String reason, final String line) throws IOException {
    final List<String> changed = new ArrayList<>(plain);
    final int revision = line(plain, "{\"revision\":2");
    changed.set(revision, plain.get(revision).replace("\"maxPathKey\":3", "\"maxPathKey\":4"));
    changed.add(revision + 1, line);
    final String message = message(refuse(sealed(changed)));
    assertTrue(message.startsWith("Revision 2 cannot be imported: " + reason + " ("), message);
  }

  @Test
  void aNodeThatTakesAnotherKindIsRefused() throws IOException {
    final Path source = write(directory.resolve("kinds"), settings(), insert("[null,1]"), (writer, _) -> {
      writer.moveTo(2);
      writer.insertNumberValueAsRightSibling(3);
    });
    final List<String> changed = new ArrayList<>(lines(export(source)));
    final int line = changed.subList(line(changed, "{\"revision\":2"), changed.size())
                            .stream()
                            .filter(text -> text.startsWith("{\"node\":2,"))
                            .map(changed::lastIndexOf)
                            .findFirst()
                            .orElseThrow();
    changed.set(line,
        changed.get(line).replace("\"kind\":\"null\"", "\"kind\":\"boolean\"").replaceFirst("}$", ",\"value\":true}"));

    final String message = message(refuse(sealed(changed)));

    assertTrue(message.startsWith("Revision 2 cannot be imported: Node 2 is of another kind than before"), message);
  }

  @Test
  void aLeafThatCountsChildrenIsRefusedInEveryRevision() throws IOException {
    final Path source = write(directory.resolve("leaves"), settings(), insert("[[],1]"), insert("[]"));
    final List<String> plain = lines(export(source));
    for (final int revision : new int[] {1, 2}) {
      for (final String more : List.of("\"last\":3", "\"children\":1", "\"descendants\":1")) {
        final int line = revision == 1
            ? line(plain, "{\"node\":2,")
            : line(plain, "{\"node\":4,");
        final List<String> changed = new ArrayList<>(plain);
        assertTrue(plain.get(line).contains(",\"path\":"), "test setup: " + plain.get(line));
        changed.set(line, plain.get(line).replace(",\"path\":", "," + more + ",\"path\":"));
        final String message = message(refuse(sealed(changed)));
        assertTrue(message.startsWith("Revision " + revision + " cannot be imported: "), message);
      }
    }
  }

  /** The number of bytes before a line, from 0. */
  private int offset(final int line) {
    return offset(lines, line);
  }

  private static int offset(final List<String> lines, final int line) {
    int offset = 0;
    for (int i = 0; i < line; i++) {
      offset += lines.get(i).getBytes(StandardCharsets.UTF_8).length + 1;
    }
    return offset;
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
        () -> "line " + line + ": " + message(refusal));
    assertTrue(message(refusal).contains("line"), message(refusal));
    assertTrue(message(refusal).contains("bytes "), message(refusal));
  }

  /** Neither an import into a new database nor one into an existing database leaves anything. */
  private ExportRefusedException refuse(final byte[] damaged) throws IOException {
    final Path copy = directory.resolve("copy-" + imports++);
    final ExportRefusedException refusal = assertThrows(ExportRefusedException.class,
        () -> new HistoryImport(new ByteArrayInputStream(damaged)).into(copy));
    assertFalse(Files.exists(copy), "nothing is left");
    assertEquals(0, refusal.getSuppressed().length, "the resource is closed and removed without a failure");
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
