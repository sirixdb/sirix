package io.sirix.service.xml.serialize;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.service.xml.shredder.XmlShredder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * REST-203: {@code maxLevel} keeps an element's children exactly when the element lies fewer than
 * {@code maxLevel - 1} levels below the serialized root, wherever the element stands among its
 * siblings.
 */
final class XmlMaxLevelVisitorTest {

  @TempDir
  Path directory;

  @ParameterizedTest(name = "{0} at maxLevel {1}")
  @DisplayName("A limited read cuts every branch at the same depth")
  @CsvSource(delimiter = '|', value = {
      // A branch that ended in a text, comment, processing instruction or empty element.
      "<r><a>x</a><b><c>y</c></b></r>           | 3 | <r><a>x</a><b><c/></b></r>",
      "<r><a>x</a><b><c>y</c></b></r>           | 4 | <r><a>x</a><b><c>y</c></b></r>",
      "<r><a><!--x--></a><b><c>y</c></b></r>    | 4 | <r><a><!--x--></a><b><c>y</c></b></r>",
      "<r><a><?p x?></a><b><c>y</c></b></r>     | 4 | <r><a><?p x?></a><b><c>y</c></b></r>",
      "<r><a><e/></a><b><c>y</c></b></r>        | 4 | <r><a><e/></a><b><c>y</c></b></r>",
      // A branch that ended in an element the limit closed, one and two levels down.
      "<r><a><e>x</e></a><b><c>y</c></b></r>    | 3 | <r><a><e/></a><b><c/></b></r>",
      "<r><a><e><f>x</f></e></a><b><c/></b></r> | 4 | <r><a><e><f/></e></a><b><c/></b></r>",
      // A leaf followed by a sibling stays on its level.
      "<r>x<a/><!--c--><b><c>y</c></b></r>      | 4 | <r>x<a/><!--c--><b><c>y</c></b></r>",
      "<r><a>x</a></r>                          | 1 | <r/>",
      "<r><a>x</a></r>                          | 2 | <r><a/></r>"})
  void everyBranchIsCutAtTheSameDepth(final String document, final long maxLevel, final String expected) {
    assertEquals(expected, serialize(document, 1, maxLevel, 0));
  }

  @Test
  @DisplayName("A limited read of several revisions cuts each of them at the same depth")
  void everyRevisionIsCutAtTheSameDepth() {
    final String revision = "<r><a><c>x</c></a></r>";
    assertEquals(
        "<sdb:sirix xmlns:sdb=\"https://sirix.io/rest\"><sdb:sirix-item sdb:revision=\"1\">" + revision
            + "</sdb:sirix-item><sdb:sirix-item sdb:revision=\"2\">" + revision + "</sdb:sirix-item></sdb:sirix>",
        serialize(revision, 2, 4, 0));
  }

  @Test
  @DisplayName("A limited read of a subtree stays inside it and counts levels from its root")
  void subtreeLevelsCountFromItsRoot() {
    // Key 2 is the first child element; the later sibling must not be reached.
    assertEquals("<a><b><c/></b></a>", serialize("<r><a><b><c>x</c></b></a><d>y</d></r>", 1, 3, 2));
  }

  private String serialize(final String document, final int revisions, final long maxLevel, final long startNodeKey) {
    final Path path = directory.resolve("db");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("res").build());
      try (final var session = database.beginResourceSession("res")) {
        final int[] selected = new int[revisions];
        try (final var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document));
          selected[0] = 1;
          for (int revision = 2; revision <= revisions; revision++) {
            writer.commit();
            selected[revision - 1] = revision;
          }
        }
        final var output = new ByteArrayOutputStream();
        XmlSerializer.newBuilder(session, output, selected)
                     .startNodeKey(startNodeKey)
                     .maxLevel(maxLevel)
                     .build()
                     .call();
        return output.toString(StandardCharsets.UTF_8);
      }
    }
  }
}
