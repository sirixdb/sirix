package io.sirix.access.trx.node.json;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.StringWriter;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class FusedMemberRenameTest {
  private enum Edits {
    SINGLE, TWO_RECORDS, AFTER_SIBLING_EDIT
  }

  private static Stream<Arguments> cases() {
    final Stream<Arguments> matrix =
        Arrays.stream(VersioningType.values())
              .flatMap(versioning -> Stream
                                           .of(NodeKind.OBJECT_NAMED_ARRAY, NodeKind.OBJECT_NAMED_OBJECT,
                                               NodeKind.OBJECT_NAMED_STRING, NodeKind.OBJECT_NAMED_NUMBER,
                                               NodeKind.OBJECT_NAMED_BOOLEAN, NodeKind.OBJECT_NAMED_NULL)
                                           .flatMap(kind -> Arrays.stream(Edits.values())
                                                                  .map(edits -> Arguments.of(versioning, kind, edits,
                                                                      HashType.NONE))));
    return Stream.concat(matrix, Stream.of(Arguments.of(VersioningType.SLIDING_SNAPSHOT, NodeKind.OBJECT_NAMED_NUMBER,
        Edits.AFTER_SIBLING_EDIT, HashType.ROLLING)));
  }

  @ParameterizedTest
  @MethodSource("cases")
  void renamePreservesIdentityAndBothRevisions(final VersioningType versioning, final NodeKind kind, final Edits edits,
      final HashType hash, @TempDir final Path directory) throws Exception {
    final String value = switch (kind) {
      case OBJECT_NAMED_ARRAY -> "[1]";
      case OBJECT_NAMED_OBJECT -> "{\"nested\":7}";
      case OBJECT_NAMED_STRING -> "\"kept\"";
      case OBJECT_NAMED_NUMBER -> "42";
      case OBJECT_NAMED_BOOLEAN -> "true";
      case OBJECT_NAMED_NULL -> "null";
      default -> throw new AssertionError(kind);
    };
    final String before = document(value, "tags", "tags", "0");
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final long firstKey;
    final long secondKey;
    try (final var db = Databases.openJsonDatabase(path)) {
      db.createResource(ResourceConfiguration.newBuilder("r")
                                             .versioningApproach(versioning)
                                             .hashKind(hash)
                                             .storeChildCount(hash == HashType.ROLLING)
                                             .buildPathSummary(true)
                                             .build());
      try (final var session = db.beginResourceSession("r"); final var writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(before), JsonNodeTrx.Commit.NO);
        writer.commit();
        assertTrue(writer.moveToDocumentRoot());
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToFirstChild());
        final long firstObject = writer.getNodeKey();
        assertTrue(writer.moveToFirstChild());
        assertTrue(writer.moveToRightSibling());
        firstKey = writer.getNodeKey();
        assertTrue(writer.moveTo(firstObject));
        assertTrue(writer.moveToRightSibling());
        assertTrue(writer.moveToFirstChild());
        secondKey = writer.getNodeKey();

        if (edits == Edits.AFTER_SIBLING_EDIT) {
          assertTrue(writer.moveTo(firstObject));
          assertTrue(writer.moveToFirstChild());
          writer.insertNumberValueAsFirstChild(9);
        }
        assertTrue(writer.moveTo(firstKey));
        assertEquals(kind, writer.getKind());
        writer.setObjectKeyName("labels");
        assertEquals(firstKey, writer.getNodeKey());
        if (edits == Edits.TWO_RECORDS) {
          assertTrue(writer.moveTo(secondKey));
          writer.setObjectKeyName("labels");
          assertEquals(secondKey, writer.getNodeKey());
        }
        writer.commit();
      }
    }

    final String secondName = edits == Edits.TWO_RECORDS
        ? "labels"
        : "tags";
    final String sibling = edits == Edits.AFTER_SIBLING_EDIT
        ? "9,0"
        : "0";
    try (final var db = Databases.openJsonDatabase(path); final var session = db.beginResourceSession("r")) {
      assertRevision(session, 1, before, kind, firstKey, "tags", secondKey, "tags");
      assertRevision(session, 2, document(value, "labels", secondName, sibling), kind, firstKey, "labels", secondKey,
          secondName);
    }
  }

  private static String document(final String value, final String first, final String second, final String sibling) {
    return "[{\"other\":[" + sibling + "],\"" + first + "\":" + value + "},{\"" + second + "\":" + value + "}]";
  }

  private static void assertRevision(final JsonResourceSession session, final int revision, final String json,
      final NodeKind kind, final long firstKey, final String firstName, final long secondKey, final String secondName)
      throws Exception {
    final var output = new StringWriter();
    new JsonSerializer.Builder(session, output, revision).build().call();
    assertEquals(json, output.toString());
    try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
      assertTrue(reader.moveTo(firstKey));
      assertEquals(kind, reader.getKind());
      assertEquals(firstName, reader.getName().getLocalName());
      assertTrue(reader.moveTo(secondKey));
      assertEquals(kind, reader.getKind());
      assertEquals(secondName, reader.getName().getLocalName());
    }
  }
}
