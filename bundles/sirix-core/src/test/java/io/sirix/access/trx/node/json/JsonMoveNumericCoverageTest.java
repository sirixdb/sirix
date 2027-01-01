package io.sirix.access.trx.node.json;

import io.brackit.query.jdm.Type;
import io.brackit.query.util.path.PathParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.index.IndexDef;
import io.sirix.index.IndexDefs;
import io.sirix.index.IndexType;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.Set;

import static io.brackit.query.util.path.Path.parse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** JAPI-313: a value that moves below an indexed path counts there as an inserted one does. */
@Verifies("JAPI-313")
final class JsonMoveNumericCoverageTest {

  private static final String RESOURCE = "resource";

  @TempDir
  Path temporary;

  @ParameterizedTest
  @CsvSource({"null,true", "null,false", "3,true", "3,false"})
  void aMovedValueTellsANumericIndexWhatAnInsertedOneTells(final String value, final boolean move) {
    final Path directory = temporary.resolve("database");
    Databases.createJsonDatabase(new DatabaseConfiguration(directory));
    try (final var database = Databases.openJsonDatabase(directory)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).build());
      try (final var session = database.beginResourceSession(RESOURCE)) {
        try (final JsonNodeTrx writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[1,2],{\"b\":[" + value + "]}]"),
              JsonNodeTrx.Commit.NO);
          writer.moveToDocumentRoot();
          assertTrue(writer.moveToFirstChild());
          assertTrue(writer.moveToFirstChild());
          final long numbers = writer.getNodeKey();
          assertTrue(writer.moveToRightSibling());
          assertTrue(writer.moveToFirstChild());
          assertTrue(writer.moveToFirstChild());
          final long moved = writer.getNodeKey();
          session.getWtxIndexController(writer.getRevisionNumber())
                 .createIndexes(Set.of(IndexDefs.createCASIdxDef(false, Type.INR,
                     Set.of(parse("/[]/[]", PathParser.Type.JSON)), 0, IndexDef.DbType.JSON)), writer);
          writer.commit();

          writer.moveTo(numbers);
          if (move) {
            writer.moveSubtreeToFirstChild(moved);
          } else if ("null".equals(value)) {
            writer.insertNullValueAsFirstChild();
          } else {
            writer.insertNumberValueAsFirstChild(3);
          }
          writer.commit();
        }
        assertTrue(numericOnly(session, 1), "before the move");
        assertEquals(!"null".equals(value), numericOnly(session, 2), "after the move or insertion");
      }
    }
  }

  private static boolean numericOnly(final JsonResourceSession session, final int revision) {
    return session.getRtxIndexController(revision).getIndexes().getIndexDef(0, IndexType.CAS).hasNumericValuesOnly();
  }
}
