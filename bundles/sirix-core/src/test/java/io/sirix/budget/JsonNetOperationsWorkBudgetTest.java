package io.sirix.budget;

import com.google.gson.JsonArray;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.JsonDiffReplay;
import io.sirix.diff.JsonDiffSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-306 clause 6: what the net effect of a commit costs depends on the operations it recorded
 * and their depth, never on the size of the document or the length of a child list.
 */
@Isolated
@Verifies("JAPI-306")
final class JsonNetOperationsWorkBudgetTest {
  private static final String DATABASE = "db";

  /** The last children of the wide array change. */
  private static final int CHANGED = 20;

  @TempDir
  Path directory;

  /**
   * One commit on {@code [[0, 0, …, {"a":1}, …], []]}, for 20 neighbouring children of the wide
   * array.
   */
  private enum Edit {
    UPDATE(1) {
      @Override
      void apply(final JsonNodeTrx writer, final long[] children, final long other) {
        for (final long child : children) {
          writer.moveTo(child);
          writer.moveToFirstChild();
          writer.setNumberValue(9);
        }
      }
    },
    REMOVE(1) {
      @Override
      void apply(final JsonNodeTrx writer, final long[] children, final long other) {
        for (final long child : children) {
          writer.moveTo(child);
          writer.remove();
        }
      }
    },
    /** A delete and an insert each. */
    MOVE(2) {
      @Override
      void apply(final JsonNodeTrx writer, final long[] children, final long other) {
        for (final long child : children) {
          writer.moveTo(other);
          writer.moveSubtreeToFirstChild(child);
        }
      }
    },
    /** Every child ends where it was, with one delete and one insert recorded. */
    UNDONE_MOVE(2) {
      @Override
      void apply(final JsonNodeTrx writer, final long[] children, final long other) {
        for (final long child : children) {
          writer.moveTo(child);
          final long left = writer.getLeftSiblingKey();
          writer.moveTo(other);
          writer.moveSubtreeToFirstChild(child);
          writer.moveTo(left);
          writer.moveSubtreeToRightSibling(child);
        }
      }
    },
    /**
     * A replaced member moved to another object: the recorded replacement becomes a delete and an
     * insert, and each of them needs the position of its object for its path.
     */
    REPLACE_AND_MOVE(1) {
      @Override
      void apply(final JsonNodeTrx writer, final long[] children, final long other) {
        for (int index = 0; index < children.length; index += 2) {
          writer.moveTo(children[index + 1]);
          writer.moveToFirstChild();
          writer.remove();
          writer.moveTo(children[index]);
          writer.moveToFirstChild();
          writer.replaceObjectRecordValue(new StringValue("x"));
          final long replacing = writer.getNodeKey();
          writer.moveTo(children[index + 1]);
          writer.moveSubtreeToFirstChild(replacing);
        }
      }
    };

    private final int operations;

    Edit(final int operations) {
      this.operations = operations;
    }

    abstract void apply(JsonNodeTrx writer, long[] children, long other);
  }

  @ParameterizedTest
  @EnumSource(Edit.class)
  void theNetEffectReadsInProportionToTheRecordedOperations(final Edit edit) throws Exception {
    final Path path = directory.resolve(DATABASE);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (final var database = Databases.openJsonDatabase(path)) {
      for (final int width : new int[] {100, 10_000}) {
        final String resource = "width" + width;
        database.createResource(ResourceConfiguration.newBuilder(resource).storeDiffs(true).build());
        try (final var session = database.beginResourceSession(resource)) {
          commit(session, edit, width);
          final JsonArray recorded =
              JsonDiffReplay.operations(Files.readString(path.resolve("resources")
                                                             .resolve(resource)
                                                             .resolve("update-operations")
                                                             .resolve("diffFromRev1toRev2.json")));
          final int operations = recorded.size();
          assertEquals(edit.operations * CHANGED, operations, "recorded operations");
          final var serializer = new JsonDiffSerializer(DATABASE, session, 1, 2, List.of());
          final var captured = WorkCapture.of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS)
                                          .call(() -> serializer.netOperations(recorded));
          JsonDiffReplay.assertYields(JsonDiffReplay.read(session, 1), JsonDiffReplay.read(session, 2),
              captured.result(), false);
          final long work = captured.work().of(EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS);
          // The named nodes are members of objects in the wide array at the deepest: root, array, object,
          // member.
          final long positions = edit == Edit.REPLACE_AND_MOVE
              ? 2L * width
              : 0;
          // A commit that only updates nodes takes nothing away and brings nothing in, so no
          // ancestor is walked: each operation compares its value in the two revisions, no more.
          final long bound = edit == Edit.UPDATE
              ? 2L * operations + 16
              : 8L * operations * (4 + 2) + 16 + positions;
          assertTrue(work > 0, "inactive record counter");
          assertTrue(work <= bound,
              edit + ": " + work + " record reads for " + operations + " operations, allowed " + bound);
        }
      }
    }
  }

  private static void commit(final JsonResourceSession session, final Edit edit, final int width) {
    final String json = "[[{\"a\":1}" + ",{\"a\":1}".repeat(width - 1) + "],[]]";
    try (final var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      final long other = writer.getRightSiblingKey();
      writer.moveToFirstChild();
      for (int skipped = 0; skipped < width - CHANGED; skipped++) {
        writer.moveToRightSibling();
      }
      final long[] children = new long[CHANGED];
      for (int index = 0; index < CHANGED; index++) {
        children[index] = writer.getNodeKey();
        writer.moveToRightSibling();
      }
      edit.apply(writer, children, other);
      writer.commit();
    }
  }
}
