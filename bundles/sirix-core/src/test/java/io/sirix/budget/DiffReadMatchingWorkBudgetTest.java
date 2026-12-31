package io.sirix.budget;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.serialize.DiffReadSerializer;
import io.sirix.service.json.serialize.DiffReadWork;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-309 clause 8: matching the two child lists of a retained parent whose common children keep
 * their order takes at most {@code 2 × (w_old + w_new)} steps, at two widths; only a permutation
 * may take the subsequence pass. The observer that counts is absent in production.
 */
final class DiffReadMatchingWorkBudgetTest {
  @TempDir
  Path directory;

  @Test
  void anUnchangedOrderIsMatchedWithoutTheSubsequencePass() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      for (final int width : new int[] {1_000, 10_000}) {
        final String resource = "width" + width;
        database.createResource(ResourceConfiguration.newBuilder(resource).storeDiffs(false).build());
        try (var session = database.beginResourceSession(resource)) {
          final long root = revisions(session, width);
          // Revision 2 deleted the first and inserted three children, among them one at each end.
          final Map<Long, Long> ordered = steps(session, 1, 2);
          final long widths = width + (width + 2L);
          assertTrue(ordered.containsKey(root), "control: the array's child lists were matched");
          assertTrue(ordered.get(root) >= widths, "control: every child position was stored or looked up");
          assertTrue(ordered.get(root) <= 2 * widths, "steps=" + ordered.get(root) + " for widths " + widths);
          // Revision 3 moved the last child to the front: the positive control of the counter.
          final Map<Long, Long> permuted = steps(session, 2, 3);
          assertTrue(permuted.get(root) > 2 * 2 * (width + 2L), "a permutation takes the subsequence pass");
          // Revision 4 changed one value and no child list, so nothing is matched.
          assertEquals(Map.of(), steps(session, 3, 4));
        }
      }
    }
  }

  private static long revisions(final JsonResourceSession session, final int width) {
    try (var writer = session.beginNodeTrx()) {
      final String json =
          IntStream.range(0, width).mapToObj(Integer::toString).collect(Collectors.joining(",", "[", "]"));
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      final long root = writer.getNodeKey();

      writer.moveToFirstChild();
      writer.remove();
      writer.moveTo(root);
      writer.insertNumberValueAsFirstChild(-1);
      writer.moveToRightSibling();
      writer.insertNumberValueAsRightSibling(-2);
      writer.moveTo(root);
      writer.insertNumberValueAsLastChild(-3);
      writer.commit();

      writer.moveTo(root);
      final long last = writer.getLastChildKey();
      writer.moveTo(root);
      writer.moveSubtreeToFirstChild(last);
      writer.commit();

      writer.moveTo(root);
      writer.moveToFirstChild();
      writer.setNumberValue(-4);
      writer.commit();
      return root;
    }
  }

  private static Map<Long, Long> steps(final JsonResourceSession session, final int oldRevision,
      final int newRevision) {
    final Map<Long, Long> steps = new HashMap<>();
    final var work = new DiffReadWork(() -> false, new DiffReadWork.Observer() {
      // Without @Override this class also compiles, and then fails, before the event exists (CONV-308).
      @SuppressWarnings("java:S1161")
      public void matchingSteps(final long parent, final long count) {
        steps.merge(parent, count, Long::sum);
      }
    });
    try (var before = session.beginNodeReadOnlyTrx(oldRevision);
        var after = session.beginNodeReadOnlyTrx(newRevision)) {
      new DiffReadSerializer(before, after, "db", session.getResourceConfig().getName(), 0, false, -1, false, -1, false,
          Long.MAX_VALUE, 5000, 8, false, new ByteArrayOutputStream(), work).serialize();
    }
    return steps;
  }
}
