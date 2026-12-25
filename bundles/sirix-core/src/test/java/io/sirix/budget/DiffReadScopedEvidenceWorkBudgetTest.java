package io.sirix.budget;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.serialize.DiffReadSerializer;
import io.sirix.service.json.serialize.DiffReadWork;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.function.LongConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-309 clause 9: the computed source of a subtree scope costs what its changes cost, not what
 * the scope holds, unless so much changed elsewhere that comparing the scope is cheaper.
 */
final class DiffReadScopedEvidenceWorkBudgetTest {
  private static final int[] SIZES = {1_000, 100_000};
  private static final int ELSEWHERE = 4_000;
  /** The page loads REST-310 counts for the record pages of one leaf in both revisions. */
  private static final int LEAF_PAIR = 32;

  @TempDir
  Path directory;

  private record Sample(int changes, long reads) {
  }

  private record Keys(long scope, long elsewhere) {
  }

  @ParameterizedTest
  @EnumSource(value = HashType.class, names = {"NONE", "ROLLING"})
  void aChangedScopeCostsTheSameBesideALargerUnchangedSubtree(final HashType hash) {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      final Sample[] samples = new Sample[SIZES.length];
      for (int i = 0; i < SIZES.length; i++) {
        final String resource = "size" + SIZES[i];
        database.createResource(ResourceConfiguration.newBuilder(resource).hashType(hash).storeDiffs(false).build());
        try (var session = database.beginResourceSession(resource)) {
          final Keys keys = revisions(session, SIZES[i]);
          for (final boolean old : new boolean[] {false, true}) {
            final Sample sample = read(session, 1, 2, keys.scope, old, -1);
            assertEquals(2, sample.changes);
            assertTrue(sample.reads > 0, "control: the counter is live");
            samples[i] = sample;
          }

          // Revision 3 changes thousands of records elsewhere. The small scope is then compared itself,
          // at a cost its own size bounds (clause 4), and answers as before.
          final Sample crowded = read(session, 1, 3, keys.scope, false, -1);
          assertEquals(2, crowded.changes);
          final long records = 2L * (SIZES[i] + 6);
          assertTrue(crowded.reads <= 4 * (records + 50) + 16, "reads=" + crowded.reads + " for records " + records);
          if (SIZES[i] < ELSEWHERE) {
            assertTrue(crowded.reads < ELSEWHERE * 2L, "the changes elsewhere are not all read: " + crowded.reads);
          }

          // The control reads the scope as a child range, which declines the evidence.
          final Sample full = read(session, 1, 2, 0, false, keys.scope);
          assertEquals(2, full.changes);
          assertTrue(full.reads > SIZES[i], "control: the full comparison visits the unchanged list");
        }
      }
      assertEquals(samples[0].reads, samples[1].reads, "record reads must not grow with the unchanged list");
      assertTrue(samples[1].reads < 200, "two changes at depth two: " + samples[1].reads);
    }
  }

  /**
   * The exact edge: the evidence is used as long as its cost, counted here from the keys alone, is at
   * most half the records of the scope, and the scope is compared from the next read on. A record of
   * the unchanged list is read exactly when the scope is compared.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void theEvidenceIsUsedUpToHalfTheRecordsOfTheScope(final boolean nested) {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final int changed = 100;
    final Set<Long> slack = new HashSet<>();
    try (var database = Databases.openJsonDatabase(path)) {
      // A nested number has an array of its own, one more record on its path in both revisions.
      final int edge = nested
          ? 1_210
          : 810;
      for (int size = edge - 8; size < edge + 12; size++) {
        final String resource = "size" + size;
        database.createResource(
            ResourceConfiguration.newBuilder(resource).hashType(HashType.NONE).storeDiffs(false).build());
        try (var session = database.beginResourceSession(resource)) {
          final long scope;
          final long inner;
          final Set<Long> updated = new HashSet<>();
          final Set<Long> paths = new HashSet<>();
          try (var writer = session.beginNodeTrx()) {
            writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[[1," + numbers(size) + ",2]," + (nested
                ? "[" + "[0],".repeat(changed - 1) + "[0]]"
                : numbers(changed)) + "]"), JsonNodeTrx.Commit.NO);
            writer.commit();
            writer.moveToDocumentRoot();
            writer.moveToFirstChild();
            paths.add(writer.getParentKey());
            paths.add(writer.getNodeKey());
            writer.moveToFirstChild();
            scope = writer.getNodeKey();
            writer.moveToRightSibling();
            paths.add(writer.getNodeKey());
            writer.moveToFirstChild();
            do {
              if (nested) {
                paths.add(writer.getNodeKey());
                writer.moveToFirstChild();
              }
              writer.setNumberValue(-1);
              updated.add(writer.getNodeKey());
              if (nested) {
                writer.moveToParent();
              }
            } while (writer.moveToRightSibling());
            writer.commit();
            writer.moveTo(scope);
            writer.moveToFirstChild();
            writer.moveToRightSibling();
            writer.moveToFirstChild();
            inner = writer.getNodeKey();
          }
          paths.addAll(updated);
          final long leaves = updated.stream().map(key -> key / 1024).distinct().count();
          final long cost = 2 * leaves + 2L * updated.size() + 2L * paths.size();
          // The scope, its two numbers and the list with its members.
          final long left = (size + 4) / 2 - cost;
          slack.add(left);
          assertEquals(left < 0, positions(session, 1, 2, scope, false).contains(inner),
              "size " + size + " leaves " + left + " reads over");
        }
      }
    }
    assertTrue(slack.contains(0L) && slack.contains(-1L), "control: the edge is among the cases: " + slack);
  }

  /** The records of the side the request selects decide, not those of the other one. */
  @Test
  void theSelectedSideOfTheScopeDecides() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").hashType(HashType.NONE).storeDiffs(false).build());
      try (var session = database.beginResourceSession("r")) {
        final long scope;
        final long inner;
        try (var writer = session.beginNodeTrx()) {
          writer.insertSubtreeAsFirstChild(
              JsonShredder.createStringReader("[[" + numbers(10) + "]," + numbers(ELSEWHERE) + "]"),
              JsonNodeTrx.Commit.NO);
          writer.commit();
          writer.moveToDocumentRoot();
          writer.moveToFirstChild();
          writer.moveToFirstChild();
          scope = writer.getNodeKey();
          writer.moveToRightSibling();
          final long moved = writer.getNodeKey();
          writer.moveTo(scope);
          writer.moveToFirstChild();
          final long list = writer.getNodeKey();
          writer.moveToFirstChild();
          inner = writer.getNodeKey();
          // The long list becomes a child of the scope: few records change, and the scope grows from
          // 12 records to thousands.
          writer.moveTo(list);
          writer.moveSubtreeToRightSibling(moved);
          writer.commit();
        }
        assertTrue(positions(session, 1, 2, scope, true).contains(inner), "12 records do not pay for the evidence");
        assertFalse(positions(session, 1, 2, scope, false).contains(inner), "thousands of records do");
      }
    }
  }

  /**
   * Gathering evidence ends with the allowance: a tiny scope loads no changed page of the document.
   */
  @Test
  void aTinyScopeLoadsNoChangedPageOfTheDocument() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r").hashType(HashType.NONE).storeDiffs(false).build());
      try (var session = database.beginResourceSession("r")) {
        final Keys keys = revisions(session, 1);
        final long number;
        try (var reader = session.beginNodeReadOnlyTrx(1)) {
          reader.moveTo(keys.scope);
          reader.moveToFirstChild();
          reader.moveToRightSibling();
          // The list with its only number: two records, which pay for one read.
          number = reader.getNodeKey();
        }
        assertTrue(pageLoads(session, number) < LEAF_PAIR, "the index above the leaves is all it looks at");
        assertTrue(pageLoads(session, 0) >= LEAF_PAIR, "control: the whole document loads changed pages");
      }
    }
  }

  /** Without stored counts nothing tells how large the scope is, so it is compared. */
  @Test
  void aScopeWithoutStoredCountsIsCompared() {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("r")
                                                   .hashType(HashType.NONE)
                                                   .descendantCounts(false)
                                                   .storeDiffs(false)
                                                   .build());
      try (var session = database.beginResourceSession("r")) {
        final Keys keys = revisions(session, SIZES[0]);
        final Sample sample = read(session, 1, 2, keys.scope, false, -1);
        assertEquals(2, sample.changes);
        assertTrue(sample.reads > SIZES[0], "reads=" + sample.reads);
      }
    }
  }

  /**
   * The scope {@code [1,[0..size),2]} with two updates in revision 2, beside a list revision 3
   * rewrites.
   */
  private static Keys revisions(final JsonResourceSession session, final int size) {
    try (var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(
          JsonShredder.createStringReader("[[1," + numbers(size) + ",2]," + numbers(ELSEWHERE) + "]"),
          JsonNodeTrx.Commit.NO);
      writer.commit();
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      writer.moveToFirstChild();
      final long scope = writer.getNodeKey();
      writer.moveToRightSibling();
      final long elsewhere = writer.getNodeKey();
      writer.moveTo(scope);
      writer.moveToFirstChild();
      writer.setNumberValue(-1);
      writer.moveTo(scope);
      writer.moveToLastChild();
      writer.setNumberValue(-2);
      writer.commit();
      writer.moveTo(elsewhere);
      writer.moveToFirstChild();
      do {
        writer.setNumberValue(-3);
      } while (writer.moveToRightSibling());
      writer.commit();
      return new Keys(scope, elsewhere);
    }
  }

  private static String numbers(final int count) {
    final StringBuilder json = new StringBuilder(count * 7).append('[');
    for (int value = 0; value < count; value++) {
      json.append(value == 0
          ? ""
          : ",").append(value);
    }
    return json.append(']').toString();
  }

  private static int pageLoads(final JsonResourceSession session, final long node) {
    final int[] loads = new int[1];
    diff(session, 1, 3, node, false, -1, new DiffReadWork.Observer() {
      @Override
      public void pageLoads(final int count) {
        loads[0] += count;
      }
    });
    return loads[0];
  }

  private static Set<Long> positions(final JsonResourceSession session, final int oldRevision, final int newRevision,
      final long node, final boolean old) {
    final Set<Long> positions = new HashSet<>();
    diff(session, oldRevision, newRevision, node, old, -1, records(positions::add));
    return positions;
  }

  /**
   * Scope {@code node}; with {@code child} set, the root value restricted to that one child instead.
   */
  private static Sample read(final JsonResourceSession session, final int oldRevision, final int newRevision,
      final long node, final boolean old, final long child) {
    final long[] reads = new long[1];
    final JsonObject diff = diff(session, oldRevision, newRevision, node, old, child, records(key -> reads[0]++));
    return new Sample(diff.get("totalChanges").getAsInt(), reads[0]);
  }

  private static DiffReadWork.Observer records(final LongConsumer reads) {
    return new DiffReadWork.Observer() {
      @Override
      public void recordRead(final long key) {
        reads.accept(key);
      }
    };
  }

  private static JsonObject diff(final JsonResourceSession session, final int oldRevision, final int newRevision,
      final long node, final boolean old, final long child, final DiffReadWork.Observer observer) {
    final var output = new ByteArrayOutputStream();
    try (var before = session.beginNodeReadOnlyTrx(oldRevision);
        var after = session.beginNodeReadOnlyTrx(newRevision)) {
      new DiffReadSerializer(before, after, "db", session.getResourceConfig().getName(), node, old, child, false, child,
          false, Long.MAX_VALUE, 5000, 8, false, output, new DiffReadWork(() -> false, observer)).serialize();
    }
    return JsonParser.parseString(output.toString(StandardCharsets.UTF_8)).getAsJsonObject().getAsJsonObject("diff");
  }
}
