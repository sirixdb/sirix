package io.sirix.budget;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.io.StorageType;
import io.sirix.service.json.serialize.DiffReadSerializer;
import io.sirix.service.json.serialize.DiffReadWork;
import io.sirix.service.json.shredder.JsonShredder;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-304/307/308/309: scoped equality proof must skip hidden descendants, at each of CONF-110's
 * three legal hash and descendant-count combinations.
 */
@Isolated
final class DiffReadScopedWorkBudgetTest {
  /**
   * CONF-110's three legal hash and descendant-count combinations; ROLLING without counts is refused
   * at resource creation, and hashes off with counts on is the product default.
   */
  private static final List<Setting> SETTINGS = List.of(new Setting(HashType.ROLLING, true),
      new Setting(HashType.NONE, true), new Setting(HashType.NONE, false));

  @TempDir
  Path directory;

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void scopedNoOpReadsDoNotVisitGrowingHiddenSubtrees(final StorageType storage) {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      for (final Setting setting : SETTINGS) {
        final long[] baseline = new long[6];
        for (final int width : new int[] {1000, 10000}) {
          final String resource = setting.name() + width;
          database.createResource(ResourceConfiguration.newBuilder(resource)
                                                       .hashKind(setting.hash())
                                                       .descendantCounts(setting.counts())
                                                       .storageType(storage)
                                                       .storeDiffs(false)
                                                       .build());
          try (var session = database.beginResourceSession(resource)) {
            final Keys keys = revisions(session, width);
            for (int scope = 0; scope < baseline.length; scope++) {
              final boolean range = scope >= 4;
              final long node = scope < 2 || scope == 4
                  ? 0
                  : keys.root;
              final Sample sample = read(session, keys, 2, node, (scope & 1) != 0, range, 2);
              assertEquals(0, sample.hiddenReads, "immutable hidden descendants must not be positioned");
              assertEquals(0, sample.body.getAsJsonObject("diff").get("totalChanges").getAsLong());
              final JsonObject metadata = sample.body.getAsJsonObject("metadata");
              final boolean counted = setting.counts();
              assertEquals(counted, metadata.get("exact").getAsBoolean());
              assertEquals(setting.hash() != HashType.NONE,
                  sample.body.getAsJsonObject("diff").get("hashed").getAsBoolean());
              assertEquals(counted, metadata.has("descendantCount"));
              if (counted) {
                assertEquals(width + 2, metadata.get("descendantCount").getAsLong());
                assertEquals(width + (range
                    ? 2
                    : 3), metadata.get("size").getAsLong());
              } else {
                assertEquals(range
                    ? 2
                    : 3, metadata.get("size").getAsLong());
              }
              assertEquals(metadata.get("size"), metadata.get("oldSize"));
              final var children = sample.body.getAsJsonArray("value");
              assertEquals(range
                  ? 1
                  : 2, children.size());
              final JsonObject branch = children.get(0).getAsJsonObject();
              assertEquals(keys.branch, branch.getAsJsonObject("metadata").get("nodeKey").getAsLong());
              assertTrue(branch.getAsJsonObject("metadata").get("collapsed").getAsBoolean());
              assertTrue(branch.getAsJsonArray("value").isEmpty());
              if (width == 1000) {
                baseline[scope] = sample.reads;
              } else {
                assertEquals(baseline[scope], sample.reads, "work must not grow with hidden descendants");
              }
            }
            assertThrows(IllegalArgumentException.class, () -> readRangeWithOldBound(session, keys));
          }
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(value = StorageType.class, names = {"FILE_CHANNEL", "MEMORY_MAPPED"})
  void changedEndpointsStayVisibleAndRangesExcludeOutsideChanges(final StorageType storage) {
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      for (final Setting setting : SETTINGS) {
        database.createResource(ResourceConfiguration.newBuilder(setting.name())
                                                     .hashKind(setting.hash())
                                                     .descendantCounts(setting.counts())
                                                     .storageType(storage)
                                                     .storeDiffs(false)
                                                     .build());
        try (var session = database.beginResourceSession(setting.name())) {
          final Keys keys = revisions(session, 32);
          try (var writer = session.beginNodeTrx()) {
            assertTrue(writer.moveTo(keys.branch));
            assertTrue(writer.moveToFirstChild());
            writer.setNumberValue(1);
            assertTrue(writer.moveTo(keys.tail));
            writer.setNumberValue(2);
            writer.commit();
          }
          for (final boolean old : new boolean[] {false, true}) {
            for (final boolean range : new boolean[] {false, true}) {
              final Sample sample = read(session, keys, 3, keys.root, old, range, 3);
              final JsonObject totals = sample.body.getAsJsonObject("diff");
              assertEquals(range
                  ? 1
                  : 2, totals.get("totalChanges").getAsInt());
              assertEquals(range
                  ? 1
                  : 2, totals.getAsJsonObject("totalChangeCounts").get("updated").getAsInt());
              assertTrue(sample.hiddenReads > 0, "changed-subtree control must position descendants");
              final JsonObject changed = sample.body.getAsJsonArray("value")
                                                    .get(0)
                                                    .getAsJsonObject()
                                                    .getAsJsonArray("value")
                                                    .get(0)
                                                    .getAsJsonObject();
              assertEquals(1, changed.get("value").getAsInt());
              assertEquals(0, changed.getAsJsonObject("metadata").get("oldValue").getAsInt());
              assertEquals("updated", changed.getAsJsonObject("metadata").get("change").getAsString());
              final JsonObject metadata = sample.body.getAsJsonObject("metadata");
              assertEquals(setting.counts(), metadata.get("exact").getAsBoolean());
              assertEquals(setting.counts(), metadata.has("descendantCount"));
            }
          }
        }
      }
    }
  }

  private static Keys revisions(final JsonResourceSession session, final int width) {
    final StringBuilder json = new StringBuilder(width * 2 + 8).append("[[0");
    for (int i = 1; i < width; i++) {
      json.append(",0");
    }
    json.append("],0]");
    try (var writer = session.beginNodeTrx()) {
      writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json.toString()), JsonNodeTrx.Commit.NO);
      writer.commit();
      assertTrue(writer.moveToDocumentRoot());
      assertTrue(writer.moveToFirstChild());
      final long root = writer.getNodeKey();
      assertTrue(writer.moveToFirstChild());
      final long branch = writer.getNodeKey();
      assertTrue(writer.moveToRightSibling());
      final long tail = writer.getNodeKey();
      writer.commit();
      return new Keys(root, branch, tail);
    }
  }

  private static Sample read(final JsonResourceSession session, final Keys keys, final int revision, final long node,
      final boolean old, final boolean range, final int maxLevel) {
    final Counter counter = new Counter(keys);
    final var output = new ByteArrayOutputStream();
    try (var before = session.beginNodeReadOnlyTrx(1); var after = session.beginNodeReadOnlyTrx(revision)) {
      new DiffReadSerializer(before, after, "db", session.getResourceConfig().getName(), node, old, range
          ? keys.branch
          : -1, false,
          range
              ? keys.branch
              : -1,
          false, maxLevel, 5000, 8, false, output, new DiffReadWork(() -> false, counter)).serialize();
    }
    return new Sample(JsonParser.parseString(output.toString(StandardCharsets.UTF_8)).getAsJsonObject(), counter.reads,
        counter.hiddenReads);
  }

  private static void readRangeWithOldBound(final JsonResourceSession session, final Keys keys) {
    try (var before = session.beginNodeReadOnlyTrx(1); var after = session.beginNodeReadOnlyTrx(2)) {
      new DiffReadSerializer(
          before, after, "db", session.getResourceConfig().getName(), keys.root, false, keys.branch, true, keys.branch,
          false, 2, 5000, 8, false, new ByteArrayOutputStream(), new DiffReadWork(() -> false, null)).serialize();
    }
  }

  /** One legal hash and count combination, with a name that identifies its resource. */
  private record Setting(HashType hash, boolean counts) {
    String name() {
      return hash.name() + (counts
          ? "Counted"
          : "Uncounted");
    }
  }

  private record Keys(long root, long branch, long tail) {
  }

  private record Sample(JsonObject body, long reads, long hiddenReads) {
  }

  private static final class Counter implements DiffReadWork.Observer {
    private final Keys keys;
    private long reads;
    private long hiddenReads;

    private Counter(final Keys keys) {
      this.keys = keys;
    }

    @Override
    public void recordRead(final long key) {
      reads++;
      if (key > keys.branch && key < keys.tail) {
        hiddenReads++;
      }
    }
  }
}
