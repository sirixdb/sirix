package io.sirix.revert;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * VER-104 as a property over seeded random histories. Every inserted member carries a name used
 * once in the whole run, so the name is the identity of the node. A model keeps, per committed
 * revision, the live members by node key.
 * <ul>
 * <li>I1: the node-key frontier of revision n is at least the frontier of revision n-1.</li>
 * <li>I2: a node key names the same member in every committed revision in which it exists.</li>
 * <li>I3: an insert takes keys above the frontier of every committed revision.</li>
 * <li>I4: every committed revision, read after a cold reopen, equals the model: a revert
 * republishes its target and nothing else.</li>
 * </ul>
 */
@Verifies("VER-104")
final class NodeKeyAfterRevertPropertyTest {

  private static final String RESOURCE = "resource";

  private static final int STEPS = 120;

  @TempDir
  Path temporary;

  @ParameterizedTest
  @ValueSource(longs = {1L, 2L, 3L, 5L, 8L, 13L, 21L, 34L})
  @DisplayName("VER-104: no node key names two members in any seeded history with reverts")
  void noKeyNamesTwoMembers(final long seed) {
    final Random random = new Random(seed);
    final VersioningType versioning = VersioningType.values()[(int) (seed % VersioningType.values().length)];
    final Path path = temporary.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final List<TreeMap<Long, String[]>> committed = new ArrayList<>(); // index = revision - 1
    int reverts = 0;
    int insertsAfterRevert = 0;
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
      assertTrue(database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).buildPathSummary(true).build()));
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{}"), JsonNodeTrx.Commit.NO);
        writer.commit();
        TreeMap<Long, String[]> live = new TreeMap<>();
        committed.add(new TreeMap<>(live));
        long committedFrontier = writer.getMaxNodeKey();
        boolean revertedSinceCommit = false;
        int names = 0;
        for (int step = 0; step < STEPS; step++) {
          final int choice = random.nextInt(100);
          if (choice < 40) {
            final String name = "m" + names++;
            assertTrue(writer.moveTo(1));
            writer.insertObjectRecordAsLastChild(name, new StringValue(name));
            final long key = writer.getNodeKey();
            assertTrue(key > committedFrontier,
                "I3: " + name + " took key " + key + " at committed frontier " + committedFrontier + ", step " + step);
            live.put(key, new String[] {name, name});
            if (revertedSinceCommit) {
              insertsAfterRevert++;
            }
          } else if (choice < 55 && !live.isEmpty()) {
            final long key = pick(live, random);
            assertTrue(writer.moveTo(key));
            writer.remove();
            live.remove(key);
          } else if (choice < 65 && !live.isEmpty()) {
            final long key = pick(live, random);
            assertTrue(writer.moveTo(key));
            final String value = "u" + step;
            writer.setStringValue(value);
            requireNonNull(live.get(key))[1] = value;
          } else if (choice < 85) {
            writer.commit();
            committed.add(copy(live));
            committedFrontier = writer.getMaxNodeKey();
            revertedSinceCommit = false;
          } else if (choice < 95) {
            final int target = 1 + random.nextInt(committed.size());
            writer.revertTo(target);
            live = copy(committed.get(target - 1));
            assertEquals(committedFrontier, writer.getMaxNodeKey(), "a revert keeps the committed frontier");
            revertedSinceCommit = true;
            reverts++;
          } else {
            writer.rollback();
            live = copy(committed.get(committed.size() - 1));
            assertEquals(committedFrontier, writer.getMaxNodeKey(), "a rollback keeps the committed frontier");
            revertedSinceCommit = false;
          }
        }
        writer.commit();
        committed.add(copy(live));
      }
    }
    assertTrue(reverts > 0 && insertsAfterRevert > 0, "the seed exercises no insert after a revert");

    Databases.clearGlobalCaches();
    final Map<Long, String> owner = new HashMap<>();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(committed.size(), session.getMostRecentRevisionNumber());
      long previousFrontier = 0;
      for (int revision = 1; revision <= committed.size(); revision++) {
        final TreeMap<Long, String[]> expected = committed.get(revision - 1);
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          final long frontier = reader.getMaxNodeKey();
          assertTrue(frontier >= previousFrontier,
              "I1: frontier " + frontier + " < " + previousFrontier + " at revision " + revision);
          previousFrontier = frontier;
          int found = 0;
          for (long key = 2; key <= frontier; key++) {
            if (!reader.moveTo(key) || !reader.isObjectKey()) {
              continue;
            }
            found++;
            final String name = reader.getName().getLocalName();
            final String first = owner.putIfAbsent(key, name);
            assertTrue(first == null || first.equals(name),
                "I2: key " + key + " names " + first + " and " + name + " (revision " + revision + ")");
            final String[] model = expected.get(key);
            assertNotNull(model, "I4: key " + key + " (" + name + ") is not in the model of revision " + revision);
            assertEquals(model[0], name, "I4: name of key " + key + " in revision " + revision);
            assertEquals(model[1], reader.getValue(), "I4: value of key " + key + " in revision " + revision);
          }
          assertEquals(expected.size(), found, "I4: member count of revision " + revision);
        }
      }
    }
  }

  private static long pick(final TreeMap<Long, String[]> live, final Random random) {
    int index = random.nextInt(live.size());
    for (final long key : live.keySet()) {
      if (index-- == 0) {
        return key;
      }
    }
    throw new IllegalStateException();
  }

  private static TreeMap<Long, String[]> copy(final TreeMap<Long, String[]> source) {
    final TreeMap<Long, String[]> copy = new TreeMap<>();
    for (final Map.Entry<Long, String[]> entry : source.entrySet()) {
      copy.put(entry.getKey(), entry.getValue().clone());
    }
    return copy;
  }
}
