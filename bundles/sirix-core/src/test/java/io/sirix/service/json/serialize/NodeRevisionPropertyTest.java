package io.sirix.service.json.serialize;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.service.json.shredder.JsonShredder;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import org.json.JSONException;
import org.json.JSONObject;

import java.io.StringWriter;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** VER-206 / REST-222. Derive each chain from edits, independently of storage and serialization. */
final class NodeRevisionPropertyTest {
  @Property(tries = 24)
  void chainsFollowMultiEditCommits(@ForAll final long seed) throws Exception {
    final var random = new Random(seed);
    final var base = Files.createTempDirectory("node-history");
    final var path = base.resolve("db");
    final var keys = new ArrayList<>(List.of(2L, 3L, 4L));
    final var snapshots = new ArrayList<List<Long>>();
    final var changes = new HashMap<Long, List<Integer>>();
    for (long key = 1; key <= 4; key++) {
      changed(changes, key, 1);
    }
    snapshots.add(List.copyOf(keys));
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try {
      try (var db = Databases.openJsonDatabase(path)) {
        db.createResource(ResourceConfiguration.newBuilder("res").storeChildCount(random.nextBoolean()).build());
        try (var session = db.beginResourceSession("res"); var w = session.beginNodeTrx()) {
          w.insertSubtreeAsFirstChild(JsonShredder.createStringReader("[1,2,3]"));
          int nextValue = 4;
          for (int revision = 2; revision <= 7; revision++) {
            final int edits = 2 + random.nextInt(4);
            for (int edit = 0; edit < edits; edit++) {
              final int index = random.nextInt(keys.size());
              final long key = keys.get(index);
              assertTrue(w.moveTo(key));
              final int action = random.nextInt(3);
              if (action == 0) {
                w.insertNumberValueAsRightSibling(nextValue++);
                changed(changes, 1, revision);
                changed(changes, key, revision);
                if (index + 1 < keys.size()) {
                  changed(changes, keys.get(index + 1), revision);
                }
                keys.add(index + 1, w.getNodeKey());
                changed(changes, w.getNodeKey(), revision);
              } else if (action == 1 && keys.size() > 1) {
                w.remove();
                keys.remove(index);
                changed(changes, 1, revision);
                if (index > 0) {
                  changed(changes, keys.get(index - 1), revision);
                }
                if (index < keys.size()) {
                  changed(changes, keys.get(index), revision);
                }
              } else {
                w.setNumberValue(nextValue++);
                w.setNumberValue(nextValue++);
                changed(changes, key, revision);
              }
            }
            w.commit();
            snapshots.add(List.copyOf(keys));
          }
        }
      }
      try (var db = Databases.openJsonDatabase(path); var session = db.beginResourceSession("res")) {
        for (int revision = 1; revision <= snapshots.size(); revision++) {
          final var out = new StringWriter();
          new JsonSerializer.Builder(session, out).revisions(new int[] {revision}).withMetaData(true).build().call();
          final var root = new JSONObject(out.toString());
          check(root, 1, revision, changes);
          final var children = root.getJSONArray("value");
          final var expectedKeys = snapshots.get(revision - 1);
          assertEquals(expectedKeys.size(), children.length());
          for (int i = 0; i < children.length(); i++) {
            check(children.getJSONObject(i), expectedKeys.get(i), revision, changes);
          }
        }
      }
    } finally {
      Databases.removeDatabase(path);
      Files.delete(base);
    }
  }

  private static void changed(final Map<Long, List<Integer>> changes, final long key, final int revision) {
    final var chain = changes.computeIfAbsent(key, ignored -> new ArrayList<>());
    if (chain.isEmpty() || chain.getLast() != revision) {
      chain.add(revision);
    }
  }

  private static void check(final JSONObject node, final long key, final int revision,
      final Map<Long, List<Integer>> changes) throws JSONException {
    final var metadata = node.getJSONObject("metadata");
    assertEquals(key, metadata.getLong("nodeKey"));
    final var chain = changes.get(key);
    int index = chain.size() - 1;
    while (chain.get(index) > revision) {
      index--;
    }
    final int last = metadata.getInt("lastModifiedRevision");
    final int previous = metadata.getInt("previousRevision");
    assertEquals(chain.get(index), last, "last for " + key + " at " + revision);
    assertEquals(index == 0
        ? -1
        : chain.get(index - 1), previous, "previous for " + key + " at " + revision);
    assertTrue(previous < last);
  }
}
