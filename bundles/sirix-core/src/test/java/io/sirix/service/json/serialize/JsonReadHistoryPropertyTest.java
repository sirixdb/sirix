package io.sirix.service.json.serialize;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.ArrayValue;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectRecordValue;
import io.sirix.access.trx.node.json.objectvalue.ObjectValue;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.service.json.serialize.JsonReadModel.Metadata;
import io.sirix.service.json.serialize.JsonReadModel.Read;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import net.jqwik.api.Assume;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * REST-224 for every revision of an edited resource. Random edits, rollbacks, reverts and a final
 * truncation run against the engine and against a plain tree; after a reopen each revision is read
 * and held against the tree it had when it was committed.
 */
@Verifies("REST-224")
final class JsonReadHistoryPropertyTest {
  private static final JsonNodeFactory JSON = JsonNodeFactory.instance;
  private static final int[] WINDOWS = {1, 3, 8};

  /** A node of the plain tree: a container of the given kind, or a number. */
  private static final class Item {
    private enum Kind {
      OBJECT, ARRAY, NUMBER
    }

    private final long key;
    private final String name;
    private final Kind kind;
    private final int number;
    private final List<Item> children = new ArrayList<>();

    private Item(final long key, final String name, final Kind kind, final int number) {
      this.key = key;
      this.name = name;
      this.kind = kind;
      this.number = number;
    }

    private Item copy() {
      final var copy = new Item(key, name, kind, number);
      children.forEach(child -> copy.children.add(child.copy()));
      return copy;
    }

    private JsonNode json() {
      switch (kind) {
        case OBJECT -> {
          final ObjectNode object = JSON.objectNode();
          children.forEach(child -> object.set(child.name, child.json()));
          return object;
        }
        case ARRAY -> {
          final ArrayNode array = JSON.arrayNode();
          children.forEach(child -> array.add(child.json()));
          return array;
        }
        default -> {
          return JSON.numberNode(number);
        }
      }
    }

    private void collect(final List<Item> items) {
      items.add(this);
      children.forEach(child -> child.collect(items));
    }

    private List<Item> all() {
      final var items = new ArrayList<Item>();
      collect(items);
      return items;
    }

    private JsonReadModel model() {
      return new JsonReadModel(json().toString(), all().stream().map(item -> item.key).iterator());
    }
  }

  @Property(tries = 48)
  void everyRevisionAnswersTheDocumentItHeld(@ForAll final VersioningType versioning,
      @ForAll @IntRange(max = 2) final int window, @ForAll final long seed) throws Exception {
    // Fragment chains longer than a window of 1 fail in the storage engine itself; #1682 repairs it.
    Assume.that(WINDOWS[window] > 1 || versioning == VersioningType.FULL || versioning == VersioningType.DIFFERENTIAL);
    final var random = new Random(seed);
    final Path directory = Files.createTempDirectory("json-read-history");
    final Path path = directory.resolve("db");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try {
      final List<Item> revisions = write(path, versioning, WINDOWS[window], random);
      try (final var stored = new JsonReadFixture(path)) {
        for (int revision = 1; revision <= revisions.size(); revision++) {
          final JsonReadModel model = revisions.get(revision - 1).model();
          for (final long nodeId : model.keys()) {
            for (final Metadata metadata : Metadata.values()) {
              model.check(Read.of(metadata, nodeId, null, null, null, true),
                  stored.answer(Read.of(metadata, nodeId, null, null, null, true), true, revision));
              final Read limited = Read.of(metadata, nodeId, limit(random), limit(random), limit(random), false);
              model.check(limited, stored.answer(limited, false, revision));
              final Read page = limited.page(1 + random.nextInt(3), null);
              model.check(page, stored.answer(page, true, revision));
            }
          }
        }
      }
    } finally {
      if (Files.exists(path)) {
        Databases.removeDatabase(path);
      }
      Files.delete(directory);
    }
  }

  private static Long limit(final Random random) {
    return random.nextInt(3) == 0
        ? null
        : Long.valueOf(random.nextInt(7));
  }

  /** Runs random edits and returns the tree of every revision that is left at the end. */
  private static List<Item> write(final Path path, final VersioningType versioning, final int window,
      final Random random) {
    final var revisions = new ArrayList<Item>();
    try (final var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder("res")
                                                   .versioningApproach(versioning)
                                                   .maxNumberOfRevisionsToRestore(window)
                                                   .build());
      try (final var session = database.beginResourceSession("res")) {
        Item tree;
        try (final var writer = session.beginNodeTrx()) {
          final boolean object = random.nextBoolean();
          if (object) {
            writer.insertObjectAsFirstChild();
          } else {
            writer.insertArrayAsFirstChild();
          }
          tree = new Item(writer.getNodeKey(), null, object
              ? Item.Kind.OBJECT
              : Item.Kind.ARRAY, 0);
          writer.commit();
          revisions.add(tree.copy());
        }
        int names = 0;
        for (int step = 0; step < 10; step++) {
          try (final var writer = session.beginNodeTrx()) {
            if (random.nextInt(5) == 0) {
              final int target = 1 + random.nextInt(revisions.size());
              writer.revertTo(target);
              tree = revisions.get(target - 1).copy();
            }
            final int edits = 1 + random.nextInt(8);
            for (int edit = 0; edit < edits; edit++) {
              edit(writer, tree, random, "n" + names++);
            }
            if (random.nextInt(5) == 0) {
              writer.rollback();
              tree = revisions.getLast().copy();
            } else {
              writer.commit();
              revisions.add(tree.copy());
            }
          }
        }
        // Only after the last commit: names committed behind a truncation in the same process are read
        // from a names cache that truncateTo leaves stale; #1677 repairs it.
        if (random.nextBoolean()) {
          final int target = 1 + random.nextInt(revisions.size());
          try (final var writer = session.beginNodeTrx()) {
            writer.truncateTo(target);
            writer.rollback();
          }
          revisions.subList(target, revisions.size()).clear();
        }
        assertEquals(revisions.size(), session.getMostRecentRevisionNumber());
      }
    }
    return revisions;
  }

  /** Removes a node below the root or adds an empty container or a number at a random place. */
  private static void edit(final JsonNodeTrx writer, final Item tree, final Random random, final String name) {
    final List<Item> containers = tree.all().stream().filter(item -> item.kind != Item.Kind.NUMBER).toList();
    final Item parent = containers.get(random.nextInt(containers.size()));
    if (random.nextInt(3) == 0 && !parent.children.isEmpty()) {
      final Item removed = parent.children.remove(random.nextInt(parent.children.size()));
      assertTrue(writer.moveTo(removed.key));
      writer.remove();
      return;
    }
    final Item.Kind kind = Item.Kind.values()[random.nextInt(3)];
    final int number = random.nextInt(100);
    final int position = random.nextInt(parent.children.size() + 1);
    assertTrue(writer.moveTo(position == 0
        ? parent.key
        : parent.children.get(position - 1).key));
    if (parent.kind == Item.Kind.OBJECT) {
      final ObjectRecordValue<?> value = switch (kind) {
        case OBJECT -> new ObjectValue();
        case ARRAY -> new ArrayValue();
        case NUMBER -> new NumberValue(number);
      };
      if (position == 0) {
        writer.insertObjectRecordAsFirstChild(name, value);
      } else {
        writer.insertObjectRecordAsRightSibling(name, value);
      }
    } else if (position == 0) {
      switch (kind) {
        case OBJECT -> writer.insertObjectAsFirstChild();
        case ARRAY -> writer.insertArrayAsFirstChild();
        case NUMBER -> writer.insertNumberValueAsFirstChild(number);
      }
    } else {
      switch (kind) {
        case OBJECT -> writer.insertObjectAsRightSibling();
        case ARRAY -> writer.insertArrayAsRightSibling();
        case NUMBER -> writer.insertNumberValueAsRightSibling(number);
      }
    }
    parent.children.add(position, new Item(writer.getNodeKey(), parent.kind == Item.Kind.OBJECT
        ? name
        : null, kind, number));
  }
}
