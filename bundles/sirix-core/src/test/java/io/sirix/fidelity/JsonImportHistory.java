package io.sirix.fidelity;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.diff.algorithm.fmse.json.JsonFMSE;
import io.sirix.diff.service.JsonFMSEImport;
import io.sirix.fidelity.JsonHistory.Kind;
import io.sirix.fidelity.JsonHistory.Node;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.serialize.JsonSerializer;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import java.io.StringReader;
import java.io.StringWriter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import org.jspecify.annotations.Nullable;

/**
 * Imports one random document after the other into a resource: the store finds the edits, and every
 * revision must be the document given, now and after it is opened again.
 */
final class JsonImportHistory implements AutoCloseable {

  private static final String RESOURCE = "resource";

  private final SplittableRandom random;
  private final Path store;
  final List<String> log = new ArrayList<>();
  private final List<Node> revisions = new ArrayList<>();
  private Database<JsonResourceSession> database;
  private JsonResourceSession session;

  JsonImportHistory(final Path store, final long seed) {
    this.store = store;
    random = new SplittableRandom(seed);
    final VersioningType versioning =
        VersioningType.values()[(int) Math.floorMod(seed, VersioningType.values().length)];
    Databases.createJsonDatabase(new DatabaseConfiguration(store.resolve("db")));
    database = Databases.openJsonDatabase(store.resolve("db"));
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .versioningApproach(versioning)
                                                 .maxNumberOfRevisionsToRestore(1 + random.nextInt(4))
                                                 .buildPathSummary(random.nextInt(4) != 0)
                                                 .useDeweyIDs(random.nextBoolean())
                                                 .build());
    session = database.beginResourceSession(RESOURCE);
    final Node first = document();
    log.add(JsonHistory.json(first, true));
    try (JsonNodeTrx writer = session.beginNodeTrx()) {
      new JsonShredder.Builder(writer, JsonShredder.createStringReader(JsonHistory.json(first, true)),
          InsertPosition.AS_FIRST_CHILD).commitAfterwards().build().call();
    }
    revisions.add(first);
    check();
  }

  void run(final int steps) {
    for (int step = 0; step < steps; step++) {
      final Node next = random.nextInt(4) == 0
          ? document()
          : edited(revisions.getLast());
      final String json = JsonHistory.json(next, true);
      log.add(json);
      final Path given = store.resolve("given" + step);
      new JsonFMSEImport().shredder(JsonShredder.createStringReader(json), given);
      try (var other = Databases.openJsonDatabase(given);
          var source = other.beginResourceSession("shredded");
          JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx();
          JsonNodeTrx writer = session.beginNodeTrx();
          JsonFMSE diff = JsonFMSE.createInstance()) {
        diff.diff(writer, reader);
      }
      revisions.add(next);
      check();
    }
    session.close();
    database.close();
    Databases.clearGlobalCaches();
    database = Databases.openJsonDatabase(store.resolve("db"));
    session = database.beginResourceSession(RESOURCE);
    check();
  }

  private void check() {
    final StringWriter text = new StringWriter();
    JsonSerializer.newBuilder(session, text).build().call();
    JsonHistory.compare(revisions.getLast(), JsonText.parse(new StringReader(text.toString())), "newest revision");
  }

  private Node document() {
    return tree(null, random.nextInt(5));
  }

  private Node edited(final Node document) {
    final Node copy = document.copy();
    for (int edits = 1 + random.nextInt(4); edits > 0; edits--) {
      final List<Node> all = new ArrayList<>();
      collect(copy, all);
      final Node node = all.get(random.nextInt(all.size()));
      if (node.parent == null) {
        continue;
      }
      final Node parent = node.parent;
      switch (random.nextInt(5)) {
        case 0 -> parent.children.remove(node);
        case 1 -> parent.add(node.index(), tree(name(parent), 2));
        case 2 -> {
          parent.children.remove(node);
          parent.add(random.nextInt(parent.children.size() + 1), node);
        }
        case 3 -> node.name = name(parent);
        default -> {
          final Node other = tree(node.name, 1);
          parent.children.set(node.index(), other);
          other.parent = parent;
        }
      }
    }
    unique(copy);
    return copy;
  }

  /** An object of the model has no two members of one name. */
  private static void unique(final Node node) {
    final List<String> names = new ArrayList<>();
    node.children.removeIf(child -> {
      if (child.name == null) {
        return false;
      }
      if (names.contains(child.name)) {
        return true;
      }
      names.add(child.name);
      return false;
    });
    node.children.forEach(JsonImportHistory::unique);
  }

  private static void collect(final Node node, final List<Node> all) {
    all.add(node);
    node.children.forEach(child -> collect(child, all));
  }

  private @Nullable String name(final Node parent) {
    if (parent.kind != Kind.OBJECT) {
      return null;
    }
    return random.nextInt(4) == 0
        ? RandomText.name(random, 0)
        : String.valueOf((char) ('a' + random.nextInt(4)));
  }

  private Node tree(final @Nullable String name, final int depth) {
    if (depth == 0 || random.nextInt(4) == 0) {
      return scalar(name);
    }
    final Node node = new Node(name, random.nextBoolean()
        ? Kind.OBJECT
        : Kind.ARRAY, null);
    for (int children = random.nextInt(5); children > 0; children--) {
      node.add(node.children.size(), tree(name(node), depth - 1));
    }
    unique(node);
    return node;
  }

  private Node scalar(final @Nullable String name) {
    return switch (random.nextInt(8)) {
      case 0 -> new Node(name, Kind.NULL, null);
      case 1 -> new Node(name, Kind.BOOLEAN, random.nextBoolean());
      case 2, 3 -> new Node(name, Kind.NUMBER, random.nextInt(4));
      case 4 -> new Node(name, Kind.STRING, RandomText.text(random, 0));
      default -> new Node(name, Kind.STRING, "word " + random.nextInt(5));
    };
  }

  @Override
  public void close() {
    session.close();
    database.close();
  }
}
