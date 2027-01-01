package io.sirix.durability;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.json.objectvalue.NumberValue;
import io.sirix.api.Database;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.path.summary.PathNode;
import io.sirix.index.path.summary.PathSummaryReader;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * FMT-506 and TXN-914: a store whose steps give a path class the flag of a repeated name, keep it
 * when the second member is gone, and go back to a revision without it by a revert and by a
 * truncation.
 */
public final class RepeatedNamesHistory implements ModelledHistory {

  /** How many different steps there are. */
  public static final int STEPS = 7;

  private static final String RESOURCE = "resource";

  /** The member names of a revision in document order, and the names of the classes with the flag. */
  private record Revision(List<String> names, Set<String> repeated) {
  }

  private static final Revision EMPTY = new Revision(List.of(), Set.of());
  private static final Revision FIRST = new Revision(List.of("a", "b", "c"), Set.of());

  private final VersioningType versioning;
  private final Path location;
  private final List<Revision> revisions = new ArrayList<>(List.of(EMPTY));

  private int step;

  public RepeatedNamesHistory(final VersioningType versioning, final Path location) {
    this.versioning = versioning;
    this.location = location;
  }

  @Override
  public void create() {
    Databases.createJsonDatabase(new DatabaseConfiguration(location));
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(location)) {
      database.createResource(
          ResourceConfiguration.newBuilder(RESOURCE).buildPathSummary(true).versioningApproach(versioning).build());
      try (final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader("{\"a\":1,\"b\":{\"c\":2}}"),
            JsonNodeTrx.Commit.NO);
        writer.commit();
      }
    }
    revisions.add(FIRST);
  }

  @Override
  public String step() {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(location);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.moveToDocumentRoot();
      writer.moveToFirstChild();
      return switch (step++ % STEPS) {
        case 1 -> {
          writer.moveToLastChild();
          writer.remove();
          yield commit(writer, "remove the second a", List.of("a", "b", "c"), Set.of("a"));
        }
        case 2 -> {
          writer.moveToLastChild();
          insert(writer, "c");
          yield commit(writer, "insert a second c", List.of("a", "b", "c", "c"), Set.of("a", "c"));
        }
        case 3 -> {
          writer.revertTo(1);
          yield commit(writer, "revert to the first revision", FIRST.names(), FIRST.repeated());
        }
        case 4 -> {
          insert(writer, "b");
          yield commit(writer, "insert a second b", List.of("a", "b", "c", "b"), Set.of("b"));
        }
        case 5 -> {
          writer.truncateTo(1);
          revisions.subList(2, revisions.size()).clear();
          yield "truncate to the first revision";
        }
        default -> {
          insert(writer, "a");
          final List<String> names = new ArrayList<>(revisions.getLast().names());
          names.add("a");
          yield commit(writer, "insert one more a", names, Set.of("a"));
        }
      };
    }
  }

  private static void insert(final JsonNodeTrx writer, final String name) {
    writer.insertObjectRecordAsLastChild(name, new NumberValue(3));
  }

  private String commit(final JsonNodeTrx writer, final String what, final List<String> names,
      final Set<String> repeated) {
    writer.commit();
    revisions.add(new Revision(names, repeated));
    return what;
  }

  @Override
  public void revertedElsewhere(final int revision) {
    revisions.add(revisions.get(revision));
  }

  @Override
  public int newestRevision() {
    return revisions.size() - 1;
  }

  @Override
  public RepeatedNamesHistory continuedAt(final Path copy, final int newest) {
    final RepeatedNamesHistory continued = new RepeatedNamesHistory(versioning, copy);
    continued.revisions.addAll(revisions.subList(1, newest + 1));
    continued.step = step;
    return continued;
  }

  @Override
  public int recoveredRevision(final Path crashed) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(crashed);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      return session.getMostRecentRevisionNumber();
    }
  }

  @Override
  public long everyRevision(final Path store, final int newest, final String what, final boolean recovered) {
    Databases.clearGlobalCaches();
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(store);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
      assertEquals(newest, session.getMostRecentRevisionNumber(), what);
      for (int revision = 1; revision <= newest; revision++) {
        final Revision expected = revisions.get(revision);
        final String where = what + ", revision " + revision;
        try (final JsonNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx(revision)) {
          assertEquals(expected.names(), names(reader), where);
        }
        try (final PathSummaryReader summary = session.openPathSummary(revision)) {
          assertEquals(new TreeSet<>(expected.repeated()), repeated(summary), where);
        }
      }
    }
    return newest;
  }

  private static List<String> names(final JsonNodeReadOnlyTrx reader) {
    final List<String> names = new ArrayList<>();
    for (final DescendantAxis axis = new DescendantAxis(reader); axis.hasNext();) {
      axis.nextLong();
      if (reader.getName() != null) {
        names.add(reader.getName().getLocalName());
      }
    }
    return names;
  }

  private static Set<String> repeated(final PathSummaryReader summary) {
    final Set<String> names = new TreeSet<>();
    for (final DescendantAxis axis = new DescendantAxis(summary); axis.hasNext();) {
      axis.nextLong();
      final PathNode path = summary.getPathNode();
      if (path != null && path.isNameRepeated()) {
        names.add(summary.getName().getLocalName());
      }
    }
    return names;
  }

  @Override
  public Phrases.Use valuePageUse() {
    throw new UnsupportedOperationException("This store has no projection.");
  }
}
