package io.sirix.index.name;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.node.NodeKind;
import io.sirix.page.NamePage;
import io.sirix.service.InsertPosition;
import io.sirix.service.json.shredder.JsonResourceCopy;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import io.sirix.utils.SirixFiles;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * FMT-503 for a history copy: the copy has the name keys of its source, and a lookup by name finds
 * them there too.
 *
 * <p>
 * The source is a list of objects with one member each. The names have the hashes 2112, 2113 and
 * 2114, so that their walks run into one another. What the copy must hold is counted in a walk over
 * the records of the source, which reads no dictionary entry but the name of each record.
 */
@Verifies("FMT-503")
@Verifies("TXN-406")
final class CopiedNameKeysPropertyTest {

  private static final String RESOURCE = "resource";

  private static final List<String> NAMES = List.of("Aa", "BB", "C#", "Ab", "BC", "Ac");

  private enum Action {
    INSERT, RENAME, REMOVE, COMMIT
  }

  private record Step(Action action, int position, String name) {
  }

  /** The name of a record and its key. */
  private record Named(String name, int key) {
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return Combinators.combine(Arbitraries.of(Action.class), Arbitraries.integers().between(0, 7),
        Arbitraries.of(NAMES)).as(Step::new).list().ofMinSize(1).ofMaxSize(30);
  }

  @Property(tries = 60, seed = "503")
  void aCopyHasTheNameKeysOfItsSource(@ForAll("steps") final List<Step> steps, @ForAll final VersioningType versioning)
      throws IOException {
    check(versioning, steps);
  }

  @Example
  void aCopyThatStartsBehindARemovedNameFindsTheNameBehindIt() throws IOException {
    check(VersioningType.SLIDING_SNAPSHOT, List.of(new Step(Action.INSERT, 0, "Aa"), new Step(Action.INSERT, 1, "BB"),
        new Step(Action.COMMIT, 0, "Aa"), new Step(Action.REMOVE, 0, "Aa")));
  }

  @Example
  void aRenameToANameWithTheSameHashIsCopied() throws IOException {
    check(VersioningType.SLIDING_SNAPSHOT,
        List.of(new Step(Action.INSERT, 0, "Aa"), new Step(Action.COMMIT, 0, "Aa"), new Step(Action.RENAME, 0, "BB")));
  }

  /**
   * "Aa" is kept behind "C#" and in front of "BC". A copy that starts there needs "BC" alone, but the
   * kept "Aa" in front of it has "C#" in front of itself.
   */
  @Example
  void aKeptNameInTheCopyHasItsOwnFront() throws IOException {
    check(VersioningType.FULL,
        List.of(new Step(Action.INSERT, 0, "C#"), new Step(Action.INSERT, 1, "Aa"), new Step(Action.INSERT, 2, "BC"),
            new Step(Action.COMMIT, 0, "Aa"), new Step(Action.REMOVE, 0, "C#"), new Step(Action.REMOVE, 0, "Aa"),
            new Step(Action.COMMIT, 0, "Aa"), new Step(Action.INSERT, 0, "Aa")));
  }

  /**
   * The source gives the key of "Aa", which is kept when the copy starts, to "C#" and "Aa" the next
   * one.
   */
  @Example
  void aKeyThatTheSourceGaveToAnotherNameIsThatOfTheOtherNameInTheCopy() throws IOException {
    check(VersioningType.FULL,
        List.of(new Step(Action.INSERT, 0, "Aa"), new Step(Action.INSERT, 1, "BB"), new Step(Action.REMOVE, 0, "Aa"),
            new Step(Action.COMMIT, 0, "Aa"), new Step(Action.REMOVE, 0, "BB"), new Step(Action.INSERT, 0, "C#"),
            new Step(Action.INSERT, 1, "Aa")));
  }

  private static void check(final VersioningType versioning, final List<Step> steps) throws IOException {
    final Path directory = Files.createTempDirectory("copied-name-keys");
    final Path sourcePath = directory.resolve("source");
    try {
      try (final Database<JsonResourceSession> database = create(sourcePath, versioning);
          final JsonResourceSession source = database.beginResourceSession(RESOURCE)) {
        write(source, steps);
        final int revisions = source.getMostRecentRevisionNumber();
        for (int first = 1; first <= revisions; first++) {
          final Path copyPath = directory.resolve("copy-" + first);
          copy(source, first, copyPath, versioning);
          Databases.clearGlobalCaches();
          compare(source, first, copyPath);
          Databases.removeDatabase(copyPath);
        }
      }
    } finally {
      Databases.clearGlobalCaches();
      SirixFiles.recursiveRemove(directory);
    }
  }

  private static Database<JsonResourceSession> create(final Path path, final VersioningType versioning) {
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
    database.createResource(
        ResourceConfiguration.newBuilder(RESOURCE).versioningApproach(versioning).buildPathSummary(true).build());
    return database;
  }

  private static void write(final JsonResourceSession session, final List<Step> steps) {
    try (final JsonNodeTrx writer = session.beginNodeTrx()) {
      writer.insertArrayAsFirstChild();
      final long array = writer.getNodeKey();
      for (final Step step : steps) {
        writer.moveTo(array);
        switch (step.action()) {
          case INSERT -> writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"" + step.name() + "\":1}"),
              JsonNodeTrx.Commit.NO);
          case RENAME -> {
            if (moveToObject(writer, step.position())) {
              writer.moveToFirstChild();
              writer.setObjectKeyName(step.name());
            }
          }
          case REMOVE -> {
            if (moveToObject(writer, step.position())) {
              writer.remove();
            }
          }
          case COMMIT -> writer.commit();
        }
      }
      writer.commit();
    }
  }

  private static boolean moveToObject(final JsonNodeTrx writer, final int position) {
    if (!writer.moveToFirstChild()) {
      return false;
    }
    for (int i = 0; i < position && writer.hasRightSibling(); i++) {
      writer.moveToRightSibling();
    }
    return true;
  }

  private static void copy(final JsonResourceSession source, final int first, final Path path,
      final VersioningType versioning) {
    try (final Database<JsonResourceSession> database = create(path, versioning);
        final JsonResourceSession session = database.beginResourceSession(RESOURCE);
        final JsonNodeTrx writer = session.beginNodeTrx();
        final JsonNodeReadOnlyTrx reader = source.beginNodeReadOnlyTrx(first)) {
      new JsonResourceCopy.Builder(writer, reader, InsertPosition.AS_FIRST_CHILD).copyAllRevisionsUpToMostRecent()
                                                                                 .build()
                                                                                 .call();
    }
  }

  private static void compare(final JsonResourceSession source, final int first, final Path path) {
    try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
        final JsonResourceSession copy = database.beginResourceSession(RESOURCE)) {
      final int revisions = source.getMostRecentRevisionNumber() - first + 1;
      assertEquals(revisions, copy.getMostRecentRevisionNumber());
      Map<Long, Named> newest = Map.of();
      for (int revision = 1; revision <= revisions; revision++) {
        try (final JsonNodeReadOnlyTrx expected = source.beginNodeReadOnlyTrx(first + revision - 1);
            final JsonNodeReadOnlyTrx actual = copy.beginNodeReadOnlyTrx(revision)) {
          newest = names(expected);
          assertEquals(newest, names(actual), "the names of revision " + revision);
          requireLookup(actual, newest);
          requireEntriesInFront(expected, actual, newest);
        }
      }
      writeByName(copy, newest);
    }
  }

  /** Each name in use is found under the key its records have, with the number of these records. */
  private static void requireLookup(final JsonNodeReadOnlyTrx reader, final Map<Long, Named> records) {
    final Map<String, Integer> counts = new TreeMap<>();
    records.values().forEach(named -> counts.merge(named.name(), 1, Integer::sum));
    final StorageEngineReader engine = reader.getStorageEngineReader();
    final NamePage dictionary = engine.getNamePage(engine.getActualRevisionRootPage());
    records.forEach((nodeKey, named) -> {
      assertTrue(reader.moveTo(nodeKey));
      assertEquals(named.key(), dictionary.keyForName(named.name(), reader.getKind(), engine), named.name());
      assertEquals(counts.get(named.name()).longValue(), dictionary.getCount(named.key(), reader.getKind(), engine),
          named.name());
    });
  }

  /** Each key in front of a name on its walk has an entry with the name that the source has there. */
  private static void requireEntriesInFront(final JsonNodeReadOnlyTrx source, final JsonNodeReadOnlyTrx copy,
      final Map<Long, Named> records) {
    for (final Named named : records.values()) {
      for (int key = named.name().hashCode(); key != named.key(); key++) {
        final String name = nameAt(source, key);
        assertNotNull(name, "the source has no free key in front of " + named);
        assertEquals(name, nameAt(copy, key), "in front of " + named);
      }
    }
  }

  private static String nameAt(final JsonNodeReadOnlyTrx reader, final int key) {
    final StorageEngineReader engine = reader.getStorageEngineReader();
    return engine.getNamePage(engine.getActualRevisionRootPage()).getName(key, NodeKind.OBJECT_NAMED_NUMBER, engine);
  }

  /** A name that is inserted into the copy keeps the key it has there, and no other name has it. */
  private static void writeByName(final JsonResourceSession copy, final Map<Long, Named> records) {
    final Map<String, Integer> keys = new HashMap<>();
    records.values().forEach(named -> keys.put(named.name(), named.key()));
    try (final JsonNodeTrx writer = copy.beginNodeTrx()) {
      writer.moveToFirstChild();
      final long array = writer.getNodeKey();
      for (final String name : NAMES) {
        writer.moveTo(array);
        writer.insertSubtreeAsLastChild(JsonShredder.createStringReader("{\"" + name + "\":2}"), JsonNodeTrx.Commit.NO);
      }
      final Map<Long, Named> after = names(writer);
      assertEquals(records.size() + NAMES.size(), after.size());
      after.values()
           .forEach(named -> assertEquals(keys.computeIfAbsent(named.name(), _ -> named.key()), named.key(),
               "one key for " + named.name()));
      assertEquals(keys.size(), keys.values().stream().distinct().count(), "no key has two names: " + keys);
      requireLookup(writer, after);
      writer.rollback();
    }
  }

  private static Map<Long, Named> names(final JsonNodeReadOnlyTrx reader) {
    final Map<Long, Named> names = new TreeMap<>();
    reader.moveToDocumentRoot();
    for (final DescendantAxis axis = new DescendantAxis(reader); axis.hasNext();) {
      final long nodeKey = axis.nextLong();
      if (reader.isObjectKey()) {
        names.put(nodeKey, new Named(reader.getName().getLocalName(), reader.getNameKey()));
      }
    }
    return names;
  }
}
