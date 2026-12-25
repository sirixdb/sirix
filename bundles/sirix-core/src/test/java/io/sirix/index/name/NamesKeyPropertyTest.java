package io.sirix.index.name;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.StorageEngineReader;
import io.sirix.api.StorageEngineWriter;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.node.NodeKind;
import io.sirix.page.NamePage;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-911 clause 6: a name dictionary holds a name once, whatever names came and went before.
 *
 * <p>
 * The model is a map from each live name to its key and its number of occurrences. After every step
 * the dictionary answers for each name what the map says, a stored name is found under its key, and
 * no two names share one; after a commit and after a reopen the dictionary read from storage does
 * the same.
 */
@Verifies("TXN-911")
class NamesKeyPropertyTest {

  private static final String RESOURCE = "resource";

  /**
   * Names of three chains that run into each other: four with the hash code 2031744, two with the
   * next one, one that has the hash code -1, which is no key, two at 0, where that one goes instead,
   * and a name on its own.
   */
  private static final List<String> NAMES =
      List.of("AaAa", "AaBB", "BBAa", "BBBB", "AaAb", "BBAb", "zsjpxag", "", "\u0000", "own");

  private static final NodeKind DICTIONARY = NodeKind.OBJECT_NAMED_OBJECT;

  /**
   * One occurrence more or less of a name, or a commit. An IMPORT adds one under a given key, as the
   * import of a dictionary in which the key in front was taken does.
   */
  record Step(Action action, int name) {
  }

  enum Action {
    ADD, IMPORT, REMOVE, COMMIT
  }

  private record Entry(int key, int count) {
  }

  @Property(tries = 200, seed = "911")
  void aNameKeepsOneKeyWhileItIsStored(@ForAll("steps") final List<Step> steps) throws IOException {
    final Path directory = Files.createTempDirectory("names-key-property");
    final Path path = directory.resolve("database");
    final Map<String, Entry> model = new HashMap<>();
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try {
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path)) {
        database.createResource(ResourceConfiguration.newBuilder(RESOURCE).build());
        try (final JsonResourceSession session = database.beginResourceSession(RESOURCE)) {
          StorageEngineWriter writer = session.beginStorageEngineWriter();
          try {
            for (final Step step : steps) {
              final String name = NAMES.get(step.name());
              switch (step.action()) {
                case ADD -> add(writer, model, name);
                case IMPORT -> importName(writer, model, name);
                case REMOVE -> remove(writer, model, name);
                case COMMIT -> {
                  writer.commit();
                  writer.close();
                  writer = session.beginStorageEngineWriter();
                }
              }
              assertMatches(namePage(writer), writer, model, "after " + step + " of " + steps);
            }
            writer.commit();
          } finally {
            writer.close();
          }
        }
      }
      Databases.getGlobalBufferManager().clearAllCaches();
      try (final Database<JsonResourceSession> database = Databases.openJsonDatabase(path);
          final JsonResourceSession session = database.beginResourceSession(RESOURCE);
          final StorageEngineReader reader = session.beginStorageEngineReader()) {
        final NamePage page = reader.getNamePage(reader.getActualRevisionRootPage());
        assertMatches(page, reader, model, "in the reopened resource after " + steps);
        final Names scanned = Names.fromStorage(reader, NamePage.JSON_OBJECT_KEY_REFERENCE_OFFSET,
            page.getMaxNodeKey(NamePage.JSON_OBJECT_KEY_REFERENCE_OFFSET));
        model.forEach((name, entry) -> assertEquals(entry.key(), scanned.keyForName(name),
            "the key of '" + name + "' in a dictionary read record by record after " + steps));
      }
    } finally {
      Databases.removeDatabase(path);
      Files.deleteIfExists(directory);
    }
  }

  private static void add(final StorageEngineWriter writer, final Map<String, Entry> model, final String name) {
    final int key = writer.createNameKey(name, DICTIONARY);
    final Entry entry = model.get(name);
    if (entry != null) {
      assertEquals(entry.key(), key, "the key of the stored name '" + name + "'");
    }
    model.put(name, new Entry(key, entry == null
        ? 1
        : entry.count() + 1));
  }

  private static void importName(final StorageEngineWriter writer, final Map<String, Entry> model, final String name) {
    final Entry entry = model.get(name);
    final int key = entry == null
        ? freeKeyBehindTheHead(model, name)
        : entry.key();
    namePage(writer).importJsonName(key, name, writer);
    model.put(name, new Entry(key, entry == null
        ? 1
        : entry.count() + 1));
  }

  private static int freeKeyBehindTheHead(final Map<String, Entry> model, final String name) {
    final Set<Integer> taken = new HashSet<>();
    model.values().forEach(entry -> taken.add(entry.key()));
    int key = Math.max(name.hashCode(), 0) + 1;
    while (taken.contains(key)) {
      key++;
    }
    return key;
  }

  private static void remove(final StorageEngineWriter writer, final Map<String, Entry> model, final String name) {
    final Entry entry = model.get(name);
    if (entry == null) {
      return;
    }
    namePage(writer).removeName(entry.key(), DICTIONARY, writer);
    if (entry.count() == 1) {
      model.remove(name);
    } else {
      model.put(name, new Entry(entry.key(), entry.count() - 1));
    }
  }

  private static NamePage namePage(final StorageEngineWriter writer) {
    return writer.getNamePage(writer.getActualRevisionRootPage());
  }

  private static void assertMatches(final NamePage page, final StorageEngineReader reader,
      final Map<String, Entry> model, final String context) {
    final Set<Integer> keys = new HashSet<>();
    for (final Map.Entry<String, Entry> stored : model.entrySet()) {
      final String name = stored.getKey();
      final int key = stored.getValue().key();
      assertNotEquals(-1, key, context + ": -1 means no name");
      assertTrue(keys.add(key), context + ": two names with the key " + key);
      assertEquals(name, page.getName(key, DICTIONARY, reader), context + ": the name at " + key);
      assertEquals(key, page.keyForName(name, DICTIONARY, reader), context + ": the key of '" + name + "'");
      assertEquals(stored.getValue().count(), page.getCount(key, DICTIONARY, reader),
          context + ": the occurrences of '" + name + "'");
    }
    for (final String name : NAMES) {
      if (!model.containsKey(name)) {
        final int key = page.keyForName(name, DICTIONARY, reader);
        assertNotEquals(-1, key, context + ": -1 means no name");
        assertFalse(keys.contains(key), context + ": '" + name + "' would get a taken key");
      }
    }
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    final Arbitrary<Action> action = Arbitraries.frequency(Tuple.of(5, Action.ADD), Tuple.of(1, Action.IMPORT),
        Tuple.of(5, Action.REMOVE), Tuple.of(1, Action.COMMIT));
    return Combinators.combine(action, Arbitraries.integers().between(0, NAMES.size() - 1))
                      .as(Step::new)
                      .list()
                      .ofMaxSize(40);
  }
}
